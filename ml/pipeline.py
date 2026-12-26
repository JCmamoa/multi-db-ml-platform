"""Decoupled batch ML training, scoring, evaluation, attribution, and drift persistence."""

from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Any

import joblib
import numpy as np
import pandas as pd
from sklearn.compose import ColumnTransformer
from sklearn.ensemble import HistGradientBoostingClassifier, RandomForestClassifier
from sklearn.impute import SimpleImputer
from sklearn.inspection import permutation_importance
from sklearn.linear_model import LogisticRegression
from sklearn.metrics import (
    average_precision_score,
    confusion_matrix,
    f1_score,
    precision_score,
    recall_score,
    roc_auc_score,
)
from sklearn.model_selection import StratifiedKFold, cross_val_predict
from sklearn.pipeline import Pipeline
from sklearn.preprocessing import OneHotEncoder, StandardScaler

from ml.drift import compute_drift_report
from processing.observability import MetricsRegistry, StructuredLogger
from processing.storage import ThreeDBStore, fetch_dicts

NUMERIC_FEATURES = [
    "tenure_months",
    "monthly_charges",
    "total_charges",
    "charge_per_tenure",
    "support_tickets",
    "contract_months",
]

CATEGORICAL_FEATURES = [
    "plan_type",
    "payment_method",
    "region",
]

ALL_FEATURES = NUMERIC_FEATURES + CATEGORICAL_FEATURES


def _build_preprocessor() -> ColumnTransformer:
    numeric_pipe = Pipeline(
        steps=[
            ("imputer", SimpleImputer(strategy="median")),
            ("scaler", StandardScaler()),
        ]
    )
    categorical_pipe = Pipeline(
        steps=[
            ("imputer", SimpleImputer(strategy="most_frequent")),
            ("encoder", OneHotEncoder(handle_unknown="ignore", sparse_output=False)),
        ]
    )
    return ColumnTransformer(
        transformers=[
            ("num", numeric_pipe, NUMERIC_FEATURES),
            ("cat", categorical_pipe, CATEGORICAL_FEATURES),
        ]
    )


def _candidates(random_state: int = 42) -> dict[str, Any]:
    return {
        "logistic_regression": LogisticRegression(max_iter=1000, random_state=random_state),
        "random_forest": RandomForestClassifier(
            n_estimators=160,
            max_depth=8,
            min_samples_leaf=5,
            random_state=random_state,
            n_jobs=1,
        ),
        "hist_gradient_boosting": HistGradientBoostingClassifier(
            max_iter=120,
            max_depth=5,
            learning_rate=0.06,
            random_state=random_state,
        ),
    }


def _tune_cost_threshold(
    y_true: np.ndarray,
    probs: np.ndarray,
    cost_fn: float = 5.0,
    cost_fp: float = 1.0,
) -> tuple[float, float]:
    best_thr = 0.50
    best_cost = float("inf")
    for thr in np.round(np.arange(0.10, 0.91, 0.01), 2):
        preds = (probs >= thr).astype(int)
        tn, fp, fn, tp = confusion_matrix(y_true, preds, labels=[0, 1]).ravel()
        cost = float(cost_fn * fn + cost_fp * fp)
        if cost < best_cost:
            best_cost = cost
            best_thr = float(thr)
    return best_thr, best_cost


def _risk_band(prob: float) -> str:
    if prob < 0.30:
        return "low"
    if prob < 0.60:
        return "medium"
    return "high"


def _compute_metrics(
    y_true: np.ndarray,
    probs: np.ndarray,
    threshold: float,
    cost_fn: float = 5.0,
    cost_fp: float = 1.0,
) -> dict[str, float]:
    preds = (probs >= threshold).astype(int)
    tn, fp, fn, tp = confusion_matrix(y_true, preds, labels=[0, 1]).ravel()
    return {
        "pr_auc": round(float(average_precision_score(y_true, probs)), 6),
        "roc_auc": round(float(roc_auc_score(y_true, probs)), 6),
        "precision": round(float(precision_score(y_true, preds, zero_division=0)), 6),
        "recall": round(float(recall_score(y_true, preds, zero_division=0)), 6),
        "f1": round(float(f1_score(y_true, preds, zero_division=0)), 6),
        "business_cost": round(float(cost_fn * fn + cost_fp * fp), 2),
        "false_negatives": float(fn),
        "false_positives": float(fp),
        "true_positives": float(tp),
        "true_negatives": float(tn),
    }


def run_batch_ml(
    store: ThreeDBStore,
    run_id: str,
    pipeline_version: str,
    model_id: str = "churn_ensemble",
    model_version: str = "1.0.0",
    artifact_dir: Path | None = None,
    cost_fn: float = 5.0,
    cost_fp: float = 1.0,
    random_state: int = 42,
    logger: StructuredLogger | None = None,
    metrics: MetricsRegistry | None = None,
) -> dict[str, Any]:
    """Train/select/score from a pinned (run_id, pipeline_version) feature snapshot."""
    t0 = time.perf_counter()
    training_run_id = run_id

    with store.connect_cleansing() as conn:
        rows = fetch_dicts(
            conn,
            """
            SELECT * FROM cleansed_features
            WHERE run_id = ? AND pipeline_version = ?
            ORDER BY record_hash
            """,
            (run_id, pipeline_version),
        )
    if not rows:
        raise ValueError(f"No cleansed_features found for run_id={run_id}, pipeline_version={pipeline_version}")

    df = pd.DataFrame(rows)
    train_df = df[df["split_role"] == "train"].reset_index(drop=True)
    test_df = df[df["split_role"] == "test"].reset_index(drop=True)
    ext_df = df[df["split_role"] == "external"].reset_index(drop=True)

    X_train = train_df[ALL_FEATURES]
    y_train = train_df["churn"].astype(int).to_numpy()
    X_test = test_df[ALL_FEATURES]
    y_test = test_df["churn"].astype(int).to_numpy()

    cv = StratifiedKFold(n_splits=5, shuffle=True, random_state=random_state)
    cv_scores: dict[str, dict[str, float]] = {}
    oof_preds: dict[str, np.ndarray] = {}

    best_name = ""
    best_pr_auc = -1.0
    for name, est in _candidates(random_state=random_state).items():
        pipe = Pipeline([("pre", _build_preprocessor()), ("clf", est)])
        oof_prob = cross_val_predict(pipe, X_train, y_train, cv=cv, method="predict_proba")[:, 1]
        oof_preds[name] = oof_prob
        m = _compute_metrics(y_train, oof_prob, threshold=0.50, cost_fn=cost_fn, cost_fp=cost_fp)
        cv_scores[name] = m
        if m["pr_auc"] > best_pr_auc:
            best_pr_auc = m["pr_auc"]
            best_name = name

    tuned_thr, oof_cost = _tune_cost_threshold(y_train, oof_preds[best_name], cost_fn=cost_fn, cost_fp=cost_fp)
    best_pipe = Pipeline([("pre", _build_preprocessor()), ("clf", _candidates(random_state)[best_name])])
    best_pipe.fit(X_train, y_train)

    test_probs = best_pipe.predict_proba(X_test)[:, 1]
    holdout_default = _compute_metrics(y_test, test_probs, threshold=0.50, cost_fn=cost_fn, cost_fp=cost_fp)
    holdout_tuned = _compute_metrics(y_test, test_probs, threshold=tuned_thr, cost_fn=cost_fn, cost_fp=cost_fp)

    ext_metrics_default: dict[str, float] | None = None
    ext_metrics_tuned: dict[str, float] | None = None
    ext_probs: np.ndarray | None = None
    if not ext_df.empty:
        ext_probs = best_pipe.predict_proba(ext_df[ALL_FEATURES])[:, 1]
        y_ext = ext_df["churn"].astype(int).to_numpy()
        ext_metrics_default = _compute_metrics(y_ext, ext_probs, threshold=0.50, cost_fn=cost_fn, cost_fp=cost_fp)
        ext_metrics_tuned = _compute_metrics(y_ext, ext_probs, threshold=tuned_thr, cost_fn=cost_fn, cost_fp=cost_fp)

    # Permutation importance on isolated holdout
    perm = permutation_importance(
        best_pipe,
        X_test,
        y_test,
        n_repeats=8,
        scoring="average_precision",
        random_state=random_state,
    )
    attr_rows: list[tuple[Any, ...]] = []
    for idx, feat in enumerate(ALL_FEATURES):
        attr_rows.append(
            (
                run_id,
                pipeline_version,
                model_id,
                model_version,
                training_run_id,
                feat,
                round(float(perm.importances_mean[idx]), 6),
                round(float(perm.importances_std[idx]), 6),
                "permutation_pr_auc",
            )
        )

    # Drift reports: train vs holdout and train vs external shifted source
    drift_holdout = compute_drift_report(train_df, test_df, NUMERIC_FEATURES, CATEGORICAL_FEATURES)
    drift_rows: list[tuple[Any, ...]] = []
    for rec in drift_holdout:
        drift_rows.append(
            (
                run_id,
                pipeline_version,
                model_id,
                model_version,
                training_run_id,
                "train_vs_holdout",
                rec["feature_name"],
                rec["psi"],
                rec["ks_pvalue"],
                rec["category_delta"],
                rec["missing_rate_delta"],
                rec["drift_status"],
                rec["reasons"],
            )
        )
    drift_external: list[dict[str, Any]] = []
    if not ext_df.empty:
        drift_external = compute_drift_report(train_df, ext_df, NUMERIC_FEATURES, CATEGORICAL_FEATURES)
        for rec in drift_external:
            drift_rows.append(
                (
                    run_id,
                    pipeline_version,
                    model_id,
                    model_version,
                    training_run_id,
                    "train_vs_external",
                    rec["feature_name"],
                    rec["psi"],
                    rec["ks_pvalue"],
                    rec["category_delta"],
                    rec["missing_rate_delta"],
                    rec["drift_status"],
                    rec["reasons"],
                )
            )

    # Evaluation metrics table rows
    metric_rows: list[tuple[Any, ...]] = []
    for cand_name, cand_m in cv_scores.items():
        for m_name, m_val in cand_m.items():
            metric_rows.append(
                (run_id, pipeline_version, model_id, model_version, training_run_id, f"cv_{cand_name}", m_name, m_val, 0.50)
            )
    for m_name, m_val in holdout_default.items():
        metric_rows.append(
            (run_id, pipeline_version, model_id, model_version, training_run_id, "holdout_default", m_name, m_val, 0.50)
        )
    for m_name, m_val in holdout_tuned.items():
        metric_rows.append(
            (run_id, pipeline_version, model_id, model_version, training_run_id, "holdout_tuned", m_name, m_val, tuned_thr)
        )
    if ext_metrics_default is not None and ext_metrics_tuned is not None:
        for m_name, m_val in ext_metrics_default.items():
            metric_rows.append(
                (run_id, pipeline_version, model_id, model_version, training_run_id, "external_default", m_name, m_val, 0.50)
            )
        for m_name, m_val in ext_metrics_tuned.items():
            metric_rows.append(
                (run_id, pipeline_version, model_id, model_version, training_run_id, "external_tuned", m_name, m_val, tuned_thr)
            )

    # Predictions for holdout + external
    pred_rows: list[tuple[Any, ...]] = []
    for row_idx, prob in enumerate(test_probs):
        rec = test_df.iloc[row_idx]
        p = float(prob)
        pred_rows.append(
            (
                run_id,
                pipeline_version,
                model_id,
                model_version,
                training_run_id,
                str(rec["record_hash"]),
                str(rec["source_id"]),
                "test",
                round(p, 6),
                int(p >= tuned_thr),
                _risk_band(p),
                tuned_thr,
            )
        )
    if ext_probs is not None:
        for row_idx, prob in enumerate(ext_probs):
            rec = ext_df.iloc[row_idx]
            p = float(prob)
            pred_rows.append(
                (
                    run_id,
                    pipeline_version,
                    model_id,
                    model_version,
                    training_run_id,
                    str(rec["record_hash"]),
                    str(rec["source_id"]),
                    "external",
                    round(p, 6),
                    int(p >= tuned_thr),
                    _risk_band(p),
                    tuned_thr,
                )
            )

    with store.connect_cleansing() as conn:
        conn.executemany(
            """
            INSERT INTO ml_predictions (
                run_id, pipeline_version, model_id, model_version, training_run_id,
                record_hash, source_id, split_role, churn_probability,
                churn_prediction, risk_band, threshold_used
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            pred_rows,
        )
        conn.executemany(
            """
            INSERT INTO ml_evaluation_metrics (
                run_id, pipeline_version, model_id, model_version, training_run_id,
                evaluation_scope, metric_name, metric_value, threshold_used
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            metric_rows,
        )
        conn.executemany(
            """
            INSERT INTO ml_drift_reports (
                run_id, pipeline_version, model_id, model_version, training_run_id,
                comparison_scope, feature_name, psi, ks_pvalue, category_delta,
                missing_rate_delta, drift_status, reasons
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            drift_rows,
        )
        conn.executemany(
            """
            INSERT INTO ml_feature_attributions (
                run_id, pipeline_version, model_id, model_version, training_run_id,
                feature_name, importance_mean, importance_std, method
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            attr_rows,
        )

    # Persist model artifact bundle outside Git
    artifact_path: Path | None = None
    if artifact_dir is not None:
        artifact_dir.mkdir(parents=True, exist_ok=True)
        artifact_path = artifact_dir / f"{model_id}_{model_version}_{run_id}.joblib"
        joblib.dump(
            {
                "schema_version": 1,
                "run_id": run_id,
                "pipeline_version": pipeline_version,
                "model_id": model_id,
                "model_version": model_version,
                "selected_estimator": best_name,
                "threshold": tuned_thr,
                "cost_fn": cost_fn,
                "cost_fp": cost_fp,
                "feature_columns": ALL_FEATURES,
                "pipeline": best_pipe,
            },
            artifact_path,
        )
        meta_path = artifact_dir / f"{model_id}_{model_version}_{run_id}_meta.json"
        meta_path.write_text(
            json.dumps(
                {
                    "run_id": run_id,
                    "pipeline_version": pipeline_version,
                    "model_id": model_id,
                    "model_version": model_version,
                    "selected_estimator": best_name,
                    "tuned_threshold": tuned_thr,
                    "oof_cost": oof_cost,
                    "cv_scores": cv_scores,
                    "holdout_default": holdout_default,
                    "holdout_tuned": holdout_tuned,
                    "external_default": ext_metrics_default,
                    "external_tuned": ext_metrics_tuned,
                },
                indent=2,
            ),
            encoding="utf-8",
        )

    holdout_drift_flags = sum(1 for r in drift_holdout if r["drift_status"] == "drift")
    ext_drift_flags = sum(1 for r in drift_external if r["drift_status"] == "drift")
    elapsed_ms = round((time.perf_counter() - t0) * 1000, 2)
    summary = {
        "run_id": run_id,
        "pipeline_version": pipeline_version,
        "model_id": model_id,
        "model_version": model_version,
        "selected_estimator": best_name,
        "tuned_threshold": tuned_thr,
        "train_rows": len(train_df),
        "test_rows": len(test_df),
        "external_rows": len(ext_df),
        "cv_scores": cv_scores,
        "holdout_default": holdout_default,
        "holdout_tuned": holdout_tuned,
        "external_default": ext_metrics_default,
        "external_tuned": ext_metrics_tuned,
        "holdout_drift_flags": holdout_drift_flags,
        "external_drift_flags": ext_drift_flags,
        "artifact_path": str(artifact_path) if artifact_path else None,
        "duration_ms": elapsed_ms,
    }
    if logger is not None:
        logger.info("batch_ml_complete", **{k: v for k, v in summary.items() if k != "cv_scores"})
    if metrics is not None:
        labels = {"run_id": run_id, "pipeline_version": pipeline_version, "model": best_name}
        metrics.set_gauge("mdmp_ml_holdout_pr_auc", holdout_tuned["pr_auc"], labels)
        metrics.set_gauge("mdmp_ml_holdout_roc_auc", holdout_tuned["roc_auc"], labels)
        metrics.set_gauge("mdmp_ml_holdout_recall", holdout_tuned["recall"], labels)
        metrics.set_gauge("mdmp_ml_holdout_business_cost", holdout_tuned["business_cost"], labels)
        metrics.set_gauge("mdmp_ml_drift_flags_holdout", holdout_drift_flags, labels)
        metrics.set_gauge("mdmp_ml_drift_flags_external", ext_drift_flags, labels)
    return summary
