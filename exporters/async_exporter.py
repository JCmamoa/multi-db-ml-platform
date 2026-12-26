"""Asynchronous export worker producing multi-sheet .xlsx, full snapshot, manifest, and diffs."""

from __future__ import annotations

import hashlib
import json
from concurrent.futures import Future, ThreadPoolExecutor
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import pandas as pd

from exporters.xlsx_writer import write_multisheet_xlsx
from processing.observability import StructuredLogger
from processing.storage import ThreeDBStore, fetch_dicts

EXCEL_SAMPLE_LIMIT = 500


def _sha256_path(path: Path) -> str:
    h = hashlib.sha256()
    with path.open("rb") as fh:
        while chunk := fh.read(65536):
            h.update(chunk)
    return h.hexdigest()


def export_run_bundle(
    store: ThreeDBStore,
    run_id: str,
    pipeline_version: str,
    output_dir: Path,
    sample_limit: int = EXCEL_SAMPLE_LIMIT,
    logger: StructuredLogger | None = None,
    storage_client: Any | None = None,
    export_bucket: str = "async-exports",
    mq_publisher: Any | None = None,
) -> dict[str, Any]:
    """Generate multi-sheet .xlsx, full-volume Parquet (or csv.gz fallback), and sidecar manifest."""
    output_dir.mkdir(parents=True, exist_ok=True)
    with store.connect_cleansing() as conn:
        manifests = fetch_dicts(
            conn,
            "SELECT * FROM cleansing_run_manifest WHERE run_id = ? AND pipeline_version = ?",
            (run_id, pipeline_version),
        )
        if not manifests:
            raise ValueError(f"Run manifest missing for run_id={run_id}, pipeline_version={pipeline_version}")
        manifest = manifests[0]
        variations = fetch_dicts(
            conn,
            """
            SELECT * FROM extraction_variation_matrix
            WHERE run_id = ? AND pipeline_version = ?
            ORDER BY source_id, cleaning_rule
            """,
            (run_id, pipeline_version),
        )
        metrics = fetch_dicts(
            conn,
            """
            SELECT evaluation_scope, metric_name, metric_value, threshold_used
            FROM ml_evaluation_metrics
            WHERE run_id = ? AND pipeline_version = ?
            ORDER BY evaluation_scope, metric_name
            """,
            (run_id, pipeline_version),
        )
        preds_sample = fetch_dicts(
            conn,
            """
            SELECT run_id, pipeline_version, model_id, model_version, source_id,
                   split_role, churn_probability, churn_prediction, risk_band, threshold_used
            FROM ml_predictions
            WHERE run_id = ? AND pipeline_version = ?
            ORDER BY churn_probability DESC
            LIMIT ?
            """,
            (run_id, pipeline_version, sample_limit),
        )
        full_preds = fetch_dicts(
            conn,
            "SELECT * FROM ml_predictions WHERE run_id = ? AND pipeline_version = ?",
            (run_id, pipeline_version),
        )
        drift_rows = fetch_dicts(
            conn,
            """
            SELECT comparison_scope, feature_name, psi, ks_pvalue, category_delta,
                   missing_rate_delta, drift_status, reasons
            FROM ml_drift_reports
            WHERE run_id = ? AND pipeline_version = ?
            ORDER BY comparison_scope, feature_name
            """,
            (run_id, pipeline_version),
        )

    exec_rows: list[list[Any]] = [
        ["run_id", manifest["run_id"]],
        ["pipeline_version", manifest["pipeline_version"]],
        ["status", manifest["status"]],
        ["source_ids", manifest["source_ids"]],
        ["filter_hash", manifest["filter_hash"]],
        ["cleaning_rule", manifest["cleaning_rule"]],
        ["rows_input", manifest["rows_input"]],
        ["rows_output", manifest["rows_output"]],
        ["rows_dlq", manifest["rows_dlq"]],
        ["duplicates_removed", manifest["duplicates_removed"]],
        ["", ""],
        ["evaluation_scope", "metric_name / value (threshold)"],
    ]
    for m in metrics:
        exec_rows.append(
            [
                m["evaluation_scope"],
                f"{m['metric_name']}={m['metric_value']} (thr={m['threshold_used']})",
            ]
        )

    var_headers = [
        "source_id",
        "extraction_profile",
        "filter_hash",
        "cleaning_rule",
        "row_count",
        "null_rate",
        "duplicate_delta",
        "churn_rate",
        "baseline_row_delta",
        "baseline_null_delta",
    ]
    var_rows = [[v[h] for h in var_headers] for v in variations]

    pred_headers = [
        "run_id",
        "pipeline_version",
        "model_id",
        "model_version",
        "source_id",
        "split_role",
        "churn_probability",
        "churn_prediction",
        "risk_band",
        "threshold_used",
    ]
    pred_rows = [[p[h] for h in pred_headers] for p in preds_sample]

    audit_headers = ["comparison_scope", "feature_name", "psi", "ks_pvalue", "category_delta", "missing_rate_delta", "drift_status", "reasons"]
    audit_rows = [[d[h] for h in audit_headers] for d in drift_rows]

    stem = f"export_{pipeline_version}_{run_id}"
    xlsx_path = output_dir / f"{stem}.xlsx"
    xlsx_engine = write_multisheet_xlsx(
        xlsx_path,
        {
            "Executive_Summary": (["field", "value"], exec_rows),
            "Extraction_Variations": (var_headers, var_rows),
            "ML_Predictions_Sample": (pred_headers, pred_rows),
            "Run_Audit": (audit_headers, audit_rows),
        },
    )

    df_full = pd.DataFrame(full_preds)
    snapshot_format = "parquet"
    snapshot_path = output_dir / f"{stem}.parquet"
    try:
        df_full.to_parquet(snapshot_path, index=False)
    except ImportError:
        snapshot_format = "csv.gz"
        snapshot_path = output_dir / f"{stem}.csv.gz"
        df_full.to_csv(snapshot_path, index=False, compression="gzip")

    sidecar = {
        "run_id": run_id,
        "pipeline_version": pipeline_version,
        "status": manifest["status"],
        "filter_hash": manifest["filter_hash"],
        "cleaning_rule": manifest["cleaning_rule"],
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "xlsx_file": xlsx_path.name,
        "xlsx_engine": xlsx_engine,
        "xlsx_sha256": _sha256_path(xlsx_path),
        "snapshot_file": snapshot_path.name,
        "snapshot_format": snapshot_format,
        "snapshot_sha256": _sha256_path(snapshot_path),
        "prediction_rows_total": len(full_preds),
        "prediction_rows_sampled": len(preds_sample),
        "variation_rows": len(variations),
        "drift_rows": len(drift_rows),
    }
    manifest_path = output_dir / f"{stem}.manifest.json"
    manifest_path.write_text(json.dumps(sidecar, indent=2), encoding="utf-8")

    uploaded_uris: list[str] = []
    if storage_client is not None:
        prefix = f"{pipeline_version}/{run_id}"
        for local_file in (xlsx_path, snapshot_path, manifest_path):
            try:
                uri = storage_client.upload_file(local_file, export_bucket, f"{prefix}/{local_file.name}")
                uploaded_uris.append(uri)
            except Exception as st_exc:
                if logger is not None:
                    logger.warning("export_upload_failed", file=local_file.name, error=str(st_exc))
    if uploaded_uris:
        sidecar["uploaded_uris"] = uploaded_uris
        manifest_path.write_text(json.dumps(sidecar, indent=2), encoding="utf-8")

    if mq_publisher is not None:
        try:
            mq_publisher.publish_event(
                routing_key="export.completed",
                payload={
                    "run_id": run_id,
                    "pipeline_version": pipeline_version,
                    "xlsx_file": xlsx_path.name,
                    "snapshot_file": snapshot_path.name,
                    "uploaded_uris": uploaded_uris,
                },
            )
        except Exception as mq_exc:
            if logger is not None:
                logger.warning("export_event_publish_failed", error=str(mq_exc))

    if logger is not None:
        logger.info("export_bundle_complete", **{k: v for k, v in sidecar.items() if "sha256" not in k})
    return {**sidecar, "manifest_path": str(manifest_path), "xlsx_path": str(xlsx_path), "snapshot_path": str(snapshot_path)}


def submit_async_export(
    store: ThreeDBStore,
    run_id: str,
    pipeline_version: str,
    output_dir: Path,
    logger: StructuredLogger | None = None,
    storage_client: Any | None = None,
    export_bucket: str = "async-exports",
    mq_publisher: Any | None = None,
) -> Future[dict[str, Any]]:
    """Run export asynchronously in a background worker thread."""
    executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="mdmp-export")
    future = executor.submit(
        export_run_bundle,
        store,
        run_id,
        pipeline_version,
        output_dir,
        EXCEL_SAMPLE_LIMIT,
        logger,
        storage_client,
        export_bucket,
        mq_publisher,
    )
    executor.shutdown(wait=False)
    return future


def diff_runs(
    store: ThreeDBStore,
    run_a: tuple[str, str],
    run_b: tuple[str, str],
) -> dict[str, Any]:
    """Side-by-side comparison between two (pipeline_version, run_id) pairs."""
    ver_a, id_a = run_a
    ver_b, id_b = run_b

    with store.connect_cleansing() as conn:
        man_a = fetch_dicts(
            conn, "SELECT * FROM cleansing_run_manifest WHERE pipeline_version = ? AND run_id = ?", (ver_a, id_a)
        )
        man_b = fetch_dicts(
            conn, "SELECT * FROM cleansing_run_manifest WHERE pipeline_version = ? AND run_id = ?", (ver_b, id_b)
        )
        if not man_a or not man_b:
            raise ValueError("Both runs must exist in cleansing_run_manifest for diffing")

        def _metrics_map(ver: str, rid: str) -> dict[str, float]:
            rows = fetch_dicts(
                conn,
                """
                SELECT metric_name, metric_value FROM ml_evaluation_metrics
                WHERE pipeline_version = ? AND run_id = ? AND evaluation_scope = 'holdout_tuned'
                """,
                (ver, rid),
            )
            return {r["metric_name"]: float(r["metric_value"]) for r in rows}

        def _drift_count(ver: str, rid: str, scope: str) -> int:
            return int(
                conn.execute(
                    """
                    SELECT COUNT(*) FROM ml_drift_reports
                    WHERE pipeline_version = ? AND run_id = ?
                      AND comparison_scope = ? AND drift_status = 'drift'
                    """,
                    (ver, rid, scope),
                ).fetchone()[0]
            )

        ma = _metrics_map(ver_a, id_a)
        mb = _metrics_map(ver_b, id_b)
        metric_diffs = {
            k: {
                "run_a": round(ma.get(k, 0.0), 6),
                "run_b": round(mb.get(k, 0.0), 6),
                "delta_b_minus_a": round(mb.get(k, 0.0) - ma.get(k, 0.0), 6),
            }
            for k in sorted(set(ma) | set(mb))
        }

        return {
            "run_a": {"pipeline_version": ver_a, "run_id": id_a, "status": man_a[0]["status"], "cleaning_rule": man_a[0]["cleaning_rule"]},
            "run_b": {"pipeline_version": ver_b, "run_id": id_b, "status": man_b[0]["status"], "cleaning_rule": man_b[0]["cleaning_rule"]},
            "rows_output_delta": int(man_b[0]["rows_output"]) - int(man_a[0]["rows_output"]),
            "rows_dlq_delta": int(man_b[0]["rows_dlq"]) - int(man_a[0]["rows_dlq"]),
            "holdout_drift_flags_a": _drift_count(ver_a, id_a, "train_vs_holdout"),
            "holdout_drift_flags_b": _drift_count(ver_b, id_b, "train_vs_holdout"),
            "external_drift_flags_a": _drift_count(ver_a, id_a, "train_vs_external"),
            "external_drift_flags_b": _drift_count(ver_b, id_b, "train_vs_external"),
            "holdout_tuned_metrics": metric_diffs,
        }
