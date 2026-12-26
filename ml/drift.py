"""Statistical distribution drift monitoring (PSI, KS, category delta, missing delta)."""

from __future__ import annotations

from typing import Any

import numpy as np
import pandas as pd
from scipy.stats import ks_2samp


def compute_psi(reference: pd.Series, current: pd.Series, n_bins: int = 10) -> float:
    ref = pd.to_numeric(reference, errors="coerce").dropna().to_numpy()
    cur = pd.to_numeric(current, errors="coerce").dropna().to_numpy()
    if len(ref) < 5 or len(cur) < 5:
        return 0.0
    quantiles = np.linspace(0.0, 1.0, n_bins + 1)
    edges = np.unique(np.quantile(ref, quantiles))
    if len(edges) < 3:
        return 0.0
    edges[0] = -np.inf
    edges[-1] = np.inf
    ref_counts, _ = np.histogram(ref, bins=edges)
    cur_counts, _ = np.histogram(cur, bins=edges)
    ref_pct = np.clip(ref_counts / max(len(ref), 1), 1e-4, 1.0)
    cur_pct = np.clip(cur_counts / max(len(cur), 1), 1e-4, 1.0)
    return float(np.sum((cur_pct - ref_pct) * np.log(cur_pct / ref_pct)))


def compute_drift_report(
    reference_df: pd.DataFrame,
    current_df: pd.DataFrame,
    numeric_features: list[str],
    categorical_features: list[str],
    psi_threshold: float = 0.20,
    ks_alpha: float = 0.05,
    cat_threshold: float = 0.20,
    missing_threshold: float = 0.20,
) -> list[dict[str, Any]]:
    """Compute feature-level drift signals between reference and current feature snapshots."""
    results: list[dict[str, Any]] = []

    for col in numeric_features + categorical_features:
        if col not in reference_df.columns or col not in current_df.columns:
            results.append(
                {
                    "feature_name": col,
                    "psi": None,
                    "ks_pvalue": None,
                    "category_delta": None,
                    "missing_rate_delta": None,
                    "drift_status": "missing",
                    "reasons": "column_missing",
                }
            )
            continue

        ref_s = reference_df[col]
        cur_s = current_df[col]
        miss_delta = float(abs(cur_s.isna().mean() - ref_s.isna().mean()))
        reasons: list[str] = []
        psi_val: float | None = None
        ks_pval: float | None = None
        cat_delta: float | None = None

        if col in numeric_features:
            psi_val = round(compute_psi(ref_s, cur_s), 6)
            ref_num = pd.to_numeric(ref_s, errors="coerce").dropna()
            cur_num = pd.to_numeric(cur_s, errors="coerce").dropna()
            if len(ref_num) >= 5 and len(cur_num) >= 5:
                ks_pval = round(float(ks_2samp(ref_num, cur_num).pvalue), 6)
                if ks_pval < ks_alpha:
                    reasons.append("ks")
            if psi_val >= psi_threshold:
                reasons.append("psi")
        else:
            ref_dist = ref_s.fillna("__MISSING__").astype(str).value_counts(normalize=True)
            cur_dist = cur_s.fillna("__MISSING__").astype(str).value_counts(normalize=True)
            all_cats = ref_dist.index.union(cur_dist.index)
            cat_delta = round(
                float(max(abs(cur_dist.get(c, 0.0) - ref_dist.get(c, 0.0)) for c in all_cats)),
                6,
            )
            if cat_delta >= cat_threshold:
                reasons.append("category_delta")

        if miss_delta >= missing_threshold:
            reasons.append("missing_rate")

        results.append(
            {
                "feature_name": col,
                "psi": psi_val,
                "ks_pvalue": ks_pval,
                "category_delta": cat_delta,
                "missing_rate_delta": round(miss_delta, 6),
                "drift_status": "drift" if reasons else "ok",
                "reasons": ";".join(reasons) if reasons else "none",
            }
        )

    return results
