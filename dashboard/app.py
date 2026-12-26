"""Streamlit dashboard reading EXCLUSIVELY from cleansing_db (never extracted_db/raw_db)."""

from __future__ import annotations

import json
import os
from pathlib import Path

import pandas as pd
import streamlit as st

from exporters.async_exporter import diff_runs
from processing.integrations import RedisCacheClient
from processing.storage import ThreeDBStore, fetch_dicts

st.set_page_config(
    page_title="Multi-DB ML Platform Dashboard",
    layout="wide",
)

DATA_DIR = Path(os.environ.get("DATA_DIR", "runtime_data"))
store = ThreeDBStore.from_env(DATA_DIR)
cache = RedisCacheClient.from_env()

st.title("Multi-DB Data Pipeline & ML Platform")
st.caption(
    f"Backend: `{store.backend}`  |  Reads exclusively from `cleansing_db` "
    "(Curated / Silver + Gold). Zero direct access to `extracted_db` or `raw_db`."
)

if store.backend == "sqlite" and not store.cleansing_path.exists():
    st.warning("No cleansing_db found yet. Run `make demo` first to generate the synthetic end-to-end dataset.")
    st.stop()

manifests = None
if cache is not None:
    try:
        manifests = cache.get_json("mdmp:manifests:all")
    except Exception:
        manifests = None

if manifests is None:
    with store.connect_cleansing() as conn:
        manifests = fetch_dicts(
            conn,
            "SELECT * FROM cleansing_run_manifest ORDER BY created_at DESC",
        )
    if cache is not None and manifests:
        try:
            cache.set_json("mdmp:manifests:all", manifests, ttl_seconds=30)
        except Exception:
            pass

if not manifests:
    st.warning("cleansing_run_manifest is empty. Execute `make demo` to populate runs.")
    st.stop()

promoted = [m for m in manifests if m["status"] == "promoted"]
active = promoted[0] if promoted else manifests[0]

st.success(
    f"ACTIVE PROMOTED RUN  |  pipeline_version: `{active['pipeline_version']}`  |  "
    f"run_id: `{active['run_id']}`  |  status: `{active['status'].upper()}`  |  "
    f"cleaning_rule: `{active['cleaning_rule']}`"
)

run_labels = [f"{m['pipeline_version']} / {m['run_id']} ({m['status']})" for m in manifests]
col_sel1, col_sel2 = st.columns(2)
with col_sel1:
    sel_primary_idx = st.selectbox("Inspect Run", range(len(manifests)), format_func=lambda i: run_labels[i])
with col_sel2:
    default_cmp = min(1, len(manifests) - 1)
    sel_cmp_idx = st.selectbox(
        "Compare Against (Historical Diff)",
        range(len(manifests)),
        index=default_cmp,
        format_func=lambda i: run_labels[i],
    )

primary = manifests[sel_primary_idx]
compare = manifests[sel_cmp_idx]

tab_health, tab_var, tab_ml, tab_diff, tab_exports = st.tabs(
    ["Volume & Health", "Extraction Variations", "ML Metrics & Drift", "Run Diff", "Exports & Audit"]
)

with tab_health:
    c1, c2, c3, c4 = st.columns(4)
    c1.metric("Rows Input (Bronze)", f"{primary['rows_input']:,}")
    c2.metric("Rows Output (Curated)", f"{primary['rows_output']:,}")
    c3.metric("DLQ Quarantined", f"{primary['rows_dlq']:,}")
    c4.metric("Duplicates Removed", f"{primary['duplicates_removed']:,}")
    st.subheader("Run Lifecycle Registry")
    st.dataframe(pd.DataFrame(manifests), use_container_width=True)

with store.connect_cleansing() as conn:
    variations = fetch_dicts(
        conn,
        """
        SELECT * FROM extraction_variation_matrix
        WHERE run_id = ? AND pipeline_version = ?
        ORDER BY source_id, cleaning_rule
        """,
        (primary["run_id"], primary["pipeline_version"]),
    )
    ml_metrics = fetch_dicts(
        conn,
        """
        SELECT evaluation_scope, metric_name, metric_value, threshold_used
        FROM ml_evaluation_metrics
        WHERE run_id = ? AND pipeline_version = ?
        ORDER BY evaluation_scope, metric_name
        """,
        (primary["run_id"], primary["pipeline_version"]),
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
        (primary["run_id"], primary["pipeline_version"]),
    )
    attr_rows = fetch_dicts(
        conn,
        """
        SELECT feature_name, importance_mean, importance_std, method
        FROM ml_feature_attributions
        WHERE run_id = ? AND pipeline_version = ?
        ORDER BY importance_mean DESC
        """,
        (primary["run_id"], primary["pipeline_version"]),
    )

with tab_var:
    st.subheader("Extraction Variation Matrix")
    st.dataframe(pd.DataFrame(variations), use_container_width=True)

with tab_ml:
    st.subheader("Model Evaluation Metrics")
    mdf = pd.DataFrame(ml_metrics)
    if not mdf.empty:
        pivot = mdf.pivot_table(index="evaluation_scope", columns="metric_name", values="metric_value")
        st.dataframe(pivot, use_container_width=True)
    col_d, col_a = st.columns(2)
    with col_d:
        st.subheader("Distribution Drift (PSI / KS)")
        st.dataframe(pd.DataFrame(drift_rows), use_container_width=True)
    with col_a:
        st.subheader("Permutation Feature Attributions")
        adf = pd.DataFrame(attr_rows)
        if not adf.empty:
            st.bar_chart(adf.set_index("feature_name")["importance_mean"])

with tab_diff:
    st.subheader("Side-by-Side Run Comparison")
    diff = diff_runs(
        store,
        (compare["pipeline_version"], compare["run_id"]),
        (primary["pipeline_version"], primary["run_id"]),
    )
    st.json(diff)

with tab_exports:
    st.subheader("Async Export Bundles & Sidecar Manifests")
    exports_dir = DATA_DIR / "exports"
    manifest_files = sorted(exports_dir.glob("*.manifest.json")) if exports_dir.exists() else []
    if not manifest_files:
        st.info("No export bundles found yet.")
    for mf in manifest_files:
        data = json.loads(mf.read_text(encoding="utf-8"))
        st.json(data)
        xlsx_file = exports_dir / data["xlsx_file"]
        if xlsx_file.exists():
            st.download_button(
                label=f"Download {data['xlsx_file']}",
                data=xlsx_file.read_bytes(),
                file_name=data["xlsx_file"],
                mime="application/vnd.openxmlformats-officedocument.spreadsheetml.sheet",
            )
