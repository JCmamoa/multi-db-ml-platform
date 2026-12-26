"""Isolated end-to-end smoke test covering all 3 DBs, ML, promotion gate, exports, and diffing."""

from __future__ import annotations

import json
import zipfile
from pathlib import Path
from xml.etree import ElementTree as ET

from processing.run_demo import run_demo
from processing.storage import ThreeDBStore


def test_full_three_db_pipeline_smoke(tmp_path: Path) -> None:
    summary = run_demo(tmp_path / "rt", seed=42, scale=0.35)

    # All 3 isolated DB files exist separately
    store = ThreeDBStore(tmp_path / "rt")
    assert store.extracted_path.exists()
    assert store.raw_path.exists()
    assert store.cleansing_path.exists()

    # DLQ captured injected malformed rows; IBM leakage columns stripped
    ibm = next(s for s in summary["ingestion"] if s["source_id"] == "ibm_telco")
    assert set(ibm["blocked_leakage_columns"]) >= {"Churn Score", "Churn Reason", "Churn Label", "Customer Status"}
    assert sum(s["rows_rejected"] for s in summary["ingestion"]) > 0

    # Append-only lifecycle: v1.0.0 deprecated when v1.1.0 promoted
    with store.connect_cleansing() as conn:
        statuses = {
            r["pipeline_version"]: r["status"]
            for r in conn.execute("SELECT pipeline_version, status FROM cleansing_run_manifest").fetchall()
        }
    assert statuses == {"1.0.0": "deprecated", "1.1.0": "promoted"}

    # Exported multi-sheet .xlsx is a valid zip archive with all 4 required sheets
    xlsx_path = Path(summary["export"]["xlsx_path"])
    assert xlsx_path.exists()
    with zipfile.ZipFile(xlsx_path, "r") as zf:
        wb_xml = zf.read("xl/workbook.xml")
        root = ET.fromstring(wb_xml)
        sheet_names = [
            el.attrib["name"]
            for el in root.findall(".//{http://schemas.openxmlformats.org/spreadsheetml/2006/main}sheet")
        ]
    assert sheet_names == [
        "Executive_Summary",
        "Extraction_Variations",
        "ML_Predictions_Sample",
        "Run_Audit",
    ]

    # Sidecar manifest records lineage
    manifest = json.loads(Path(summary["export"]["manifest_path"]).read_text(encoding="utf-8"))
    assert manifest["run_id"] == "run_20261226_002"
    assert manifest["pipeline_version"] == "1.1.0"
    assert manifest["filter_hash"]

    # Prometheus metrics and structured JSON logs emitted
    prom_text = Path(summary["metrics_prom_path"]).read_text(encoding="utf-8")
    assert "mdmp_ingest_rows_received_total" in prom_text
    assert "mdmp_ml_holdout_pr_auc" in prom_text
    assert Path(summary["events_log_path"]).exists()

    # Run diff reports both runs
    assert summary["run_diff"]["run_a"]["status"] == "deprecated"
    assert summary["run_diff"]["run_b"]["status"] == "promoted"
