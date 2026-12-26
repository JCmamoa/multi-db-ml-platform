"""Contract tests enforcing run_id + pipeline_version, append-only triggers, and lifecycle guards."""

from __future__ import annotations

import sqlite3
from pathlib import Path

import pytest

from processing.storage import CLEANSING_TABLES, ML_OUTPUT_TABLES, ThreeDBStore

REPO_ROOT = Path(__file__).resolve().parents[1]


def test_every_cleansing_and_ml_table_leads_with_run_id_and_pipeline_version(tmp_path: Path) -> None:
    store = ThreeDBStore(tmp_path)
    store.init_all()
    with store.connect_cleansing() as conn:
        for table in CLEANSING_TABLES + ML_OUTPUT_TABLES:
            cols_info = conn.execute(f"PRAGMA table_info({table})").fetchall()
            col_names = [r["name"] for r in cols_info]
            assert "run_id" in col_names, f"{table} missing run_id"
            assert "pipeline_version" in col_names, f"{table} missing pipeline_version"

            pk_cols = [r["name"] for r in sorted((r for r in cols_info if r["pk"] > 0), key=lambda r: r["pk"])]
            assert pk_cols[:2] == ["run_id", "pipeline_version"], f"{table} PK must lead with (run_id, pipeline_version), got {pk_cols}"

            if table in ML_OUTPUT_TABLES:
                for required in ("model_id", "model_version", "training_run_id"):
                    assert required in col_names, f"ML table {table} missing {required}"


def test_append_only_blocks_update_and_delete(tmp_path: Path) -> None:
    store = ThreeDBStore(tmp_path)
    store.init_all()

    with store.connect_cleansing() as conn:
        conn.execute(
            """
            INSERT INTO cleansed_records (run_id, pipeline_version, record_hash, source_id, customer_id, cleaning_rule)
            VALUES ('r1', '1.0.0', 'abc', 'kaggle_telco', 'C-1', 'baseline_strict')
            """
        )
        with pytest.raises(sqlite3.IntegrityError, match="Append-only"):
            conn.execute("UPDATE cleansed_records SET customer_id = 'C-2' WHERE run_id = 'r1'")
        with pytest.raises(sqlite3.IntegrityError, match="Append-only"):
            conn.execute("DELETE FROM cleansed_records WHERE run_id = 'r1'")


def test_run_status_lifecycle_guard_rejects_invalid_transitions(tmp_path: Path) -> None:
    store = ThreeDBStore(tmp_path)
    store.init_all()

    with store.connect_cleansing() as conn:
        conn.execute(
            """
            INSERT INTO cleansing_run_manifest (
                run_id, pipeline_version, status, source_ids, filter_hash, cleaning_rule,
                rows_input, rows_output
            ) VALUES ('r1', '1.0.0', 'draft', 'kaggle_telco', 'fh1', 'baseline_strict', 10, 10)
            """
        )
        # Cannot skip validated
        with pytest.raises(sqlite3.IntegrityError, match="Invalid run status transition"):
            conn.execute(
                "UPDATE cleansing_run_manifest SET status = 'promoted' WHERE run_id = 'r1' AND pipeline_version = '1.0.0'"
            )
        # Valid path: draft -> validated -> promoted -> deprecated
        conn.execute("UPDATE cleansing_run_manifest SET status = 'validated' WHERE run_id = 'r1'")
        conn.execute("UPDATE cleansing_run_manifest SET status = 'promoted' WHERE run_id = 'r1'")
        # Cannot roll back to draft
        with pytest.raises(sqlite3.IntegrityError, match="Invalid run status transition"):
            conn.execute("UPDATE cleansing_run_manifest SET status = 'draft' WHERE run_id = 'r1'")
        conn.execute("UPDATE cleansing_run_manifest SET status = 'deprecated' WHERE run_id = 'r1'")
        # Cannot delete manifest row
        with pytest.raises(sqlite3.IntegrityError, match="Append-only"):
            conn.execute("DELETE FROM cleansing_run_manifest WHERE run_id = 'r1'")


def test_postgres_ddl_files_cover_required_contracts() -> None:
    sql_dir = REPO_ROOT / "infra" / "sql"
    extracted = (sql_dir / "001_extracted_db.sql").read_text(encoding="utf-8")
    raw = (sql_dir / "002_raw_db.sql").read_text(encoding="utf-8")
    cleansing = (sql_dir / "003_cleansing_db.sql").read_text(encoding="utf-8")

    assert "PARTITION BY RANGE (ingested_at)" in extracted
    assert "PRIMARY KEY (source_id, batch_id, record_hash)" in raw
    for table in CLEANSING_TABLES + ML_OUTPUT_TABLES:
        assert f"CREATE TABLE IF NOT EXISTS {table}" in cleansing
    assert "enforce_run_status_lifecycle" in cleansing
    assert "PARTITION BY HASH (run_id)" in cleansing
