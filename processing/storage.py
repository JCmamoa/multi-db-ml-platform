"""Three isolated databases manager (SQLite for local/CI, PostgreSQL DDL parity).

Enforces physical separation between:
- extracted_db (Staging / Landing)
- raw_db       (Raw / Bronze)
- cleansing_db (Curated / Silver + Gold + ML outputs)

No cross-database joins or shared connection objects are permitted.
"""

from __future__ import annotations

import os
import sqlite3
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

CLEANSING_TABLES: tuple[str, ...] = (
    "cleansing_run_manifest",
    "cleansed_records",
    "cleansed_features",
    "extraction_variation_matrix",
)

ML_OUTPUT_TABLES: tuple[str, ...] = (
    "ml_predictions",
    "ml_evaluation_metrics",
    "ml_drift_reports",
    "ml_feature_attributions",
)

VALID_STATUS_TRANSITIONS: dict[str, set[str]] = {
    "draft": {"validated"},
    "validated": {"promoted", "deprecated"},
    "promoted": {"deprecated"},
    "deprecated": set(),
}

EXTRACTED_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS extracted_batches (
    batch_id             TEXT PRIMARY KEY,
    source_id            TEXT NOT NULL,
    source_uri           TEXT NOT NULL,
    file_checksum_sha256 TEXT NOT NULL,
    chunk_size           INTEGER NOT NULL CHECK (chunk_size > 0),
    rows_received        INTEGER NOT NULL DEFAULT 0 CHECK (rows_received >= 0),
    rows_rejected        INTEGER NOT NULL DEFAULT 0 CHECK (rows_rejected >= 0),
    ingested_at          TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);
CREATE INDEX IF NOT EXISTS idx_extracted_batches_source_time
    ON extracted_batches (source_id, ingested_at);

CREATE TABLE IF NOT EXISTS extracted_records (
    batch_id         TEXT NOT NULL,
    source_id        TEXT NOT NULL,
    row_number       INTEGER NOT NULL,
    payload_json     TEXT NOT NULL,
    payload_checksum TEXT NOT NULL,
    ingested_at      TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    PRIMARY KEY (batch_id, source_id, row_number)
);
CREATE INDEX IF NOT EXISTS idx_extracted_records_source_batch
    ON extracted_records (source_id, batch_id);

CREATE TRIGGER IF NOT EXISTS trg_extracted_records_no_update
BEFORE UPDATE ON extracted_records
BEGIN
    SELECT RAISE(ABORT, 'Append-only table extracted_records rejects UPDATE');
END;
CREATE TRIGGER IF NOT EXISTS trg_extracted_records_no_delete
BEFORE DELETE ON extracted_records
BEGIN
    SELECT RAISE(ABORT, 'Append-only table extracted_records rejects DELETE');
END;
"""

RAW_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS raw_records (
    source_id       TEXT NOT NULL,
    batch_id        TEXT NOT NULL,
    record_hash     TEXT NOT NULL,
    customer_id     TEXT NOT NULL,
    tenure_months   REAL,
    monthly_charges REAL,
    total_charges   REAL,
    support_tickets REAL,
    contract_months REAL,
    plan_type       TEXT,
    payment_method  TEXT,
    region          TEXT,
    churn           INTEGER CHECK (churn IN (0, 1)),
    schema_version  TEXT NOT NULL DEFAULT '1.0',
    normalized_at   TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    PRIMARY KEY (source_id, batch_id, record_hash)
);
CREATE INDEX IF NOT EXISTS idx_raw_records_source_batch
    ON raw_records (source_id, batch_id);

CREATE TABLE IF NOT EXISTS raw_dlq_events (
    dlq_id        INTEGER PRIMARY KEY AUTOINCREMENT,
    source_id     TEXT NOT NULL,
    batch_id      TEXT NOT NULL,
    row_number    INTEGER,
    error_type    TEXT NOT NULL,
    error_message TEXT NOT NULL,
    raw_payload   TEXT,
    routed_at     TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);
CREATE INDEX IF NOT EXISTS idx_raw_dlq_source_batch
    ON raw_dlq_events (source_id, batch_id);

CREATE TABLE IF NOT EXISTS raw_reprocessing_history (
    reprocess_id INTEGER PRIMARY KEY AUTOINCREMENT,
    source_id    TEXT NOT NULL,
    batch_id     TEXT NOT NULL,
    reason       TEXT NOT NULL,
    triggered_by TEXT NOT NULL,
    triggered_at TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now'))
);

CREATE TRIGGER IF NOT EXISTS trg_raw_records_no_update
BEFORE UPDATE ON raw_records
BEGIN
    SELECT RAISE(ABORT, 'Append-only table raw_records rejects UPDATE');
END;
CREATE TRIGGER IF NOT EXISTS trg_raw_records_no_delete
BEFORE DELETE ON raw_records
BEGIN
    SELECT RAISE(ABORT, 'Append-only table raw_records rejects DELETE');
END;
CREATE TRIGGER IF NOT EXISTS trg_raw_dlq_no_update
BEFORE UPDATE ON raw_dlq_events
BEGIN
    SELECT RAISE(ABORT, 'Append-only table raw_dlq_events rejects UPDATE');
END;
CREATE TRIGGER IF NOT EXISTS trg_raw_dlq_no_delete
BEFORE DELETE ON raw_dlq_events
BEGIN
    SELECT RAISE(ABORT, 'Append-only table raw_dlq_events rejects DELETE');
END;
"""

CLEANSING_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS cleansing_run_manifest (
    run_id             TEXT NOT NULL,
    pipeline_version   TEXT NOT NULL,
    status             TEXT NOT NULL CHECK (status IN ('draft', 'validated', 'promoted', 'deprecated')),
    source_ids         TEXT NOT NULL,
    filter_hash        TEXT NOT NULL,
    cleaning_rule      TEXT NOT NULL,
    rows_input         INTEGER NOT NULL CHECK (rows_input >= 0),
    rows_output        INTEGER NOT NULL CHECK (rows_output >= 0),
    rows_dlq           INTEGER NOT NULL DEFAULT 0 CHECK (rows_dlq >= 0),
    duplicates_removed INTEGER NOT NULL DEFAULT 0 CHECK (duplicates_removed >= 0),
    notes              TEXT,
    created_at         TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    updated_at         TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    PRIMARY KEY (run_id, pipeline_version)
);
CREATE INDEX IF NOT EXISTS idx_manifest_run_version_status
    ON cleansing_run_manifest (run_id, pipeline_version, status);

CREATE TRIGGER IF NOT EXISTS trg_manifest_status_guard
BEFORE UPDATE OF status ON cleansing_run_manifest
WHEN NEW.status != OLD.status
 AND NOT (
     (OLD.status = 'draft' AND NEW.status = 'validated') OR
     (OLD.status = 'validated' AND NEW.status = 'promoted') OR
     (OLD.status = 'promoted' AND NEW.status = 'deprecated') OR
     (OLD.status = 'validated' AND NEW.status = 'deprecated')
 )
BEGIN
    SELECT RAISE(ABORT, 'Invalid run status transition');
END;

CREATE TRIGGER IF NOT EXISTS trg_manifest_no_delete
BEFORE DELETE ON cleansing_run_manifest
BEGIN
    SELECT RAISE(ABORT, 'Append-only table cleansing_run_manifest rejects DELETE');
END;

CREATE TABLE IF NOT EXISTS cleansed_records (
    run_id           TEXT NOT NULL,
    pipeline_version TEXT NOT NULL,
    record_hash      TEXT NOT NULL,
    source_id        TEXT NOT NULL,
    customer_id      TEXT NOT NULL,
    tenure_months    REAL,
    monthly_charges  REAL,
    total_charges    REAL,
    support_tickets  REAL,
    contract_months  REAL,
    plan_type        TEXT,
    payment_method   TEXT,
    region           TEXT,
    churn            INTEGER CHECK (churn IN (0, 1)),
    cleaning_rule    TEXT NOT NULL,
    created_at       TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    PRIMARY KEY (run_id, pipeline_version, record_hash)
);
CREATE INDEX IF NOT EXISTS idx_cleansed_records_run_version_source
    ON cleansed_records (run_id, pipeline_version, source_id);

CREATE TABLE IF NOT EXISTS cleansed_features (
    run_id            TEXT NOT NULL,
    pipeline_version  TEXT NOT NULL,
    record_hash       TEXT NOT NULL,
    source_id         TEXT NOT NULL,
    split_role        TEXT NOT NULL CHECK (split_role IN ('train', 'test', 'external')),
    tenure_months     REAL,
    monthly_charges   REAL,
    total_charges     REAL,
    charge_per_tenure REAL,
    support_tickets   REAL,
    contract_months   REAL,
    plan_type         TEXT,
    payment_method    TEXT,
    region            TEXT,
    churn             INTEGER CHECK (churn IN (0, 1)),
    created_at        TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    PRIMARY KEY (run_id, pipeline_version, record_hash)
);
CREATE INDEX IF NOT EXISTS idx_cleansed_features_run_version_split
    ON cleansed_features (run_id, pipeline_version, split_role);

CREATE TABLE IF NOT EXISTS extraction_variation_matrix (
    run_id              TEXT NOT NULL,
    pipeline_version    TEXT NOT NULL,
    source_id           TEXT NOT NULL,
    extraction_profile  TEXT NOT NULL,
    filter_hash         TEXT NOT NULL,
    cleaning_rule       TEXT NOT NULL,
    row_count           INTEGER NOT NULL CHECK (row_count >= 0),
    null_rate           REAL NOT NULL CHECK (null_rate >= 0 AND null_rate <= 1),
    duplicate_delta     INTEGER NOT NULL,
    churn_rate          REAL,
    baseline_row_delta  INTEGER NOT NULL,
    baseline_null_delta REAL NOT NULL,
    computed_at         TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    PRIMARY KEY (run_id, pipeline_version, source_id, extraction_profile, filter_hash, cleaning_rule)
);
CREATE INDEX IF NOT EXISTS idx_variation_matrix_run_version
    ON extraction_variation_matrix (run_id, pipeline_version, source_id);

CREATE TABLE IF NOT EXISTS ml_predictions (
    run_id            TEXT NOT NULL,
    pipeline_version  TEXT NOT NULL,
    model_id          TEXT NOT NULL,
    model_version     TEXT NOT NULL,
    training_run_id   TEXT NOT NULL,
    record_hash       TEXT NOT NULL,
    source_id         TEXT NOT NULL,
    split_role        TEXT NOT NULL,
    churn_probability REAL NOT NULL CHECK (churn_probability >= 0 AND churn_probability <= 1),
    churn_prediction  INTEGER NOT NULL CHECK (churn_prediction IN (0, 1)),
    risk_band         TEXT NOT NULL CHECK (risk_band IN ('low', 'medium', 'high')),
    threshold_used    REAL NOT NULL,
    scored_at         TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    PRIMARY KEY (run_id, pipeline_version, model_id, model_version, record_hash)
);
CREATE INDEX IF NOT EXISTS idx_ml_predictions_run_version
    ON ml_predictions (run_id, pipeline_version, model_id, model_version);

CREATE TABLE IF NOT EXISTS ml_evaluation_metrics (
    run_id           TEXT NOT NULL,
    pipeline_version TEXT NOT NULL,
    model_id         TEXT NOT NULL,
    model_version    TEXT NOT NULL,
    training_run_id  TEXT NOT NULL,
    evaluation_scope TEXT NOT NULL,
    metric_name      TEXT NOT NULL,
    metric_value     REAL NOT NULL,
    threshold_used   REAL,
    evaluated_at     TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    PRIMARY KEY (run_id, pipeline_version, model_id, model_version, evaluation_scope, metric_name)
);
CREATE INDEX IF NOT EXISTS idx_ml_metrics_run_version
    ON ml_evaluation_metrics (run_id, pipeline_version, evaluation_scope);

CREATE TABLE IF NOT EXISTS ml_drift_reports (
    run_id             TEXT NOT NULL,
    pipeline_version   TEXT NOT NULL,
    model_id           TEXT NOT NULL,
    model_version      TEXT NOT NULL,
    training_run_id    TEXT NOT NULL,
    comparison_scope   TEXT NOT NULL,
    feature_name       TEXT NOT NULL,
    psi                REAL,
    ks_pvalue          REAL,
    category_delta     REAL,
    missing_rate_delta REAL,
    drift_status       TEXT NOT NULL CHECK (drift_status IN ('ok', 'drift', 'missing')),
    reasons            TEXT,
    evaluated_at       TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    PRIMARY KEY (run_id, pipeline_version, model_id, model_version, comparison_scope, feature_name)
);
CREATE INDEX IF NOT EXISTS idx_ml_drift_run_version
    ON ml_drift_reports (run_id, pipeline_version, comparison_scope, drift_status);

CREATE TABLE IF NOT EXISTS ml_feature_attributions (
    run_id           TEXT NOT NULL,
    pipeline_version TEXT NOT NULL,
    model_id         TEXT NOT NULL,
    model_version    TEXT NOT NULL,
    training_run_id  TEXT NOT NULL,
    feature_name     TEXT NOT NULL,
    importance_mean  REAL NOT NULL,
    importance_std   REAL NOT NULL DEFAULT 0,
    method           TEXT NOT NULL,
    computed_at      TEXT NOT NULL DEFAULT (strftime('%Y-%m-%dT%H:%M:%fZ', 'now')),
    PRIMARY KEY (run_id, pipeline_version, model_id, model_version, feature_name)
);
CREATE INDEX IF NOT EXISTS idx_ml_attr_run_version
    ON ml_feature_attributions (run_id, pipeline_version, model_id, model_version);

CREATE TRIGGER IF NOT EXISTS trg_cleansed_records_no_update
BEFORE UPDATE ON cleansed_records
BEGIN SELECT RAISE(ABORT, 'Append-only table cleansed_records rejects UPDATE'); END;
CREATE TRIGGER IF NOT EXISTS trg_cleansed_records_no_delete
BEFORE DELETE ON cleansed_records
BEGIN SELECT RAISE(ABORT, 'Append-only table cleansed_records rejects DELETE'); END;

CREATE TRIGGER IF NOT EXISTS trg_cleansed_features_no_update
BEFORE UPDATE ON cleansed_features
BEGIN SELECT RAISE(ABORT, 'Append-only table cleansed_features rejects UPDATE'); END;
CREATE TRIGGER IF NOT EXISTS trg_cleansed_features_no_delete
BEFORE DELETE ON cleansed_features
BEGIN SELECT RAISE(ABORT, 'Append-only table cleansed_features rejects DELETE'); END;

CREATE TRIGGER IF NOT EXISTS trg_variation_matrix_no_update
BEFORE UPDATE ON extraction_variation_matrix
BEGIN SELECT RAISE(ABORT, 'Append-only table extraction_variation_matrix rejects UPDATE'); END;
CREATE TRIGGER IF NOT EXISTS trg_variation_matrix_no_delete
BEFORE DELETE ON extraction_variation_matrix
BEGIN SELECT RAISE(ABORT, 'Append-only table extraction_variation_matrix rejects DELETE'); END;

CREATE TRIGGER IF NOT EXISTS trg_ml_predictions_no_update
BEFORE UPDATE ON ml_predictions
BEGIN SELECT RAISE(ABORT, 'Append-only table ml_predictions rejects UPDATE'); END;
CREATE TRIGGER IF NOT EXISTS trg_ml_predictions_no_delete
BEFORE DELETE ON ml_predictions
BEGIN SELECT RAISE(ABORT, 'Append-only table ml_predictions rejects DELETE'); END;

CREATE TRIGGER IF NOT EXISTS trg_ml_metrics_no_update
BEFORE UPDATE ON ml_evaluation_metrics
BEGIN SELECT RAISE(ABORT, 'Append-only table ml_evaluation_metrics rejects UPDATE'); END;
CREATE TRIGGER IF NOT EXISTS trg_ml_metrics_no_delete
BEFORE DELETE ON ml_evaluation_metrics
BEGIN SELECT RAISE(ABORT, 'Append-only table ml_evaluation_metrics rejects DELETE'); END;

CREATE TRIGGER IF NOT EXISTS trg_ml_drift_no_update
BEFORE UPDATE ON ml_drift_reports
BEGIN SELECT RAISE(ABORT, 'Append-only table ml_drift_reports rejects UPDATE'); END;
CREATE TRIGGER IF NOT EXISTS trg_ml_drift_no_delete
BEFORE DELETE ON ml_drift_reports
BEGIN SELECT RAISE(ABORT, 'Append-only table ml_drift_reports rejects DELETE'); END;

CREATE TRIGGER IF NOT EXISTS trg_ml_attr_no_update
BEFORE UPDATE ON ml_feature_attributions
BEGIN SELECT RAISE(ABORT, 'Append-only table ml_feature_attributions rejects UPDATE'); END;
CREATE TRIGGER IF NOT EXISTS trg_ml_attr_no_delete
BEFORE DELETE ON ml_feature_attributions
BEGIN SELECT RAISE(ABORT, 'Append-only table ml_feature_attributions rejects DELETE'); END;
"""


class ThreeDBStore:
    """Manages three separate database files (isolated connections & schemas)."""

    def __init__(self, data_dir: Path | str | None = None) -> None:
        base = Path(data_dir or os.environ.get("DATA_DIR", "runtime_data"))
        self.data_dir = base
        self.db_dir = base / "dbs"
        self.db_dir.mkdir(parents=True, exist_ok=True)
        self.extracted_path = self.db_dir / "extracted_db.sqlite"
        self.raw_path = self.db_dir / "raw_db.sqlite"
        self.cleansing_path = self.db_dir / "cleansing_db.sqlite"

    def init_all(self) -> None:
        """Create schemas, composite PKs, indexes, and triggers in all three DBs."""
        with self.connect_extracted() as conn:
            conn.executescript(EXTRACTED_SCHEMA_SQL)
        with self.connect_raw() as conn:
            conn.executescript(RAW_SCHEMA_SQL)
        with self.connect_cleansing() as conn:
            conn.executescript(CLEANSING_SCHEMA_SQL)

    @staticmethod
    def _open(path: Path) -> sqlite3.Connection:
        conn = sqlite3.connect(str(path), timeout=30.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        return conn

    @contextmanager
    def connect_extracted(self) -> Iterator[sqlite3.Connection]:
        conn = self._open(self.extracted_path)
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    @contextmanager
    def connect_raw(self) -> Iterator[sqlite3.Connection]:
        conn = self._open(self.raw_path)
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    @contextmanager
    def connect_cleansing(self) -> Iterator[sqlite3.Connection]:
        conn = self._open(self.cleansing_path)
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    def db_sizes(self) -> dict[str, int]:
        return {
            "extracted_db": self.extracted_path.stat().st_size if self.extracted_path.exists() else 0,
            "raw_db": self.raw_path.stat().st_size if self.raw_path.exists() else 0,
            "cleansing_db": self.cleansing_path.stat().st_size if self.cleansing_path.exists() else 0,
        }


def fetch_dicts(conn: sqlite3.Connection, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    rows = conn.execute(sql, params).fetchall()
    return [dict(r) for r in rows]
