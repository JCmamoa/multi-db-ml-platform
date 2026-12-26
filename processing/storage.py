"""Three isolated databases manager (SQLite local/CI + PostgreSQL 16 via psycopg v3).

Enforces physical separation between:
- extracted_db (Staging / Landing)
- raw_db       (Raw / Bronze)
- cleansing_db (Curated / Silver + Gold + ML outputs)

No cross-database joins or shared connection objects are permitted.
"""

from __future__ import annotations

import os
import re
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

REPO_ROOT = Path(__file__).resolve().parents[1]
SQL_DIR = REPO_ROOT / "infra" / "sql"

_INSERT_OR_IGNORE_RE = re.compile(r"\bINSERT\s+OR\s+IGNORE\s+INTO\b", flags=re.IGNORECASE)
_STRFTIME_NOW_RE = re.compile(r"strftime\(\s*'%Y-%m-%dT%H:%M:%fZ'\s*,\s*'now'\s*\)", flags=re.IGNORECASE)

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
    baseline_null_delta DOUBLE PRECISION NOT NULL,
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


def translate_sql_for_postgres(sql: str) -> str:
    """Translate portable repository SQL (SQLite-style) to PostgreSQL syntax."""
    translated = _STRFTIME_NOW_RE.sub("NOW()", sql)
    is_insert_ignore = bool(_INSERT_OR_IGNORE_RE.search(translated))
    if is_insert_ignore:
        translated = _INSERT_OR_IGNORE_RE.sub("INSERT INTO", translated)

    # Convert positional '?' placeholders outside single-quoted string literals to '%s'
    out: list[str] = []
    in_quote = False
    i = 0
    while i < len(translated):
        ch = translated[i]
        if ch == "'":
            out.append(ch)
            if in_quote and i + 1 < len(translated) and translated[i + 1] == "'":
                out.append("'")
                i += 2
                continue
            in_quote = not in_quote
        elif ch == "?" and not in_quote:
            out.append("%s")
        else:
            out.append(ch)
        i += 1

    pg_sql = "".join(out).rstrip()
    if is_insert_ignore and "ON CONFLICT" not in pg_sql.upper():
        has_semicolon = pg_sql.endswith(";")
        core = pg_sql[:-1].rstrip() if has_semicolon else pg_sql
        pg_sql = f"{core} ON CONFLICT DO NOTHING" + (";" if has_semicolon else "")
    return pg_sql


class PostgresRow(dict[str, Any]):
    """Hybrid row supporting both key lookup (row['col']) and positional index (row[0])."""

    def __init__(self, columns: list[str], values: tuple[Any, ...]) -> None:
        super().__init__(zip(columns, values, strict=True))
        self._values = values

    def __getitem__(self, key: Any) -> Any:
        if isinstance(key, int):
            return self._values[key]
        return super().__getitem__(key)


class PostgresCursorWrapper:
    """Thin DB-API cursor wrapper returning PostgresRow objects."""

    def __init__(self, raw_cursor: Any) -> None:
        self._cur = raw_cursor

    def _wrap_row(self, row: Any) -> Any:
        if row is None:
            return None
        if isinstance(row, dict):
            cols = list(row.keys())
            return PostgresRow(cols, tuple(row.values()))
        desc = getattr(self._cur, "description", None)
        if desc:
            cols = [d[0] for d in desc]
            return PostgresRow(cols, tuple(row))
        return row

    def fetchone(self) -> Any:
        return self._wrap_row(self._cur.fetchone())

    def fetchall(self) -> list[Any]:
        return [self._wrap_row(r) for r in self._cur.fetchall()]

    @property
    def rowcount(self) -> int:
        rc = getattr(self._cur, "rowcount", 0)
        return int(rc) if rc and rc > 0 else 0


class PostgresConnWrapper:
    """Adapts a psycopg v3 connection to the ThreeDBStore SQLite-compatible interface."""

    def __init__(self, raw_conn: Any) -> None:
        self._conn = raw_conn
        self.total_changes = 0

    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> PostgresCursorWrapper:
        pg_sql = translate_sql_for_postgres(sql)
        cur = self._conn.cursor()
        cur.execute(pg_sql, params)
        wrapped = PostgresCursorWrapper(cur)
        self.total_changes += wrapped.rowcount
        return wrapped

    def executemany(self, sql: str, seq_of_params: list[tuple[Any, ...]]) -> None:
        if not seq_of_params:
            return
        pg_sql = translate_sql_for_postgres(sql)
        cur = self._conn.cursor()
        # Execute rowcount-accurate loop for ON CONFLICT DO NOTHING inserts
        if "ON CONFLICT DO NOTHING" in pg_sql.upper():
            for params in seq_of_params:
                cur.execute(pg_sql, params)
                rc = getattr(cur, "rowcount", 0)
                if rc and rc > 0:
                    self.total_changes += int(rc)
        else:
            cur.executemany(pg_sql, seq_of_params)
            rc = getattr(cur, "rowcount", 0)
            if rc and rc > 0:
                self.total_changes += int(rc)

    def executescript(self, sql_script: str) -> None:
        cur = self._conn.cursor()
        cur.execute(sql_script)

    def commit(self) -> None:
        self._conn.commit()

    def rollback(self) -> None:
        self._conn.rollback()

    def close(self) -> None:
        self._conn.close()


class ThreeDBStore:
    """Manages three separate databases (isolated connections & schemas).

    Supports both:
    - ``backend="sqlite"``   (3 isolated SQLite files — zero-infra local & CI mode)
    - ``backend="postgres"`` (3 isolated PostgreSQL 16 DBs via psycopg v3)
    """

    def __init__(
        self,
        data_dir: Path | str | None = None,
        backend: str | None = None,
        extracted_db_url: str | None = None,
        raw_db_url: str | None = None,
        cleansing_db_url: str | None = None,
    ) -> None:
        self.backend = (backend or os.environ.get("STORAGE_BACKEND", "sqlite")).strip().lower()
        if self.backend not in {"sqlite", "postgres"}:
            raise ValueError(f"Unsupported STORAGE_BACKEND: {self.backend!r} (expected 'sqlite' or 'postgres')")

        base = Path(data_dir or os.environ.get("DATA_DIR", "runtime_data"))
        self.data_dir = base
        self.db_dir = base / "dbs"
        self.extracted_path = self.db_dir / "extracted_db.sqlite"
        self.raw_path = self.db_dir / "raw_db.sqlite"
        self.cleansing_path = self.db_dir / "cleansing_db.sqlite"

        self.extracted_db_url = extracted_db_url or os.environ.get("EXTRACTED_DB_URL", "")
        self.raw_db_url = raw_db_url or os.environ.get("RAW_DB_URL", "")
        self.cleansing_db_url = cleansing_db_url or os.environ.get("CLEANSING_DB_URL", "")

        if self.backend == "sqlite":
            self.db_dir.mkdir(parents=True, exist_ok=True)

    @classmethod
    def from_env(cls, data_dir: Path | str | None = None) -> ThreeDBStore:
        """Construct store using STORAGE_BACKEND and *_DB_URL environment variables."""
        return cls(data_dir=data_dir)

    def init_all(self) -> None:
        """Create schemas, composite PKs, indexes, and triggers in all three DBs."""
        if self.backend == "postgres":
            with self.connect_extracted() as conn:
                conn.executescript((SQL_DIR / "001_extracted_db.sql").read_text(encoding="utf-8"))
            with self.connect_raw() as conn:
                conn.executescript((SQL_DIR / "002_raw_db.sql").read_text(encoding="utf-8"))
            with self.connect_cleansing() as conn:
                conn.executescript((SQL_DIR / "003_cleansing_db.sql").read_text(encoding="utf-8"))
            return

        with self.connect_extracted() as conn:
            conn.executescript(EXTRACTED_SCHEMA_SQL)
        with self.connect_raw() as conn:
            conn.executescript(RAW_SCHEMA_SQL)
        with self.connect_cleansing() as conn:
            conn.executescript(CLEANSING_SCHEMA_SQL)

    @staticmethod
    def _open_sqlite(path: Path) -> sqlite3.Connection:
        conn = sqlite3.connect(str(path), timeout=30.0)
        conn.row_factory = sqlite3.Row
        conn.execute("PRAGMA journal_mode=WAL;")
        conn.execute("PRAGMA foreign_keys=ON;")
        return conn

    @staticmethod
    def _open_postgres(url: str, db_label: str) -> PostgresConnWrapper:
        if not url:
            raise ValueError(f"PostgreSQL URL not configured for {db_label}")
        try:
            import psycopg  # type: ignore[import-not-found]
        except ImportError as exc:
            raise RuntimeError(
                "psycopg is required for STORAGE_BACKEND=postgres. Install with: pip install 'psycopg[binary]>=3.2'"
            ) from exc
        raw_conn = psycopg.connect(url, connect_timeout=10)
        return PostgresConnWrapper(raw_conn)

    @contextmanager
    def _connect(self, sqlite_path: Path, pg_url: str, db_label: str) -> Iterator[Any]:
        conn: Any = (
            self._open_postgres(pg_url, db_label)
            if self.backend == "postgres"
            else self._open_sqlite(sqlite_path)
        )
        try:
            yield conn
            conn.commit()
        except Exception:
            conn.rollback()
            raise
        finally:
            conn.close()

    @contextmanager
    def connect_extracted(self) -> Iterator[Any]:
        with self._connect(self.extracted_path, self.extracted_db_url, "extracted_db") as conn:
            yield conn

    @contextmanager
    def connect_raw(self) -> Iterator[Any]:
        with self._connect(self.raw_path, self.raw_db_url, "raw_db") as conn:
            yield conn

    @contextmanager
    def connect_cleansing(self) -> Iterator[Any]:
        with self._connect(self.cleansing_path, self.cleansing_db_url, "cleansing_db") as conn:
            yield conn

    def db_sizes(self) -> dict[str, int]:
        if self.backend == "postgres":
            sizes: dict[str, int] = {}
            for label, ctx in (
                ("extracted_db", self.connect_extracted),
                ("raw_db", self.connect_raw),
                ("cleansing_db", self.connect_cleansing),
            ):
                with ctx() as conn:
                    row = conn.execute("SELECT pg_database_size(current_database())").fetchone()
                    sizes[label] = int(row[0]) if row else 0
            return sizes
        return {
            "extracted_db": self.extracted_path.stat().st_size if self.extracted_path.exists() else 0,
            "raw_db": self.raw_path.stat().st_size if self.raw_path.exists() else 0,
            "cleansing_db": self.cleansing_path.stat().st_size if self.cleansing_path.exists() else 0,
        }


def fetch_dicts(conn: Any, sql: str, params: tuple[Any, ...] = ()) -> list[dict[str, Any]]:
    rows = conn.execute(sql, params).fetchall()
    return [dict(r) for r in rows]
