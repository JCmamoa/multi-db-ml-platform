-- =============================================================================
-- Database 1: extracted_db (Staging / Landing Layer)
-- Role: Append-only mirror of raw payloads from Kaggle, IBM, and open gov feeds.
-- =============================================================================

CREATE OR REPLACE FUNCTION enforce_append_only()
RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION 'Append-only table % rejects % operations', TG_TABLE_NAME, TG_OP;
END;
$$ LANGUAGE plpgsql;

CREATE TABLE IF NOT EXISTS extracted_batches (
    batch_id            TEXT PRIMARY KEY,
    source_id           TEXT NOT NULL,
    source_uri          TEXT NOT NULL,
    file_checksum_sha256 TEXT NOT NULL,
    chunk_size          INTEGER NOT NULL CHECK (chunk_size > 0),
    rows_received       BIGINT NOT NULL DEFAULT 0 CHECK (rows_received >= 0),
    rows_rejected       BIGINT NOT NULL DEFAULT 0 CHECK (rows_rejected >= 0),
    ingested_at         TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_extracted_batches_source_time
    ON extracted_batches (source_id, ingested_at DESC);

CREATE TABLE IF NOT EXISTS extracted_records (
    batch_id            TEXT NOT NULL,
    source_id           TEXT NOT NULL,
    row_number          BIGINT NOT NULL,
    payload_json        JSONB NOT NULL,
    payload_checksum    TEXT NOT NULL,
    ingested_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (batch_id, source_id, row_number, ingested_at)
) PARTITION BY RANGE (ingested_at);

CREATE TABLE IF NOT EXISTS extracted_records_default
    PARTITION OF extracted_records DEFAULT;

CREATE INDEX IF NOT EXISTS idx_extracted_records_source_batch
    ON extracted_records (source_id, batch_id);

DROP TRIGGER IF EXISTS trg_extracted_records_append_only ON extracted_records;
CREATE TRIGGER trg_extracted_records_append_only
    BEFORE UPDATE OR DELETE ON extracted_records
    FOR EACH ROW EXECUTE FUNCTION enforce_append_only();
