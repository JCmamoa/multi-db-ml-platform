-- =============================================================================
-- Database 2: raw_db (Raw / Bronze Layer)
-- Role: Immutable, minimally typed normalized records for audit and replay.
-- =============================================================================

CREATE OR REPLACE FUNCTION enforce_append_only()
RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION 'Append-only table % rejects % operations', TG_TABLE_NAME, TG_OP;
END;
$$ LANGUAGE plpgsql;

CREATE TABLE IF NOT EXISTS raw_records (
    source_id           TEXT NOT NULL,
    batch_id            TEXT NOT NULL,
    record_hash         TEXT NOT NULL,
    customer_id         TEXT NOT NULL,
    tenure_months       DOUBLE PRECISION,
    monthly_charges     DOUBLE PRECISION,
    total_charges       DOUBLE PRECISION,
    support_tickets     DOUBLE PRECISION,
    contract_months     DOUBLE PRECISION,
    plan_type           TEXT,
    payment_method      TEXT,
    region              TEXT,
    churn               SMALLINT CHECK (churn IN (0, 1)),
    schema_version      TEXT NOT NULL DEFAULT '1.0',
    normalized_at       TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (source_id, batch_id, record_hash)
);

CREATE INDEX IF NOT EXISTS idx_raw_records_source_batch
    ON raw_records (source_id, batch_id);

CREATE INDEX IF NOT EXISTS idx_raw_records_normalized_at
    ON raw_records (normalized_at DESC);

CREATE TABLE IF NOT EXISTS raw_dlq_events (
    dlq_id              BIGSERIAL PRIMARY KEY,
    source_id           TEXT NOT NULL,
    batch_id            TEXT NOT NULL,
    row_number          BIGINT,
    error_type          TEXT NOT NULL,
    error_message       TEXT NOT NULL,
    raw_payload         JSONB,
    routed_at           TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE INDEX IF NOT EXISTS idx_raw_dlq_source_batch
    ON raw_dlq_events (source_id, batch_id);

CREATE TABLE IF NOT EXISTS raw_reprocessing_history (
    reprocess_id        BIGSERIAL PRIMARY KEY,
    source_id           TEXT NOT NULL,
    batch_id            TEXT NOT NULL,
    reason              TEXT NOT NULL,
    triggered_by        TEXT NOT NULL,
    triggered_at        TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

DROP TRIGGER IF EXISTS trg_raw_records_append_only ON raw_records;
CREATE TRIGGER trg_raw_records_append_only
    BEFORE UPDATE OR DELETE ON raw_records
    FOR EACH ROW EXECUTE FUNCTION enforce_append_only();

DROP TRIGGER IF EXISTS trg_raw_dlq_append_only ON raw_dlq_events;
CREATE TRIGGER trg_raw_dlq_append_only
    BEFORE UPDATE OR DELETE ON raw_dlq_events
    FOR EACH ROW EXECUTE FUNCTION enforce_append_only();
