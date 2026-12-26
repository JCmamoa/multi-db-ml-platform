-- =============================================================================
-- Database 3: cleansing_db (Curated / Silver + Gold Layer)
-- Role: Versioned cleansing outputs, variation matrix, run manifests, ML outputs.
-- Contract: EVERY table carries (run_id, pipeline_version) in PK & leading index.
-- =============================================================================

CREATE OR REPLACE FUNCTION enforce_append_only()
RETURNS TRIGGER AS $$
BEGIN
    RAISE EXCEPTION 'Append-only table % rejects % operations', TG_TABLE_NAME, TG_OP;
END;
$$ LANGUAGE plpgsql;

CREATE OR REPLACE FUNCTION enforce_run_status_lifecycle()
RETURNS TRIGGER AS $$
BEGIN
    IF NEW.status = OLD.status THEN
        RETURN NEW;
    END IF;

    IF (OLD.status = 'draft' AND NEW.status = 'validated')
       OR (OLD.status = 'validated' AND NEW.status = 'promoted')
       OR (OLD.status = 'promoted' AND NEW.status = 'deprecated')
       OR (OLD.status = 'validated' AND NEW.status = 'deprecated') THEN
        NEW.updated_at = NOW();
        RETURN NEW;
    END IF;

    RAISE EXCEPTION 'Invalid run status transition from % to % for run_id=% pipeline_version=%',
        OLD.status, NEW.status, OLD.run_id, OLD.pipeline_version;
END;
$$ LANGUAGE plpgsql;

-- -----------------------------------------------------------------------------
-- Run Manifest & Status Lifecycle
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS cleansing_run_manifest (
    run_id              TEXT NOT NULL,
    pipeline_version    TEXT NOT NULL,
    status              TEXT NOT NULL CHECK (status IN ('draft', 'validated', 'promoted', 'deprecated')),
    source_ids          TEXT NOT NULL,
    filter_hash         TEXT NOT NULL,
    cleaning_rule       TEXT NOT NULL,
    rows_input          BIGINT NOT NULL CHECK (rows_input >= 0),
    rows_output         BIGINT NOT NULL CHECK (rows_output >= 0),
    rows_dlq            BIGINT NOT NULL DEFAULT 0 CHECK (rows_dlq >= 0),
    duplicates_removed  BIGINT NOT NULL DEFAULT 0 CHECK (duplicates_removed >= 0),
    notes               TEXT,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (run_id, pipeline_version)
);

CREATE INDEX IF NOT EXISTS idx_manifest_run_version_status
    ON cleansing_run_manifest (run_id, pipeline_version, status);

DROP TRIGGER IF EXISTS trg_manifest_status_guard ON cleansing_run_manifest;
CREATE TRIGGER trg_manifest_status_guard
    BEFORE UPDATE ON cleansing_run_manifest
    FOR EACH ROW EXECUTE FUNCTION enforce_run_status_lifecycle();

-- -----------------------------------------------------------------------------
-- Silver / Gold Curated Tables (composite PK leading with run_id, pipeline_version)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS cleansed_records (
    run_id              TEXT NOT NULL,
    pipeline_version    TEXT NOT NULL,
    record_hash         TEXT NOT NULL,
    source_id           TEXT NOT NULL,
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
    cleaning_rule       TEXT NOT NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (run_id, pipeline_version, record_hash)
) PARTITION BY HASH (run_id);

CREATE TABLE IF NOT EXISTS cleansed_records_p0 PARTITION OF cleansed_records FOR VALUES WITH (MODULUS 4, REMAINDER 0);
CREATE TABLE IF NOT EXISTS cleansed_records_p1 PARTITION OF cleansed_records FOR VALUES WITH (MODULUS 4, REMAINDER 1);
CREATE TABLE IF NOT EXISTS cleansed_records_p2 PARTITION OF cleansed_records FOR VALUES WITH (MODULUS 4, REMAINDER 2);
CREATE TABLE IF NOT EXISTS cleansed_records_p3 PARTITION OF cleansed_records FOR VALUES WITH (MODULUS 4, REMAINDER 3);

CREATE INDEX IF NOT EXISTS idx_cleansed_records_run_version_source
    ON cleansed_records (run_id, pipeline_version, source_id);

CREATE TABLE IF NOT EXISTS cleansed_features (
    run_id              TEXT NOT NULL,
    pipeline_version    TEXT NOT NULL,
    record_hash         TEXT NOT NULL,
    source_id           TEXT NOT NULL,
    split_role          TEXT NOT NULL CHECK (split_role IN ('train', 'test', 'external')),
    tenure_months       DOUBLE PRECISION,
    monthly_charges     DOUBLE PRECISION,
    total_charges       DOUBLE PRECISION,
    charge_per_tenure   DOUBLE PRECISION,
    support_tickets     DOUBLE PRECISION,
    contract_months     DOUBLE PRECISION,
    plan_type           TEXT,
    payment_method      TEXT,
    region              TEXT,
    churn               SMALLINT CHECK (churn IN (0, 1)),
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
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
    row_count           BIGINT NOT NULL CHECK (row_count >= 0),
    null_rate           DOUBLE PRECISION NOT NULL CHECK (null_rate >= 0 AND null_rate <= 1),
    duplicate_delta     BIGINT NOT NULL,
    churn_rate          DOUBLE PRECISION,
    baseline_row_delta  BIGINT NOT NULL,
    baseline_null_delta DOUBLE PRECISION NOT NULL,
    computed_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (run_id, pipeline_version, source_id, extraction_profile, filter_hash, cleaning_rule)
);

CREATE INDEX IF NOT EXISTS idx_variation_matrix_run_version
    ON extraction_variation_matrix (run_id, pipeline_version, source_id);

-- -----------------------------------------------------------------------------
-- ML Output Tables (require run_id, pipeline_version, model_id, model_version, training_run_id)
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS ml_predictions (
    run_id              TEXT NOT NULL,
    pipeline_version    TEXT NOT NULL,
    model_id            TEXT NOT NULL,
    model_version       TEXT NOT NULL,
    training_run_id     TEXT NOT NULL,
    record_hash         TEXT NOT NULL,
    source_id           TEXT NOT NULL,
    split_role          TEXT NOT NULL,
    churn_probability   DOUBLE PRECISION NOT NULL CHECK (churn_probability >= 0 AND churn_probability <= 1),
    churn_prediction    SMALLINT NOT NULL CHECK (churn_prediction IN (0, 1)),
    risk_band           TEXT NOT NULL CHECK (risk_band IN ('low', 'medium', 'high')),
    threshold_used      DOUBLE PRECISION NOT NULL,
    scored_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (run_id, pipeline_version, model_id, model_version, record_hash)
) PARTITION BY HASH (run_id);

CREATE TABLE IF NOT EXISTS ml_predictions_p0 PARTITION OF ml_predictions FOR VALUES WITH (MODULUS 4, REMAINDER 0);
CREATE TABLE IF NOT EXISTS ml_predictions_p1 PARTITION OF ml_predictions FOR VALUES WITH (MODULUS 4, REMAINDER 1);
CREATE TABLE IF NOT EXISTS ml_predictions_p2 PARTITION OF ml_predictions FOR VALUES WITH (MODULUS 4, REMAINDER 2);
CREATE TABLE IF NOT EXISTS ml_predictions_p3 PARTITION OF ml_predictions FOR VALUES WITH (MODULUS 4, REMAINDER 3);

CREATE INDEX IF NOT EXISTS idx_ml_predictions_run_version
    ON ml_predictions (run_id, pipeline_version, model_id, model_version);

CREATE TABLE IF NOT EXISTS ml_evaluation_metrics (
    run_id              TEXT NOT NULL,
    pipeline_version    TEXT NOT NULL,
    model_id            TEXT NOT NULL,
    model_version       TEXT NOT NULL,
    training_run_id     TEXT NOT NULL,
    evaluation_scope    TEXT NOT NULL,
    metric_name         TEXT NOT NULL,
    metric_value        DOUBLE PRECISION NOT NULL,
    threshold_used      DOUBLE PRECISION,
    evaluated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (run_id, pipeline_version, model_id, model_version, evaluation_scope, metric_name)
);

CREATE INDEX IF NOT EXISTS idx_ml_metrics_run_version
    ON ml_evaluation_metrics (run_id, pipeline_version, evaluation_scope);

CREATE TABLE IF NOT EXISTS ml_drift_reports (
    run_id              TEXT NOT NULL,
    pipeline_version    TEXT NOT NULL,
    model_id            TEXT NOT NULL,
    model_version       TEXT NOT NULL,
    training_run_id     TEXT NOT NULL,
    comparison_scope    TEXT NOT NULL,
    feature_name        TEXT NOT NULL,
    psi                 DOUBLE PRECISION,
    ks_pvalue           DOUBLE PRECISION,
    category_delta      DOUBLE PRECISION,
    missing_rate_delta  DOUBLE PRECISION,
    drift_status        TEXT NOT NULL CHECK (drift_status IN ('ok', 'drift', 'missing')),
    reasons             TEXT,
    evaluated_at        TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (run_id, pipeline_version, model_id, model_version, comparison_scope, feature_name)
);

CREATE INDEX IF NOT EXISTS idx_ml_drift_run_version
    ON ml_drift_reports (run_id, pipeline_version, comparison_scope, drift_status);

CREATE TABLE IF NOT EXISTS ml_feature_attributions (
    run_id              TEXT NOT NULL,
    pipeline_version    TEXT NOT NULL,
    model_id            TEXT NOT NULL,
    model_version       TEXT NOT NULL,
    training_run_id     TEXT NOT NULL,
    feature_name        TEXT NOT NULL,
    importance_mean     DOUBLE PRECISION NOT NULL,
    importance_std      DOUBLE PRECISION NOT NULL DEFAULT 0,
    method              TEXT NOT NULL,
    computed_at         TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (run_id, pipeline_version, model_id, model_version, feature_name)
);

CREATE INDEX IF NOT EXISTS idx_ml_attr_run_version
    ON ml_feature_attributions (run_id, pipeline_version, model_id, model_version);

-- -----------------------------------------------------------------------------
-- Append-Only Guards across Curated & ML Output Tables
-- -----------------------------------------------------------------------------
DROP TRIGGER IF EXISTS trg_cleansed_records_append_only ON cleansed_records;
CREATE TRIGGER trg_cleansed_records_append_only
    BEFORE UPDATE OR DELETE ON cleansed_records
    FOR EACH ROW EXECUTE FUNCTION enforce_append_only();

DROP TRIGGER IF EXISTS trg_cleansed_features_append_only ON cleansed_features;
CREATE TRIGGER trg_cleansed_features_append_only
    BEFORE UPDATE OR DELETE ON cleansed_features
    FOR EACH ROW EXECUTE FUNCTION enforce_append_only();

DROP TRIGGER IF EXISTS trg_variation_matrix_append_only ON extraction_variation_matrix;
CREATE TRIGGER trg_variation_matrix_append_only
    BEFORE UPDATE OR DELETE ON extraction_variation_matrix
    FOR EACH ROW EXECUTE FUNCTION enforce_append_only();

DROP TRIGGER IF EXISTS trg_ml_predictions_append_only ON ml_predictions;
CREATE TRIGGER trg_ml_predictions_append_only
    BEFORE UPDATE OR DELETE ON ml_predictions
    FOR EACH ROW EXECUTE FUNCTION enforce_append_only();

DROP TRIGGER IF EXISTS trg_ml_metrics_append_only ON ml_evaluation_metrics;
CREATE TRIGGER trg_ml_metrics_append_only
    BEFORE UPDATE OR DELETE ON ml_evaluation_metrics
    FOR EACH ROW EXECUTE FUNCTION enforce_append_only();

DROP TRIGGER IF EXISTS trg_ml_drift_append_only ON ml_drift_reports;
CREATE TRIGGER trg_ml_drift_append_only
    BEFORE UPDATE OR DELETE ON ml_drift_reports
    FOR EACH ROW EXECUTE FUNCTION enforce_append_only();

DROP TRIGGER IF EXISTS trg_ml_attr_append_only ON ml_feature_attributions;
CREATE TRIGGER trg_ml_attr_append_only
    BEFORE UPDATE OR DELETE ON ml_feature_attributions
    FOR EACH ROW EXECUTE FUNCTION enforce_append_only();
