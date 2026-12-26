# Data Dictionary

## 1. Database 1: `extracted_db` (Staging / Landing)

| Table | Primary Key | Description |
| --- | --- | --- |
| `extracted_batches` | `(batch_id)` | Batch-level ingestion metadata, source URI, SHA-256 file checksum, chunk size, received/rejected counts. |
| `extracted_records` | `(batch_id, source_id, row_number, ingested_at)` | Append-only JSON mirror of incoming raw rows and per-row payload checksum. Partitioned by `RANGE (ingested_at)`. |

## 2. Database 2: `raw_db` (Raw / Bronze)

| Table | Primary Key | Description |
| --- | --- | --- |
| `raw_records` | `(source_id, batch_id, record_hash)` | Immutable, minimally typed canonical rows with SHA-256 idempotency hash. Forbidden post-event columns never enter this table. |
| `raw_dlq_events` | `(dlq_id)` | Quarantined malformed rows with `error_type`, `error_message`, `row_number`, and raw JSON payload. |
| `raw_reprocessing_history` | `(reprocess_id)` | Audit log for manual or scheduled Bronze replay requests. |

## 3. Database 3: `cleansing_db` (Curated / Silver + Gold + ML)

Every table below enforces `(run_id, pipeline_version)` as the leading columns of its composite primary key and primary index.

| Table | Key Extra Columns | Description |
| --- | --- | --- |
| `cleansing_run_manifest` | `status`, `filter_hash`, `cleaning_rule`, `rows_input`, `rows_output`, `rows_dlq`, `duplicates_removed` | Run registry enforcing `draft -> validated -> promoted -> deprecated` lifecycle. |
| `cleansed_records` | `record_hash`, `source_id`, `cleaning_rule`, canonical attributes | Cleaned records for a specific run/version. Hash-partitioned by `run_id` in PostgreSQL. |
| `cleansed_features` | `record_hash`, `split_role` (`train`/`test`/`external`), `charge_per_tenure` | Feature snapshot read directly by batch ML training/scoring. |
| `extraction_variation_matrix` | `source_id`, `extraction_profile`, `filter_hash`, `cleaning_rule`, `null_rate`, `duplicate_delta`, `baseline_row_delta`, `baseline_null_delta` | Cross-variation comparison matrix across sources and cleaning rules. |
| `ml_predictions` | `model_id`, `model_version`, `training_run_id`, `churn_probability`, `churn_prediction`, `risk_band`, `threshold_used` | Batch scores and risk triage bands (`low` < 0.30, `medium` 0.30–<0.60, `high` >= 0.60). Hash-partitioned by `run_id`. |
| `ml_evaluation_metrics` | `evaluation_scope`, `metric_name`, `metric_value`, `threshold_used` | CV candidate metrics, holdout default vs cost-tuned metrics, and external shifted metrics. |
| `ml_drift_reports` | `comparison_scope`, `feature_name`, `psi`, `ks_pvalue`, `category_delta`, `missing_rate_delta`, `drift_status`, `reasons` | Feature-level drift flags for `train_vs_holdout` and `train_vs_external`. |
| `ml_feature_attributions` | `feature_name`, `importance_mean`, `importance_std`, `method` | Holdout permutation importance scores ranked by PR-AUC impact. |

## 4. Export Workbook Sheets (`.xlsx`)

| Sheet | Contents |
| --- | --- |
| `Executive_Summary` | Run manifest lineage fields and all ML evaluation metrics across CV, holdout, and external scopes. |
| `Extraction_Variations` | Full `extraction_variation_matrix` comparing row counts, null rates, and baseline deltas. |
| `ML_Predictions_Sample` | Top-risk scored records (capped at `EXCEL_SAMPLE_LIMIT` rows to keep Excel responsive). |
| `Run_Audit` | Full feature-level drift report (`train_vs_holdout` and `train_vs_external`). |
