# ADR-003: Lineage Registry, Drift-Gated Promotion, and Async Exports

- **Status:** Accepted
- **Date:** 2026-12-26
- **Scope:** `ml/`, `exporters/`, `cleansing_db`, `dashboard/`

## Context

In batch ML and BI workflows, stakeholders often ask *"which exact data snapshot, cleaning rule, and model version produced this spreadsheet?"* Synchronous `.xlsx` generation over large tables also blocks web requests and encourages ad-hoc undocumented CSV exports.

## Decision

1. **Mandatory Composite Lineage Keys:** Every cleansing and ML output table uses a composite primary key and leading index starting with `(run_id, pipeline_version)`. ML output tables additionally persist `model_id`, `model_version`, and `training_run_id`.
2. **Automated Drift & Quality Promotion Gate:** Promotion (`ml/promote.py`) requires:
   - `rows_output > 0`
   - valid `holdout_tuned` metrics with `pr_auc >= min_pr_auc`
   - `train_vs_holdout` drift flags `<= max_holdout_drift_flags`
   External/shifted source drift (`train_vs_external`) is recorded diagnostically for review rather than silently discarded. Promoting a new run automatically transitions the previously promoted run to `deprecated`.
3. **Async Multi-Sheet Export + Sidecar Manifest:** Spreadsheet generation runs asynchronously (`ThreadPoolExecutor` locally, RabbitMQ `pipeline.exports.queue` in production), outputs a 4-sheet `.xlsx` workbook (`Executive_Summary`, `Extraction_Variations`, `ML_Predictions_Sample`, `Run_Audit`) capped at a configurable sample size, writes the full-volume snapshot as `.parquet` (with `.csv.gz` fallback when `pyarrow` is absent), and writes an immutable `.manifest.json` containing `run_id`, `pipeline_version`, `filter_hash`, UTC timestamp, and SHA-256 digests.

## Trade-offs & Consequences

- **Pros:** End-to-end provenance from raw batch checksum to Excel workbook; safe side-by-side historical diffing; non-blocking exports for large datasets.
- **Cons:** Slight complexity added by manifests and lifecycle triggers. Mitigated by automated contract tests (`tests/test_schema_lineage.py` and `tests/test_end_to_end.py`).
