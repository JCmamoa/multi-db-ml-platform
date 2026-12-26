# GitHub Visibility & Release Metadata

Recommended repository metadata for `https://github.com/JCmamoa/multi-db-ml-platform`:

## About Description
> Reproducible 3-database data pipeline & batch ML platform with chunked ingestion, append-only lineage (`run_id` + `pipeline_version`), drift-gated promotion, async `.xlsx`/Parquet exports, Docker Compose isolation, and Streamlit dashboard.

## Suggested GitHub Topics
`data-engineering` `machine-learning` `mlops` `data-lineage` `postgresql` `docker-compose` `drift-monitoring` `streamlit` `rabbitmq` `minio` `python` `scikit-learn`

## Release Notes Template (`v1.0.0`)
- Three physically isolated databases (`extracted_db`, `raw_db`, `cleansing_db`) with Docker network boundaries and matching zero-infra SQLite demo mode.
- Bounded-memory chunked ingestion with SHA-256 idempotency, IBM post-event leakage blocking, and DLQ quarantine.
- Append-only runs with mandatory `(run_id, pipeline_version)` composite primary keys, leading indexes, and guarded lifecycle transitions (`draft -> validated -> promoted -> deprecated`).
- Decoupled batch ML (`logistic_regression`, `random_forest`, `hist_gradient_boosting`), cost-aware thresholding (`FN=5, FP=1`), PSI/KS drift reports, and permutation attributions.
- Async multi-sheet `.xlsx` + full-volume snapshot exporter with SHA-256 sidecar manifests and side-by-side run diffing.
- Automated `pytest` suite, `ruff` linting, and GitHub Actions CI.
