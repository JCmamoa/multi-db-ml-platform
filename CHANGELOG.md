# Changelog

All notable changes to this project will be documented in this file.

The format follows [Keep a Changelog](https://keepachangelog.com/en/1.1.0/) and [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [1.0.0] - 2026-12-26

### Added
- **Phase 1:** Monorepo layout (`docs/`, `ingestion/`, `processing/`, `ml/`, `exporters/`, `dashboard/`, `infra/`, `tests/`), `.gitignore`, `.env.example`, `ADR-001`.
- **Phase 2:** Docker Compose topology (`extracted_db`, `raw_db`, `cleansing_db`, RabbitMQ with DLX/DLQ, MinIO + bucket init, Redis, `pipeline`, `dashboard`), network isolation, non-root `Dockerfile`, `Makefile`, `pyproject.toml`, `requirements.txt`.
- **Phase 3:** PostgreSQL 16 DDL schemas (`infra/sql/001..003`) with partitioning, composite PKs leading with `(run_id, pipeline_version)`, append-only triggers, and promotion lifecycle triggers, plus matching SQLite runtime parity for credential-free local/CI runs.
- **Phase 4:** Deterministic multi-source fixture generator (`kaggle_telco`, `ibm_telco`, `open_gov_regional`), chunked streaming CSV reader, IBM post-event leakage blocking, idempotency hashing, DLQ quarantine routing, `extraction_variation_matrix`, structured JSON logging, Prometheus metrics export, retry with backoff, and circuit breaker.
- **Phase 5:** Decoupled batch ML pipeline (5-fold stratified CV comparing logistic regression, random forest, and hist gradient boosting), cost-aware thresholding (`FN=5, FP=1`), PSI/KS/category/missing drift reporting, permutation importance attributions, model artifact persistence, and controlled promotion gate.
- **Phase 6:** Async multi-sheet `.xlsx` exporter (`openpyxl` with stdlib OOXML fallback), full-volume Parquet (with `csv.gz` fallback), SHA-256 sidecar manifests, and side-by-side historical run diffing.
- **Phase 7:** Streamlit dashboard restricted to `cleansing_db`, high-res dashboard screenshots and animated demo GIF, automated pytest suite, GitHub Actions CI, `ADR-002`, `ADR-003`, data dictionary, visibility guide, and MIT license.
- **Adapters & Cloud Dev:** `psycopg` v3 PostgreSQL backend in `ThreeDBStore` (`STORAGE_BACKEND=postgres`), `RabbitMQPublisher` (`pika`), `ObjectStorageClient` (`boto3` / MinIO), `RedisCacheClient` (`redis-py`), streaming HTTPS & authenticated Kaggle connectors (`ingestion/connectors.py`, `ingestion/cli.py`), Zip Slip guard, `.devcontainer/devcontainer.json` (GitHub Codespaces), `render.yaml`, and `.vscode/` workspace configs.
