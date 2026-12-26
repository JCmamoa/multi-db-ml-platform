# ADR-001: Append-Only Runs, Run Status Lifecycle, and Exclusion of Heavy Datasets from Git

- **Status:** Accepted
- **Date:** 2026-12-26
- **Scope:** Repository governance, `extracted_db`, `raw_db`, `cleansing_db`, ML outputs, and exporters

## Context

This platform processes high-volume public datasets (Kaggle, IBM sample datasets, and open government feeds) through three isolated database layers (`extracted_db`, `raw_db`, `cleansing_db`), feeds decoupled batch ML workflows, and produces multi-sheet `.xlsx` and `.parquet` exports for analysis and auditing.

Without strict immutability and artifact boundaries, three recurring failure modes emerge:
1. **Silent history loss:** Re-running a pipeline or cleaning rule in place overwrites previous records, metrics, and predictions, breaking auditability and making regression diffing impossible.
2. **Unverified outputs reaching consumers:** Dashboards, downstream reports, or model scoring can accidentally read incomplete, failed, or drifted runs if there is no explicit promotion gate.
3. **Repository bloat and compliance risk:** Committing large Kaggle/IBM dumps, database volumes, model binaries, or exported spreadsheets inflates Git history permanently, slows clones/CI, risks exposing credentials, and can violate dataset redistribution terms.

## Decision

### 1. Append-Only Runs
All pipeline executions across `cleansing_db` and the ML output layer are **append-only**:
- Every run is uniquely identified by `(run_id, pipeline_version)`.
- Re-runs, rule changes, backfills, and bug fixes **must** emit a new `run_id` (and updated `pipeline_version` when logic changes). Existing run rows are never overwritten or deleted as part of normal pipeline execution.
- All cleansing tables (`cleansed_records`, `cleansed_features`, `extraction_variation_matrix`, `cleansing_run_manifest`) and ML output tables (`ml_predictions`, `ml_evaluation_metrics`, `ml_drift_reports`, `ml_feature_attributions`) must enforce composite primary keys and leading indexes starting with `(run_id, pipeline_version)`.
- ML output rows must also record `model_id`, `model_version`, and `training_run_id` so every prediction and metric remains pinned to its exact feature snapshot.
- Export jobs never mutate upstream tables; each `.xlsx` / `.parquet` artifact is written alongside an immutable sidecar manifest recording `run_id`, `pipeline_version`, `filter_hash`, and generation timestamp.

### 2. Run Status Lifecycle
Each run recorded in `cleansing_run_manifest` follows an explicit, forward-only status lifecycle:

```text
draft ──> validated ──> promoted ──> deprecated
```

| Status | Meaning | Who / What Can Set It | Consumer Visibility |
| --- | --- | --- | --- |
| `draft` | Run created; ingestion, cleansing, or ML evaluation is in progress or not yet verified. | Pipeline / worker on run creation | Hidden from default dashboard & production exports; visible for debugging and audit. |
| `validated` | Schema checks, lineage completeness (`run_id`, `pipeline_version`), data quality assertions, and ML drift checks have passed. | Automated validation & evaluation gate | Eligible for side-by-side diffing and promotion review. |
| `promoted` | Approved active run for dashboards, executive summaries, and downstream scoring/exports. | Promotion step only (guarded — cannot skip `validated`) | Shown prominently as the active `pipeline_version` + `run_id` badge in the dashboard. |
| `deprecated` | Superseded by a newer promoted run or retired due to an upstream defect/policy change. Retained for historical lineage. | Promotion workflow (when superseding a prior promoted run) or operator action | Preserved for historical comparison and audit; excluded from default active views. |

**Lifecycle guards:**
- Skipping states (e.g., `draft` → `promoted`) is forbidden and must be rejected by schema/application guards.
- Moving back to `draft` is forbidden; fixes require creating a new append-only `run_id`.
- A `deprecated` run must remain intact (soft retirement, never destructive deletion) so historical exports and ML metrics remain reproducible.
- Only a `validated` run whose data quality and drift checks pass may transition to `promoted`. When a new run is promoted, the previously `promoted` run for the same scope transitions to `deprecated`.
- Rollback is performed by creating/validating a new run pinned to the prior `pipeline_version` or explicitly promoting a retained validated snapshot per governance policy.

### 3. Exclusion of Heavy Datasets and Artifacts from Git
Raw and heavy data artifacts are strictly excluded from Git version control:
- **Excluded assets:** Kaggle dumps, IBM sample dumps, open government bulk downloads, `.csv`/`.parquet`/`.xlsx` exports, local database volumes (`extracted_db`, `raw_db`, `cleansing_db`), MinIO/broker/cache volumes, ML registry files, trained model binaries, credentials (`kaggle.json`, `.env`, keys), and virtual environments.
- **Enforcement:** Tracked `.gitignore` rules block these paths and file extensions by default. Only tiny, synthetic, deterministic fixtures (explicitly allow-listed under `tests/fixtures/`) may be committed to support unit tests and CI smoke tests.
- **Alternative storage & reproducibility:**
  - Source datasets are fetched on demand via authenticated, streaming ingestion connectors (`ingestion/`) using chunked readers.
  - Large raw payloads, Parquet snapshots, and async `.xlsx` exports are stored in S3-compatible object storage (MinIO locally) with manifests recording lineage.
  - Model binaries, scalers, and evaluation metadata are stored in the ML registry + object storage, never in the Git tree.

## Rationale

- **Reproducibility:** Pinning every output to `(run_id, pipeline_version)` makes it possible to prove exactly which code and data produced any metric, prediction, or spreadsheet.
- **Safe comparison & rollback:** Append-only runs plus explicit statuses allow side-by-side diffing between candidate and active runs without risking live views.
- **Operational safety & scalability:** Excluding heavy dumps keeps repository clones lightweight, prevents accidental OOM assumptions during CI, protects against permanent Git bloat, and avoids redistributing licensed external datasets.

## Consequences

### Positive
- Full audit trail across `extracted_db` → `raw_db` → `cleansing_db` → ML → exports.
- Zero destructive overwrites during backfills or model retraining.
- Fast, clean Git history and CI runs powered by deterministic fixtures.
- Clear promotion contract ready for automated checks in Phases 3–7.

### Trade-offs & Mitigations
- **Higher storage footprint in DBs and object storage:** Mitigated via partitioning by `(run_id, pipeline_version)` / date, retention policies outside Git, and compressed Parquet snapshots.
- **Slightly more schema and guard complexity:** Mitigated via automated schema/lineage contract tests (Phase 3) verifying every cleansing and ML table includes `run_id` and `pipeline_version` and enforces valid status transitions.
- **Extra setup step for local real-data runs:** Mitigated via `.env.example`, reproducible ingestion scripts (Phase 4), and small synthetic test fixtures for credential-free CI.
