# Multi-DB Data Pipeline & ML Platform

A reproducible, high-volume data engineering and batch machine learning monorepo built around **three physically isolated databases**, **chunked streaming ingestion**, **append-only versioned runs**, **automated variation tracking**, and **asynchronous multi-sheet reporting**.

> **Project status:** Phase 1 — Repository skeleton & governance only. No application code, Docker Compose definitions, or SQL migrations are implemented yet.

## Repository Layout

```text
multi-db-ml-platform/
├── docs/
│   └── adr/
│       └── ADR-001-append-only-runs-and-data-exclusion.md
├── ingestion/    # Connectors (Kaggle, IBM, open gov feeds), chunked readers, DLQ routing
├── processing/   # Extracted -> Raw -> Cleansing stages & extraction variation matrix
├── ml/           # Batch training, evaluation, drift reports, feature attributions, registry
├── exporters/    # Async multi-sheet .xlsx workbooks, .parquet snapshots, sidecar manifests
├── dashboard/    # Visual UI, active promoted-run badge, historical diffing, export triggers
├── infra/        # Local orchestration configs, healthchecks, network isolation
├── tests/        # Schema/lineage contract tests, unit tests, deterministic fixture smoke tests
├── .env.example  # Placeholder config for 3 DBs, ML registry, and object storage
├── .gitignore    # Blocks heavy datasets, DB volumes, secrets, artifacts, virtualenvs
└── README.md
```

## Architecture Overview

```mermaid
flowchart LR
    subgraph Sources["External Public Sources"]
        K["Kaggle Datasets<br/>(authenticated API/CLI)"]
        I["IBM Sample Datasets<br/>(public feeds)"]
        G["Open Government Feeds<br/>(e.g., IBGE / BCB)"]
    end

    subgraph Ingest["Ingestion Layer (Chunked)"]
        W["Streaming Readers<br/>+ Schema Validation"]
        MQ["Message Broker<br/>(RabbitMQ + DLQ)"]
    end

    subgraph Databases["Three Isolated Databases"]
        DB1[("DB 1: extracted_db<br/>Staging / Landing<br/>(append-only mirror)")]
        DB2[("DB 2: raw_db<br/>Raw / Bronze<br/>(immutable audit)")]
        DB3[("DB 3: cleansing_db<br/>Curated / Silver + Gold<br/>(run_id + pipeline_version)")]
    end

    subgraph Storage["Shared Infrastructure"]
        OBJ["Object Storage<br/>(MinIO / S3-compatible)<br/>Raw payloads, Parquet, .xlsx"]
        REG["ML Registry<br/>(Models, scalers, metadata)"]
    end

    subgraph ML["Batch ML Layer"]
        TRAIN["Train / Score<br/>(pinned snapshot)"]
        EVAL["Metrics, Drift &<br/>Feature Attributions"]
    end

    subgraph Serve["Delivery Layer"]
        EXP["Async Exporter<br/>(.xlsx + .parquet + manifest)"]
        UI["Dashboard UI<br/>(promoted badge + run diff)"]
    end

    K & I & G --> W
    W -->|malformed chunks| MQ
    W -->|batch mirror + checksum| DB1
    W -->|large payloads| OBJ
    DB1 -->|typed + idempotency hash| DB2
    DB2 -->|cleaning rules + variations| DB3
    DB3 -->|pinned feature snapshot| TRAIN
    TRAIN --> REG
    TRAIN --> EVAL
    EVAL -->|versioned ML outputs| DB3
    DB3 --> EXP
    EXP --> OBJ
    DB3 --> UI
    OBJ --> UI
```

## Three-Database Isolation Rules

The three pipeline stages are separated into **distinct database instances** with separate credentials, volumes, retention policies, and write permissions — never mixed inside schemas of a single database.

| Rule | `extracted_db` (Staging / Landing) | `raw_db` (Raw / Bronze) | `cleansing_db` (Curated / Silver + Gold) |
| --- | --- | --- | --- |
| **Role** | Faithful mirror of incoming payloads from Kaggle, IBM, and open government feeds | Immutable, minimally typed record for audit and replay | Curated features, variation matrices, manifests, and ML outputs for BI/ML |
| **Stored data** | Raw payloads, metadata, `source_id`, `batch_id`, checksum, ingestion timestamp | Minimally typed rows, idempotency key `(source_id, batch_id, record_hash)`, reprocessing history | `cleansed_records`, `cleansed_features`, `extraction_variation_matrix`, `cleansing_run_manifest`, `ml_predictions`, `ml_evaluation_metrics`, `ml_drift_reports`, `ml_feature_attributions` |
| **Write mode** | Append-only batch writes | Append-only / immutable inserts | Append-only per `(run_id, pipeline_version)` |
| **Indexing / Storage** | Partitioned by date/batch; no heavy joins | Long retention; indexed only by source/batch/idempotency keys | Partitioned with composite PKs and indexes leading with `(run_id, pipeline_version)`; pre-aggregated BI summaries |
| **Cross-DB boundary** | Isolated credentials & volume; read only by Raw ingestion step | Isolated credentials & volume; never queried directly by dashboard or ML | Isolated credentials & volume; sole database exposed to ML training/scoring, exporters, and dashboard |

**Additional operational rules:**
- No direct cross-database joins or shared database roles between `extracted_db`, `raw_db`, and `cleansing_db`.
- No application service may bypass `raw_db` to feed `cleansing_db` directly from external sources.
- Large binary/raw source dumps stay in object storage or local gitignored staging — never in Git.
- Every memory-intensive ingestion step processes data in bounded chunks to prevent OOM failures.

## Lineage Contract: `run_id` + `pipeline_version`

Every curated dataset and ML output must be fully traceable and reproducible back to its exact code version, input snapshot, and run.

### Mandatory keys
- Every table in `cleansing_db` (`cleansed_records`, `cleansed_features`, `extraction_variation_matrix`, `cleansing_run_manifest`) **must** include both:
  - `run_id`: unique identifier for a single pipeline execution.
  - `pipeline_version`: version identifier of the transformation/feature pipeline logic (e.g., semantic version or release tag).
- Composite primary keys and leading indexes on all cleansing and ML output tables **must** start with `(run_id, pipeline_version)`.
- Every ML output table (`ml_predictions`, `ml_evaluation_metrics`, `ml_drift_reports`, `ml_feature_attributions`) **must** additionally record:
  - `model_id`
  - `model_version`
  - `training_run_id`
- `extraction_variation_matrix` tracks metrics across `(source_id, extraction_profile, filter_hash, cleaning_rule)` including row counts, null rates, duplicate deltas, and baseline variance.
- Every asynchronous export (multi-sheet `.xlsx` workbook and full-volume `.parquet` snapshot) must ship with a sidecar manifest containing `run_id`, `pipeline_version`, `filter_hash`, and generation timestamp.

### Run mutability & status lifecycle
Runs are **append-only**. Existing run data is never overwritten in place; re-runs and backfills create a new `(run_id, pipeline_version)` entry. Run status in `cleansing_run_manifest` follows the controlled lifecycle defined in [ADR-001](docs/adr/ADR-001-append-only-runs-and-data-exclusion.md):

```text
draft ──> validated ──> promoted ──> deprecated
```

## Quick Start (Placeholder)

Local orchestration, database schemas, workers, and tests will be added in subsequent phases. Once implemented, local setup will follow:

```bash
# 1. Configure local environment variables (never commit .env)
cp .env.example .env

# 2. [Phase 2] Start isolated DBs, broker, cache, and object storage
# docker compose -f infra/docker-compose.yml up -d

# 3. [Phase 3] Apply schemas and run lineage contract checks
# <placeholder: migrations & schema validation command>

# 4. [Phase 4] Run chunked ingestion and 3-layer pipeline
# <placeholder: ingestion & processing CLI command>

# 5. [Phase 5] Run batch ML training/scoring and promotion gate
# <placeholder: ml train/evaluate/promote CLI command>

# 6. [Phase 6] Trigger async .xlsx / .parquet export with manifest
# <placeholder: exporter worker command>

# 7. [Phase 7] Launch dashboard UI and run CI test suite
# <placeholder: dashboard & pytest/lint commands>
```

## Architecture Decision Records

- [ADR-001: Append-Only Runs, Run Status Lifecycle, and Exclusion of Heavy Datasets from Git](docs/adr/ADR-001-append-only-runs-and-data-exclusion.md)

## Roadmap

1. **Phase 1 — Repository Skeleton & Governance** *(current)*
2. Phase 2 — Docker Compose & Local Orchestration
3. Phase 3 — Schemas, Partitioning & Lineage Tests
4. Phase 4 — Chunked Ingestion & 3-Layer Pipeline
5. Phase 5 — Batch ML, Drift & Lineage Registry
6. Phase 6 — Async Spreadsheet Exporter
7. Phase 7 — Dashboard & Recruiter Polish
