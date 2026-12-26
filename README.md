# Multi-DB Data Pipeline & ML Platform

[![CI](https://github.com/JCmamoa/multi-db-ml-platform/actions/workflows/ci.yml/badge.svg)](https://github.com/JCmamoa/multi-db-ml-platform/actions/workflows/ci.yml)
![Python](https://img.shields.io/badge/python-3.11%20%7C%203.12%20%7C%203.13-3776ab)
![Docker Compose](https://img.shields.io/badge/docker--compose-3%20isolated%20DBs-2496ed)
[![License: MIT](https://img.shields.io/badge/license-MIT-22c55e.svg)](LICENSE)

A reproducible, high-volume data engineering and batch machine learning monorepo built around **three physically isolated databases**, **chunked streaming ingestion**, **append-only versioned runs (`run_id` + `pipeline_version`)**, **drift-gated model promotion**, **async multi-sheet Excel/Parquet exports**, and **full observability**.

![Platform animated demo](docs/assets/platform_demo.gif)

> **Synthetic demo & deployment note:** All metrics, screenshots, and the animated GIF above are generated directly from the deterministic synthetic demo runner (`make demo`, `seed=42`) using raw-shaped `kaggle_telco`, `ibm_telco`, and `open_gov_regional` fixtures — zero real PII or Kaggle credentials required. No public cloud staging deployment is hosted yet (to avoid cold-start hibernation or managed DB costs); anyone can launch the complete stack locally with a single command (`docker compose up` or `make demo`).

---

## Problem Solved

Data and ML teams pulling large public datasets (Kaggle, IBM samples, open government feeds) repeatedly hit four failure modes:

1. **Blast radius & leakage:** Mixing staging payloads, raw audit tables, ML features, and BI dashboards inside one database leads to accidental cross-layer joins, target leakage (e.g., IBM post-event `Churn Score`/`Churn Reason` columns), and dashboard queries starving ingestion.
2. **Silent overwrites:** Re-running cleaning rules or retraining models in place destroys historical lineage, making audits, rollbacks, and regression diffing impossible.
3. **Out-of-memory ingestion & fragile exports:** Loading full CSV dumps into RAM crashes small containers, and synchronous Excel exports time out web apps.
4. **Unverified model promotion:** Dashboards and downstream spreadsheets consume unvalidated or drifted runs when there is no explicit promotion gate.

This platform solves all four with **physical three-DB isolation**, **bounded-memory chunking + DLQ quarantine**, **append-only `(run_id, pipeline_version)` lineage enforced by DB triggers**, **automated quality/drift promotion gates**, and **async multi-sheet exports with SHA-256 sidecar manifests**.

## Target Audience

- **Data Engineers & Analytics Engineers** building auditable Bronze/Silver/Gold pipelines with strict schema isolation and DLQ resilience.
- **ML Engineers / MLOps Teams** requiring reproducible snapshot-pinned batch training, cost-aware thresholding, drift monitoring, and guarded run promotion.
- **Technical Reviewers & Hiring Managers** evaluating end-to-end systems design, database governance, CI/CD, observability, and clean documentation.

---

## Results Achieved (Synthetic Demo, `seed=42`)

Executed end-to-end via `python -m processing.run_demo --output-dir runtime_data` across **two append-only runs** (`v1.0.0` baseline → `v1.1.0` winsorized):

| Stage / Check | Measured Result |
| --- | --- |
| **Staging ingestion (`extracted_db`)** | `2,073` rows streamed in `150`-row chunks (`915` `kaggle_telco`, `708` `ibm_telco`, `450` `open_gov_regional`) |
| **Bronze normalization (`raw_db`)** | `2,050` unique rows committed; **`15` duplicate hashes** deduplicated idempotently |
| **DLQ quarantine (`raw_dlq_events`)** | **`8` malformed rows** isolated with error metadata without aborting the batch |
| **Leakage blocking** | **`4` IBM post-event columns stripped** (`Churn Label`, `Churn Reason`, `Churn Score`, `Customer Status`) |
| **Variation matrix** | `9` rows per run (`3` sources × `3` cleaning rules: `baseline_strict`, `dedup_impute_median`, `winsorize_outliers`) |
| **Lifecycle enforcement** | `1.0.0 / run_20261226_001` automatically transitioned `promoted` → **`deprecated`** when `1.1.0 / run_20261226_002` passed gates and became **`promoted`** |
| **Export bundle** | Valid 4-sheet `.xlsx` (`Executive_Summary`, `Extraction_Variations`, `ML_Predictions_Sample`, `Run_Audit`) + full `csv.gz` snapshot (`747` predictions; Parquet when `pyarrow` is installed) + SHA-256 sidecar manifest |
| **Observability outputs** | Structured JSON event log (`pipeline_events.jsonl`) + Prometheus exposition file (`pipeline.prom`) + healthcheck JSON (`healthy: true`) |
| **Automated verification** | `ruff check .` (0 errors), `docker compose config --quiet` (OK), `pytest -q` (**19 passed**) |

### ML Comparison & Drift Monitoring (`v1.1.0 / run_20261226_002`)

Selected candidate by 5-fold stratified CV PR-AUC: **`logistic_regression`** (CV PR-AUC `0.7079` vs `0.6777` random forest vs `0.6521` hist gradient boosting). Cost-aware threshold tuned on OOF probabilities (`FN=5, FP=1`): **`0.14`**.

| Scope | PR-AUC | ROC-AUC | Recall | Precision | Business Cost | Drift Flags |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| Holdout default (`297` rows @ `0.50`) | `0.7515` | `0.8020` | `0.6640` | `0.7217` | `242` | `0 / 9` |
| Holdout cost-tuned (`297` rows @ `0.14`) | `0.7515` | `0.8020` | **`0.9920`** | `0.4593` | **`151`** (`-37.6%`) | `0 / 9` |
| External shifted default (`450` rows @ `0.50`) | `0.9020` | `0.7619` | `0.9341` | `0.8253` | `184` | **`9 / 9`** |
| External shifted tuned (`450` rows @ `0.14`) | `0.9020` | `0.7619` | `1.0000` | `0.7756` | `101` | **`9 / 9`** |

> **Honest run-diff takeaway (`v1.0.0` vs `v1.1.0`):** `baseline_strict` (`v1.0.0`) scored holdout PR-AUC `0.7520` / cost `144` vs `winsorize_outliers` (`v1.1.0`) PR-AUC `0.7515` / cost `151` (`+7` cost, `+7` FP, `0` FN delta). Both passed holdout drift (`0` flags) and PR-AUC gates, and the difference is surfaced transparently in the Run Diff panel rather than hidden.

---

## Screenshots

| Overview, 3-DB Funnel & Lifecycle Manifest | Extraction Variation Matrix |
| :---: | :---: |
| ![Overview and lineage](docs/assets/01_overview_and_lineage.png) | ![Extraction variations](docs/assets/02_extraction_variations.png) |

| Batch ML, Drift Monitoring & Attributions | Historical Run Diff & Export Sidecar Manifest |
| :---: | :---: |
| ![ML metrics and drift](docs/assets/03_ml_metrics_and_drift.png) | ![Run diff and exports](docs/assets/04_run_diff_and_exports.png) |

---

## Architecture Overview

```mermaid
flowchart LR
    subgraph Sources["External Public Sources"]
        K["Kaggle Datasets<br/>(authenticated API/CLI)"]
        I["IBM Sample Datasets<br/>(leakage cols blocked)"]
        G["Open Government Feeds<br/>(regional / macro)"]
    end

    subgraph Ingest["Chunked Ingestion Layer"]
        W["Streaming CSV Reader<br/>+ SHA-256 + Idempotency"]
        MQ["RabbitMQ + DLX/DLQ<br/>(malformed chunks)"]
    end

    subgraph DBs["Three Physically Isolated Databases"]
        DB1[("extracted_db<br/>Staging / Landing<br/>extracted_net :5433")]
        DB2[("raw_db<br/>Raw / Bronze<br/>raw_net :5434")]
        DB3[("cleansing_db<br/>Silver + Gold + ML<br/>cleansing_net :5435")]
    end

    subgraph Infra["Shared Infrastructure"]
        OBJ["MinIO Object Storage<br/>(:9000 / :9001)"]
        REDIS["Redis Cache<br/>(:6379)"]
        OBS["Structured JSON Logs<br/>+ Prometheus Metrics"]
    end

    subgraph ML["Decoupled Batch ML"]
        TRAIN["CV Selection + Cost Tuning<br/>+ Drift + Attributions"]
        GATE["Promotion Gate<br/>(draft -> validated -> promoted)"]
    end

    subgraph Serve["Delivery Layer (cleansing_db only)"]
        EXP["Async Exporter<br/>(.xlsx + Parquet/csv.gz + manifest)"]
        UI["Streamlit Dashboard<br/>(:8501)"]
    end

    K & I & G --> W
    W -->|malformed rows| MQ
    W -->|raw mirror + checksum| DB1
    W -->|typed + dedup hash| DB2
    DB2 -->|cleaning rules + variation matrix| DB3
    DB3 -->|pinned snapshot| TRAIN
    TRAIN --> GATE
    TRAIN -->|versioned ML rows| DB3
    GATE -->|lifecycle update| DB3
    DB3 --> EXP
    EXP --> OBJ
    DB3 --> UI
    REDIS -.-> UI
    W & TRAIN & EXP --> OBS
```

### Three-Database Isolation Rules

| Rule | `extracted_db` (Staging) | `raw_db` (Bronze) | `cleansing_db` (Silver + Gold + ML) |
| --- | --- | --- | --- |
| **Docker network / port** | `extracted_net` / `5433` | `raw_net` / `5434` | `cleansing_net` / `5435` |
| **Role** | Append-only source mirror | Immutable normalized audit | Curated features, variation matrix, manifests, ML |
| **Primary key strategy** | `(batch_id, source_id, row_number, ingested_at)` | `(source_id, batch_id, record_hash)` | Leading `(run_id, pipeline_version, ...)` |
| **Write mode** | Append-only (triggers block UPDATE/DELETE) | Append-only (triggers block UPDATE/DELETE) | Append-only per run + guarded status updates |
| **Dashboard access** | **Forbidden (network-isolated)** | **Forbidden (network-isolated)** | **Allowed (sole BI/ML database)** |

### Lineage Contract: `run_id` + `pipeline_version`

- Every cleansing table (`cleansing_run_manifest`, `cleansed_records`, `cleansed_features`, `extraction_variation_matrix`) and every ML table (`ml_predictions`, `ml_evaluation_metrics`, `ml_drift_reports`, `ml_feature_attributions`) enforces `run_id` and `pipeline_version` as the leading columns of its composite primary key and leading index.
- All ML output tables additionally record `model_id`, `model_version`, and `training_run_id`.
- Lifecycle transitions in `cleansing_run_manifest` are enforced by database triggers:
  ```text
  draft ──> validated ──> promoted ──> deprecated
  ```
- Every async export ships with an immutable `.manifest.json` sidecar containing `run_id`, `pipeline_version`, `filter_hash`, UTC timestamp, and SHA-256 digests.

---

## Observability & Resilience

- **Structured JSON logging** (`processing/observability.py`): single-line JSON logs with correlation fields (`component`, `event`, `run_id`, `pipeline_version`, `batch_id`, `duration_ms`).
- **Prometheus metrics export** (`runtime_data/metrics/pipeline.prom`): counters for received/normalized/DLQ/duplicate rows and gauges for holdout PR-AUC, ROC-AUC, recall, business cost, and drift flags.
- **Retry with exponential backoff + jitter** (`retry_with_backoff`) and **circuit breaker** (`CircuitBreaker`) protecting transient connector/downstream errors.
- **Dead-letter queue (DLQ)**: RabbitMQ `pipeline.dlx` → `pipeline.dlq` pre-configured in `infra/rabbitmq/definitions.json`, plus append-only `raw_dlq_events` table and JSONL audit log.
- **Healthchecks**: `pg_isready`, `rabbitmq-diagnostics ping`, `mc ready local`, `redis-cli ping`, Streamlit `/_stcore/health`, and `python -m infra.healthcheck`.

---

## Quick Start

### Option A: Zero-Docker Local Demo (`Makefile`)

Requires Python 3.10+ (uses 3 physically isolated SQLite databases with full trigger & PK parity):

```bash
git clone https://github.com/JCmamoa/multi-db-ml-platform.git
cd multi-db-ml-platform
cp .env.example .env

# Run full end-to-end synthetic pipeline (ingest -> 2 runs -> ML -> promote -> export -> diff)
make demo

# Run full local CI gate (docker compose validation + ruff lint + pytest suite)
make ci

# Launch Streamlit dashboard (connects exclusively to cleansing_db)
make dashboard
```

### Option B: Full Docker Compose Stack (3 Postgres 16 + RabbitMQ + MinIO + Redis + Dashboard)

```bash
cp .env.example .env
docker compose up -d --build   # or: make up
docker compose ps              # verify healthchecks
```

Local service endpoints:
- **Streamlit Dashboard:** `http://localhost:8501`
- **RabbitMQ Management UI:** `http://localhost:15672`
- **MinIO Console:** `http://localhost:9001`
- **PostgreSQL instances:** `5433` (`extracted_db`), `5434` (`raw_db`), `5435` (`cleansing_db`)

---

## Repository Layout

```text
multi-db-ml-platform/
├── .github/
│   ├── ISSUE_TEMPLATE/bug_report.yml
│   ├── PULL_REQUEST_TEMPLATE.md
│   └── workflows/ci.yml              # Compose config + ruff + pytest + smoke demo (Py 3.11/3.12)
├── dashboard/
│   ├── app.py                        # Streamlit UI restricted to cleansing_db
│   └── visuals.py                    # Data-backed PNG screenshot & animated GIF generator
├── docs/
│   ├── adr/
│   │   ├── ADR-001-append-only-runs-and-data-exclusion.md
│   │   ├── ADR-002-three-database-isolation-and-chunked-ingestion.md
│   │   └── ADR-003-lineage-registry-drift-gates-and-async-exports.md
│   ├── assets/                       # Generated demo screenshots + platform_demo.gif
│   ├── data-dictionary.md            # Complete 3-DB schema & export sheet reference
│   └── visibility-and-release.md     # GitHub About, topics, and release notes template
├── exporters/
│   ├── async_exporter.py             # Async export worker, sidecar manifest, run diffing
│   └── xlsx_writer.py                # Multi-sheet .xlsx (openpyxl + stdlib OOXML fallback)
├── infra/
│   ├── docker-compose.yml            # 3 isolated DBs, RabbitMQ DLQ, MinIO, Redis, app
│   ├── healthcheck.py                # SQLite / PostgreSQL readiness JSON check
│   ├── rabbitmq/                     # definitions.json + rabbitmq.conf
│   └── sql/                          # PostgreSQL 16 DDL + partitioning + triggers
├── ingestion/
│   ├── chunked_reader.py             # Bounded-memory CSV streaming, idempotency, leakage guard
│   └── make_fixtures.py              # Deterministic synthetic Kaggle/IBM/open-gov fixtures
├── ml/
│   ├── drift.py                      # PSI, KS, category delta, missing-rate drift checks
│   ├── pipeline.py                   # Stratified CV, cost tuning, attributions, persistence
│   └── promote.py                    # Quality + drift promotion gate & auto-deprecation
├── processing/
│   ├── observability.py              # JSON logger, Prometheus metrics, retry, circuit breaker
│   ├── pipeline.py                   # 3-layer ETL + extraction_variation_matrix
│   ├── run_demo.py                   # Full end-to-end synthetic demo orchestrator
│   └── storage.py                    # Isolated ThreeDBStore + schema/trigger parity
├── tests/
│   ├── test_end_to_end.py
│   ├── test_ingestion_resilience.py
│   └── test_schema_lineage.py
├── Dockerfile
├── docker-compose.yml
├── Makefile
├── pyproject.toml
├── requirements.txt
├── CHANGELOG.md
├── CONTRIBUTING.md
├── SECURITY.md
└── LICENSE
```

## Trade-offs & Technical Decisions

- **3 isolated DBs vs 1 multi-schema DB** ([ADR-002](docs/adr/ADR-002-three-database-isolation-and-chunked-ingestion.md)): higher container count locally, traded for true network isolation, independent credentials/volumes, and zero accidental cross-layer joins.
- **Append-only runs vs in-place updates** ([ADR-001](docs/adr/ADR-001-append-only-runs-and-data-exclusion.md)): higher storage footprint, mitigated by partitioning and retention outside Git, traded for complete auditability and safe run diffing.
- **Zero-infra SQLite parity alongside PostgreSQL 16 DDL**: lets reviewers and CI run every trigger, lineage check, ML run, and export in seconds without pulling heavy database images, while `docker compose up` deploys the full isolated Postgres + RabbitMQ + MinIO + Redis stack.
- **Diagnostic external drift vs hard block** ([ADR-003](docs/adr/ADR-003-lineage-registry-drift-gates-and-async-exports.md)): holdout drift gates promotion; out-of-domain external shift is logged visibly (all `9/9` features flagged) instead of silently failing ingestion.

## Documentation Index

- [ADR-001: Append-Only Runs, Status Lifecycle, and Data Exclusion](docs/adr/ADR-001-append-only-runs-and-data-exclusion.md)
- [ADR-002: Three-Database Isolation and Chunked Ingestion](docs/adr/ADR-002-three-database-isolation-and-chunked-ingestion.md)
- [ADR-003: Lineage Registry, Drift Gates, and Async Exports](docs/adr/ADR-003-lineage-registry-drift-gates-and-async-exports.md)
- [Data Dictionary](docs/data-dictionary.md)
- [Free Hosting & VS Code Guide](docs/hosting-and-vscode.md)
- [GitHub Visibility & Release Metadata](docs/visibility-and-release.md)
- [Contributing](CONTRIBUTING.md) · [Security](SECURITY.md) · [Changelog](CHANGELOG.md)

## License

Released under the [MIT License](LICENSE).
