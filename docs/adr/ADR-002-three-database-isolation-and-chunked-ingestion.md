# ADR-002: Three-Database Isolation and Chunked Streaming Ingestion

- **Status:** Accepted
- **Date:** 2026-12-26
- **Scope:** Infrastructure topology (`infra/docker-compose.yml`), `ingestion/`, `processing/`, `dashboard/`

## Context

Combining raw landing payloads, normalized audit rows, curated ML features, and BI dashboards inside schemas of a single database creates tightly coupled failure modes:
- A heavy analytical query or dashboard spike can starve ingestion writes.
- Developers accidentally join raw/unvalidated tables directly into ML features, introducing data leakage or breaking audit reproducibility.
- Loading large Kaggle/IBM/government CSV files entirely into RAM risks out-of-memory (OOM) crashes in small containers and CI runners.

## Decision

1. **Physical Database Isolation:** Deploy three separate PostgreSQL instances (and three separate SQLite files in local/CI mode):
   - `extracted_db` (Staging / Landing) — `extracted_net` network, port `5433`, dedicated credentials & volume.
   - `raw_db` (Raw / Bronze) — `raw_net` network, port `5434`, dedicated credentials & volume.
   - `cleansing_db` (Curated / Silver + Gold + ML) — `cleansing_net` network, port `5435`, dedicated credentials & volume.
   The `dashboard` container attaches **only** to `cleansing_net` and `platform_net`, making direct access to `extracted_db` or `raw_db` structurally impossible.
2. **Bounded-Memory Chunked Ingestion:** Stream all source CSV files in fixed-size chunks (`iter_csv_chunks`, default `chunk_size=150-200`), compute file SHA-256 checksums and per-row idempotency hashes `(source_id, batch_id, record_hash)`, and flush each batch independently.
3. **Leakage Blocking & DLQ Routing:** Reject mappings referencing forbidden post-event IBM columns (`Churn Score`, `Churn Reason`, `Churn Label`, `Customer Status`) with `LeakageError`, strip them from normalized payloads, and route malformed rows to `raw_dlq_events` (+ RabbitMQ `pipeline.dlx` → `pipeline.dlq` in broker mode) without aborting the entire batch.

## Trade-offs & Consequences

- **Pros:** Strong blast-radius containment, zero cross-layer accidental joins, bounded RAM usage, safe replay from `raw_db`, and clear audit trail of rejected rows.
- **Cons:** Higher local container count and memory footprint (~3 Postgres instances + broker/storage/cache). Mitigated by lightweight `postgres:16-alpine` images and a zero-Docker SQLite mode (`make demo`) for quick evaluation and CI.
