"""Three-layer pipeline runner: extracted_db -> raw_db -> cleansing_db."""

from __future__ import annotations

import hashlib
import json
import statistics
import time
from pathlib import Path
from typing import Any

from ingestion.chunked_reader import (
    SOURCE_MAPPINGS,
    BatchIngestSummary,
    iter_csv_chunks,
    normalize_row,
    sha256_file,
)
from processing.observability import MetricsRegistry, StructuredLogger
from processing.storage import ThreeDBStore, fetch_dicts

FEATURE_NULL_FIELDS = (
    "tenure_months",
    "monthly_charges",
    "total_charges",
    "support_tickets",
    "contract_months",
    "plan_type",
    "payment_method",
    "region",
)


def compute_filter_hash(source_ids: list[str], extraction_profile: str, cleaning_rule: str) -> str:
    payload = json.dumps(
        {
            "source_ids": sorted(source_ids),
            "extraction_profile": extraction_profile,
            "cleaning_rule": cleaning_rule,
        },
        sort_keys=True,
    )
    return hashlib.sha256(payload.encode("utf-8")).hexdigest()[:16]


def ingest_sources_to_extracted_and_raw(
    store: ThreeDBStore,
    source_paths: dict[str, Path],
    batch_prefix: str,
    chunk_size: int = 200,
    logger: StructuredLogger | None = None,
    metrics: MetricsRegistry | None = None,
    dlq_jsonl_path: Path | None = None,
    mq_publisher: Any | None = None,
) -> list[BatchIngestSummary]:
    """Stream CSV chunks into extracted_db (mirror) and raw_db (immutable Bronze + DLQ)."""
    summaries: list[BatchIngestSummary] = []
    if dlq_jsonl_path is not None:
        dlq_jsonl_path.parent.mkdir(parents=True, exist_ok=True)

    for source_id, csv_path in sorted(source_paths.items()):
        mapping = SOURCE_MAPPINGS[source_id]
        checksum = sha256_file(csv_path)
        batch_id = f"{batch_prefix}_{source_id}"
        summary = BatchIngestSummary(
            source_id=source_id,
            batch_id=batch_id,
            file_checksum_sha256=checksum,
        )
        blocked_set: set[str] = set()
        t0 = time.perf_counter()

        with store.connect_extracted() as ext_conn:
            ext_conn.execute(
                """
                INSERT OR IGNORE INTO extracted_batches
                    (batch_id, source_id, source_uri, file_checksum_sha256, chunk_size)
                VALUES (?, ?, ?, ?, ?)
                """,
                (batch_id, source_id, str(csv_path.name), checksum, chunk_size),
            )

        for chunk in iter_csv_chunks(csv_path, chunk_size=chunk_size):
            ext_rows: list[tuple[Any, ...]] = []
            raw_rows: list[tuple[Any, ...]] = []
            dlq_rows: list[tuple[Any, ...]] = []

            for row_num, raw_row in chunk:
                summary.rows_received += 1
                payload_str = json.dumps(raw_row, sort_keys=True)
                payload_chk = hashlib.sha256(payload_str.encode("utf-8")).hexdigest()
                ext_rows.append((batch_id, source_id, row_num, payload_str, payload_chk))

                try:
                    norm, blocked = normalize_row(raw_row, mapping, batch_id)
                    blocked_set.update(blocked)
                    raw_rows.append(
                        (
                            norm["source_id"],
                            norm["batch_id"],
                            norm["record_hash"],
                            norm["customer_id"],
                            norm["tenure_months"],
                            norm["monthly_charges"],
                            norm["total_charges"],
                            norm["support_tickets"],
                            norm["contract_months"],
                            norm["plan_type"],
                            norm["payment_method"],
                            norm["region"],
                            norm["churn"],
                        )
                    )
                except Exception as exc:
                    summary.rows_rejected += 1
                    dlq_rows.append(
                        (
                            source_id,
                            batch_id,
                            row_num,
                            type(exc).__name__,
                            str(exc),
                            payload_str,
                        )
                    )
                    dlq_event = {
                        "source_id": source_id,
                        "batch_id": batch_id,
                        "row_number": row_num,
                        "error_type": type(exc).__name__,
                        "error_message": str(exc),
                    }
                    if dlq_jsonl_path is not None:
                        with dlq_jsonl_path.open("a", encoding="utf-8") as fh:
                            fh.write(json.dumps(dlq_event) + "\n")
                    if mq_publisher is not None:
                        try:
                            mq_publisher.publish_dlq_event(dlq_event)
                        except Exception as mq_exc:
                            if logger is not None:
                                logger.warning("dlq_publish_failed", error=str(mq_exc), **dlq_event)

            with store.connect_extracted() as ext_conn:
                ext_conn.executemany(
                    """
                    INSERT OR IGNORE INTO extracted_records
                        (batch_id, source_id, row_number, payload_json, payload_checksum)
                    VALUES (?, ?, ?, ?, ?)
                    """,
                    ext_rows,
                )

            with store.connect_raw() as raw_conn:
                before = raw_conn.total_changes
                raw_conn.executemany(
                    """
                    INSERT OR IGNORE INTO raw_records (
                        source_id, batch_id, record_hash, customer_id,
                        tenure_months, monthly_charges, total_charges,
                        support_tickets, contract_months, plan_type,
                        payment_method, region, churn
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    raw_rows,
                )
                inserted = raw_conn.total_changes - before
                summary.rows_normalized += inserted
                summary.duplicates_skipped += len(raw_rows) - inserted
                if dlq_rows:
                    raw_conn.executemany(
                        """
                        INSERT INTO raw_dlq_events
                            (source_id, batch_id, row_number, error_type, error_message, raw_payload)
                        VALUES (?, ?, ?, ?, ?, ?)
                        """,
                        dlq_rows,
                    )

        with store.connect_extracted() as ext_conn:
            ext_conn.execute(
                """
                UPDATE extracted_batches
                SET rows_received = ?, rows_rejected = ?
                WHERE batch_id = ?
                """,
                (summary.rows_received, summary.rows_rejected, batch_id),
            )

        summary.blocked_leakage_columns = sorted(blocked_set)
        elapsed_ms = round((time.perf_counter() - t0) * 1000, 2)
        if logger is not None:
            logger.info(
                "ingestion_batch_complete",
                source_id=source_id,
                batch_id=batch_id,
                rows_received=summary.rows_received,
                rows_normalized=summary.rows_normalized,
                rows_rejected=summary.rows_rejected,
                duplicates_skipped=summary.duplicates_skipped,
                blocked_leakage_columns=summary.blocked_leakage_columns,
                duration_ms=elapsed_ms,
            )
        if metrics is not None:
            labels = {"source_id": source_id}
            metrics.inc("mdmp_ingest_rows_received_total", summary.rows_received, labels)
            metrics.inc("mdmp_ingest_rows_normalized_total", summary.rows_normalized, labels)
            metrics.inc("mdmp_ingest_rows_dlq_total", summary.rows_rejected, labels)
            metrics.inc("mdmp_ingest_duplicates_skipped_total", summary.duplicates_skipped, labels)
        summaries.append(summary)

    return summaries


def _null_rate(rows: list[dict[str, Any]]) -> float:
    if not rows:
        return 0.0
    total_cells = len(rows) * len(FEATURE_NULL_FIELDS)
    missing = sum(1 for r in rows for col in FEATURE_NULL_FIELDS if r.get(col) is None)
    return round(missing / total_cells, 6)


def _apply_cleaning_rule(rows: list[dict[str, Any]], cleaning_rule: str) -> tuple[list[dict[str, Any]], int]:
    """Apply declarative cleaning rule without touching raw_db."""
    seen: set[str] = set()
    deduped: list[dict[str, Any]] = []
    dups_removed = 0
    for r in rows:
        key = r["record_hash"]
        if key in seen:
            dups_removed += 1
            continue
        seen.add(key)
        deduped.append(dict(r))

    if cleaning_rule == "baseline_strict":
        return deduped, dups_removed

    # Compute source-safe medians for imputation/winsorization
    num_fields = ("tenure_months", "monthly_charges", "total_charges", "support_tickets", "contract_months")
    medians: dict[str, float] = {}
    p99: dict[str, float] = {}
    for col in num_fields:
        vals = sorted(float(r[col]) for r in deduped if r.get(col) is not None)
        if vals:
            medians[col] = float(statistics.median(vals))
            idx = min(len(vals) - 1, int(0.99 * len(vals)))
            p99[col] = float(vals[idx])

    cleaned: list[dict[str, Any]] = []
    for r in deduped:
        for col in num_fields:
            if r.get(col) is None and col in medians:
                r[col] = medians[col]
            elif cleaning_rule == "winsorize_outliers" and r.get(col) is not None and col in p99:
                r[col] = min(float(r[col]), p99[col])
        cleaned.append(r)
    return cleaned, dups_removed


def build_cleansing_run(
    store: ThreeDBStore,
    run_id: str,
    pipeline_version: str,
    extraction_profile: str = "standard_v1",
    cleaning_rule: str = "dedup_impute_median",
    source_ids: list[str] | None = None,
    primary_sources: tuple[str, ...] = ("kaggle_telco", "ibm_telco"),
    notes: str = "",
    logger: StructuredLogger | None = None,
    metrics: MetricsRegistry | None = None,
) -> dict[str, Any]:
    """Read immutable rows from raw_db and append a versioned run into cleansing_db."""
    t0 = time.perf_counter()
    with store.connect_raw() as raw_conn:
        if source_ids:
            placeholders = ",".join("?" for _ in source_ids)
            raw_rows = fetch_dicts(
                raw_conn,
                f"SELECT * FROM raw_records WHERE source_id IN ({placeholders}) ORDER BY source_id, record_hash",
                tuple(source_ids),
            )
            dlq_count = raw_conn.execute(
                f"SELECT COUNT(*) FROM raw_dlq_events WHERE source_id IN ({placeholders})",
                tuple(source_ids),
            ).fetchone()[0]
        else:
            raw_rows = fetch_dicts(raw_conn, "SELECT * FROM raw_records ORDER BY source_id, record_hash")
            dlq_count = raw_conn.execute("SELECT COUNT(*) FROM raw_dlq_events").fetchone()[0]

    present_sources = sorted({r["source_id"] for r in raw_rows})
    filter_hash = compute_filter_hash(present_sources, extraction_profile, cleaning_rule)

    cleaned_rows, dups_removed = _apply_cleaning_rule(raw_rows, cleaning_rule)

    # Deterministic split assignment (external source isolated as out-of-domain stress test)
    feature_rows: list[tuple[Any, ...]] = []
    cleansed_tuples: list[tuple[Any, ...]] = []
    for r in cleaned_rows:
        cleansed_tuples.append(
            (
                run_id,
                pipeline_version,
                r["record_hash"],
                r["source_id"],
                r["customer_id"],
                r["tenure_months"],
                r["monthly_charges"],
                r["total_charges"],
                r["support_tickets"],
                r["contract_months"],
                r["plan_type"],
                r["payment_method"],
                r["region"],
                r["churn"],
                cleaning_rule,
            )
        )
        if r["source_id"] not in primary_sources:
            split_role = "external"
        else:
            bucket = int(r["record_hash"][:8], 16) % 100
            split_role = "test" if bucket < 20 else "train"
        tenure = r["tenure_months"]
        total = r["total_charges"]
        cpt = round(float(total) / max(float(tenure), 1.0), 4) if (total is not None and tenure is not None) else None
        feature_rows.append(
            (
                run_id,
                pipeline_version,
                r["record_hash"],
                r["source_id"],
                split_role,
                r["tenure_months"],
                r["monthly_charges"],
                r["total_charges"],
                cpt,
                r["support_tickets"],
                r["contract_months"],
                r["plan_type"],
                r["payment_method"],
                r["region"],
                r["churn"],
            )
        )

    # Populate extraction_variation_matrix across all rules for each source
    variation_rows: list[tuple[Any, ...]] = []
    rules_to_compare = ("baseline_strict", "dedup_impute_median", "winsorize_outliers")
    for src in present_sources:
        src_raw = [r for r in raw_rows if r["source_id"] == src]
        base_rows, base_dups = _apply_cleaning_rule(src_raw, "baseline_strict")
        base_count = len(base_rows)
        base_null = _null_rate(base_rows)
        for rule in rules_to_compare:
            var_rows, var_dups = _apply_cleaning_rule(src_raw, rule)
            v_count = len(var_rows)
            v_null = _null_rate(var_rows)
            churn_vals = [r["churn"] for r in var_rows if r.get("churn") is not None]
            churn_rate = round(sum(churn_vals) / len(churn_vals), 6) if churn_vals else None
            variation_rows.append(
                (
                    run_id,
                    pipeline_version,
                    src,
                    extraction_profile,
                    compute_filter_hash([src], extraction_profile, rule),
                    rule,
                    v_count,
                    v_null,
                    var_dups - base_dups,
                    churn_rate,
                    v_count - base_count,
                    round(v_null - base_null, 6),
                )
            )

    with store.connect_cleansing() as c_conn:
        c_conn.execute(
            """
            INSERT INTO cleansing_run_manifest (
                run_id, pipeline_version, status, source_ids, filter_hash, cleaning_rule,
                rows_input, rows_output, rows_dlq, duplicates_removed, notes
            ) VALUES (?, ?, 'draft', ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                run_id,
                pipeline_version,
                ",".join(present_sources),
                filter_hash,
                cleaning_rule,
                len(raw_rows),
                len(cleaned_rows),
                int(dlq_count),
                dups_removed,
                notes,
            ),
        )
        c_conn.executemany(
            """
            INSERT INTO cleansed_records (
                run_id, pipeline_version, record_hash, source_id, customer_id,
                tenure_months, monthly_charges, total_charges, support_tickets,
                contract_months, plan_type, payment_method, region, churn, cleaning_rule
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            cleansed_tuples,
        )
        c_conn.executemany(
            """
            INSERT INTO cleansed_features (
                run_id, pipeline_version, record_hash, source_id, split_role,
                tenure_months, monthly_charges, total_charges, charge_per_tenure,
                support_tickets, contract_months, plan_type, payment_method, region, churn
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            feature_rows,
        )
        c_conn.executemany(
            """
            INSERT INTO extraction_variation_matrix (
                run_id, pipeline_version, source_id, extraction_profile, filter_hash, cleaning_rule,
                row_count, null_rate, duplicate_delta, churn_rate,
                baseline_row_delta, baseline_null_delta
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            variation_rows,
        )

    elapsed_ms = round((time.perf_counter() - t0) * 1000, 2)
    result = {
        "run_id": run_id,
        "pipeline_version": pipeline_version,
        "status": "draft",
        "source_ids": present_sources,
        "filter_hash": filter_hash,
        "cleaning_rule": cleaning_rule,
        "rows_input": len(raw_rows),
        "rows_output": len(cleaned_rows),
        "rows_dlq": int(dlq_count),
        "duplicates_removed": dups_removed,
        "variations_recorded": len(variation_rows),
        "duration_ms": elapsed_ms,
    }
    if logger is not None:
        logger.info("cleansing_run_created", **result)
    if metrics is not None:
        labels = {"run_id": run_id, "pipeline_version": pipeline_version}
        metrics.set_gauge("mdmp_cleansing_rows_output", len(cleaned_rows), labels)
        metrics.set_gauge("mdmp_cleansing_duration_ms", elapsed_ms, labels)
    return result
