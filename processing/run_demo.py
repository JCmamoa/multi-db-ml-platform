"""End-to-end deterministic demo runner covering all 7 phases across 3 isolated DBs."""

from __future__ import annotations

import argparse
import json
import os
from pathlib import Path
from typing import Any

from exporters.async_exporter import diff_runs, submit_async_export
from ingestion.make_fixtures import generate_source_csvs
from ml.pipeline import run_batch_ml
from ml.promote import validate_and_promote_run
from processing.integrations import ObjectStorageClient, RabbitMQPublisher, RedisCacheClient
from processing.observability import MetricsRegistry, StructuredLogger
from processing.pipeline import build_cleansing_run, ingest_sources_to_extracted_and_raw
from processing.storage import ThreeDBStore


def run_demo(output_dir: Path, seed: int = 42, scale: float = 1.0) -> dict[str, Any]:
    output_dir.mkdir(parents=True, exist_ok=True)
    log_path = output_dir / "logs" / "pipeline_events.jsonl"
    metrics_path = output_dir / "metrics" / "pipeline.prom"
    dlq_path = output_dir / "dlq" / "dlq_events.jsonl"
    raw_fixtures_dir = output_dir / "fixtures"
    artifacts_dir = output_dir / "models"
    exports_dir = output_dir / "exports"

    # Fresh run directory guarantees clean idempotent demo summaries
    for stale in (log_path, dlq_path):
        if stale.exists():
            stale.unlink()

    logger = StructuredLogger("mdmp.demo", log_path=log_path)
    metrics = MetricsRegistry()
    store = ThreeDBStore.from_env(output_dir)
    store.init_all()

    mq = RabbitMQPublisher.from_env()
    obj_store = ObjectStorageClient.from_env()
    cache = RedisCacheClient.from_env()

    logger.info(
        "demo_start",
        seed=seed,
        scale=scale,
        storage_backend=store.backend,
        rabbitmq_enabled=mq is not None,
        object_storage_enabled=obj_store is not None,
        redis_enabled=cache is not None,
    )
    source_paths = generate_source_csvs(raw_fixtures_dir, seed=seed, scale=scale)

    try:
        ingest_summaries = ingest_sources_to_extracted_and_raw(
            store=store,
            source_paths=source_paths,
            batch_prefix="batch_20261226",
            chunk_size=150,
            logger=logger,
            metrics=metrics,
            dlq_jsonl_path=dlq_path,
            mq_publisher=mq,
        )

        # Run 1: baseline v1.0.0 -> validated -> promoted
        run1_id, ver1 = "run_20261226_001", "1.0.0"
        cleansing_v1 = build_cleansing_run(
            store=store,
            run_id=run1_id,
            pipeline_version=ver1,
            extraction_profile="standard_v1",
            cleaning_rule="baseline_strict",
            notes="Initial baseline run with strict deduplication only.",
            logger=logger,
            metrics=metrics,
        )
        ml_v1 = run_batch_ml(
            store=store,
            run_id=run1_id,
            pipeline_version=ver1,
            model_id="churn_ensemble",
            model_version="1.0.0",
            artifact_dir=artifacts_dir,
            random_state=seed,
            logger=logger,
            metrics=metrics,
        )
        promo_v1 = validate_and_promote_run(
            store=store,
            run_id=run1_id,
            pipeline_version=ver1,
            promote=True,
            logger=logger,
        )

        # Run 2: improved v1.1.0 -> validated -> promoted (automatically deprecates v1.0.0)
        run2_id, ver2 = "run_20261226_002", "1.1.0"
        cleansing_v2 = build_cleansing_run(
            store=store,
            run_id=run2_id,
            pipeline_version=ver2,
            extraction_profile="standard_v1",
            cleaning_rule="winsorize_outliers",
            notes="Median imputation + P99 outlier winsorization; supersedes v1.0.0.",
            logger=logger,
            metrics=metrics,
        )
        ml_v2 = run_batch_ml(
            store=store,
            run_id=run2_id,
            pipeline_version=ver2,
            model_id="churn_ensemble",
            model_version="1.1.0",
            artifact_dir=artifacts_dir,
            random_state=seed,
            logger=logger,
            metrics=metrics,
        )
        promo_v2 = validate_and_promote_run(
            store=store,
            run_id=run2_id,
            pipeline_version=ver2,
            promote=True,
            logger=logger,
        )

        # Async multi-sheet .xlsx + Parquet/csv.gz snapshot + sidecar manifest
        export_future = submit_async_export(
            store=store,
            run_id=run2_id,
            pipeline_version=ver2,
            output_dir=exports_dir,
            logger=logger,
            storage_client=obj_store,
            export_bucket=os.environ.get("OBJECT_STORAGE_BUCKET_EXPORTS", "async-exports"),
            mq_publisher=mq,
        )
        export_result = export_future.result(timeout=60)

        if cache is not None:
            try:
                cache.set_json(
                    "mdmp:active_promoted",
                    {"pipeline_version": ver2, "run_id": run2_id, "status": "promoted"},
                    ttl_seconds=300,
                )
                cache.invalidate_prefix("mdmp:manifests:")
            except Exception as cache_exc:
                logger.warning("redis_cache_update_failed", error=str(cache_exc))
    finally:
        if mq is not None:
            mq.close()

    # Side-by-side diff comparing v1.0.0 vs v1.1.0
    run_diff = diff_runs(store, (ver1, run1_id), (ver2, run2_id))
    diff_path = output_dir / "run_diff.json"
    diff_path.write_text(json.dumps(run_diff, indent=2), encoding="utf-8")

    metrics.write_prometheus(metrics_path)
    logger.info("demo_complete", active_run=f"{ver2}/{run2_id}", export_file=export_result["xlsx_file"])

    summary: dict[str, Any] = {
        "seed": seed,
        "scale": scale,
        "synthetic_notice": "All numbers come from deterministic synthetic fixtures generated by ingestion/make_fixtures.py.",
        "db_sizes_bytes": store.db_sizes(),
        "ingestion": [
            {
                "source_id": s.source_id,
                "batch_id": s.batch_id,
                "rows_received": s.rows_received,
                "rows_normalized": s.rows_normalized,
                "rows_rejected": s.rows_rejected,
                "duplicates_skipped": s.duplicates_skipped,
                "blocked_leakage_columns": s.blocked_leakage_columns,
            }
            for s in ingest_summaries
        ],
        "runs": {
            "v1": {"cleansing": cleansing_v1, "ml": ml_v1, "promotion": promo_v1},
            "v2": {"cleansing": cleansing_v2, "ml": ml_v2, "promotion": promo_v2},
        },
        "active_promoted": {"pipeline_version": ver2, "run_id": run2_id},
        "export": export_result,
        "run_diff": run_diff,
        "metrics_prom_path": str(metrics_path),
        "events_log_path": str(log_path),
    }
    summary_path = output_dir / "demo_summary.json"
    summary_path.write_text(json.dumps(summary, indent=2), encoding="utf-8")
    return summary


def main() -> None:
    parser = argparse.ArgumentParser(description="Run full end-to-end multi-db-ml-platform demo.")
    parser.add_argument("--output-dir", type=Path, default=Path("runtime_data"))
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--scale", type=float, default=1.0)
    args = parser.parse_args()
    summary = run_demo(args.output_dir, seed=args.seed, scale=args.scale)
    print(json.dumps({"active_promoted": summary["active_promoted"], "export": summary["export"]["xlsx_file"]}, indent=2))


if __name__ == "__main__":
    main()
