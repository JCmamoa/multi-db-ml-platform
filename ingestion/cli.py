"""CLI entrypoint for fetching external or synthetic sources and ingesting into extracted_db/raw_db."""

from __future__ import annotations

import argparse
import json
from pathlib import Path

from ingestion.connectors import fetch_https_csv, fetch_kaggle_dataset
from ingestion.make_fixtures import generate_source_csvs
from processing.integrations import RabbitMQPublisher
from processing.observability import MetricsRegistry, StructuredLogger
from processing.pipeline import ingest_sources_to_extracted_and_raw
from processing.storage import ThreeDBStore


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingest CSV sources into extracted_db and raw_db.")
    parser.add_argument("--source", choices=["synthetic", "https", "kaggle"], default="synthetic")
    parser.add_argument("--source-id", default="kaggle_telco", help="Target schema mapping key for https/kaggle")
    parser.add_argument("--url", help="HTTPS URL when --source=https")
    parser.add_argument("--expected-sha256", help="Optional SHA-256 verification for --source=https")
    parser.add_argument("--kaggle-dataset", help="Kaggle slug <owner>/<dataset> when --source=kaggle")
    parser.add_argument("--batch-prefix", default="cli_batch")
    parser.add_argument("--chunk-size", type=int, default=200)
    parser.add_argument("--data-dir", type=Path, default=Path("runtime_data"))
    args = parser.parse_args()

    dl_dir = args.data_dir / "downloads"
    if args.source == "synthetic":
        source_paths = generate_source_csvs(args.data_dir / "fixtures", seed=42, scale=1.0)
    elif args.source == "https":
        if not args.url:
            parser.error("--url is required when --source=https")
        dest = dl_dir / f"{args.source_id}.csv"
        fetch_https_csv(args.url, dest, expected_sha256=args.expected_sha256)
        source_paths = {args.source_id: dest}
    else:
        if not args.kaggle_dataset:
            parser.error("--kaggle-dataset is required when --source=kaggle")
        files = fetch_kaggle_dataset(args.kaggle_dataset, dl_dir)
        csvs = [f for f in files if f.suffix.lower() == ".csv"]
        if not csvs:
            raise RuntimeError(f"No CSV found after downloading {args.kaggle_dataset}")
        source_paths = {args.source_id: csvs[0]}

    store = ThreeDBStore.from_env(args.data_dir)
    store.init_all()
    logger = StructuredLogger("mdmp.ingest.cli", log_path=args.data_dir / "logs" / "pipeline_events.jsonl")
    metrics = MetricsRegistry()
    mq = RabbitMQPublisher.from_env()
    try:
        summaries = ingest_sources_to_extracted_and_raw(
            store=store,
            source_paths=source_paths,
            batch_prefix=args.batch_prefix,
            chunk_size=args.chunk_size,
            logger=logger,
            metrics=metrics,
            dlq_jsonl_path=args.data_dir / "dlq" / "dlq_events.jsonl",
            mq_publisher=mq,
        )
    finally:
        if mq is not None:
            mq.close()

    print(json.dumps([s.__dict__ for s in summaries], indent=2))


if __name__ == "__main__":
    main()
