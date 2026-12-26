"""Unit tests for PostgreSQL (psycopg), RabbitMQ (pika), MinIO/S3 (boto3), Redis, and live connectors."""

from __future__ import annotations

import hashlib
import http.server
import json
import threading
import zipfile
from pathlib import Path
from typing import Any

import pytest

from exporters.async_exporter import export_run_bundle
from ingestion.connectors import (
    ChecksumMismatchError,
    ConnectorConfigError,
    fetch_https_csv,
    fetch_kaggle_dataset,
    safe_extract_zip,
)
from ingestion.make_fixtures import generate_source_csvs
from processing.integrations import ObjectStorageClient, RabbitMQPublisher, RedisCacheClient
from processing.pipeline import build_cleansing_run, ingest_sources_to_extracted_and_raw
from processing.storage import PostgresConnWrapper, ThreeDBStore, translate_sql_for_postgres


class _FakePGCursor:
    def __init__(self) -> None:
        self.executed: list[tuple[str, Any]] = []
        self.description = [("run_id",), ("rows_output",)]
        self.rowcount = 1
        self._rows: list[tuple[Any, ...]] = [("r1", 42)]

    def execute(self, sql: str, params: Any = ()) -> None:
        self.executed.append((sql, params))

    def executemany(self, sql: str, seq: list[tuple[Any, ...]]) -> None:
        self.executed.append((sql, seq))
        self.rowcount = len(seq)

    def fetchone(self) -> tuple[Any, ...] | None:
        return self._rows[0] if self._rows else None

    def fetchall(self) -> list[tuple[Any, ...]]:
        return list(self._rows)


class _FakePGConn:
    def __init__(self) -> None:
        self.cur = _FakePGCursor()
        self.committed = False
        self.rolled_back = False
        self.closed = False

    def cursor(self) -> _FakePGCursor:
        return self.cur

    def commit(self) -> None:
        self.committed = True

    def rollback(self) -> None:
        self.rolled_back = True

    def close(self) -> None:
        self.closed = True


class _FakePikaChannel:
    def __init__(self) -> None:
        self.published: list[dict[str, Any]] = []

    def basic_publish(self, exchange: str, routing_key: str, body: bytes, properties: Any) -> None:
        self.published.append(
            {
                "exchange": exchange,
                "routing_key": routing_key,
                "body": json.loads(body.decode("utf-8")),
                "delivery_mode": properties.delivery_mode,
            }
        )


class _FakePikaConn:
    def __init__(self, _params: Any) -> None:
        self.is_closed = False
        self.ch = _FakePikaChannel()

    def channel(self) -> _FakePikaChannel:
        return self.ch

    def close(self) -> None:
        self.is_closed = True


class _FakePikaProps:
    def __init__(self, content_type: str, delivery_mode: int) -> None:
        self.content_type = content_type
        self.delivery_mode = delivery_mode


class _FakePikaModule:
    BasicProperties = _FakePikaProps

    def __init__(self) -> None:
        self.last_conn: _FakePikaConn | None = None

    @staticmethod
    def URLParameters(url: str) -> str:
        return url

    def BlockingConnection(self, params: str) -> _FakePikaConn:
        self.last_conn = _FakePikaConn(params)
        return self.last_conn


class _FakeS3Client:
    def __init__(self) -> None:
        self.buckets: set[str] = set()
        self.uploads: list[tuple[str, str, str]] = []

    def list_buckets(self) -> dict[str, list[dict[str, str]]]:
        return {"Buckets": [{"Name": b} for b in self.buckets]}

    def create_bucket(self, Bucket: str) -> None:
        self.buckets.add(Bucket)

    def upload_file(self, filename: str, bucket: str, key: str) -> None:
        self.uploads.append((filename, bucket, key))

    def download_file(self, bucket: str, key: str, filename: str) -> None:
        Path(filename).write_text(f"{bucket}/{key}", encoding="utf-8")

    def list_objects_v2(self, Bucket: str, Prefix: str = "") -> dict[str, list[dict[str, str]]]:
        return {"Contents": [{"Key": k} for _, b, k in self.uploads if b == Bucket and k.startswith(Prefix)]}

    def generate_presigned_url(self, _op: str, Params: dict[str, str], ExpiresIn: int) -> str:
        return f"https://minio.local/{Params['Bucket']}/{Params['Key']}?exp={ExpiresIn}"


class _FakeRedis:
    def __init__(self) -> None:
        self.store: dict[str, tuple[str, int]] = {}

    def ping(self) -> bool:
        return True

    def get(self, key: str) -> str | None:
        item = self.store.get(key)
        return item[0] if item else None

    def setex(self, key: str, ttl: int, val: str) -> None:
        self.store[key] = (val, ttl)

    def delete(self, *keys: str) -> int:
        removed = 0
        for k in keys:
            if k in self.store:
                del self.store[k]
                removed += 1
        return removed

    def scan_iter(self, match: str) -> list[str]:
        prefix = match.rstrip("*")
        return [k for k in list(self.store) if k.startswith(prefix)]


def test_postgres_sql_translation_preserves_quotes_and_rewrites_dialect() -> None:
    sql = """
    INSERT OR IGNORE INTO raw_records (source_id, note, updated_at)
    VALUES (?, 'why?', strftime('%Y-%m-%dT%H:%M:%fZ', 'now'));
    """
    pg = translate_sql_for_postgres(sql)
    assert "INSERT INTO raw_records" in pg
    assert "ON CONFLICT DO NOTHING;" in pg
    assert "VALUES (%s, 'why?', NOW())" in pg
    assert "strftime" not in pg


def test_postgres_conn_wrapper_tracks_rowcount_and_hybrid_rows() -> None:
    fake_conn = _FakePGConn()
    wrapper = PostgresConnWrapper(fake_conn)
    row = wrapper.execute("SELECT run_id, rows_output FROM cleansing_run_manifest WHERE run_id = ?", ("r1",)).fetchone()
    assert row["run_id"] == "r1"
    assert row[1] == 42
    assert wrapper.total_changes == 1
    wrapper.executemany(
        "INSERT OR IGNORE INTO extracted_records (batch_id, row_number) VALUES (?, ?)",
        [("b1", 1), ("b1", 2)],
    )
    assert wrapper.total_changes == 3
    wrapper.commit()
    assert fake_conn.committed


def test_three_db_store_rejects_invalid_backend_and_missing_pg_url() -> None:
    with pytest.raises(ValueError, match="Unsupported STORAGE_BACKEND"):
        ThreeDBStore(backend="oracle")
    store = ThreeDBStore(backend="postgres", extracted_db_url="", raw_db_url="", cleansing_db_url="")
    with pytest.raises(ValueError, match="extracted_db"):
        with store.connect_extracted():
            pass


def test_rabbitmq_publisher_sends_durable_events_and_dlq() -> None:
    fake_pika = _FakePikaModule()
    with RabbitMQPublisher("amqp://guest:guest@localhost:5672/", pika_module=fake_pika) as pub:
        pub.publish_event("export.completed", {"run_id": "r2"})
        pub.publish_dlq_event({"row_number": 10, "error_type": "ValueError"})
        assert fake_pika.last_conn is not None
        msgs = fake_pika.last_conn.ch.published
        assert len(msgs) == 2
        assert msgs[0]["exchange"] == "pipeline.events"
        assert msgs[0]["routing_key"] == "export.completed"
        assert msgs[0]["delivery_mode"] == 2
        assert msgs[1]["exchange"] == "pipeline.dlx"
        assert msgs[1]["routing_key"] == "dlq"
    assert fake_pika.last_conn.is_closed


def test_object_storage_client_bucket_upload_list_presign(tmp_path: Path) -> None:
    s3 = _FakeS3Client()
    client = ObjectStorageClient("http://localhost:9000", "ak", "sk", s3_client=s3)
    client.ensure_bucket("async-exports")
    sample = tmp_path / "report.xlsx"
    sample.write_text("demo", encoding="utf-8")
    uri = client.upload_file(sample, "async-exports", "1.1.0/r2/report.xlsx")
    assert uri == "s3://async-exports/1.1.0/r2/report.xlsx"
    assert client.list_objects("async-exports", "1.1.0/") == ["1.1.0/r2/report.xlsx"]
    assert "minio.local/async-exports/1.1.0/r2/report.xlsx" in client.presigned_url("async-exports", "1.1.0/r2/report.xlsx")


def test_redis_cache_client_json_roundtrip_and_prefix_invalidation() -> None:
    fake = _FakeRedis()
    cache = RedisCacheClient("redis://localhost:6379/0", redis_client=fake)
    assert cache.ping()
    cache.set_json("mdmp:manifests:1", [{"run_id": "r1"}], ttl_seconds=60)
    cache.set_json("mdmp:manifests:2", [{"run_id": "r2"}], ttl_seconds=60)
    cache.set_json("mdmp:other", {"ok": True}, ttl_seconds=60)
    assert cache.get_json("mdmp:manifests:1") == [{"run_id": "r1"}]
    assert cache.invalidate_prefix("mdmp:manifests:") == 2
    assert cache.get_json("mdmp:manifests:1") is None
    assert cache.get_json("mdmp:other") == {"ok": True}


def test_fetch_https_csv_streaming_and_checksum_verification(tmp_path: Path) -> None:
    serve_dir = tmp_path / "srv"
    serve_dir.mkdir()
    csv_file = serve_dir / "sample.csv"
    payload = b"id,value\n1,10\n2,20\n"
    csv_file.write_bytes(payload)
    good_sha = hashlib.sha256(payload).hexdigest()

    class _QuietHandler(http.server.SimpleHTTPRequestHandler):
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            super().__init__(*args, directory=str(serve_dir), **kwargs)

        def log_message(self, format: str, *args: Any) -> None:  # noqa: A002
            return

    server = http.server.ThreadingHTTPServer(("127.0.0.1", 0), _QuietHandler)
    port = server.server_address[1]
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()
    try:
        dest = tmp_path / "dl" / "sample.csv"
        info = fetch_https_csv(f"http://127.0.0.1:{port}/sample.csv", dest, expected_sha256=good_sha)
        assert info["sha256"] == good_sha
        assert dest.read_bytes() == payload

        with pytest.raises(ChecksumMismatchError):
            fetch_https_csv(f"http://127.0.0.1:{port}/sample.csv", tmp_path / "dl" / "bad.csv", expected_sha256="0" * 64)
    finally:
        server.shutdown()
        server.server_close()


def test_safe_extract_zip_blocks_zip_slip(tmp_path: Path) -> None:
    bad_zip = tmp_path / "evil.zip"
    with zipfile.ZipFile(bad_zip, "w") as zf:
        zf.writestr("../escape.txt", "nope")
    with pytest.raises(ValueError, match="Unsafe archive member"):
        safe_extract_zip(bad_zip, tmp_path / "out")


def test_fetch_kaggle_dataset_fails_loudly_without_credentials(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.delenv("KAGGLE_USERNAME", raising=False)
    monkeypatch.delenv("KAGGLE_KEY", raising=False)
    monkeypatch.setattr(Path, "home", lambda: tmp_path / "empty_home")
    with pytest.raises(ConnectorConfigError, match="Kaggle credentials missing"):
        fetch_kaggle_dataset("blastchar/telco-customer-churn", tmp_path / "out")


def test_pipeline_and_exporter_dispatch_to_rabbitmq_and_minio(tmp_path: Path) -> None:
    store = ThreeDBStore(tmp_path / "rt")
    store.init_all()
    paths = generate_source_csvs(tmp_path / "fx", seed=11, scale=0.2)
    fake_pika = _FakePikaModule()
    fake_s3 = _FakeS3Client()
    mq = RabbitMQPublisher("amqp://localhost:5672/", pika_module=fake_pika)
    s3 = ObjectStorageClient("http://localhost:9000", "ak", "sk", s3_client=fake_s3)

    ingest_sources_to_extracted_and_raw(store, paths, batch_prefix="b1", chunk_size=50, mq_publisher=mq)
    assert fake_pika.last_conn is not None
    dlq_msgs = [m for m in fake_pika.last_conn.ch.published if m["exchange"] == "pipeline.dlx"]
    assert len(dlq_msgs) > 0

    build_cleansing_run(store, run_id="r_int", pipeline_version="1.0.0")
    exp = export_run_bundle(store, run_id="r_int", pipeline_version="1.0.0", output_dir=tmp_path / "exp", storage_client=s3, mq_publisher=mq)
    assert len(exp["uploaded_uris"]) == 3
    export_msgs = [m for m in fake_pika.last_conn.ch.published if m["routing_key"] == "export.completed"]
    assert len(export_msgs) == 1
