"""Optional live infrastructure adapters: RabbitMQ (pika), MinIO/S3 (boto3), Redis (redis-py).

Each adapter uses lazy imports so zero-infra SQLite/CI runs never require external brokers
or cloud SDK connections. Instantiate via ``from_env()`` helpers, which return ``None`` when
the corresponding environment variable is unset.
"""

from __future__ import annotations

import json
import os
from datetime import datetime, timezone
from pathlib import Path
from typing import Any


class RabbitMQPublisher:
    """Publishes durable pipeline & DLQ events to RabbitMQ (pipeline.events / pipeline.dlx)."""

    def __init__(
        self,
        url: str,
        exchange: str = "pipeline.events",
        dlx_exchange: str = "pipeline.dlx",
        pika_module: Any | None = None,
    ) -> None:
        self.url = url
        self.exchange = exchange
        self.dlx_exchange = dlx_exchange
        self._pika = pika_module
        self._conn: Any = None
        self._channel: Any = None

    def _ensure_channel(self) -> tuple[Any, Any]:
        if self._pika is None:
            import pika  # type: ignore[import-not-found]

            self._pika = pika
        if self._conn is None or getattr(self._conn, "is_closed", False):
            params = self._pika.URLParameters(self.url)
            self._conn = self._pika.BlockingConnection(params)
            self._channel = self._conn.channel()
        return self._pika, self._channel

    def publish_event(self, routing_key: str, payload: dict[str, Any], exchange: str | None = None) -> None:
        pika, channel = self._ensure_channel()
        body = json.dumps(
            {
                "published_at": datetime.now(timezone.utc).isoformat(),
                **payload,
            },
            default=str,
        ).encode("utf-8")
        props = pika.BasicProperties(content_type="application/json", delivery_mode=2)
        channel.basic_publish(
            exchange=exchange or self.exchange,
            routing_key=routing_key,
            body=body,
            properties=props,
        )

    def publish_dlq_event(self, payload: dict[str, Any]) -> None:
        """Route a failed chunk/row directly into the dead-letter exchange (pipeline.dlx)."""
        self.publish_event(routing_key="dlq", payload=payload, exchange=self.dlx_exchange)

    def close(self) -> None:
        if self._conn is not None and not getattr(self._conn, "is_closed", False):
            self._conn.close()
        self._conn = None
        self._channel = None

    def __enter__(self) -> RabbitMQPublisher:
        return self

    def __exit__(self, *_: object) -> None:
        self.close()

    @classmethod
    def from_env(cls) -> RabbitMQPublisher | None:
        url = os.environ.get("RABBITMQ_URL", "").strip()
        if not url:
            return None
        return cls(url=url)


class ObjectStorageClient:
    """S3-compatible object storage client targeting MinIO or AWS S3 via boto3."""

    def __init__(
        self,
        endpoint_url: str,
        access_key: str,
        secret_key: str,
        region: str = "us-east-1",
        s3_client: Any | None = None,
    ) -> None:
        self.endpoint_url = endpoint_url
        self.access_key = access_key
        self.secret_key = secret_key
        self.region = region
        self._client = s3_client

    def _get_client(self) -> Any:
        if self._client is None:
            import boto3  # type: ignore[import-not-found]

            self._client = boto3.client(
                "s3",
                endpoint_url=self.endpoint_url,
                aws_access_key_id=self.access_key,
                aws_secret_access_key=self.secret_key,
                region_name=self.region,
            )
        return self._client

    def ensure_bucket(self, bucket: str) -> None:
        client = self._get_client()
        existing = {b["Name"] for b in client.list_buckets().get("Buckets", [])}
        if bucket not in existing:
            client.create_bucket(Bucket=bucket)

    def upload_file(self, local_path: Path, bucket: str, object_key: str) -> str:
        client = self._get_client()
        client.upload_file(str(local_path), bucket, object_key)
        return f"s3://{bucket}/{object_key}"

    def download_file(self, bucket: str, object_key: str, local_path: Path) -> Path:
        local_path.parent.mkdir(parents=True, exist_ok=True)
        client = self._get_client()
        client.download_file(bucket, object_key, str(local_path))
        return local_path

    def list_objects(self, bucket: str, prefix: str = "") -> list[str]:
        client = self._get_client()
        resp = client.list_objects_v2(Bucket=bucket, Prefix=prefix)
        return [item["Key"] for item in resp.get("Contents", [])]

    def presigned_url(self, bucket: str, object_key: str, expires_in: int = 3600) -> str:
        client = self._get_client()
        return str(
            client.generate_presigned_url(
                "get_object",
                Params={"Bucket": bucket, "Key": object_key},
                ExpiresIn=expires_in,
            )
        )

    @classmethod
    def from_env(cls) -> ObjectStorageClient | None:
        endpoint = os.environ.get("OBJECT_STORAGE_ENDPOINT", "").strip()
        access_key = os.environ.get("OBJECT_STORAGE_ACCESS_KEY", "").strip()
        secret_key = os.environ.get("OBJECT_STORAGE_SECRET_KEY", "").strip()
        if not (endpoint and access_key and secret_key):
            return None
        return cls(
            endpoint_url=endpoint,
            access_key=access_key,
            secret_key=secret_key,
            region=os.environ.get("OBJECT_STORAGE_REGION", "us-east-1"),
        )


class RedisCacheClient:
    """JSON cache wrapper around Redis (redis-py) for dashboard manifests & metrics."""

    def __init__(self, url: str, redis_client: Any | None = None) -> None:
        self.url = url
        self._client = redis_client

    def _get_client(self) -> Any:
        if self._client is None:
            import redis  # type: ignore[import-not-found]

            self._client = redis.Redis.from_url(self.url, decode_responses=True, socket_timeout=5)
        return self._client

    def ping(self) -> bool:
        return bool(self._get_client().ping())

    def get_json(self, key: str) -> Any | None:
        raw = self._get_client().get(key)
        if raw is None:
            return None
        return json.loads(raw)

    def set_json(self, key: str, value: Any, ttl_seconds: int = 60) -> None:
        self._get_client().setex(key, ttl_seconds, json.dumps(value, default=str))

    def delete(self, key: str) -> None:
        self._get_client().delete(key)

    def invalidate_prefix(self, prefix: str) -> int:
        client = self._get_client()
        keys = list(client.scan_iter(match=f"{prefix}*"))
        if not keys:
            return 0
        return int(client.delete(*keys))

    @classmethod
    def from_env(cls) -> RedisCacheClient | None:
        url = os.environ.get("REDIS_URL", "").strip()
        if not url:
            return None
        return cls(url=url)
