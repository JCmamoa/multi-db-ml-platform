"""Structured JSON logging, Prometheus metrics export, retry, and circuit breaker."""

from __future__ import annotations

import functools
import json
import random
import threading
import time
from collections import defaultdict
from collections.abc import Callable
from datetime import datetime, timezone
from pathlib import Path
from typing import Any, TypeVar

T = TypeVar("T")


class StructuredLogger:
    """Emits single-line JSON logs with correlation IDs (run_id, pipeline_version, batch_id)."""

    def __init__(self, component: str, log_path: Path | None = None) -> None:
        self.component = component
        self.log_path = log_path
        self.records: list[dict[str, Any]] = []
        self._lock = threading.Lock()
        if self.log_path is not None:
            self.log_path.parent.mkdir(parents=True, exist_ok=True)

    def emit(self, level: str, event: str, **fields: Any) -> dict[str, Any]:
        payload: dict[str, Any] = {
            "ts": datetime.now(timezone.utc).isoformat(),
            "level": level.upper(),
            "component": self.component,
            "event": event,
            **fields,
        }
        with self._lock:
            self.records.append(payload)
            if self.log_path is not None:
                with self.log_path.open("a", encoding="utf-8") as fh:
                    fh.write(json.dumps(payload, default=str) + "\n")
        return payload

    def info(self, event: str, **fields: Any) -> dict[str, Any]:
        return self.emit("INFO", event, **fields)

    def warning(self, event: str, **fields: Any) -> dict[str, Any]:
        return self.emit("WARNING", event, **fields)

    def error(self, event: str, **fields: Any) -> dict[str, Any]:
        return self.emit("ERROR", event, **fields)


class MetricsRegistry:
    """Minimal thread-safe counter/gauge registry with Prometheus text rendering."""

    def __init__(self) -> None:
        self._counters: dict[tuple[str, tuple[tuple[str, str], ...]], float] = defaultdict(float)
        self._gauges: dict[tuple[str, tuple[tuple[str, str], ...]], float] = {}
        self._lock = threading.Lock()

    @staticmethod
    def _key(name: str, labels: dict[str, str] | None) -> tuple[str, tuple[tuple[str, str], ...]]:
        return (name, tuple(sorted((labels or {}).items())))

    def inc(self, name: str, value: float = 1.0, labels: dict[str, str] | None = None) -> None:
        with self._lock:
            self._counters[self._key(name, labels)] += value

    def set_gauge(self, name: str, value: float, labels: dict[str, str] | None = None) -> None:
        with self._lock:
            self._gauges[self._key(name, labels)] = value

    def render_prometheus(self) -> str:
        lines: list[str] = []
        with self._lock:
            seen_names: set[str] = set()
            for (name, label_items), value in sorted(self._counters.items()):
                if name not in seen_names:
                    lines.append(f"# TYPE {name} counter")
                    seen_names.add(name)
                label_str = ",".join(f'{k}="{v}"' for k, v in label_items)
                lines.append(f"{name}{{{label_str}}} {value}" if label_str else f"{name} {value}")
            for (name, label_items), value in sorted(self._gauges.items()):
                if name not in seen_names:
                    lines.append(f"# TYPE {name} gauge")
                    seen_names.add(name)
                label_str = ",".join(f'{k}="{v}"' for k, v in label_items)
                lines.append(f"{name}{{{label_str}}} {value}" if label_str else f"{name} {value}")
        return "\n".join(lines) + ("\n" if lines else "")

    def write_prometheus(self, path: Path) -> None:
        path.parent.mkdir(parents=True, exist_ok=True)
        path.write_text(self.render_prometheus(), encoding="utf-8")


class CircuitBreakerOpenError(RuntimeError):
    """Raised when a call is rejected because the circuit breaker is open."""


class CircuitBreaker:
    """Simple failure-threshold circuit breaker protecting external/DB calls."""

    def __init__(self, failure_threshold: int = 3, recovery_seconds: float = 30.0) -> None:
        if failure_threshold < 1:
            raise ValueError("failure_threshold must be >= 1")
        self.failure_threshold = failure_threshold
        self.recovery_seconds = recovery_seconds
        self.failure_count = 0
        self.opened_at: float | None = None

    @property
    def state(self) -> str:
        if self.opened_at is None:
            return "closed"
        if (time.monotonic() - self.opened_at) >= self.recovery_seconds:
            return "half_open"
        return "open"

    def call(self, fn: Callable[..., T], *args: Any, **kwargs: Any) -> T:
        if self.state == "open":
            raise CircuitBreakerOpenError("Circuit breaker is open; call rejected")
        try:
            result = fn(*args, **kwargs)
        except Exception:
            self.failure_count += 1
            if self.failure_count >= self.failure_threshold:
                self.opened_at = time.monotonic()
            raise
        self.failure_count = 0
        self.opened_at = None
        return result


def retry_with_backoff(
    max_attempts: int = 3,
    base_delay: float = 0.05,
    max_delay: float = 1.0,
    exceptions: tuple[type[BaseException], ...] = (Exception,),
    jitter: bool = False,
) -> Callable[[Callable[..., T]], Callable[..., T]]:
    """Decorator retrying transient errors with exponential backoff."""

    def decorator(fn: Callable[..., T]) -> Callable[..., T]:
        @functools.wraps(fn)
        def wrapper(*args: Any, **kwargs: Any) -> T:
            delay = base_delay
            for attempt in range(1, max_attempts + 1):
                try:
                    return fn(*args, **kwargs)
                except exceptions:
                    if attempt == max_attempts:
                        raise
                    sleep_for = min(delay, max_delay)
                    if jitter:
                        sleep_for *= 0.5 + random.random()
                    time.sleep(sleep_for)
                    delay *= 2
            raise RuntimeError("Unreachable retry loop state")  # pragma: no cover

        return wrapper

    return decorator
