"""Lightweight readiness check for local databases and runtime artifacts."""

from __future__ import annotations

import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path


def check_local_sqlite(data_dir: Path) -> dict[str, object]:
    db_dir = data_dir / "dbs"
    statuses: dict[str, object] = {}
    for name in ("extracted_db.sqlite", "raw_db.sqlite", "cleansing_db.sqlite"):
        path = db_dir / name
        statuses[name] = {
            "exists": path.exists(),
            "bytes": path.stat().st_size if path.exists() else 0,
        }
    return {
        "backend": "sqlite",
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "healthy": all(v["exists"] for v in statuses.values()),  # type: ignore[index]
        "databases": statuses,
    }


def check_postgres() -> dict[str, object]:
    import psycopg  # imported lazily for zero-dependency sqlite mode

    urls = {
        "extracted_db": os.environ.get("EXTRACTED_DB_URL", ""),
        "raw_db": os.environ.get("RAW_DB_URL", ""),
        "cleansing_db": os.environ.get("CLEANSING_DB_URL", ""),
    }
    statuses: dict[str, object] = {}
    for name, url in urls.items():
        if not url:
            statuses[name] = {"healthy": False, "error": "URL not set"}
            continue
        try:
            with psycopg.connect(url, connect_timeout=3) as conn:
                with conn.cursor() as cur:
                    cur.execute("SELECT 1")
                    cur.fetchone()
            statuses[name] = {"healthy": True}
        except Exception as exc:  # pragma: no cover - requires live postgres
            statuses[name] = {"healthy": False, "error": str(exc)}
    return {
        "backend": "postgres",
        "checked_at": datetime.now(timezone.utc).isoformat(),
        "healthy": all(bool(v.get("healthy")) for v in statuses.values()),
        "databases": statuses,
    }


def main() -> int:
    backend = os.environ.get("STORAGE_BACKEND", "sqlite").lower()
    data_dir = Path(os.environ.get("DATA_DIR", "runtime_data"))
    report = check_postgres() if backend == "postgres" else check_local_sqlite(data_dir)
    print(json.dumps(report, indent=2))
    return 0 if report["healthy"] else 1


if __name__ == "__main__":
    sys.exit(main())
