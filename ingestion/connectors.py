"""Streaming external connectors for public HTTPS/IBM CSVs and authenticated Kaggle datasets."""

from __future__ import annotations

import hashlib
import os
import shutil
import subprocess
import urllib.request
import zipfile
from pathlib import Path

from processing.observability import retry_with_backoff


class ConnectorConfigError(RuntimeError):
    """Raised when credentials or configuration for an external source are missing."""


class ChecksumMismatchError(ValueError):
    """Raised when a downloaded payload fails SHA-256 verification."""


def safe_extract_zip(zip_path: Path, dest_dir: Path) -> list[Path]:
    """Extract zip archive while preventing Zip Slip path traversal attacks."""
    dest_dir.mkdir(parents=True, exist_ok=True)
    resolved_dest = dest_dir.resolve()
    extracted: list[Path] = []
    with zipfile.ZipFile(zip_path, "r") as zf:
        for member in zf.infolist():
            target = (resolved_dest / member.filename).resolve()
            if not str(target).startswith(str(resolved_dest) + os.sep) and target != resolved_dest:
                raise ValueError(f"Unsafe archive member path rejected: {member.filename}")
            zf.extract(member, resolved_dest)
            if target.is_file():
                extracted.append(target)
    return extracted


@retry_with_backoff(max_attempts=3, base_delay=0.2, exceptions=(OSError, urllib.error.URLError))
def fetch_https_csv(
    url: str,
    dest_path: Path,
    expected_sha256: str | None = None,
    timeout: int = 60,
    chunk_bytes: int = 65536,
) -> dict[str, object]:
    """Stream an HTTPS (or HTTP for local test servers) CSV file to disk with optional checksum."""
    dest_path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = dest_path.with_suffix(dest_path.suffix + ".part")
    digest = hashlib.sha256()
    bytes_written = 0

    try:
        with urllib.request.urlopen(url, timeout=timeout) as resp, tmp_path.open("wb") as out:
            while block := resp.read(chunk_bytes):
                out.write(block)
                digest.update(block)
                bytes_written += len(block)

        actual_sha = digest.hexdigest()
        if expected_sha256 and actual_sha.lower() != expected_sha256.lower():
            raise ChecksumMismatchError(
                f"SHA-256 mismatch for {url}: expected {expected_sha256}, got {actual_sha}"
            )
        tmp_path.replace(dest_path)
    finally:
        if tmp_path.exists():
            tmp_path.unlink()

    return {
        "url": url,
        "dest_path": str(dest_path),
        "bytes_written": bytes_written,
        "sha256": actual_sha,
    }


def fetch_kaggle_dataset(
    dataset_slug: str,
    dest_dir: Path,
    file_name: str | None = None,
) -> list[Path]:
    """Download a Kaggle dataset via authenticated CLI (never commits files to Git).

    Requires either ``KAGGLE_USERNAME`` + ``KAGGLE_KEY`` environment variables
    or ``~/.kaggle/kaggle.json``.
    """
    has_env_creds = bool(os.environ.get("KAGGLE_USERNAME") and os.environ.get("KAGGLE_KEY"))
    has_file_creds = (Path.home() / ".kaggle" / "kaggle.json").exists()
    if not (has_env_creds or has_file_creds):
        raise ConnectorConfigError(
            "Kaggle credentials missing. Set KAGGLE_USERNAME and KAGGLE_KEY or place kaggle.json under ~/.kaggle/."
        )

    kaggle_bin = shutil.which("kaggle")
    if not kaggle_bin:
        raise ConnectorConfigError(
            "Kaggle CLI not installed. Install optional dependency with: pip install -e '.[kaggle]'"
        )

    dest_dir.mkdir(parents=True, exist_ok=True)
    cmd = [kaggle_bin, "datasets", "download", "-d", dataset_slug, "-p", str(dest_dir)]
    if file_name:
        cmd.extend(["-f", file_name])
    subprocess.run(cmd, check=True)

    extracted_files: list[Path] = []
    for archive in sorted(dest_dir.glob("*.zip")):
        extracted_files.extend(safe_extract_zip(archive, dest_dir))
    return extracted_files or sorted(dest_dir.glob("*.csv"))
