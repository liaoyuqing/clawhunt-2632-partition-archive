"""Compressed CSV export of detached partitions to object storage."""

from __future__ import annotations

import csv
import gzip
import hashlib
import os
import tempfile
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql


class ArchiveError(RuntimeError):
    """Raised when an archive object cannot be produced or verified."""


@dataclass(frozen=True)
class ArchiveResult:
    key: str
    rows: int
    size_bytes: int
    sha256: str
    local_path: str | None = None


def count_csv_rows(path: Path) -> int:
    """Count data rows (excluding the header) in a gzip-compressed CSV."""
    try:
        with gzip.open(path, "rt", encoding="utf-8", newline="") as handle:
            reader = csv.reader(handle)
            header = next(reader, None)
            if header is None:
                return 0
            return sum(1 for _ in reader)
    except (OSError, EOFError) as exc:
        raise ArchiveError(f"cannot read back archive file {path.name}: {exc}") from exc


def export_partition_to_csv_gz(
    conn: psycopg.Connection, partition: str, dest_tmp: Path
) -> tuple[str, int, int]:
    """COPY the partition to a gzip CSV file; return (sha256, bytes, data rows)."""
    digest = hashlib.sha256()
    dest_tmp.parent.mkdir(parents=True, exist_ok=True)
    with open(dest_tmp, "wb") as raw:
        with gzip.GzipFile(fileobj=raw, mode="wb", mtime=0) as gz:
            with conn.cursor() as cur:
                copy_stmt = sql.SQL(
                    "COPY (SELECT * FROM {} ORDER BY occurred_at, id) "
                    "TO STDOUT WITH (FORMAT csv, HEADER true)"
                ).format(sql.Identifier(partition))
                with cur.copy(copy_stmt) as copy:
                    for chunk in copy:
                        data = bytes(chunk)
                        digest.update(data)
                        gz.write(data)
    return digest.hexdigest(), dest_tmp.stat().st_size, count_csv_rows(dest_tmp)


class LocalArchiveStore:
    """Filesystem-backed store used for development, tests and on-prem mounts."""

    def __init__(self, root: Path | str) -> None:
        self.root = Path(root)

    def store(
        self, conn: psycopg.Connection, table: str, partition: str, month_key: str
    ) -> ArchiveResult:
        key = f"{table}/dt={month_key}/{partition}.csv.gz"
        dest = self.root / key
        try:
            dest.parent.mkdir(parents=True, exist_ok=True)
        except OSError as exc:
            raise ArchiveError(f"cannot create archive directory {dest.parent}: {exc}") from exc
        tmp = dest.with_name(dest.name + ".part")
        try:
            digest, size, rows = export_partition_to_csv_gz(conn, partition, tmp)
            os.replace(tmp, dest)
        except ArchiveError:
            raise
        except (OSError, psycopg.Error) as exc:
            raise ArchiveError(f"failed to archive {partition}: {exc}") from exc
        finally:
            if tmp.exists():
                try:
                    tmp.unlink()
                except OSError:
                    pass
        return ArchiveResult(key=key, rows=rows, size_bytes=size, sha256=digest, local_path=str(dest))


class S3ArchiveStore:
    """S3-compatible object storage store (bucket configured via environment)."""

    def __init__(
        self,
        bucket: str,
        prefix: str = "trk-raw-events/",
        region: str | None = None,
        endpoint: str | None = None,
        client: Any | None = None,
    ) -> None:
        if not bucket:
            raise ArchiveError("S3 bucket is not configured")
        self.bucket = bucket
        self.prefix = prefix.rstrip("/") + "/" if prefix else ""
        self.region = region
        self.endpoint = endpoint
        if client is not None:
            self._client = client
        else:
            try:
                import boto3  # type: ignore[import-not-found]
            except ImportError as exc:  # pragma: no cover - depends on install
                raise ArchiveError(
                    "boto3 is required for TRK_ARCHIVE_BACKEND=s3; install the 's3' extra"
                ) from exc
            kwargs: dict[str, Any] = {}
            if region:
                kwargs["region_name"] = region
            if endpoint:
                kwargs["endpoint_url"] = endpoint
            self._client = boto3.client("s3", **kwargs)

    def store(
        self, conn: psycopg.Connection, table: str, partition: str, month_key: str
    ) -> ArchiveResult:
        key = f"{self.prefix}{table}/dt={month_key}/{partition}.csv.gz"
        handle = tempfile.NamedTemporaryFile(
            prefix=f"{partition}-", suffix=".csv.gz", delete=False
        )
        tmp = Path(handle.name)
        handle.close()
        try:
            digest, size, rows = export_partition_to_csv_gz(conn, partition, tmp)
            with open(tmp, "rb") as payload:
                self._client.upload_fileobj(
                    payload,
                    self.bucket,
                    key,
                    ExtraArgs={
                        "ContentType": "text/csv",
                        "ContentEncoding": "gzip",
                        "Metadata": {"rows": str(rows), "sha256": digest},
                    },
                )
        except ArchiveError:
            raise
        except (OSError, psycopg.Error) as exc:
            raise ArchiveError(f"failed to archive {partition}: {exc}") from exc
        except Exception as exc:  # object-storage SDK errors
            raise ArchiveError(
                f"failed to upload {partition} to s3://{self.bucket}/{key}: {exc}"
            ) from exc
        finally:
            try:
                tmp.unlink()
            except OSError:
                pass
        return ArchiveResult(key=key, rows=rows, size_bytes=size, sha256=digest)


def build_archive_store(settings):
    if not settings.archive_enabled:
        return None
    if settings.archive_backend == "s3":
        return S3ArchiveStore(
            bucket=settings.s3_bucket or "",
            prefix=settings.s3_prefix,
            region=settings.s3_region,
            endpoint=settings.s3_endpoint,
        )
    return LocalArchiveStore(settings.archive_dir)
