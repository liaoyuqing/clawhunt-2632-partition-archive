"""Configuration loaded exclusively from environment variables.

No credential, bucket name or database DSN is stored in the repository.  The
full variable table is documented in README.md.
"""

from __future__ import annotations

import calendar
import os
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path

DEFAULT_TABLE = "trk_raw_events"
AUDIT_TABLE = "trk_maintenance_log"
SUMMARY_TABLE = "trk_daily_summary"
DEFAULT_RETENTION_MONTHS = 13


class ConfigError(ValueError):
    """Raised when an environment variable is missing or malformed."""


def _env(name: str, default: str | None = None) -> str | None:
    value = os.environ.get(name)
    if value is None or value.strip() == "":
        return default
    return value.strip()


def _env_bool(name: str, default: bool) -> bool:
    raw = _env(name)
    if raw is None:
        return default
    lowered = raw.lower()
    if lowered in {"1", "true", "yes", "on"}:
        return True
    if lowered in {"0", "false", "no", "off"}:
        return False
    raise ConfigError(f"{name} must be a boolean (true/false), got {raw!r}")


def _env_int(name: str, default: int, minimum: int | None = None) -> int:
    raw = _env(name)
    if raw is None:
        return default
    try:
        value = int(raw)
    except ValueError as exc:
        raise ConfigError(f"{name} must be an integer, got {raw!r}") from exc
    if minimum is not None and value < minimum:
        raise ConfigError(f"{name} must be >= {minimum}, got {value}")
    return value


def parse_instant(raw: str | None) -> datetime:
    """Parse an ISO-8601 instant, treating a missing offset as UTC."""
    if raw is None or raw.strip() == "":
        return datetime.now(timezone.utc)
    text = raw.strip()
    if text.endswith("Z"):
        text = text[:-1] + "+00:00"
    try:
        value = datetime.fromisoformat(text)
    except ValueError as exc:
        raise ConfigError(
            f"TRK_NOW must be an ISO-8601 instant (for example 2026-12-01T03:00:00Z), got {raw!r}"
        ) from exc
    if value.tzinfo is None:
        value = value.replace(tzinfo=timezone.utc)
    return value.astimezone(timezone.utc)


def shift_months(instant: datetime, months: int) -> datetime:
    """Return instant shifted by whole months, clamping the day if needed."""
    total = instant.year * 12 + (instant.month - 1) + months
    year, month_index = divmod(total, 12)
    month = month_index + 1
    day = min(instant.day, calendar.monthrange(year, month)[1])
    return instant.replace(year=year, month=month, day=day)


def mask_dsn(dsn: str) -> str:
    """Return a DSN safe for logs (password removed)."""
    if not dsn:
        return ""
    head, sep, tail = dsn.partition("://")
    if not sep:
        return "***"
    credentials, at, rest = tail.partition("@")
    if not at:
        return dsn
    user, colon, _password = credentials.partition(":")
    masked = f"{user}:***" if colon else user
    return f"{head}://{masked}@{rest}"


@dataclass(frozen=True)
class Settings:
    """Effective settings for one cleanup run."""

    dsn: str
    table: str = DEFAULT_TABLE
    retention_months: int = DEFAULT_RETENTION_MONTHS
    now: datetime = field(default_factory=lambda: datetime.now(timezone.utc))
    dry_run: bool = False
    archive_enabled: bool = True
    archive_backend: str = "local"
    archive_dir: Path = Path("archive")
    s3_bucket: str | None = None
    s3_prefix: str = "trk-raw-events/"
    s3_region: str | None = None
    s3_endpoint: str | None = None
    op_log: Path = Path("logs/trk-archive-ops.jsonl")
    alert_log: Path = Path("logs/trk-archive-alerts.jsonl")
    alert_webhook: str | None = None
    lock_timeout_seconds: int = 5

    def __post_init__(self) -> None:
        if not self.dsn:
            raise ConfigError("TRK_DSN is required")
        if self.retention_months < 1:
            raise ConfigError("TRK_RAW_RETENTION_MONTHS must be >= 1")
        if self.archive_backend not in {"local", "s3"}:
            raise ConfigError("TRK_ARCHIVE_BACKEND must be 'local' or 's3'")
        if self.archive_enabled and self.archive_backend == "s3" and not self.s3_bucket:
            raise ConfigError("TRK_S3_BUCKET is required when TRK_ARCHIVE_BACKEND=s3")
        if self.table != DEFAULT_TABLE and not self.table.replace("_", "").isalnum():
            raise ConfigError("TRK_TABLE must be a plain identifier")

    @classmethod
    def from_env(cls, **overrides: object) -> "Settings":
        dsn = _env("TRK_DSN")
        if not dsn:
            raise ConfigError(
                "TRK_DSN is not set; provide a PostgreSQL connection string in the environment"
            )
        values: dict[str, object] = {
            "dsn": dsn,
            "table": _env("TRK_TABLE", DEFAULT_TABLE),
            "retention_months": _env_int(
                "TRK_RAW_RETENTION_MONTHS", DEFAULT_RETENTION_MONTHS, minimum=1
            ),
            "now": parse_instant(_env("TRK_NOW")),
            "archive_enabled": _env_bool("TRK_ARCHIVE_ENABLED", True),
            "archive_backend": (_env("TRK_ARCHIVE_BACKEND", "local") or "local").lower(),
            "archive_dir": Path(_env("TRK_ARCHIVE_DIR", "archive") or "archive"),
            "s3_bucket": _env("TRK_S3_BUCKET"),
            "s3_prefix": _env("TRK_S3_PREFIX", "trk-raw-events/") or "trk-raw-events/",
            "s3_region": _env("TRK_S3_REGION"),
            "s3_endpoint": _env("TRK_S3_ENDPOINT"),
            "op_log": Path(_env("TRK_OP_LOG", "logs/trk-archive-ops.jsonl") or "logs/trk-archive-ops.jsonl"),
            "alert_log": Path(_env("TRK_ALERT_LOG", "logs/trk-archive-alerts.jsonl") or "logs/trk-archive-alerts.jsonl"),
            "alert_webhook": _env("TRK_ALERT_WEBHOOK"),
            "lock_timeout_seconds": _env_int("TRK_LOCK_TIMEOUT_SECONDS", 5, minimum=1),
        }
        values.update(overrides)
        return cls(**values)  # type: ignore[arg-type]
