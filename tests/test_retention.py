"""Retention window arithmetic and configuration defaults."""

from __future__ import annotations

from datetime import date, datetime, timezone

import pytest

from trk_archive.config import ConfigError, Settings, shift_months
from trk_archive.db import Partition
from trk_archive.runner import _expired


def test_default_retention_is_13_months_and_archive_enabled(monkeypatch):
    monkeypatch.setenv("TRK_DSN", "postgresql://app@dbhost/trk")
    settings = Settings.from_env()
    assert settings.retention_months == 13
    assert settings.archive_enabled is True


def test_archive_switch_and_retention_override(monkeypatch):
    monkeypatch.setenv("TRK_DSN", "postgresql://app@dbhost/trk")
    monkeypatch.setenv("TRK_ARCHIVE_ENABLED", "false")
    monkeypatch.setenv("TRK_RAW_RETENTION_MONTHS", "6")
    settings = Settings.from_env()
    assert settings.archive_enabled is False
    assert settings.retention_months == 6


def test_invalid_retention_is_rejected(monkeypatch):
    monkeypatch.setenv("TRK_DSN", "postgresql://app@dbhost/trk")
    monkeypatch.setenv("TRK_RAW_RETENTION_MONTHS", "0")
    with pytest.raises(ConfigError):
        Settings.from_env()


def test_shift_months_clamps_end_of_month():
    assert shift_months(datetime(2026, 3, 31, 12, 0), -1) == datetime(
        2026, 2, 28, 12, 0
    )
    assert shift_months(datetime(2026, 1, 15, 12, 0), -13) == datetime(
        2024, 12, 15, 12, 0
    )


def test_partition_expires_only_when_its_whole_range_is_before_cutoff():
    cutoff_month = date(2025, 11, 1)
    october = Partition("trk_raw_events_y2025m10", "", date(2025, 10, 1), date(2025, 11, 1))
    november = Partition("trk_raw_events_y2025m11", "", date(2025, 11, 1), date(2025, 12, 1))
    december = Partition("trk_raw_events_y2025m12", "", date(2025, 12, 1), date(2026, 1, 1))

    expired = _expired([november, december, october], cutoff_month)

    assert [p.name for p in expired] == ["trk_raw_events_y2025m10"]
