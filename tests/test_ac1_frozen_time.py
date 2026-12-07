"""AC1: a partition older than the retention window is archived and dropped."""

from __future__ import annotations

import csv
import gzip
import hashlib
from datetime import date, datetime, timezone
from pathlib import Path

import support
from trk_archive.archive import count_csv_rows
from trk_archive.config import Settings
from trk_archive.runner import run_cleanup

FROZEN_NOW = datetime(2026, 12, 7, 9, 30, tzinfo=timezone.utc)


def make_settings(tmp_path: Path, dsn: str, **overrides) -> Settings:
    values = dict(
        dsn=dsn,
        now=FROZEN_NOW,
        retention_months=13,
        archive_enabled=True,
        archive_backend="local",
        archive_dir=tmp_path / "archive",
        op_log=tmp_path / "logs" / "ops.jsonl",
        alert_log=tmp_path / "logs" / "alerts.jsonl",
    )
    values.update(overrides)
    return Settings(**values)


def months_between(later: date, earlier: date) -> int:
    return (later.year - earlier.year) * 12 + (later.month - earlier.month)


def test_fourteen_month_old_partition_is_archived_and_dropped(db, dsn, tmp_path):
    support.create_parent(db)
    layout = [
        (2024, 12, 3),
        (2025, 9, 4),
        (2025, 10, 5),
        (2025, 11, 7),
        (2026, 11, 2),
    ]
    for year, month, rows in layout:
        name = support.create_month(db, "trk_raw_events", year, month)
        support.insert_events(db, name, year, month, rows)
    support.insert_summary(db, [("2025-10-15", 111), ("2026-12-01", 222)])

    # 2025-10 is exactly 14 months before the frozen clock (2026-12).
    assert months_between(date(2026, 12, 1), date(2025, 10, 1)) == 14

    report = run_cleanup(make_settings(tmp_path, dsn))

    assert report.status == "success", report.error
    assert report.dropped == [
        "trk_raw_events_y2024m12",
        "trk_raw_events_y2025m09",
        "trk_raw_events_y2025m10",
    ]
    assert [p.partition for p in report.planned] == report.dropped
    assert not (tmp_path / "alerts.jsonl").exists()

    # The 14-month-old partition and everything older is gone from the table.
    for dropped in ("trk_raw_events_y2024m12", "trk_raw_events_y2025m09", "trk_raw_events_y2025m10"):
        assert not db.execute(
            "SELECT to_regclass(%s) IS NOT NULL", (f"public.{dropped}",)
        ).fetchone()[0]

    # The 13-month-old and current partitions stay attached with all their rows.
    assert support.attached(db).keys() == {
        "trk_raw_events_y2025m11",
        "trk_raw_events_y2026m11",
    }
    assert support.count(db, "trk_raw_events_y2025m11") == 7
    assert support.count(db, "trk_raw_events_y2026m11") == 2

    # Summary table is retained untouched.
    assert support.summary_rows(db) == [
        (date(2025, 10, 15), 111),
        (date(2026, 12, 1), 222),
    ]

    # One gzip CSV per dropped partition, row count equal to the table count.
    archive_file = (
        tmp_path
        / "archive"
        / "trk_raw_events"
        / "dt=2025-10"
        / "trk_raw_events_y2025m10.csv.gz"
    )
    assert archive_file.is_file()
    assert count_csv_rows(archive_file) == 5
    assert len(list((tmp_path / "archive").rglob("*.csv.gz"))) == 3

    with gzip.open(archive_file, "rt", encoding="utf-8", newline="") as handle:
        reader = csv.reader(handle)
        header = next(reader)
        archived_rows = list(reader)
    assert header[:6] == ["id", "org_id", "site_id", "event_name", "occurred_at", "payload"]
    assert len(archived_rows) == 5

    # The recorded SHA-256 is the digest of the uncompressed CSV payload.
    archived_entry = next(
        item for item in report.archived if item.partition == "trk_raw_events_y2025m10"
    )
    with gzip.open(archive_file, "rb") as handle:
        assert hashlib.sha256(handle.read()).hexdigest() == archived_entry.sha256

    # Durable audit trail: archive verified then drop recorded.
    audit = support.audit_rows(db)
    assert any(
        phase == "archive"
        and status == "done"
        and partition == "trk_raw_events_y2025m10"
        and rows == 5
        and archive_rows == 5
        for phase, status, partition, rows, archive_rows, _detail in audit
    )
    assert any(
        phase == "drop" and status == "done" and partition == "trk_raw_events_y2025m10"
        for phase, status, partition, _rows, _archive_rows, _detail in audit
    )

    # The plan was written before any DDL and lists every candidate partition.
    ops = support.read_jsonl(tmp_path / "logs" / "ops.jsonl")
    events = [record["event"] for record in ops]
    assert events[0] == "planned"
    assert [item["partition"] for item in ops[0]["partitions"]] == report.dropped
    assert events.index("planned") < events.index("detached")
    assert events[-1] == "completed"


def test_default_partition_is_never_dropped(db, dsn, tmp_path):
    support.create_parent(db)
    db.execute("CREATE TABLE trk_raw_events_default PARTITION OF trk_raw_events DEFAULT")
    support.insert_events(db, "trk_raw_events_default", 2000, 1, 2)

    report = run_cleanup(make_settings(tmp_path, dsn))

    assert report.status == "success", report.error
    assert report.dropped == []
    assert any(item["partition"] == "trk_raw_events_default" for item in report.skipped)
    assert "trk_raw_events_default" in support.attached(db)
    assert support.count(db, "trk_raw_events_default") == 2
