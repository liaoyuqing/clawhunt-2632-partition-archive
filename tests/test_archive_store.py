"""Object-storage adapters and the archive-disabled switch."""

from __future__ import annotations

from datetime import date, datetime, timezone

import support
from trk_archive import db as dbmod
from trk_archive.archive import S3ArchiveStore, count_csv_rows
from trk_archive.config import Settings
from trk_archive.runner import run_cleanup

FROZEN_NOW = datetime(2026, 12, 7, 9, 30, tzinfo=timezone.utc)


class FakeS3:
    """Captures upload_fileobj calls without touching the network."""

    def __init__(self) -> None:
        self.objects = {}

    def upload_fileobj(self, fileobj, bucket, key, ExtraArgs=None):
        self.objects[(bucket, key)] = {
            "body": fileobj.read(),
            "extra": ExtraArgs or {},
        }


def test_s3_store_uploads_verified_gzip(db, tmp_path):
    support.create_parent(db)
    name = support.create_month(db, "trk_raw_events", 2025, 10)
    support.insert_events(db, name, 2025, 10, 4)
    dbmod.detach_partition(db, "trk_raw_events", name)

    fake = FakeS3()
    store = S3ArchiveStore("retention-bucket", prefix="trk/raw/", client=fake)
    result = store.store(db, "trk_raw_events", name, "2025-10")

    assert result.rows == 4
    assert result.sha256 != ""
    key = "trk/raw/trk_raw_events/dt=2025-10/trk_raw_events_y2025m10.csv.gz"
    assert ("retention-bucket", key) in fake.objects
    uploaded = fake.objects[("retention-bucket", key)]
    probe = tmp_path / "probe.csv.gz"
    probe.write_bytes(uploaded["body"])
    assert count_csv_rows(probe) == 4
    assert uploaded["extra"]["ContentType"] == "text/csv"
    assert uploaded["extra"]["ContentEncoding"] == "gzip"
    assert uploaded["extra"]["Metadata"]["rows"] == "4"


def test_archive_can_be_disabled(db, dsn, tmp_path):
    support.create_parent(db)
    name = support.create_month(db, "trk_raw_events", 2025, 10)
    support.insert_events(db, name, 2025, 10, 3)
    support.insert_summary(db, [("2025-10-31", 7)])

    settings = Settings(
        dsn=dsn,
        now=FROZEN_NOW,
        retention_months=13,
        archive_enabled=False,
        archive_dir=tmp_path / "archive",
        op_log=tmp_path / "logs" / "ops.jsonl",
        alert_log=tmp_path / "logs" / "alerts.jsonl",
    )
    report = run_cleanup(settings)

    assert report.status == "success", report.error
    assert report.dropped == [name]
    assert report.archived == []
    assert not (tmp_path / "archive").exists()
    assert support.summary_rows(db) == [(date(2025, 10, 31), 7)]
    ops = support.read_jsonl(tmp_path / "logs" / "ops.jsonl")
    assert any(record["event"] == "archive_skipped" for record in ops)
