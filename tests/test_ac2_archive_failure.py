"""AC2: when archiving fails the partition is kept and an alert is raised."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

import support
import trk_archive.runner as runner
from trk_archive.config import Settings
from trk_archive.runner import run_cleanup

FROZEN_NOW = datetime(2026, 12, 7, 9, 30, tzinfo=timezone.utc)
ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"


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


def test_archive_write_failure_keeps_partition_and_alerts(db, dsn, tmp_path):
    support.create_parent(db)
    name = support.create_month(db, "trk_raw_events", 2025, 10)
    support.insert_events(db, name, 2025, 10, 6)

    # A regular file in place of the archive directory makes every export fail.
    blocker = tmp_path / "archive-target"
    blocker.write_text("not a directory", encoding="utf-8")

    alert_log = tmp_path / "logs" / "alerts.jsonl"
    op_log = tmp_path / "logs" / "ops.jsonl"
    env = os.environ.copy()
    env.update(
        {
            "TRK_DSN": dsn,
            "TRK_NOW": FROZEN_NOW.isoformat(),
            "TRK_RAW_RETENTION_MONTHS": "13",
            "TRK_ARCHIVE_ENABLED": "true",
            "TRK_ARCHIVE_BACKEND": "local",
            "TRK_ARCHIVE_DIR": str(blocker),
            "TRK_OP_LOG": str(op_log),
            "TRK_ALERT_LOG": str(alert_log),
            "PYTHONPATH": str(SRC),
        }
    )
    proc = subprocess.run(
        [sys.executable, "-m", "trk_archive", "run"],
        cwd=str(ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )

    assert proc.returncode == 1, (proc.stdout, proc.stderr)
    assert "[ALERT]" in proc.stderr

    alerts = support.read_jsonl(alert_log)
    assert len(alerts) == 1
    assert alerts[0]["severity"] == "critical"
    assert alerts[0]["phase"] == "archive"
    assert alerts[0]["partition"] == name

    # No DROP happened: the partition is attached again and all rows are intact.
    assert name in support.attached(db)
    assert support.count(db, name) == 6
    assert not (tmp_path / "archive" / "trk_raw_events").exists()

    audit = support.audit_rows(db)
    assert not any(phase == "drop" and status == "done" for phase, status, *_ in audit)
    assert any(
        phase == "archive" and status == "failed" and partition == name
        for phase, status, partition, *_ in audit
    )

    ops = support.read_jsonl(op_log)
    events = [record["event"] for record in ops]
    assert events == ["planned", "detached", "reattached", "failed"]
    assert ops[-1]["reattached"] is True


def test_archive_row_count_mismatch_blocks_drop(db, dsn, tmp_path):
    support.create_parent(db)
    name = support.create_month(db, "trk_raw_events", 2025, 10)
    support.insert_events(db, name, 2025, 10, 4)

    alerter = support.RecordingAlerter()
    report = run_cleanup(
        make_settings(tmp_path, dsn), archiver=support.WrongRowStore(), alerter=alerter
    )

    assert report.status == "failed"
    assert "archive row count mismatch" in (report.error or "")
    assert name in support.attached(db)
    assert support.count(db, name) == 4
    assert len(alerter.alerts) == 1
    assert alerter.alerts[0].phase == "archive"
    assert alerter.alerts[0].severity == "critical"

    audit = support.audit_rows(db)
    assert not any(phase == "drop" for phase, *_rest in audit)
    assert any(
        phase == "archive" and status == "failed" for phase, status, *_rest in audit
    )


def test_archive_backend_setup_failure_alerts_and_keeps_partition(
    db, dsn, tmp_path, monkeypatch
):
    """A broken archive backend must alert before any DETACH is attempted."""

    support.create_parent(db)
    name = support.create_month(db, "trk_raw_events", 2025, 10)
    support.insert_events(db, name, 2025, 10, 2)

    def boom(_settings):
        raise RuntimeError("boto3 is not installed")

    monkeypatch.setattr(runner, "build_archive_store", boom)
    alerter = support.RecordingAlerter()
    report = run_cleanup(make_settings(tmp_path, dsn), alerter=alerter)

    assert report.status == "failed"
    assert "archive_setup" in (report.error or "")
    assert name in support.attached(db)
    assert support.count(db, name) == 2
    assert len(alerter.alerts) == 1
    assert alerter.alerts[0].phase == "archive_setup"
    assert alerter.alerts[0].severity == "critical"

    ops = support.read_jsonl(tmp_path / "logs" / "ops.jsonl")
    assert [record["event"] for record in ops] == ["planned", "failed"]
    assert not any(phase == "drop" for phase, *_rest in support.audit_rows(db))
