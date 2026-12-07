"""AC3: dry-run prints the plan and executes no DDL at all."""

from __future__ import annotations

import json
import os
import subprocess
import sys
from datetime import datetime, timezone
from pathlib import Path

import support

FROZEN_NOW = datetime(2026, 12, 7, 9, 30, tzinfo=timezone.utc)
ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"


def test_dry_run_only_lists_partitions_and_changes_nothing(db, dsn, tmp_path):
    support.create_parent(db)
    layout = [(2025, 10, 5), (2025, 11, 3), (2026, 11, 2)]
    for year, month, rows in layout:
        name = support.create_month(db, "trk_raw_events", year, month)
        support.insert_events(db, name, year, month, rows)
    support.insert_summary(db, [("2025-11-20", 42)])

    before_partitions = support.attached(db)
    before_counts = {
        name: support.count(db, name) for name in before_partitions
    }
    archive_dir = tmp_path / "archive"
    alert_log = tmp_path / "logs" / "alerts.jsonl"
    op_log = tmp_path / "logs" / "ops.jsonl"

    env = os.environ.copy()
    env.update(
        {
            "TRK_DSN": dsn,
            "TRK_NOW": FROZEN_NOW.isoformat(),
            "TRK_RAW_RETENTION_MONTHS": "13",
            "TRK_ARCHIVE_BACKEND": "local",
            "TRK_ARCHIVE_DIR": str(archive_dir),
            "TRK_OP_LOG": str(op_log),
            "TRK_ALERT_LOG": str(alert_log),
            "PYTHONPATH": str(SRC),
        }
    )
    proc = subprocess.run(
        [sys.executable, "-m", "trk_archive", "run", "--dry-run", "--output", "json"],
        cwd=str(ROOT),
        env=env,
        capture_output=True,
        text=True,
        timeout=120,
    )

    assert proc.returncode == 0, (proc.stdout, proc.stderr)
    payload = json.loads(proc.stdout)
    assert payload["dry_run"] is True
    assert payload["status"] == "dry_run"
    assert [item["partition"] for item in payload["expired"]] == [
        "trk_raw_events_y2025m10"
    ]
    assert payload["expired"][0]["rows"] == 5
    assert payload["retained"] == 2
    assert payload["dropped"] == []
    assert payload["archived"] == []

    # Nothing was detached, dropped, exported or audited.
    assert support.attached(db) == before_partitions
    assert {name: support.count(db, name) for name in before_partitions} == before_counts
    assert not archive_dir.exists()
    assert db.execute(
        "SELECT to_regclass('public.trk_maintenance_log')"
    ).fetchone()[0] is None
    assert not alert_log.exists()

    ops = support.read_jsonl(op_log)
    assert [record["event"] for record in ops] == ["planned"]
    assert ops[0]["dry_run"] is True
    assert [item["partition"] for item in ops[0]["partitions"]] == [
        "trk_raw_events_y2025m10"
    ]
