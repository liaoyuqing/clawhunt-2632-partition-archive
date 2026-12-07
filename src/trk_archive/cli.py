"""Command line entry point for the raw-event retention job."""

from __future__ import annotations

import argparse
import dataclasses
import json
import sys
from datetime import datetime, timezone

from . import db
from .config import ConfigError, Settings, parse_instant, shift_months
from .runner import run_cleanup


def _build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="trk-archive",
        description="Monthly raw-event partition retention: detach, archive, verify, drop.",
    )
    sub = parser.add_subparsers(dest="command", required=True)

    run = sub.add_parser("run", help="run the retention pass (or a dry-run plan)")
    run.add_argument(
        "--dry-run",
        action="store_true",
        help="only list the partitions that would be processed; execute no DDL",
    )
    run.add_argument(
        "--now",
        default=None,
        help="frozen UTC instant in ISO-8601 form, for tests and drills",
    )
    run.add_argument(
        "--retention-months",
        type=int,
        default=None,
        help="retention window in months (default: TRK_RAW_RETENTION_MONTHS or 13)",
    )
    run.add_argument(
        "--no-archive",
        action="store_true",
        help="disable archive export (TRK_ARCHIVE_ENABLED=false)",
    )
    run.add_argument(
        "--archive-backend",
        choices=("local", "s3"),
        default=None,
        help="archive target backend (default: TRK_ARCHIVE_BACKEND or local)",
    )
    run.add_argument(
        "--output",
        choices=("text", "json"),
        default="text",
        help="stdout format: human summary or machine-readable JSON plan",
    )

    init = sub.add_parser("init", help="create the parent table, summary and monthly partitions")
    init.add_argument("--now", default=None, help="frozen UTC instant in ISO-8601 form")
    init.add_argument("--months-back", type=int, default=24)
    init.add_argument("--months-ahead", type=int, default=2)
    return parser


def _settings(args: argparse.Namespace) -> Settings:
    overrides: dict[str, object] = {}
    if getattr(args, "now", None):
        overrides["now"] = parse_instant(args.now)
    if getattr(args, "retention_months", None) is not None:
        overrides["retention_months"] = args.retention_months
    if getattr(args, "dry_run", False):
        overrides["dry_run"] = True
    if getattr(args, "no_archive", False):
        overrides["archive_enabled"] = False
    if getattr(args, "archive_backend", None):
        overrides["archive_backend"] = args.archive_backend
    return Settings.from_env(**overrides)


def _cmd_run(args: argparse.Namespace) -> int:
    settings = _settings(args)
    report = run_cleanup(settings)
    if args.output == "json":
        print(json.dumps(report.as_dict(), ensure_ascii=False, indent=2, default=str))
    else:
        print(report.to_text())
    if report.status in {"success", "dry_run"}:
        return 0
    if report.status == "locked":
        return 3
    return 1


def _cmd_init(args: argparse.Namespace) -> int:
    settings = _settings(args)
    now = parse_instant(args.now) if args.now else datetime.now(timezone.utc)
    with db.connect(settings) as conn:
        db.ensure_core_schema(conn, settings.table)
        created: list[str] = []
        start = shift_months(now, -args.months_back)
        cursor_year, cursor_month = start.year, start.month
        for _ in range(args.months_back + args.months_ahead + 1):
            if db.create_month_partition(conn, settings.table, cursor_year, cursor_month):
                created.append(f"{settings.table}_y{cursor_year:04d}m{cursor_month:02d}")
            cursor_month += 1
            if cursor_month == 13:
                cursor_month = 1
                cursor_year += 1
    print(
        json.dumps(
            {
                "table": settings.table,
                "created": created,
                "summary_table": "trk_daily_summary",
                "audit_table": "trk_maintenance_log",
            },
            ensure_ascii=False,
            indent=2,
        )
    )
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = _build_parser()
    args = parser.parse_args(argv)
    try:
        if args.command == "run":
            return _cmd_run(args)
        if args.command == "init":
            return _cmd_init(args)
        parser.error("unknown command")
        return 2
    except ConfigError as exc:
        print(f"CONFIG ERROR: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":  # pragma: no cover
    raise SystemExit(main())
