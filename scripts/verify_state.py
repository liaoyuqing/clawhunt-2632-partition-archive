"""Read-only inspection of the retention state (partitions, audit, archive).

Usage:
    set TRK_DSN / TRK_ARCHIVE_DIR, then:
    python scripts/verify_state.py --table trk_raw_events

The script never changes database state; it is intended for operators after a
cleanup run and for reviewers of the demo.
"""

from __future__ import annotations

import argparse
import gzip
import hashlib
from pathlib import Path

from trk_archive import db
from trk_archive.archive import count_csv_rows
from trk_archive.config import Settings


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--table", default="trk_raw_events")
    parser.add_argument("--archive-dir", default=None)
    args = parser.parse_args()

    settings = Settings.from_env()
    archive_dir = Path(args.archive_dir) if args.archive_dir else settings.archive_dir

    with db.connect(settings) as conn:
        partitions = db.list_partitions(conn, args.table)
        print(f"attached_partitions={len(partitions)}")
        for part in partitions:
            bound = (
                f"{part.range_start}..{part.range_end}"
                if part.range_start and part.range_end
                else ("DEFAULT" if part.is_default else "non-date-range")
            )
            print(f"  {part.name} {bound} rows={db.count_rows(conn, part.name)}")

        if db.table_exists(conn, "trk_maintenance_log"):
            print("audit_rows:")
            for row in conn.execute(
                "SELECT phase, partition_name, rows_count, archive_rows, status, archive_key "
                "FROM trk_maintenance_log ORDER BY id"
            ):
                print(f"  {row}")
        else:
            print("audit_rows: table not created (dry-run only?)")

        if db.table_exists(conn, "trk_daily_summary"):
            print("summary_rows:")
            for row in conn.execute(
                "SELECT day, event_count FROM trk_daily_summary ORDER BY day"
            ):
                print(f"  {row}")

    if archive_dir.is_dir():
        print(f"archive_files under {archive_dir}:")
        for path in sorted(archive_dir.rglob("*.csv.gz")):
            with gzip.open(path, "rb") as handle:
                digest = hashlib.sha256(handle.read()).hexdigest()
            print(
                f"  {path.relative_to(archive_dir)} rows={count_csv_rows(path)} sha256={digest}"
            )
    else:
        print(f"archive directory not found: {archive_dir}")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
