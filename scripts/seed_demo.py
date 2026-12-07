"""Seed deterministic fake events for a local demonstration.

The generated identifiers and payloads are synthetic; no real member or
personal data is used.  Run after 'python -m trk_archive init'.
"""

from __future__ import annotations

import argparse
import json
import uuid
from datetime import datetime, timezone

from psycopg import sql

from trk_archive import db
from trk_archive.config import Settings

NS = uuid.UUID("c2632000-0000-4000-8000-000000000263")

LAYOUT = [
    (2025, 10, 5, "member.space.view"),
    (2025, 11, 3, "member.space.view"),
    (2026, 11, 2, "resource.match.created"),
]


def seed(conn, table: str) -> list[dict[str, object]]:
    created = []
    for year, month, rows, event_name in LAYOUT:
        name = f"{table}_y{year:04d}m{month:02d}"
        if not db.table_exists(conn, name):
            db.create_month_partition(conn, table, year, month)
        existing = db.count_rows(conn, name)
        if existing:
            created.append({"partition": name, "rows": existing, "seeded": False})
            continue
        occurred = datetime(year, month, 15, 10, 0, tzinfo=timezone.utc)
        payload = [
            (
                str(uuid.uuid5(NS, f"{name}:{index}")),
                str(uuid.uuid5(NS, "org-001")),
                str(uuid.uuid5(NS, "site-001")),
                event_name,
                occurred,
                json.dumps({"seq": index, "synthetic": True}),
            )
            for index in range(rows)
        ]
        with conn.cursor() as cur:
            cur.executemany(
                sql.SQL(
                    "INSERT INTO {} (id, org_id, site_id, event_name, occurred_at, payload) "
                    "VALUES (%s, %s, %s, %s, %s, %s::jsonb)"
                ).format(sql.Identifier(name)),
                payload,
            )
        created.append({"partition": name, "rows": rows, "seeded": True})
    conn.execute(
        "INSERT INTO trk_daily_summary (day, event_count) VALUES (%s, %s) "
        "ON CONFLICT (day) DO NOTHING",
        ("2025-10-15", 111),
    )
    conn.execute(
        "INSERT INTO trk_daily_summary (day, event_count) VALUES (%s, %s) "
        "ON CONFLICT (day) DO NOTHING",
        ("2026-12-01", 222),
    )
    return created


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--table", default="trk_raw_events")
    args = parser.parse_args()
    settings = Settings.from_env()
    with db.connect(settings) as conn:
        result = seed(conn, args.table)
    print(json.dumps(result, ensure_ascii=False, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
