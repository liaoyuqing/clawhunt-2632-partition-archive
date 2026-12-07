"""Small helpers shared by the test modules."""

from __future__ import annotations

import json
import uuid
from datetime import datetime, timezone
from pathlib import Path

from psycopg import sql

from trk_archive import db

NS = uuid.UUID("6f1d1c1a-9d43-4f27-9a44-2f3f0f6a2632")


def create_parent(conn, table: str = "trk_raw_events") -> None:
    conn.execute(sql.SQL(db.PARENT_DDL).format(table=sql.Identifier(table)))
    conn.execute(sql.SQL(db.SUMMARY_DDL).format(summary=sql.Identifier("trk_daily_summary")))


def create_month(conn, table: str, year: int, month: int) -> str:
    db.create_month_partition(conn, table, year, month)
    return f"{table}_y{year:04d}m{month:02d}"


def insert_events(conn, partition: str, year: int, month: int, count: int) -> int:
    rows = []
    for index in range(count):
        occurred = datetime(year, month, 15, 10, 0, tzinfo=timezone.utc)
        rows.append(
            (
                str(uuid.uuid5(NS, f"{partition}:{index}:id")),
                str(uuid.uuid5(NS, "org-1")),
                str(uuid.uuid5(NS, "site-1")),
                "member.view",
                occurred,
                json.dumps({"seq": index}),
            )
        )
    with conn.cursor() as cur:
        cur.executemany(
            sql.SQL(
                "INSERT INTO {} (id, org_id, site_id, event_name, occurred_at, payload) "
                "VALUES (%s, %s, %s, %s, %s, %s::jsonb)"
            ).format(sql.Identifier(partition)),
            rows,
        )
    return count


def insert_summary(conn, days: list[tuple[str, int]]) -> None:
    with conn.cursor() as cur:
        cur.executemany(
            "INSERT INTO trk_daily_summary (day, event_count) VALUES (%s, %s)",
            days,
        )


def attached(conn, table: str = "trk_raw_events") -> dict[str, str]:
    rows = conn.execute(
        """
        SELECT c.relname, pg_get_expr(c.relpartbound, c.oid)
        FROM pg_inherits i
        JOIN pg_class c ON c.oid = i.inhrelid
        JOIN pg_class p ON p.oid = i.inhparent
        WHERE p.relname = %s
        ORDER BY c.relname
        """,
        (table,),
    ).fetchall()
    return {name: bound for name, bound in rows}


def count(conn, name: str) -> int:
    return int(
        conn.execute(sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(name))).fetchone()[0]
    )


def summary_rows(conn) -> list[tuple]:
    return conn.execute(
        "SELECT day, event_count FROM trk_daily_summary ORDER BY day"
    ).fetchall()


def audit_rows(conn) -> list[tuple]:
    return conn.execute(
        "SELECT phase, status, partition_name, rows_count, archive_rows, detail "
        "FROM trk_maintenance_log ORDER BY id"
    ).fetchall()


def read_jsonl(path: Path) -> list[dict]:
    if not path.exists():
        return []
    records = []
    for line in path.read_text(encoding="utf-8").splitlines():
        if line.strip():
            records.append(json.loads(line))
    return records


class RecordingAlerter:
    def __init__(self) -> None:
        self.alerts = []

    def send(self, alert) -> None:
        self.alerts.append(alert)


class WrongRowStore:
    """Archive store double that claims a different row count than the table."""

    def store(self, conn, table: str, partition: str, month_key: str):
        from trk_archive.archive import ArchiveResult

        return ArchiveResult(
            key=f"{table}/dt={month_key}/{partition}.csv.gz",
            rows=999,
            size_bytes=123,
            sha256="0" * 64,
        )
