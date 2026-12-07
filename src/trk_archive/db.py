"""PostgreSQL helpers for partition discovery and DDL."""

from __future__ import annotations

import re
from dataclasses import dataclass
from datetime import date

import psycopg
from psycopg import sql

from .config import AUDIT_TABLE, DEFAULT_TABLE, SUMMARY_TABLE

# Advisory lock key shared by all cleanup runs (arbitrary constant, stable).
ADVISORY_LOCK_KEY = 0x54524B31  # "TRK1"

BOUND_RE = re.compile(r"FOR VALUES FROM \('([^']+)'\) TO \('([^']+)'\)")

PARENT_DDL = """
CREATE TABLE IF NOT EXISTS {table} (
    id uuid NOT NULL DEFAULT gen_random_uuid(),
    org_id uuid NOT NULL,
    site_id uuid NOT NULL,
    event_name text NOT NULL,
    occurred_at timestamptz NOT NULL,
    payload jsonb NOT NULL DEFAULT '{{}}'::jsonb,
    created_at timestamptz NOT NULL DEFAULT now(),
    PRIMARY KEY (id, occurred_at)
) PARTITION BY RANGE (occurred_at)
"""

SUMMARY_DDL = """
CREATE TABLE IF NOT EXISTS {summary} (
    day date NOT NULL PRIMARY KEY,
    event_count bigint NOT NULL,
    updated_at timestamptz NOT NULL DEFAULT now()
)
"""

AUDIT_DDL = """
CREATE TABLE IF NOT EXISTS {audit} (
    id bigserial PRIMARY KEY,
    run_id text NOT NULL,
    phase text NOT NULL,
    table_name text NOT NULL,
    partition_name text,
    rows_count bigint,
    archive_key text,
    archive_rows bigint,
    archive_sha256 text,
    status text NOT NULL,
    detail text,
    created_at timestamptz NOT NULL DEFAULT now()
)
"""

AUDIT_INDEX_DDL = """
CREATE INDEX IF NOT EXISTS {index} ON {audit} (run_id, partition_name)
"""


class DatabaseError(RuntimeError):
    """Raised for schema or partition operations that cannot proceed."""


@dataclass(frozen=True)
class Partition:
    """One child partition of the raw-event table."""

    name: str
    bound_sql: str
    range_start: date | None
    range_end: date | None
    bound_start_sql: str | None = None
    bound_end_sql: str | None = None
    is_default: bool = False

    @property
    def month_key(self) -> str | None:
        if self.range_start is None:
            return None
        return f"{self.range_start.year:04d}-{self.range_start.month:02d}"


def connect(settings) -> psycopg.Connection:
    return psycopg.connect(
        settings.dsn,
        autocommit=True,
        connect_timeout=10,
        application_name="trk-archive",
    )


def parse_bound(bound_sql: str | None) -> Partition | None:
    """Parse the text form of a partition bound into a Partition descriptor."""
    if bound_sql is None:
        return None
    match = BOUND_RE.search(bound_sql)
    if not match:
        # DEFAULT partition (or an expression partition we do not manage).
        return None
    start_sql, end_sql = match.group(1), match.group(2)
    try:
        start = date.fromisoformat(start_sql[:10])
        end = date.fromisoformat(end_sql[:10])
    except ValueError as exc:  # pragma: no cover - defensive
        raise DatabaseError(f"cannot parse partition bounds: {bound_sql!r}") from exc
    return Partition(
        name="",
        bound_sql=bound_sql,
        range_start=start,
        range_end=end,
        bound_start_sql=start_sql,
        bound_end_sql=end_sql,
    )


def list_partitions(conn: psycopg.Connection, table: str = DEFAULT_TABLE) -> list[Partition]:
    query = """
        SELECT c.relname, pg_get_expr(c.relpartbound, c.oid)
        FROM pg_inherits i
        JOIN pg_class c ON c.oid = i.inhrelid
        JOIN pg_class p ON p.oid = i.inhparent
        JOIN pg_namespace n ON n.oid = p.relnamespace
        WHERE p.relname = %s AND n.nspname = 'public'
        ORDER BY c.relname
    """
    rows = conn.execute(query, (table,)).fetchall()
    partitions: list[Partition] = []
    for name, bound_sql in rows:
        parsed = parse_bound(bound_sql)
        if parsed is None:
            partitions.append(
                Partition(
                    name=name,
                    bound_sql=bound_sql or "DEFAULT",
                    range_start=None,
                    range_end=None,
                    is_default=True,
                )
            )
        else:
            partitions.append(
                Partition(
                    name=name,
                    bound_sql=parsed.bound_sql,
                    range_start=parsed.range_start,
                    range_end=parsed.range_end,
                    bound_start_sql=parsed.bound_start_sql,
                    bound_end_sql=parsed.bound_end_sql,
                )
            )
    return partitions


def count_rows(conn: psycopg.Connection, name: str) -> int:
    return int(
        conn.execute(sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier(name))).fetchone()[0]
    )


def detach_partition(conn: psycopg.Connection, table: str, name: str) -> None:
    conn.execute(
        sql.SQL("ALTER TABLE {} DETACH PARTITION {}").format(
            sql.Identifier(table), sql.Identifier(name)
        )
    )


def attach_partition(conn: psycopg.Connection, table: str, partition: Partition) -> None:
    if partition.bound_start_sql is None or partition.bound_end_sql is None:
        raise DatabaseError(f"partition {partition.name} has no usable bounds")
    conn.execute(
        sql.SQL(
            "ALTER TABLE {} ATTACH PARTITION {} FOR VALUES FROM ({}) TO ({})"
        ).format(
            sql.Identifier(table),
            sql.Identifier(partition.name),
            sql.Literal(partition.bound_start_sql),
            sql.Literal(partition.bound_end_sql),
        )
    )


def drop_partition(conn: psycopg.Connection, name: str) -> None:
    conn.execute(sql.SQL("DROP TABLE {}").format(sql.Identifier(name)))


def table_exists(conn: psycopg.Connection, name: str) -> bool:
    return conn.execute("SELECT to_regclass(%s) IS NOT NULL", (f"public.{name}",)).fetchone()[0]


def ensure_audit_table(conn: psycopg.Connection) -> None:
    conn.execute(sql.SQL(AUDIT_DDL).format(audit=sql.Identifier(AUDIT_TABLE)))
    conn.execute(
        sql.SQL(AUDIT_INDEX_DDL).format(
            index=sql.Identifier("ix_trk_maintenance_log_run_partition"),
            audit=sql.Identifier(AUDIT_TABLE),
        )
    )


def record_audit(
    conn: psycopg.Connection,
    *,
    run_id: str,
    phase: str,
    table: str,
    partition: str | None,
    status: str,
    rows_count: int | None = None,
    detail: str | None = None,
    archive_key: str | None = None,
    archive_rows: int | None = None,
    archive_sha256: str | None = None,
) -> None:
    conn.execute(
        sql.SQL(
            """
            INSERT INTO {audit}
                (run_id, phase, table_name, partition_name, rows_count,
                 archive_key, archive_rows, archive_sha256, status, detail)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
            """
        ).format(audit=sql.Identifier(AUDIT_TABLE)),
        (
            run_id,
            phase,
            table,
            partition,
            rows_count,
            archive_key,
            archive_rows,
            archive_sha256,
            status,
            detail,
        ),
    )


def try_advisory_lock(conn: psycopg.Connection, key: int = ADVISORY_LOCK_KEY) -> bool:
    return bool(conn.execute("SELECT pg_try_advisory_lock(%s)", (key,)).fetchone()[0])


def release_advisory_lock(conn: psycopg.Connection, key: int = ADVISORY_LOCK_KEY) -> None:
    try:
        conn.execute("SELECT pg_advisory_unlock(%s)", (key,))
    except psycopg.Error:
        pass


def ensure_core_schema(conn: psycopg.Connection, table: str = DEFAULT_TABLE) -> None:
    conn.execute(sql.SQL(PARENT_DDL).format(table=sql.Identifier(table)))
    conn.execute(sql.SQL(SUMMARY_DDL).format(summary=sql.Identifier(SUMMARY_TABLE)))
    ensure_audit_table(conn)


def create_month_partition(
    conn: psycopg.Connection, table: str, year: int, month: int
) -> bool:
    """Create one monthly partition if absent; returns True when created."""
    if month == 12:
        next_year, next_month = year + 1, 1
    else:
        next_year, next_month = year, month + 1
    name = f"{table}_y{year:04d}m{month:02d}"
    if table_exists(conn, name):
        return False
    conn.execute(
        sql.SQL(
            "CREATE TABLE {} PARTITION OF {} FOR VALUES FROM ({}) TO ({})"
        ).format(
            sql.Identifier(name),
            sql.Identifier(table),
            sql.Literal(f"{year:04d}-{month:02d}-01"),
            sql.Literal(f"{next_year:04d}-{next_month:02d}-01"),
        )
    )
    return True
