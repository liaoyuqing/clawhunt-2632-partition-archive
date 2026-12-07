"""Shared PostgreSQL fixtures for the retention tests.

The test database name is taken from TRK_TEST_DSN (defaults are deliberately
absent so no credential lives in the repository).  A dedicated database is
created on first use; the schema is reset before every test.
"""

from __future__ import annotations

import os
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "src"))
sys.path.insert(0, str(Path(__file__).resolve().parent))

import psycopg
import pytest
from psycopg import sql
from psycopg.conninfo import conninfo_to_dict, make_conninfo

TEST_DSN = os.environ.get("TRK_TEST_DSN", "").strip()


@pytest.fixture(scope="session")
def dsn() -> str:
    if not TEST_DSN:
        pytest.skip(
            "TRK_TEST_DSN is not set. Example: "
            "postgresql://USER:PASSWORD@DBHOST:5432/clawhunt2632_test"
        )
    return TEST_DSN


@pytest.fixture(scope="session", autouse=True)
def ensure_test_database(dsn: str) -> None:
    info = conninfo_to_dict(dsn)
    dbname = info.get("dbname")
    if not dbname:
        pytest.fail("TRK_TEST_DSN must include a database name")
    admin_dsn = os.environ.get("TRK_TEST_ADMIN_DSN") or make_conninfo(
        **{**info, "dbname": "postgres"}
    )
    with psycopg.connect(admin_dsn, autocommit=True) as conn:
        exists = conn.execute(
            "SELECT 1 FROM pg_database WHERE datname = %s", (dbname,)
        ).fetchone()
        if not exists:
            conn.execute(
                sql.SQL("CREATE DATABASE {}").format(sql.Identifier(dbname))
            )


@pytest.fixture
def db(dsn: str):
    with psycopg.connect(dsn, autocommit=True) as conn:
        conn.execute("DROP SCHEMA IF EXISTS public CASCADE")
        conn.execute("CREATE SCHEMA public")
        yield conn
