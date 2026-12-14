"""Postgres helpers: connections and idempotent schema bootstrap."""

from __future__ import annotations

from importlib import resources

import psycopg


def connect(database_url: str) -> psycopg.Connection:
    """Autocommit connection: every unit of work opens an explicit `conn.transaction()`,
    which keeps transaction boundaries visible in the code instead of implicit."""
    return psycopg.connect(database_url, autocommit=True)


def schema_files() -> list[tuple[str, str]]:
    """Return (name, sql) for every bundled schema file, in apply order."""
    root = resources.files("contextforge") / "sql"
    files = sorted(
        (p for p in root.iterdir() if p.name.endswith(".sql")),
        key=lambda p: p.name,
    )
    return [(p.name, p.read_text(encoding="utf-8")) for p in files]


def init_db(conn: psycopg.Connection) -> list[str]:
    """Apply every schema file. All statements are idempotent, so this is safe to re-run."""
    applied = []
    with conn.transaction(), conn.cursor() as cur:
        for name, ddl in schema_files():
            cur.execute(ddl.encode("utf-8"))  # trusted DDL bundled with the package
            applied.append(name)
    return applied
