"""Register and monitor the Debezium Postgres connector that captures the shop schema.

Debezium runs inside Kafka Connect and reads the `contextforge_cdc` publication (created by
003_shop.sql) through the built-in pgoutput plugin. Every committed change to a shop table
becomes one JSON message on the topic `contextforge.shop.<table>`, keyed by primary key, so
all changes to one row stay in order on a single partition.
"""

from __future__ import annotations

import json
import logging
import time
import urllib.error
import urllib.parse
import urllib.request
from collections.abc import Callable
from typing import Any

import psycopg
from psycopg import sql

log = logging.getLogger(__name__)

CONNECTOR_NAME = "shop-cdc"
TOPIC_PREFIX = "contextforge"
CAPTURED_SCHEMA = "shop"
PUBLICATION = "contextforge_cdc"
SLOT = "contextforge_cdc"
JSON_CONVERTER = "org.apache.kafka.connect.json.JsonConverter"
TOPIC_RETENTION_MS = 7 * 24 * 3600 * 1000


def topic_for(table: str) -> str:
    return f"{TOPIC_PREFIX}.{CAPTURED_SCHEMA}.{table}"


def connector_config(
    *, host: str, port: int, dbname: str, user: str, password: str
) -> dict[str, str]:
    """The connector's settings. Pure, so the choices below are unit tested."""
    return {
        "connector.class": "io.debezium.connector.postgresql.PostgresConnector",
        "tasks.max": "1",
        "database.hostname": host,
        "database.port": str(port),
        "database.dbname": dbname,
        "database.user": user,
        "database.password": password,
        "topic.prefix": TOPIC_PREFIX,
        # Use the publication and slot we own; never let Debezium create or alter them.
        "plugin.name": "pgoutput",
        "publication.name": PUBLICATION,
        "publication.autocreate.mode": "disabled",
        "slot.name": SLOT,
        "schema.include.list": CAPTURED_SCHEMA,
        # Sellers and products are seeded before CDC starts: the initial snapshot emits them
        # as op='r' so bronze starts complete.
        "snapshot.mode": "initial",
        # NUMERIC prices would otherwise arrive as base64-encoded bytes.
        "decimal.handling.mode": "string",
        # Keep TRUNCATE (from `simulate --reset`) in the stream instead of dropping it.
        "skipped.operations": "none",
        # REPLICA IDENTITY FULL puts the whole row in each delete event; no tombstones needed.
        "tombstones.on.delete": "false",
        "heartbeat.interval.ms": "10000",
        # Plain JSON, no schema registry: bronze stores the row images as JSON strings.
        "key.converter": JSON_CONVERTER,
        "key.converter.schemas.enable": "false",
        "value.converter": JSON_CONVERTER,
        "value.converter.schemas.enable": "false",
        "topic.creation.default.replication.factor": "1",
        "topic.creation.default.partitions": "1",
        "topic.creation.default.cleanup.policy": "delete",
        "topic.creation.default.retention.ms": str(TOPIC_RETENTION_MS),
    }


def ensure_cdc_role(conn: psycopg.Connection, user: str, password: str) -> None:
    """Create (or update) the login Debezium uses: replication plus read access to shop.
    Idempotent. Needs a superuser connection, which the local compose stack provides."""
    role = sql.Identifier(user)
    schema = sql.Identifier(CAPTURED_SCHEMA)
    with conn.transaction():
        exists = conn.execute("SELECT 1 FROM pg_roles WHERE rolname = %s", (user,)).fetchone()
        verb = sql.SQL("ALTER") if exists else sql.SQL("CREATE")
        conn.execute(
            sql.SQL("{} ROLE {} WITH LOGIN REPLICATION PASSWORD {}").format(
                verb, role, sql.Literal(password)
            )
        )
        conn.execute(sql.SQL("GRANT USAGE ON SCHEMA {} TO {}").format(schema, role))
        conn.execute(sql.SQL("GRANT SELECT ON ALL TABLES IN SCHEMA {} TO {}").format(schema, role))
        conn.execute(
            sql.SQL("ALTER DEFAULT PRIVILEGES IN SCHEMA {} GRANT SELECT ON TABLES TO {}").format(
                schema, role
            )
        )


def slot_lag(conn: psycopg.Connection) -> tuple[bool, int] | None:
    """(active, bytes of WAL the slot still holds back), or None if the slot doesn't exist."""
    row = conn.execute(
        """SELECT active,
                  pg_wal_lsn_diff(pg_current_wal_lsn(), confirmed_flush_lsn)::bigint
           FROM pg_replication_slots
           WHERE slot_name = %s AND database = current_database()""",
        (SLOT,),
    ).fetchone()
    if row is None:
        return None
    return bool(row[0]), int(row[1] or 0)


class ConnectError(Exception):
    pass


class ConnectClient:
    """Minimal client for the Kafka Connect REST API (stdlib only)."""

    def __init__(self, base_url: str, timeout: float = 10.0) -> None:
        if urllib.parse.urlsplit(base_url).scheme not in {"http", "https"}:
            raise ConnectError(f"Kafka Connect URL must be http(s): {base_url!r}")
        self.base_url = base_url.rstrip("/")
        self.timeout = timeout

    def _request(self, method: str, path: str, body: object = None) -> Any:
        data = None if body is None else json.dumps(body).encode()
        request = urllib.request.Request(  # noqa: S310 (scheme checked in __init__)
            self.base_url + path,
            data=data,
            method=method,
            headers={"Content-Type": "application/json", "Accept": "application/json"},
        )
        with urllib.request.urlopen(request, timeout=self.timeout) as resp:  # noqa: S310
            payload = resp.read()
        return json.loads(payload) if payload else None

    def ping(self) -> bool:
        try:
            self._request("GET", "/")
        except (urllib.error.URLError, OSError):
            return False
        return True

    def put_config(self, name: str, config: dict[str, str]) -> None:
        """Create or update a connector. Idempotent, unlike POST /connectors."""
        path = f"/connectors/{urllib.parse.quote(name, safe='')}/config"
        try:
            self._request("PUT", path, config)
        except urllib.error.HTTPError as exc:
            detail = exc.read().decode(errors="replace")
            raise ConnectError(f"Kafka Connect rejected {name}: {exc.code} {detail}") from exc

    def status(self, name: str) -> dict[str, Any] | None:
        path = f"/connectors/{urllib.parse.quote(name, safe='')}/status"
        try:
            result: dict[str, Any] = self._request("GET", path)
        except urllib.error.HTTPError as exc:
            if exc.code == 404:
                return None
            raise
        return result


def connector_state(status: dict[str, Any]) -> str:
    """Collapse connector + task states: RUNNING only when the connector and every task are."""
    states = [status.get("connector", {}).get("state", "UNKNOWN")]
    tasks = status.get("tasks", [])
    states += [t.get("state", "UNKNOWN") for t in tasks]
    for bad in ("FAILED", "PAUSED", "STOPPED"):
        if bad in states:
            return bad
    if tasks and all(s == "RUNNING" for s in states):
        return "RUNNING"
    return "STARTING"


def failure_trace(status: dict[str, Any]) -> str:
    traces = [status.get("connector", {}).get("trace")]
    traces += [t.get("trace") for t in status.get("tasks", [])]
    return "\n".join(t for t in traces if t) or "(no trace reported)"


def wait_for(
    predicate: Callable[[], bool],
    what: str,
    timeout: float,
    *,
    poll: float = 2.0,
    sleep: Callable[[float], None] = time.sleep,
    monotonic: Callable[[], float] = time.monotonic,
) -> None:
    deadline = monotonic() + timeout
    while not predicate():
        if monotonic() >= deadline:
            raise ConnectError(f"timed out after {timeout:.0f}s waiting for {what}")
        sleep(poll)


def wait_until_running(
    client: ConnectClient,
    name: str,
    timeout: float,
    *,
    sleep: Callable[[float], None] = time.sleep,
    monotonic: Callable[[], float] = time.monotonic,
) -> dict[str, Any]:
    last: dict[str, Any] = {}

    def running() -> bool:
        nonlocal last
        last = client.status(name) or {}
        state = connector_state(last) if last else "STARTING"
        if state == "FAILED":
            raise ConnectError(f"connector {name} failed:\n{failure_trace(last)}")
        return state == "RUNNING"

    wait_for(running, f"connector {name} to run", timeout, sleep=sleep, monotonic=monotonic)
    return last
