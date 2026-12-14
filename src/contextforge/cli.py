"""`contextforge` command line interface."""

from __future__ import annotations

import argparse
import logging
import signal
import sys
import zipfile
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import FrameType

from psycopg import sql
from psycopg.conninfo import conninfo_to_dict

from contextforge.cdc.connector import (
    CONNECTOR_NAME,
    ConnectClient,
    ConnectError,
    connector_config,
    connector_state,
    ensure_cdc_role,
    failure_trace,
    slot_lag,
    topic_for,
    wait_for,
    wait_until_running,
)
from contextforge.config import load_settings
from contextforge.db import connect, init_db
from contextforge.ingest.download import KaggleCredentialsError, fetch_olist
from contextforge.ingest.load import load_olist, seed_shop_reference_data
from contextforge.ingest.olist_files import OlistFilesError
from contextforge.ingest.sample import generate_sample
from contextforge.simulator.replay import ReplayConfig, Replayer, reset_shop

log = logging.getLogger("contextforge")

SHOP_TABLES = (
    "product_categories",
    "sellers",
    "products",
    "customers",
    "orders",
    "order_items",
    "order_payments",
    "order_reviews",
)


def _parse_ts(value: str) -> datetime:
    ts = datetime.fromisoformat(value)
    return ts if ts.tzinfo else ts.replace(tzinfo=UTC)


def cmd_init_db(args: argparse.Namespace) -> int:
    with connect(args.database_url) as conn:
        applied = init_db(conn)
    print(f"Schema ready ({', '.join(applied)})")
    return 0


def cmd_download(args: argparse.Namespace) -> int:
    if args.zip is not None and not args.zip.is_file():
        print(f"error: {args.zip} not found", file=sys.stderr)
        return 1
    try:
        files = fetch_olist(args.data_dir, args.zip)
    except (KaggleCredentialsError, OlistFilesError, zipfile.BadZipFile, OSError) as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    print(f"Olist CSVs ready in {args.data_dir} ({len(files)} files)")
    return 0


def cmd_sample(args: argparse.Namespace) -> int:
    files = generate_sample(args.data_dir, n_orders=args.orders, seed=args.seed)
    print(f"Wrote {len(files)} synthetic Olist-format CSVs to {args.data_dir}")
    return 0


def cmd_load(args: argparse.Namespace) -> int:
    with connect(args.database_url) as conn:
        init_db(conn)
        try:
            results = load_olist(conn, args.data_dir)
        except OlistFilesError as exc:
            print(f"error: {exc}", file=sys.stderr)
            return 1
        seeded = seed_shop_reference_data(conn)
    print(f"{'table':<36}{'in file':>10}{'loaded':>10}{'skipped':>10}")
    for r in results:
        print(
            f"olist_source.{r.table:<23}{r.rows_in_file:>10}{r.rows_loaded:>10}{r.rows_skipped:>10}"
        )
    print("shop reference data seeded: " + ", ".join(f"{k}={v}" for k, v in seeded.items()))
    return 0


def _raise_keyboard_interrupt(signum: int, frame: FrameType | None) -> None:
    raise KeyboardInterrupt


def cmd_simulate(args: argparse.Namespace) -> int:
    # `docker compose stop` sends SIGTERM: treat it like Ctrl+C for a clean shutdown.
    signal.signal(signal.SIGTERM, _raise_keyboard_interrupt)
    config = ReplayConfig(
        speed=args.speed,
        tick_seconds=args.tick,
        fast=args.fast,
        fast_step=timedelta(hours=args.fast_step_hours),
        start=args.start,
        until=args.until,
        max_events=args.max_events,
        rebase_to_now=args.rebase_to_now,
    )
    with connect(args.database_url) as conn:
        if args.reset:
            reset_shop(conn)
            print("Shop orders/customers and replay checkpoint cleared")
        replayer = Replayer(conn, config)
        try:
            stats = replayer.run()
        except KeyboardInterrupt:
            stats = replayer.stats
            print("\nStopped. Progress is checkpointed; run again to resume.")
    print(
        f"Applied {stats.total} events "
        f"({', '.join(f'{k}={v}' for k, v in sorted(stats.events.items()))}); "
        f"virtual clock {stats.virtual_clock}; finished={stats.finished}"
    )
    return 0


def cmd_status(args: argparse.Namespace) -> int:
    with connect(args.database_url) as conn:
        rows = []
        for table in SHOP_TABLES:
            query = sql.SQL("SELECT count(*) FROM {}").format(sql.Identifier("shop", table))
            count = conn.execute(query).fetchone()
            rows.append((f"shop.{table}", count[0] if count else 0))
        state = conn.execute(
            "SELECT virtual_clock, events_applied, updated_at FROM sim.replay_state"
        ).fetchone()
    for name, approx in rows:
        print(f"{name:<28}{approx:>10}")
    if state:
        print(f"replay clock {state[0]}, {state[1]} events applied, last write {state[2]}")
    else:
        print("replay not started")
    return 0


def cmd_register_cdc(args: argparse.Namespace) -> int:
    cdc = load_settings().cdc
    dbname = str(conninfo_to_dict(args.database_url).get("dbname") or "postgres")
    with connect(args.database_url) as conn:
        ensure_cdc_role(conn, cdc.user, cdc.password)
    client = ConnectClient(args.connect_url)
    try:
        wait_for(client.ping, f"Kafka Connect at {args.connect_url}", args.timeout)
        client.put_config(
            CONNECTOR_NAME,
            connector_config(
                host=cdc.database_host,
                port=cdc.database_port,
                dbname=dbname,
                user=cdc.user,
                password=cdc.password,
            ),
        )
        wait_until_running(client, CONNECTOR_NAME, args.timeout)
    except ConnectError as exc:
        print(f"error: {exc}", file=sys.stderr)
        return 1
    print(f"Connector {CONNECTOR_NAME} RUNNING; topics {topic_for('<table>')}")
    return 0


def cmd_cdc_status(args: argparse.Namespace) -> int:
    client = ConnectClient(args.connect_url)
    try:
        status = client.status(CONNECTOR_NAME)
    except OSError as exc:
        print(f"error: Kafka Connect unreachable at {args.connect_url}: {exc}", file=sys.stderr)
        return 1
    with connect(args.database_url) as conn:
        lag = slot_lag(conn)
    state = connector_state(status) if status else "NOT REGISTERED"
    print(f"connector {CONNECTOR_NAME}: {state}")
    if status and state == "FAILED":
        print(failure_trace(status))
    if lag is None:
        print("replication slot: missing")
    else:
        active, behind = lag
        print(f"replication slot: {'active' if active else 'inactive'}, {behind} bytes behind")
    for table in SHOP_TABLES:
        print(f"  {topic_for(table)}")
    return 0 if state == "RUNNING" else 1


def build_parser() -> argparse.ArgumentParser:
    settings = load_settings()
    parser = argparse.ArgumentParser(prog="contextforge", description=__doc__)
    parser.add_argument("--database-url", default=settings.database_url)
    parser.add_argument("-v", "--verbose", action="store_true")
    sub = parser.add_subparsers(dest="command", required=True)

    p = sub.add_parser("init-db", help="create schemas, tables and the CDC publication")
    p.set_defaults(func=cmd_init_db)

    p = sub.add_parser("download-olist", help="fetch the Olist dataset from Kaggle")
    p.add_argument("--data-dir", type=Path, default=settings.olist_dir)
    p.add_argument("--zip", type=Path, help="use an already-downloaded Kaggle zip")
    p.set_defaults(func=cmd_download)

    p = sub.add_parser("generate-sample", help="write a small synthetic Olist-format dataset")
    p.add_argument("--data-dir", type=Path, default=settings.olist_dir)
    p.add_argument("--orders", type=int, default=500)
    p.add_argument("--seed", type=int, default=42)
    p.set_defaults(func=cmd_sample)

    p = sub.add_parser("load-olist", help="load the CSVs into Postgres and seed shop data")
    p.add_argument("--data-dir", type=Path, default=settings.olist_dir)
    p.set_defaults(func=cmd_load)

    p = sub.add_parser("simulate", help="replay Olist history into the shop schema")
    p.add_argument("--speed", type=float, default=3600.0, help="simulated seconds per second")
    p.add_argument("--tick", type=float, default=1.0, help="seconds between commits")
    p.add_argument("--fast", action="store_true", help="no sleeping: backfill as fast as possible")
    p.add_argument("--fast-step-hours", type=float, default=24.0)
    p.add_argument("--start", type=_parse_ts, help="start time for a new replay (ISO 8601)")
    p.add_argument("--until", type=_parse_ts, help="stop at this simulated time (ISO 8601)")
    p.add_argument("--max-events", type=int)
    p.add_argument("--rebase-to-now", action="store_true", help="shift dates to look current")
    p.add_argument("--reset", action="store_true", help="clear simulated data and restart")
    p.set_defaults(func=cmd_simulate)

    p = sub.add_parser("status", help="show shop row counts and replay progress")
    p.set_defaults(func=cmd_status)

    p = sub.add_parser("register-cdc", help="create the Debezium role and connector for shop")
    p.add_argument("--connect-url", default=settings.cdc.connect_url)
    p.add_argument("--timeout", type=float, default=180.0, help="seconds to wait for Connect")
    p.set_defaults(func=cmd_register_cdc)

    p = sub.add_parser("cdc-status", help="show connector state and replication slot lag")
    p.add_argument("--connect-url", default=settings.cdc.connect_url)
    p.set_defaults(func=cmd_cdc_status)
    return parser


def main(argv: Sequence[str] | None = None) -> int:
    args = build_parser().parse_args(argv)
    logging.basicConfig(
        level=logging.DEBUG if args.verbose else logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s: %(message)s",
    )
    return int(args.func(args))


if __name__ == "__main__":
    raise SystemExit(main())
