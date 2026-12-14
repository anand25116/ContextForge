from datetime import UTC, datetime, timedelta
from pathlib import Path

import psycopg
import pytest

from contextforge.config import SOURCE_TIMEZONE
from contextforge.db import init_db
from contextforge.ingest.load import load_olist, seed_shop_reference_data
from contextforge.simulator.lifecycle import build_lifecycle
from contextforge.simulator.replay import ReplayConfig, Replayer, reset_shop
from contextforge.simulator.source import fetch_orders

pytestmark = pytest.mark.integration

FAR_FUTURE = datetime(2100, 1, 1, tzinfo=UTC)


def scalar(conn: psycopg.Connection, query: str) -> object:
    row = conn.execute(query).fetchone()  # type: ignore[arg-type]
    assert row is not None
    return row[0]


def shop_snapshot(conn: psycopg.Connection) -> dict[str, list[tuple[object, ...]]]:
    return {
        "orders": conn.execute(
            """SELECT order_id, customer_id, status, purchased_at, approved_at,
                      delivered_carrier_at, delivered_customer_at, estimated_delivery_at
               FROM shop.orders ORDER BY order_id"""
        ).fetchall(),
        "items": conn.execute(
            """SELECT order_id, order_item_id, product_id, seller_id,
                      shipping_limit_at, price, freight_value
               FROM shop.order_items ORDER BY 1, 2"""
        ).fetchall(),
        "payments": conn.execute(
            """SELECT order_id, payment_sequential, payment_type, installments, amount
               FROM shop.order_payments ORDER BY 1, 2"""
        ).fetchall(),
        "reviews": conn.execute(
            """SELECT review_id, order_id, score, review_created_at, answered_at
               FROM shop.order_reviews ORDER BY 1, 2"""
        ).fetchall(),
    }


def test_load_is_complete_and_idempotent(conn: psycopg.Connection, sample_dir: Path) -> None:
    assert scalar(conn, "SELECT count(*) FROM olist_source.orders") == 300
    # The sample shares one review_id across several orders, like the real data.
    assert (
        scalar(conn, "SELECT count(*) - count(DISTINCT review_id) FROM olist_source.order_reviews")
        > 0
    )
    # Empty CSV fields become NULL, BOM-prefixed headers load, leading zeros survive.
    assert (
        scalar(
            conn, "SELECT count(*) FROM olist_source.products WHERE product_category_name IS NULL"
        )
        > 0
    )
    assert scalar(conn, "SELECT count(*) FROM olist_source.product_category_name_translation") == 5
    assert scalar(
        conn, "SELECT bool_and(length(customer_zip_code_prefix) = 5) FROM olist_source.customers"
    )

    # Categories without a translation are still created; nothing transactional yet.
    assert scalar(conn, "SELECT count(*) FROM shop.product_categories") == 6
    assert scalar(conn, "SELECT count(*) FROM shop.products") == scalar(
        conn, "SELECT count(*) FROM olist_source.products"
    )
    assert scalar(conn, "SELECT count(*) FROM shop.orders") == 0

    results = load_olist(conn, sample_dir)
    assert all(r.rows_skipped == 0 for r in results)
    seeded = seed_shop_reference_data(conn)
    assert seeded["sellers"] == 0
    assert seeded["products"] == 0
    init_db(conn)  # re-running DDL is safe


def test_full_replay_reproduces_source(conn: psycopg.Connection) -> None:
    stats = Replayer(conn, ReplayConfig(fast=True, fast_step=timedelta(days=3))).run()
    assert stats.finished

    # Final statuses and lifecycle timestamps match the dataset (except where the
    # simulator had to repair out-of-order source timestamps).
    mismatched = scalar(
        conn,
        f"""SELECT count(*) FROM olist_source.orders s
            JOIN shop.orders o USING (order_id)
            WHERE o.status <> s.order_status
               OR o.purchased_at <> s.order_purchase_timestamp AT TIME ZONE '{SOURCE_TIMEZONE}'
               OR o.approved_at IS DISTINCT FROM
                  s.order_approved_at AT TIME ZONE '{SOURCE_TIMEZONE}'""",
    )
    assert mismatched == 0
    for table in ("orders", "order_items", "order_payments", "order_reviews"):
        assert scalar(conn, f"SELECT count(*) FROM shop.{table}") == scalar(
            conn, f"SELECT count(*) FROM olist_source.{table}"
        ), table
    assert (
        scalar(
            conn,
            "SELECT count(*) FROM shop.orders WHERE delivered_customer_at < delivered_carrier_at",
        )
        == 0
    )
    assert scalar(conn, "SELECT count(*) FROM shop.order_reviews WHERE answered_at IS NULL") == 0
    # updated_at trigger fired for rows changed after insert.
    assert scalar(conn, "SELECT count(*) FROM shop.orders WHERE updated_at > created_at") > 0

    expected_events = sum(len(build_lifecycle(o)) for o in fetch_orders(conn, None, FAR_FUTURE))
    assert stats.total == expected_events
    assert scalar(conn, "SELECT events_applied FROM sim.replay_state") == expected_events


def test_interrupted_replay_resumes_to_identical_state(conn: psycopg.Connection) -> None:
    Replayer(conn, ReplayConfig(fast=True)).run()
    reference = shop_snapshot(conn)

    reset_shop(conn)
    assert scalar(conn, "SELECT count(*) FROM shop.orders") == 0
    total = 0
    for max_events in (1, 37, 250):  # three crashes at awkward points
        total += Replayer(conn, ReplayConfig(fast=True, max_events=max_events)).run().total
    last = Replayer(conn, ReplayConfig(fast=True, fast_step=timedelta(hours=7))).run()
    assert last.finished
    assert shop_snapshot(conn) == reference
    assert total + last.total == scalar(conn, "SELECT events_applied FROM sim.replay_state")


def test_realtime_mode_advances_by_speed(conn: psycopg.Connection) -> None:
    ticks = iter(float(i) for i in range(10_000))
    first = scalar(
        conn,
        f"SELECT min(order_purchase_timestamp) AT TIME ZONE '{SOURCE_TIMEZONE}' "
        "FROM olist_source.orders",
    )
    assert isinstance(first, datetime)
    sleeps: list[float] = []
    config = ReplayConfig(speed=3600 * 6, tick_seconds=1.0, until=first + timedelta(days=2))
    stats = Replayer(conn, config, monotonic=lambda: next(ticks), sleep=sleeps.append).run()
    assert stats.virtual_clock == config.until
    # 48 simulated hours at 6 hours per tick; the clock starts 1µs before the first order,
    # so one extra (tiny) tick lands exactly on `until`.
    assert stats.ticks == len(sleeps) == 9
    assert scalar(conn, "SELECT max(purchased_at) FROM shop.orders") <= config.until  # type: ignore[operator]


def test_rebase_to_now_shifts_business_time(conn: psycopg.Connection) -> None:
    now = datetime(2026, 12, 1, tzinfo=UTC)
    config = ReplayConfig(fast=True, max_events=20, rebase_to_now=True)
    Replayer(conn, config, now=lambda: now).run()
    earliest = scalar(conn, "SELECT min(purchased_at) FROM shop.orders")
    assert earliest == now
