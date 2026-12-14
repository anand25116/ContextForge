import psycopg
import pytest

from contextforge.cdc.connector import ensure_cdc_role, slot_lag

pytestmark = pytest.mark.integration

ROLE = "contextforge_test_debezium"


def test_cdc_role_can_replicate_and_read_shop(conn: psycopg.Connection) -> None:
    ensure_cdc_role(conn, ROLE, "first")
    ensure_cdc_role(conn, ROLE, "second")  # re-running updates instead of failing
    row = conn.execute(
        "SELECT rolcanlogin, rolreplication FROM pg_roles WHERE rolname = %s", (ROLE,)
    ).fetchone()
    assert row == (True, True)
    for table in ("orders", "order_items", "sellers"):
        allowed = conn.execute(
            "SELECT has_table_privilege(%s, %s, 'SELECT')", (ROLE, f"shop.{table}")
        ).fetchone()
        assert allowed == (True,)
    assert conn.execute(
        "SELECT has_table_privilege(%s, 'sim.replay_state', 'SELECT')", (ROLE,)
    ).fetchone() == (False,)


def test_publication_covers_every_shop_table(conn: psycopg.Connection) -> None:
    published = {
        r[0]
        for r in conn.execute(
            "SELECT tablename FROM pg_publication_tables "
            "WHERE pubname = 'contextforge_cdc' AND schemaname = 'shop'"
        ).fetchall()
    }
    shop = {
        r[0]
        for r in conn.execute(
            "SELECT tablename FROM pg_tables WHERE schemaname = 'shop'"
        ).fetchall()
    }
    assert published == shop
    assert len(shop) == 8


def test_slot_lag_is_none_without_a_slot(conn: psycopg.Connection) -> None:
    assert slot_lag(conn) is None
