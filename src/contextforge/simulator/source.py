"""Read historical orders from olist_source and shape them for the lifecycle builder."""

from __future__ import annotations

from collections import defaultdict
from datetime import datetime
from typing import Any

import psycopg
from psycopg.rows import dict_row

from contextforge.config import SOURCE_TIMEZONE
from contextforge.simulator.lifecycle import (
    SourceCustomer,
    SourceItem,
    SourceOrder,
    SourcePayment,
    SourceReview,
)

# Olist stores naive local times; "AT TIME ZONE" turns them into timestamptz.
ORDERS_SQL = """
SELECT o.order_id, o.order_status,
       o.order_purchase_timestamp      AT TIME ZONE %(tz)s AS purchased_at,
       o.order_approved_at             AT TIME ZONE %(tz)s AS approved_at,
       o.order_delivered_carrier_date  AT TIME ZONE %(tz)s AS delivered_carrier_at,
       o.order_delivered_customer_date AT TIME ZONE %(tz)s AS delivered_customer_at,
       o.order_estimated_delivery_date AT TIME ZONE %(tz)s AS estimated_delivery_at,
       c.customer_id, c.customer_unique_id, c.customer_zip_code_prefix,
       c.customer_city, c.customer_state
FROM olist_source.orders o
JOIN olist_source.customers c USING (customer_id)
WHERE (%(after)s::timestamptz IS NULL
       OR o.order_purchase_timestamp > (%(after)s::timestamptz AT TIME ZONE %(tz)s))
  AND o.order_purchase_timestamp <= (%(upto)s::timestamptz AT TIME ZONE %(tz)s)
ORDER BY o.order_purchase_timestamp, o.order_id
"""

ITEMS_SQL = """
SELECT order_id, order_item_id, product_id, seller_id,
       shipping_limit_date AT TIME ZONE %(tz)s AS shipping_limit_at, price, freight_value
FROM olist_source.order_items WHERE order_id = ANY(%(ids)s)
ORDER BY order_id, order_item_id
"""

PAYMENTS_SQL = """
SELECT order_id, payment_sequential, payment_type, payment_installments, payment_value
FROM olist_source.order_payments WHERE order_id = ANY(%(ids)s)
ORDER BY order_id, payment_sequential
"""

REVIEWS_SQL = """
SELECT review_id, order_id, review_score, review_comment_title, review_comment_message,
       review_creation_date    AT TIME ZONE %(tz)s AS created_at,
       review_answer_timestamp AT TIME ZONE %(tz)s AS answered_at
FROM olist_source.order_reviews WHERE order_id = ANY(%(ids)s)
ORDER BY order_id, created_at NULLS LAST, review_id
"""

BOUNDS_SQL = """
SELECT min(order_purchase_timestamp) AT TIME ZONE %(tz)s,
       max(order_purchase_timestamp) AT TIME ZONE %(tz)s
FROM olist_source.orders
"""

NEXT_PURCHASE_SQL = """
SELECT min(order_purchase_timestamp) AT TIME ZONE %(tz)s
FROM olist_source.orders
WHERE order_purchase_timestamp > (%(after)s::timestamptz AT TIME ZONE %(tz)s)
"""


def purchase_bounds(conn: psycopg.Connection) -> tuple[datetime | None, datetime | None]:
    row = conn.execute(BOUNDS_SQL, {"tz": SOURCE_TIMEZONE}).fetchone()
    return (row[0], row[1]) if row else (None, None)


def next_purchase_after(conn: psycopg.Connection, after: datetime) -> datetime | None:
    row = conn.execute(NEXT_PURCHASE_SQL, {"tz": SOURCE_TIMEZONE, "after": after}).fetchone()
    return row[0] if row else None


def fetch_orders(
    conn: psycopg.Connection, after: datetime | None, upto: datetime
) -> list[SourceOrder]:
    """Orders purchased in (after, upto], with their items, payments and reviews."""
    params: dict[str, Any] = {"tz": SOURCE_TIMEZONE, "after": after, "upto": upto}
    with conn.cursor(row_factory=dict_row) as cur:
        orders = cur.execute(ORDERS_SQL, params).fetchall()
        if not orders:
            return []
        ids_params = {"tz": SOURCE_TIMEZONE, "ids": [o["order_id"] for o in orders]}
        items: dict[str, list[SourceItem]] = defaultdict(list)
        for r in cur.execute(ITEMS_SQL, ids_params):
            items[r["order_id"]].append(
                SourceItem(
                    r["order_item_id"],
                    r["product_id"],
                    r["seller_id"],
                    r["shipping_limit_at"],
                    r["price"],
                    r["freight_value"],
                )
            )
        payments: dict[str, list[SourcePayment]] = defaultdict(list)
        for r in cur.execute(PAYMENTS_SQL, ids_params):
            payments[r["order_id"]].append(
                SourcePayment(
                    r["payment_sequential"],
                    r["payment_type"] or "not_defined",
                    r["payment_installments"] if r["payment_installments"] is not None else 1,
                    r["payment_value"],
                )
            )
        reviews: dict[str, list[SourceReview]] = defaultdict(list)
        for r in cur.execute(REVIEWS_SQL, ids_params):
            reviews[r["order_id"]].append(
                SourceReview(
                    r["review_id"],
                    r["review_score"],
                    r["review_comment_title"],
                    r["review_comment_message"],
                    r["created_at"],
                    r["answered_at"],
                )
            )
    return [
        SourceOrder(
            order_id=o["order_id"],
            status=o["order_status"],
            purchased_at=o["purchased_at"],
            approved_at=o["approved_at"],
            delivered_carrier_at=o["delivered_carrier_at"],
            delivered_customer_at=o["delivered_customer_at"],
            estimated_delivery_at=o["estimated_delivery_at"],
            customer=SourceCustomer(
                o["customer_id"],
                o["customer_unique_id"],
                o["customer_zip_code_prefix"],
                o["customer_city"],
                o["customer_state"],
            ),
            items=tuple(items[o["order_id"]]),
            payments=tuple(payments[o["order_id"]]),
            reviews=tuple(reviews[o["order_id"]]),
        )
        for o in orders
    ]
