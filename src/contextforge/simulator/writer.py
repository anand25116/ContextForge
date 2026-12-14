"""Apply lifecycle events to the shop schema as ordinary application INSERTs/UPDATEs."""

from __future__ import annotations

from datetime import datetime, timedelta

import psycopg
from psycopg import sql

from contextforge.simulator.lifecycle import STATUS_TIMESTAMP_COLUMN, Event, EventKind, SourceOrder

ALLOWED_STATUS_COLUMNS = frozenset(STATUS_TIMESTAMP_COLUMN.values())


def _shift(value: datetime | None, offset: timedelta) -> datetime | None:
    return value + offset if value is not None else None


def apply_event(cur: psycopg.Cursor, event: Event, order: SourceOrder, offset: timedelta) -> None:
    """Every statement is idempotent, so re-applying events after a crash is harmless."""
    if event.kind is EventKind.ORDER_PLACED:
        c = order.customer
        cur.execute(
            """INSERT INTO shop.customers
                   (customer_id, customer_unique_id, zip_code_prefix, city, state)
               VALUES (%s, %s, %s, %s, %s) ON CONFLICT (customer_id) DO NOTHING""",
            (c.customer_id, c.customer_unique_id, c.zip_code_prefix, c.city, c.state),
        )
        cur.execute(
            """INSERT INTO shop.orders
                   (order_id, customer_id, status, purchased_at, estimated_delivery_at)
               VALUES (%s, %s, 'created', %s, %s) ON CONFLICT (order_id) DO NOTHING""",
            (
                order.order_id,
                c.customer_id,
                _shift(order.purchased_at, offset),
                _shift(order.estimated_delivery_at, offset),
            ),
        )
        if order.items:
            cur.executemany(
                """INSERT INTO shop.order_items
                       (order_id, order_item_id, product_id, seller_id,
                        shipping_limit_at, price, freight_value)
                   VALUES (%s, %s, %s, %s, %s, %s, %s)
                   ON CONFLICT (order_id, order_item_id) DO NOTHING""",
                [
                    (
                        order.order_id,
                        i.order_item_id,
                        i.product_id,
                        i.seller_id,
                        _shift(i.shipping_limit_at, offset),
                        i.price,
                        i.freight_value,
                    )
                    for i in order.items
                ],
            )
        if order.payments:
            cur.executemany(
                """INSERT INTO shop.order_payments
                       (order_id, payment_sequential, payment_type, installments, amount)
                   VALUES (%s, %s, %s, %s, %s)
                   ON CONFLICT (order_id, payment_sequential) DO NOTHING""",
                [
                    (order.order_id, p.payment_sequential, p.payment_type, p.installments, p.amount)
                    for p in order.payments
                ],
            )

    elif event.kind is EventKind.ORDER_STATUS:
        column = event.payload.get("column")
        if column is None:
            cur.execute(
                "UPDATE shop.orders SET status = %s WHERE order_id = %s",
                (event.payload["status"], order.order_id),
            )
        else:
            if column not in ALLOWED_STATUS_COLUMNS:
                raise ValueError(f"unexpected status column {column!r}")
            cur.execute(
                sql.SQL("UPDATE shop.orders SET status = %s, {} = %s WHERE order_id = %s").format(
                    sql.Identifier(column)
                ),
                (event.payload["status"], _shift(event.payload["value"], offset), order.order_id),
            )

    elif event.kind is EventKind.REVIEW_CREATED:
        review = next(r for r in order.reviews if r.review_id == event.payload["review_id"])
        cur.execute(
            """INSERT INTO shop.order_reviews
                   (review_id, order_id, score, comment_title, comment_message,
                    review_created_at)
               VALUES (%s, %s, %s, %s, %s, %s)
               ON CONFLICT (review_id, order_id) DO NOTHING""",
            (
                review.review_id,
                order.order_id,
                review.score,
                review.comment_title,
                review.comment_message,
                _shift(event.ts, offset),
            ),
        )

    elif event.kind is EventKind.REVIEW_ANSWERED:
        cur.execute(
            """UPDATE shop.order_reviews SET answered_at = %s
               WHERE review_id = %s AND order_id = %s""",
            (_shift(event.payload["value"], offset), event.payload["review_id"], order.order_id),
        )

    else:  # pragma: no cover - exhaustive over EventKind
        raise ValueError(f"unknown event kind {event.kind}")
