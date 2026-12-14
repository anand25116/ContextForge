"""Turn one historical Olist order into a timeline of application events.

This module is pure (no I/O) so the replay rules are easy to unit test. The real dataset
only stores the *final* state of each order; we reconstruct the history an app would have
produced: the order is placed, approved, handed to the carrier, delivered, reviewed, and the
review answered. Each step becomes an INSERT or UPDATE in the shop database, which is
exactly the change stream Debezium will capture in Phase 2.
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timedelta
from decimal import Decimal
from enum import StrEnum
from typing import Any


class EventKind(StrEnum):
    ORDER_PLACED = "order_placed"  # INSERT customer (if new), order, items, payments
    ORDER_STATUS = "order_status"  # UPDATE orders.status (+ a lifecycle timestamp)
    REVIEW_CREATED = "review_created"  # INSERT order_reviews
    REVIEW_ANSWERED = "review_answered"  # UPDATE order_reviews.answered_at


# Status changes in the order they happen in the app; earlier steps never follow later ones.
STATUS_TIMESTAMP_COLUMN = {
    "approved": "approved_at",
    "shipped": "delivered_carrier_at",
    "delivered": "delivered_customer_at",
}
MIN_STEP = timedelta(seconds=1)
FINAL_STATUS_DELAY = timedelta(hours=1)


@dataclass(frozen=True)
class SourceCustomer:
    customer_id: str
    customer_unique_id: str
    zip_code_prefix: str | None
    city: str | None
    state: str | None


@dataclass(frozen=True)
class SourceItem:
    order_item_id: int
    product_id: str
    seller_id: str
    shipping_limit_at: datetime | None
    price: Decimal
    freight_value: Decimal


@dataclass(frozen=True)
class SourcePayment:
    payment_sequential: int
    payment_type: str
    installments: int
    amount: Decimal


@dataclass(frozen=True)
class SourceReview:
    review_id: str
    score: int | None
    comment_title: str | None
    comment_message: str | None
    created_at: datetime | None
    answered_at: datetime | None


@dataclass(frozen=True)
class SourceOrder:
    order_id: str
    status: str  # final status in the dataset
    purchased_at: datetime
    approved_at: datetime | None
    delivered_carrier_at: datetime | None
    delivered_customer_at: datetime | None
    estimated_delivery_at: datetime | None
    customer: SourceCustomer
    items: tuple[SourceItem, ...] = ()
    payments: tuple[SourcePayment, ...] = ()
    reviews: tuple[SourceReview, ...] = ()


@dataclass(frozen=True, order=True)
class Event:
    ts: datetime
    seq: int  # position within the order's lifecycle; breaks timestamp ties
    order_id: str
    kind: EventKind = field(compare=False)
    payload: dict[str, Any] = field(compare=False, default_factory=dict)


def build_lifecycle(order: SourceOrder) -> list[Event]:
    """Return the order's events in the order they must be applied.

    Rules:
    * Timestamps are forced to be strictly increasing. Olist has rows where the carrier
      pick-up is recorded after customer delivery; an app could never emit that sequence.
    * A step is emitted only when its timestamp exists in the source.
    * If the last emitted status differs from the dataset's final status (e.g. canceled,
      unavailable, or 'delivered' with no delivery date), a final status change is added.
    * Reviews are created no earlier than the latest order event and answered after that.
    """
    events: list[Event] = []
    last_ts = order.purchased_at

    def emit(
        ts: datetime, kind: EventKind, payload: dict[str, Any], *, stamp_value: bool = False
    ) -> None:
        """Append an event; with stamp_value, payload["value"] gets the corrected time so
        the written column agrees with when the event happened."""
        nonlocal last_ts
        if events:
            ts = max(ts, last_ts + MIN_STEP)
        last_ts = ts
        if stamp_value:
            payload = {**payload, "value": ts}
        events.append(Event(ts, len(events), order.order_id, kind, payload))

    emit(order.purchased_at, EventKind.ORDER_PLACED, {"status": "created"})
    current_status = "created"

    for status, column in STATUS_TIMESTAMP_COLUMN.items():
        source_ts: datetime | None = getattr(order, column)
        if source_ts is None:
            continue
        emit(
            source_ts,
            EventKind.ORDER_STATUS,
            {"status": status, "column": column},
            stamp_value=True,
        )
        current_status = status

    if order.status != current_status:
        emit(
            last_ts + FINAL_STATUS_DELAY,
            EventKind.ORDER_STATUS,
            {"status": order.status, "column": None},
        )

    for review in order.reviews:
        created = review.created_at or last_ts
        emit(created, EventKind.REVIEW_CREATED, {"review_id": review.review_id})
        if review.answered_at is not None:
            emit(
                review.answered_at,
                EventKind.REVIEW_ANSWERED,
                {"review_id": review.review_id},
                stamp_value=True,
            )

    return events
