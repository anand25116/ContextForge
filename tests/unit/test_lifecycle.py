from datetime import UTC, datetime, timedelta
from decimal import Decimal

from contextforge.simulator.lifecycle import (
    EventKind,
    SourceCustomer,
    SourceItem,
    SourceOrder,
    SourcePayment,
    SourceReview,
    build_lifecycle,
)

T0 = datetime(2017, 3, 1, 10, 0, tzinfo=UTC)
CUSTOMER = SourceCustomer("c1", "u1", "01409", "sao paulo", "SP")


def make_order(**overrides: object) -> SourceOrder:
    fields: dict[str, object] = {
        "order_id": "o1",
        "status": "delivered",
        "purchased_at": T0,
        "approved_at": T0 + timedelta(hours=1),
        "delivered_carrier_at": T0 + timedelta(days=2),
        "delivered_customer_at": T0 + timedelta(days=7),
        "estimated_delivery_at": T0 + timedelta(days=15),
        "customer": CUSTOMER,
        "items": (SourceItem(1, "p1", "s1", None, Decimal("10.00"), Decimal("2.50")),),
        "payments": (SourcePayment(1, "credit_card", 3, Decimal("12.50")),),
        "reviews": (),
    }
    fields.update(overrides)
    return SourceOrder(**fields)  # type: ignore[arg-type]


def statuses(order: SourceOrder) -> list[str]:
    return [e.payload["status"] for e in build_lifecycle(order) if "status" in e.payload]


def test_delivered_order_walks_full_lifecycle() -> None:
    events = build_lifecycle(make_order())
    assert [e.kind for e in events] == [
        EventKind.ORDER_PLACED,
        EventKind.ORDER_STATUS,
        EventKind.ORDER_STATUS,
        EventKind.ORDER_STATUS,
    ]
    assert statuses(make_order()) == ["created", "approved", "shipped", "delivered"]
    assert events[0].ts == T0
    assert events[-1].payload == {
        "status": "delivered",
        "column": "delivered_customer_at",
        "value": T0 + timedelta(days=7),
    }


def test_timestamps_are_strictly_increasing_even_when_source_is_not() -> None:
    # Olist has rows where the carrier pick-up is recorded after customer delivery.
    order = make_order(
        delivered_carrier_at=T0 + timedelta(days=8),
        delivered_customer_at=T0 + timedelta(days=7),
    )
    events = build_lifecycle(order)
    times = [e.ts for e in events]
    assert times == sorted(times)
    assert len(set(times)) == len(times)
    delivered = events[-1]
    assert delivered.payload["value"] == delivered.ts > T0 + timedelta(days=8)


def test_canceled_order_gets_final_status_after_last_step() -> None:
    order = make_order(status="canceled", delivered_carrier_at=None, delivered_customer_at=None)
    events = build_lifecycle(order)
    assert statuses(order) == ["created", "approved", "canceled"]
    assert events[-1].payload["column"] is None
    assert events[-1].ts == T0 + timedelta(hours=2)


def test_order_never_approved() -> None:
    order = make_order(
        status="unavailable",
        approved_at=None,
        delivered_carrier_at=None,
        delivered_customer_at=None,
    )
    assert statuses(order) == ["created", "unavailable"]


def test_delivered_without_delivery_date_still_ends_delivered() -> None:
    order = make_order(delivered_customer_at=None)
    assert statuses(order) == ["created", "approved", "shipped", "delivered"]


def test_created_order_only_has_placement() -> None:
    order = make_order(
        status="created", approved_at=None, delivered_carrier_at=None, delivered_customer_at=None
    )
    assert [e.kind for e in build_lifecycle(order)] == [EventKind.ORDER_PLACED]


def test_reviews_follow_the_order_and_get_answered() -> None:
    early_review = SourceReview(
        "r1",
        5,
        None,
        "otimo",
        created_at=T0 + timedelta(days=3),  # before delivery: pushed after it
        answered_at=T0 + timedelta(days=4),
    )
    events = build_lifecycle(make_order(reviews=(early_review,)))
    created, answered = events[-2], events[-1]
    assert created.kind is EventKind.REVIEW_CREATED
    assert answered.kind is EventKind.REVIEW_ANSWERED
    assert created.ts > T0 + timedelta(days=7)
    assert answered.payload["value"] == answered.ts > created.ts


def test_events_sort_by_time_then_lifecycle_position() -> None:
    events = build_lifecycle(make_order())
    assert sorted(reversed(events)) == events
