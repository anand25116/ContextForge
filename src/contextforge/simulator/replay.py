"""The replay engine: a virtual clock that walks through Olist history and writes it to
the shop schema as if the marketplace were live.

* Real-time mode: every tick (default 1s) the clock advances by `speed` simulated seconds
  (default 3600, so one simulated hour per second, roughly 5 to 30 orders/second at Olist's
  peak). This is the mode to leave running while CDC is being built.
* Fast mode: no sleeping; advance in large steps. Use it to backfill history quickly.

Each tick's writes and the checkpoint row commit in one transaction, so a crash never loses
or double-counts work, and the next run resumes from the checkpoint.
"""

from __future__ import annotations

import heapq
import logging
import time
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta

import psycopg
from psycopg import sql

from contextforge.simulator.lifecycle import Event, SourceOrder, build_lifecycle
from contextforge.simulator.source import fetch_orders, next_purchase_after, purchase_bounds
from contextforge.simulator.writer import apply_event

log = logging.getLogger(__name__)

SHOP_TRANSACTIONAL_TABLES = (
    "shop.order_reviews",
    "shop.order_payments",
    "shop.order_items",
    "shop.orders",
    "shop.customers",
)


@dataclass
class ReplayConfig:
    speed: float = 3600.0  # simulated seconds per wall-clock second
    tick_seconds: float = 1.0
    fast: bool = False
    fast_step: timedelta = timedelta(days=1)
    start: datetime | None = None  # only used when there is no checkpoint yet
    until: datetime | None = None
    max_events: int | None = None
    rebase_to_now: bool = False  # shift business timestamps so the replay looks current
    skip_gaps: bool = True  # jump over periods with no orders instead of idling


@dataclass
class ReplayStats:
    events: Counter[str] = field(default_factory=Counter)
    ticks: int = 0
    finished: bool = False
    virtual_clock: datetime | None = None

    @property
    def total(self) -> int:
        return sum(self.events.values())


def reset_shop(conn: psycopg.Connection) -> None:
    """Delete everything the simulator created, keeping reference data (sellers, products)."""
    with conn.transaction():
        conn.execute(
            sql.SQL("TRUNCATE {}").format(
                sql.SQL(", ").join(sql.Identifier(*t.split(".")) for t in SHOP_TRANSACTIONAL_TABLES)
            )
        )
        conn.execute("DELETE FROM sim.replay_state")


class Replayer:
    def __init__(
        self,
        conn: psycopg.Connection,
        config: ReplayConfig,
        *,
        monotonic: Callable[[], float] = time.monotonic,
        sleep: Callable[[float], None] = time.sleep,
        now: Callable[[], datetime] = lambda: datetime.now(UTC),
    ) -> None:
        self.conn = conn
        self.config = config
        self._monotonic = monotonic
        self._sleep = sleep
        self._now = now
        self._heap: list[Event] = []
        self._orders: dict[str, SourceOrder] = {}
        self._remaining: Counter[str] = Counter()  # events left per order
        self.stats = ReplayStats()

    # -- state ----------------------------------------------------------------------------
    def _load_or_init_state(self) -> tuple[datetime, timedelta] | None:
        row = self.conn.execute(
            "SELECT virtual_clock, time_offset FROM sim.replay_state WHERE id = 1"
        ).fetchone()
        if row:
            log.info("Resuming replay from checkpoint %s", row[0])
            return row[0], row[1]
        first, _ = purchase_bounds(self.conn)
        if first is None:
            return None
        start = self.config.start or first
        clock = start - timedelta(microseconds=1)
        offset = self._now() - start if self.config.rebase_to_now else timedelta(0)
        self.conn.execute(
            "INSERT INTO sim.replay_state (id, virtual_clock, time_offset) VALUES (1, %s, %s)",
            (clock, offset),
        )
        log.info("Starting new replay at %s (offset %s)", start, offset)
        return clock, offset

    # -- event queue ----------------------------------------------------------------------
    def _enqueue(self, orders: list[SourceOrder], after: datetime | None = None) -> None:
        for order in orders:
            events = [e for e in build_lifecycle(order) if after is None or e.ts > after]
            if not events:
                continue
            self._orders[order.order_id] = order
            self._remaining[order.order_id] += len(events)
            for event in events:
                heapq.heappush(self._heap, event)

    def _pop_due(self, upto: datetime, limit: int | None) -> list[Event]:
        due: list[Event] = []
        while self._heap and self._heap[0].ts <= upto and (limit is None or len(due) < limit):
            due.append(heapq.heappop(self._heap))
        return due

    # -- main loop ------------------------------------------------------------------------
    def run(self) -> ReplayStats:
        state = self._load_or_init_state()
        if state is None:
            log.warning("olist_source.orders is empty: run `contextforge load-olist` first")
            self.stats.finished = True
            return self.stats
        clock, offset = state
        _, last_purchase = purchase_bounds(self.conn)
        assert last_purchase is not None

        # Rebuild in-flight orders: bought before the checkpoint, with events still pending.
        self._enqueue(fetch_orders(self.conn, None, clock), after=clock)
        horizon = clock
        last_tick = self._monotonic()

        while True:
            if self.config.fast:
                target = clock + self.config.fast_step
            else:
                self._sleep(self.config.tick_seconds)
                tick = self._monotonic()
                target = clock + timedelta(seconds=(tick - last_tick) * self.config.speed)
                last_tick = tick
            if self.config.until is not None:
                target = min(target, self.config.until)

            if target > horizon:
                self._enqueue(fetch_orders(self.conn, horizon, target))
                horizon = target

            limit = None
            if self.config.max_events is not None:
                limit = max(self.config.max_events - self.stats.total, 0)
            due = self._pop_due(target, limit)
            if limit is not None and len(due) == limit and due:
                # Stopped early. Also take events sharing the last timestamp, so that
                # resuming from a checkpoint at that timestamp loses nothing.
                while self._heap and self._heap[0].ts == due[-1].ts:
                    due.append(heapq.heappop(self._heap))
                target = due[-1].ts

            self._apply(due, target, offset)
            clock = target
            self.stats.ticks += 1
            self.stats.virtual_clock = clock

            if self.stats.ticks % 30 == 0 or self.config.fast:
                log.info(
                    "clock=%s applied=%d pending=%d",
                    clock.isoformat(timespec="minutes"),
                    self.stats.total,
                    len(self._heap),
                )

            exhausted = horizon >= last_purchase and not self._heap
            if exhausted:
                log.info("Replay complete: all Olist history applied")
                self.stats.finished = True
                break
            if self.config.until is not None and clock >= self.config.until:
                break
            if self.config.max_events is not None and self.stats.total >= self.config.max_events:
                break
            if self.config.skip_gaps and not self._heap:
                nxt = next_purchase_after(self.conn, horizon)
                if nxt is not None and nxt > clock + timedelta(hours=1):
                    log.info("No activity until %s, skipping ahead", nxt)
                    clock = horizon = nxt - timedelta(microseconds=1)
                    self._checkpoint_only(clock)
        return self.stats

    def _apply(self, events: list[Event], clock: datetime, offset: timedelta) -> None:
        with self.conn.transaction(), self.conn.cursor() as cur:
            for event in events:
                order = self._orders[event.order_id]
                apply_event(cur, event, order, offset)
                self.stats.events[event.kind.value] += 1
                self._remaining[event.order_id] -= 1
                if self._remaining[event.order_id] == 0:
                    del self._remaining[event.order_id]
                    del self._orders[event.order_id]
            cur.execute(
                """UPDATE sim.replay_state
                   SET virtual_clock = %s, events_applied = events_applied + %s,
                       updated_at = now()
                   WHERE id = 1""",
                (clock, len(events)),
            )

    def _checkpoint_only(self, clock: datetime) -> None:
        self._apply([], clock, timedelta(0))
