"""Rebuild price levels from order events and compute the five-level imbalance.

Only evidence-backed conversions are offered: a complete same-venue MBO stream
is rebuilt order by order, aggregated to price levels and cut to the first N
distinct prices on each side. Event order, exchange time and first-available
time are kept. A sequence gap invalidates the book until the next snapshot
(``clear``) and a fresh warm-up; nothing is interpolated across the gap.
Minute bars, L1 quotes and periodic snapshots are rejected, not upsampled.
"""

from dataclasses import dataclass
from decimal import ROUND_HALF_EVEN, Decimal

from ..core.research_decimal import RESEARCH_CONTEXT

DEPTH = 5
RATIO = Decimal("1e-12")
ORDER_ACTIONS = ("add", "cancel", "modify", "clear", "trade", "fill")
SIDES = ("bid", "ask")


class BookInputError(ValueError):
    """An input cannot stand in for the book the factor requires."""

    def __init__(self, code, detail):
        super().__init__(f"{code}: {detail}")
        self.code = code


def _decimal(value: object, name: str) -> Decimal:
    if not isinstance(value, Decimal) or not value.is_finite():
        raise BookInputError("inexact_value", f"{name} must be a finite Decimal")
    return value


@dataclass(frozen=True)
class OrderEvent:
    """One MBO record. ``ts_recv`` is when the record first became available."""

    sequence: int
    ts_event: int
    ts_recv: int
    action: str
    side: str | None = None
    order_id: int | None = None
    price: Decimal | None = None
    size: Decimal | None = None

    def __post_init__(self):
        if self.action not in ORDER_ACTIONS:
            raise BookInputError("unknown_action", self.action)
        if self.ts_recv < self.ts_event:
            raise BookInputError("clock", "first availability precedes the event")
        if self.action in ("add", "cancel", "modify"):
            if self.side not in SIDES or self.order_id is None:
                raise BookInputError(
                    "missing_order_id", "order events need a side and order id"
                )
            _decimal(self.size, "size")
            if self.action != "cancel":
                _decimal(self.price, "price")


@dataclass(frozen=True)
class LevelUpdate:
    """One MBP record: the first levels on each side as (price, size) pairs.

    ``levels`` is the depth the record format carries (1 for L1 quotes), so a
    thin book with fewer filled rows is not mistaken for a shallower feed.
    ``kind`` is ``event`` for a record emitted on every book change, or
    ``snapshot`` for a periodic sample that may skip changes.
    """

    sequence: int | None
    ts_event: int
    ts_recv: int
    bids: tuple[tuple[Decimal, Decimal], ...]
    asks: tuple[tuple[Decimal, Decimal], ...]
    levels: int
    kind: str = "event"


@dataclass(frozen=True)
class Observation:
    """A computed value and the instant it became visible; ``None`` if invalid."""

    sequence: int | None
    ts_event: int
    visible_ns: int
    value: Decimal | None


def imbalance(bids, asks):
    """(bid total - ask total) / (bid total + ask total), 12 dp, half-even."""
    bid = sum((size for _, size in bids), Decimal(0))
    ask = sum((size for _, size in asks), Decimal(0))
    total = RESEARCH_CONTEXT.add(bid, ask)
    if not total:
        return None
    ratio = RESEARCH_CONTEXT.divide(RESEARCH_CONTEXT.subtract(bid, ask), total)
    return ratio.quantize(RATIO, rounding=ROUND_HALF_EVEN, context=RESEARCH_CONTEXT)


def validate_levels(bids, asks, depth=DEPTH):
    """Reject anything that is not ``depth`` distinct prices on both sides."""
    for side, rows, descending in (("bid", bids, True), ("ask", asks, False)):
        if len(rows) < depth:
            raise BookInputError(
                "insufficient_levels", f"{side} has {len(rows)} of {depth}"
            )
        prices = [_decimal(price, "price") for price, _ in rows[:depth]]
        for _, size in rows[:depth]:
            if _decimal(size, "size") <= 0:
                raise BookInputError("empty_level", f"{side} level without size")
        ordered = sorted(set(prices), reverse=descending)
        if len(ordered) < depth:
            raise BookInputError(
                "duplicate_price", f"{side} rows span {len(ordered)} of {depth} prices"
            )
        if prices != ordered:
            raise BookInputError("unordered_levels", f"{side} prices are not ordered")
    if bids[0][0] >= asks[0][0]:
        raise BookInputError("crossed_book", "best bid is not below best ask")


class OrderBook:
    """Full-depth book rebuilt from one venue's MBO events."""

    def __init__(self, warmup=0):
        self.orders = {}
        self.sequence = None
        self.synced = False
        self.warmup = warmup
        self.since_sync = 0

    @property
    def valid(self):
        return self.synced and self.since_sync >= self.warmup

    def apply(self, event):
        if not isinstance(event, OrderEvent):
            raise BookInputError("not_order_event", type(event).__name__)
        if self.sequence is not None and event.sequence != self.sequence + 1:
            # Gap: the book is unknown until the venue sends a new snapshot.
            self.orders.clear()
            self.synced = False
        self.sequence = event.sequence
        if event.action == "clear":
            self.orders.clear()
            self.synced = True
            self.since_sync = 0
            return
        if not self.synced or event.action in ("trade", "fill"):
            # Trades and fills are reported, then the book changes by cancel/modify.
            return
        self.since_sync += 1
        key = (event.side, event.order_id)
        if event.action == "add":
            if key in self.orders:
                raise BookInputError(
                    "duplicate_order", f"order {event.order_id} exists"
                )
            self.orders[key] = (event.price, event.size)
        elif key not in self.orders:
            raise BookInputError(
                "unknown_order", f"order {event.order_id} is not resting"
            )
        elif event.action == "modify":
            self.orders[key] = (event.price, event.size)
        else:
            price, size = self.orders[key]
            left = RESEARCH_CONTEXT.subtract(size, _decimal(event.size, "size"))
            if left < 0:
                raise BookInputError("overcancel", f"order {event.order_id}")
            if left:
                self.orders[key] = (price, left)
            else:
                del self.orders[key]

    def levels(self, depth=DEPTH):
        totals = {side: {} for side in SIDES}
        for (side, _), (price, size) in self.orders.items():
            totals[side][price] = RESEARCH_CONTEXT.add(
                totals[side].get(price, Decimal(0)), size
            )
        bids = sorted(totals["bid"].items(), reverse=True)[:depth]
        asks = sorted(totals["ask"].items())[:depth]
        return tuple(bids), tuple(asks)


def replay_mbo(events, depth=DEPTH, warmup=0):
    """Imbalance after every MBO event; ``None`` while the book is not valid."""
    book = OrderBook(warmup)
    out = []
    for event in events:
        book.apply(event)
        value = None
        if book.valid:
            bids, asks = book.levels(depth)
            try:
                validate_levels(bids, asks, depth)
            except BookInputError:
                value = None
            else:
                value = imbalance(bids, asks)
        out.append(Observation(event.sequence, event.ts_event, event.ts_recv, value))
    return out


def mbo_to_mbp(events, depth=DEPTH, warmup=0):
    """Event-level MBP-N records equivalent to a complete MBO stream.

    No record is emitted while the rebuilt book is not valid, so the output
    shows the same gap the input had.
    """
    book = OrderBook(warmup)
    out = []
    for event in events:
        book.apply(event)
        if book.valid:
            bids, asks = book.levels(depth)
            out.append(
                LevelUpdate(
                    event.sequence, event.ts_event, event.ts_recv, bids, asks, depth
                )
            )
    return out


def replay_mbp(updates, depth=DEPTH, warmup=0):
    """Imbalance per event-level MBP record, refusing inputs that are not MBP-N.

    A record that fails validation (a thin side, repeated prices, a crossed
    book) yields ``None`` rather than a value computed from fewer levels. A
    record carries the whole top-N state, so after the first record or a
    sequence gap values resume once ``warmup`` further contiguous records
    have arrived; with no warm-up the record itself is usable.
    """
    out = []
    previous = None
    since = 0
    for update in updates:
        if not isinstance(update, LevelUpdate):
            raise BookInputError("not_book_event", type(update).__name__)
        if update.kind != "event" or update.sequence is None:
            raise BookInputError(
                "snapshot_not_event", "periodic snapshots are not event-level"
            )
        if update.levels < depth:
            code = "top_of_book_only" if update.levels <= 1 else "insufficient_depth"
            raise BookInputError(
                code, f"records carry {update.levels} of {depth} levels"
            )
        if previous is None or update.sequence != previous + 1:
            since = 0
        else:
            since += 1
        previous = update.sequence
        value = None
        if since >= warmup:
            try:
                validate_levels(update.bids, update.asks, depth)
            except BookInputError as error:
                if error.code in ("unordered_levels", "inexact_value"):
                    raise
            else:
                value = imbalance(update.bids[:depth], update.asks[:depth])
        out.append(Observation(update.sequence, update.ts_event, update.ts_recv, value))
    return out
