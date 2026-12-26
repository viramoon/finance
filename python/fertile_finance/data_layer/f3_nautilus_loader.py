"""Replay F3 on its availability clock. The projector and Nautilus are optional."""

from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from decimal import Decimal, localcontext
from heapq import merge
from importlib import import_module
import json
from pathlib import Path

from ..core.market_protocol import (
    BookSide,
    Delta,
    Event,
    FundingRate,
    Gap,
    Heartbeat,
    OpenInterest,
    PerpetualContext,
    Reset,
    Snapshot,
    Status,
    Trade,
)
from ..core.web3_types import Web3VenueProduct

type Product = tuple[str, str]
type Level = tuple[Decimal, Decimal]
type Levels = tuple[Level, ...]
type StreamKey = tuple[str, str, str, str]

_MARKET = {"depth": ("snapshot", "delta"), "trades": ("trade",)}
_PRODUCTS = {
    ("hyperliquid", "perp-public"): (
        Web3VenueProduct.HYPERLIQUID_PERP,
        {
            "book": ("snapshot",),
            "trades": ("trade",),
            "perpetual_context": ("perpetual_context",),
        },
    ),
    ("binance", "spot"): (Web3VenueProduct.BINANCE_SPOT, _MARKET),
    ("binance", "usdt-perp"): (Web3VenueProduct.BINANCE_USDM, _MARKET),
    ("binance", "usdt-perp-context"): (
        Web3VenueProduct.BINANCE_USDM,
        {"funding_rate": ("funding_rate",), "open_interest": ("open_interest",)},
    ),
}


@dataclass(frozen=True, slots=True)
class F3Frame:
    """One immutable observation. L2 frames carry the complete book after the event."""

    event: Event
    venue_product: Web3VenueProduct
    bids: Levels = ()
    asks: Levels = ()
    price: Decimal | None = None
    quantity: Decimal | None = None
    side: str | None = None
    mark_price: Decimal | None = None
    open_interest: Decimal | None = None
    funding_rate: Decimal | None = None
    next_funding_ts: int | None = None
    reason: str | None = None

    @property
    def observed_ns(self) -> int:
        return self.event.first_available_ts.integer

    @property
    def instrument_id(self) -> str:
        return self.event.instrument_id

    @property
    def kind(self) -> str:
        return str(self.event.kind)


def _product(event: Event) -> Web3VenueProduct:
    key = event.source, event.product
    if key not in _PRODUCTS:
        raise ValueError("unsupported F3 product")
    product, channels = _PRODUCTS[key]
    context = event.product == "usdt-perp-context"
    if (
        event.venue != event.source.upper()
        or event.asset_kind != product.market_key[1]
        or event.channel not in channels
        or (
            event.kind not in ("gap", "reset", "status", "heartbeat")
            and event.kind not in channels[event.channel]
        )
        or (event.schema_version == "2.0")
        != (context or event.kind == "perpetual_context")
    ):
        raise ValueError("inconsistent F3 product, channel or event")
    return product


class _Book:
    def __init__(self, snapshot: Snapshot):
        self.bids = {v.price.decimal: v.quantity.decimal for v in snapshot.bids}
        self.asks = {v.price.decimal: v.quantity.decimal for v in snapshot.asks}

    def apply(self, delta: Delta) -> None:
        for update in delta.updates:
            side = self.bids if update.side == BookSide.BID else self.asks
            price, size = update.price.decimal, update.quantity.decimal
            # Reinsert to retain the latest wire scale even for an equal Decimal key.
            side.pop(price, None)
            if size:
                side[price] = size

    def frame(self, event: Event, product: Web3VenueProduct) -> F3Frame:
        return F3Frame(
            event,
            product,
            tuple(sorted(self.bids.items(), reverse=True)),
            tuple(sorted(self.asks.items())),
        )


def merge_f3_events(*streams: Iterable[Event]) -> Iterator[F3Frame]:
    """Merge authorized, individually ordered inputs, preserving ties in input order.

    Each producer has validated its native bridge before publishing a snapshot.
    A clock regression or an undeclared sequence hole invalidates the replay.
    """
    previous: dict[StreamKey, Event] = {}
    books: dict[StreamKey, _Book] = {}
    clock = 0
    for event in merge(*streams, key=lambda e: e.first_available_ts.integer):
        product = _product(event)
        if event.first_available_ts.integer < clock:
            raise ValueError("F3 first_available_ts regressed")
        clock = event.first_available_ts.integer
        key = event.stream_key
        event.validate_successor(previous.get(key))
        previous[key] = event
        payload = event.payload
        if isinstance(payload, Snapshot):
            books[key] = _Book(payload)
            yield books[key].frame(event, product)
        elif isinstance(payload, Delta):
            if key not in books:
                raise ValueError("F3 depth requires a bridged snapshot")
            books[key].apply(payload)
            yield books[key].frame(event, product)
        elif isinstance(payload, Trade):
            yield F3Frame(
                event,
                product,
                price=payload.price.decimal,
                quantity=payload.quantity.decimal,
                side=payload.side,
            )
        elif isinstance(payload, PerpetualContext):
            yield F3Frame(
                event,
                product,
                mark_price=payload.mark_price.decimal,
                open_interest=payload.open_interest.decimal,
                funding_rate=payload.funding_rate.decimal,
            )
        elif isinstance(payload, FundingRate):
            next_ts = payload.next_funding_ts
            yield F3Frame(
                event,
                product,
                funding_rate=payload.rate.decimal,
                next_funding_ts=None if next_ts is None else next_ts.integer,
            )
        elif isinstance(payload, OpenInterest):
            yield F3Frame(event, product, open_interest=payload.quantity.decimal)
        elif isinstance(payload, (Reset, Gap)):
            books.pop(key, None)
            yield F3Frame(event, product, reason=payload.reason)
        elif isinstance(payload, Status):
            if payload.state != "connected":
                books.pop(key, None)
            yield F3Frame(event, product, reason=payload.state)
        elif isinstance(payload, Heartbeat):
            yield F3Frame(event, product)
        else:
            raise ValueError("unsupported F3 payload")


def _policy_fields(pairs):
    policy = dict(pairs)
    if len(policy) != len(pairs):
        raise ValueError("duplicate F3 policy field")
    return policy


def _projected_events(root: int, key: Product) -> Iterator[Event]:
    # Use the same no-follow directory handles and record verification as F3.
    # A latest-event query would retroactively substitute later revisions.
    import pyarrow.parquet as pq
    from . import market_projector as projection

    state, catalog = projection._product_paths(Path(), *key)
    with (
        projection._projection_directory(
            Path("finance-state", "market-wal", *key), parent=root, create=False
        ) as wal,
        projection._regular_file(wal, "access.json") as file,
    ):
        policy = json.load(file, object_pairs_hook=_policy_fields)
    if (
        not isinstance(policy, dict)
        or (policy.get("source"), policy.get("product")) != key
        or policy.get("record_local") is not True
        or policy.get("derive_non_display") is not True
    ):
        raise PermissionError("F3 non-display access denied")

    with (
        projection._read_index(root, state) as db,
        projection._read_directory(catalog, root) as directory,
    ):
        if db is None or directory is None:
            raise projection.ProjectionError("missing F3 projection")
        # Freeze the committed ranges, then release the read transaction while
        # replaying the immutable files. Duplicate-only WAL batches have no file.
        with db:
            checkpoint = db.execute(
                "SELECT projected_through FROM checkpoint WHERE singleton=1"
            ).fetchone()
            if checkpoint is None:
                raise projection.ProjectionError("missing F3 checkpoint")
            through = projection._index_u64(checkpoint[0])
            ranges = list(
                db.execute(
                    "SELECT first_position, last_position, row_count FROM partitions ORDER BY first_position"
                )
            )
        previous = 0
        for bounds in ranges:
            start, end = projection._partition_bounds(bounds, through)
            if start <= previous:
                raise projection.ProjectionError("overlapping F3 partitions")
            path = projection._partition_path(catalog, start, end)
            with (
                projection._regular_file(directory, path.name) as file,
                pq.ParquetFile(file, pre_buffer=False) as reader,
            ):
                if (
                    not reader.schema_arrow.equals(
                        projection._PARQUET_SCHEMA, check_metadata=True
                    )
                    or reader.metadata.num_rows != bounds[2]
                ):
                    raise projection.ProjectionError(
                        "invalid F3 partition schema or row count"
                    )
                previous = start - 1
                for batch in reader.iter_batches(batch_size=256, use_threads=False):
                    for row in batch.to_pylist():
                        position = row["wal_position"]
                        if position is None or not previous < position <= end:
                            raise projection.ProjectionError("invalid F3 WAL position")
                        event = projection._verified_record(db, key, row).event
                        if event.license != policy.get("license"):
                            raise PermissionError("F3 license mismatch")
                        previous = position
                        yield event
            previous = end


def load_f3_archive(data_root: Path, products: Iterable[Product]) -> Iterator[F3Frame]:
    """Read only explicitly selected, committed and non-display licensed products."""
    from . import market_projector as projection

    keys = tuple(products)
    if not keys or len(set(keys)) != len(keys) or set(keys) - _PRODUCTS.keys():
        raise ValueError("invalid F3 product selection")
    with projection._projection_directory(data_root, create=False) as root:
        yield from merge_f3_events(*(_projected_events(root, key) for key in keys))


def to_nautilus(frame: F3Frame, instrument_id=None) -> tuple:
    """Native data for one slot. Keep the F3 frame for OI, control and provenance."""
    data = import_module("nautilus_trader.model.data")
    enums = import_module("nautilus_trader.model.enums")
    identifiers = import_module("nautilus_trader.model.identifiers")
    objects = import_module("nautilus_trader.model.objects")
    if not objects.HIGH_PRECISION:
        raise ValueError("Web3 replay requires HIGH_PRECISION")
    if instrument_id is None:
        instrument_id = identifiers.InstrumentId.from_str(frame.instrument_id)
    event = frame.event
    payload = event.payload
    observed = frame.observed_ns
    timestamp = observed if event.exchange_ts is None else event.exchange_ts.integer

    def order(side, level):
        return data.BookOrder(
            side,
            objects.Price.from_str(str(level.price)),
            objects.Quantity.from_str(str(level.quantity)),
            0,
        )

    with localcontext(prec=64):
        if isinstance(payload, Trade):
            side = {
                "buy": enums.AggressorSide.BUYER,
                "sell": enums.AggressorSide.SELLER,
                "unknown": enums.AggressorSide.NO_AGGRESSOR,
            }[payload.side]
            return (
                data.TradeTick(
                    instrument_id,
                    objects.Price.from_str(str(payload.price)),
                    objects.Quantity.from_str(str(payload.quantity)),
                    side,
                    identifiers.TradeId(
                        event.native_id or f"{event.epoch}:{event.seq}"
                    ),
                    timestamp,
                    observed,
                ),
            )
        if isinstance(payload, (FundingRate, PerpetualContext)):
            funding = data.FundingRateUpdate(
                instrument_id,
                frame.funding_rate,
                timestamp,
                observed,
                interval=60 if isinstance(payload, PerpetualContext) else None,
                next_funding_ns=frame.next_funding_ts,
            )
            if isinstance(payload, PerpetualContext):
                mark = data.MarkPriceUpdate(
                    instrument_id,
                    objects.Price.from_str(str(payload.mark_price)),
                    timestamp,
                    observed,
                )
                return mark, funding
            return (funding,)
        if (
            event.channel not in ("book", "depth")
            or isinstance(payload, Heartbeat)
            or (isinstance(payload, Status) and payload.state == "connected")
        ):
            return ()
        # A book gap/reset must also clear the matching engine's prior L2 state.
        actions = enums.BookAction
        sides = enums.OrderSide
        updates = []
        if isinstance(payload, Delta):
            for item in payload.updates:
                side = sides.BUY if item.side == BookSide.BID else sides.SELL
                action = actions.UPDATE if item.quantity.decimal else actions.DELETE
                updates.append((action, order(side, item)))
        else:
            updates.append((actions.CLEAR, None))
            if isinstance(payload, Snapshot):
                for side, levels in (
                    (sides.BUY, payload.bids),
                    (sides.SELL, payload.asks),
                ):
                    updates.extend(
                        (actions.ADD, order(side, level)) for level in levels
                    )
        deltas = []
        for index, (action, resting) in enumerate(updates):
            flags = (
                enums.RecordFlag.F_SNAPSHOT.value
                if isinstance(payload, Snapshot)
                else 0
            )
            if index == len(updates) - 1:
                flags |= enums.RecordFlag.F_LAST.value
            deltas.append(
                data.OrderBookDelta(
                    instrument_id,
                    action,
                    resting,
                    flags,
                    event.seq.integer,
                    timestamp,
                    observed,
                )
            )
        return (data.OrderBookDeltas(instrument_id, deltas),)
