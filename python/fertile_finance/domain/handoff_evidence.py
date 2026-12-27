"""Typed, private inputs to a finite offline handoff. No strategy code is loaded."""

from dataclasses import asdict, dataclass
from datetime import date
from decimal import Decimal as D, localcontext
from itertools import pairwise

from ..core.epoch import unix_nanos
from ..core.object_ref import ObjectRef, check_object_id
from ..core.option_contract import OptionContract
from ..core.option_timeline import QuoteTimeline
from ..core.research_dataset import visible_ts_ns
from ..core.research_decimal import EXACT_RESEARCH_CONTEXT
from ..core.research_plan import check_digest, digest, encode
from .attribution_ledger import Path, Sizing
from .option_replay import Assumptions, ReplaySession, _money, _wire

SCHEMA = "research-handoff.v1"
ALTERNATIVES = {"replacement_data", "replacement_strategy", "stress_quantity"}


@dataclass(frozen=True)
class Case:
    key: str
    contract: OptionContract
    side: str
    entry_ns: int
    exit_ns: int
    quotes: ObjectRef
    sizing: Sizing | None = None
    terms: Assumptions | None = None
    buy_limit: D | None = None
    sell_limit: D | None = None
    quantity_source: str = "original"

    def __post_init__(self):
        check_object_id(self.key)
        if self.side not in ("buy", "sell") or self.quotes.kind != "dataset_options":
            raise ValueError("invalid case instrument or direction")
        unix_nanos(self.entry_ns)
        unix_nanos(self.exit_ns)
        if self.sizing is not None and not isinstance(self.sizing, Sizing):
            raise ValueError("invalid quantity rule")
        for limit in (self.buy_limit, self.sell_limit):
            if limit is not None:
                _money(limit, True)
        if self.quantity_source not in ("original", "stress"):
            raise ValueError("invalid quantity provenance")


@dataclass(frozen=True)
class Record:
    day: date
    decision_ns: int
    case: Case | None = None
    no_trade: str | None = None
    features: ObjectRef | None = None
    prediction_sha256: str | None = None
    close_sha256: str | None = None

    def __post_init__(self):
        unix_nanos(self.decision_ns)
        if self.no_trade is not None:
            check_object_id(self.no_trade)
        for value in (self.prediction_sha256, self.close_sha256):
            if value is not None:
                check_digest(value)
        if self.features is not None and self.features.kind != "factor_panel":
            raise ValueError("expected an immutable feature panel")


@dataclass(frozen=True)
class Handoff:
    calendar: tuple[ReplaySession, ...]
    scope: str
    records: tuple[Record, ...]
    cash: D | None = None
    stop_drawdown: D | None = None
    model: ObjectRef | None = None
    mode: str = "locked_plan"
    parent_sha256: str | None = None

    def __post_init__(self):
        if (
            not self.calendar
            or not isinstance(self.calendar, tuple)
            or not isinstance(self.records, tuple)
            or any(a.day >= b.day for a, b in pairwise(self.calendar))
        ):
            raise ValueError("ordered exchange calendar required")
        if self.scope not in ("complete", "selected_cases", "summary_only"):
            raise ValueError("missing sample scope")
        if self.mode not in {"locked_plan", "regenerate_signal", *ALTERNATIVES}:
            raise ValueError("invalid comparison mode")
        if self.mode in ALTERNATIVES and self.parent_sha256 is None:
            raise ValueError("a replacement must identify the original plan")
        if self.parent_sha256 is not None:
            check_digest(self.parent_sha256)
        if self.model is not None and self.model.kind != "model_artifact":
            raise ValueError("expected an immutable model")
        for value in (self.cash, self.stop_drawdown):
            if value is not None:
                _money(value, True)

    def canonical(self) -> bytes:
        return encode(_wire([SCHEMA, asdict(self)]))


@dataclass(frozen=True)
class Features:
    """One exact development observation with an independently bound source object."""

    source: ObjectRef
    event_ns: int
    public_ns: int
    recorded_ns: int
    clock: str
    value: D

    def __post_init__(self):
        if self.source.kind not in ("dataset_bars", "dataset_options", "factor_panel"):
            raise ValueError("unsupported feature source")
        if not isinstance(self.value, D) or not self.value.is_finite():
            raise ValueError("expected a finite feature")
        if unix_nanos(self.event_ns) > unix_nanos(self.public_ns):
            raise ValueError("feature precedes event")
        visible_ts_ns(self.public_ns, self.recorded_ns, self.clock)


@dataclass(frozen=True)
class Threshold:
    """One fixed development model. Re-evaluate the direction without fitting or importing code."""

    training: ObjectRef
    train_end_ns: int
    frozen_ns: int
    parameter_version: str
    threshold: D

    def __post_init__(self):
        if self.training.kind not in ("dataset_bars", "factor_panel"):
            raise ValueError("missing training input")
        if unix_nanos(self.train_end_ns) > unix_nanos(self.frozen_ns):
            raise ValueError("training beyond model freeze")
        check_object_id(self.parameter_version)
        if not isinstance(self.threshold, D) or not self.threshold.is_finite():
            raise ValueError("invalid model parameter")


def content(item: object) -> bytes:
    """Canonical representation within the local, authorized store. Never an export."""
    if isinstance(item, bytes):
        return item
    if isinstance(item, Handoff):
        return item.canonical()
    if isinstance(item, QuoteTimeline):
        rebuilt = QuoteTimeline(
            item.contract_id,
            item.spans,
            clock=item.clock,
            allow_unevaluated=item.allow_unevaluated,
        )
        return encode(["nbbo.timeline.v1", rebuilt.fingerprint])
    if isinstance(item, (Features, Threshold)):
        return encode(_wire([SCHEMA, type(item).__name__, asdict(item)]))
    raise ValueError("unsupported private evidence")


def prediction(
    record: Record, model_ref: ObjectRef, model: Threshold, features: Features
) -> tuple[str, str]:
    if not record.features or digest(content(features)) != record.features.hex_digest:
        raise ValueError("unbound prediction features")
    if digest(content(model)) != model_ref.hex_digest:
        raise ValueError("unbound model version")
    with localcontext(EXACT_RESEARCH_CONTEXT):
        margin = features.value - model.threshold
    direction = "buy" if margin >= 0 else "no_trade"
    return direction, digest(
        encode(
            _wire(
                [
                    "threshold.direction.v1",
                    record.day,
                    record.decision_ns,
                    asdict(model_ref),
                    asdict(record.features),
                    margin,
                    direction,
                ]
            )
        )
    )


def closes(path: Path) -> dict[date, str]:
    """Bind the unrounded end state, unresolved position and fill audit per session."""
    grouped: dict[date, list] = {}
    for t in path.trades:
        grouped.setdefault(t.day, []).append(
            [
                t.key,
                t.leg,
                t.opening_cash,
                t.requested,
                t.bought,
                t.sold,
                t.entry_px,
                t.exit_px,
                t.fees,
                t.remaining,
                t.cash,
                t.issue,
                t.replay_sha256,
            ]
        )
    return {
        c.day: digest(
            encode(
                _wire(
                    [
                        "handoff.close.v1",
                        path.capital,
                        asdict(c),
                        grouped.get(c.day, []),
                    ]
                )
            )
        )
        for c in path.closes
    }
