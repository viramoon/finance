"""Purpose-bound, versioned cash replay variants for post-hoc source comparisons."""

from dataclasses import asdict, dataclass, replace
from datetime import date
from decimal import Decimal as D, ROUND_HALF_UP

from ..core.epoch import unix_nanos
from ..core.object_ref import ObjectRef, check_object_id
from ..core.option_contract import OptionContract
from ..core.option_timeline import QuoteTimeline
from ..core.research_dataset import visible_ts_ns
from ..core.research_plan import check_digest, digest, encode
from .attribution_ledger import (
    Day,
    Entry,
    Equity,
    LockedQuantity,
    Option,
    Path,
    Sizing,
    Study,
    run,
)
from .option_replay import Assumptions, ReplaySession, _money, _wire

SCHEMA = "paired-replay.v3"


class NotVisible(ValueError):
    """The input is bound but not observable at the decision cutoff."""


@dataclass(frozen=True)
class Source:
    product: str
    snapshot: ObjectRef
    clock: str
    time_basis: str
    adjustment: str
    unit: str

    def __post_init__(self):
        check_object_id(self.product)
        check_object_id(self.adjustment)
        if self.snapshot.kind not in ("dataset_bars", "dataset_options"):
            raise ValueError("unrecognized market input")
        if self.time_basis not in ("bar_close", "quotation", "release"):
            raise ValueError("expected an explicit time basis")
        if self.unit not in ("usd_per_share", "contracts"):
            raise ValueError("unknown unit")
        visible_ts_ns(0, 0, self.clock)


@dataclass(frozen=True)
class Point:
    source: Source
    field: str
    instrument: str
    value: D
    event_ns: int
    public_ns: int
    recorded_ns: int

    def __post_init__(self):
        if (
            self.field not in ("close", "ask", "bid", "mid", "spread")
            or not self.instrument
        ):
            raise ValueError("unknown decision input")
        _money(self.value, self.field != "spread")
        if unix_nanos(self.event_ns) > unix_nanos(self.public_ns):
            raise ValueError("input available before observation")
        unix_nanos(self.recorded_ns)
        if self.source.unit != "usd_per_share":
            raise ValueError("not a dollar price")

    def read(self, as_of):
        if visible_ts_ns(self.public_ns, self.recorded_ns, self.source.clock) > as_of:
            raise NotVisible("decision input not yet available")
        return self.value


@dataclass(frozen=True)
class Tape:
    """Independent NBBO and explicit valuation policy. A midpoint can never be a fill."""

    terms: Assumptions
    quotes: QuoteTimeline
    execution: Source
    valuation: Source
    valuation_rule: str = "liquidation_bid"

    def __post_init__(self):
        if (
            self.terms.contract.contract_id != self.quotes.contract_id
            or self.terms.initial_quantity
            or self.execution.snapshot.kind != "dataset_options"
            or self.execution.time_basis != "quotation"
            or self.execution.adjustment != "unadjusted"
            or self.execution.unit != "usd_per_share"
            or self.execution.clock != self.quotes.clock
            or self.valuation != self.execution
            or self.valuation_rule != "liquidation_bid"
        ):
            raise ValueError("unsupported contract, venue or mark basis")

    def identity(self):
        return [
            asdict(self.execution),
            asdict(self.valuation),
            self.valuation_rule,
            asdict(self.terms),
            self.quotes.fingerprint,
        ]


@dataclass(frozen=True)
class Listing:
    contract: OptionContract
    listed: bool
    listed_ns: int
    screen: Point
    limit: Point
    tape: Tape

    def __post_init__(self):
        if type(self.listed) is not bool or self.contract != self.tape.terms.contract:
            raise ValueError("mismatched execution contract")
        unix_nanos(self.listed_ns)
        for ref in (self.screen, self.limit):
            if (
                ref.instrument != self.contract.contract_id
                or ref.source.snapshot.kind != "dataset_options"
                or ref.source.time_basis != "quotation"
                or ref.source.adjustment != "unadjusted"
            ):
                raise ValueError("wrong reference instrument")
        if self.screen.field != "spread" or self.limit.field not in (
            "ask",
            "bid",
            "mid",
        ):
            raise ValueError("unexpected reference fields")

    def identity(self):
        return [
            self.contract.contract_id,
            self.listed,
            self.listed_ns,
            asdict(self.screen),
            asdict(self.limit),
            self.tape.identity(),
        ]


@dataclass(frozen=True)
class Decision:
    session: ReplaySession
    key: str
    entry_ns: int
    exit_ns: int
    size: Sizing
    signal: Point
    selection: Point
    threshold: D
    max_spread: D
    sell_limit: D
    expiry: date
    right: str
    chain: tuple[Listing, ...]

    def __post_init__(self):
        check_object_id(self.key)
        if (
            not self.session.opens
            <= unix_nanos(self.entry_ns)
            < unix_nanos(self.exit_ns)
            <= self.session.closes
        ):
            raise ValueError("outside decision session")
        for p in (self.signal, self.selection):
            if (
                p.source.snapshot.kind != "dataset_bars"
                or p.field != "close"
                or p.source.time_basis != "bar_close"
            ):
                raise ValueError("expected stamped completed underlying bar")
        if self.signal.source.adjustment not in (
            "unadjusted",
            "point_in_time_split",
            "point_in_time_total_return",
        ):
            raise ValueError("signal requires an as-traded or point-in-time price")
        if self.selection.source.adjustment != "unadjusted":
            raise ValueError("strike selection needs an as-traded underlying")
        if self.signal.instrument != self.selection.instrument:
            raise ValueError("different decision underlyings")
        if self.right not in ("C", "P") or self.expiry < self.session.day:
            raise ValueError("expired or invalid option")
        for price in (self.threshold, self.sell_limit):
            _money(price, True)
        _money(self.max_spread)
        if not isinstance(self.chain, tuple) or len(
            {l.contract for l in self.chain}
        ) != len(self.chain):
            raise ValueError("duplicate or mutable chain")
        for listing in self.chain:
            c = listing.contract
            if (c.expiry, c.right, c.underlying) != (
                self.expiry,
                self.right,
                self.signal.instrument,
            ):
                raise ValueError("inconsistent chain")

    def identity(self):
        return [
            asdict(self.session),
            self.key,
            self.entry_ns,
            self.exit_ns,
            asdict(self.size),
            asdict(self.signal),
            asdict(self.selection),
            self.threshold,
            self.max_spread,
            self.sell_limit,
            self.expiry,
            self.right,
            [
                l.identity()
                for l in sorted(self.chain, key=lambda l: l.contract.contract_id)
            ],
        ]


@dataclass(frozen=True)
class Strategy:
    """One deterministic threshold and nearest-dollar selection per option decision."""

    model_sha256: str
    base: Study
    decisions: tuple[Decision, ...]
    equity_source: Source | None = None

    def __post_init__(self):
        check_digest(self.model_sha256)
        if not isinstance(self.decisions, tuple):
            raise ValueError("mutable decisions")
        dates = {s.day: s for s in self.base.calendar}
        keys = set()
        days = {d.day: d for d in self.base.days}
        for day in self.base.days:
            for entry in day.entries:
                if (
                    self.equity_source is None
                    or self.equity_source.snapshot.kind != "dataset_bars"
                ):
                    raise ValueError("expected an explicit ETF evidence source")
                if not isinstance(entry.leg, Equity):
                    raise ValueError("base contains an option")
                keys.add(entry.key)
        for d in self.decisions:
            if (
                d.key in keys
                or dates.get(d.session.day) != d.session
                or d.session.day not in days
                or days[d.session.day].gap
            ):
                raise ValueError("duplicate entry or undecidable base day")
            keys.add(d.key)

    @property
    def identity(self):
        return digest(
            encode(
                _wire(
                    [
                        SCHEMA,
                        self.model_sha256,
                        self.base.identity,
                        asdict(self.equity_source) if self.equity_source else None,
                        [
                            d.identity()
                            for d in sorted(self.decisions, key=lambda d: d.key)
                        ],
                    ]
                )
            )
        )


@dataclass(frozen=True)
class Selection:
    day: date
    key: str
    time_ns: int
    signal: bool | None
    contract_id: str | None = None
    eligible: bool | None = None
    limit: D | None = None
    reason: str | None = None
    unknown: bool = False


@dataclass(frozen=True)
class Variant:
    mode: str
    strategy: Strategy
    path: Path
    choices: tuple[Selection, ...]
    parent_sha256: str | None
    identity: str


def _choose(d: Decision):
    result = Selection(d.session.day, d.key, d.entry_ns, None)
    try:
        trigger = d.signal.read(d.entry_ns) >= d.threshold
    except NotVisible:
        return replace(result, reason="unavailable_signal", unknown=True), None
    result = replace(result, signal=trigger)
    if not trigger:
        return replace(result, reason="no_signal"), None
    try:
        target = d.selection.read(d.entry_ns).to_integral_value(rounding=ROUND_HALF_UP)
    except NotVisible:
        return replace(result, reason="unavailable_selection", unknown=True), None
    listing = next((x for x in d.chain if x.contract.strike == target), None)
    if listing is None or listing.listed_ns > d.entry_ns:
        return replace(result, reason="missing_listing", unknown=True), None
    result = replace(result, contract_id=listing.contract.contract_id)
    if not listing.listed:
        return replace(result, eligible=False, reason="unlisted"), None
    try:
        spread = listing.screen.read(d.entry_ns)
    except NotVisible:
        return replace(result, reason="unavailable_screen", unknown=True), None
    if spread > d.max_spread:
        return replace(result, eligible=False, reason="screen"), None
    try:
        limit = listing.limit.read(d.entry_ns)
    except NotVisible:
        return replace(result, reason="unavailable_limit", unknown=True), None
    return replace(result, eligible=True, limit=limit), listing.tape


def _simulate(spec: Strategy, mode: str, parent: Variant | None = None, freeze=False):
    selected = []
    current = {d.day: d for d in spec.base.days}
    original = {s.key: s for s in parent.choices} if parent else {}
    # An explicit zero preserves the budget decision. Only missing keys lack a plan.
    fixed = (
        {e.key: LockedQuantity(e.requested) for e in parent.path.trades}
        if parent
        else {}
    )
    unresolved = set()
    blocked_day = parent.path.blocked_on if parent else None
    if freeze:
        assert parent is not None
        # A stopped plan has known absences. A blocked plan has no evidence of later orders.
        if parent.path.blocked_on:
            for closed in parent.path.closes:
                if closed.status == "blocked":
                    current[closed.day] = Day(closed.day, gap="unknown_original_plan")
        for record in spec.base.days:
            if current[record.day].gap:
                continue
            if record.entries:
                frozen = tuple(
                    replace(e, sizing=fixed[e.key])
                    for e in record.entries
                    if e.key in fixed
                )
                if record.day == blocked_day and len(frozen) != len(record.entries):
                    unresolved.add(record.day)
                current[record.day] = (
                    Day(record.day, frozen)
                    if frozen
                    else Day(record.day, no_trade="no_original_order")
                )
    for d in sorted(spec.decisions, key=lambda d: (d.entry_ns, d.key)):
        s, tape = _choose(d)
        if freeze and s != original[d.key]:
            raise ValueError("locked plan changed selection or limits")
        selected.append(s)
        day = current[s.day]
        if s.unknown:
            current[s.day] = Day(s.day, gap=day.gap or s.reason)
            continue
        if not tape or day.gap:
            continue
        assert s.limit is not None
        sizing: Sizing | LockedQuantity = d.size
        if freeze:
            if d.key not in fixed:
                if s.day == blocked_day:
                    unresolved.add(s.day)
                selected[-1] = replace(s, reason="no_original_quantity")
                continue
            sizing = fixed[d.key]
        entry = Entry(
            d.key,
            d.entry_ns,
            d.exit_ns,
            sizing,
            Option(tape.terms, tape.quotes, s.limit, d.sell_limit),
        )
        current[s.day] = Day(
            s.day, tuple(sorted((*day.entries, entry), key=lambda e: e.entry_ns))
        )
    for day_key in unresolved:
        day = current[day_key]
        if not day.gap:
            current[day_key] = (
                replace(day, tail_gap="unknown_original_plan")
                if day.entries
                else Day(day_key, gap="unknown_original_plan")
            )
    parent_sha = parent.identity if parent else None
    run_id = digest(encode([SCHEMA, mode, spec.identity, parent_sha]))
    history = replace(
        spec.base,
        snapshot_sha256=run_id,
        days=tuple(current[k] for k in sorted(current)),
    )
    path = run(history)
    return Variant(mode, spec, path, tuple(selected), parent_sha, path.run_sha256)


def simulate(spec: Strategy):
    return _simulate(spec, "baseline")


def change_input(parent: Variant, field: str, changes: dict[str, Point]) -> Variant:
    """Substitute one decision role across a set of exact keys, then decide and re-size."""
    if field not in ("signal", "selection", "screen", "limit") or not changes:
        raise ValueError("replace exactly one decision role")
    if parent.mode != "baseline":
        raise ValueError("change one role on the baseline only")

    def substitute(previous: Point, replacement: Point):
        a, b = previous.source, replacement.source
        if (
            previous.instrument != replacement.instrument
            or previous.field != replacement.field
            or (a.unit, a.adjustment, a.time_basis, a.clock)
            != (b.unit, b.adjustment, b.time_basis, b.clock)
            or (
                a.time_basis == "bar_close"
                and previous.event_ns != replacement.event_ns
            )
        ):
            raise ValueError("incomparable decision evidence")
        return replacement

    used = set()
    decisions = []
    for d in parent.strategy.decisions:
        if field in ("signal", "selection"):
            if d.key in changes:
                d = replace(d, **{field: substitute(getattr(d, field), changes[d.key])})
                used.add(d.key)
        else:
            chain = []
            for l in d.chain:
                key = d.key + "/" + l.contract.contract_id
                if key in changes:
                    l = replace(
                        l, **{field: substitute(getattr(l, field), changes[key])}
                    )
                    used.add(key)
                chain.append(l)
            d = replace(d, chain=tuple(chain))
        decisions.append(d)
    if used != set(changes):
        raise ValueError("change is not bound to a decision or contract")
    return _simulate(
        replace(parent.strategy, decisions=tuple(decisions)), field, parent
    )


def change_execution(
    parent: Variant, changes: dict[str, Tape], *, lock_quantities: bool = True
) -> Variant:
    """Keep signal, strike, screen, entry limit and exit rule. Only replace exact tapes."""
    if parent.mode != "baseline" or not changes or type(lock_quantities) is not bool:
        raise ValueError("expected explicit execution changes")
    chosen = {s.key: s.contract_id for s in parent.choices if s.eligible}
    if not set(changes) <= set(chosen):
        raise ValueError("cannot change the tape for an unselected contract")
    decisions = []
    for d in parent.strategy.decisions:
        if d.key in changes:
            tape = changes[d.key]
            if tape.quotes.contract_id != chosen[d.key]:
                raise ValueError("cannot reselect a locked contract")
            original = next(
                l.tape for l in d.chain if l.contract.contract_id == chosen[d.key]
            )
            if (
                tape.execution.clock != original.execution.clock
                or tape.terms.product != original.terms.product
                or tape.terms.expiry_ns != original.terms.expiry_ns
            ):
                raise ValueError("change would alter the clock or contract terms")
            chain = tuple(
                replace(l, tape=tape) if l.contract.contract_id == chosen[d.key] else l
                for l in d.chain
            )
            d = replace(d, chain=chain)
        decisions.append(d)
    return _simulate(
        replace(parent.strategy, decisions=tuple(decisions)),
        "locked_plan" if lock_quantities else "execution_with_resizing",
        parent,
        lock_quantities,
    )
