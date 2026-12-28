"""Pair two realized synthetic paths. Differences are arithmetic, never causal estimates."""

from dataclasses import dataclass
from datetime import date
from decimal import Decimal as D, localcontext

from ..core.research_decimal import EXACT_RESEARCH_CONTEXT, RESEARCH_CONTEXT
from .attribution_ledger import Execution, UNKNOWN
from .paired_replay import Selection, Variant

ZERO = D(0)


@dataclass(frozen=True)
class Change:
    day: date
    key: str | None
    stage: str
    left: object
    right: object


@dataclass(frozen=True)
class Uncertain:
    side: str
    day: date
    status: str
    reason: str | None


@dataclass(frozen=True)
class Component:
    key: str
    day: date
    bucket: str
    quantity: D | None
    unit: D | None
    delta: D


@dataclass(frozen=True)
class Breakdown:
    items: tuple[Component, ...]
    quantity: D
    unit: D
    left_only: D
    right_only: D
    equity: D
    incomparable: D
    total: D


@dataclass(frozen=True)
class Comparison:
    left: Variant
    right: Variant
    common: tuple[date, ...]
    missing_left: tuple[date, ...]
    missing_right: tuple[date, ...]
    known_days: tuple[date, ...]
    uncertain: tuple[Uncertain, ...]
    changes: tuple[Change, ...]
    settled_pairs: tuple[Component, ...]
    breakdown: Breakdown | None
    schema: str = "paired-replay-difference.v1"
    purpose: str = "post_hoc_only"

    @property
    def calendar(self):
        return tuple(s.day for s in self.left.strategy.base.calendar)

    @property
    def blocked_days(self):
        return tuple(
            dict.fromkeys(x.day for x in self.uncertain if x.status == "blocked")
        )

    @property
    def first(self):
        return self.changes[0] if self.changes else None


def _delta(
    a: Execution | None, b: Execution | None, sa: Selection | None, sb: Selection | None
) -> Component:
    source = a or b
    assert source is not None
    an = a.net if a else ZERO
    bn = b.net if b else ZERO
    if an is None or bn is None:
        raise ValueError("unsettled entry")
    net = bn - an
    quantity = unit = None
    if source.leg == "equity":
        bucket = "equity"
    elif a is None:
        bucket = "right_only"
    elif b is None:
        bucket = "left_only"
    elif sa is None or sb is None or sa.contract_id != sb.contract_id:
        bucket = "incomparable"
    else:
        bucket = "matched"
        # Split net dollars once, symmetrically. Keep any sub-1e-8 residual in the unit leg.
        with localcontext(RESEARCH_CONTEXT) as ctx:
            ctx.prec = 80
            quantity = (
                (b.bought - a.bought) * (an / a.bought + bn / b.bought) / 2
            ).quantize(D("1e-8"))
        unit = net - quantity
    return Component(source.key, source.day, bucket, quantity, unit, net)


def _sum(items: tuple[Component, ...], left: D, right: D):
    def group(bucket):
        return sum((c.delta for c in items if c.bucket == bucket), ZERO)

    sums = (
        sum((c.quantity for c in items if c.quantity is not None), ZERO),
        sum((c.unit for c in items if c.unit is not None), ZERO),
        group("left_only"),
        group("right_only"),
        group("equity"),
        group("incomparable"),
    )
    if sum(sums, ZERO) != right - left:
        raise ValueError("cash paths do not reconcile")
    return Breakdown(items, *sums, right - left)


def _steps(
    day: date,
    key: str,
    a: Execution | None,
    b: Execution | None,
    sa: Selection | None,
    sb: Selection | None,
):
    changes = []

    def note(stage, x, y):
        if x != y:
            changes.append(Change(day, key, stage, x, y))

    if sa and sb:
        if sa.signal is None or sb.signal is None:
            return changes
        note("decision", sa.signal, sb.signal)
        if sa.signal != sb.signal or not sa.signal:
            return changes
        if not (sa.contract_id and sb.contract_id):
            return changes
        note("selection", sa.contract_id, sb.contract_id)
        if sa.eligible is None or sb.eligible is None:
            return changes
        note(
            "screen",
            (sa.eligible, sa.reason if not sa.eligible else None),
            (sb.eligible, sb.reason if not sb.eligible else None),
        )
        if not sa.eligible or not sb.eligible or sa.unknown or sb.unknown:
            return changes
        note("limit", sa.limit, sb.limit)
    if a is None or b is None:
        if a or b:
            note("position", a.requested if a else None, b.requested if b else None)
        return changes

    note("position", (a.opening_cash, a.requested), (b.opening_cash, b.requested))
    if a.arrivals and b.arrivals:
        x, y = a.arrivals[0], b.arrivals[0]
        note("arrival", x.ns, y.ns)
        if x.reason in UNKNOWN or y.reason in UNKNOWN:
            return changes
        note("arrival", (x.price, x.capacity), (y.price, y.capacity))
    note("fill", (a.bought, a.entry_px), (b.bought, b.entry_px))
    if a.arrivals and b.arrivals:
        note("entry_cost", a.arrivals[0].fee, b.arrivals[0].fee)
        note(
            "valuation",
            a.arrivals[0].account.liquidation_equity,
            b.arrivals[0].account.liquidation_equity,
        )
    if len(a.arrivals) > 1 and len(b.arrivals) > 1:
        x, y = a.arrivals[-1], b.arrivals[-1]
        note("exit", x.ns, y.ns)
        if x.reason in UNKNOWN or y.reason in UNKNOWN:
            return changes
    note(
        "exit",
        (a.sold, a.exit_px, a.issue, a.fees),
        (b.sold, b.exit_px, b.issue, b.fees),
    )
    note("position", (a.remaining, a.cash), (b.remaining, b.cash))
    return changes


def compare(left: Variant, right: Variant) -> Comparison:
    """Compare one direct substitution in either direction, on its complete original calendar."""
    if (
        left.strategy.base.identity != right.strategy.base.identity
        or left.strategy.model_sha256 != right.strategy.model_sha256
        or not (
            left.identity == right.parent_sha256 or right.identity == left.parent_sha256
        )
    ):
        raise ValueError("need a baseline and one directly related variant")
    ca = {s.key: s for s in left.choices}
    cb = {s.key: s for s in right.choices}
    if set(ca) != set(cb):
        raise ValueError("decision keys differ")
    ta = {e.key: e for e in left.path.trades}
    tb = {e.key: e for e in right.path.trades}
    keys = {}
    for d in left.strategy.base.days:
        keys[d.day] = [(e.entry_ns, e.key) for e in d.entries]
    for s in ca.values():
        keys[s.day].append((s.time_ns, s.key))
    changes = []
    incomplete = []
    supplied = {d.day for d in left.strategy.base.days if not d.gap}
    absent = {s.day for s in left.strategy.base.calendar} - supplied
    missing_a = absent | {s.day for s in ca.values() if s.unknown}
    missing_b = absent | {s.day for s in cb.values() if s.unknown}
    common = []
    known = []
    items = []
    matched = []
    with localcontext(EXACT_RESEARCH_CONTEXT):
        for ac, bc in zip(left.path.closes, right.path.closes, strict=True):
            day = ac.day
            if day != bc.day:
                raise ValueError("sessions differ")
            for side, c, missing in (("left", ac, missing_a), ("right", bc, missing_b)):
                if c.status == "gap":
                    missing.add(day)
                if c.status in {"gap", "unresolved", "blocked"}:
                    incomplete.append(Uncertain(side, day, c.status, c.reason))
            if ac.status == "blocked" or bc.status == "blocked":
                continue
            if day not in missing_a and day not in missing_b:
                common.append(day)
                if ac.status != "unresolved" and bc.status != "unresolved":
                    known.append(day)
            for _, key in sorted(keys.get(day, ())):
                a, b = ta.get(key), tb.get(key)
                sa, sb = ca.get(key), cb.get(key)
                if a and b and a.net is not None and b.net is not None:
                    matched.append(_delta(a, b, sa, sb))
                if ac.status == "gap" or bc.status == "gap":
                    if (a and b) or (sa and sb and (sa.unknown or sb.unknown)):
                        changes.extend(_steps(day, key, a, b, sa, sb))
                    continue
                changes.extend(_steps(day, key, a, b, sa, sb))
                if (a and a.remaining) or (b and b.remaining):
                    break
                filled_a = a if a and a.bought else None
                filled_b = b if b and b.bought else None
                if filled_a or filled_b:
                    items.append(_delta(filled_a, filled_b, sa, sb))
            if ac.status != "gap" and bc.status != "gap":
                av = (
                    ac.status,
                    ac.cash,
                    ac.remaining,
                    ac.peak,
                    ac.drawdown_lower_bound,
                )
                bv = (
                    bc.status,
                    bc.cash,
                    bc.remaining,
                    bc.peak,
                    bc.drawdown_lower_bound,
                )
                if av != bv:
                    changes.append(Change(day, None, "close", av, bv))
        pnl_a, pnl_b = left.path.net, right.path.net
        breakdown = (
            None if pnl_a is None or pnl_b is None else _sum(tuple(items), pnl_a, pnl_b)
        )
    return Comparison(
        left,
        right,
        tuple(common),
        tuple(sorted(missing_a)),
        tuple(sorted(missing_b)),
        tuple(known),
        tuple(incomplete),
        tuple(changes),
        tuple(matched),
        breakdown,
    )
