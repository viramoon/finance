"""Sequential entry attribution for a frozen, cash-only study. No live execution."""

from dataclasses import asdict, dataclass, replace
from datetime import date
from decimal import Decimal as D, localcontext
from itertools import pairwise
import re

from ..core.object_ref import check_object_id
from ..core.option_timeline import QuoteTimeline
from ..core.research_decimal import EXACT_RESEARCH_CONTEXT
from ..core.research_plan import check_digest, check_int, digest, encode
from .option_replay import (
    Assumptions,
    Cost,
    Event,
    IOC,
    ReplaySession,
    _money,
    _wire,
    replay,
)

ZERO = D(0)
UNKNOWN = frozenset(
    {
        "coverage_gap",
        "unknown_prior",
        "unknown_size",
        "unknown_audit",
        "ambiguous_order",
        "previous_session",
        "quality_invalid",
        "quality_pending_review",
        "quality_unevaluated",
        "conflict",
        "unsealed",
        "correction",
        "missing_quote",
    }
)


@dataclass(frozen=True)
class Sizing:
    maximum: int
    fraction: D | None = None

    def __post_init__(self):
        check_int(self.maximum, low=1, high=10**9)
        if self.fraction is not None:
            _money(self.fraction, True)
            if self.fraction > 1:
                raise ValueError("unlevered cash only")

    def quantity(self, cash: D, per_unit: D, fees: Cost):
        """Size at the decision limit, never using a future fill price."""
        if self.fraction is None:
            return self.maximum
        with localcontext(EXACT_RESEARCH_CONTEXT):
            budget = cash * self.fraction
            lo, hi = 0, self.maximum
            while lo < hi:
                n = (lo + hi + 1) // 2
                if per_unit * n + fees.fee(n) <= budget:
                    lo = n
                else:
                    hi = n - 1
            return lo


@dataclass(frozen=True)
class LockedQuantity:
    """A known sizing outcome, including a budget rejection before submission."""

    requested: int

    def __post_init__(self):
        check_int(self.requested, low=0, high=10**9)

    def quantity(self, cash: D, per_unit: D, fees: Cost) -> int:
        return self.requested


@dataclass(frozen=True)
class Equity:
    """Explicit, previously simulated whole-share prices for the separate ETF leg."""

    instrument: str
    entry_price: D
    exit_price: D
    decision_limit: D
    fees: Cost
    evidence_sha256: str

    def __post_init__(self):
        if not re.fullmatch(r"[A-Z][A-Z0-9._-]{0,62}", self.instrument):
            raise ValueError("invalid ETF instrument")
        for v in (self.entry_price, self.exit_price, self.decision_limit):
            _money(v, True)
        check_digest(self.evidence_sha256)


@dataclass(frozen=True)
class Option:
    terms: Assumptions
    quotes: QuoteTimeline
    buy_limit: D
    sell_limit: D

    def __post_init__(self):
        if (
            self.terms.initial_quantity
            or self.quotes.contract_id != self.terms.contract.contract_id
        ):
            raise ValueError("expected flat exact-contract entry")
        _money(self.buy_limit, True)
        _money(self.sell_limit, True)


@dataclass(frozen=True)
class Entry:
    key: str
    entry_ns: int
    exit_ns: int
    sizing: Sizing | LockedQuantity
    leg: Equity | Option

    def __post_init__(self):
        check_object_id(self.key)
        delay = self.latency
        if (
            type(self.entry_ns) is not int
            or type(self.exit_ns) is not int
            or self.entry_ns + delay >= self.exit_ns
        ):
            raise ValueError("entry and exit overlap")

    @property
    def latency(self):
        return self.leg.terms.latency_ns if isinstance(self.leg, Option) else 0

    def identity(self):
        leg = self.leg
        binding = (
            [
                "option",
                asdict(leg.terms),
                leg.quotes.fingerprint,
                leg.buy_limit,
                leg.sell_limit,
            ]
            if isinstance(leg, Option)
            else ["equity", asdict(leg)]
        )
        return [self.key, self.entry_ns, self.exit_ns, asdict(self.sizing), binding]


@dataclass(frozen=True)
class Day:
    day: date
    entries: tuple[Entry, ...] = ()
    no_trade: str | None = None
    gap: str | None = None
    # Known entries may be followed by a decision with no sizing evidence.
    tail_gap: str | None = None

    def __post_init__(self):
        if (
            not isinstance(self.entries, tuple)
            or sum(bool(x) for x in (self.entries, self.no_trade, self.gap)) != 1
        ):
            raise ValueError("supply exactly one daily status")
        if self.tail_gap is not None and not self.entries:
            raise ValueError("a trailing gap requires known entries")
        for reason in (self.no_trade, self.gap, self.tail_gap):
            if reason is not None:
                check_object_id(reason)
        if any(a.exit_ns + a.latency >= b.entry_ns for a, b in pairwise(self.entries)):
            raise ValueError("only chronologically ordered non-overlapping entries")
        contracts = [
            e.leg.terms.contract.contract_id
            for e in self.entries
            if isinstance(e.leg, Option)
        ]
        if len(contracts) != len(set(contracts)):
            raise ValueError("cannot consume the same option book twice in one session")


@dataclass(frozen=True)
class Study:
    snapshot_sha256: str
    calendar: tuple[ReplaySession, ...]
    days: tuple[Day, ...]
    cash: D
    stop_drawdown: D | None = None

    def __post_init__(self):
        check_digest(self.snapshot_sha256)
        _money(self.cash, True)
        if self.stop_drawdown is not None:
            _money(self.stop_drawdown, True)
        if (
            not self.calendar
            or not isinstance(self.calendar, tuple)
            or not isinstance(self.days, tuple)
            or any(a.day >= b.day for a, b in pairwise(self.calendar))
        ):
            raise ValueError("expected complete ordered exchange calendar")
        sessions = {s.day: s for s in self.calendar}
        if len({d.day for d in self.days}) != len(self.days):
            raise ValueError("duplicate day")
        seen = set()
        for d in self.days:
            if d.day not in sessions:
                raise ValueError("evidence outside calendar")
            session = sessions[d.day]
            for e in d.entries:
                if (
                    e.key in seen
                    or not session.opens
                    <= e.entry_ns
                    < e.exit_ns + e.latency
                    <= session.closes
                ):
                    raise ValueError("duplicate key or entry outside trading session")
                seen.add(e.key)

    @property
    def identity(self):
        return digest(
            encode(
                _wire(
                    [
                        "cash-attribution.v1",
                        self.snapshot_sha256,
                        [asdict(s) for s in self.calendar],
                        self.cash,
                        self.stop_drawdown,
                        [
                            [
                                d.day,
                                d.gap,
                                d.no_trade,
                                [e.identity() for e in d.entries],
                                *([d.tail_gap] if d.tail_gap else []),
                            ]
                            for d in sorted(self.days, key=lambda d: d.day)
                        ],
                    ]
                )
            )
        )


@dataclass(frozen=True)
class Execution:
    key: str
    day: date
    leg: str
    requested: int
    bought: int
    sold: int
    entry_px: D | None
    exit_px: D | None
    fees: D
    opening_cash: D
    cash: D
    issue: str | None
    arrivals: tuple[Event, ...] = ()
    replay_sha256: str | None = None

    @property
    def remaining(self):
        return self.bought - self.sold

    @property
    def net(self) -> D | None:
        with localcontext(EXACT_RESEARCH_CONTEXT):
            return (
                self.cash - self.opening_cash
                if self.bought and not self.remaining
                else None
            )


@dataclass(frozen=True)
class Close:
    day: date
    status: str
    cash: D | None
    remaining: int | None
    peak: D
    drawdown_lower_bound: D
    reason: str | None = None


@dataclass(frozen=True)
class Path:
    run_sha256: str
    capital: D
    closes: tuple[Close, ...]
    trades: tuple[Execution, ...]
    blocked_on: date | None
    stopped_on: date | None
    maximum_drawdown: D | None
    round_trip_days: tuple[date, ...]

    @property
    def net(self) -> D | None:
        last = self.closes[-1]
        if self.blocked_on or last.remaining or last.cash is None:
            return None
        with localcontext(EXACT_RESEARCH_CONTEXT):
            return last.cash - self.capital

    @property
    def settled(self):
        return tuple(e.key for e in self.trades if e.net is not None)

    @property
    def unresolved(self):
        return tuple(e.key for e in self.trades if e.remaining)


class _Risk:
    def __init__(self, cash):
        self.peak = cash
        self.worst = ZERO
        self.incomplete = False

    def mark(self, value):
        if value is None:
            self.incomplete = True
        else:
            self.peak = max(self.peak, value)
            self.worst = max(self.worst, self.peak - value)


def _execute(session: ReplaySession, entry: Entry, cash: D, risk: _Risk):
    leg = entry.leg
    derivative = isinstance(leg, Option)
    kind = "option" if derivative else "equity"
    fees = leg.terms.fees if isinstance(leg, Option) else leg.fees
    unit = (
        leg.buy_limit * leg.terms.multiplier
        if isinstance(leg, Option)
        else leg.decision_limit
    )
    n = entry.sizing.quantity(cash, unit, fees)

    def reject(why):
        return Execution(
            entry.key, session.day, kind, n, 0, 0, None, None, ZERO, cash, cash, why
        )

    if not n:
        return reject("insufficient_budget")
    if isinstance(leg, Equity):
        if leg.entry_price > leg.decision_limit:
            return reject("limit")
        fee = fees.fee(n)
        if n * leg.entry_price + fee > cash:
            return reject("insufficient_cash")
        after = cash + n * (leg.exit_price - leg.entry_price) - 2 * fee
        if after < 0:
            raise ValueError("unsupported negative cash on ETF exit")
        risk.mark(cash - fee)
        risk.mark(after)
        return Execution(
            entry.key,
            session.day,
            kind,
            n,
            n,
            n,
            leg.entry_price,
            leg.exit_price,
            2 * fee,
            cash,
            after,
            None,
        )

    terms = replace(leg.terms, cash=cash)
    buy = IOC("entry", 0, entry.entry_ns, "buy", n, leg.buy_limit)
    prefix = replay(
        terms, leg.quotes, (session,), (buy,), through_ns=entry.entry_ns + entry.latency
    )
    first = prefix.outcomes()[0]
    run = prefix
    exit_px = None
    sold = 0
    issue = first.reason
    if first.simulated:
        sell = IOC("exit", 1, entry.exit_ns, "sell", first.simulated, leg.sell_limit)
        run = replay(
            terms,
            leg.quotes,
            (session,),
            (buy, sell),
            through_ns=entry.exit_ns + entry.latency,
        )
        _, last = run.outcomes()
        exit_px = last.price
        sold = last.simulated
        issue = last.reason or issue
        if run.final.quantity:
            run = replay(terms, leg.quotes, (session,), (buy, sell))
    for event in run.journal:
        if event.ns >= entry.entry_ns:
            risk.mark(event.account.liquidation_equity)
    return Execution(
        entry.key,
        session.day,
        kind,
        n,
        first.simulated,
        sold,
        first.price,
        exit_px,
        sum((o.fee for o in run.outcomes()), ZERO),
        cash,
        run.final.cash,
        issue,
        run.outcomes(),
        run.checkpoint.journal_sha256,
    )


def run(
    study: Study, *, start: int = 0, stop: int | None = None, omit: str | None = None
) -> Path:
    """One capital path. Missing sessions and unresolved exits are absorbing barriers."""
    end = len(study.calendar) if stop is None else stop
    check_int(start, low=0, high=len(study.calendar) - 1)
    check_int(end, low=start + 1, high=len(study.calendar))
    if omit is not None and not any(
        e.key == omit for d in study.days for e in d.entries
    ):
        raise ValueError("unknown entry")
    lookup = {d.day: d for d in study.days}
    key = digest(encode([study.identity, start, end, omit]))
    closes = []
    trades = []
    flat_days = []
    blocked = stopped = None
    risk = _Risk(study.cash)
    cash = study.cash
    with localcontext(EXACT_RESEARCH_CONTEXT):
        for session in study.calendar[start:end]:
            day = session.day
            if blocked is not None:
                closes.append(
                    Close(
                        day,
                        "blocked",
                        None,
                        None,
                        risk.peak,
                        risk.worst,
                        "prior_barrier",
                    )
                )
                continue
            if stopped is not None:
                closes.append(
                    Close(day, "halted", cash, 0, risk.peak, risk.worst, "drawdown")
                )
                continue
            record = lookup.get(day)
            if record is None or record.gap:
                blocked = day
                closes.append(
                    Close(
                        day,
                        "gap",
                        None,
                        None,
                        risk.peak,
                        risk.worst,
                        record.gap if record else "missing_day",
                    )
                )
                continue
            status = "no_trade"
            reason = record.no_trade
            remaining = 0
            had_round_trip = False
            for entry in record.entries:
                if entry.key == omit:
                    if status == "no_trade":
                        reason = "omitted"
                    continue
                outcome = _execute(session, entry, cash, risk)
                trades.append(outcome)
                remaining = outcome.remaining
                cash = outcome.cash
                if remaining or (not outcome.bought and outcome.issue in UNKNOWN):
                    blocked = day
                    status = "unresolved" if remaining else "gap"
                    reason = outcome.issue
                    break
                if outcome.bought:
                    status = "settled"
                    reason = None
                    had_round_trip = True
                elif not had_round_trip:
                    status = "rejected"
                    reason = outcome.issue
                # A known drawdown can stop trading even with an incomplete peak.
                if study.stop_drawdown is not None:
                    if risk.worst >= study.stop_drawdown:
                        stopped = day
                        reason = "drawdown"
                        break
                    if risk.incomplete:
                        blocked = day
                        status = "gap"
                        reason = "unknown_drawdown"
                        break
            if record.tail_gap and blocked is None and stopped is None:
                blocked = day
                status = "gap"
                reason = record.tail_gap
            if had_round_trip and not blocked:
                flat_days.append(day)
            closes.append(
                Close(
                    day,
                    status,
                    cash if status != "gap" else None,
                    remaining,
                    risk.peak,
                    risk.worst,
                    reason,
                )
            )
    return Path(
        key,
        study.cash,
        tuple(closes),
        tuple(trades),
        blocked,
        stopped,
        None if risk.incomplete or blocked else risk.worst,
        tuple(flat_days),
    )
