"""Offline, single-leg, long-only IOC capacity scenario. No broker adapter."""

from collections import defaultdict, deque
from collections.abc import Iterable
from dataclasses import asdict, dataclass
from datetime import date, datetime
from decimal import Decimal, localcontext
from hashlib import sha256
from zoneinfo import ZoneInfo

from ..core.epoch import unix_nanos
from ..core.object_ref import check_object_id
from ..core.option_contract import OptionContract
from ..core.option_timeline import Observation, QuoteTimeline
from ..core.research_dataset import parse_exact_decimal
from ..core.research_decimal import EXACT_RESEARCH_CONTEXT
from ..core.research_plan import check_digest, check_int, digest, encode
from .capital import notional
from .backtest_liquidity import clip_volume

ZERO = Decimal(0)
NY = ZoneInfo("America/New_York")
MODEL = "option.long.ioc.v2"


def _day(ns: int) -> date:
    return datetime.fromtimestamp(unix_nanos(ns) // 10**9, NY).date()


def _money(amount: object, positive=False):
    parse_exact_decimal(amount, field_name="amount", allow_zero=not positive)
    if not isinstance(amount, Decimal):
        raise ValueError("use Decimal for option cash and prices")


def _wire(value):
    if isinstance(value, Decimal):
        return str(value)
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, dict):
        return {key: _wire(v) for key, v in value.items()}
    if isinstance(value, (tuple, list)):
        return [_wire(v) for v in value]
    return value


@dataclass(frozen=True)
class ReplaySession:
    day: date
    opens: int
    closes: int

    def __post_init__(self):
        if (
            _day(self.opens) != self.day
            or _day(self.closes) != self.day
            or self.opens >= self.closes
        ):
            raise ValueError("invalid exchange session")


@dataclass(frozen=True)
class Cost:
    per_contract: Decimal
    minimum: Decimal

    def __post_init__(self):
        _money(self.per_contract)
        _money(self.minimum)

    def fee(self, quantity: int) -> Decimal:
        check_int(quantity, low=0, high=10**9)
        with localcontext(EXACT_RESEARCH_CONTEXT):
            return max(self.minimum, self.per_contract * quantity) if quantity else ZERO


@dataclass(frozen=True)
class Assumptions:
    contract: OptionContract
    expiry_ns: int
    product: str
    multiplier: int
    price_step: Decimal
    cash: Decimal
    fees: Cost
    latency_ns: int
    max_age_ns: int
    initial_quantity: int = 0
    initial_unit_price: Decimal = ZERO
    account_type: str = "cash"
    legs: int = 1

    def __post_init__(self):
        if (
            self.product not in ("standard_us_etf", "standard_us_equity")
            or type(self.multiplier) is not int
            or self.multiplier != 100
            or self.account_type != "cash"
            or type(self.legs) is not int
            or self.legs != 1
            or not self.contract.root.isalpha()
            or self.contract.root != self.contract.underlying
            or _day(self.expiry_ns) != self.contract.expiry
        ):
            raise ValueError(
                "unsupported settlement, multiplier, product, account or legs"
            )
        _money(self.cash)
        _money(self.price_step, True)
        _money(self.initial_unit_price)
        check_int(self.initial_quantity, low=0, high=10**9)
        if bool(self.initial_quantity) != bool(self.initial_unit_price):
            raise ValueError("carry-in requires the paid unit premium")
        unix_nanos(self.latency_ns)
        unix_nanos(self.max_age_ns)


@dataclass(frozen=True)
class IOC:
    order_id: str
    priority: int
    decision_ns: int
    side: str
    quantity: int
    limit: Decimal
    cancel_ns: int | None = None
    retry_of: str | None = None

    def __post_init__(self):
        check_object_id(self.order_id)
        unix_nanos(self.decision_ns)
        check_int(self.priority, low=0, high=2**31 - 1)
        check_int(self.quantity, low=1, high=10**9)
        _money(self.limit, True)
        if self.side not in ("buy", "sell"):
            raise ValueError("expected buy or sell")
        if self.cancel_ns is not None and unix_nanos(self.cancel_ns) < self.decision_ns:
            raise ValueError("cancellation precedes decision")


@dataclass(frozen=True)
class WriteOff:
    """Explicit, externally reviewed zero recovery. Never an exercise instruction."""

    at_ns: int
    evidence_sha256: str

    def __post_init__(self):
        unix_nanos(self.at_ns)
        check_digest(self.evidence_sha256)


@dataclass(frozen=True)
class Account:
    cash: Decimal
    quantity: int
    open_premium: Decimal
    marked_equity: Decimal | None
    zero_recovery: Decimal
    exit_capacity: int | None
    liquidation_equity: Decimal | None
    drawdown: Decimal | None


@dataclass(frozen=True)
class Event:
    kind: str
    ns: int
    session: date
    account: Account
    quote: Observation
    order: IOC | None = None
    reason: str | None = None
    capacity: int | None = None
    simulated: int = 0
    price: Decimal | None = None
    fee: Decimal = ZERO
    cancelled: int = 0
    broker_confirmed: int | None = None


@dataclass(frozen=True)
class Checkpoint:
    run_sha256: str
    through_ns: int
    event_count: int
    journal_sha256: str

    def __post_init__(self):
        check_digest(self.run_sha256)
        unix_nanos(self.through_ns)
        check_int(self.event_count, low=1, high=2**63 - 1)
        check_digest(self.journal_sha256)


@dataclass(frozen=True)
class Replay:
    checkpoint: Checkpoint
    journal: tuple[Event, ...]
    unsettled_days: tuple[date, ...]
    round_trip_days: tuple[date, ...]
    max_drawdown: Decimal | None
    known_drawdown_lower_bound: Decimal

    @property
    def final(self) -> Account:
        return self.journal[-1].account

    def outcomes(self) -> tuple[Event, ...]:
        return tuple(e for e in self.journal if e.kind in ("arrival", "cancel"))


class _Account:
    """FIFO premiums, cash and one conservative size budget per session, side and price."""

    def __init__(self, spec: Assumptions):
        self.spec = spec
        self.cash = spec.cash
        self.qty = spec.initial_quantity
        self.lots = deque()
        if self.qty:
            self.lots.append((self.qty, spec.initial_unit_price))
        self.spent: dict[tuple[str, Decimal], int] = defaultdict(int)
        self.peak = None
        self.worst = ZERO
        self.unknown = False

    def side(self, obs: Observation, side: str):
        q = obs.quote
        if obs.issue or q is None:
            return None, None
        price, size = (
            (q.ask_px, q.ask_size) if side == "buy" else (q.bid_px, q.bid_size)
        )
        if size is None:
            return None, None
        return price, max(0, int(size) - self.spent[side, price])

    def risk(self, obs: Observation):
        premium = sum((n * px * self.spec.multiplier for n, px in self.lots), ZERO)
        mark = liquidation = self.cash if not self.qty else None
        bid, available = self.side(obs, "sell")
        if self.qty and bid is not None and available is not None and obs.quote:
            mark = (
                self.cash
                + (bid + obs.quote.ask_px) * self.qty * self.spec.multiplier / 2
            )
            if available >= self.qty:
                net = (
                    self.cash
                    + bid * self.qty * self.spec.multiplier
                    - self.spec.fees.fee(self.qty)
                )
                if net >= 0:
                    liquidation = net
        dd = None
        if liquidation is None:
            self.unknown = True
        else:
            self.peak = (
                liquidation if self.peak is None else max(self.peak, liquidation)
            )
            dd = self.peak - liquidation
            self.worst = max(self.worst, dd)
        return Account(
            self.cash, self.qty, premium, mark, self.cash, available, liquidation, dd
        )

    def arrive(self, obs: Observation, order: IOC):
        side = order.side
        price, available = self.side(obs, side)
        if side == "sell" and order.quantity > self.qty:
            return {"reason": "short_forbidden"}
        if price is None or available is None:
            return {"reason": obs.issue or "missing_quote"}
        if (side == "buy" and price > order.limit) or (
            side == "sell" and price < order.limit
        ):
            return {"reason": "limit", "capacity": available}
        n = clip_volume(order.quantity, available)
        if n == 0:
            return {"reason": "consumed", "capacity": 0}
        fee = self.spec.fees.fee(n)
        value = notional(n, price, self.spec.multiplier)
        delta = (value if side == "sell" else -value) - fee
        if self.cash + delta < 0:
            return {"reason": "insufficient_cash", "capacity": available}
        if side == "buy":
            check_int(self.qty + n, low=1, high=10**9)
            self.lots.append((n, price))
            self.qty += n
        else:
            left = n
            while left:
                held, unit = self.lots.popleft()
                if held > left:
                    self.lots.appendleft((held - left, unit))
                left -= min(held, left)
            self.qty -= n
        self.cash += delta
        self.spent[side, price] += n
        return dict(
            reason="partial" if n < order.quantity else None,
            capacity=available,
            simulated=n,
            price=price,
            fee=fee,
        )


def _schedule(
    spec: Assumptions,
    sessions: tuple[ReplaySession, ...],
    orders: tuple[IOC, ...],
    write_off,
):
    if not sessions or any(a.day >= b.day for a, b in zip(sessions, sessions[1:])):
        raise ValueError("sessions must be supplied in calendar order")
    by_day = {s.day: s for s in sessions}
    if write_off:
        day = by_day.get(_day(write_off.at_ns))
        if (
            not day
            or not day.opens <= write_off.at_ns <= day.closes
            or write_off.at_ns < spec.expiry_ns
        ):
            raise ValueError("write-off outside session or before expiry")
    table = defaultdict(list)
    ids = set()
    ranked = set()
    for order in orders:
        if order.order_id in ids or order.priority in ranked:
            raise ValueError("duplicate order or priority")
        ids.add(order.order_id)
        ranked.add(order.priority)
        session = by_day.get(_day(order.decision_ns))
        if not session or not session.opens <= order.decision_ns <= session.closes:
            raise ValueError("decision outside calendar")
        if order.limit % spec.price_step:
            raise ValueError("off-tick limit")
        arrival = unix_nanos(order.decision_ns + spec.latency_ns)
        table[order.decision_ns].append(("decision", order))
        if order.cancel_ns is not None and order.cancel_ns <= min(
            arrival, session.closes
        ):
            table[order.cancel_ns].append(("cancel", order))
        elif arrival > session.closes:
            table[session.closes].append(("session_end", order))
        else:
            table[arrival].append(("arrival", order))
    return table


def replay(
    spec: Assumptions,
    book: QuoteTimeline,
    sessions: Iterable[ReplaySession],
    orders: Iterable[IOC],
    *,
    write_off: WriteOff | None = None,
    through_ns: int | None = None,
    resume: Checkpoint | None = None,
) -> Replay:
    """Rebuild the prefix on restart and verify its digest before returning any result."""
    calendar = tuple(sessions)
    plan = tuple(sorted(orders, key=lambda o: o.priority))
    with localcontext(EXACT_RESEARCH_CONTEXT):
        schedule = _schedule(spec, calendar, plan, write_off)
        c = spec.contract
        if book.contract_id != c.contract_id or any(
            (
                q.listing_root,
                q.underlying_id,
                q.expiry_date,
                q.strike,
                q.right,
                q.multiplier,
            )
            != (c.root, c.underlying, str(c.expiry), c.strike, c.right, spec.multiplier)
            for span in book.spans
            for q in span.quotes[:1]
        ):
            raise ValueError("inconsistent frozen contract or multiplier")
        stop = calendar[-1].closes if through_ns is None else unix_nanos(through_ns)
        if not calendar[0].opens <= stop <= calendar[-1].closes:
            raise ValueError("checkpoint outside replay")
        run = digest(
            encode(
                _wire(
                    [
                        MODEL,
                        book.fingerprint,
                        asdict(spec),
                        [asdict(s) for s in calendar],
                        [asdict(o) for o in plan],
                        asdict(write_off) if write_off else None,
                    ]
                )
            )
        )
        if resume and (
            resume.run_sha256 != run
            or not calendar[0].opens <= resume.through_ns <= stop
        ):
            raise ValueError("checkpoint differs from frozen assumptions")
        account = _Account(spec)
        journal: list[Event] = []
        unresolved = []
        round_trips = []
        results: dict[str, Event] = {}
        retried = set()
        prefix = sha256(run.encode())
        checked = resume is None

        def record(kind, **kwargs):
            nonlocal checked
            item = Event(
                kind, t, session.day, account.risk(observation), observation, **kwargs
            )
            journal.append(item)
            prefix.update(encode(_wire(asdict(item))))
            if resume and len(journal) == resume.event_count:
                if prefix.hexdigest() != resume.journal_sha256 or t > resume.through_ns:
                    raise ValueError("journal prefix mismatch")
                checked = True
            elif (
                resume and len(journal) > resume.event_count and t <= resume.through_ns
            ):
                raise ValueError("incomplete checkpoint")
            return item

        for session in calendar:
            if session.opens > stop:
                break
            started_flat = account.qty == 0
            bought = sold = 0
            account.spent.clear()
            until = min(stop, session.closes)
            points = {session.opens, *book.changes(session.opens, until)}
            points.update(ns for ns in schedule if session.opens <= ns <= until)
            for extra in (
                session.closes,
                spec.expiry_ns,
                write_off.at_ns if write_off else None,
            ):
                if extra is not None and session.opens <= extra <= until:
                    points.add(extra)
            # Age limits matter even during a quiet market.
            for ns in tuple(points):
                obs = book.at(ns, max_age_ns=spec.max_age_ns)
                if obs.quote:
                    stale = obs.quote.quote_ts_ns + spec.max_age_ns + 1
                    if ns < stale <= until:
                        points.add(stale)
            for t in sorted(points):
                observation = (
                    Observation(None, "expired")
                    if t >= spec.expiry_ns
                    else book.at(t, max_age_ns=spec.max_age_ns)
                )
                if (
                    observation.quote is not None
                    and _day(observation.quote.quote_ts_ns) != session.day
                ):
                    observation = Observation(None, "previous_session")
                record("open" if t == session.opens else "market")
                if t == spec.expiry_ns:
                    record(
                        "expiry", reason="settlement_pending" if account.qty else None
                    )
                if write_off and t == write_off.at_ns:
                    if not account.qty:
                        raise ValueError("no holding to write off")
                    account.qty = 0
                    account.lots.clear()
                    record("write_off", reason="reviewed_zero_recovery")
                for kind, order in schedule.get(t, ()):
                    if kind == "decision":
                        if order.retry_of is not None:
                            prev = results.get(order.retry_of)
                            if (
                                not prev
                                or not prev.order
                                or prev.ns >= t
                                or prev.order.side != order.side
                                or order.retry_of in retried
                                or order.quantity > prev.cancelled
                            ):
                                raise ValueError(
                                    "retry exceeds a prior known remainder"
                                )
                            retried.add(order.retry_of)
                        record(kind, order=order)
                        continue
                    if kind != "arrival":
                        item = record(
                            "cancel", order=order, reason=kind, cancelled=order.quantity
                        )
                    else:
                        outcome = account.arrive(observation, order)
                        filled = outcome.get("simulated", 0)
                        item = record(
                            "arrival",
                            order=order,
                            cancelled=order.quantity - filled,
                            **outcome,
                        )
                        if order.side == "buy":
                            bought += item.simulated
                        else:
                            sold += item.simulated
                    results[order.order_id] = item
                if t == session.closes:
                    record("close")
                    if account.qty:
                        unresolved.append(session.day)
                    # A zero-recovery write-off is not a simulated sale.
                    elif started_flat and bought > 0 and bought == sold:
                        round_trips.append(session.day)
        if not checked:
            raise ValueError("missing checkpoint prefix")
        return Replay(
            Checkpoint(run, stop, len(journal), prefix.hexdigest()),
            tuple(journal),
            tuple(unresolved),
            tuple(round_trips),
            None if account.unknown else account.worst,
            account.worst,
        )
