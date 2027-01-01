"""Read-side accounting. A book is scoped to one account and settlement unit.

Currency values are Decimal, including the cost carried on a partial match.
No order generation, I/O or exchange assumptions live in this module.
"""

from .capital import notional
from collections import Counter, defaultdict, deque
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from decimal import Decimal, InvalidOperation, localcontext, ROUND_HALF_EVEN
from hashlib import sha256
from bisect import bisect_left, bisect_right
import re

ZERO = Decimal(0)
ONE = Decimal(1)
DAY = 86_400_000
ASSETS = {"stock", "etf", "option", "future", "forex", "spot", "perpetual", "other"}
MOVES = {
    "deposit",
    "withdrawal",
    "transfer",
    "funding",
    "interest",
    "commission",
    "dividend",
    "tax",
    "rebate",
    "adjustment",
}
EXTERNAL = {"deposit", "withdrawal", "transfer"}
NAME = re.compile(r"[A-Za-z0-9][A-Za-z0-9_./:+@ -]{0,78}")
UNIT = re.compile(r"[A-Z][A-Z0-9]{1,14}")
ALIAS = re.compile(r"[a-z][a-z0-9_-]{0,30}")
NUMBER = re.compile(
    r"-?(?:0|[1-9]\d{0,34})(?:\.\d{1,32})?(?:[Ee][+-]?\d{1,2})?", re.ASCII
)


class Invalid(ValueError):
    """Only fixed, non-sensitive failure categories may cross the CLI boundary."""


def ensure(value, reason="invalid_data"):
    if not value:
        raise Invalid(reason)


def dec(value):
    ensure(
        type(value) in (Decimal, int, str) and NUMBER.fullmatch(str(value)),
        "invalid_number",
    )
    try:
        x = Decimal(value)
    except InvalidOperation:
        raise Invalid("invalid_number") from None
    ensure(
        x.is_finite()
        and x.copy_abs() < Decimal("1e30")
        and int(x.as_tuple().exponent) >= -32,
        "invalid_number",
    )
    return x


def maybe(value):
    return None if value is None or value == "" else dec(value)


def fmt(x):
    if x is None:
        return None
    ensure(isinstance(x, (Decimal, int)) and not isinstance(x, bool))
    if not x:
        return "0"
    with localcontext() as c:
        c.prec = 96
        n = Decimal(x)
        ensure(n.is_finite() and n.adjusted() < 48, "invalid_number")
        if int(n.as_tuple().exponent) < -32:
            n = n.quantize(Decimal("1e-32"), rounding=ROUND_HALF_EVEN)
        s = format(n, "f")
    if "." in s:
        s = s.rstrip("0").rstrip(".")
    return "0" if s == "-0" else s


def derived(value):
    """Round only the derived amount crossing a fixed-scale storage boundary."""
    return dec(fmt(value))


def pct(numerator, denominator):
    if numerator is None or denominator is None or denominator <= 0:
        return None
    return numerator * 100 / denominator


def token(*parts):
    return sha256("\0".join(str(x) for x in parts).encode()).hexdigest()[:32]


def label(value):
    ensure(
        isinstance(value, str)
        and NAME.fullmatch(value)
        and value == value.strip()
        and not re.search(
            r"(?:^|[^A-Za-z])(?:D?U[0-9]{4,}|0x[0-9a-fA-F]{40})(?![A-Za-z])",
            value,
            re.IGNORECASE | re.ASCII,
        ),
        "invalid_label",
    )
    return value


def unit(value):
    ensure(isinstance(value, str) and UNIT.fullmatch(value), "invalid_currency")
    return value


def payment_unit(value):
    # Exchange fee and transfer tokens may be a single letter, numeric
    # prefixed or case-sensitive. Preserve the exact symbol, never a free label.
    ensure(
        isinstance(value, str) and re.fullmatch(r"[A-Za-z0-9]{1,16}", value),
        "invalid_currency",
    )
    label(value)
    return value


def stamp(ms):
    ensure(type(ms) is int and 0 < ms < 4_102_444_800_000, "invalid_time")
    return ms


def day(ms):
    return datetime.fromtimestamp(ms // 1000, timezone.utc).date().isoformat()


@dataclass(frozen=True)
class Instrument:
    symbol: str
    asset: str
    currency: str
    multiplier: Decimal = ONE
    sector: str = "other"
    bucket: str = "net"
    # Preserve the native IB stock identity across mutable display classifications.
    stock_symbol: str | None = None

    def __post_init__(self):
        label(self.symbol)
        label(self.sector)
        if self.stock_symbol is not None:
            label(self.stock_symbol)
            ensure(self.asset in {"stock", "etf", "other"})
        unit(self.currency)
        ensure(self.asset in ASSETS and self.bucket in ("net", "long", "short"))
        ensure(dec(self.multiplier) > ZERO)

    @property
    def key(self):
        return (self.symbol, self.bucket)


@dataclass(frozen=True)
class Fill:
    key: str
    at: int
    instrument: Instrument
    quantity: Decimal
    price: Decimal
    fee: Decimal | None
    fee_currency: str
    strategy: str = "unassigned"
    group: str | None = None
    reference: Decimal | None = None
    order: str | None = None
    revision: int = 0
    # Some venues explicitly supply the inventory just before a trade.
    before: Decimal | None = None
    # Base currency commission reduces the signed change in spot inventory.
    inventory_fee: Decimal = ZERO
    # Anchor an imported opening lot without calling it a transaction.
    opening: bool = False
    sequence: int = 0

    def __post_init__(self):
        stamp(self.at)
        payment_unit(self.fee_currency)
        ensure(dec(self.quantity) != ZERO and dec(self.price) > ZERO)
        ensure(type(self.sequence) is int and self.sequence >= 0)
        ensure(type(self.revision) is int and self.revision >= 0)
        ensure(type(self.opening) is bool)
        label(self.strategy)
        if self.group is not None:
            label(self.group)
        if self.reference is not None:
            ensure(dec(self.reference) > ZERO)
        if self.before is not None:
            dec(self.before)
        if self.fee is not None:
            dec(self.fee)
        ensure(abs(dec(self.inventory_fee)) < abs(self.quantity))
        if self.inventory_fee:
            ensure(
                self.inventory_fee == self.fee
                and self.instrument.asset == "spot"
                and self.fee_currency != self.instrument.currency
            )
        if self.order is not None:
            ensure(re.fullmatch("[a-f0-9]{32}", self.order))
        ensure(re.fullmatch("[a-f0-9]{32}", self.key))

    @property
    def change(self):
        return self.quantity - self.inventory_fee

    @property
    def notional(self):
        return abs(self.quantity) * self.price * self.instrument.multiplier

    @property
    def slippage(self):
        if self.reference is None:
            return None
        return (
            (self.price - self.reference) * self.quantity * self.instrument.multiplier
        )

    @property
    def cost(self):
        # A base-asset fee is included through the actual change in inventory.
        # Its value at execution is an explicit reduction in net proceeds.
        if self.inventory_fee:
            return self.inventory_fee * self.price
        if self.fee == ZERO or self.fee_currency == self.instrument.currency:
            return self.fee
        return None


@dataclass(frozen=True)
class Movement:
    key: str
    at: int
    category: str
    amount: Decimal
    currency: str
    symbol: str | None = None
    strategy: str = "unassigned"
    group: str | None = None

    def __post_init__(self):
        stamp(self.at)
        ensure(re.fullmatch("[a-f0-9]{32}", self.key))
        ensure(self.category in MOVES)
        payment_unit(self.currency)
        dec(self.amount)
        if self.symbol is not None:
            label(self.symbol)
        label(self.strategy)
        if self.group is not None:
            label(self.group)


@dataclass(frozen=True)
class Position:
    instrument: Instrument
    quantity: Decimal
    cost: Decimal | None
    mark: Decimal | None
    value: Decimal | None
    unrealized: Decimal | None
    realized: Decimal | None = None
    delta: Decimal | None = None
    gamma: Decimal | None = None
    vega: Decimal | None = None
    theta: Decimal | None = None
    rho: Decimal | None = None

    def __post_init__(self):
        dec(self.quantity)
        for item in (
            self.cost,
            self.mark,
            self.value,
            self.unrealized,
            self.realized,
            self.delta,
            self.gamma,
            self.theta,
            self.vega,
            self.rho,
        ):
            if item is not None:
                dec(item)


@dataclass
class Balance:
    at: int
    currency: str
    equity: Decimal | None
    cash: Decimal | None
    positions: list[Position]
    used: Decimal | None = None
    available: Decimal | None = None
    unrealized: Decimal | None = None
    settled_cash: Decimal | None = None
    excess_liquidity: Decimal | None = None

    def __post_init__(self):
        stamp(self.at)
        unit(self.currency)
        ensure(len({p.instrument.key for p in self.positions}) == len(self.positions))
        for item in (
            self.equity,
            self.cash,
            self.used,
            self.available,
            self.unrealized,
            self.settled_cash,
            self.excess_liquidity,
        ):
            if item is not None:
                dec(item)


@dataclass
class Lot:
    fill: Fill | None
    remaining: Decimal
    fee: Decimal | None
    slip: Decimal | None

    def take(self, qty):
        before = abs(self.remaining)
        ensure(ZERO < qty <= before)
        fee = slip = None
        if self.fee is not None:
            fee = self.fee if qty == before else self.fee * qty / before
            self.fee -= fee
        if self.slip is not None:
            slip = self.slip if qty == before else self.slip * qty / before
            self.slip -= slip
        self.remaining -= qty if self.remaining > ZERO else -qty
        return fee, slip


@dataclass(frozen=True)
class Match:
    entry: Fill | None
    exit: Fill
    quantity: Decimal
    gross: Decimal | None
    fees: Decimal | None
    slip: Decimal | None
    best: Decimal | None
    worst: Decimal | None
    samples: int
    funding: Decimal = ZERO
    funding_known: bool = True

    @property
    def net(self):
        if self.gross is None or self.fees is None or not self.funding_known:
            return None
        net = self.gross - self.fees + self.funding
        # Proportional fees can leave a repeating division residual. A
        # displayed zero at our 32-place boundary must classify as flat.
        return ZERO if net.copy_abs() <= Decimal("5e-33") else net

    @property
    def invested(self):
        return (
            None
            if self.entry is None
            else abs(self.quantity)
            * self.entry.price
            * self.entry.instrument.multiplier
        )

    @property
    def group_conflict(self):
        return bool(
            self.entry
            and self.entry.group
            and self.exit.group
            and self.entry.group != self.exit.group
        )

    @property
    def group(self):
        if self.group_conflict:
            return None
        return self.exit.group or (self.entry.group if self.entry else None)

    @property
    def strategy(self):
        return (
            self.entry.strategy
            if self.entry and self.entry.strategy != "unassigned"
            else self.exit.strategy
        )


class Marks:
    """Extremes from observed marks only. Never infer intra-sample highs/lows."""

    def __init__(self, values):
        self.points = sorted(values)
        self.times = [ms for ms, _ in self.points]

    def excursions(self, entry, closing, qty):
        if entry is None:
            return None, None, 0
        a = bisect_left(self.times, entry.at)
        b = bisect_right(self.times, closing.at)
        if a == b:
            return None, None, 0
        prices = [m for _, m in self.points[a:b]]
        return excursions(entry, qty, min(prices), max(prices), b - a)


def excursions(entry, qty, low, high, count):
    if not count:
        return None, None, 0
    values = [
        (m - entry.price) * qty * entry.instrument.multiplier for m in (low, high)
    ]
    return max(ZERO, *values), min(ZERO, *values), count


@dataclass
class BookResult:
    matches: list[Match]
    expected: dict
    differences: dict
    issues: Counter
    pending: dict


def _sum(a, b):
    return None if a is None or b is None else a + b


def _match(lot, closing, marks):
    entry = lot.fill
    fill = closing.fill
    ensure(fill is not None)
    size = min(abs(lot.remaining), abs(closing.remaining))
    qty = size if lot.remaining > 0 else -size
    f1, s1 = lot.take(size)
    f2, s2 = closing.take(size)
    fee = _sum(f1, f2)
    slip = _sum(s1, s2)
    gross = None
    if entry:
        ensure(
            entry.instrument.multiplier == fill.instrument.multiplier
            and entry.instrument.currency == fill.instrument.currency
            and entry.instrument.asset == fill.instrument.asset,
            "instrument_changed",
        )
        gross = notional(qty, fill.price - entry.price, fill.instrument.multiplier)
    best, worst, samples = marks.excursions(entry, fill, qty)
    return Match(entry, fill, qty, gross, fee, slip, best, worst, samples)


def _allocate_funding(matches, queues, moves, issues):
    """Allocate an actual funding debit/credit across lots held at that instant.

    A hedged or unscoped payment cannot be assigned to a particular side.
    In that case retain the cash entry and flag affected returns.
    """
    by_symbol = defaultdict(list)
    for i, m in enumerate(matches):
        if m.exit.instrument.asset == "perpetual":
            by_symbol[m.exit.instrument.symbol].append((i, m))
    for move in moves:
        if move.category != "funding" or move.amount == 0:
            continue
        eligible = []
        unknown = False
        for name, rows in by_symbol.items():
            if move.symbol and name != move.symbol:
                continue
            for i, m in rows:
                if (not m.entry or m.entry.at <= move.at) and m.exit.at >= move.at:
                    eligible.append((i, m.quantity))
                    if (
                        not m.entry
                        or move.at in (m.entry.at, m.exit.at)
                        or move.currency != m.exit.instrument.currency
                    ):
                        unknown = True
        for (name, _), q in queues.items():
            if move.symbol and name != move.symbol:
                continue
            for lot in q:
                if lot.fill and lot.fill.instrument.asset != "perpetual":
                    continue
                if not lot.fill or lot.fill.at <= move.at:
                    eligible.append((None, lot.remaining))
                    if not lot.fill or lot.fill.at == move.at:
                        unknown = True
        if not eligible:
            issues["unallocated_funding"] += 1
            continue
        unknown = unknown or not move.symbol or len({q > 0 for _, q in eligible}) != 1
        if unknown:
            issues["unallocated_funding"] += 1
        total = sum((abs(q) for _, q in eligible), ZERO)
        rest = move.amount
        for i, qty in eligible:
            amount = rest if total == abs(qty) else rest * abs(qty) / total
            rest -= amount
            total -= abs(qty)
            if i is not None:
                m = matches[i]
                matches[i] = replace(
                    m,
                    funding=m.funding + amount if not unknown else m.funding,
                    funding_known=m.funding_known and not unknown,
                )


def match_book(fills, moves, positions, seeds, marks, *, spot_transfers=None):
    """FIFO by account, exact instrument and position side. Offsets never cross accounts.

    A seed is a quantity observed before the covered fill history and has
    unknown cost. An explicit opening lot may be supplied instead.
    """
    queues = defaultdict(deque)
    expected = defaultdict(lambda: ZERO)
    issues = Counter()
    matches = []
    basis = {
        p.instrument.key: (
            p.instrument.currency,
            p.instrument.multiplier,
            p.instrument.asset,
        )
        for p in positions
    }
    for key, qty in seeds.items():
        if qty:
            queues[key].append(Lot(None, qty, None, None))
            expected[key] = qty
    events = [(f.at, 1 if f.opening else 2, f.sequence, f.key, f) for f in fills]
    for at, key, change in spot_transfers or ():
        events.append((at, 0, 0, str(key), (key, change)))
    default_marks = Marks([])
    for _, _, _, _, event in sorted(events, key=lambda e: e[:4]):
        if isinstance(event, tuple):
            key, change = event
            queue = queues[key]
            expected[key] += change
            adjustment = Lot(None, change, None, None)
            while queue and adjustment.remaining * queue[0].remaining < 0:
                qty = min(abs(adjustment.remaining), abs(queue[0].remaining))
                queue[0].take(qty)
                adjustment.take(qty)
                if not queue[0].remaining:
                    queue.popleft()
            if adjustment.remaining:
                queue.append(adjustment)
            continue
        item = event.instrument
        key = item.key
        fingerprint = (item.currency, item.multiplier, item.asset)
        ensure(basis.setdefault(key, fingerprint) == fingerprint, "instrument_changed")
        queue = queues[key]
        if event.before is not None and expected[key] != event.before:
            # A venue-reported starting quantity is a hard boundary for cost matching.
            issues["inventory_gap"] += 1
            queue.clear()
            expected[key] = event.before
            if event.before:
                queue.append(Lot(None, event.before, None, None))
        if event.cost is None:
            issues["fee_missing"] += 1
        incoming = Lot(event, event.change, event.cost, event.slippage)
        expected[key] += incoming.remaining
        if event.opening:
            ensure(
                not queue or queue[0].remaining * incoming.remaining > 0,
                "invalid_opening",
            )
        while queue and incoming.remaining * queue[0].remaining < 0:
            m = _match(queue[0], incoming, marks.get(key, default_marks))
            matches.append(m)
            if m.entry is None:
                issues["missing_basis"] += 1
            if not queue[0].remaining:
                queue.popleft()
        if incoming.remaining:
            queue.append(incoming)
    _allocate_funding(matches, queues, moves, issues)
    actual = {p.instrument.key: p.quantity for p in positions}
    differences = {
        k: (expected[k], actual.get(k, ZERO))
        for k in set(expected) | set(actual)
        if expected[k] != actual.get(k, ZERO)
    }
    if differences:
        issues["position_mismatch"] += len(differences)
    return BookResult(matches, dict(expected), differences, issues, dict(queues))
