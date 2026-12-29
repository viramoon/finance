"""Forward targets on a fixed settlement calendar. No labels enter the signal graph."""

from dataclasses import dataclass
from decimal import Decimal
from types import MappingProxyType

ZERO, ONE = Decimal(0), Decimal(1)
TARGETS = ("return", "volatility", "adverse_excursion", "drawdown")


@dataclass(frozen=True, slots=True)
class _Range:
    first: Decimal
    last: Decimal
    peak: Decimal
    trough: Decimal
    drawdown: Decimal
    adverse: Decimal
    squares: Decimal

    @classmethod
    def bar(cls, row):
        close = Decimal(row["close"])
        return cls(close, close, close, close, ZERO, Decimal(row["low"]), ZERO)

    def followed_by(self, other):
        return _Range(
            self.first,
            other.last,
            max(self.peak, other.peak),
            min(self.trough, other.trough),
            max(self.drawdown, other.drawdown, ONE - other.trough / self.peak),
            min(self.adverse, other.adverse),
            self.squares + other.squares + (other.first / self.last - ONE) ** 2,
        )

    def measure(self, opening, target):
        if target == "volatility":
            return (self.squares + (self.first / opening - ONE) ** 2).sqrt()
        if target == "adverse_excursion":
            return max(ZERO, ONE - self.adverse / opening)
        if target == "drawdown":
            return max(self.drawdown, ONE - self.trough / opening)
        raise ValueError("unknown forward target")


def _ranges(rows, start, horizon):
    """Aggregate ordered windows in linear time using one stack per end of the queue."""
    incoming = []
    outgoing = []
    for i in range(start, len(rows)):
        element = _Range.bar(rows[i])
        joined = incoming[-1][1].followed_by(element) if incoming else element
        incoming.append((element, joined))
        if i - start + 1 < horizon:
            continue
        if not outgoing:
            while incoming:
                item, _ = incoming.pop()
                outgoing.append(item.followed_by(outgoing[-1]) if outgoing else item)
        front = outgoing.pop()
        yield front.followed_by(incoming[-1][1]) if incoming else front


def labels(rows, start, horizon, target):
    """First signal at start, first price at next open. Local functions see detached OHLC only."""
    if type(horizon) is not int or not 1 <= horizon <= 100000:
        raise ValueError("expected horizon from 1 to 100000 bars")
    if horizon >= len(rows) - start:
        return
    times = range(start, len(rows) - horizon)
    if callable(target):
        bars = [
            MappingProxyType(
                {k: Decimal(r[k]) for k in ("open", "high", "low", "close")}
            )
            for r in rows
        ]
        for i in times:
            value = target(tuple(bars[i + 1 : i + 1 + horizon]))
            if (
                not isinstance(value, Decimal)
                or not value.is_finite()
                or abs(value.adjusted()) > 256
            ):
                raise ValueError("invalid custom forward target")
            yield i, value
    elif target == "return":
        for i in times:
            yield (
                i,
                Decimal(rows[i + horizon]["close"]) / Decimal(rows[i + 1]["open"])
                - ONE,
            )
    else:
        for i, window in zip(times, _ranges(rows, start + 1, horizon), strict=True):
            yield i, window.measure(Decimal(rows[i + 1]["open"]), target)
