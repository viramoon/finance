"""Causal volume-price anchors for one instrument's authorized daily sessions."""

from collections import deque
from collections.abc import Sequence
from decimal import Decimal, localcontext

from ..core.research_decimal import RESEARCH_CONTEXT
from .strategy_lab import _decimal, _ohlc, _text

_WINDOWS = (30, 40)
_EXPORT_STEP = Decimal("1e-16")


class _RollingZ:
    """A rolling session window. Missing early values still occupy a day."""

    def __init__(self, length: int = 252) -> None:
        self.length = length
        self.history: deque[int | None] = deque()
        self.count = 0
        self.total = 0
        self.squares = 0

    def push(self, value: Decimal | None) -> Decimal | None:
        # Integer sufficient statistics prevent cancellation when entire windows
        # share a large offset. The common scale cancels from the resulting z.
        scaled = None if value is None else int(value.scaleb(48).to_integral_value())
        if len(self.history) == self.length:
            old = self.history.popleft()
            if old is not None:
                self.total -= old
                self.squares -= old * old
                self.count -= 1
        self.history.append(scaled)
        if scaled is None:
            return None
        self.total += scaled
        self.squares += scaled * scaled
        self.count += 1
        n = self.count
        spread = n * self.squares - self.total * self.total
        if n < 60 or not spread:
            return None
        value = (
            Decimal(n * scaled - self.total) * (Decimal(n - 1) / (n * spread)).sqrt()
        )
        return min(Decimal(3), max(Decimal(-3), value))


def _distance(
    history: Sequence[tuple[Decimal, Decimal]], close: Decimal, tr14: Decimal
) -> Decimal | None:
    # First coordinates are 3*typical_price. Cancelling division by three
    # avoids shifting a point lying exactly on a bin edge into the lower bin.
    bottom = min(p for p, _ in history)
    spread = max(p for p, _ in history) - bottom
    if not spread or not tr14:
        return None
    volumes = [Decimal(0)] * 16
    for p, size in history:
        bucket = min(15, int((p - bottom) * 16 // spread))
        volumes[bucket] += size
    winner = max(range(16), key=volumes.__getitem__)
    if not volumes[winner]:
        return None
    # POC = (bottom + (winner + 0.5)*spread/16)/3. TR14 is a sum.
    numerator = 32 * (bottom - 3 * close) + (2 * winner + 1) * spread
    return numerator * 14 / (96 * tr14)


def _panel(bars: Sequence[dict]) -> list[dict]:
    if not isinstance(bars, (tuple, list)) or not 200 <= len(bars) <= 100_199:
        raise ValueError(
            "expected at least 200 daily bars, at most 100000 after warmup"
        )
    history: deque[tuple[Decimal, Decimal]] = deque(maxlen=max(_WINDOWS))
    ranges: deque[Decimal] = deque(maxlen=14)
    closes: deque[Decimal] = deque()
    rolling = [_RollingZ(), _RollingZ()]
    previous = None
    total_close = Decimal(0)
    result = []
    for row in bars:
        if not isinstance(row, dict) or set(row) != {
            "date",
            "open",
            "high",
            "low",
            "close",
            "volume",
        }:
            raise ValueError("expected date and OHLCV")
        day, _, high, low, close = _ohlc(row, previous)
        volume = _decimal(row["volume"], "volume")
        if volume < 0:
            raise ValueError("expected nonnegative volume")
        previous = day
        prior = closes[-1] if closes else close
        ranges.append(max(high, prior) - min(low, prior))
        tr14 = sum(ranges, Decimal(0))
        closes.append(close)
        total_close += close
        if len(closes) > 200:
            total_close -= closes.popleft()
        prior_days = list(history)
        signals = []
        for window, stat in zip(_WINDOWS, rolling, strict=True):
            value = (
                _distance(prior_days[-window:], close, tr14)
                if len(history) >= window
                else None
            )
            signals.append(stat.push(value))
        # Today's volume is excluded from both anchors, even on a new high.
        history.append((high + low + close, volume))
        if len(closes) < 200:
            continue
        short, long = signals
        if short is None or long is None:
            # Dropping an interior day would silently change next-open alignment.
            raise ValueError(f"undefined volume anchor or standardization on {day}")
        state = (200 * close).compare(total_close)
        result.append(
            {
                "date": day,
                "open": row["open"],
                "high": row["high"],
                "low": row["low"],
                "close": row["close"],
                "factors": {
                    "vol-poc-reversion-30-40": _text(
                        ((short + long) / 2).quantize(_EXPORT_STEP)
                    ),
                    "regime-sma200-vol-state": _text(state),
                    "vol-poc-30": _text(short.quantize(_EXPORT_STEP)),
                    "vol-poc-40": _text(long.quantize(_EXPORT_STEP)),
                },
            }
        )
    return result


def build_panel(bars: Sequence[dict]) -> list[dict]:
    """Return signals available at each close, with 199 leading sessions removed.

    The caller supplies a continuous, consistently adjusted and licensed history.
    SMA200 includes the current close. Its sign is a condition, never an order.
    """
    with localcontext(RESEARCH_CONTEXT) as ctx:
        ctx.prec = 96
        return _panel(bars)


def build_momentum(bars: Sequence[dict], *, volume_weighted: bool = True) -> list[dict]:
    """40 prior sessions, ATR14 through today's close, 365-session sample z.

    Setting volume_weighted=False is the matched price-only ablation. A flat
    log-volume distribution has equal weights, the continuous zero-signal case.
    """
    if not 100 <= len(bars) <= 100_099:
        raise ValueError(
            "expected at least 100 sessions and at most 100000 after warmup"
        )
    name = "vol-expvwap-momentum-40" if volume_weighted else "price-momentum-40"
    with localcontext(RESEARCH_CONTEXT) as ctx:
        ctx.prec = 42
        history: deque[tuple[Decimal, Decimal]] = deque(maxlen=40)
        ranges: deque[Decimal] = deque(maxlen=14)
        z = _RollingZ(365)
        previous = None
        prior = None
        result = []
        for i, row in enumerate(bars):
            day, _, high, low, close = _ohlc(row, previous)
            volume = _decimal(row["volume"], "volume")
            if volume < 0:
                raise ValueError("expected nonnegative volume")
            ranges.append(max(high, prior or close) - min(low, prior or close))
            tr14 = sum(ranges, Decimal(0))
            distance = None
            if len(history) == 40 and tr14:
                avg = sum((v for _, v in history), Decimal(0)) / 40
                variance = sum(((v - avg) ** 2 for _, v in history), Decimal(0)) / 39
                std = variance.sqrt()
                weights = [
                    min(Decimal(5), max(Decimal(-5), (v - avg) / std)).exp()
                    if volume_weighted and std
                    else Decimal(1)
                    for _, v in history
                ]
                avg_price = sum(
                    (w * p for w, (p, _) in zip(weights, history, strict=True)),
                    Decimal(0),
                ) / (3 * sum(weights, Decimal(0)))
                distance = 14 * (close - avg_price) / tr14
            signal = z.push(distance)
            history.append((high + low + close, (1 + volume).ln()))
            previous, prior = day, close
            if i < 99:
                continue
            if signal is None:
                raise ValueError(f"undefined momentum or standardization on {day}")
            result.append(
                {
                    **{k: row[k] for k in ("date", "open", "high", "low", "close")},
                    "factors": {name: _text(signal.quantize(_EXPORT_STEP))},
                }
            )
        return result
