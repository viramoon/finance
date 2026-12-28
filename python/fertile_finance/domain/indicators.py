"""Versioned, causal building blocks. No data access, label or execution state."""

from dataclasses import dataclass
from decimal import Decimal
from statistics import mean, pstdev

ONE = Decimal(1)
ZERO = Decimal(0)
# arity, additional observation needed before the requested period
OPS = {
    "last": (1, 0),
    "lag": (1, 1),
    "change": (1, 1),
    "return": (1, 1),
    "mean": (1, 0),
    "sum": (1, 0),
    "minimum": (1, 0),
    "maximum": (1, 0),
    "std": (1, 0),
    "zscore": (1, 0),
    "relative": (1, 0),
    "percentile": (1, 0),
    "drawdown": (1, 0),
    "volatility": (1, 1),
    "rsi": (1, 1),
    "ema": (1, 0),
    "difference": (2, 0),
    "ratio": (2, 0),
    "product": (2, 0),
    "vwap": (2, 0),
    "correlation": (2, 0),
    "close_location": (3, 0),
    "atr": (3, 1),
    "linear": (0, 0),
    "abs": (1, 0),
    "negate": (1, 0),
    "clip": (1, 0),
}
POINT = {
    "last",
    "difference",
    "ratio",
    "product",
    "linear",
    "abs",
    "negate",
    "clip",
    "close_location",
}


def _ratio(a, b):
    if not b:
        raise ValueError("zero denominator in indicator; declare a specific treatment")
    return a / b


def _window(h, key):
    if "." not in key:
        return h[key]
    name, field = key.split(".", 1)
    return h[name][field]


@dataclass(frozen=True)
class Indicator:
    op: str
    inputs: tuple[str, ...]
    period: int
    parameters: tuple[str, ...]

    @property
    def lookback(self):
        return self.period + OPS[self.op][1]

    def __post_init__(self):
        if self.op not in OPS:
            raise ValueError("unknown indicator")
        arity, _ = OPS[self.op]
        if (
            type(self.period) is not int
            or not 1 <= self.period <= 10000
            or self.op in POINT
            and self.period != 1
            or not 1 <= len(self.inputs) <= 32
            or arity
            and len(self.inputs) != arity
            or self.op in ("std", "percentile", "correlation", "zscore")
            and self.period < 2
        ):
            raise ValueError("invalid indicator window or input count")
        size = (
            len(self.inputs) if self.op == "linear" else 2 if self.op == "clip" else 0
        )
        if len(self.parameters) != size or any(
            not Decimal(v).is_finite() for v in self.parameters
        ):
            raise ValueError("invalid indicator parameters")
        if self.op == "clip" and Decimal(self.parameters[0]) >= Decimal(
            self.parameters[1]
        ):
            raise ValueError("invalid clipping bounds")

    def recipe(self):
        return dict(
            schema="indicator.v1",
            op=self.op,
            period=self.period,
            inputs=list(self.inputs),
            parameters=list(self.parameters),
        )

    def __call__(self, history):
        seq = [_window(history, k) for k in self.inputs]
        a = seq[0]
        now = a[-1]
        op = self.op
        if op == "last":
            return now
        if op == "lag":
            return a[0]
        if op == "abs":
            return abs(now)
        if op == "negate":
            return -now
        if op == "clip":
            return min(
                max(now, Decimal(self.parameters[0])), Decimal(self.parameters[1])
            )
        if op == "change":
            return now - a[0]
        if op == "return":
            return _ratio(now, a[0]) - ONE
        if op == "mean":
            return mean(a)
        if op == "sum":
            return sum(a, ZERO)
        if op == "minimum":
            return min(a)
        if op == "maximum":
            return max(a)
        if op == "std":
            return pstdev(a)
        if op == "zscore":
            sd = pstdev(a)
            return (now - mean(a)) / sd if sd else ZERO
        if op == "relative":
            return _ratio(now, mean(a)) - ONE
        if op == "percentile":
            return (
                sum(x < now for x in a) + (Decimal(sum(x == now for x in a)) - ONE) / 2
            ) / (len(a) - 1)
        if op == "volatility":
            return sum(
                ((_ratio(y, x) - ONE) ** 2 for x, y in zip(a, a[1:])), ZERO
            ).sqrt()
        if op == "drawdown":
            peak = a[0]
            worst = ZERO
            for price in a:
                peak = max(peak, price)
                worst = max(worst, ONE - _ratio(price, peak))
            return worst
        if op == "rsi":
            up = sum((max(y - x, ZERO) for x, y in zip(a, a[1:])), ZERO)
            move = sum((abs(y - x) for x, y in zip(a, a[1:])), ZERO)
            return 100 * up / move if move else Decimal(50)
        if op == "ema":
            value = a[0]
            for x in a[1:]:
                value += 2 * (x - value) / (self.period + 1)
            return value
        if op == "linear":
            return sum(
                (v[-1] * Decimal(w) for v, w in zip(seq, self.parameters, strict=True)),
                ZERO,
            )
        b = seq[1]
        if op == "difference":
            return now - b[-1]
        if op == "ratio":
            return _ratio(now, b[-1])
        if op == "product":
            return now * b[-1]
        if op == "vwap":
            if any(x < 0 for x in b):
                raise ValueError("negative volume weight")
            return _ratio(
                sum((x * y for x, y in zip(a, b, strict=True)), ZERO), sum(b, ZERO)
            )
        if op == "correlation":
            mu, nu = mean(a), mean(b)
            return _ratio(
                sum(((x - mu) * (y - nu) for x, y in zip(a, b, strict=True)), ZERO),
                len(a) * pstdev(a) * pstdev(b),
            )
        c = seq[2]
        # Three-input indicators accept high, low, close in this order.
        if op == "close_location":
            return (2 * c[-1] - now - b[-1]) / (now - b[-1]) if now != b[-1] else ZERO
        if op == "atr":
            return mean(
                max(hi - lo, abs(hi - prev), abs(lo - prev))
                for hi, lo, prev in zip(a[1:], b[1:], c[:-1], strict=True)
            )
        raise ValueError("unimplemented indicator")
