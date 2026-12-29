"""Offline comparisons on one ordered stream of daily bars and close-time factors."""

from bisect import bisect_left
from collections.abc import Sequence
from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal, DecimalException, localcontext
import re
from statistics import mean, stdev

from ..core.research_decimal import RESEARCH_CONTEXT

# 32 factors × 64 hidden nodes, each term a product of up to three
# 18.16 inputs. Include the two bias sums and carry digits.
_SCORE_PRECISION = 112
_ZERO = Decimal(0)
_ONE = Decimal(1)
_NUMBER = re.compile(r"-?(?:0|[1-9][0-9]{0,17})(?:\.[0-9]{1,16})?")
_ID = re.compile(r"[a-z0-9][a-z0-9_-]{0,63}")


def select(rows, strategy):
    return [
        {**row, "factors": {k: row["factors"][k] for k in strategy["factor_ids"]}}
        for row in rows
    ]


def _decimal(value: object, field: str) -> Decimal:
    if not isinstance(value, str) or not _NUMBER.fullmatch(value):
        raise ValueError(f"{field}: expected exact decimal text")
    return Decimal(value)


def _text(value: Decimal | None) -> str | None:
    if value is None:
        return None
    if not value:
        return "0"
    if abs(value.adjusted()) > 256:
        raise ValueError("result exceeds the fixed-point output limit")
    raw = format(value, "f")
    return raw.rstrip("0").rstrip(".") if "." in raw else raw


def _drawdowns(returns: Sequence[Decimal]) -> tuple[Decimal, Decimal, Decimal]:
    wealth = peak = _ONE
    depths = []
    for value in returns:
        wealth *= _ONE + value
        peak = max(peak, wealth)
        depths.append(_ONE - wealth / peak)
    depths.sort()
    return wealth, depths[-1], depths[(95 * len(depths) - 1) // 100]


def _risk(returns: Sequence[Decimal], annual_periods: int) -> dict:
    if not returns:
        return dict(
            total_return=None,
            annual_return=None,
            sharpe=None,
            max_drawdown=None,
            p95_drawdown=None,
        )
    wealth, maximum, p95 = _drawdowns(returns)
    periods = Decimal(annual_periods)
    deviation = stdev(returns) if len(returns) > 1 else None
    sharpe = mean(returns) * periods.sqrt() / deviation if deviation else None
    exponent = periods / len(returns)
    # A very short minute sample can extrapolate beyond the decimal contract.
    # Keep the measured return and drawdowns, mark only annualization undefined.
    annual = (
        None
        if annual_periods > 366
        and wealth > 1
        and wealth.ln() * exponent > Decimal(257) * Decimal(10).ln()
        else wealth**exponent - _ONE
    )
    return dict(
        total_return=_text(wealth - _ONE),
        annual_return=_text(annual),
        sharpe=_text(sharpe),
        max_drawdown=_text(maximum),
        p95_drawdown=_text(p95),
    )


def _dot(values: Sequence[Decimal], weights: Sequence[Decimal]) -> Decimal:
    return sum((x * w for x, w in zip(values, weights, strict=True)), _ZERO)


def _activation(name: str, value: Decimal) -> Decimal:
    if name == "relu":
        return max(_ZERO, value)
    # Odd symmetry keeps the exponential bounded. Tiny inputs retain their
    # leading digits even when subtracting exp(-2*x) from 1 would cancel.
    if abs(value) < Decimal("1e-17"):
        return value
    if abs(value) >= 50:
        return _ONE.copy_sign(value)
    tail = (-2 * abs(value)).exp()
    return ((_ONE - tail) / (_ONE + tail)).copy_sign(value)


def _vector(raw: object, length: int, field: str) -> tuple[Decimal, ...]:
    if not isinstance(raw, list) or len(raw) != length:
        raise ValueError(f"{field}: invalid vector length")
    return tuple(_decimal(x, field) for x in raw)


@dataclass(frozen=True, slots=True)
class _Rules:
    mode: str
    weights: tuple[Decimal, ...]
    gates: tuple[Decimal, ...]
    threshold: Decimal
    activation: str
    hidden_weights: tuple[tuple[Decimal, ...], ...]
    bias: tuple[Decimal, ...]
    output: tuple[Decimal, ...]
    output_bias: Decimal
    sizing: str
    amount: Decimal
    percent: Decimal
    stop: Decimal
    cash: Decimal
    fee: Decimal

    def score(self, x: tuple[Decimal, ...]) -> Decimal | None:
        if self.mode == "sequential":
            for value, minimum in zip(x, self.gates, strict=True):
                if value < minimum:
                    return None
        with localcontext(RESEARCH_CONTEXT) as ctx:
            ctx.prec = _SCORE_PRECISION
            if self.mode != "neural":
                return _dot(x, self.weights)
            hidden = tuple(
                _activation(self.activation, _dot(x, row) + bias)
                for row, bias in zip(self.hidden_weights, self.bias, strict=True)
            )
            return _dot(hidden, self.output) + self.output_bias


def _parse(config: dict, n_factors: int) -> _Rules:
    if type(n_factors) is not int or not 1 <= n_factors <= 32:
        raise ValueError("expected 1–32 factors")
    if not isinstance(config, dict) or set(config) != {
        "mode",
        "weights",
        "gates",
        "threshold",
        "neural",
        "sizing",
        "amount",
        "percent",
        "stop_loss",
        "initial_cash",
        "cost_bps",
    }:
        raise ValueError("invalid configuration keys")
    if config["mode"] not in ("linear", "sequential", "neural"):
        raise ValueError("invalid scoring mode")
    if config["sizing"] not in ("fixed_amount", "fixed_percent", "kelly", "half_kelly"):
        raise ValueError("invalid sizing mode")
    net = config["neural"]
    if not isinstance(net, dict) or set(net) != {
        "weights",
        "bias",
        "output",
        "output_bias",
        "activation",
    }:
        raise ValueError("invalid neural configuration keys")
    if net["activation"] not in ("relu", "tanh"):
        raise ValueError("invalid activation")
    matrix = net["weights"]
    if not isinstance(matrix, list) or not 1 <= len(matrix) <= 64:
        raise ValueError("expected 1–64 hidden neurons")
    amount = _decimal(config["amount"], "amount")
    percent = _decimal(config["percent"], "percent")
    cost = _decimal(config["cost_bps"], "cost_bps")
    cash = _decimal(config["initial_cash"], "initial_cash")
    stop = _decimal(config["stop_loss"], "stop_loss")
    if cash <= 0 or amount <= 0 or not 0 < percent <= 1:
        raise ValueError("expected positive cash, amount and percent up to one")
    if not 0 <= stop < 1 or not 0 <= cost <= 1000:
        raise ValueError("expected stop in [0,1) and 0–1000 basis points")
    return _Rules(
        config["mode"],
        _vector(config["weights"], n_factors, "weights"),
        _vector(config["gates"], n_factors, "gates"),
        _decimal(config["threshold"], "threshold"),
        net["activation"],
        tuple(_vector(row, n_factors, "neural.weights") for row in matrix),
        _vector(net["bias"], len(matrix), "neural.bias"),
        _vector(net["output"], len(matrix), "neural.output"),
        _decimal(net["output_bias"], "neural.output_bias"),
        config["sizing"],
        amount,
        percent,
        stop,
        cash,
        cost / 10000,
    )


def validate_config(config: dict, n_factors: int) -> None:
    """Validate even the inactive controls, so switching modes stays deterministic."""
    with localcontext(RESEARCH_CONTEXT):
        _parse(config, n_factors)


@dataclass(frozen=True, slots=True)
class _Bar:
    day: str
    opening: Decimal
    low: Decimal
    close: Decimal
    factors: tuple[Decimal, ...]
    available: bool = True


def _ohlc(row: dict, previous: str | None, *, minute=False):
    day = row["date"]
    if minute:
        if not isinstance(day, str) or not re.fullmatch(
            r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}\.[0-9]{9}Z", day
        ):
            raise ValueError("expected a fixed-precision UTC bar instant")
        datetime.fromisoformat(day)
    elif not isinstance(day, str) or date.fromisoformat(day).isoformat() != day:
        raise ValueError("expected YYYY-MM-DD")
    if previous is not None and day <= previous:
        raise ValueError("dates must increase strictly")
    opening, high, low, close = (
        _decimal(row[k], k) for k in ("open", "high", "low", "close")
    )
    if not 0 < low <= min(opening, close) <= max(opening, close) <= high:
        raise ValueError("invalid OHLC")
    return day, opening, high, low, close


def _prepare(
    rows: list[dict], *, sparse=False, minute=False, fitting=False
) -> tuple[tuple[str, ...], list[_Bar]]:
    if not isinstance(rows, list) or not (6 if fitting else 9) <= len(rows) <= (
        500_000 if minute else 100_000
    ):
        raise ValueError("invalid number of ordered OHLC observations")
    names: tuple[str, ...] = ()
    bars = []
    for row in rows:
        if not isinstance(row, dict) or set(row) != {
            "date",
            "open",
            "high",
            "low",
            "close",
            "factors",
        }:
            raise ValueError("invalid observation fields")
        day, opening, _, low, close = _ohlc(
            row, bars[-1].day if bars else None, minute=minute
        )
        fields = row["factors"]
        if not isinstance(fields, dict) or not 1 <= len(fields) <= 32:
            raise ValueError("expected 1–32 factors")
        if not names:
            names = tuple(fields)
            if not all(isinstance(k, str) and _ID.fullmatch(k) for k in names):
                raise ValueError("invalid factor identifier")
        elif tuple(fields) != names:
            raise ValueError("factor names or order changed")
        available = not sparse or all(fields[k] is not None for k in names)
        values = tuple(
            _decimal(fields[k], k) for k in names if not sparse or fields[k] is not None
        )
        bars.append(
            _Bar(day, opening, low, close, values if available else (), available)
        )
    return names, bars


def validate_rows(rows: list[dict]) -> tuple[str, ...]:
    """Check all supplied factors and return their original order, without sorting."""
    return _prepare(rows)[0]


@dataclass(slots=True)
class _Kelly:
    wins: int = 0
    losses: int = 0
    gains: Decimal = _ZERO
    pain: Decimal = _ZERO

    def observe(self, change: Decimal) -> None:
        if change > 0:
            self.gains += change
            self.wins += 1
        elif change < 0:
            self.pain -= change
            self.losses += 1

    def fraction(self) -> Decimal:
        n = self.wins + self.losses
        if n < 5 or not self.wins or not self.losses:
            return _ZERO
        # Binary payoff approximation, p - (1-p)/(mean gain / mean loss).
        return max(_ZERO, (self.wins * (self.gains - self.pain)) / (n * self.gains))


@dataclass(frozen=True, slots=True)
class Adjustment:
    """Causal inference at the close, in addition to the strategy's own controls."""

    score_delta: Decimal = _ZERO
    risk_scale: Decimal = _ONE
    permitted: bool = True

    def __post_init__(self):
        if (
            not isinstance(self.score_delta, Decimal)
            or not self.score_delta.is_finite()
            or not isinstance(self.risk_scale, Decimal)
            or not self.risk_scale.is_finite()
            or not _ZERO <= self.risk_scale <= _ONE
            or type(self.permitted) is not bool
        ):
            raise ValueError("invalid close-time risk adjustment")


@dataclass(frozen=True, slots=True)
class Period:
    date: str
    passed_gates: bool
    passed_score: bool
    funded: bool
    stopped: bool
    change: Decimal
    exposure: Decimal
    score: Decimal | None
    held: bool = False
    closed: bool = False
    trade_change: Decimal | None = None
    turnover: Decimal = _ZERO
    commission: Decimal = _ZERO
    exit_reason: str | None = None
    missing: bool = False
    purged: bool = False


def _adjustments(series, bars):
    if series is None:
        return (Adjustment(),) * len(bars)
    if len(series) != len(bars) or not all(isinstance(a, Adjustment) for a in series):
        raise ValueError("risk adjustment dates must match the complete path")
    return series


def _score(rules, bar, adjustment):
    if not adjustment.permitted or not bar.available:
        return None
    score = rules.score(bar.factors)
    if score is not None and adjustment.score_delta:
        with localcontext(RESEARCH_CONTEXT) as ctx:
            ctx.prec = _SCORE_PRECISION
            return score + adjustment.score_delta
    return score


def _order(
    rules: _Rules, signal: _Bar, cash: Decimal, kelly: _Kelly, adjustment: Adjustment
):
    score = _score(rules, signal, adjustment)
    if score is None or score <= rules.threshold:
        return score, _ZERO
    if rules.sizing == "fixed_amount":
        return score, min(cash, rules.amount)
    if rules.sizing == "fixed_percent":
        return score, cash * rules.percent
    fraction = kelly.fraction()
    if rules.sizing == "half_kelly":
        fraction /= 2
    return score, cash * fraction


def _period_return(rules: _Rules, fill: _Bar) -> tuple[Decimal, bool]:
    # Cost is per side. The budget includes the opening commission and buys
    # fractional units. The stop is fixed once relative to that same open.
    with localcontext(RESEARCH_CONTEXT) as ctx:
        ctx.prec = 96
        stop = fill.opening * (_ONE - rules.stop)
        hit = rules.stop > 0 and fill.low <= stop
        exit_price = stop if hit else fill.close
        basis = fill.opening * (_ONE + rules.fee)
        pnl = exit_price * (_ONE - rules.fee) - basis
    return pnl / basis, hit


def _decision(
    rules: _Rules, bar: _Bar, cash: Decimal, history: _Kelly, adjustment: Adjustment
) -> dict:
    score, budget = _order(rules, bar, cash, history, adjustment)
    budget *= adjustment.risk_scale
    return {
        "as_of": bar.day,
        "enter": budget > 0,
        "score": _text(score),
        "amount": _text(budget),
        "percent": _text(budget / cash),
        "stop_loss": _text(rules.stop),
        "sizing": rules.sizing,
    }


def next_signal(
    rows: list[dict],
    config: dict,
    *,
    training_periods: int,
    equity: str,
    adjustments: Sequence[Adjustment] | None = None,
) -> dict:
    """Replay only the frozen calibration prefix and size a hypothetical next open."""
    try:
        with localcontext(RESEARCH_CONTEXT):
            names, bars = _prepare(rows)
            rules = _parse(config, len(names))
            cash = _decimal(equity, "equity")
            if cash <= 0:
                raise ValueError("expected positive equity")
            if (
                type(training_periods) is not int
                or not 5 <= training_periods <= 7 * (len(bars) - 1) // 10
            ):
                raise ValueError("invalid frozen training period count")
            overlay = _adjustments(adjustments, bars)
            history = _Kelly()
            if rules.sizing in ("kelly", "half_kelly"):
                for i in range(training_periods):
                    score = _score(rules, bars[i], overlay[i])
                    if score is not None and score > rules.threshold:
                        history.observe(_period_return(rules, bars[i + 1])[0])
            return _decision(rules, bars[-1], cash, history, overlay[-1])
    except DecimalException as exc:
        raise ValueError("decimal arithmetic outside the supported range") from exc


def _diagnostics(names: tuple[str, ...], bars: list[_Bar], split: int) -> list[dict]:
    """Learn cut points once. Only future validation trades enter the table."""
    result = []
    raw = [bar.close / bar.opening - _ONE for bar in bars[split + 1 :]]
    for index, name in enumerate(names):
        training = sorted(bar.factors[index] for bar in bars[:split] if bar.available)
        if not training:
            raise ValueError("no complete factor vector before validation")
        cuts = [training[(len(training) * i - 1) // 5] for i in range(1, 5)]
        buckets: list[list[Decimal]] = [[] for _ in range(5)]
        top = []
        for signal, change in zip(bars[split:-1], raw, strict=True):
            if not signal.available:
                top.append(_ZERO)
                continue
            group = bisect_left(cuts, signal.factors[index])
            buckets[group].append(change)
            top.append(change if group == 4 else _ZERO)
        result.append(
            {
                "id": name,
                "cutpoints": [_text(cut) for cut in cuts],
                "p95_drawdown": _text(_drawdowns(top)[2]) if buckets[4] else None,
                "quintiles": [
                    {
                        "bucket": i + 1,
                        "count": len(bucket),
                        "mean_return": _text(mean(bucket)) if bucket else None,
                    }
                    for i, bucket in enumerate(buckets)
                ],
            }
        )
    return result


def _evaluate(
    rows: list[dict],
    config: dict,
    annual_periods: int,
    adjustments=None,
    trace=None,
    validation_split=None,
) -> dict:
    if type(annual_periods) is not int or not 1 <= annual_periods <= 366:
        raise ValueError("expected 1–366 periods per year")
    names, bars = _prepare(rows)
    rules = _parse(config, len(names))
    overlay = _adjustments(adjustments, bars)
    split = 7 * (len(bars) - 1) // 10 if validation_split is None else validation_split
    if type(split) is not int or not 5 <= split <= len(bars) - 2:
        raise ValueError("insufficient training or validation observations")
    cash = rules.cash
    history = _Kelly()
    returns = []
    trades = 0
    validation_trades = 0
    stops = 0
    for i, signal in enumerate(bars[:-1]):
        score, budget = _order(rules, signal, cash, history, overlay[i])
        budget *= overlay[i].risk_scale
        exposure = budget / cash
        hit = False
        # Fix the entire order (including the commission budget) before the open.
        change = _ZERO
        if score is not None and score > rules.threshold:
            fill = bars[i + 1]
            net, hit = _period_return(rules, fill)
            if budget > 0:
                trades += 1
                validation_trades += int(i >= split)
                stops += int(hit)
                change = exposure * net
                cash *= _ONE + change
                if cash <= 0:
                    raise ValueError("equity exhausted")
            # Observe counterfactual full-budget returns even during warmup.
            # Validation outcomes never improve their own or subsequent sizing.
            if i < split:
                history.observe(net)
        returns.append(change)
        if trace is not None:
            turnover = _ZERO
            if budget > 0:
                turn_in = exposure / (_ONE + rules.fee)
                turn_out = (exposure + change) / (_ONE - rules.fee)
                turnover = turn_in + turn_out
            trace.append(
                Period(
                    bars[i + 1].day,
                    score is not None,
                    score is not None and score > rules.threshold,
                    budget > 0,
                    hit and budget > 0,
                    change,
                    exposure,
                    score,
                    held=budget > 0,
                    closed=budget > 0,
                    trade_change=change if budget > 0 else None,
                    turnover=turnover,
                    commission=turnover * rules.fee,
                    exit_reason=("stop" if hit else "expiry") if budget > 0 else None,
                )
            )

    validation = {**_risk(returns[split:], annual_periods), "trades": validation_trades}
    return {
        "metrics": {**_risk(returns, annual_periods), "trades": trades},
        "factors": _diagnostics(names, bars, split),
        "validation_sharpe": validation["sharpe"] if validation_trades else None,
        "validation_metrics": validation,
        "training_periods": split,
        "validation_periods": len(returns) - split,
        "stops": stops,
        "decision": _decision(rules, bars[-1], cash, history, overlay[-1]),
    }


def evaluate(
    rows: list[dict],
    config: dict,
    *,
    annual_periods: int = 252,
    adjustments: Sequence[Adjustment] | None = None,
    trace: list[Period] | None = None,
    validation_split: int | None = None,
) -> dict:
    """Evaluate one fixed configuration. The trailing development slice is not a holdout."""
    try:
        with localcontext(RESEARCH_CONTEXT):
            return _evaluate(
                rows, config, annual_periods, adjustments, trace, validation_split
            )
    except DecimalException as exc:
        raise ValueError("decimal arithmetic outside the supported range") from exc
