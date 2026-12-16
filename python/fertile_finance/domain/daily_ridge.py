"""Deterministic two-feature ridge fit and disjoint F8 evaluation."""

from decimal import Decimal, localcontext
from fractions import Fraction
from statistics import stdev

from ..core.research_decimal import RESEARCH_CONTEXT
from ..core.research_plan import Plan
from ..data_layer.research_snapshot import Session
from .factor_evaluation import (
    EvaluationSession,
    Phase,
    WindowEvaluation,
    evaluate_fixed_window,
)
from .research_factors import (
    FactorDefinition,
    FactorObservation,
    PointInTimeFactor,
    UniverseMembership,
)
from .research_stats import TRADING_DAYS, sharpe_ratio


def _ppm(current: Decimal, previous: Decimal) -> int:
    # Only the model features and target are winsorized. F8 uses the original marks.
    change = (Fraction(current) / Fraction(previous) - 1) * 1_000_000
    return max(-1_000_000, min(1_000_000, round(change)))


def _features(rows: list[Session], i: int, asset: str, lag: int) -> tuple[int, int]:
    current = rows[i].closes[asset]
    return _ppm(current, rows[i - lag].closes[asset]), _ppm(
        current, rows[i - 1].closes[asset]
    )


def cross_products(samples: list[tuple[int, int, int]], tensor=None) -> list[int]:
    """Compute X'X and X'y exactly. 60,000 × 10^12 fits signed int64."""
    if tensor is not None:
        x, z, y = tensor(samples).unbind(1)
        return [int(v.sum().item()) for v in (x * x, x * z, z * z, x * y, z * y)]
    xx = xz = zz = xy = zy = 0
    for x, z, y in samples:
        xx += x * x
        xz += x * z
        zz += z * z
        xy += x * y
        zy += z * y
    return [xx, xz, zz, xy, zy]


def fit(rows: list[Session], lag: int, tensor=None) -> tuple[Decimal, Decimal]:
    """Through-origin ridge. Never use a label whose end falls outside train."""
    samples = [
        (
            *_features(rows, i, asset, lag),
            _ppm(rows[i + 1].closes[asset], rows[i].closes[asset]),
        )
        for i in range(lag, len(rows) - 1)
        for asset in sorted(rows[i].members)
    ]
    xx, xz, zz, xy, zy = cross_products(samples, tensor)
    # Fixed regularization of one basis point squared per training example.
    xx += 10_000 * len(samples)
    zz += 10_000 * len(samples)
    determinant = xx * zz - xz * xz
    with localcontext(RESEARCH_CONTEXT):
        return (
            Decimal(xy * zz - zy * xz) / determinant,
            Decimal(zy * xx - xy * xz) / determinant,
        )


def _metrics(window: WindowEvaluation) -> dict:
    net = []
    growth = peak = Decimal(1)
    drawdown = Decimal(0)
    for period in window.periods[:-1]:
        if period.quantiles is None or period.quantiles[-1].net_return is None:
            raise ValueError("Incomplete top-quantile return series")
        change = period.quantiles[-1].net_return
        net.append(change)
        growth *= 1 + change
        peak = max(peak, growth)
        drawdown = min(drawdown, growth / peak - 1)
    top = window.quantiles[-1]
    metrics = {
        "gross_return": top.cumulative_gross_return,
        "net_return": top.cumulative_net_return,
        "benchmark_net_return": window.benchmark.cumulative_net_return,
        "turnover": top.total_turnover,
        "fee_fraction": top.total_fee_fraction,
        "max_drawdown": drawdown,
        "annual_volatility": stdev(net) * TRADING_DAYS.sqrt() if len(net) > 1 else None,
        "sharpe_zero_rf": sharpe_ratio(net),
        "coverage": window.scored_coverage,
        "net_information_ratio": window.net_information.ratio,
    }
    for horizon, ic in window.ic.items():
        metrics[f"rank_ic_{horizon}"] = ic.mean
        metrics[f"icir_{horizon}"] = ic.ratio
    return {
        "start": window.window.start.isoformat(),
        "end": window.window.end.isoformat(),
        "periods": len(net),
        "ic_counts": {str(h): ic.count for h, ic in window.ic.items()},
        **{
            key: str(value) if value is not None else None
            for key, value in metrics.items()
        },
    }


def _score(
    plan: Plan,
    rows: list[Session],
    lag: int,
    weights: tuple[Decimal, Decimal],
    start: int,
    end: int,
    phase: Phase,
) -> dict:
    definition = FactorDefinition(
        "daily.ridge",
        "1.0.0",
        "Ridge on trailing and one-session returns",
        {"lookback": lag, "momentum": weights[0], "daily": weights[1]},
        "ppm",
        ("equity",),
        plan.key,
        "At each supplied UTC decision",
        "exclude",
        lag,
        plan.source,
    )
    observations, membership, valuations = [], [], []
    previous = frozenset()
    for i in range(start, end):
        row = rows[i]
        ts = row.decision
        for asset in sorted(previous ^ row.members):
            membership.append(
                UniverseMembership(asset, "equity", ts, ts, asset in row.members)
            )
        previous = row.members
        for asset in sorted(row.members):
            x, z = _features(rows, i, asset, lag)
            value = weights[0] * x + weights[1] * z
            observations.append(FactorObservation(asset, ts, ts, value, i))
        valuations.append(EvaluationSession(ts.date(), ts, row.closes))
    factor = PointInTimeFactor(definition, observations, membership)
    return _metrics(
        evaluate_fixed_window(
            factor, valuations, phase, cost_bps=Decimal(plan.cost_bps)
        )
    )


def evaluate_trial(
    plan: Plan,
    rows: list[Session],
    training: int,
    validation: int,
    lag: int,
    frozen: list[str] | None,
    tensor=None,
) -> dict:
    """Score a candidate or apply a previously committed winner without refitting."""
    if lag not in plan.lookbacks:
        raise ValueError("Unexpected candidate")
    with localcontext(RESEARCH_CONTEXT):
        if frozen is None:
            if len(rows) != validation:
                raise ValueError("Candidate may not access the holdout")
            weights = fit(rows[:training], lag, tensor)
            return {
                "weights": [str(w) for w in weights],
                "train": _score(
                    plan, rows, lag, weights, max(plan.lookbacks), training, "train"
                ),
                "validation": _score(
                    plan, rows, lag, weights, training, validation, "validation"
                ),
            }
        if len(rows) <= validation or len(frozen) != 2:
            raise ValueError("Holdout requires a frozen candidate")
        weights = (Decimal(frozen[0]), Decimal(frozen[1]))
        return {
            "out_of_sample": _score(
                plan, rows, lag, weights, validation, len(rows), "out_of_sample"
            )
        }


def winner(candidates: list[dict]) -> dict:
    eligible = [
        row
        for row in candidates
        if row["result"]["validation"]["rank_ic_1"] is not None
    ]
    if not eligible:
        raise ValueError("No defined validation IC; holdout stays closed")
    return max(
        eligible,
        key=lambda row: (
            Decimal(row["result"]["validation"]["rank_ic_1"]),
            -row["lag"],
        ),
    )
