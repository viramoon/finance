"""Explicitly budgeted walk-forward counterchecks on the development slice only."""

from decimal import Decimal, localcontext
from fractions import Fraction

from ..core.research_decimal import RESEARCH_CONTEXT
from ..core.research_plan import Plan, check_int, digest, encode, exact
from ..data_layer.research_snapshot import Session, panel
from . import daily_ridge
from .factor_evaluation import (
    EvaluationSession,
    WindowEvaluation,
    evaluate_fixed_window,
)
from .research_factors import (
    FactorDefinition,
    FactorObservation,
    PointInTimeFactor,
    UniverseMembership,
)
from .research_search_statistics import cscv, excess_diagnostics, holm


def _ppm(now: Decimal, then: Decimal) -> int:
    """Independent fixed-point reference using integer quotient and remainder."""
    a, b = now.as_integer_ratio()
    c, d = then.as_integer_ratio()
    delta = (a * d - c * b) * 1_000_000
    denominator = c * b
    q, r = divmod(abs(delta), denominator)
    if 2 * r > denominator or (2 * r == denominator and q % 2):
        q += 1
    return min(q, 1_000_000) * (-1 if delta < 0 else 1)


def _verified_fit(train: list[Session], lag: int) -> tuple[Decimal, Decimal]:
    observed = daily_ridge.fit(train, lag)
    # Accumulate the regularized system independently, then solve by
    # rational elimination instead of the production determinant formula.
    aa = ab = bb = ay = by = 0
    for i in range(lag, len(train) - 1):
        for asset in train[i].members:
            current = train[i].closes[asset]
            a = _ppm(current, train[i - lag].closes[asset])
            b = _ppm(current, train[i - 1].closes[asset])
            y = _ppm(train[i + 1].closes[asset], current)
            aa += a * a + 10_000
            bb += b * b + 10_000
            ab += a * b
            ay += a * y
            by += b * y
    multiplier = Fraction(ab, aa)
    second = (by - multiplier * ay) / (bb - multiplier * ab)
    first = (ay - ab * second) / aa
    expected = tuple(Decimal(w.numerator) / w.denominator for w in (first, second))
    if observed != expected:
        raise ValueError("Independent ridge verification failed")
    return observed


def _window(
    plan: Plan,
    rows: list[Session],
    start: int,
    end: int,
    *,
    cost: Decimal,
    seed: int,
    lag: int = 0,
    delay: int = 0,
    weights: tuple[Decimal, Decimal] | None = None,
) -> WindowEvaluation:
    definition = FactorDefinition(
        "daily.shuffled" if weights is None else "daily.ridge",
        "1.0.0",
        "Development control",
        {"lookback": lag, "delay": delay, "seed": seed},
        "score",
        ("equity",),
        plan.study,
        "Visible by decision",
        "exclude",
        lag,
        plan.source,
    )
    valuations, observations, membership = [], [], []
    previous = frozenset()
    for i in range(start, end):
        row = rows[i]
        source = rows[i - delay]
        for asset in sorted(previous ^ row.members):
            membership.append(
                UniverseMembership(
                    asset, "equity", row.decision, row.decision, asset in row.members
                )
            )
        previous = row.members
        for asset in sorted(row.members):
            if weights is None:
                value = Decimal(int(digest(encode([seed, row.day, asset]))[:16], 16))
            elif asset not in source.members:
                # An entrant has no old signal. Explicit null prevents stale reuse.
                value = None
            else:
                x, z = daily_ridge._features(rows, i - delay, asset, lag)
                value = weights[0] * x + weights[1] * z
            observations.append(
                FactorObservation(
                    asset, source.decision, row.decision, value, i - delay
                )
            )
        valuations.append(
            EvaluationSession(row.decision.date(), row.decision, row.closes)
        )
    factor = PointInTimeFactor(definition, observations, membership)
    return evaluate_fixed_window(factor, valuations, "validation", cost_bps=cost)


def _excess(window: WindowEvaluation) -> list[Decimal]:
    paired = []
    for row in window.periods[:-1]:
        if row.benchmark is None or row.quantiles is None:
            raise ValueError("Missing research portfolio")
        net, benchmark = row.quantiles[-1].net_return, row.benchmark.net_return
        if net is None or benchmark is None:
            raise ValueError("Missing paired daily return")
        paired.append(net - benchmark)
    return paired


def audit_validation(
    plan: Plan,
    study: bytes,
    *,
    folds: int,
    embargo: int,
    stress_cost_bps: str,
    delay: int,
    block: int,
    draws: int,
    seed: int,
) -> dict:
    """Audit the *whole* prespecified matrix. Caller authorizes extra work.

    Fit only labels entirely inside each expanding prefix. All stresses use
    those same weights, reset at each fold and run the F8 portfolio again.
    """
    plan.require_time()
    check_int(folds, low=1, high=12)
    check_int(embargo, low=0, high=252)
    check_int(delay, low=1, high=embargo + 1)
    check_int(seed, low=0, high=2**31 - 1)
    check_int(block, low=1, high=252)
    check_int(draws, low=99, high=1999)
    cost, stress = exact(plan.cost_bps), exact(stress_cost_bps)
    if not cost < stress <= 1000:
        raise ValueError("Stress must increase costs within the template")
    rows, train, stop = panel(plan, study)
    if train - embargo < max(plan.lookbacks) + 3 or stop - train < folds * 3:
        raise ValueError("Insufficient sessions for purge and validation folds")
    excess = {lag: [] for lag in plan.lookbacks}
    ic = {lag: [] for lag in plan.lookbacks}
    periods, reports = [], []
    with localcontext(RESEARCH_CONTEXT):
        for f in range(folds):
            plan.require_time()
            start = train + (stop - train) * f // folds
            end = train + (stop - train) * (f + 1) // folds
            prefix = rows[: start - embargo]
            periods.append(end - start - 1)
            control = _window(plan, rows, start, end, cost=cost, seed=seed)
            variants = []
            for lag in plan.lookbacks:
                plan.require_time()
                weights = _verified_fit(prefix, lag)
                base = _window(
                    plan,
                    rows,
                    start,
                    end,
                    cost=cost,
                    seed=seed,
                    lag=lag,
                    weights=weights,
                )
                friction = _window(
                    plan,
                    rows,
                    start,
                    end,
                    cost=stress,
                    seed=seed,
                    lag=lag,
                    weights=weights,
                )
                late = _window(
                    plan,
                    rows,
                    start,
                    end,
                    cost=cost,
                    seed=seed,
                    lag=lag,
                    weights=weights,
                    delay=delay,
                )
                excess[lag].append(_excess(base))
                rank = base.ic[1]
                ic[lag].append(rank.mean if rank.count == periods[-1] else None)
                variants.append(
                    {
                        "lag": lag,
                        "weights": [str(w) for w in weights],
                        "base": daily_ridge._metrics(base),
                        "cost_stress": daily_ridge._metrics(friction),
                        "delayed_signal": daily_ridge._metrics(late),
                    }
                )
            reports.append(
                {
                    "fit_through": prefix[-1].day,
                    "first_decision": rows[start].day,
                    "last_decision": rows[end - 1].day,
                    "cash_return": "0",
                    "random_control": daily_ridge._metrics(control),
                    "candidates": variants,
                }
            )
        diagnostics = {}
        for lag, series in excess.items():
            if None in ic[lag]:
                diagnostics[lag] = {
                    "status": "incomplete_ic",
                    "draws": 0,
                    "p_one_sided": None,
                }
            else:
                diagnostics[lag] = excess_diagnostics(
                    series, block=block, draws=draws, seed=seed
                )
        adjusted = holm(
            {
                lag: Decimal(row["p_one_sided"])
                if row["p_one_sided"] is not None
                else None
                for lag, row in diagnostics.items()
            }
        )
        tests = [
            {"lag": lag, **diagnostics[lag], "holm": str(p) if p is not None else None}
            for lag, p in adjusted.items()
        ]
        plan.require_time()
        return {
            "kind": "daily-ridge-development-v1",
            "source": plan.source,
            "study": plan.study,
            "uses_holdout": False,
            "seed": seed,
            "embargo": embargo,
            "delay": delay,
            "cost_bps": plan.cost_bps,
            "stress_cost_bps": stress_cost_bps,
            "block": block,
            "draws_requested": draws,
            "verified_fits": folds * len(plan.lookbacks),
            "window_evaluations": folds * (3 * len(plan.lookbacks) + 1),
            "folds": reports,
            "net_excess_tests": tests,
            "rank_ic_cscv": cscv(ic, periods),
            "deflated_sharpe": {"status": "independent_trial_count_unknown"},
        }
