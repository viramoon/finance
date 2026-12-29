"""Custom IC horizons for local F8 evaluation.

The distributed daily worker includes the complete factor_evaluation.py
source in its immutable archive. Reuse that evaluator and its typed evidence
here, without changing the worker or the fixed daily verification protocol.
"""

from collections.abc import Sequence
from dataclasses import replace
from decimal import Decimal, localcontext

from ..core.research_decimal import RESEARCH_CONTEXT
from . import factor_evaluation as daily
from .research_factors import PointInTimeFactor
from .research_stats import rank_correlation


def _checked_horizons(values: Sequence[int]) -> tuple[int, ...]:
    if (
        not isinstance(values, Sequence)
        or not values
        or any(type(h) is not int or not 1 <= h <= 2**32 - 1 for h in values)
        or len(set(values)) != len(values)
    ):
        raise ValueError("Supply distinct, positive integer horizons in sessions")
    return tuple(sorted(values))


def _with_horizons(
    factor: PointInTimeFactor,
    sessions: Sequence[daily.EvaluationSession],
    window: daily.WindowEvaluation,
    horizons: tuple[int, ...],
) -> daily.WindowEvaluation:
    """Preserve the daily portfolio, benchmark, costs and PIT decision clock."""
    extra = tuple(h for h in horizons if h not in window.ic)
    rows = []
    for i, period in enumerate(window.periods):
        ic = {h: period.ic.get(h) for h in horizons}
        pairs = {h: period.ic_pairs.get(h, 0) for h in horizons}
        if extra and i + extra[0] < len(sessions):
            session = sessions[i]
            scores = {
                r.asset_id: r.value
                for r in factor.snapshot(period.decision_ts).rows
                if r.value is not None and r.asset_id in session.closes
            }
            for h in extra:
                if i + h >= len(sessions):
                    break
                forward = daily._forward_returns(
                    session, sessions[i + h], scores.keys()
                )
                paired = sorted(forward)
                pairs[h] = len(paired)
                ic[h] = rank_correlation(
                    [scores[k] for k in paired], [forward[k] for k in paired]
                )
        rows.append(replace(period, ic=ic, ic_pairs=pairs))
    return replace(
        window,
        periods=tuple(rows),
        ic={
            h: window.ic[h]
            if h in window.ic
            else daily._distribution((row.ic[h] for row in rows), scale=daily.ONE)
            for h in horizons
        },
    )


def evaluate_factor(
    factor: PointInTimeFactor,
    sessions: Sequence[daily.EvaluationSession],
    windows: Sequence[daily.EvaluationWindow],
    *,
    cost_bps: Decimal,
    quantiles: int = 5,
    peers: Sequence[PointInTimeFactor] = (),
    horizons: Sequence[int] = daily.HORIZONS,
) -> daily.FactorEvaluation:
    """Evaluate distinct positive IC horizons inside each supplied window."""
    selected = _checked_horizons(horizons)
    report = daily.evaluate_factor(
        factor, sessions, windows, cost_bps=cost_bps, quantiles=quantiles, peers=peers
    )
    if selected == daily.HORIZONS:
        return report
    # Use exactly the sessions accepted by the daily evaluator. Gaps between
    # windows and the next partition must never enter a forward return.
    by_day = {s.session: s for s in sessions}
    with localcontext(RESEARCH_CONTEXT):
        return replace(
            report,
            windows=tuple(
                _with_horizons(
                    factor,
                    [by_day[p.session] for p in window.periods],
                    window,
                    selected,
                )
                for window in report.windows
            ),
        )


def evaluate_fixed_window(
    factor: PointInTimeFactor,
    sessions: Sequence[daily.EvaluationSession],
    phase: daily.Phase,
    *,
    cost_bps: Decimal,
    quantiles: int = 5,
    horizons: Sequence[int] = daily.HORIZONS,
) -> daily.WindowEvaluation:
    """Evaluate an isolated partition at caller-selected IC horizons."""
    selected = _checked_horizons(horizons)
    window = daily.evaluate_fixed_window(
        factor, sessions, phase, cost_bps=cost_bps, quantiles=quantiles
    )
    if selected == daily.HORIZONS:
        return window
    with localcontext(RESEARCH_CONTEXT):
        return _with_horizons(factor, sessions, window, selected)
