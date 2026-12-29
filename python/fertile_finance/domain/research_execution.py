"""Pure, non-overlapping, long-or-cash multi-bar accounting.

Research comparisons produce no binding, order or activation handle. The separate
next_decision call reuses their causal history for a vetted runtime selection.
"""

from dataclasses import dataclass
from decimal import Decimal, localcontext

from ..core.research_decimal import RESEARCH_CONTEXT
from .strategy_lab import (
    Adjustment,
    Period,
    _Bar,
    _Kelly,
    _Rules,
    _diagnostics,
    _decision,
    _order,
    _parse,
    _period_return,
    _prepare,
    _risk,
    evaluate,
)

ZERO = Decimal(0)
ONE = Decimal(1)


@dataclass(frozen=True, slots=True)
class _Position:
    start: int
    through: int
    equity: Decimal
    budget: Decimal
    basis: Decimal
    stop: Decimal

    def mark(self, fill: _Bar, index, rules: _Rules, previous, equity):
        breached = rules.stop > 0 and fill.low <= self.stop
        closing = breached or index == self.through
        entering = index == self.start
        # A resting stop through an overnight gap fills at the inferior open.
        exit_price = min(self.stop, fill.opening) if breached else fill.close
        reason = (
            ("gap" if fill.opening < self.stop else "stop")
            if breached
            else ("expiry" if closing else None)
        )
        if entering and closing:
            net, _ = _period_return(rules, fill)
        else:
            net = (
                exit_price * (ONE - rules.fee if closing else ONE) - self.basis
            ) / self.basis
        weight = self.budget / self.equity
        total = weight * net
        marked = self.equity * (ONE + total)
        if marked <= 0:
            raise ValueError("equity exhausted")
        change = total if entering else (marked - equity) / equity
        turnover = ZERO
        if entering:
            turnover += weight / (ONE + rules.fee)
        if closing:
            turnover += (
                (weight + total) / (ONE - rules.fee)
                if entering
                else self.budget * exit_price / self.basis / equity
            )
        exposure = weight if entering else self.budget * previous / self.basis / equity
        return marked, change, exposure, turnover, net, total, reason


def _simulate(bars, rules, split, holding_bars, *, history=None):
    """The last training fill is bars[split]. Validation starts with no open position."""
    if type(holding_bars) is not int or not 1 <= holding_bars <= 100000:
        raise ValueError("expected 1–100000 holding bars")
    history = history if history is not None else _Kelly()
    equity = rules.cash
    position = None
    trace = []
    for i, signal in enumerate(bars[:-1]):
        score, budget = _order(rules, signal, equity, history, Adjustment())
        passed = score is not None and score > rules.threshold
        purged = funded = held = False
        change = exposure = turnover = ZERO
        exit_reason = trade_change = None
        if position is None and passed:
            # Even a stopped trade might have lasted the full interval. Never
            # use its future low to decide whether it can enter before a split.
            purged = i + holding_bars > (split if i < split else len(bars) - 1)
            if not purged and (budget > 0 or i < split):
                opening = bars[i + 1].opening
                with localcontext(RESEARCH_CONTEXT) as ctx:
                    ctx.prec = 96
                    basis = opening * (ONE + rules.fee)
                    stop = opening * (ONE - rules.stop)
                position = _Position(
                    i + 1, i + holding_bars, equity, budget, basis, stop
                )
                funded = budget > 0
        if position is not None:
            held = position.budget > 0
            equity, change, exposure, turnover, net, total, reason = position.mark(
                bars[i + 1], i + 1, rules, signal.close, equity
            )
            if reason is not None:
                if i < split:
                    # Observe completed counterfactual positions during Kelly warmup.
                    history.observe(net)
                if held:
                    trade_change = total
                    exit_reason = reason
                position = None
        trace.append(
            Period(
                date=bars[i + 1].day,
                passed_gates=score is not None,
                passed_score=passed,
                funded=funded,
                stopped=exit_reason in ("stop", "gap"),
                change=change,
                exposure=exposure,
                score=score,
                held=held,
                closed=exit_reason is not None,
                trade_change=trade_change,
                turnover=turnover,
                commission=turnover * rules.fee,
                exit_reason=exit_reason,
                missing=not signal.available,
                purged=purged,
            )
        )
    return trace


def _summary(trace, annual_periods):
    return {
        **_risk([p.change for p in trace], annual_periods),
        "trades": sum(p.funded for p in trace),
    }


def compare(
    rows,
    config,
    *,
    annual_periods,
    validation_split=None,
    trace=None,
    holding_bars=1,
    sparse=False,
    minute=False,
    fitting=False,
) -> dict:
    """Fit a training prefix, or score a declared rule with a frozen Kelly estimator."""
    if type(holding_bars) is not int or not 1 <= holding_bars <= 100000:
        raise ValueError("invalid holding period")
    if any(type(v) is not bool for v in (sparse, minute, fitting)):
        raise ValueError("invalid research settings")
    if not fitting and not sparse and not minute and holding_bars == 1:
        return evaluate(
            rows,
            config,
            annual_periods=annual_periods,
            validation_split=validation_split,
            trace=trace,
        )
    if type(annual_periods) is not int or not 1 <= annual_periods <= (
        1000000 if minute else 366
    ):
        raise ValueError("invalid periods per year")
    with localcontext(RESEARCH_CONTEXT):
        names, bars = _prepare(rows, minute=minute, sparse=sparse, fitting=fitting)
        if fitting:
            if validation_split is not None:
                raise ValueError("supply training data only")
            split = len(bars) - 1
        else:
            split = (
                7 * (len(bars) - 1) // 10
                if validation_split is None
                else validation_split
            )
            if type(split) is not int or not 5 <= split <= len(bars) - 2:
                raise ValueError("insufficient training or validation observations")
        records = _simulate(bars, _parse(config, len(names)), split, holding_bars)
        if trace is not None:
            trace.extend(records)
        total = _summary(records, annual_periods)
        if fitting:
            return total
        val = _summary(records[split:], annual_periods)
        return dict(
            metrics=total,
            validation_metrics=val,
            validation_sharpe=val["sharpe"] if val["trades"] else None,
            factors=_diagnostics(names, bars, split),
            training_periods=split,
            validation_periods=len(records) - split,
            stops=sum(p.stopped for p in records),
        )


def training_evaluator(rows, *, annual_periods, sparse, minute):
    """Prepare the physical training slice once. No validation rows or labels are retained."""
    if type(annual_periods) is not int or not 1 <= annual_periods <= (
        1000000 if minute else 366
    ):
        raise ValueError("invalid periods per year")
    names, bars = _prepare(rows, sparse=sparse, minute=minute, fitting=True)

    def measure(config, holding_bars):
        with localcontext(RESEARCH_CONTEXT):
            periods = _simulate(
                bars, _parse(config, len(names)), len(bars) - 1, holding_bars
            )
            return _summary(periods, annual_periods)

    return measure


def next_decision(
    rows, config, *, training_periods, holding_bars, equity, sparse=False, minute=False
):
    """Use the exact frozen training simulation. Actual positions remain with the caller."""
    with localcontext(RESEARCH_CONTEXT):
        names, bars = _prepare(rows, minute=minute, sparse=sparse)
        rules = _parse(config, len(names))
        if not (
            type(training_periods) is int
            and 5 <= training_periods <= len(bars) - 2
            and isinstance(equity, Decimal)
            and equity.is_finite()
            and equity > 0
        ):
            raise ValueError("expected frozen training boundary and positive equity")
        history = _Kelly()
        if rules.sizing in ("kelly", "half_kelly"):
            _simulate(
                bars[: training_periods + 1],
                rules,
                training_periods,
                holding_bars,
                history=history,
            )
        return _decision(rules, bars[-1], equity, history, Adjustment())
