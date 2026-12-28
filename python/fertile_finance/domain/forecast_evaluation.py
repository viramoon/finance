"""Score a frozen development forecast against causal, same-horizon benchmarks."""

from decimal import Decimal, localcontext
from statistics import mean

from ..core.research_decimal import RESEARCH_CONTEXT
from . import hosted_neural as nn
from .research_diagnostics import _rank, _correlation, _interval, _distribution
from .strategy_lab import _text


def _errors(values, observed):
    error = [x - y for x, y in zip(values, observed, strict=True)]
    return dict(
        mae=_text(mean(map(abs, error))),
        rmse=_text(mean(v * v for v in error).sqrt()),
        bias=_text(mean(error)),
        rank_ic=_text(_correlation(_rank(values), _rank(observed))),
        ic=_text(_correlation(values, observed)),
        absolute_error=_distribution(list(map(abs, error))),
    )


def _compare(rows, h):
    actual = [Decimal(v["actual"]) for v in rows]
    net = [Decimal(v["forecast"]) for v in rows]
    reference = [Decimal(v["baseline"]) for v in rows]
    delta = [
        abs(v - y) - abs(b - y) for v, b, y in zip(net, reference, actual, strict=True)
    ]
    center = mean(delta)
    return dict(
        count=len(rows),
        start=rows[0]["signal"],
        end=rows[-1]["signal"],
        last_outcome=rows[-1]["exit"],
        forecast=_errors(net, actual),
        baseline=_errors(reference, actual),
        mae_difference=_interval(center, [v - center for v in delta], max(h - 1, 5)),
        win_rate=_text(Decimal(sum(v < 0 for v in delta)) / len(delta)),
        ties=sum(v == 0 for v in delta),
    )


def score_forecasts(model, prices, dates, *, baseline_window):
    """Mean of the most recent fully realized targets (window=1 is persistence).

    The suffix is scored only after *all* model selection. Keep unpriced predictions
    for inspection and pair all loss comparisons on identical signal/outcome dates.
    """
    h = model["horizon"]
    begin = model["train_bars"] + model["purge_bars"] + model["validation_bars"]
    if (
        type(baseline_window) is not int
        or not 1 <= baseline_window <= begin - h + 1
        or len(prices) != len(dates)
        or len(prices) - begin - h < 2
        or any(a >= b for a, b in zip(dates, dates[1:]))
    ):
        raise ValueError("invalid forecast or baseline window")
    with localcontext(RESEARCH_CONTEXT):
        forecasts = [
            nn.predict(model, prices[i - model["warmup"] + 1 : i + 1])
            for i in range(begin, len(prices))
        ]
        outcomes = [nn.realized(prices[i : i + h + 1]) for i in range(len(prices) - h)]
        results, paths = {}, {}
        for target in model["targets"]:
            series = []
            total = Decimal(0)
            sums = [total]
            for observation in outcomes:
                total += Decimal(observation[target])
                sums.append(total)
            differences = []
            for t, prediction in enumerate(forecasts, begin):
                # The latest known horizon-h label was predicted at t-h.
                stop = t - h + 1
                ref = (sums[stop] - sums[stop - baseline_window]) / baseline_window
                row = dict(
                    signal=dates[t],
                    forecast=prediction[target],
                    baseline=_text(ref),
                    exit=None,
                    actual=None,
                    error_difference=None,
                    trailing_mae_difference=None,
                )
                if t + h < len(prices):
                    y = Decimal(outcomes[t][target])
                    delta = abs(Decimal(prediction[target]) - y) - abs(ref - y)
                    differences.append(delta)
                    row.update(
                        exit=dates[t + h],
                        actual=outcomes[t][target],
                        error_difference=_text(delta),
                        trailing_mae_difference=_text(mean(differences[-30:]))
                        if len(differences) >= 30
                        else None,
                    )
                series.append(row)
            scored = series[:-h]
            middle = len(scored) // 2
            results[target] = dict(
                overall=_compare(scored, h),
                first_half=_compare(scored[:middle], h),
                second_half=_compare(scored[middle:], h),
                unpriced_tail=h,
                signals=len(series),
                overlapping=h > 1,
            )
            paths[target] = series
        return results, paths


def pair_forecasts(paths, previous, horizon):
    """Reuse the loss contrast, with prior forecasts as the same-day control."""
    if set(paths) != set(previous):
        raise ValueError("different prediction targets")
    results = {}
    with localcontext(RESEARCH_CONTEXT):
        for target, current in paths.items():
            prior = previous[target]
            shared = ("signal", "exit", "actual", "baseline")
            if len(current) != len(prior) or any(
                a[k] != b[k]
                for a, b in zip(current, prior, strict=True)
                for k in shared
            ):
                raise ValueError("prediction clocks, outcomes or benchmark changed")
            pairs = [
                dict(a, baseline=b["forecast"])
                for a, b in zip(current, prior, strict=True)
                if a["actual"] is not None
            ]
            mid = len(pairs) // 2
            results[target] = dict(
                overall=_compare(pairs, horizon),
                first_half=_compare(pairs[:mid], horizon),
                second_half=_compare(pairs[mid:], horizon),
            )
    return results
