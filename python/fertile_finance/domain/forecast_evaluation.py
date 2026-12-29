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


def _calibration(output, pairs):
    """Group by the prediction alone, at most 20 groups, never splitting ties."""
    pairs.sort(key=lambda p: p[0])
    n = len(pairs)
    count = predicted = observed = 0
    threshold = 1
    for i, (estimate, actual) in enumerate(pairs, 1):
        predicted += estimate
        observed += actual
        count += 1
        if i < n and (estimate == pairs[i][0] or i * 20 < threshold * n):
            continue
        yield dict(
            output=output,
            count=count,
            predicted=_text(Decimal(predicted) / (nn.UNIT * count)),
            observed=_text(Decimal(observed) / (nn.UNIT * count)),
        )
        count = predicted = observed = 0
        threshold = i * 20 // n + 1


def explain(model, prices):
    """Scoring-suffix calibration and signed, leave-one-input-out changes in MAE.

    Each omitted input is set to the training mean in standardized units.
    All heads have the same (fractional) unit and receive equal weight. No
    examples from training, purge, selection or unpriced tails are included.
    """
    nn.validate(model)
    begin = model["train_bars"] + model["purge_bars"] + model["validation_bars"]
    h = model["horizon"]
    count = len(prices) - begin - h
    if count <= 0:
        return {}
    raw = nn._prices(prices)
    pairs = {k: [] for k in model["targets"]}
    outputs = [nn.TARGETS.index(k) for k in pairs]
    impacts = [0] * len(model["inputs"])
    for i in range(begin, len(prices) - h):
        features = nn._features(raw[i - model["warmup"] + 1 : i + 1])
        x = nn._transform(features, model["normalization"]["inputs"])
        predicted = nn._infer(model, x)
        path = nn._path(raw[i : i + h + 1])
        truth = [path[j] for j in outputs]
        for rows, estimate, actual in zip(
            pairs.values(), predicted, truth, strict=True
        ):
            rows.append((estimate, actual))
        error = sum(abs(a - b) for a, b in zip(predicted, truth, strict=True))
        for j in range(len(x)):
            # Zero in standardized space is the training mean, not a future average.
            masked = nn._infer(model, [*x[:j], 0, *x[j + 1 :]])
            changed = sum(abs(a - b) for a, b in zip(masked, truth, strict=True))
            impacts[j] += changed - error
    with localcontext(RESEARCH_CONTEXT):
        return dict(
            feature_importance=[
                dict(
                    feature=name,
                    importance=_text(Decimal(delta) / (nn.UNIT * count * len(outputs))),
                )
                for name, delta in zip(model["inputs"], impacts, strict=True)
            ],
            calibration_bins=[
                item
                for name, points in pairs.items()
                for item in _calibration(name, points)
            ],
        )
