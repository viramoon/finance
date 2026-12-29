"""Exact time-series diagnostics for close-time factors, evaluated on development only."""

from bisect import bisect_left
from collections.abc import Callable
from decimal import Decimal, localcontext
from heapq import merge, nsmallest
from statistics import mean, stdev

from ..core.research_decimal import RESEARCH_CONTEXT
from .strategy_lab import _text, _risk, _drawdowns
from .research_execution import compare as simulate
from .research_targets import labels

ZERO = Decimal(0)
ONE = Decimal(1)


def _rank(x):
    """One-based average ranks; ties are never ordered by future outcomes."""
    order = sorted(range(len(x)), key=x.__getitem__)
    ranks = [ZERO] * len(x)
    i = 0
    while i < len(x):
        j = i + 1
        while j < len(x) and x[order[j]] == x[order[i]]:
            j += 1
        for k in range(i, j):
            ranks[order[k]] = Decimal(i + 1 + j) / 2
        i = j
    return ranks


def _correlation(x, y):
    if len(x) < 2:
        return None
    a, b = mean(x), mean(y)
    left = [v - a for v in x]
    right = [v - b for v in y]
    scale = sum((v * v for v in left), ZERO) * sum((v * v for v in right), ZERO)
    if not scale:
        return None
    cov = sum(u * v for u, v in zip(left, right, strict=True))
    return min(ONE, max(-ONE, cov / scale.sqrt()))


def _bartlett(influence, lag, *, indices=None):
    # A signal affects lag + 1 consecutive bar positions. Integrate the
    # squared moving sum between entries and expirations in time order.
    # Absent signals have zero influence without increasing the sample size.
    ticks = range(len(influence)) if indices is None else indices
    arrivals = zip(ticks, influence, strict=True)
    departures = ((i + lag + 1, -x) for i, x in zip(ticks, influence, strict=True))
    total = window = ZERO
    last = 0
    for i, change in merge(arrivals, departures, key=lambda item: item[0]):
        if i > last:
            total += window * window * (i - last)
        window += change
        last = i
    return total / (lag + 1)


def _hac_average_t(x, lag, *, indices=None):
    """Bartlett HAC t for the *mean label return*, with lag at least overlap."""
    if len(x) < max(3, 2 * lag + 1):
        return None
    center = mean(x)
    u = [v - center for v in x]
    var = _bartlett(u, lag, indices=indices)
    return center * len(x) / var.sqrt() if var > 0 else None


def quantiles(values):
    values = sorted(values)
    return [values[(len(values) * i - 1) // 5] for i in range(1, 5)]


def _buckets(grouped):
    return [
        dict(bucket=i + 1, count=len(b), mean_return=_text(mean(b)) if b else None)
        for i, b in enumerate(grouped)
    ]


def _forward(
    rows, name, split, horizon, *, complete=False, target: str | Callable = "return"
):
    def value(row):
        fields = row["factors"]
        if fields[name] is None or complete and None in fields.values():
            return None
        return Decimal(fields[name])

    training = [v for row in rows[:split] if (v := value(row)) is not None]
    if not training:
        raise ValueError("no valid training signals")
    cuts = quantiles(training)
    paired = []
    indices = []
    grouped = [[] for _ in range(5)]
    for i, y in labels(rows, split, horizon, target):
        x = value(rows[i])
        if x is None:
            continue
        k = bisect_left(cuts, x)
        grouped[k].append(y)
        indices.append(i)
        paired.append((x, y, k))
    return cuts, grouped, paired, indices


def horizon_groups(rows, name, split, horizon):
    with localcontext(RESEARCH_CONTEXT):
        _, groups, _, _ = _forward(rows, name, split, horizon, complete=True)
        return _buckets(groups)


def _series(returns):
    wealth = peak = ONE
    out = []
    for v in returns:
        wealth *= ONE + v
        peak = max(wealth, peak)
        out.append([_text(wealth - ONE), _text(ONE - wealth / peak)])
    return out


def thin(rows, limit=120):
    """Evenly spaced exact samples including both endpoints; metrics use all rows."""
    if len(rows) <= limit:
        return rows
    return [rows[i * (len(rows) - 1) // (limit - 1)] for i in range(limit)]


def _stamp(field, stamp):
    result = {field: stamp[:10]}
    if len(stamp) > 10:
        result["at" if field == "date" else field + "_at"] = stamp
    return result


def curve_sample(curve, boundary, limit):
    """Always retain the initial close, both sides of the split and final settlement."""
    if len(curve) <= limit:
        return curve

    def key(p):
        return p.get("at", p["date"])

    i = next(i for i, p in enumerate(curve) if key(p) == boundary)
    chosen = {0, i - 1, i, len(curve) - 1}
    others = [j for j in range(len(curve)) if j not in chosen]
    n = limit - len(chosen)
    chosen.update(others[(2 * j + 1) * len(others) // (2 * n)] for j in range(n))
    return [curve[j] for j in sorted(chosen)]


def equity_view(rows, trace, split, *, private=None):
    """Whole-window mark-to-market and independent primary buy-and-hold, both from close zero."""
    boundary = rows[split + 1]["date"]
    with localcontext(RESEARCH_CONTEXT):
        initial = Decimal(rows[0]["close"])
        values = _series([ZERO] + [t.change for t in trace])
        curve = [
            dict(
                **_stamp("date", bar["date"]),
                total_return=change,
                drawdown=depth,
                benchmark_return=_text(Decimal(bar["close"]) / initial - ONE),
            )
            for bar, (change, depth) in zip(rows, values, strict=True)
        ]
    if private is not None:
        private.append(curve)
    return dict(
        equity_curve=curve_sample(curve, boundary, 1500), validation_start=boundary[:10]
    )


def describe_trace(trace, split):
    """The validation funnel, stops and path come from the actual evaluator loop."""
    with localcontext(RESEARCH_CONTEXT):
        val = trace[split:]
        curves = _series([t.change for t in val])
        path = [
            dict(date=t.date, total_return=r, drawdown=d)
            for t, (r, d) in zip(val, curves, strict=True)
        ]
        parts = []
        n = min(len(val), 3)
        for i in range(n):
            seq = val[i * len(val) // n : (i + 1) * len(val) // n]
            parts.append(
                dict(
                    **_stamp("start", seq[0].date),
                    **_stamp("end", seq[-1].date),
                    trades=sum(t.funded for t in seq),
                    total_return=_text(_drawdowns([t.change for t in seq])[0] - ONE),
                )
            )
        summary = dict(
            stops=sum(t.stopped for t in val),
            funnel=dict(
                periods=len(val),
                passed_gates=sum(t.passed_gates for t in val),
                passed_score=sum(t.passed_score for t in val),
                funded=sum(t.funded for t in val),
            ),
            segments=parts,
            curve=thin(path),
        )
        return summary, path


def _distribution(x):
    if not x:
        return {"count": 0}
    x = sorted(x)
    return dict(
        count=len(x),
        mean=_text(mean(x)),
        stdev=_text(stdev(x)) if len(x) > 1 else None,
        positive=_text(Decimal(sum(v > 0 for v in x)) / len(x)),
        minimum=_text(x[0]),
        p05=_text(x[(5 * len(x) - 1) // 100]),
        median=_text((x[len(x) // 2] + x[(len(x) - 1) // 2]) / 2),
        p95=_text(x[(95 * len(x) - 1) // 100]),
        maximum=_text(x[-1]),
    )


def _factor_stats(
    rows,
    name,
    split,
    horizons,
    annual_periods,
    *,
    target: str | Callable = "return",
    observations=False,
    single=False,
):
    metrics = {}
    series = {}
    val_n = len(rows) - split - 1
    for h in sorted(set(horizons) if single else {1, *horizons}):
        cuts, groups, pairs, indices = _forward(rows, name, split, h, target=target)
        x = [v for v, _, _ in pairs]
        y = [v for _, v, _ in pairs]
        spread = (
            mean(groups[-1]) - mean(groups[0]) if groups[-1] and groups[0] else None
        )
        by_group: list[dict] = [
            {**s, **_distribution(g)}
            for s, g in zip(_buckets(groups), groups, strict=True)
        ]
        metrics[str(h)] = dict(
            count=len(pairs),
            signals=val_n + 1,
            unpriced_tail=min(h, val_n + 1),
            extra_unpriced=min(h - 1, val_n),
            missing_labels=max(0, val_n + 1 - h) - len(pairs),
            overlapping=h > 1,
            ic=_text(_correlation(x, y)),
            rank_ic=_text(_correlation(_rank(x), _rank(y))),
            mean_return_t_hac=_text(_hac_average_t(y, h - 1, indices=indices)),
            hac_lag=h - 1,
            factor=_distribution(x),
            forward_return=_distribution(y),
            high_minus_low=_text(spread),
            spread_interval=spread_interval(pairs, h, indices=indices),
            cuts=[_text(c) for c in cuts],
            groups=by_group,
        )
        series[f"labels_{h}"] = [
            dict(
                signal=rows[i]["date"],
                exit=rows[i + h]["date"],
                value=_text(a),
                forward_return=_text(b),
                bucket=k + 1,
            )
            for i, (a, b, k) in zip(indices, pairs, strict=True)
        ]
        if target != "return":
            # A volatility or drawdown label is not a return. Never compound it.
            entry = metrics[str(h)]
            entry["forward_target"] = entry.pop("forward_return")
            entry["mean_target_t_hac"] = entry.pop("mean_return_t_hac")
            for group in entry["groups"]:
                group["mean_target"] = group.pop("mean_return")
            for point in series[f"labels_{h}"]:
                point["target_value"] = point.pop("forward_return")
            continue
        if not observations and (h == 1 or single):
            series["rolling_ic"] = [
                [
                    rows[indices[i] + h]["date"],
                    _text(_correlation(x[i - 59 : i + 1], y[i - 59 : i + 1])),
                ]
                for i in range(59, len(y))
            ]
        if observations or h != 1:
            continue
        # Compound only non-overlapping one-session legs. Flat when outside a bucket.
        by_day = []
        for k in range(5):
            legs = [ZERO] * val_n
            for i, (_, v, bucket) in zip(indices, pairs, strict=True):
                if bucket == k:
                    legs[i - split] = v
            by_group[k]["risk"] = _risk(legs, annual_periods) if groups[k] else None
            by_day.append(_series(legs))
        series["groups"] = [
            [
                rows[i + split + 1]["date"],
                *[by_day[k][i][0] if groups[k] else None for k in range(5)],
            ]
            for i in range(val_n)
        ]
        series["intraday"] = _series([v for _, v in labels(rows, split, 1, "return")])
    return metrics, series


def _extremes(days, deltas):
    """Removal changes only the attribution sample, never the realized trading path."""
    n = len(deltas)
    ranked = nsmallest(5, range(n), key=lambda i: (-abs(deltas[i]), i))

    def without(k):
        if n <= k:
            return None
        omitted = set(ranked[:k])
        return _text(mean(v for i, v in enumerate(deltas) if i not in omitted))

    return dict(
        largest=[
            dict(
                date=days[i]["date"],
                signal_date=days[i].get("signal_date"),
                difference=_text(deltas[i]),
                contribution=_text(deltas[i] / n),
            )
            for i in ranked
        ],
        without={str(k): without(k) for k in (1, 3, 5)},
    )


def _fee_grid(
    rows, split, annual_periods, configs, panels, costs, focus, holdings, sparse
):
    """Reuse full engine stress runs, keeping only the current pair in memory."""
    sensitivity: list[list[dict]] = [[] for _ in configs]
    contrasts = []

    def run(i, fee):
        trace = []
        result = simulate(
            panels[i],
            {**configs[i], "cost_bps": fee},
            annual_periods=annual_periods,
            validation_split=split,
            trace=trace,
            holding_bars=holdings[i],
            sparse=sparse,
            minute=len(rows[0]["date"]) > 10,
        )
        sensitivity[i].append({"cost_bps": fee, **result["validation_metrics"]})
        return [
            dict(date=t.date, signal_date=rows[k]["date"], net_return=t.change)
            for k, t in enumerate(trace[split:], split)
        ]

    for fee in costs:
        current = run(focus, fee)
        for j in range(len(configs)):
            if j == focus:
                continue
            deltas = _daily_deltas(current, run(j, fee), 5)
            center = mean(deltas)
            contrasts.append(
                dict(
                    current=focus,
                    prior=j,
                    cost_bps=fee,
                    current_return=sensitivity[focus][-1]["total_return"],
                    prior_return=sensitivity[j][-1]["total_return"],
                    **_interval(center, [v - center for v in deltas], 5),
                    extremes=_extremes(current, deltas),
                )
            )
    return sensitivity, contrasts


def analyze(
    rows,
    name,
    split,
    horizons,
    annual_periods,
    configs,
    traces,
    *,
    costs,
    panels,
    holdings,
    single=False,
    sparse=False,
    focus=0,
):
    """Full local result. All fitted quantities precede validation decisions.

    The intraday reference is cost-free for factor diagnostics. The matched
    control is passed as a normal cost-bearing trial. Never annualize overlapping
    labels or turn an empty high/low group into a zero spread.
    """
    with localcontext(RESEARCH_CONTEXT):
        metrics, series = _factor_stats(
            rows, name, split, horizons, annual_periods, single=single
        )
        if not (
            len(configs) == len(panels) == len(traces) and 0 <= focus < len(configs)
        ):
            raise ValueError("invalid cost comparison grid")
        sensitivity, contrasts = _fee_grid(
            rows, split, annual_periods, configs, panels, costs, focus, holdings, sparse
        )
        breakdown = []
        paths = []
        score_stats = []
        for trace, bars in zip(traces, holdings, strict=True):
            training = sorted(t.score for t in trace[:split] if t.score is not None)
            cuts = quantiles(training) if len(training) >= 5 else []
            buckets = [[] for _ in range(5)]
            if cuts:
                for t, r in zip(trace[split:], rows[split + 1 :], strict=True):
                    if t.score is not None:
                        buckets[bisect_left(cuts, t.score)].append(
                            Decimal(r["close"]) / Decimal(r["open"]) - ONE
                        )
            score_stats.append(
                dict(
                    training_count=len(training),
                    gated_out=sum(t.score is None for t in trace[split:]),
                    cuts=[_text(c) for c in cuts],
                    groups=_buckets(buckets) if cuts else [],
                )
            )
            val = trace[split:]
            paths.append(describe_trace(trace, split)[1])
            active = [t.trade_change for t in val if t.trade_change is not None]
            wins = sum((v for v in active if v > 0), ZERO)
            losses = -sum((v for v in active if v < 0), ZERO)
            breakdown.append(
                dict(
                    trades=len(active),
                    win_rate=_text(Decimal(sum(v > 0 for v in active)) / len(active))
                    if active
                    else None,
                    profit_factor=_text(wins / losses) if losses else None,
                    mean_exposure=_text(mean(t.exposure for t in val)),
                    turnover_two_way=_text(sum((t.turnover for t in val), ZERO)),
                    cost_two_way=_text(sum((t.commission for t in val), ZERO)),
                    returns=_distribution(active),
                    holding_bars=bars,
                    bars_held=sum(t.held for t in val),
                    purged=sum(t.purged for t in val),
                    missing_signals=sum(t.missing for t in val),
                    gaps=sum(t.exit_reason == "gap" for t in val),
                )
            )
        series["strategies"] = paths
        series["daily"] = [
            daily_path(trace, split, rows[split]["date"]) for trace in traces
        ]
        return {
            "horizons": metrics,
            "trade_stats": breakdown,
            "score_groups": score_stats,
            "comparisons": [
                dict(current=i, prior=j, **paired_returns(current, prior))
                for i, current in enumerate(series["daily"])
                for j, prior in enumerate(series["daily"][:i])
            ],
            "cost_sensitivity": sensitivity,
            "cost_comparisons": contrasts,
            "training_signals": split,
            "validation_periods": len(rows) - 1 - split,
        }, series


def _interval(center, influence, lag, *, indices=None):
    """Approximate 95% HAC interval for a prespecified contrast; no search correction."""
    n = len(influence)
    if n < max(10, 2 * lag + 1):
        return {
            "mean": _text(center),
            "low": None,
            "high": None,
            "count": n,
            "lag": lag,
        }
    total = _bartlett(influence, lag, indices=indices)
    width = Decimal("1.96") * max(total, ZERO).sqrt() / n
    return dict(
        mean=_text(center),
        low=_text(center - width),
        high=_text(center + width),
        count=n,
        lag=lag,
    )


def spread_interval(pairs, horizon, *, indices=None):
    """Difference of two conditional means on an unchanged time axis."""
    high = [y for _, y, k in pairs if k == 4]
    low = [y for _, y, k in pairs if k == 0]
    if not high or not low:
        return None
    a, b = mean(high), mean(low)
    influence = [
        (y - a) * len(pairs) / len(high)
        if k == 4
        else -(y - b) * len(pairs) / len(low)
        if k == 0
        else ZERO
        for _, y, k in pairs
    ]
    interval = _interval(a - b, influence, max(5, horizon - 1), indices=indices)
    if min(len(high), len(low)) < 5:
        interval.update(low=None, high=None)
    return interval


def _daily_deltas(current, prior, lag):
    if type(lag) is not int or not 0 <= lag <= 365:
        raise ValueError("invalid HAC lag")
    if not current or [x["date"] for x in current] != [x["date"] for x in prior]:
        raise ValueError("paired returns require the same ordered validation dates")
    if [x.get("signal_date") for x in current] != [x.get("signal_date") for x in prior]:
        raise ValueError("different signal dates")
    return [
        Decimal(a["net_return"]) - Decimal(b["net_return"])
        for a, b in zip(current, prior, strict=True)
    ]


def paired_returns(current, prior, *, lag=5):
    """Do not hide a changed validation window by silently taking its intersection."""
    with localcontext(RESEARCH_CONTEXT):
        deltas = _daily_deltas(current, prior, lag)
        center = mean(deltas)
        interval = _interval(center, [v - center for v in deltas], lag)
        # Compare actual funding, not non-zero returns. A flat trade is still an entry.
        names = {
            (True, True): "both",
            (False, False): "neither",
            (True, False): "current_only",
            (False, True): "prior_only",
        }
        summary = {}
        for flags, label in names.items():
            subset = [
                (a["date"], delta, a.get("signal_date"))
                for a, b, delta in zip(current, prior, deltas, strict=True)
                if (a["funded"], b["funded"]) == flags
            ]
            summary[label] = dict(
                count=len(subset),
                contribution=_text(sum((x[1] for x in subset), ZERO) / len(deltas)),
                examples=[
                    dict(date=d, signal_date=s, exit_date=d, net_change=_text(v))
                    for d, v, s in subset[:5]
                ],
            )
        return {**interval, "entries": summary}


def daily_path(trace, split, first_signal):
    """One daily path format for named factor trials and approved catalog replays."""
    return [
        dict(
            date=t.date,
            signal_date=trace[i - 1].date if i > split else first_signal,
            score=_text(t.score),
            net_return=_text(t.change),
            funded=t.funded,
            exposure=_text(t.exposure),
            stopped=t.stopped,
            held=t.held,
            closed=t.closed,
            trade_return=_text(t.trade_change),
            turnover=_text(t.turnover),
            fee_fraction=_text(t.commission),
            exit_reason=t.exit_reason,
            missing_signal=t.missing,
            purged=t.purged,
        )
        for i, t in enumerate(trace[split:], split)
    ]


def paired_segments(current, prior, *, segments=2, lag=5):
    """Preserve both signal and settlement calendars. Partition only after aligning."""
    if type(segments) is not int or not 1 <= segments <= min(len(current), 32):
        raise ValueError("invalid segment count")
    if [t["signal_date"] for t in current] != [t["signal_date"] for t in prior]:
        raise ValueError("different signal dates")

    def contrast(a, b):
        return dict(
            first_signal=a[0]["signal_date"],
            first_settlement=a[0]["date"],
            end=a[-1]["date"],
            **paired_returns(a, b, lag=lag),
        )

    summary = contrast(current, prior)
    with localcontext(RESEARCH_CONTEXT):
        summary["extremes"] = _extremes(current, _daily_deltas(current, prior, lag))
    n = len(current)
    edges = [n * i // segments for i in range(segments + 1)]
    return {
        **summary,
        "segments": [
            contrast(current[a:b], prior[a:b])
            for a, b in zip(edges[:-1], edges[1:], strict=True)
        ],
    }


def cross_section(observations):
    """Compare the same completed forecast window across distinct instruments."""
    points = [(Decimal(r["value"]), Decimal(r["target"])) for r in observations]
    if len(points) < 2:
        raise ValueError("need at least two instruments")
    x = [v for v, _ in points]
    y = [v for _, v in points]
    lo, hi = min(x), max(x)
    # Break no tie by order or by a future outcome. With two observations
    # non-constant sample correlations would be identically +1 or -1.
    upper = [value for signal, value in points if signal == hi]
    lower = [value for signal, value in points if signal == lo]
    with localcontext(RESEARCH_CONTEXT):
        return dict(
            high_minus_low=_text(mean(upper) - mean(lower)) if lo != hi else None,
            ic=_text(_correlation(x, y)) if len(x) >= 3 else None,
            rank_ic=_text(_correlation(_rank(x), _rank(y))) if len(x) >= 3 else None,
        )
