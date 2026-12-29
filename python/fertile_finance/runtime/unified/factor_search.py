"""Select a factor definition and its forecast horizon on a common, purged prefix."""

from dataclasses import replace
from decimal import Decimal, localcontext
from functools import lru_cache
import re

from ...core.research_decimal import RESEARCH_CONTEXT
from ...domain.discrete_search import search
from ...domain.indicators import Indicator
from ...domain.research_diagnostics import _correlation, _rank
from ...domain.research_expression import Expression, NUMBER
from ...domain.research_targets import labels
from ...domain.strategy_lab import _text
from ..lab_files import digest
from .data import require
from .forms import exhibit, factor_value, numeric
from .ideas import Step, _step, expression, indicator, split_at, target_function


def _ancestors(idea):
    names = {idea.evaluate.factor}
    for step in reversed(idea.steps):
        if step.id in names:
            names.update(k for k in step.needs if "." not in k)
    return names


def _constants(tree, replacements):
    found = 0

    def update(node):
        nonlocal found
        if isinstance(node, str):
            if NUMBER.fullmatch(node):
                index = found
                found += 1
                return replacements.get(index, node)
            return node
        return [node[0], *(update(v) for v in node[1:])]

    result = update(tree)
    require(max(replacements) < found, "expression parameter index out of range")
    return result


def _configure(step, changes):
    params = {
        int(k.split(".")[2]): v
        for k, v in changes.items()
        if k.startswith("parameter.")
    }
    period = changes.get("period." + step.id)
    back = changes.get("lookback." + step.id)
    fn = step.compute
    if type(fn) is Indicator:
        require(back is None, "choose the indicator period")
        levels = list(fn.parameters)
        for j, value in params.items():
            require(j < len(levels), "unknown indicator parameter")
            levels[j] = value
        default = indicator(
            step.id, fn.op, *fn.inputs, period=fn.period, parameters=fn.parameters
        ).description
        return indicator(
            step.id,
            fn.op,
            *fn.inputs,
            period=period or fn.period,
            parameters=levels,
            version=step.version,
            description="" if step.description == default else step.description,
        )
    if type(fn) is Expression:
        require(
            params and period is None and back is None,
            "expression search requires a literal parameter",
        )
        return expression(
            step.id,
            _constants(fn.recipe()["tree"], params),
            unit=fn.unit,
            version=step.version,
            description=step.description,
        )
    require(
        back is not None and period is None and not params,
        "choose a local function lookback",
    )
    return replace(step, lookback=back)


def selected(idea, params):
    changes = {}
    for key, value in params.items():
        if key == "horizon":
            continue
        changes.setdefault(key.split(".")[1], {})[key] = value
    steps = [_configure(s, changes[s.id]) if s.id in changes else s for s in idea.steps]
    horizon = params.get("horizon", idea.evaluate.horizons[0])
    return replace(
        idea,
        steps=steps,
        evaluate=replace(idea.evaluate, horizons=(horizon,), factor_search=None),
    )


def validate(idea, spec):
    active = _ancestors(idea)
    steps = {s.id: s for s in idea.steps}
    for key, values in spec["space"].items():
        if key == "horizon":
            continue
        require(
            re.fullmatch(
                r"(?:(?:period|lookback)\.[a-z0-9_-]+|parameter\.[a-z0-9_-]+\.(?:0|[1-9][0-9]{0,2}))",
                key,
            ),
            "invalid factor dimension",
        )
        name = key.split(".")[1]
        require(
            name in active and isinstance(steps[name], Step),
            "search dimensions must feed the selected factor",
        )
        for value in values:
            _configure(steps[name], {key: value}).spec()
    for node in idea.steps:
        if (
            isinstance(node, Step)
            and type(node.compute) is Indicator
            and node.compute.op == "clip"
        ):
            low, high = node.compute.parameters
            minimums = spec["space"].get(f"parameter.{node.id}.0", [low])
            maximums = spec["space"].get(f"parameter.{node.id}.1", [high])
            require(
                max(map(Decimal, minimums)) < min(map(Decimal, maximums)),
                "clipping bounds would cross in a candidate",
            )


def _calendar(idea, spec, sessions, sources):
    # Propagate missing inputs through the longest causal dependency path.
    # A parameter-dependent missing result cannot silently change this sample.
    maximum = {
        k: max(v)
        for k, v in spec["space"].items()
        if k.startswith(("period.", "lookback."))
    }
    masks = {k: [v is not None for v in values] for k, values in sources.items()}
    for s in selected(idea, maximum).steps:
        if not isinstance(s, Step):
            continue
        chain = []
        run = 0
        for valid in zip(*(masks[key] for key in s.needs), strict=True):
            run = run + 1 if all(valid) else 0
            chain.append(run >= s.lookback)
        masks[s.id] = chain
    factor = idea.evaluate.factor
    needed = {factor}
    if not idea.evaluate.sparse:
        needed.update(
            name for rule in idea.evaluate.strategies for name in rule.factors
        )
    start = next(
        (j for j in range(len(sessions)) if all(masks[k][j] for k in needed)),
        len(sessions),
    )
    require(
        len(sessions) - start >= 9,
        "longest candidate warmup leaves too few observations",
    )
    bars = [bar for _, _, bar in sessions]
    cut = start + split_at(bars[start:], idea.evaluate.spec())
    longest = max(spec["space"].get("horizon", idea.evaluate.horizons[:1]))
    matched = [i for i in range(start, cut - longest + 1) if masks[factor][i]]
    return bars, start, cut, longest, matched


def _score(pairs, objective):
    x = [p[0] for p in pairs]
    y = [p[1] for p in pairs]
    ic = _correlation(x, y)
    rank_ic = _correlation(_rank(x), _rank(y))
    if callable(objective):
        with localcontext(RESEARCH_CONTEXT):
            measured = objective(tuple(pairs))
        value = numeric(measured) if measured is not None else None
    else:
        statistic = ic if objective in ("ic", "abs_ic") else rank_ic
        value = _text(
            abs(statistic)
            if statistic is not None and objective.startswith("abs_")
            else statistic
        )
    return dict(score=value, ic=_text(ic), rank_ic=_text(rank_ic), count=len(x))


def _fit(idea, spec, bars, sources, matched, last_signal):
    # bars ends at the final training settlement, sources at the last common
    # signal. Neither candidate generation nor objective functions see a suffix.
    active = _ancestors(idea)
    target = target_function(idea.evaluate.target)
    objective = idea.evaluate.factor_search.objective or "rank_ic"

    @lru_cache(maxsize=4)
    def outcomes(horizon):
        first = matched[0]
        end = matched[-1] + horizon + 1
        values = [v for _, v in labels(bars[first:end], 0, horizon, target)]
        return [values[i - first] for i in matched]

    @lru_cache(maxsize=4)
    def signals(params):
        trial = selected(idea, dict(params))
        data = dict(sources)
        for step in trial.steps:
            if step.id in active and isinstance(step, Step):
                data[step.id] = _step(step, data, last_signal + 1)
        return [data[idea.evaluate.factor][i] for i in matched]

    def measure(params):
        if len(matched) < spec["min_pairs"]:
            return dict(status="insufficient_pairs", score=None, count=len(matched))
        horizon = params.get("horizon", idea.evaluate.horizons[0])
        values = signals(tuple((k, v) for k, v in params.items() if k != "horizon"))
        count = len(values) - values.count(None)
        if count < len(matched):
            return dict(status="incomplete_pairs", score=None, count=count)
        pairs = [
            (Decimal(factor_value(x)), y)
            for x, y in zip(values, outcomes(horizon), strict=True)
        ]
        result = _score(pairs, objective)
        return dict(
            status="scored" if result["score"] is not None else "undefined", **result
        )

    return search(spec, measure)


def choose(idea, spec, prepared):
    sessions, sources, _ = prepared
    with localcontext(RESEARCH_CONTEXT):
        bars, start, cut, longest, matched = _calendar(idea, spec, sessions, sources)
        last = max(0, cut - longest)
        records, best, size = _fit(
            idea,
            spec,
            bars[: cut + 1],
            {k: v[: last + 1] for k, v in sources.items()},
            matched,
            last,
        )
    winner = records[best] if best is not None else None
    summary = dict(
        **spec,
        space_size=str(size),
        attempts=len(records),
        eligible=sum(r["score"] is not None for r in records),
        target="custom" if callable(idea.evaluate.target) else idea.evaluate.target,
        common_start=bars[start]["date"],
        training_through=bars[cut]["date"],
        validation_start=bars[cut + 1]["date"],
        last_signal=bars[matched[-1]]["date"] if matched else None,
        common_pairs=len(matched),
        signal_digest=digest([bars[i]["date"] for i in matched]),
        max_horizon=longest,
        evidence=digest(records),
        state="selected" if winner else "no_eligible",
        selected=winner,
    )
    return summary, records


def scored(idea, winner, summary, metrics, series):
    horizon = winner.evaluate.horizons[0]
    use_return = idea.evaluate.target == "return"
    rows = series[("labels_" if use_return else "target_labels_") + str(horizon)]
    y = "forward_return" if use_return else "target_value"
    pairs = [(Decimal(r["value"]), Decimal(r[y])) for r in rows]
    with localcontext(RESEARCH_CONTEXT):
        validation = (
            _score(pairs, idea.evaluate.factor_search.objective or "rank_ic")
            if len(pairs) >= 3
            else dict(count=len(pairs), score=None, ic=None, rank_ic=None)
        )
    summary.update(validation=validation, horizon=horizon)
    metrics["factor_search"] = summary


def report(metrics, series):
    s = metrics.get("factor_search")
    if not s:
        return []
    objective = s["objective"] if isinstance(s["objective"], str) else "自定义"
    v = s.get("validation", {})
    chosen = s.get("selected")
    note = "所有候选使用同一目标定义和同一训练日历，尾部按最长候选期限剔除。不同期限的相关性可比较，经济含义与重叠程度不同。自定义目标需自行确认可比。"
    if not chosen:
        note += "没有符合条件的候选，不进行验证或模拟交易。"
    items = [
        exhibit(
            title="因子选择与独立验证",
            kind="table",
            description=note,
            columns=[
                ("目标", "text"),
                ("分数", "text"),
                ("训练截至", "text"),
                ("共同样本", "count"),
                ("最低样本", "count"),
                ("最长预测期", "count"),
                ("选中序号", "count"),
                ("训练分数", "decimal"),
                ("验证样本", "count"),
                ("验证分数", "decimal"),
            ],
            rows=[
                [
                    s["target"],
                    objective,
                    s["training_through"],
                    s["common_pairs"],
                    s["min_pairs"],
                    s["max_horizon"],
                    chosen["number"] if chosen else None,
                    chosen["score"] if chosen else None,
                    v.get("count"),
                    v.get("score"),
                ]
            ],
        )
    ]
    fields = sorted(s["space"])
    if chosen:
        items.append(
            exhibit(
                title="冻结因子参数",
                kind="table",
                description="训练期确定评价期限及窗口，只有选中定义进入后续验证。",
                columns=[
                    ("参数", "text"),
                    ("取值", "decimal"),
                    ("验证期限", "count"),
                    ("验证 IC", "decimal"),
                    ("验证秩 IC", "decimal"),
                ],
                rows=[
                    [k, value, s["horizon"], v["ic"], v["rank_ic"]]
                    for k, value in chosen["parameters"].items()
                ],
            )
        )
    items.append(
        exhibit(
            title="因子训练搜索轨迹",
            kind="table",
            description=f"方法 {s['method']}，种子 {s['seed']}，共同起点 {s['common_start']}。未达到配对数、缺值或指标无定义时不参与选择。",
            columns=[
                ("序号", "count"),
                ("阶段", "text"),
                ("状态", "text"),
                ("样本", "count"),
                ("分数", "decimal"),
                *[(k, "decimal") for k in fields],
            ],
            rows=[
                [
                    r["number"],
                    r["phase"],
                    r["status"],
                    r["count"],
                    r["score"],
                    *[r["parameters"][k] for k in fields],
                ]
                for r in series["factor_search"]
            ],
        )
    )
    return items
