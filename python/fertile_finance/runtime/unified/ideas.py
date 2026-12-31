"""Local declarative factor graphs. Only functions supplied by the researcher run here."""

from dataclasses import dataclass, field, replace
from collections.abc import Mapping
from decimal import Decimal, localcontext
from types import MappingProxyType
from typing import Callable

from ...core.research_decimal import RESEARCH_CONTEXT
from ...domain.indicators import Indicator
from ...domain.research_expression import Expression
from ...domain.research_diagnostics import quantiles, thin, _factor_stats
from ...domain.research_targets import TARGETS
from ...domain.strategy_lab import _decimal, _text, validate_config
from ..lab_files import digest
from .data import (
    DAY,
    SECOND,
    PRICE,
    Demand,
    Source,
    Query,
    require,
    utc,
    day_ns,
    parse_utc,
)
from .predictions import Forecast, values as forecast_values
from .presentation import paired_description
from .search import Search
from .forms import (
    config,
    exhibit,
    factor_value,
    fingerprint,
    report_identity,
    numeric,
    plain,
    reference,
    slug,
    trial_spec,
)


@dataclass(frozen=True)
class Step:
    """One versioned intermediate function over declared past and current inputs."""

    id: str
    compute: Callable
    needs: list[str]
    lookback: int = 1
    version: str = "1"
    description: str = ""

    def spec(self):
        require(
            1 <= len(self.needs) <= 64 and len(set(self.needs)) == len(self.needs),
            "expected distinct step inputs",
        )
        require(
            type(self.lookback) is int and 1 <= self.lookback <= 100_000,
            "invalid step lookback",
        )
        recipe = None
        if type(self.compute) in (Indicator, Expression):
            require(
                self.needs == list(self.compute.inputs)
                and self.lookback == self.compute.lookback,
                "indicator definition differs from declared inputs",
            )
            recipe = self.compute.recipe()
        return {
            **reference(self.id, self.version),
            "needs": list(self.needs),
            "lookback": self.lookback,
            "algorithm": digest(recipe) if recipe else fingerprint(self.compute),
            **({"recipe": recipe} if recipe else {}),
            "description": plain(self.description, 512, empty=True),
        }


def _indicator_note(fn):
    title = f"{fn.op}({fn.period})"
    note = title + (" · " + ", ".join(fn.parameters) if fn.parameters else "")
    if len(note) > 512:
        return title + " · 参数另见指标参数表", fn.parameters
    return note, ()


def indicator(name, op, *inputs, period=1, parameters=(), version="1", description=""):
    """A versioned, built-in Step. Period counts changes for lag/return/volatility/RSI/ATR."""
    fn = Indicator(op, tuple(inputs), period, tuple(numeric(v) for v in parameters))
    note, _ = _indicator_note(fn)
    return Step(name, fn, list(inputs), fn.lookback, version, description or note)


def expression(name, tree, *, unit="ratio", version="1", description=""):
    """Create a replayable scalar step. Use indicator steps for lagged inputs."""
    fn = Expression(tree, unit)
    return Step(
        name, fn, list(fn.inputs), 1, version, description or "formula · " + unit
    )


@dataclass(frozen=True)
class Strategy:
    """Extra strategy comparison over named intermediates on the common calendar."""

    label: str
    factors: tuple[str, ...]
    settings: dict
    primary_factor: str | None = None
    inherited: tuple[str, ...] = ()
    holding_bars: int | None = None

    def spec(self, defaults=None):
        require(
            self.holding_bars is None
            or type(self.holding_bars) is int
            and 1 <= self.holding_bars <= 100000,
            "invalid strategy holding period",
        )
        params = dict(self.settings)
        if defaults:
            params.update({k: defaults[k] for k in self.inherited})
        validate_config(params, len(self.factors))
        require(
            self.primary_factor is None or self.primary_factor in self.factors,
            "primary factor is not in strategy inputs",
        )
        require(len(set(self.factors)) == len(self.factors), "duplicate strategy input")
        return dict(
            label=plain(self.label, 96),
            factors=list(self.factors),
            settings=params,
            primary_factor=self.primary_factor,
            **(
                {"holding_bars": self.holding_bars}
                if self.holding_bars is not None
                else {}
            ),
        )


def strategy(label, weights, *, primary_factor=None, holding_bars=None, **options):
    """Named linear weights, optional sequential gates or network. No hidden factor order."""
    require(isinstance(weights, dict) and weights, "provide factor weights by name")
    if isinstance(options.get("gates"), dict):
        table = options["gates"]
        require(table.keys() == weights.keys(), "declare every sequential gate")
        options["gates"] = [table[k] for k in weights]
        options.setdefault("mode", "sequential")
    return Strategy(
        label,
        tuple(weights),
        config(weights=list(weights.values()), **options),
        primary_factor,
        tuple(k for k in ("cost_bps", "stop_loss", "percent") if k not in options),
        holding_bars,
    )


CONTROLS = ("高值入场（高于训练 P80）", "低值入场（低于训练 P20）", "每日入场对照")


def cost_levels(cost_bps, levels):
    """Resolve the fee grid without losing the distinction between automatic and explicit."""
    fee = _decimal(numeric(cost_bps), "cost_bps")
    ladder = levels or ("0", cost_bps, _text(min(Decimal(1000), 2 * fee)))
    require(1 <= len(ladder) <= 10, "too many cost stress levels")
    costs = sorted({_decimal(numeric(f), "cost") for f in ladder} | {fee})
    require(0 <= costs[0] and costs[-1] <= 1000, "fees must be 0..1000 bps per side")
    return [_text(f) for f in costs]


@dataclass(frozen=True)
class Evaluation:
    factor: str
    horizons: tuple[int, ...] = (1, 5, 20)
    annual_periods: int | None = None
    cost_bps: str = "5"
    stop_loss: str = "0"
    percent: str = "1"
    costs: tuple[str, ...] = ()
    # Custom diagnostics get validation labels after the causal graph is frozen.
    reports: tuple[Callable, ...] = ()
    strategies: tuple[Strategy, ...] = ()
    validation_start: str | None = None
    folds: int = 0
    focus: str | None = None
    holding_bars: int = 1
    sparse: bool = False
    target: str | Callable = "return"
    search: Search | None = None
    observations: bool = False
    factor_search: Search | None = None

    def __post_init__(self):
        if self.search is not None and not self.strategies:
            object.__setattr__(
                self, "strategies", (strategy("参数搜索", {self.factor: "1"}),)
            )

    def spec(self):
        require(
            type(self.observations) is bool
            and (
                not self.observations
                or not self.strategies
                and self.search is None
                and self.folds == 0
                and self.holding_bars == 1
            ),
            "observation studies cannot simulate or optimize trades",
        )
        if callable(self.target):
            target = {"local": fingerprint(self.target)}
        else:
            require(
                self.target in TARGETS, "choose a forward target or a local function"
            )
            target = self.target
        require(
            type(self.holding_bars) is int
            and 1 <= self.holding_bars <= 100000
            and type(self.sparse) is bool
            and 1 <= len(self.horizons) <= 12
            and all(type(h) is int and 1 <= h <= 100000 for h in self.horizons),
            "expected 1..12 forward horizons",
        )
        require(
            self.annual_periods is None
            or (
                type(self.annual_periods) is int and 1 <= self.annual_periods <= 1000000
            ),
            "invalid periods per year",
        )
        require(
            type(self.folds) is int and (self.folds == 0 or 2 <= self.folds <= 8),
            "choose 2..8 walk-forward folds or none",
        )
        require(len(self.strategies) <= 29, "at most 29 named comparisons per idea")
        labels = [s.label for s in self.strategies]
        require(
            len(set(labels + ["高值", "低值", "每日", "日期"])) == len(labels) + 4
            and set(labels).isdisjoint((*CONTROLS, "到期再入场对照", "对照")),
            "duplicate or reserved strategy label",
        )
        require(
            self.focus is None or self.focus in labels,
            "cost comparison focus must name a declared strategy",
        )
        start = self.validation_start
        if start is not None:
            if "T" in start:
                start = utc(parse_utc(start))
            else:
                day_ns(start)
        costs = cost_levels(self.cost_bps, self.costs)
        settings: dict = dict(
            factor=slug(self.factor),
            **({"target": target} if target != "return" else {}),
            horizons=list(dict.fromkeys(self.horizons)),
            annual_periods=self.annual_periods,
            cost_bps=numeric(self.cost_bps),
            costs=costs,
            stop_loss=numeric(self.stop_loss),
            percent=numeric(self.percent),
            reports=[report_identity(f) for f in self.reports],
            strategies=[
                s.spec(
                    dict(
                        cost_bps=numeric(self.cost_bps),
                        stop_loss=numeric(self.stop_loss),
                        percent=numeric(self.percent),
                    )
                )
                for s in self.strategies
            ],
            validation_start=start,
            **({"observations": True} if self.observations else {}),
            folds=self.folds,
            **({"holding_bars": self.holding_bars} if self.holding_bars != 1 else {}),
            **({"sparse": True} if self.sparse else {}),
            **({"focus": self.focus} if self.focus is not None else {}),
        )
        if self.factor_search is not None:
            require(
                not self.observations and type(self.factor_search) is Search,
                "invalid factor search or descriptive-only inputs",
            )
            settings["factor_search"] = self.factor_search.factor_spec()
        if self.search is not None:
            require(type(self.search) is Search, "expected a Search declaration")
            index = labels.index(self.focus) if self.focus is not None else 0
            settings["search"] = self.search.spec(settings["strategies"][index])
        return settings


def _multi_column_secondary(primary, nodes):
    fields = {}
    for node in nodes:
        for name in node["needs"]:
            alias, dot, column = name.partition(".")
            if dot and alias != primary:
                fields.setdefault(alias, set()).add(column)
    return any(len(columns) > 1 for columns in fields.values())


def _missing_policy(plan):
    graph = plan.get("graph")
    if plan.get("schema") != "research-idea.v1" or not graph:
        return None
    if not _multi_column_secondary(graph["primary"], graph["steps"]):
        return None
    evaluation = graph["evaluation"]
    if "secondary_missing" not in evaluation:
        return "joint"
    return "field" if evaluation["secondary_missing"] == "field" else None


def secondary_missing_change(prior, current):
    """Report a known change of declaration, without inferring its effect."""
    before, after = _missing_policy(prior), _missing_policy(current)
    if before and after and before != after:
        return {"secondary_missing_change": {"prior": before, "current": after}}
    return {}


@dataclass(frozen=True)
class Idea:
    id: str
    title: str
    question: str
    hypothesis: str
    expected: str
    data: Mapping[str, Source | Demand]
    steps: list[Step | Forecast]
    evaluate: Evaluation
    method: str = ""
    change: str = "首轮探索"
    documents: list[dict] = field(default_factory=list)
    plan_digests: tuple[str, ...] = ()
    transfer_requests: tuple[str, ...] = ()
    # Only for reproducing or resuming an existing declaration. A missing
    # secondary field used to mask every other field in the same row.
    _legacy_joint_mask: bool = field(default=False, kw_only=True, repr=False)

    def _as_registered(self, graph):
        return replace(
            self, _legacy_joint_mask="secondary_missing" not in graph["evaluation"]
        )

    def plan(self) -> dict:
        require(
            1 <= len(self.data) <= 32 and 1 <= len(self.steps) <= 120,
            "expected 1..32 sources and 1..120 computations",
        )
        known = set()
        # The primary always supplies the trading calendar, fills and labels.
        primary = next(iter(self.data))
        used = {primary}
        for name in self.data:
            slug(name)
        require(
            not self.evaluate.observations
            or all(not isinstance(step, Forecast) for step in self.steps),
            "observation studies do not authorize forecasts",
        )
        nodes = [step.spec() for step in self.steps]
        for node in nodes:
            name = node["id"]
            require(
                name not in known and name not in self.data, "duplicate source or node"
            )
            for dep in node["needs"]:
                if "." in dep:
                    alias, col = dep.split(".", 1)
                    require(
                        alias in self.data
                        and col.isidentifier()
                        and not col.startswith("_"),
                        "unknown source or field",
                    )
                    used.add(alias)
                else:
                    require(
                        dep in known, "each intermediate must follow all dependencies"
                    )
            known.add(name)
        require(
            used == self.data.keys() and self.evaluate.factor in known,
            "unused source or missing output factor",
        )
        require(
            all(set(s.factors) <= known for s in self.evaluate.strategies),
            "strategy refers to an unknown step",
        )
        evaluation = self.evaluate.spec()
        if not self._legacy_joint_mask and _multi_column_secondary(primary, nodes):
            evaluation["secondary_missing"] = "field"
        return dict(steps=nodes, evaluation=evaluation, primary=primary)

    def method_text(self):
        auto = "按首个数据源的日线收盘时点对齐已可见输入。取前 70% 信号确定分位边界，冻结后在末段比较高值、低值与每日入场。交易按次日开盘至当日收盘并扣双边费用，跨期标签仅作诊断。"
        if self.evaluate.observations:
            auto = "事后观察。仅使用截至时点已可见的开发记录，按事件时间对齐最新修订，可能包含事后入库数据。仅报告关联，不模拟交易或推荐策略。"
            return self.method + "\n" + auto if self.method else auto
        if self.evaluate.factor_search is not None:
            auto += "因子仅在共同预热后的训练信号上选择，训练尾部按最长候选期限截断。只验证胜出的因子和期限。"
        if self.evaluate.search is not None:
            auto += "参数仅用训练前缀选择，验证前冻结。无合格参数时保留原方案。"
        if self.evaluate.target != "return":
            auto += "所选评价目标独立分析，同时保留毛收益基准。"
        if (
            self.evaluate.holding_bars != 1
            or any(s.holding_bars for s in self.evaluate.strategies)
            or (
                self.evaluate.search is not None
                and "holding_bars" in self.evaluate.search.space
            )
        ):
            auto = auto.replace(
                "交易按次日开盘至当日收盘并扣双边费用，跨期标签仅作诊断。",
                "按各方案的实际持有期，下一根开盘入场，逐根盯市，到期收盘或止损退出。入场和出场各扣一次费用。训练末尾和验证末尾不足完整持有期的信号不入场。跨期标签独立核算。",
            )
        if self.evaluate.sparse:
            auto += "各方案含对照按自身完整输入判断入场，缺信号时不新开仓，已有持仓继续按价格管理。"
        if self.evaluate.validation_start:
            auto = auto.replace(
                "前 70% 信号",
                self.evaluate.validation_start + " 首个验证交易日之前已经结算的样本",
            )
        if next(iter(self.data.values())).frequency == "1m":
            auto = (
                auto.replace("日线", "分钟")
                .replace("次日开盘至当日收盘", "下一分钟开盘至该分钟收盘")
                .replace("每日入场", "按期入场")
                .replace("交易日", "结算时刻")
            )
        return self.method + "\n" + auto if self.method else auto


class _Fields:
    __slots__ = ("_data",)

    def __init__(self, data):
        self._data = MappingProxyType(data)

    def __getattr__(self, key):
        if key not in self._data:
            raise AttributeError(f"undeclared field {key}")
        return self._data[key]

    def __getitem__(self, key):
        return self._data[key]


def resolve_sources(transport, idea: Idea):
    """Validate feature requests before registering an intent. Add evaluation fields once."""
    queries = {}
    for k, source in idea.data.items():
        if not isinstance(source, Source):
            raise ValueError("resolve Demand with an explicit request desk first")
        requested = {
            v.split(".", 1)[1]
            for s in idea.steps
            for v in s.needs
            if v.startswith(k + ".")
        }
        primary = not queries
        if primary:
            require(
                requested <= set(PRICE) | set(PRICE.values()),
                "primary fields must be OHLCV",
            )
        needed = {PRICE.get(v, v) if primary else v for v in requested}
        if source.fields:
            declared = {PRICE.get(v, v) if primary else v for v in source.fields}
            require(
                needed <= declared or all(PRICE.get(v, v) in declared for v in needed),
                "signal requests a field outside Source.fields",
            )
        supplied = needed | set(PRICE.values()) if primary else needed
        q = Query(transport, replace(source, fields=tuple(sorted(supplied))))
        if primary:
            require(
                q.ref.kind == "dataset_bars" and q.manifest.frequency in ("1d", "1m"),
                "expected a daily or minute OHLCV primary",
            )
        queries[k] = q
    return queries


def _coverage(samples, total) -> dict:
    def describe(values):
        if not values:
            return None
        with localcontext(RESEARCH_CONTEXT):
            return _text(
                (Decimal(max(values)) / 3600_000_000_000).quantize(Decimal("0.0001"))
            )

    return dict(
        observations=len(samples),
        primary_count=total,
        start=utc(samples[0][1])[:10] if samples else None,
        end=utc(samples[-1][1])[:10] if samples else None,
        max_event_age_hours=describe([t - e for t, e, _, _ in samples]),
        max_visible_age_hours=describe([max(0, t - v) for t, _, v, _ in samples]),
        max_record_lag_hours=describe([r - e for _, e, _, r in samples]),
        late=sum(r > t for t, _, _, r in samples),
        multi_day_intervals=sum(
            (b[1] // DAY - a[1] // DAY) > 1 for a, b in zip(samples, samples[1:])
        ),
    )


def _observations(query: Query, cols, primary, *, observations=False, legacy=False):
    """As-of merge by publication/ingestion; a late old event cannot replace a newer one."""
    mapped = {k: (k if k in query.fields else PRICE.get(k, k)) for k in cols}
    require(set(mapped.values()) <= set(query.fields), "undeclared projected field")
    values = query._read(set(mapped.values()))
    rows = sorted(values, key=lambda r: (r[0], r[1]) if observations else (r[1], r[0]))
    require(
        len({(a, b) for a, b, _ in rows}) == len(rows),
        "ambiguous source vintages; narrow the input universe",
    )
    result = {k: [] for k in cols}
    counts = dict.fromkeys(cols, 0)
    audit = []
    j = 0
    chosen = None
    days, seconds = query.request.max_age_days, query.request.max_age_seconds
    age = (
        days * DAY
        if days is not None
        else seconds * SECOND
        if seconds is not None
        else None
    )
    prior = -1
    for t, _, _ in primary:
        require(t > prior, "non-increasing primary clock")
        prior = t
        while j < len(rows) and rows[j][0 if observations else 1] <= t:
            if chosen is None or rows[j][:2] > chosen[:2]:
                chosen = rows[j]
            j += 1
        # Pick one vintage for the whole row. Never backfill a missing cell
        # from an older event or let it erase an unrelated strategy's signal.
        row = None
        if (
            chosen is not None
            and (age is None or t - chosen[0] <= age)
            and chosen[2].get("gap_status", "bar") == "bar"
        ):
            row = chosen[2]
            if all(row[c] is not None for c in mapped.values()):
                audit.append((t, chosen[0], chosen[1], row["recorded_ts_ns"]))
            elif legacy:
                row = None
        for k, col in mapped.items():
            value = row[col] if row is not None else None
            result[k].append(value)
            counts[k] += value is not None
    coverage = _coverage(audit, len(primary))
    if not legacy and len(cols) > 1:
        coverage["field_counts"] = counts
    return result, coverage


def _step(node, series, n):
    result = []
    for i in range(n):
        if i + 1 < node.lookback:
            result.append(None)
            continue
        args = {}
        ready = True
        for dep in node.needs:
            hist = tuple(series[dep][i + 1 - node.lookback : i + 1])
            if None in hist:
                ready = False
                break
            if "." in dep:
                alias, k = dep.split(".", 1)
                args.setdefault(alias, {})[k] = hist
            else:
                args[dep] = hist
        if not ready:
            result.append(None)
            continue
        inputs = MappingProxyType(
            {k: (_Fields(v) if isinstance(v, dict) else v) for k, v in args.items()}
        )
        with localcontext(RESEARCH_CONTEXT):
            value = node.compute(inputs)
            result.append(None if value is None else Decimal(numeric(value)))
    return result


def prepared_inputs(queries, idea, forecasts, *, primary=None):
    """Load each pinned source once; keep model outputs separate from observations."""
    key = next(iter(queries))
    if primary is None:
        audit = []
        sessions = queries[key].sessions(
            audit=audit,
            minute=queries[key].manifest.frequency == "1m",
            observations=idea.evaluate.observations,
        )
    else:
        # Recheck the pinned identity and license after registering the intent.
        queries[key].recheck()
        sessions, audit = primary
    coverage = {key: _coverage(audit, len(sessions))}
    series = {}
    for alias, q in queries.items():
        fields = sorted(
            {
                d.split(".", 1)[1]
                for node in idea.steps
                for d in node.needs
                if d.startswith(alias + ".")
            }
        )
        if alias == key:
            for k in fields:
                name = {v: n for n, v in PRICE.items()}.get(k, k)
                require(
                    name in PRICE,
                    "primary fields are open, high, low, close, volume; add other series as secondary sources",
                )
                series[f"{key}.{k}"] = [
                    Decimal(bar[name]) if bar[name] is not None else None
                    for _, _, bar in sessions
                ]
        else:
            values, coverage[alias] = _observations(
                q,
                fields,
                sessions,
                observations=idea.evaluate.observations,
                legacy=idea._legacy_joint_mask,
            )
            for k, v in values.items():
                series[f"{alias}.{k}"] = v
    for node in idea.steps:
        if isinstance(node, Forecast):
            if not forecasts or node.id not in forecasts:
                raise ValueError("missing frozen forecast")
            series[node.id] = forecast_values(forecasts[node.id], sessions)
    return sessions, series, coverage


def _check_overlap(count):
    require(count >= 9, "insufficient overlap after warmup")


def check_window(plan, sessions):
    """Upper bound on available rows without executing user code or choosing a factor."""
    spec = plan["evaluation"]
    start = 0
    # A search can change the declared lookbacks. Its common calendar is checked
    # after registration, as are gaps and missing values in the actual graph.
    if "factor_search" not in spec:
        earliest = {}
        for node in plan["steps"]:
            prior = max((earliest.get(k, 0) for k in node["needs"]), default=0)
            earliest[node["id"]] = prior + node["lookback"] - 1
        needed = {spec["factor"]}
        if not spec.get("sparse"):
            needed.update(k for rule in spec["strategies"] for k in rule["factors"])
        start = max(earliest[k] for k in needed)
    _check_overlap(len(sessions) - start)
    if spec["validation_start"] is not None:
        split_at([bar for _, _, bar in sessions[start:]], spec)


def graph(queries, idea, forecasts=None, *, prepared=None, start=None):
    """No frame containing future rows, labels or execution state reaches any step."""
    sessions, sources, coverage = (
        prepared if prepared is not None else prepared_inputs(queries, idea, forecasts)
    )
    series = dict(sources)
    for node in idea.steps:
        if not isinstance(node, Forecast):
            series[node.id] = _step(node, series, len(sessions))
    keys = list(
        dict.fromkeys(
            [
                idea.evaluate.factor,
                *(k for s in idea.evaluate.strategies for k in s.factors),
            ]
        )
    )
    rows = []
    for i, (_, _, bar) in enumerate(sessions):
        if start is not None and bar["date"] < start:
            continue
        if any(series[k][i] is None for k in keys) and not (
            idea.evaluate.sparse
            and (
                rows or start is not None or series[idea.evaluate.factor][i] is not None
            )
        ):
            require(
                not rows,
                "interior missing factor or stale input would change execution dates",
            )
            continue
        rows.append(
            {
                **{k: bar[k] for k in ("date", "open", "high", "low", "close")},
                "factors": {
                    k: None if series[k][i] is None else factor_value(series[k][i])
                    for k in keys
                },
            }
        )
    _check_overlap(len(rows))
    require(start is None or rows[0]["date"] == start, "factor search calendar changed")
    return (
        rows,
        {node.id: series[node.id][-len(rows) :] for node in idea.steps},
        coverage,
    )


def split_at(rows, spec):
    start = spec["validation_start"]
    if start is None:
        return 7 * (len(rows) - 1) // 10
    require(
        len(start) <= 10 or len(rows[0]["date"]) > 10,
        "timestamp split requires minute data",
    )
    split = next((i - 1 for i, row in enumerate(rows) if row["date"] >= start), -1)
    require(
        5 <= split <= len(rows) - 3,
        "need calibration and validation observations on both sides of the split",
    )
    return split


def comparisons(rows, graph_plan, split) -> list[dict]:
    """Fit directional cut points exclusively to the common calibration prefix."""
    spec = graph_plan["evaluation"]
    name = spec["factor"]
    version = next(n["version"] for n in graph_plan["steps"] if n["id"] == name)
    f = {**reference(name, version), "algorithm": digest(graph_plan)}
    prefix = [
        Decimal(r["factors"][name])
        for r in rows[:split]
        if r["factors"][name] is not None
    ]
    require(prefix, "no factor observations before validation")
    cuts = quantiles(prefix)
    h = spec["horizons"][0]

    def control(label, *, weight, threshold):
        return trial_spec(
            label,
            [f],
            config(
                weights=[weight],
                cost_bps=spec["cost_bps"],
                threshold=numeric(threshold),
                stop_loss=spec["stop_loss"],
                percent=spec["percent"],
            ),
            h,
            holding_bars=spec.get("holding_bars", 1),
            sparse=spec.get("sparse", False),
        )

    result = [
        control(CONTROLS[0], weight="1", threshold=_text(cuts[-1])),
        control(CONTROLS[1], weight="-1", threshold=_text(-cuts[0])),
        control(
            CONTROLS[2]
            if spec.get("holding_bars", 1) == 1 and len(rows[0]["date"]) == 10
            else "到期再入场对照",
            weight="0",
            threshold="-1",
        ),
    ]
    versions = {node["id"]: node["version"] for node in graph_plan["steps"]}
    for candidate in spec["strategies"]:
        inputs = [
            {**reference(k, versions[k]), "algorithm": digest(graph_plan)}
            for k in candidate["factors"]
        ]
        result.append(
            trial_spec(
                candidate["label"],
                inputs,
                candidate["settings"],
                h,
                candidate["primary_factor"],
                holding_bars=candidate.get("holding_bars", spec.get("holding_bars", 1)),
                sparse=spec.get("sparse", False),
            )
        )
    return result


def target_function(target):
    if not callable(target):
        return target

    def measure(bars):
        with localcontext(RESEARCH_CONTEXT):
            return Decimal(numeric(target(bars)))

    return measure


def score_target(evaluation, rows, split, annual, metrics, series, *, single=False):
    """Additional, explicitly named diagnostics; the standard return control remains available."""
    target = evaluation.target
    metrics["target"] = "custom" if callable(target) else target
    if target == "return":
        return
    if callable(target):
        metrics["target_digest"] = fingerprint(target)
    fn = target_function(target)
    with localcontext(RESEARCH_CONTEXT):
        targets, points = _factor_stats(
            rows,
            evaluation.factor,
            split,
            evaluation.horizons,
            annual,
            target=fn,
            single=single,
        )
    metrics["target_horizons"] = targets
    series.update({"target_" + key: value for key, value in points.items()})


def target_report(metrics):
    if "target_horizons" not in metrics:
        return []
    name, description = {
        "volatility": (
            "未来已实现波动",
            "下一根开盘至首根收盘，再按相邻收盘计算简单收益，平方求和后开根号。未年化。",
        ),
        "adverse_excursion": (
            "最大不利变动",
            "下一根开盘至窗口最低价的跌幅，以正值表示损失。",
        ),
        "drawdown": (
            "未来最大回撤",
            "起点为下一根开盘，逐根收盘跟踪峰值与跌幅。不假设盘中高低先后。",
        ),
        "custom": (
            "自定义目标",
            "原始数值单位，由本地函数计算。函数摘要 "
            + metrics.get("target_digest", ""),
        ),
    }[metrics["target"]]
    return [
        exhibit(
            title="因子评价目标 · " + name,
            kind="table",
            description=description
            + "训练分组固定。验证期仅计算已到期且信号可见的样本，多期窗口可能重叠。其余收益表为独立对照。",
            columns=[
                ("期限", "count"),
                ("样本", "count"),
                ("缺信号", "count"),
                ("未到期", "count"),
                ("IC", "decimal"),
                ("秩 IC", "decimal"),
                ("目标均值", "decimal"),
                ("高减低均值", "decimal"),
                ("均值 HAC t", "decimal"),
            ],
            rows=[
                [
                    h,
                    v["count"],
                    v["missing_labels"],
                    v["unpriced_tail"],
                    v["ic"],
                    v["rank_ic"],
                    v["forward_target"].get("mean"),
                    v["high_minus_low"],
                    v["mean_target_t_hac"],
                ]
                for h, v in metrics["target_horizons"].items()
            ],
        )
    ]


def fee_report(metrics):
    values = metrics["cost_comparisons"]
    minute = len(values[0]["extremes"]["largest"][0]["date"]) > 10
    return exhibit(
        title="不同成本下的同期收益差" if minute else "不同成本下的同日收益差",
        description=(
            f"「{values[0]['current_label']}」减各对照，按同一单边费率重跑。列出平均净收益差、滞后 5 期的 HAC 近似 95% 区间和绝对差最大的一期。"
            "剔除 1、3、5 期后只重算平均差，不改变历史仓位。事后敏感性分析，未校正多次试验。"
        ),
        kind="table",
        columns=[
            ("对照", "text"),
            ("单边费率", "bps"),
            ("平均差", "percent"),
            ("下限", "percent"),
            ("上限", "percent"),
            ("最大绝对差时点", "text" if minute else "date"),
            ("当期差", "percent"),
            ("去 1 期", "percent"),
            ("去 3 期", "percent"),
            ("去 5 期", "percent"),
        ],
        rows=[
            [
                v["prior_label"],
                v["cost_bps"],
                v["mean"],
                v["low"],
                v["high"],
                ex["largest"][0]["date"],
                ex["largest"][0]["difference"],
                *[ex["without"][k] for k in ("1", "3", "5")],
            ]
            for v in values
            for ex in [v["extremes"]]
        ],
    )


def _dependency_lines(names):
    """Keep each ordered input intact and fit the exhibit's 512-character cells."""
    line = ""
    for name in names:
        if line and len(line) + 2 + len(name) > 512:
            yield line
            line = ""
        line = f"{line}, {name}" if line else name
    yield line  # A primary used only for evaluation has no signal dependencies.


def reports(idea, queries, plan, metrics, series, rows):
    items = []
    minute = len(rows[0]["date"]) > 10
    observations = idea.evaluate.observations

    def add(title, desc, kind, cols, data):
        if minute:

            def timing(text):
                for old, new in (
                    ("天数", "分钟数"),
                    ("交易日", "分钟"),
                    ("多日", "多分钟"),
                    ("次日", "下一分钟"),
                    ("逐日", "逐分钟"),
                    ("日期", "时刻"),
                    ("日均", "期均"),
                    ("结算日", "结算时刻"),
                    ("首日", "起点"),
                    ("末日", "终点"),
                ):
                    text = text.replace(old, new)
                return text

            title, desc = timing(title), timing(desc)
            cols = [(timing(n), "text" if unit == "date" else unit) for n, unit in cols]
        if data:
            items.append(
                exhibit(
                    title=title, description=desc, kind=kind, columns=cols, rows=data
                )
            )

    add(
        "数据与可见时点",
        "事后观察，次级数据按事件时刻对齐，采用截至时点可见的最新修订。不能据此主张当时可交易。"
        if observations
        else "次级数据只取当时已发布或已入库的最近事件，修订按当时可见版本选择。摘要对应批准的开发对象。",
        "table",
        [
            ("别名", "text"),
            ("数据域", "text"),
            ("标的", "text"),
            ("版本", "text"),
            ("时钟", "text"),
            ("截至", "text"),
            ("信号依赖", "text"),
            ("评价依赖", "text"),
            ("最长沿用秒数", "count"),
            ("SHA-256", "text"),
        ],
        [
            [
                k,
                q.ref.id,
                q.request.instrument,
                q.ref.version_key,
                q.request.clock,
                q.request.as_of,
                dependencies,
                "OHLCV / 交易日历" if k == plan["primary"] else "",
                q.request.max_age_days * 86400
                if q.request.max_age_days is not None
                else q.request.max_age_seconds,
                q.ref.hex_digest,
            ]
            for k, q in queries.items()
            for dependencies in _dependency_lines(
                sorted(
                    {
                        dep.split(".", 1)[1]
                        for s in idea.steps
                        for dep in s.needs
                        if dep.startswith(k + ".")
                    }
                )
            )
        ],
    )
    add(
        "数据覆盖与时差",
        "从所有输入日到有效信号的预热单独计算。时间单位为小时。迟到指入库时间晚于当次主源收盘。跨日计数为相邻观测日期相差超过一天的次数。",
        "table",
        [
            ("别名", "text"),
            ("首条", "date"),
            ("末条", "date"),
            ("有效", "count"),
            ("主源行数", "count"),
            ("最长事件时差", "decimal"),
            ("最长可见时差", "decimal"),
            ("最大入库滞后", "decimal"),
            ("迟到", "count"),
            ("跨日", "count"),
        ],
        [
            [
                alias,
                c["start"],
                c["end"],
                c["observations"],
                c["primary_count"],
                c["max_event_age_hours"],
                c["max_visible_age_hours"],
                c["max_record_lag_hours"],
                c["late"],
                c["multi_day_intervals"],
            ]
            for alias, c in metrics["coverage"].items()
        ],
    )
    add(
        "次源字段覆盖",
        "按主源时点逐列统计同一可见记录。缺值只影响依赖该列的计算。数据覆盖与时差表的有效数要求所选列全部齐全。",
        "table",
        [("别名", "text"), ("字段", "text"), ("有效", "count"), ("主源行数", "count")],
        [
            [alias, name, count, c["primary_count"]]
            for alias, c in metrics["coverage"].items()
            for name, count in c.get("field_counts", {}).items()
        ],
    )
    if minute:
        add(
            "分钟样本口径",
            "期限与持有上限按实际 K 线计。年化按下列期数折算，短样本可能严重放大波动或收益。超出精确数值范围的年化留空。",
            "table",
            [
                ("每年期数", "count"),
                ("训练期数", "count"),
                ("评价期数", "count"),
                ("用途", "text"),
            ],
            [
                [
                    metrics["annual_periods"],
                    metrics["training_signals"],
                    metrics["validation_periods"],
                    "仅事后观察" if observations else "开发验证",
                ]
            ],
        )
    add(
        "计算样本与清单",
        "原始输入期与预热后的首个完整信号分开核对。日期按 UTC。",
        "table",
        [
            ("别名", "text"),
            ("首个信号", "date"),
            ("首个结算", "date"),
            ("验证首日", "date"),
            ("清单 SHA-256", "text"),
        ],
        [
            [
                alias,
                rows[0]["date"],
                rows[1]["date"],
                rows[metrics["training_signals"] + 1]["date"],
                q.manifest.manifest_digest[7:],
            ]
            for alias, q in queries.items()
        ],
    )
    add(
        "因子计算过程",
        "窗口包含当前观测，按表中顺序计算。摘要用于核对函数版本，不能证明外部状态未变。",
        "table",
        [
            ("步骤", "text"),
            ("输入", "text"),
            ("窗口", "count"),
            ("版本", "text"),
            ("含义", "text"),
            ("函数摘要", "text"),
        ],
        [
            [
                s["id"],
                dependencies,
                s["lookback"],
                s["version"],
                s["description"],
                s["algorithm"],
            ]
            for s in plan["steps"]
            for dependencies in _dependency_lines(
                s["needs"]
                if "forecast" not in s
                else [s["forecast"]["component"] + " · " + s["forecast"]["target"]]
            )
        ],
    )
    parameters = []
    for step in idea.steps:
        if isinstance(step, Step) and type(step.compute) is Indicator:
            note, params = _indicator_note(step.compute)
            if step.description == note:
                parameters.extend([step.id, i, v] for i, v in enumerate(params, 1))
    add(
        "指标参数表",
        "列出超出单个文本格的内置参数。线性组合按输入顺序列出权重，截断上下限依次为下界、上界。",
        "table",
        [("步骤", "text"), ("序号", "count"), ("取值", "decimal")],
        parameters,
    )
    add(
        "冻结预测来源",
        "预测与历史基准仅在模型选择结束后可用。来源轮次与本轮共用开发样本。",
        "table",
        [
            ("步骤", "text"),
            ("原课题", "text"),
            ("轮次", "count"),
            ("输出", "text"),
            ("用途", "text"),
            ("期限", "count"),
            ("模型摘要", "text"),
            ("轮次摘要", "text"),
        ],
        [
            [
                s["id"],
                f["study"],
                f["number"],
                f["target"],
                "网络预测" if f["component"] == "forecast" else "历史基准",
                f["horizon"],
                f["model_digest"],
                f["round_digest"],
            ]
            for s in plan["steps"]
            if (f := s.get("forecast"))
        ],
    )
    hs = metrics["horizons"]
    add(
        "预测期与相关性",
        "验证段时间序列相关性。标签是次日开盘至第 h 个交易日收盘的毛收益。多日标签重叠。未到期含最后一个收盘信号，额外缺尾为相对次日标签新增的未到期数。",
        "table",
        [
            ("天数", "count"),
            ("全部信号", "count"),
            ("样本", "count"),
            ("未到期", "count"),
            ("额外缺尾", "count"),
            ("IC", "decimal"),
            ("秩 IC", "decimal"),
            ("高减低均值", "percent"),
            ("收益均值", "percent"),
            ("均值 HAC t", "decimal"),
        ],
        [
            [
                h,
                v["signals"],
                v["count"],
                v["unpriced_tail"],
                v["extra_unpriced"],
                v["ic"],
                v["rank_ic"],
                v["high_minus_low"],
                v["forward_return"].get("mean"),
                v["mean_return_t_hac"],
            ]
            for h, v in hs.items()
        ],
    )
    add(
        "分组收益横向比较",
        "训练分界固定。每一期分别计算各组平均毛收益，缺样本留空。",
        "table",
        [("天数", "count")] + [(f"Q{i}", "percent") for i in range(1, 6)],
        [[h, *[g["mean_return"] for g in v["groups"]]] for h, v in hs.items()],
    )
    if observations:
        return items
    add(
        "五组逐日累计收益",
        "只复利次日开收盘毛收益，非本组日期空仓。全量计算，图表等距取样。",
        "line",
        [("日期", "date")] + [(f"Q{i}", "percent") for i in range(1, 6)],
        thin(series.get("groups", [])),
    )
    add(
        "滚动 IC",
        f"过去 60 个已结算的 {next(iter(hs))} 期收益与对应因子值的相关性。",
        "line",
        [("结算日", "date"), ("IC", "decimal")],
        thin(series.get("rolling_ic", [])),
    )
    split = metrics["training_signals"]
    bounds = next(iter(hs.values()))["cuts"]
    name = idea.evaluate.factor
    add(
        "因子取值与训练边界",
        "每次收盘时的因子值，按训练样本拟合边界，验证期固定。",
        "line",
        [
            ("日期", "date"),
            ("因子值", "decimal"),
            ("P20", "decimal"),
            ("P80", "decimal"),
        ],
        thin(
            [
                [r["date"], r["factors"][name], bounds[0], bounds[-1]]
                for r in rows[split:-1]
            ]
        ),
    )
    labels = (
        "高值",
        "低值",
        "对照" if minute or idea.evaluate.holding_bars != 1 else "每日",
        *(s.label for s in idea.evaluate.strategies),
    )
    add(
        "同一时期的策略净收益",
        "以验证期开始时为零。前三项采用相同成本与仓位规则，附加方案按各自配置试算。",
        "line",
        [("日期", "date")] + [(k, "percent") for k in labels],
        thin(
            [
                [t[0]["date"], *[p["total_return"] for p in t]]
                for t in zip(*series["strategies"], strict=True)
            ]
        ),
    )
    add(
        "成本敏感性",
        "每个假设都重新计算开平仓成本。基点按单边计。",
        "table",
        [
            ("方案", "text"),
            ("基点", "bps"),
            ("收益", "percent"),
            ("年化", "percent"),
            ("夏普", "decimal"),
            ("最大回撤", "percent"),
            ("P95 回撤", "percent"),
        ],
        [
            [
                label,
                r["cost_bps"],
                r["total_return"],
                r["annual_return"],
                r["sharpe"],
                r["max_drawdown"],
                r["p95_drawdown"],
            ]
            for label, group in zip(labels, metrics["cost_sensitivity"], strict=True)
            for r in group
        ],
    )
    add(
        "交易与仓位",
        "验证段逐笔统计已完成交易，双边换手累计实际买卖金额占各期初权益的比例。跨期持仓按收盘盯市，跳空穿过止损时按较低开盘价卖出。",
        "table",
        [
            ("方案", "text"),
            ("入场次数", "count"),
            ("胜率", "percent"),
            ("盈利因子", "decimal"),
            ("平均敞口", "percent"),
            ("双边换手", "decimal"),
            ("持有上限", "count"),
            ("在仓期数", "count"),
            ("尾端跳过", "count"),
            ("缺信号", "count"),
        ],
        [
            [
                label,
                r["trades"],
                r["win_rate"],
                r["profit_factor"],
                r["mean_exposure"],
                r["turnover_two_way"],
                r["holding_bars"],
                r["bars_held"],
                r["purged"],
                r["missing_signals"],
            ]
            for label, r in zip(labels, metrics["trade_stats"], strict=True)
        ],
    )
    add(
        "高低组毛差的不确定性",
        "以信号日为单位计算高减低条件均值差的 Bartlett HAC 近似 95% 区间。滞后取 5 和预测期减 1 中的较大者，未校正反复筛选。缺失或极少样本不报区间。",
        "table",
        [
            ("天数", "count"),
            ("高减低", "percent"),
            ("下限", "percent"),
            ("上限", "percent"),
            ("滞后", "count"),
        ],
        [
            [h, g["mean"], g["low"], g["high"], g["lag"]]
            for h, v in hs.items()
            if (g := v["spread_interval"])
        ],
    )
    add(
        "同轮策略差异",
        "同日扣费净收益差。每项用前者减后者，正值表示前者更高。区间为 Bartlett HAC 近似 95% 区间，未校正多重检验。",
        "table",
        [
            ("方案", "text"),
            ("对照", "text"),
            ("日均差", "percent"),
            ("下限", "percent"),
            ("上限", "percent"),
            ("仅方案开仓", "count"),
            ("仅对照开仓", "count"),
        ],
        [
            [
                labels[v["current"]],
                labels[v["prior"]],
                v["mean"],
                v["low"],
                v["high"],
                v["entries"]["current_only"]["count"],
                v["entries"]["prior_only"]["count"],
            ]
            for v in metrics["comparisons"]
        ],
    )
    add(
        "扩展窗口复测",
        "每段开始前重估分位数与凯利，使用截至上段末已结算的样本，随后冻结。各段独立计量，不将分段收益直接相乘。",
        "table",
        [
            ("方案", "text"),
            ("训练期数", "count"),
            ("首日", "date"),
            ("末日", "date"),
            ("交易", "count"),
            ("收益", "percent"),
            ("夏普", "decimal"),
            ("最大回撤", "percent"),
            ("P95 回撤", "percent"),
        ],
        [
            [
                labels[i],
                v["training_periods"],
                v["start"],
                v["end"],
                c["trades"],
                c["total_return"],
                c["sharpe"],
                c["max_drawdown"],
                c["p95_drawdown"],
            ]
            for v in metrics["walk_forward"]
            for i, c in enumerate(v["strategies"])
        ],
    )
    add(
        "组合得分分组",
        "按实际组合得分分组，与单一主因子分组分开。过滤未通过的样本不计分。仅用前段通过过滤的样本拟合五组边界，次日毛收益未经扣费。训练有效样本少于五个时留空。",
        "table",
        [
            ("方案", "text"),
            ("训练得分数", "count"),
            ("过滤", "count"),
            ("分组", "count"),
            ("样本", "count"),
            ("平均毛收益", "percent"),
        ],
        [
            [
                label,
                v["training_count"],
                v["gated_out"],
                g["bucket"],
                g["count"],
                g["mean_return"],
            ]
            for label, v in zip(labels[3:], metrics["score_groups"][3:], strict=True)
            for g in (v["groups"] or [dict(bucket=None, count=None, mean_return=None)])
        ],
    )
    pair = metrics.get("paired")
    if pair and pair.get("available"):
        matched = [(labels[v["current_index"]], v) for v in pair["comparison"]]
        add(
            "同日配对复核",
            paired_description(pair),
            "table",
            [
                ("方向", "text"),
                ("天数", "count"),
                ("日均净差", "percent"),
                ("下限", "percent"),
                ("上限", "percent"),
            ],
            [
                [label, v["count"], v["mean"], v["low"], v["high"]]
                for label, v in matched
            ],
        )
        groups = [
            ("both", "均入场"),
            ("neither", "均未入场"),
            ("current_only", "仅本轮"),
            ("prior_only", "仅上轮"),
        ]
        add(
            "入场分歧",
            "按实际是否开仓分组。日均贡献是各组扣费收益差之和除以验证期总天数，四组相加等于全期日均净差。列出每组最早五个结算日期。",
            "table",
            [
                ("方向", "text"),
                ("入场", "text"),
                ("天数", "count"),
                ("日均贡献", "percent"),
                ("日期示例", "text"),
            ],
            [
                [
                    label,
                    title,
                    detail["count"],
                    detail["contribution"],
                    "、".join(d["date"] for d in detail["examples"]) or "—",
                ]
                for label, v in matched
                for k, title in groups
                for detail in [v["entries"][k]]
            ],
        )
    elif pair:
        add(
            "配对复核不可用",
            "未切割或补齐历史收益以制造可比性。",
            "table",
            [("原因", "text")],
            [[pair["reason"]]],
        )
    return items
