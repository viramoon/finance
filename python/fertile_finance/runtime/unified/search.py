"""A preregistered training-only parameter search with an independent scoring suffix."""

from copy import deepcopy
from dataclasses import dataclass
from decimal import Decimal, localcontext
from types import MappingProxyType
from typing import Callable

from ...core.research_decimal import RESEARCH_CONTEXT
from ...domain.research_execution import training_evaluator
from ...domain.discrete_search import search
from ...domain.strategy_lab import _decimal, _text, validate_config
from ..lab_files import digest
from .data import require
from .forms import exhibit, fingerprint, numeric

OBJECTIVES = (
    "sharpe",
    "total_return",
    "annual_return",
    "max_drawdown",
    "p95_drawdown",
    "calmar",
)


def _parameters(rule, params, holding):
    cfg = deepcopy(rule["settings"])
    for key, v in params.items():
        if key == "holding_bars":
            holding = v
        elif "." in key:
            vector, name = key.split(".", 1)
            require(
                name in rule["factors"]
                and (
                    vector == "weights"
                    and cfg["mode"] in ("linear", "sequential")
                    or vector == "gates"
                    and cfg["mode"] == "sequential"
                ),
                "choose an active gate or weight by factor name",
            )
            cfg[vector][rule["factors"].index(name)] = v
        else:
            require(
                key in ("threshold", "stop_loss")
                or key == "amount"
                and cfg["sizing"] == "fixed_amount"
                or key == "percent"
                and cfg["sizing"] == "fixed_percent",
                "only active decision parameters can be searched",
            )
            cfg[key] = v
    validate_config(cfg, len(rule["factors"]))
    return cfg, holding


@dataclass(frozen=True)
class Search:
    space: dict
    method: str = "bayes"
    budget: int = 16
    seed: int = 17
    objective: str | Callable | None = None
    direction: str | None = None
    min_trades: int = 1
    max_drawdown: str | None = None
    min_pairs: int = 20

    def _validate(self):
        require(
            self.method in ("bayes", "grid", "random")
            and type(self.budget) is int
            and 1 <= self.budget <= 1024
            and type(self.seed) is int
            and 0 <= self.seed < 2**53,
            "invalid search method, budget or seed",
        )
        require(
            self.direction in (None, "min", "max")
            and type(self.min_trades) is int
            and 1 <= self.min_trades <= 500000,
            "invalid search direction or trade minimum",
        )
        require(
            isinstance(self.space, dict)
            and 1 <= len(self.space) <= 12
            and all(
                isinstance(k, str) and type(v) in (tuple, list) and 1 <= len(v) <= 256
                for k, v in self.space.items()
            ),
            "choose 1–12 discrete dimensions with 1–256 levels each",
        )

    def factor_spec(self):
        self._validate()
        require(
            type(self.min_pairs) is int
            and 3 <= self.min_pairs <= 500000
            and self.max_drawdown is None
            and self.min_trades == 1,
            "use a factor pair minimum, not trading constraints",
        )
        objective = self.objective if self.objective is not None else "rank_ic"
        if callable(objective):
            objective = {"local": fingerprint(objective)}
        else:
            require(
                objective in ("ic", "rank_ic", "abs_ic", "abs_rank_ic"),
                "choose a comparable factor score",
            )
        space = {}
        for key, values in self.space.items():
            if key == "horizon" or key.startswith(("period.", "lookback.")):
                require(
                    all(type(v) is int and 1 <= v <= 100000 for v in values),
                    "invalid factor window",
                )
                levels = list(values)
            else:
                require(
                    key.startswith("parameter."),
                    "only factor windows, parameters and horizons may vary",
                )
                levels = [_text(_decimal(numeric(v), key)) for v in values]
            require(len(levels) == len(set(levels)), "duplicate search level")
            space[key] = levels
        return dict(
            space=space,
            method=self.method,
            budget=self.budget,
            seed=self.seed,
            objective=objective,
            direction=self.direction or "max",
            min_pairs=self.min_pairs,
        )

    def spec(self, rule):
        self._validate()
        require(
            type(self.min_pairs) is int and self.min_pairs == 20,
            "use a trade minimum for strategy search",
        )
        if callable(self.objective):
            objective = {"local": fingerprint(self.objective)}
        else:
            objective = self.objective if self.objective is not None else "sharpe"
            require(objective in OBJECTIVES, "invalid training objective")
        direction = self.direction or (
            "min" if objective in ("max_drawdown", "p95_drawdown") else "max"
        )
        cap = numeric(self.max_drawdown) if self.max_drawdown is not None else None
        require(
            cap is None or 0 <= Decimal(cap) <= 1, "drawdown cap must be a fraction"
        )
        choices = {}
        for key, raw in self.space.items():
            if key == "holding_bars":
                require(
                    all(type(v) is int and 1 <= v <= 100000 for v in raw),
                    "invalid search holding period",
                )
                levels = list(raw)
            else:
                levels = [_text(_decimal(numeric(v), key)) for v in raw]
            require(len(set(levels)) == len(levels), "duplicate search level")
            for value in levels:
                _parameters(rule, {key: value}, 1)
            choices[key] = levels
        return dict(
            space=choices,
            method=self.method,
            budget=self.budget,
            seed=self.seed,
            objective=objective,
            direction=direction,
            min_trades=self.min_trades,
            max_drawdown=cap,
            focus=rule["label"],
        )


def _objective(objective, metrics):
    if callable(objective):
        exact = {k: Decimal(v) if isinstance(v, str) else v for k, v in metrics.items()}
        with localcontext(RESEARCH_CONTEXT):
            result = objective(MappingProxyType(exact))
        return None if result is None else numeric(result)
    if objective is None:
        objective = "sharpe"
    if objective == "calmar":
        depth = Decimal(metrics["max_drawdown"])
        value = metrics["annual_return"]
        return _text(Decimal(value) / depth) if depth and value is not None else None
    return metrics[objective]


def optimize(training, graph, annual, declared):
    """Freeze one focal rule. Callers must pass only the training prefix through its final settlement."""
    updated = deepcopy(graph)
    e = updated["evaluation"]
    spec = e["search"]
    rule = next(s for s in e["strategies"] if s["label"] == spec["focus"])
    holding = rule.get("holding_bars", e.get("holding_bars", 1))
    panel = [
        {**row, "factors": {k: row["factors"][k] for k in rule["factors"]}}
        for row in training
    ]
    train = training_evaluator(
        panel,
        annual_periods=annual,
        minute=len(panel[0]["date"]) > 10,
        sparse=e.get("sparse", False),
    )

    def measure(params):
        cfg, period = _parameters(rule, params, holding)
        metrics = train(cfg, period)
        status = "scored"
        value = None
        if metrics["trades"] < spec["min_trades"]:
            status = "insufficient_trades"
        elif spec["max_drawdown"] is not None and Decimal(
            metrics["max_drawdown"]
        ) > Decimal(spec["max_drawdown"]):
            status = "drawdown_limit"
        else:
            value = _objective(declared.objective, metrics)
            if value is None:
                status = "undefined"
        return dict(status=status, score=value, training_metrics=metrics)

    records, best, size = search(spec, measure)
    selected = records[best] if best is not None else None
    if selected:
        rule["settings"], rule["holding_bars"] = _parameters(
            rule, selected["parameters"], holding
        )
    summary = dict(
        **spec,
        space_size=str(size),
        attempts=len(records),
        eligible=sum(r["score"] is not None for r in records),
        training_periods=len(training) - 1,
        training_through=training[-1]["date"],
        selected=selected,
        state="selected" if selected else "no_eligible",
        evidence=digest(records),
    )
    return updated, summary, records


def report(metrics, series):
    if "search" not in metrics:
        return []
    spec = metrics["search"]
    objective = spec["objective"] if isinstance(spec["objective"], str) else "自定义"
    selected = spec["selected"]
    details = [
        exhibit(
            title="训练参数选择与独立验证",
            kind="table",
            description="只在训练前缀上选择参数并冻结方案。贝叶斯近似采用平滑离散概率比，保留探索。无合格参数时仍按原方案验证，不能据此宣称优化有效。",
            columns=[
                ("方案", "text"),
                ("方法", "text"),
                ("目标", "text"),
                ("方向", "text"),
                ("种子", "count"),
                ("训练截至", "text"),
                ("尝试", "count"),
                ("合格", "count"),
                ("选中序号", "count"),
                ("验证收益", "percent"),
            ],
            rows=[
                [
                    spec["focus"],
                    spec["method"],
                    objective,
                    spec["direction"],
                    spec["seed"],
                    spec["training_through"],
                    spec["attempts"],
                    spec["eligible"],
                    selected["number"] if selected else None,
                    spec["validation_metrics"]["total_return"],
                ]
            ],
        )
    ]
    if selected:
        details.append(
            exhibit(
                title="冻结参数",
                kind="table",
                description="优选方案在评价起点前确定。训练目标值与验证指标各自按独立样本统计。",
                columns=[
                    ("参数", "text"),
                    ("取值", "decimal"),
                    ("训练目标值", "decimal"),
                    ("验证夏普", "decimal"),
                    ("验证最大回撤", "percent"),
                ],
                rows=[
                    [
                        k,
                        v,
                        selected["score"],
                        spec["validation_metrics"]["sharpe"],
                        spec["validation_metrics"]["max_drawdown"],
                    ]
                    for k, v in selected["parameters"].items()
                ],
            )
        )
    fields = sorted(spec["space"])
    details.append(
        exhibit(
            title="训练搜索轨迹",
            kind="table",
            description="原始尝试顺序，空分数表示不满足约束或目标未定义。每次尝试仅使用训练期。",
            columns=[
                ("序号", "count"),
                ("阶段", "text"),
                ("状态", "text"),
                ("训练目标值", "decimal"),
                ("交易", "count"),
                ("最大回撤", "percent"),
                *[(key, "decimal") for key in fields],
            ],
            rows=[
                [
                    r["number"],
                    r["phase"],
                    r["status"],
                    r["score"],
                    r["training_metrics"]["trades"],
                    r["training_metrics"]["max_drawdown"],
                    *[r["parameters"][k] for k in fields],
                ]
                for r in series["search"]
            ],
        )
    )
    return details
