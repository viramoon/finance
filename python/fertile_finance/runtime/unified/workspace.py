"""Researcher entry point. A Python process with an explicit private workspace only."""

from __future__ import annotations

from collections.abc import Mapping

from dataclasses import dataclass, replace
from decimal import localcontext
from pathlib import Path
from types import MappingProxyType
from typing import overload

from ...core.research_decimal import RESEARCH_CONTEXT
from ...domain.research_diagnostics import (
    analyze,
    _factor_stats,
    describe_trace,
    equity_view,
    daily_path,
    paired_segments,
    horizon_groups,
    paired_returns,
)
from ...domain.strategy_lab import evaluate
from ...domain.research_execution import compare as simulate
from ..lab_files import decode, digest, encode, locked, optional
from ..strategy_lab import Lab, select, projection, check_config, studies_view
from ..strategy_library import _private
from . import bindings, declarations, factor_search, predictions, requests, presentation
from .cleaning import read_cleaning
from .evidence import cleaning_exhibits
from .data import Demand, Query, Source, datasets, from_pin, local, require
from .forms import factor_value, plain, reference, trial_spec, related
from .ideas import (
    Idea,
    check_window,
    comparisons,
    fee_report,
    graph,
    prepared_inputs,
    reports,
    score_target,
    secondary_missing_change,
    target_report,
    resolve_sources,
    split_at,
)
from .ledger import Ledger, recoverable
from .search import optimize, report as search_report

RESULT_FIELDS = (
    "strategy_id",
    "version",
    "config",
    "metrics",
    "factors",
    "validation_sharpe",
    "validation_metrics",
    "training_periods",
    "validation_periods",
)


def sample(q, annual):
    require(
        type(annual) is int
        and 1 <= annual <= (1000000 if q.request.frequency == "1m" else 366),
        "invalid annualization",
    )
    r = q.request
    return dict(
        domain=r.domain,
        instrument=r.instrument,
        frequency=r.frequency or "event",
        version=q.ref.version_key,
        digest=q.ref.hex_digest,
        start=r.start,
        end=r.end,
        annual_periods=annual,
        as_of=r.as_of,
        fields=list(q.fields),
        clock=r.clock,
    )


def _window(q, annual, dates, split):
    start = dates[0]
    end = dates[-1]
    boundary = dates[split + 1]
    data = sample(q, annual)
    data.update(start=start[:10], end=end[:10], validation_start=boundary[:10])
    if len(start) > 10:
        data.update(start_at=start, end_at=end, validation_start_at=boundary)
    elif split >= 0:
        data.update(first_signal=dates[split], first_settlement=boundary)
    return data


def _details(
    hypothesis, method, change, expected, plan_digests=(), transfer_requests=()
):
    return dict(
        hypothesis=plain(hypothesis),
        method=plain(method),
        change=plain(change),
        expected=plain(expected),
        **related(plan_digests, transfer_requests),
    )


@dataclass(frozen=True)
class _Registered:
    params: dict
    scope: str

    def spec(self):
        return {**self.params, "scope": self.scope}


@dataclass
class Result:
    round: dict
    metrics: dict
    series: dict
    study: Study
    intent: str
    intermediate: dict | None = None

    def equity(self, label, *, limit=None):
        """Reopen one verified private curve. A requested sample preserves both sides of the split."""
        from ...domain.research_diagnostics import curve_sample

        selected = self.study.result(self.round["number"])
        labels = selected.metrics.get("labels", [])
        curves = selected.series.get("equity_curves", [])
        require(
            label in labels and len(curves) == len(labels),
            "no private equity curve for that trial",
        )
        curve = curves[labels.index(label)]
        if limit is None:
            return curve
        require(type(limit) is int and limit >= 4, "choose at least four points")
        data = selected.round["data"]
        return curve_sample(
            curve, data.get("validation_start_at", data["validation_start"]), limit
        )

    def validation_overlap(self, *, others=()) -> dict:
        """Inspect earlier validation calendars. Unseen windows do not imply independence."""
        from .validation import overlap

        require(
            isinstance(others, (list, tuple))
            and all(isinstance(r, Result) for r in others),
            "pass a list or tuple of earlier results",
        )
        return overlap(self, others)

    def signal_gaps(self, label) -> dict:
        """Check one trial's missing validation signals against its original input windows."""
        from .validation import signal_gaps

        return signal_gaps(self, label)

    def fold_capacity(self) -> dict:
        """Inspect whether each retained validation fold can fit a full holding."""
        from .validation import fold_capacity

        return fold_capacity(self)

    def appendix(self, index=0, *, offset=0, limit=None):
        """Read an exact private table or page, even if Web shows only a sample."""
        from .presentation import appendix

        return appendix(self, index, offset=offset, limit=limit)

    def render(self, callback):
        """Retry an optional local report without changing a reviewed result."""
        from .presentation import render

        return render(callback, self.metrics, self.series, self.intermediate)

    def preview(self):
        """Recreate a reading copy locally, including after a review, without modifying evidence."""
        saved = self.study.result(self.round["number"])
        details = saved.metrics.get("presentation", {})
        if not details:
            return saved.round["exhibits"]
        return presentation.project(
            saved.series.get("appendices", saved.round["exhibits"])[: details["total"]],
            details["failures"],
            condensed=details["condensed"],
            curves=details.get("curves", ()),
            paired=saved.metrics.get("paired"),
        )[0]

    def attach(self, callback):
        """Add a rebuilt appendix before review. Prior failures stay in the audit."""
        saved = self.study.result(self.round["number"])
        require(
            self.intent and self.intent == saved.intent,
            "reviewed or superseded presentation",
        )
        info = saved.metrics.get("presentation", {})
        tables = saved.series.get("appendices", saved.round["exhibits"])[
            : info.get("total", 0)
        ]
        tables.extend(
            presentation.render(
                callback, saved.metrics, saved.series, self.intermediate
            )
        )
        views, stats = presentation.project(
            tables,
            info.get("failures", ()),
            condensed=info.get("condensed", False),
            curves=info.get("curves", ()),
            paired=saved.metrics.get("paired"),
        )
        self.round = self.study._ledger.present(
            self.intent, self.round["digest"], views, tables, stats
        )
        self.series["appendices"] = tables
        self.metrics["presentation"] = stats
        return views

    def _paths(self):
        # Reopen the verified paths even when caller-owned dictionaries were edited.
        selected = self.study.result(self.round["number"])
        require(
            "delivery" not in selected.metrics,
            "received summary only; compare paths in the original workspace",
        )
        labels = selected.metrics.get("labels", [])
        paths = dict(zip(labels, selected.series.get("daily", []), strict=True))
        paths.update(selected.series.get("effects", {}))
        return selected.round["data"], paths

    def compare(self, label, reference, *, other=None, segments=2, lag=5) -> dict:
        """Compare two named trials or forecast roles on exactly matching dates."""
        data, paths = self._paths()
        prior, controls = other._paths() if other is not None else (data, paths)
        require(
            all(
                data[k] == prior[k]
                for k in (
                    "domain",
                    "instrument",
                    "frequency",
                    "version",
                    "digest",
                    "clock",
                    "as_of",
                    "annual_periods",
                )
            ),
            "comparison requires the same data release and visibility clock",
        )
        require(
            label in paths and reference in controls,
            "unknown strategy or model effect label",
        )
        change = {}
        if other is not None:
            before, _ = other.study._ledger.retained(other.round["number"])
            after, _ = self.study._ledger.retained(self.round["number"])
            change = secondary_missing_change(before, after)
        return dict(
            current_label=label,
            prior_label=reference,
            **change,
            **paired_segments(
                paths[label], controls[reference], segments=segments, lag=lag
            ),
        )

    def cost_table(self, reference=None) -> list[dict]:
        """Read the registered focal trial minus one or all controls, at each fee."""
        grid = self.study.metrics(self.round["number"]).get("cost_comparisons")
        require(grid, "no paired cost grid recorded for this round")
        rows = [v for v in grid if reference is None or v["prior_label"] == reference]
        require(rows, "unknown cost comparison reference")
        return rows

    def recompute(self, idea=None, *, functions=None):
        """Rebuild ephemeral intermediates from the identical declared graph and inputs."""
        number = self.round["number"]
        registration = declarations.read(self.study, number, False)
        _, _, _, values = self._rebuild(
            registration, self.series.get("dates"), idea, functions
        )
        self.intermediate = values
        return values

    def _rebuild(self, registration, dates, idea=None, functions=None):
        """One verified graph evaluation for intermediates and local signal checks."""
        plan = registration[2]
        expected = plan.get("graph")
        if idea is None:
            idea = declarations.restore(
                *registration, functions=functions, omit_reports=True
            )
            expected = declarations.without_reports(plan["graph"])
        else:
            require(functions is None, "supply an Idea or named functions, not both")
        if expected is not None:
            idea = idea._as_registered(expected)
        require(
            self.study.id == idea.id and expected == idea.plan(),
            "changed calculation",
        )
        if any(isinstance(s, Demand) for s in idea.data.values()):
            from .data_requests import pinned_demands

            idea = pinned_demands(self.study.workspace, idea, plan)
        queries = resolve_sources(self.study.workspace.transport, idea)
        require(
            plan["inputs"] == {k: q.pin() for k, q in queries.items()}, "inputs changed"
        )
        forecasts, _ = predictions.resolve(
            self.study.workspace, idea, queries[plan["graph"]["primary"]]
        )
        alignment = None
        if idea.evaluate.factor_search is not None:
            previous = self.study.metrics(self.round["number"])["factor_search"]
            require(previous["selected"], "no frozen factor to reproduce")
            idea = factor_search.selected(idea, previous["selected"]["parameters"])
            alignment = previous["common_start"]
        prepared = prepared_inputs(queries, idea, forecasts)
        rows, values, _ = graph(
            queries, idea, forecasts, prepared=prepared, start=alignment
        )
        require(
            [r["date"] for r in rows] == dates,
            "changed intermediate calendar",
        )
        for q in queries.values():
            q.recheck()
        return idea, prepared, rows, values

    def review(self, **kwargs):
        self.round = self.study._ledger.review(intent=self.intent, **kwargs)
        return self.round


def _trial(spec, rows, annual, scope, lab=None, validation_split=None, private=None):
    trace = []
    strategy = dict(spec["strategy"], factor_ids=[f["id"] for f in spec["features"]])
    projected = select(rows, strategy)
    primary = spec["primary_factor"]
    if lab is not None and spec["registered"]:
        run = lab._evaluate(strategy, spec["config"], trace=trace)
    else:
        value = simulate(
            projected,
            holding_bars=spec.get("holding_bars", 1),
            sparse=spec.get("sparse", False),
            minute=len(projected[0]["date"]) > 10,
            config=spec["config"],
            annual_periods=annual,
            trace=trace,
            validation_split=validation_split,
        )
        run = dict(
            scope=scope,
            config=spec["config"],
            strategy_id=strategy["id"],
            version=strategy["version"],
            **value,
        )
    result = {"run_id": digest(run), **{k: run[k] for k in RESULT_FIELDS}}
    split = run["training_periods"]
    summary, path = describe_trace(trace, split)
    result.update(equity_view(projected, trace, split, private=private))
    summary["curve"] = result["equity_curve"]
    refs = [reference(f["id"], f["version"]) for f in spec["features"]]
    trial = dict(
        label=spec["label"],
        result=result,
        factors=refs,
        path_digest=digest(path),
        **summary,
        horizon_days=spec["horizon_days"],
        holding_bars=spec.get("holding_bars", 1),
        horizon_groups=horizon_groups(projected, primary, split, spec["horizon_days"]),
        primary_factor=next(f for f in refs if f["id"] == primary),
        replayable=bool(lab is not None and spec["registered"]),
    )
    if spec.get("sparse"):
        trial["missing_signals"] = sum(t.missing for t in trace[split:])
        trial["missing_labels"] = (
            sum(t.missing for t in trace[split : len(projected) - spec["horizon_days"]])
            if len(projected) >= spec["horizon_days"]
            else 0
        )
    return trial, trace


def _compare(
    q, annual, specs, panels, scope, lab, validation_split=None, *, private=None
) -> tuple[dict, list]:
    require(
        len(panels) == len(specs) <= 32 and all(panels),
        "empty comparison or too many trials",
    )
    common = max(p[0]["date"] for p in panels)
    cropped = [[r for r in p if r["date"] >= common] for p in panels]
    dates = [r["date"] for r in cropped[0]]
    require(
        len(dates) >= 9 and all([r["date"] for r in p] == dates for p in cropped),
        "comparison requires identical sessions after common warmup",
    )
    if lab and lab.panel["rows"][0]["date"] != common:
        # A different split cannot be presented as the original strategy,
        # even when identifiers and every visible parameter are identical.
        require(not lab.models, "custom warmup changed model alignment")
        lab = None
        scope = digest([scope, common])
    trials = []
    traces = []
    for s, p in zip(specs, cropped, strict=True):
        item, trace = _trial(s, p, annual, scope, lab, validation_split, private)
        traces.append(trace)
        trials.append(item)
    split = trials[0]["result"]["training_periods"]
    data = _window(q, annual, dates, split)
    return dict(
        data=data,
        scope=scope,
        trials=trials,
        models=lab.models if lab else [],
        venue=lab.venue if lab else "local_worker",
    ), traces


def _custom_panel(bars, trial):
    rows = []
    history = []
    for bar in bars:
        history.append(MappingProxyType(bar))
        # Slice and freeze the prefix, including its final signal close.
        prefix = tuple(history)
        fs = {}
        for f in trial.features:
            with localcontext(RESEARCH_CONTEXT):
                v = f.compute(prefix)
                fs[f.id] = None if v is None else factor_value(v)
        if None in fs.values():
            require(
                not rows, "an interior missing signal would change next-open alignment"
            )
            continue
        rows.append(
            {
                **{k: bar[k] for k in ("date", "open", "high", "low", "close")},
                "factors": fs,
            }
        )
    require(rows, "no valid observations")
    return rows


class Run:
    def __init__(self, study, key, q, trials, plan):
        self.study = study
        self.key = key
        self.query = q
        self.trials = trials
        self.plan = decode(encode(plan))

    def run(self, *, exhibits=None):
        ledger = self.study._ledger
        try:
            ws = self.study.workspace
            specs = [t.spec() for t in self.trials]
            require(
                digest(specs) == digest(self.plan["trials"]),
                "trial changed since registration",
            )
            q = self.query.recheck()
            require(
                digest(q.pin()) == digest(self.plan["query"]),
                "query changed since registration",
            )
            registered = any(s["registered"] for s in specs)
            annual = self.plan["sample"]["annual_periods"]
            lab = None
            if registered:
                with locked(ws.root):
                    lab = Lab(ws.root)
                    require(
                        lab.binding.get("query") == q.pin()
                        and lab.panel["annual_periods"] == annual
                        and all(
                            lab.scope == s["scope"] for s in specs if s["registered"]
                        ),
                        "catalog, data scope or annualization changed",
                    )
            scope = lab.scope if lab else digest(self.plan)
            bars = (
                q.bars(minute=q.request.frequency == "1m")
                if not registered or any(not s["registered"] for s in specs)
                else []
            )
            metrics = {}
            series = None
            if specs:
                panels = []
                for t in self.trials:
                    if isinstance(t, _Registered):
                        if lab is None:
                            raise ValueError("missing catalog")
                        panels.append(lab.panel["rows"])
                    else:
                        panels.append(_custom_panel(bars, t))
                curves = []
                display, traces = _compare(
                    q, annual, specs, panels, scope, lab, private=curves
                )
                series = {
                    "equity_curves": curves,
                    "daily": [
                        daily_path(
                            trace,
                            t["result"]["training_periods"],
                            trace[t["result"]["training_periods"] - 1].date,
                        )
                        for t, trace in zip(display["trials"], traces, strict=True)
                    ],
                }
                metrics = {"labels": [t["label"] for t in display["trials"]]}
            else:
                require(exhibits, "bespoke analysis requires at least one exhibit")
                display = dict(
                    data=_window(q, annual, [b["date"] for b in bars], -1),
                    scope=scope,
                    trials=[],
                    models=[],
                    venue="local_worker",
                )
            return presentation.finish(
                ledger,
                self.key,
                display,
                metrics,
                series if series is not None else {},
                builtins=(
                    *(lambda v=v: v for v in (exhibits or [])),
                    lambda: cleaning_exhibits({"primary": q}),
                ),
            )
        except Exception as exc:
            ledger.failed(self.key, exc)
            raise

    def review(self, **kwargs):
        return self.study._ledger.review(intent=self.key, **kwargs)


class Study:
    def __init__(self, workspace, id, **kwargs):
        self.workspace = workspace
        self._ledger = Ledger(workspace.root, id, **kwargs)
        self.id = id

    def rounds(self):
        return self._ledger.rounds()

    def snapshot(self):
        return self._ledger.snapshot()

    def pending(self):
        return self._ledger.pending()

    def declaration(self, number=None, *, pending=False) -> dict:
        """Read the verified local plan. Received rounds carry only input references."""
        return declarations.read(self, number, pending)[2]

    def evaluation_defaults(self, number=None, *, pending=False) -> dict | None:
        """Read local inheritance and declared fee levels. Older plans lack this evidence."""
        _, _, plan, _, defaults = declarations.read(self, number, pending)
        require(
            plan["schema"] == "research-idea.v1",
            "evaluation defaults require an Idea in the original workspace",
        )
        return defaults

    def idea(
        self, number=None, *, pending=False, functions=None, omit_reports=False
    ) -> Idea:
        """Recover a declarative design with pinned Sources, without running it."""
        return declarations.restore(
            *declarations.read(self, number, pending),
            functions=functions,
            omit_reports=omit_reports,
        )

    def status(self):
        return next(
            (v for v in self.workspace.recoverable() if v["id"] == self.id), None
        )

    def result(self, number=None):
        """Reopen a completed trial, including one waiting for its first review."""
        rows = self.rounds()
        number = len(rows) if number is None else number
        require(type(number) is int and 1 <= number <= len(rows), "unknown round")
        state = self.status()
        _, key = self._ledger.retained(number)
        intent = (
            state["intent"]
            if state and state["state"] == "review" and number == len(rows)
            else ""
        )
        return Result(
            rows[number - 1],
            self.metrics(number),
            self.series(number) if key else {},
            self,
            intent,
        )

    def abort(self, **kwargs):
        return self._ledger.abort(**kwargs)

    def review(self, **kwargs):
        return self._ledger.review(**kwargs)

    def metrics(self, number):
        return self._ledger.metrics(number)

    def series(self, number):
        plan, key = self._ledger.retained(number)
        require(key is not None, "no retained results for this round")
        for pin in plan["inputs"].values() if "inputs" in plan else [plan["query"]]:
            from_pin(self.workspace.transport, pin)
        values = self._ledger.series(key)
        tables = self._ledger.appendices(number)
        if tables is not None:
            values["appendices"] = tables
        return values

    def _paired(self, plan, series):
        prior = len(self.rounds())
        if prior == 0:
            return None
        p, key = self._ledger.retained(prior)
        if not key or "inputs" not in p or "graph" not in p:
            return {"available": False, "reason": "前一轮缺少可配对的完整因子试验。"}
        if (
            p["inputs"][p["graph"]["primary"]]
            != plan["inputs"][plan["graph"]["primary"]]
        ):
            return {
                "available": False,
                "reason": "两轮的主数据版本、时钟或输入范围不同。",
            }
        try:
            other = self.series(prior)
        except (FileNotFoundError, ValueError):
            return {"available": False, "reason": "前一轮的输入或派生序列已不可用。"}
        if "daily" not in series or "daily" not in other:
            return {"available": False, "reason": "事后观察不参与交易收益配对。"}
        current = series["daily"]
        previous = other["daily"]
        if [(v.get("signal_date"), v["date"]) for v in current[0]] != [
            (v.get("signal_date"), v["date"]) for v in previous[0]
        ]:
            return {"available": False, "reason": "预热或验证日期不一致。"}

        # Match controls by role. Pair each named strategy independently, preserving
        # the declared order of its inputs, even when other strategies are replaced.
        matches = [(i, i, label) for i, label in enumerate(("高值", "低值", "每日"))]
        a_rules = plan["graph"]["evaluation"].get("strategies", [])
        b_rules = p["graph"]["evaluation"].get("strategies", [])
        prior_by_label = {
            v["label"]: (i, v["factors"]) for i, v in enumerate(b_rules, 3)
        }
        skipped = []
        for i, rule in enumerate(a_rules, 3):
            label = rule["label"]
            old = prior_by_label.pop(label, None)
            if old is None:
                skipped.append(dict(label=label, reason="本轮新增"))
            elif rule["factors"] != old[1]:
                skipped.append(dict(label=label, reason="输入因子或顺序已变"))
            else:
                matches.append((i, old[0], label))
        skipped.extend(dict(label=label, reason="本轮移除") for label in prior_by_label)
        return {
            "available": True,
            "prior": prior,
            **secondary_missing_change(p, plan),
            "skipped": skipped,
            "comparison": [
                dict(
                    label=label,
                    current_index=i,
                    prior_index=j,
                    **paired_returns(current[i], previous[j]),
                )
                for i, j, label in matches
            ],
        }

    def _prepare(self, q, trials, annual, details, resume):
        specs = [t.spec() for t in trials]
        require(
            len(specs) <= 32 and len({s["label"] for s in specs}) == len(specs),
            "distinct labels required",
        )
        plan = dict(
            schema="research-comparison.v1",
            query=q.pin(),
            sample=sample(q, annual),
            trials=specs,
        )
        key = self._ledger.register(plan, details, resume=resume)
        return Run(self, key, q, list(trials), plan)

    def register(
        self,
        q,
        *,
        hypothesis,
        method,
        change,
        expected,
        annual_periods=None,
        trials=(),
        plan_digests=(),
        transfer_requests=(),
    ):
        if annual_periods is None:
            if any(isinstance(t, _Registered) for t in trials):
                with locked(self.workspace.root):
                    annual_periods = Lab(self.workspace.root).panel["annual_periods"]
            else:
                facts = {}
                q.sessions(facts=facts, minute=q.request.frequency == "1m")
                annual_periods = facts["annual_periods"]
        return self._prepare(
            q,
            trials,
            annual_periods,
            _details(
                hypothesis, method, change, expected, plan_digests, transfer_requests
            ),
            False,
        )

    def resume(self, q, *, trials=()):
        pending = self.pending()
        if not pending:
            raise ValueError("nothing to resume")
        return self._prepare(
            q, trials, pending["plan"]["sample"]["annual_periods"], {}, True
        )


def _walk_forward(rows, graph_plan, annual, split):
    folds = graph_plan["evaluation"]["folds"]
    if not folds:
        return []
    periods = len(rows) - 1 - split
    require(periods >= folds * 3, "need at least three outcomes per fold")
    result = []
    for i in range(folds):
        start = split + i * periods // folds
        end = split + (i + 1) * periods // folds
        section = rows[: end + 1]
        specs = comparisons(section, graph_plan, start)
        values = []
        for spec in specs:
            factors = [f["id"] for f in spec["features"]]
            panel = select(section, dict(factor_ids=factors))
            metrics = simulate(
                panel,
                spec["config"],
                annual_periods=annual,
                validation_split=start,
                holding_bars=spec.get("holding_bars", 1),
                sparse=spec.get("sparse", False),
                minute=len(section[0]["date"]) > 10,
            )
            values.append(dict(label=spec["label"], **metrics["validation_metrics"]))
        result.append(
            dict(
                training_periods=start,
                start=rows[start + 1]["date"],
                end=rows[end]["date"],
                strategies=values,
                thresholds=[s["config"]["threshold"] for s in specs],
            )
        )
    return result


def _no_factor(study, key, plan, queries, idea, prepared, summary, attempts):
    """Record an exhausted search without applying any candidate on validation data."""
    sessions, _, coverage = prepared
    main = queries[plan["graph"]["primary"]]
    annual = plan["sample"]["annual_periods"]
    dates = [
        bar["date"] for _, _, bar in sessions if bar["date"] >= summary["common_start"]
    ]
    data = _window(main, annual, dates, dates.index(summary["training_through"]))
    data.pop("first_signal", None)
    data.pop("first_settlement", None)
    display = dict(
        data=data, scope=digest(plan), trials=[], models=[], venue="local_worker"
    )
    metrics = dict(
        usage="no_eligible",
        annual_periods=annual,
        coverage=coverage,
        factor_search=summary,
    )
    series = dict(dates=dates, factor_search=attempts)
    require(
        digest(plan["graph"]) == digest(idea.plan()),
        "a calculation mutated its declaration",
    )
    for q in queries.values():
        q.recheck()
    saved = presentation.finish(
        study._ledger,
        key,
        display,
        metrics,
        series,
        builtins=(
            lambda: factor_search.report(metrics, series),
            lambda: cleaning_exhibits(queries),
        ),
    )
    return Result(saved, metrics, series, study, key)


def _observe(study, key, plan, queries, idea, rows, split, coverage, intermediate):
    """Describe matched event-time outcomes without ever entering the trading engine."""
    graph_plan = plan["graph"]
    e = graph_plan["evaluation"]
    main = queries[graph_plan["primary"]]
    annual = plan["sample"]["annual_periods"]
    with localcontext(RESEARCH_CONTEXT):
        hs, series = _factor_stats(
            rows, e["factor"], split, e["horizons"], annual, observations=True
        )
    dates = [v["date"] for v in rows]
    series["dates"] = dates
    metrics = dict(
        usage="observations_only",
        annual_periods=annual,
        horizons=hs,
        coverage=coverage,
        training_signals=split,
        validation_periods=len(rows) - 1 - split,
    )
    score_target(idea.evaluate, rows, split, annual, metrics, series)
    data = dict(_window(main, annual, dates, split), observations_only=True)
    data.pop("first_signal", None)
    data.pop("first_settlement", None)
    display = dict(
        data=data, scope=digest(plan), trials=[], models=[], venue="local_worker"
    )
    require(
        digest(graph_plan) == digest(idea.plan()),
        "a calculation mutated its declaration",
    )
    for q in queries.values():
        q.recheck()
    saved = presentation.finish(
        study._ledger,
        key,
        display,
        metrics,
        series,
        builtins=(
            lambda: target_report(metrics),
            lambda: reports(idea, queries, graph_plan, metrics, series, rows),
            lambda: cleaning_exhibits(queries),
        ),
        callbacks=idea.evaluate.reports,
        intermediate=intermediate,
    )
    return Result(saved, metrics, series, study, key, intermediate)


class Workspace:
    """One private development workspace; never a whole Drive mount."""

    def __init__(self, root: Path, *, transport=None):
        self.root = Path(root)
        _private(self.root, directory=True)
        self._transport = transport

    @property
    def transport(self):
        return self._transport if self._transport is not None else local(self.root)

    def data_requests(self, *, inbox, outbox, development, **options):
        """Use the operator's three scoped transports. No compute privileges."""
        from .data_requests import DataRequests

        require(self._transport is None, "use a private, local workspace")
        return DataRequests(self, inbox, outbox, development, **options)

    def datasets(self):
        return datasets(self.transport)

    def estimate_mirror(self, transport, sources):
        """Estimate new partition bytes after deduplication and cache hits."""
        from .mirror import estimate

        require(self._transport is None, "destination must use the local mirror")
        return estimate(self.root, transport, sources)

    def mirror(self, transport, sources, **options):
        """Operator import; does not consult or write history, archives or holdout."""
        from .mirror import mirror

        require(self._transport is None, "destination must use the local mirror")
        return mirror(self.root, transport, sources, **options)

    def source(self, domain, instrument, *, start=None, end=None, **options):
        """Resolve one exact domain. Do not guess a version, instrument or visibility clock."""
        fields = [
            entry
            for entry in self.datasets()
            if entry["domain"] == domain
            and all(
                options.get(name) is None or entry[name] == options[name]
                for name in ("kind", "version", "digest", "frequency")
            )
            and (
                not entry["instruments"]
                or instrument.upper() in map(str.upper, entry["instruments"])
            )
        ]
        require(len(fields) == 1, "missing or ambiguous domain, instrument or version")
        d = fields[0]
        resolved = dict(
            kind=d["kind"],
            version=d["version"],
            digest=d["digest"],
            frequency=d["frequency"],
        )
        resolved.update({k: v for k, v in options.items() if v is not None})
        source = Source(
            domain, instrument, start or d["start"], end or d["end"], **resolved
        )
        q = Query(self.transport, source)
        report = read_cleaning(self.transport, q.manifest)
        return replace(source, cleaning_sha256=digest(report)) if report else source

    def audit(self, source, **checks) -> dict:
        from .evidence import audit

        return audit(Query(self.transport, source), **checks)

    def query(self, domain, **kwargs):
        if isinstance(domain, Source):
            require(not kwargs, "a resolved Source already specifies its slice")
            return Query(self.transport, domain)
        return Query(self.transport, Source(domain, **kwargs))

    def _prepare_binding(
        self,
        q,
        *,
        strategies,
        annual_periods=None,
        models=None,
        allow_signals=False,
        approved_recipes=(),
    ):
        if annual_periods is None:
            facts = {}
            q.sessions(facts=facts)
            annual_periods = facts["annual_periods"]
        book = projection(self.root)
        current = optional(self.root / "execution.json")
        require(
            not current
            or (
                not current["held"]
                and current["status"]
                not in ("armed", "waiting", "executed", "reconcile_required")
            ),
            "close the old execution plan safely first",
        )
        require(
            optional(self.root / "next.json") is None,
            "retire the legacy extension before switching sources",
        )
        b = bindings.binding(
            self.root,
            book,
            q,
            strategies,
            annual_periods,
            models or {},
            allow_signals,
            approved_recipes,
        )
        panel, overlay, _, _ = bindings.render(self.root, b)
        for s in book["strategies"]:
            if s["id"] in strategies:
                check_config(s, s["config"])
                evaluate(
                    select(panel["rows"], s),
                    s["config"],
                    annual_periods=annual_periods,
                    adjustments=overlay.get(s["id"]),
                )
        return b

    def _query(self, source):
        if isinstance(source, Source):
            return Query(self.transport, source)
        return source

    def bind(
        self,
        q,
        *,
        strategies,
        annual_periods=None,
        models=None,
        allow_signals=False,
        approved_recipes=(),
    ):
        """Operator only. Rebinding never inherits an old selection or execution grant."""
        with locked(self.root):
            b = self._prepare_binding(
                self._query(q),
                strategies=strategies,
                annual_periods=annual_periods,
                models=models,
                allow_signals=allow_signals,
                approved_recipes=approved_recipes,
            )
            Lab.install(self.root, b)
            return b["panel"]

    def extend(self, q):
        with locked(self.root):
            q = self._query(q)
            lab = Lab.for_instrument(self.root, q.request.instrument)
            require(lab.panel and "query" in lab.binding, "no current domain binding")
            return bindings.extend(self.root, lab.binding, q)

    def stage_binding(self, source, **options):
        """Prepare a reviewable source + catalog + model selection. Writes no active state."""
        with locked(self.root):
            return requests.stage(self, self._query(source), "bind", options)

    def stage_extension(self, source):
        with locked(self.root):
            return requests.stage(self, self._query(source), "extend", {})

    def apply_binding(self, action, approved_sha256):
        """Recompute the approved request under lock. Reject a changed catalog or prior state."""
        with locked(self.root):
            return requests.apply(self, action, approved_sha256)

    def recoverable(self):
        return recoverable(self.root)

    def active_query(self):
        with locked(self.root):
            lab = Lab(self.root)
            require(lab.panel and "query" in lab.binding, "no current domain binding")
            return from_pin(self.transport, lab.binding["query"])

    def study(self, id, *, title=None, question=None, documents=None):
        return Study(self, id, title=title, question=question, documents=documents)

    def studies(self):
        with locked(self.root):
            return studies_view(self.root, paged=False)

    def trial(
        self,
        strategy_id,
        *,
        label=None,
        config=None,
        horizon_days=1,
        primary_factor=None,
    ):
        with locked(self.root):
            lab = Lab(self.root)
            strategy = next(
                (s for s in lab.book["strategies"] if s["id"] == strategy_id), None
            )
            if not strategy or not lab._ready(strategy) or "query" not in lab.binding:
                raise ValueError("strategy must be bound to a reviewed data domain")
            factors = [
                reference(i, lab.panel["factor_versions"][i])
                for i in strategy["factor_ids"]
            ]
            spec = trial_spec(
                label or strategy_id,
                factors,
                strategy["config"] if config is None else config,
                horizon_days,
                primary_factor,
                reference(strategy_id, strategy["version"]),
            )
            if not lab.scope:
                raise ValueError("no active data binding")
            return _Registered(spec, lab.scope)

    def panel(self, members: Mapping[str, Idea | Result]) -> dict:
        """Compare matched cross-sections without authorizing a joint trading portfolio."""
        from .panel import compare

        require(
            isinstance(members, Mapping)
            and len(members) >= 2
            and all(isinstance(v, (Idea, Result)) for v in members.values()),
            "provide at least two named ideas or original results",
        )
        return compare(self, dict(members))

    @overload
    def test(self, idea: Idea, *, requests: None = None) -> Result: ...

    @overload
    def test(self, idea: Idea, *, requests: object) -> Result | dict: ...

    def test(self, idea: Idea, *, requests=None):
        """Check primary bars, register before execution, then return all diagnostics."""
        graph_plan = idea.plan()
        if "factor_search" in graph_plan["evaluation"]:
            factor_search.validate(idea, graph_plan["evaluation"]["factor_search"])
        if any(isinstance(s, Demand) for s in idea.data.values()):
            from .data_requests import resolve_demands

            resolved = resolve_demands(self, idea, requests)
            if isinstance(resolved, dict):
                return resolved
            idea = resolved
        study = Study(
            self,
            idea.id,
            title=idea.title,
            question=idea.question,
            documents=idea.documents,
            _defer=True,
        )
        pending = study.pending()
        if pending and "graph" in pending["plan"]:
            idea = idea._as_registered(pending["plan"]["graph"])
            graph_plan = idea.plan()
        details = _details(
            idea.hypothesis,
            idea.method_text(),
            idea.change,
            idea.expected,
            idea.plan_digests,
            idea.transfer_requests,
        )
        queries = resolve_sources(self.transport, idea)
        main = queries[graph_plan["primary"]]
        e = dict(graph_plan["evaluation"])
        primary = None
        if not pending or e["annual_periods"] is None:
            facts, audit = {}, []
            sessions = main.sessions(
                facts=facts,
                audit=audit,
                minute=main.request.frequency == "1m",
                observations=idea.evaluate.observations,
            )
            if not pending:
                check_window(graph_plan, sessions)
            primary = sessions, audit
            if e["annual_periods"] is None:
                e["annual_periods"] = facts["annual_periods"]
        plan = dict(
            schema="research-idea.v1",
            inputs={name: q.pin() for name, q in queries.items()},
            graph=graph_plan,
            sample=sample(main, e["annual_periods"]),
        )
        ledger = study._ledger
        key = ledger.register(
            plan,
            details,
            resume=bool(pending),
            evaluation_defaults=declarations.defaults(
                idea.evaluate, graph_plan["evaluation"]
            ),
        )
        try:
            forecasts, summaries = predictions.resolve(self, idea, main)
            original = idea
            prepared = prepared_inputs(queries, idea, forecasts, primary=primary)
            alignment = factor_info = None
            factor_records = []
            if idea.evaluate.factor_search is not None:
                factor_info, factor_records = factor_search.choose(
                    idea, e["factor_search"], prepared
                )
                if not factor_info["selected"]:
                    return _no_factor(
                        study,
                        key,
                        plan,
                        queries,
                        idea,
                        prepared,
                        factor_info,
                        factor_records,
                    )
                idea = factor_search.selected(
                    idea, factor_info["selected"]["parameters"]
                )
                graph_plan = idea.plan()
                e["horizons"] = graph_plan["evaluation"]["horizons"]
                alignment = factor_info["common_start"]
            rows, intermediate, coverage = graph(
                queries, idea, forecasts, prepared=prepared, start=alignment
            )
            with localcontext(RESEARCH_CONTEXT):
                split = split_at(rows, e)
                if factor_info is not None:
                    require(
                        rows[split]["date"] == factor_info["training_through"]
                        and rows[split + 1]["date"] == factor_info["validation_start"],
                        "factor selection and evaluation calendars differ",
                    )
                if idea.evaluate.observations:
                    return _observe(
                        study,
                        key,
                        plan,
                        queries,
                        idea,
                        rows,
                        split,
                        coverage,
                        intermediate,
                    )
                frozen = graph_plan
                search_summary = None
                trials = []
                if idea.evaluate.search is not None:
                    frozen, search_summary, trials = optimize(
                        rows[: split + 1],
                        graph_plan,
                        e["annual_periods"],
                        idea.evaluate.search,
                    )
                specs = comparisons(rows, frozen, split)
            scope = digest(plan)
            curves = []
            display, traces = _compare(
                main,
                e["annual_periods"],
                specs,
                [rows] * len(specs),
                scope,
                None,
                split,
                private=curves,
            )
            display["models"] = summaries
            configs = [s["config"] for s in specs]
            split = display["trials"][0]["result"]["training_periods"]
            labels = [s["label"] for s in specs]
            focus = (
                labels.index(e["focus"])
                if "focus" in e
                else (3 if e["strategies"] else 0)
            )
            metrics, series = analyze(
                rows,
                e["factor"],
                split,
                e["horizons"],
                e["annual_periods"],
                configs,
                traces,
                costs=e["costs"],
                holdings=[s.get("holding_bars", 1) for s in specs],
                single=factor_info is not None,
                sparse=e.get("sparse", False),
                focus=focus,
                panels=[
                    select(rows, dict(factor_ids=[f["id"] for f in s["features"]]))
                    for s in specs
                ],
            )
            if search_summary is not None:
                search_summary["validation_metrics"] = display["trials"][focus][
                    "result"
                ]["validation_metrics"]
                search_summary["validation_start"] = rows[split + 1]["date"]
                metrics["search"] = search_summary
                series["search"] = trials
            score_target(
                idea.evaluate,
                rows,
                split,
                e["annual_periods"],
                metrics,
                series,
                single=factor_info is not None,
            )
            if factor_info is not None:
                series["factor_search"] = factor_records
                series["frozen_graph"] = frozen
                factor_search.scored(original, idea, factor_info, metrics, series)
            with localcontext(RESEARCH_CONTEXT):
                metrics["walk_forward"] = _walk_forward(
                    rows, frozen, e["annual_periods"], split
                )
            metrics["annual_periods"] = e["annual_periods"]
            metrics["labels"] = labels
            for v in metrics["comparisons"] + metrics["cost_comparisons"]:
                v.update(
                    current_label=specs[v["current"]]["label"],
                    prior_label=specs[v["prior"]]["label"],
                )
            metrics["coverage"] = coverage
            metrics["paired"] = study._paired(plan, series)
            series["equity_curves"] = curves
            series["dates"] = [r["date"] for r in rows]
            require(
                digest(graph_plan) == digest(idea.plan())
                and (
                    idea is original or digest(plan["graph"]) == digest(original.plan())
                ),
                "a calculation mutated its declared parameters",
            )
            for q in queries.values():
                q.recheck()
            result = presentation.finish(
                ledger,
                key,
                display,
                metrics,
                series,
                builtins=(
                    lambda: factor_search.report(metrics, series),
                    lambda: search_report(metrics, series),
                    lambda: target_report(metrics),
                    lambda: reports(idea, queries, graph_plan, metrics, series, rows),
                    lambda: cleaning_exhibits(queries),
                    lambda: fee_report(metrics),
                ),
                callbacks=idea.evaluate.reports,
                intermediate=intermediate,
            )
            return Result(result, metrics, series, study, key, intermediate)
        except Exception as exc:
            ledger.failed(key, exc)
            raise

    def forecast(
        self, study_id, number, target, *, name=None, version="1", component="forecast"
    ):
        """Use the future-blind output of a reviewed forecast or its matching baseline in an Idea."""
        return predictions.declare(
            self,
            study_id,
            number,
            target,
            name=name,
            version=version,
            component=component,
        )

    def plan_neural(
        self,
        source,
        *,
        id,
        title,
        question,
        hypothesis,
        method,
        change,
        expected,
        documents=None,
        plan_digests=(),
        transfer_requests=(),
        **options,
    ):
        """Register a forecast, benchmark and evaluation before fitting.

        Pass target, train_bars and validation_bars in options.
        """
        return self._prepare_neural(
            source,
            id,
            title,
            question,
            documents,
            _details(
                hypothesis, method, change, expected, plan_digests, transfer_requests
            ),
            options,
        ).register()

    def preview_neural(
        self,
        source,
        *,
        id,
        title,
        question,
        hypothesis,
        method,
        change,
        expected,
        documents=None,
        plan_digests=(),
        transfer_requests=(),
        **options,
    ) -> dict:
        """Check local work and windows without registering or fitting.

        Pass target, train_bars and validation_bars in options.
        """
        self._require_local_mirror()
        return self._prepare_neural(
            source,
            id,
            title,
            question,
            documents,
            _details(
                hypothesis, method, change, expected, plan_digests, transfer_requests
            ),
            options,
        ).preview()

    def _prepare_neural(self, source, id, title, question, documents, details, options):
        from .neural import prepare

        study = Study(
            self, id, title=title, question=question, documents=documents, _defer=True
        )
        return prepare(self, study, source, details, sample, **options)

    def _require_local_mirror(self):
        from ...data_layer.research_drive_snapshot import LocalDirectoryTransport

        require(
            self._transport is None
            or (
                type(self._transport) is LocalDirectoryTransport
                and self._transport.root == self.root / "dev"
            ),
            "use the private, local development mirror",
        )

    def neural_status(self, key) -> dict:
        """Inspect a local forecast intent without consuming any result or dispatching."""
        from .neural import status

        self._require_local_mirror()
        return status(self.root, key)

    def test_neural(self, key):
        """Fit a local plan or consume an operator-verified model. Never dispatch a job."""
        from .neural import run

        return Result(*run(self, key))

    def replay_neural(
        self,
        id,
        number,
        *,
        hypothesis,
        change,
        expected,
        method,
        plan_digests=(),
        transfer_requests=(),
        **options,
    ):
        """Vary risk/cost assumptions, keep data, model and prediction benchmark fixed."""
        from .neural import replay

        return Result(
            *replay(
                self,
                self.study(id),
                number,
                _details(
                    hypothesis,
                    method,
                    change,
                    expected,
                    plan_digests,
                    transfer_requests,
                ),
                **options,
            )
        )

    def export_round(self, id, number) -> dict:
        """Stage one reviewed summary locally; this does not transfer any files."""
        from .exchange import export_round

        return export_round(self, id, number)

    def receive_round(self, approved_sha256):
        """Operator-only exact digest import; no trading, activation or scheduling."""
        from .exchange import receive

        return receive(self, approved_sha256)

    def export_curve(self, id, number, trial) -> dict:
        """Stage one reviewed trial's bounded detail for separate operator approval."""
        from .curves import export_curve

        return export_curve(self, id, number, trial)

    def receive_curve(self, approved_sha256):
        """Attach only an exact previously declared curve to an imported, reviewed round."""
        from .curves import receive_curve

        return receive_curve(self, approved_sha256)

    def propose(self, id, number, **choice) -> dict:
        """Compile a reviewed recipe without changing the operator's catalog."""
        from .recipes import propose

        return propose(self, id, number, **choice)

    def replay_candidate(self, approved_sha256):
        """Verify an explicitly approved development candidate, without catalog or trading writes."""
        from .replay import replay

        return replay(self, approved_sha256, _trial)
