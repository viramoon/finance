"""Read an original, local registration without scheduling work or loading code."""

from dataclasses import replace
from decimal import Decimal

from ..lab_files import check, digest, encode, locked
from .data import Source, parse_utc, require
from .forms import SHA, fingerprint, numeric, slug
from .ideas import Idea, Step, cost_levels
from .ledger import (
    DELIVERY,
    _head,
    _header,
    _history,
    _read,
    round_source,
    verified_source,
)
from .predictions import Forecast
from .replay import _settings, _step
from .search import Search


def _checked_defaults(spec, value):
    """Check the private instructions against the effective, registered evaluation."""
    require(
        isinstance(value, dict) and set(value) == {"costs", "strategies"},
        "invalid evaluation defaults",
    )
    levels, rules = value["costs"], value["strategies"]
    require(
        isinstance(levels, list)
        and all(isinstance(level, str) for level in levels)
        and cost_levels(spec["cost_bps"], levels) == spec["costs"]
        and isinstance(rules, list)
        and len(rules) == len(spec["strategies"]),
        "inconsistent evaluation defaults",
    )
    for rule, registered in zip(rules, spec["strategies"], strict=True):
        require(
            isinstance(rule, dict)
            and set(rule) == {"label", "inherited"}
            and rule["label"] == registered["label"]
            and isinstance(rule["inherited"], list)
            and all(
                k in ("cost_bps", "stop_loss", "percent") for k in rule["inherited"]
            )
            and len(set(rule["inherited"])) == len(rule["inherited"])
            and all(registered["settings"][k] == spec[k] for k in rule["inherited"]),
            "inconsistent strategy defaults",
        )
    return value


def defaults(evaluation, spec):
    """Equal values do not imply that an explicit strategy setting follows a common fee."""
    return _checked_defaults(
        spec,
        dict(
            costs=[numeric(level) for level in (evaluation.costs or ())],
            strategies=[
                dict(label=rule.label, inherited=list(rule.inherited))
                for rule in evaluation.strategies
            ],
        ),
    )


def read(study, number, pending):
    """Select only reachable intents. A pending execution has no outcome yet."""
    require(
        type(pending) is bool and not (pending and number is not None),
        "choose a completed round number or pending=True",
    )
    ledger = study._ledger
    folder = ledger.folder
    with locked(ledger.root):
        header = _header(folder)
        head = _head(folder)
        rows = _history(folder, head)
        if pending:
            node = head["pending"]
            require(node, "no pending execution")
            check(not rows or rows[-1]["verdict"] != "pending", "conflict")
            row = None
        else:
            number = len(rows) if number is None else number
            require(type(number) is int and 1 <= number <= len(rows), "unknown round")
            node = head["rounds"][number - 1]
            row = rows[number - 1]
        intent = _read(folder, node["intent"])
        check(intent["header"] == digest(header), "conflict")
        display = intent["display"]
        if pending:
            check(
                display["number"] == len(rows) + 1
                and display["parent"] == (rows[-1]["digest"] if rows else None),
                "conflict",
            )
        plan = intent["plan"]

    # Verify the selected local inputs against current grants even after review.
    # A delivery binds the displayed sample and the pins, never the source graph.
    transport = study.workspace.transport
    schema = plan["schema"]
    if schema == DELIVERY:
        check(row is not None and plan["sample"] == row["data"], "conflict")
        round_source(transport, folder, node, row)
    else:
        check("received" not in node, "conflict")
        if schema == "research-comparison.v1":
            pins, primary = {"primary": plan["query"]}, "primary"
        else:
            require(
                schema in ("research-idea.v1", "research-forecast.v1"),
                "unsupported research declaration",
            )
            pins = plan["inputs"]
            primary = (
                slug(plan["graph"]["primary"])
                if schema == "research-idea.v1"
                else "primary"
            )
            if row is not None:
                check(row["scope"] == digest(plan), "conflict")
        sample = plan["sample"]
        q = verified_source(transport, pins, sample, transfer=False, primary=primary)
        check(
            q.request.start == sample["start"] and q.request.end == sample["end"],
            "conflict",
        )
    evidence = None
    if "evaluation_defaults" in intent:
        check(schema == "research-idea.v1", "conflict")
        evidence = _checked_defaults(
            plan["graph"]["evaluation"], intent["evaluation_defaults"]
        )
    return header, display, plan, row["verdict"] if row else None, evidence


class MissingFunction(ValueError):
    """A local calculation cannot be restored from declarative recipes alone."""


def _function(key, functions):
    fn = functions.get(key)
    if fn is None:
        raise MissingFunction("provide the original Idea or the named local functions")
    require(fingerprint(fn) == key, "local function fingerprint mismatch")
    return fn


def _objective(value, functions):
    if isinstance(value, dict):
        return _function(value["local"], functions)
    return value


def _search(spec, functions):
    if spec is None:
        return None
    options = {k: v for k, v in spec.items() if k != "focus"}
    options["objective"] = _objective(spec["objective"], functions)
    return Search(**options)


def _evaluation(spec, functions, evidence):
    # Registration includes the effective fee even when all ten extra fee
    # levels were supplied. Evaluation adds that fee back when it validates.
    levels = spec["costs"]
    if len(levels) == 11:
        levels = [v for v in levels if Decimal(v) != Decimal(spec["cost_bps"])]
    obj = replace(
        _settings({**spec, "costs": levels}),
        observations=spec.get("observations", False),
        reports=tuple(_function(k, functions) for k in spec["reports"]),
        target=_objective(spec.get("target", "return"), functions),
        search=_search(spec.get("search"), functions),
        factor_search=_search(spec.get("factor_search"), functions),
    )
    if evidence is None:
        return obj
    return replace(
        obj,
        costs=tuple(evidence["costs"]),
        strategies=tuple(
            replace(rule, inherited=tuple(saved["inherited"]))
            for rule, saved in zip(obj.strategies, evidence["strategies"], strict=True)
        ),
    )


def _component(node, functions):
    if "forecast" in node:
        return Forecast(node["id"], node["version"], **node["forecast"])
    if "recipe" in node:
        return _step(node)
    return Step(
        node["id"],
        _function(node["algorithm"], functions),
        node["needs"],
        node["lookback"],
        node["version"],
        node["description"],
    )


def without_reports(graph):
    """Reports run after evaluation. They never supply an input to the calculation."""
    spec = graph["evaluation"]
    require(
        isinstance(spec["reports"], list)
        and all(isinstance(k, str) and SHA.fullmatch(k) for k in spec["reports"]),
        "invalid report references",
    )
    return {**graph, "evaluation": {**spec, "reports": []}}


def restore(
    header, display, plan, verdict, evidence, *, functions=None, omit_reports=False
):
    """Recover the registered graph, not the training winner or a replay grant."""
    require(
        plan["schema"] != DELIVERY, "received summary only; use the original workspace"
    )
    require(plan["schema"] == "research-idea.v1", "not an Idea registration")
    require(verdict != "aborted", "aborted round; inspect its declaration instead")
    require(
        functions is None or type(functions) is dict, "expected a local function map"
    )
    require(
        type(omit_reports) is bool and (not omit_reports or verdict is not None),
        "cannot omit reports from a pending execution",
    )
    functions = functions or {}
    graph = without_reports(plan["graph"]) if omit_reports else plan["graph"]
    pins = plan["inputs"]
    primary = graph["primary"]
    # Canonical storage sorts object keys, whereas the first input sets the clock.
    data = {}
    for alias in (primary, *(k for k in pins if k != primary)):
        pin = pins[alias]
        data[alias] = Source(
            **{k: v for k, v in pin.items() if k not in ("manifest", "fields")},
            fields=tuple(pin["fields"]),
        )
    idea = Idea(
        **header,
        hypothesis=display["hypothesis"],
        change=display["change"],
        expected=display["expected"],
        plan_digests=tuple(display.get("plan_digests", ())),
        transfer_requests=tuple(display.get("transfer_requests", ())),
        data=data,
        steps=[_component(n, functions) for n in graph["steps"]],
        evaluate=_evaluation(graph["evaluation"], functions, evidence),
    )
    require(
        encode(idea._as_registered(graph).plan()) == encode(graph),
        "unsupported or changed original graph",
    )
    # Registration normalizes UTC instants in the graph, but the generated
    # method paragraph retains the researcher's exact fractional precision.
    method, _, paragraph = display["method"].rpartition("\n")
    auto = idea.method_text()
    start = idea.evaluate.validation_start
    if paragraph != auto and isinstance(start, str) and "T" in start and start in auto:
        prefix, suffix = auto.split(start, 1)
        stamp = paragraph.removeprefix(prefix).removesuffix(suffix)
        require(parse_utc(stamp) == parse_utc(start), "changed original split time")
        idea = replace(idea, evaluate=replace(idea.evaluate, validation_start=stamp))
    idea = replace(idea, method=method)
    require(idea.method_text() == display["method"], "unsupported original method text")
    return idea
