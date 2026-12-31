"""Independent development reproduction. No callable deserialization or execution grant."""

from copy import deepcopy
from dataclasses import replace
from decimal import localcontext
from hashlib import sha256

from ...core.research_decimal import RESEARCH_CONTEXT
from ...domain.research_diagnostics import daily_path
from ...domain.research_expression import formula
from ..lab_files import decode, digest, encode, locked, store
from ..strategy_library import _private, _read
from .data import day_ns, from_pin, parse_utc, require, utc
from .forms import SHA, plain, reference, slug
from .ideas import (
    Idea,
    Evaluation,
    Strategy,
    comparisons,
    expression,
    graph,
    indicator,
    resolve_sources,
    split_at,
)

SCHEMA = "research-replay.v1"
LIMIT = 4 * 1024**2


def _reachable(nodes, outputs):
    needed = set(outputs)
    chain = []
    for item in reversed(nodes):
        if item["id"] in needed:
            chain.append(item)
            needed.update(v for v in item["needs"] if "." not in v)
    require(needed == {n["id"] for n in chain}, "missing indicator dependency")
    return list(reversed(chain))


def _factor(nodes, key):
    item = next(s for s in nodes if s["id"] == key)
    formulas = []
    for step in _reachable(nodes, [key]):
        op = step["recipe"]
        if op["schema"] == "expression.v1":
            formulas.append(f"{step['id']} = {formula(op['tree'])} [{op['unit']}]")
            continue
        params = ", ".join(op["parameters"])
        inputs = ", ".join(op["inputs"])
        params = f", {params}" if params else ""
        formulas.append(
            f"{step['id']} = {op['op']}({inputs}, period={op['period']}{params})"
        )
    return dict(
        id=key,
        version=item["version"],
        title=key,
        summary=item["description"] or key,
        formula="\n".join(formulas),
    )


def _step(node):
    recipe = node.get("recipe")
    require(isinstance(recipe, dict), "custom functions remain private research")
    extra = dict(version=node["version"], description=node["description"])
    if recipe.get("schema") == "indicator.v1":
        step = indicator(
            node["id"],
            recipe["op"],
            *recipe["inputs"],
            period=recipe["period"],
            parameters=recipe["parameters"],
            **extra,
        )
    elif recipe.get("schema") == "expression.v1":
        step = expression(node["id"], recipe["tree"], unit=recipe["unit"], **extra)
    else:
        raise ValueError("unrecognized replay operation")
    require(encode(step.spec()) == encode(node), "changed declaration or recipe digest")
    return step


def _settings(spec):
    strategies = tuple(
        Strategy(
            item["label"],
            tuple(item["factors"]),
            item["settings"],
            item["primary_factor"],
            holding_bars=item.get("holding_bars"),
        )
        for item in spec["strategies"]
    )
    return Evaluation(
        spec["factor"],
        horizons=tuple(spec["horizons"]),
        annual_periods=spec["annual_periods"],
        cost_bps=spec["cost_bps"],
        percent=spec["percent"],
        stop_loss=spec["stop_loss"],
        costs=tuple(spec["costs"]),
        strategies=strategies,
        validation_start=spec["validation_start"],
        folds=spec["folds"],
        focus=spec.get("focus"),
        target=spec.get("target", "return"),
        holding_bars=spec.get("holding_bars", 1),
        sparse=spec.get("sparse", False),
    )


def _evaluation(spec):
    obj = _settings(spec)
    require(
        encode(obj.spec()) == encode(spec),
        "unsupported replay evaluation or local objective",
    )
    return obj


def _rebuild(transport, recipe):
    require(
        set(recipe)
        == set(
            "schema study number round_digest documents strategy factors primary inputs steps evaluation trial proof".split()
        )
        and recipe["schema"] == SCHEMA
        and type(recipe["number"]) is int
        and recipe["number"] > 0
        and slug(recipe["study"])
        and SHA.fullmatch(recipe["round_digest"])
        and SHA.fullmatch(recipe["proof"]),
        "invalid candidate identity",
    )
    require(
        isinstance(recipe["documents"], list) and len(recipe["documents"]) <= 32,
        "invalid documents",
    )
    for document in recipe["documents"]:
        reference(**document)
    rule = recipe["strategy"]
    require(
        set(rule) == {"id", "version", "title", "summary", "factor_ids", "config"},
        "invalid strategy",
    )
    reference(rule["id"], rule["version"])
    plain(rule["title"], 192)
    plain(rule["summary"])
    info = recipe["trial"]
    require(
        set(info)
        == {
            "label",
            "primary_factor",
            "holding_bars",
            "horizon_days",
            "training_periods",
            "validation_periods",
        }
        | (info.keys() & {"alignment_start"}),
        "invalid trial description",
    )
    if "alignment_start" in info:
        value = info["alignment_start"]
        require(isinstance(value, str), "invalid alignment")
        if "T" in value:
            require(utc(parse_utc(value)) == value, "invalid UTC alignment")
        else:
            day_ns(value)
    plain(info["label"], 192)
    slug(info["primary_factor"])
    require(
        all(
            type(info[k]) is int and info[k] > 0
            for k in (
                "holding_bars",
                "horizon_days",
                "training_periods",
                "validation_periods",
            )
        ),
        "invalid trial window",
    )
    require(
        isinstance(recipe["steps"], list)
        and 1 <= len(recipe["steps"]) <= 120
        and isinstance(recipe["inputs"], dict)
        and 1 <= len(recipe["inputs"]) <= 32,
        "invalid replay graph dimensions",
    )
    steps = [_step(node) for node in recipe["steps"]]
    settings = dict(recipe["evaluation"])
    mask = settings.pop("secondary_missing", None)
    evaluation = _evaluation(settings)
    primary = slug(recipe["primary"])
    pins = recipe["inputs"]
    require(primary in pins, "primary data missing")
    data = {}
    for key in [primary, *(alias for alias in pins if alias != primary)]:
        slug(key)
        q = from_pin(transport, pins[key])
        require(
            encode(q.pin()) == encode(pins[key])
            and q.manifest.envelope.license.cross_device,
            "source version, current grant or development evidence changed",
        )
        # Select fields from the graph a second time to reject surplus columns.
        data[key] = replace(q.request, fields=())
    idea = Idea(
        recipe["study"],
        rule["title"],
        rule["summary"],
        "replay",
        "replicate",
        data,
        [*steps],
        evaluation,
        _legacy_joint_mask=mask is None,
    )
    plan = idea.plan()
    require(
        encode(plan["evaluation"]) == encode(recipe["evaluation"]),
        "unsupported secondary field alignment",
    )
    inputs = resolve_sources(transport, idea)
    require(
        encode({k: q.pin() for k, q in inputs.items()}) == encode(pins),
        "declared source projections differ",
    )
    names = rule["factor_ids"]
    require(
        isinstance(names, list)
        and 1 <= len(names) <= 32
        and len(set(names)) == len(names)
        and set(names) <= {s.id for s in steps}
        and [_factor(recipe["steps"], k) for k in names] == recipe["factors"],
        "factor declaration mismatch",
    )
    return idea, plan, inputs


def _proof(recipe, trial, daily, curve):
    # Scope and run IDs include the local plan. Verify exact full-resolution
    # paths and all comparable numeric evidence, independently of Web thinning.
    summary = {
        k: v for k, v in trial.items() if k not in ("result", "curve", "curve_digest")
    }
    result = {
        k: v
        for k, v in trial["result"].items()
        if k not in ("run_id", "equity_curve", "strategy_id", "version")
    }
    declaration = {k: v for k, v in recipe.items() if k != "proof"}
    return digest([declaration, summary, result, digest(daily), digest(curve)])


def candidate(study, history, row, plan, trial, strategy_id, version, title):
    """Freeze the reviewed settings, not the search process, report callbacks or raw rows."""
    series = study.series(row["number"])
    graph_plan = series.get("frozen_graph", plan["graph"])
    nodes = graph_plan["steps"]
    for item in nodes:
        _step(item)
    spec = deepcopy(graph_plan["evaluation"])
    require(
        isinstance(spec.get("target", "return"), str) and not spec.get("observations"),
        "local objective or observations cannot be replayed",
    )
    spec.update(reports=[], annual_periods=row["data"]["annual_periods"])
    spec.pop("search", None)
    spec.pop("factor_search", None)
    result = trial["result"]
    for rule in spec["strategies"]:
        if rule["label"] == trial["label"]:
            rule.update(
                settings=result["config"], holding_bars=trial.get("holding_bars", 1)
            )
    names = [f["id"] for f in trial["factors"]]
    choice = dict(
        label=trial["label"],
        primary_factor=trial["primary_factor"]["id"],
        holding_bars=trial.get("holding_bars", 1),
        horizon_days=trial["horizon_days"],
        training_periods=result["training_periods"],
        validation_periods=result["validation_periods"],
    )
    if "frozen_graph" in series:
        choice["alignment_start"] = row["data"].get("start_at", row["data"]["start"])
    strategy = dict(
        **reference(strategy_id, version),
        title=plain(title, 192),
        summary=plain(row["finding"]),
        factor_ids=names,
        config=result["config"],
    )
    recipe = dict(
        schema=SCHEMA,
        study=study.id,
        number=row["number"],
        round_digest=row["digest"],
        documents=history["documents"],
        strategy=strategy,
        factors=[_factor(nodes, k) for k in names],
        primary=graph_plan["primary"],
        inputs=plan["inputs"],
        steps=nodes,
        evaluation=spec,
        trial=choice,
    )
    require(
        "equity_curves" in series, "this historical round has no complete path proof"
    )
    index = row["trials"].index(trial)
    recipe["proof"] = _proof(
        recipe, trial, series["daily"][index], series["equity_curves"][index]
    )
    require(len(encode(recipe)) <= LIMIT, "oversized research replay")
    _rebuild(study.workspace.transport, recipe)
    key = digest(recipe)
    with locked(study.workspace.root):
        store(study.workspace.root, f"compiled/{key}.json", recipe)
    return dict(sha256=key, candidate=recipe)


def replay(workspace, key, evaluate):
    require(
        isinstance(key, str) and SHA.fullmatch(key),
        "expected an approved candidate SHA-256",
    )
    folder = workspace.root / "compiled"
    _private(folder, directory=True)
    raw = _read(folder / (key + ".json"), LIMIT)
    require(sha256(raw).hexdigest() == key, "unapproved replay bytes")
    recipe = decode(raw)
    require(encode(recipe) == raw, "expected a canonical research replay")
    idea, plan, inputs = _rebuild(workspace.transport, recipe)
    rows, _, _ = graph(inputs, idea, start=recipe["trial"].get("alignment_start"))
    e = plan["evaluation"]
    info = recipe["trial"]
    rule = recipe["strategy"]
    with localcontext(RESEARCH_CONTEXT):
        split = split_at(rows, e)
        trials = comparisons(rows, plan, split)
    matched = [v for v in trials if v["label"] == info["label"]]
    require(len(matched) == 1, "no unique trial to reproduce")
    spec = matched[0]
    require(
        spec["config"] == rule["config"]
        and [f["id"] for f in spec["features"]] == rule["factor_ids"]
        and spec.get("holding_bars", 1) == info["holding_bars"]
        and spec["horizon_days"] == info["horizon_days"]
        and spec["primary_factor"] == info["primary_factor"]
        and split == info["training_periods"]
        and len(rows) - 1 - split == info["validation_periods"],
        "candidate parameters or date coverage differ",
    )
    paths = []
    trial, trace = evaluate(
        spec, rows, e["annual_periods"], key, validation_split=split, private=paths
    )
    daily = daily_path(trace, split, rows[split]["date"])
    require(
        _proof(recipe, trial, daily, paths[0]) == recipe["proof"],
        "candidate proof mismatch",
    )
    for q in inputs.values():
        q.recheck()
    receipt = dict(
        schema="research-receipt.v1",
        candidate_sha256=key,
        study=recipe["study"],
        number=recipe["number"],
        round_digest=recipe["round_digest"],
        proof=recipe["proof"],
        state="verified",
        validation_metrics=trial["result"]["validation_metrics"],
    )
    with locked(workspace.root):
        require(
            _read(folder / (key + ".json"), LIMIT) == raw,
            "candidate changed during replay",
        )
        store(workspace.root, f"replayed/{key}.json", receipt)
    return receipt
