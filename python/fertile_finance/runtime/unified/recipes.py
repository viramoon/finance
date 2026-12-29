"""Reviewed, versioned indicator recipes. Dependencies are data, never Python source."""

from decimal import Decimal

from ...domain.strategy_lab import validate_config
from ..lab_files import digest, locked, store
from .data import PRICE, from_pin, require
from .forms import SHA, factor_value, plain, reference, slug
from .ideas import indicator, _step
from .replay import _reachable, _factor, candidate

SCHEMA = "indicator-strategy.v1"
DOMAIN_FIELDS = ("domain", "instrument", "frequency", "kind", "clock")


def _nodes(recipe):
    """Only reconstruct named, audited operations with bounded parameters."""
    nodes = recipe["steps"]
    alias = slug(recipe["primary"])
    require(1 <= len(nodes) <= 120, "indicator count out of bounds")
    known = set()
    available = {f"{alias}.{s}" for s in (*PRICE, *PRICE.values())}
    result = []
    for item in nodes:
        obj = item.get("recipe")
        require(
            obj and obj["schema"] == "indicator.v1",
            "custom functions remain private research",
        )
        node = indicator(
            item["id"],
            obj["op"],
            *obj["inputs"],
            period=obj["period"],
            parameters=obj["parameters"],
            version=item["version"],
            description=item["description"],
        )
        require(
            node.spec() == item
            and node.id not in known
            and node.id != alias
            and set(node.needs) <= available | known,
            "unexpected indicator parameters or dependency",
        )
        known.add(node.id)
        result.append(node)
    return result


def propose(workspace, id, number, *, label, strategy_id, version, title, replay=False):
    """No catalog change, upload, or activation. Names refer to a retained experiment."""
    study = workspace.study(id)
    history = study.snapshot()
    plan, key = study._ledger.retained(number)
    row = history["rounds"][number - 1]
    require(
        key and row["verdict"] == "retain" and plan["schema"] == "research-idea.v1",
        "only reviewed, retained local ideas may be proposed",
    )
    trials = [t for t in row["trials"] if t["label"] == label]
    require(len(trials) == 1, "select a unique trial label")
    trial = trials[0]
    graph = plan["graph"]
    require(type(replay) is bool, "invalid candidate mode")
    spec = graph["evaluation"]
    if (
        replay
        or len(plan["inputs"]) > 1
        or trial.get("holding_bars", 1) != 1
        or spec.get("sparse")
        or spec.get("search")
        or spec.get("factor_search")
        or spec.get("target")
        or spec.get("validation_start")
        or row["data"]["frequency"] != "1d"
        or any(
            step.get("recipe", {}).get("schema") == "expression.v1"
            for step in graph["steps"]
        )
    ):
        return candidate(study, history, row, plan, trial, strategy_id, version, title)
    primary = graph["primary"]
    pin = plan["inputs"][primary]
    q = from_pin(workspace.transport, pin)
    require(q.manifest.envelope.license.cross_device, "no cross-device permission")
    names = [f["id"] for f in trial["factors"]]
    nodes = _reachable(graph["steps"], names)
    strategy = dict(
        **reference(strategy_id, version),
        title=plain(title, 192),
        summary=plain(row["finding"]),
        factor_ids=names,
        config=trial["result"]["config"],
    )
    recipe = dict(
        schema=SCHEMA,
        source={k: pin[k] for k in DOMAIN_FIELDS},
        primary=primary,
        steps=nodes,
        study=slug(id),
        number=number,
        round_digest=row["digest"],
        documents=history["documents"],
        strategy=strategy,
    )
    _nodes(recipe)
    recipe["factors"] = [_factor(nodes, k) for k in names]
    token = digest(recipe)
    with locked(workspace.root):
        store(workspace.root, f"compiled/{token}.json", recipe)
    return dict(sha256=token, candidate=recipe)


def validate(recipe, q, book, strategies, reserved):
    require(
        set(recipe)
        == {
            "schema",
            "source",
            "primary",
            "steps",
            "study",
            "number",
            "round_digest",
            "documents",
            "strategy",
            "factors",
        }
        and recipe["schema"] == SCHEMA
        and SHA.fullmatch(recipe["round_digest"])
        and type(recipe["number"]) is int
        and recipe["number"] > 0
        and slug(recipe["study"]),
        "invalid research recipe",
    )
    require(
        recipe["source"] == {k: q.pin()[k] for k in DOMAIN_FIELDS},
        "wrong strategy data domain",
    )
    item = recipe["strategy"]
    names = item["factor_ids"]
    require(
        item in strategies and not reserved.intersection(names),
        "missing, changed or reserved strategy factors",
    )
    validate_config(item["config"], len(names))
    _nodes(recipe)
    require(
        recipe["steps"] == _reachable(recipe["steps"], names),
        "recipe has unused operations",
    )
    factors = [_factor(recipe["steps"], k) for k in names]
    require(
        factors == recipe["factors"] and all(f in book["factors"] for f in factors),
        "factor formula or version is not in the reviewed catalog",
    )
    require(
        all(
            reference(**doc)
            in [reference(d["id"], d["version"]) for d in book["documents"]]
            for doc in recipe["documents"]
        ),
        "missing research document version",
    )
    return names


def compute(bars, recipes):
    """Recompute each factor over causal history. No formula parsing, callbacks or eval."""
    collected = {}
    for recipe in recipes:
        series = {}
        for node in _nodes(recipe):
            for dep in node.needs:
                if "." in dep and dep not in series:
                    col = dep.split(".", 1)[1]
                    field = {v: k for k, v in PRICE.items()}.get(col, col)
                    series[dep] = [Decimal(row[field]) for row in bars]
            series[node.id] = _step(node, series, len(bars))
        for output in recipe["strategy"]["factor_ids"]:
            seq = series[output]
            start = next((i for i, v in enumerate(seq) if v is not None), len(seq))
            require(
                start < len(seq) and all(v is not None for v in seq[start:]),
                "missing recipe inputs",
            )
            values = [factor_value(v) for v in seq[start:]]
            require(
                output not in collected or collected[output] == values,
                "inconsistent factor implementation",
            )
            collected[output] = values
    return collected
