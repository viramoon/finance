"""Matched, private cross-sections over individually auditable development rounds."""

from decimal import Decimal, localcontext
from statistics import mean

from ...core.research_decimal import RESEARCH_CONTEXT
from ...domain.research_diagnostics import cross_section
from ...domain.strategy_lab import _text
from ..lab_files import digest
from .data import CONTINUOUS, US_SESSIONS, from_pin, require
from .forms import slug
from .ideas import Idea, resolve_sources


def _member(workspace, member):
    if isinstance(member, Idea):
        graph = member.plan()
        identifier = slug(member.id)
        if "secondary_missing" in graph["evaluation"]:
            # A pending legacy run keeps its original row-level mask. Reject
            # mixed definitions before launching any of the panel members.
            try:
                study = workspace.study(identifier)
            except FileNotFoundError:
                study = None
            pending = study.pending() if study else None
            if pending and "graph" in pending["plan"]:
                graph = member._as_registered(pending["plan"]["graph"]).plan()
        queries = resolve_sources(workspace.transport, member)
    else:
        require(
            member.study.workspace.root == workspace.root,
            "all panel results must belong to this workspace",
        )
        identifier = member.study.id
        plan, key = member.study._ledger.retained(member.round["number"])
        require(
            key and plan["schema"] == "research-idea.v1",
            "choose an original local idea result",
        )
        graph = plan["graph"]
        queries = {
            k: from_pin(workspace.transport, pin) for k, pin in plan["inputs"].items()
        }
    e = graph["evaluation"]
    require(
        "factor_search" not in e, "use the same fixed factor definition for all members"
    )
    primary = queries[graph["primary"]]
    spec = dict(
        primary=graph["primary"],
        steps=graph["steps"],
        factor=e["factor"],
        horizons=e["horizons"],
        target=e.get("target", "return"),
        observations=e.get("observations", False),
        frequency=primary.request.frequency,
        clocks={k: q.request.clock for k, q in queries.items()},
    )
    if "secondary_missing" in e:
        spec["secondary_missing"] = e["secondary_missing"]
    return identifier, queries, spec


def _verified(workspace, member, queries):
    if isinstance(member, Idea):
        result = workspace.test(member)
    else:
        # Never accept caller-edited paths. Also reject a stale pre-review digest.
        result = member.study.result(member.round["number"])
        require(
            result.round["digest"] == member.round["digest"], "panel member changed"
        )
    plan, _ = result.study._ledger.retained(result.round["number"])
    require(
        {k: q.pin() for k, q in queries.items()} == plan["inputs"],
        "panel source changed",
    )
    return result


def _clock(primary, spec):
    facts = {}
    sessions = primary.sessions(
        minute=spec["frequency"] == "1m",
        observations=spec["observations"],
        facts=facts,
    )
    calendar = facts["calendar"]
    family = (
        "continuous"
        if calendar in CONTINUOUS
        else "us"
        if calendar in US_SESSIONS
        else calendar
    )
    return (
        (family, facts["adjustment_basis"]),
        [(bar["date"], stamp) for stamp, _, bar in sessions],
    )


def _runs(clocks):
    """Number of identical subsequent closes at every common signal, in linear time."""
    positions = [{k: j for j, k in enumerate(clock)} for clock in clocks[1:]]
    following = None
    result = {}
    run = 0
    for key in reversed(clocks[0]):
        here = [index.get(key, -1) for index in positions]
        if -1 in here:
            following = None
            continue
        contiguous = following is not None and all(
            next_index == index + 1
            for index, next_index in zip(here, following, strict=True)
        )
        run = run + 1 if contiguous else 0
        result[key[0]] = run
        following = here
    return result


def _compare(results, horizon, use_return, runs):
    name = ("labels_" if use_return else "target_labels_") + str(horizon)
    target = "forward_return" if use_return else "target_value"
    indexed = {
        alias: {(row["signal"], row["exit"]): row for row in result.series[name]}
        for alias, result in results.items()
    }
    matched = []
    for key in next(iter(indexed.values())):
        signal, exit_date = key
        if runs.get(signal, -1) < horizon or not all(
            key in m for m in indexed.values()
        ):
            continue
        values = {
            alias: dict(value=m[key]["value"], target=m[key][target])
            for alias, m in indexed.items()
        }
        matched.append(
            dict(
                signal=signal,
                exit=exit_date,
                values=values,
                **cross_section(values.values()),
            )
        )
    summary: dict = dict(
        state="matched" if matched else "no_common_window",
        matched=len(matched),
        coverage={
            alias: dict(available=len(points), unmatched=len(points) - len(matched))
            for alias, points in indexed.items()
        },
    )
    for field in ("ic", "rank_ic", "high_minus_low"):
        values = [Decimal(row[field]) for row in matched if row[field] is not None]
        summary[field + "_count"] = len(values)
        with localcontext(RESEARCH_CONTEXT):
            summary["mean_" + field] = _text(mean(values)) if values else None
    return summary, matched


def compare(workspace, members):
    """Report lost windows explicitly. Each source retains its own access controls."""
    plans = {slug(k): _member(workspace, v) for k, v in members.items()}
    ids, sources, specs = zip(*plans.values(), strict=True)
    spec = specs[0]
    main = spec["primary"]
    require(
        all(s == spec for s in specs), "match the factor, clocks, target and horizons"
    )
    require(len(set(ids)) == len(ids), "use distinct study IDs")
    require(
        len({q[main].request.instrument.upper() for q in sources}) == len(ids),
        "use distinct primary instruments",
    )
    results = {
        k: _verified(workspace, members[k], queries)
        for k, (_, queries, _) in plans.items()
    }
    bases, clocks = zip(*(_clock(q[main], spec) for q in sources), strict=True)
    require(len(set(bases)) == 1, "inconsistent session or adjustment basis")
    runs = _runs(clocks)
    horizons, series = {}, {}
    for h in spec["horizons"]:
        horizons[str(h)], series[str(h)] = _compare(
            results, h, spec["target"] == "return", runs
        )
    for queries in sources:
        for q in queries.values():
            q.recheck()
    metrics = dict(
        horizons=horizons,
        target=spec["target"],
        factor=spec["factor"],
        frequency=spec["frequency"],
        observations_only=spec["observations"],
        definition=digest(spec),
        members={
            alias: dict(
                study=r.study.id,
                number=r.round["number"],
                digest=r.round["digest"],
                instrument=r.round["data"]["instrument"],
            )
            for alias, r in results.items()
        },
    )
    return dict(results=results, metrics=metrics, series=series)
