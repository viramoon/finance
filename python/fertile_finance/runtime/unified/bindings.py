"""One binding pins a shared data object. Derived bar panels live only in memory."""

from secrets import token_hex

from ...domain.strategy_lab import validate_rows
from ...domain.volume_anchor_panel import build_panel, build_momentum
from ..lab_files import check, digest, optional, store, load
from . import models, recipes
from .data import INPUT_ERRORS, from_pin, local, require
from .forms import reference, slug, SHA

SCHEMA = "strategy-data-binding.v1"
ANCHOR = {
    "vol-poc-30",
    "vol-poc-40",
    "vol-poc-reversion-30-40",
    "regime-sma200-vol-state",
}
MOMENTUM = {"vol-expvwap-momentum-40", "price-momentum-40"}


def _selection(book, ids):
    found = [s for s in book["strategies"] if s["id"] in ids]
    require(0 < len(found) == len(ids), "select distinct catalog strategies")
    return found


def _versions(book, strategies, approved):
    requested = {i for s in strategies for i in s["factor_ids"]}
    versions = {f["id"]: f["version"] for f in book["factors"] if f["id"] in requested}
    require(requested == set(versions), "missing factor")
    require(
        requested <= ANCHOR | MOMENTUM | set(models.FACTOR_NAMES.values()) | approved,
        "unrecognized production factor; local research accepts arbitrary Step functions",
    )
    require(
        all(versions[f] == "1" for f in requested & (ANCHOR | MOMENTUM)),
        "factor version has no audited runtime implementation",
    )
    return versions


def _derive(bars, versions, loaded, programs):
    collected = recipes.compute(bars, programs)
    if ANCHOR & versions.keys():
        base = build_panel(bars)
        for key in ANCHOR & versions.keys():
            collected[key] = [row["factors"][key] for row in base]
    for key in MOMENTUM & versions.keys():
        values = build_momentum(bars, volume_weighted=key.startswith("vol-"))
        collected[key] = [r["factors"][key] for r in values]
    start = max(
        [
            0,
            *[len(bars) - len(v) for v in collected.values()],
            *[models._length(m) for _, m in loaded],
        ]
    )
    n = len(bars) - start
    require(
        n >= 9, "need at least nine complete sessions after warmup and model selection"
    )
    extra, adjustments = models.predict(loaded, bars, start) if loaded else ({}, {})
    collected.update(extra)
    require(
        collected.keys() == versions.keys(), "not every factor has a reviewed source"
    )
    rows = [
        {
            **{k: r[k] for k in ("date", "open", "high", "low", "close")},
            "factors": {k: collected[k][i - n] for k in sorted(versions)},
        }
        for i, r in enumerate(bars[start:])
    ]
    validate_rows(rows)
    return rows, adjustments


def _execution_policy(q, signals):
    if signals:
        require(
            q.request.clock == "recorded"
            and "research-only" not in q.manifest.envelope.topics
            and "assumed-close" not in q.manifest.envelope.topics,
            "signals require actual recorded visibility and a production-eligible source",
        )


def _programs(root, keys):
    require(
        len(keys) <= 32 and len(set(keys)) == len(keys), "repeated or excessive recipes"
    )
    result = []
    for code in keys:
        require(
            isinstance(code, str) and SHA.fullmatch(code),
            "expected approved recipe digest",
        )
        recipe = load(root / "compiled" / (code + ".json"))
        require(digest(recipe) == code, "changed indicator implementation")
        result.append(recipe)
    return result


def binding(
    root,
    book,
    query,
    strategies,
    annual_periods,
    model_links,
    allow_signals,
    approved_recipes=(),
):
    require(
        type(annual_periods) is int
        and 1 <= annual_periods <= 366
        and type(allow_signals) is bool,
        "invalid binding controls",
    )
    q = from_pin(local(root), query.pin())
    _execution_policy(q, allow_signals)
    selected = _selection(book, strategies)
    require(
        set(model_links) <= set(strategies), "model attached to an unselected strategy"
    )
    links = []
    for s in selected:
        m = s["id"]
        if m in model_links:
            links.append(models.link(root, q, s, **model_links[m]))
        else:
            require(
                not set(s["factor_ids"]) & set(models.FACTOR_NAMES.values()),
                "strategy lacks a model",
            )
    require(
        len({e["summary"]["venue"] for e in links}) <= 1,
        "compare different training venues in separate bindings",
    )
    approved = set()
    programs = _programs(root, approved_recipes)
    for recipe in programs:
        names = recipes.validate(
            recipe,
            q,
            book,
            selected,
            ANCHOR | MOMENTUM | set(models.FACTOR_NAMES.values()),
        )
        approved.update(names)
    require(
        len({r["strategy"]["id"] for r in programs}) == len(programs),
        "multiple recipes for a strategy",
    )
    base = dict(
        schema=SCHEMA,
        recipes=list(approved_recipes),
        catalog=digest(book),
        query=q.pin(),
        allowed=[[s["id"], s["version"]] for s in selected],
        versions=_versions(book, selected, approved),
        annual_periods=annual_periods,
        models=links,
        instrument=q.request.instrument,
        local_signals=allow_signals,
    )
    panel, _, _, _ = render(root, base)
    return {**base, "panel": digest(panel), "generation": token_hex(16)}


def verify(root, binding):
    check(binding["schema"] == SCHEMA, "conflict")
    q = from_pin(local(root), binding["query"])
    check(q.request.instrument == binding["instrument"], "conflict")
    signals = binding["local_signals"]
    _execution_policy(q, signals)
    loaded = models.resolve(root, q, binding["models"], signals=signals)
    return q, loaded


def display_allowed(root, binding, panel):
    """Recheck the exact binding after the backtest. Old panels have no grant."""
    if "query" not in binding:
        return False
    try:
        pin = binding["query"]
        q = from_pin(local(root), pin)
        return (
            digest(q.pin()) == digest(pin)
            and q.ref.canonical_uri == panel["provenance"]
            and q.request.instrument == binding["instrument"]
            and q.may_display_close()
        )
    except INPUT_ERRORS:
        return False


def render(root, binding, *, extension=None):
    q, loaded = verify(root, binding)
    facts = {}
    history = q.sessions(facts=facts)
    bars = [b for _, _, b in history]
    if extension is not None:
        require(extension["binding"] == digest(binding), "wrong extension binding")
        other = from_pin(local(root), extension["query"])
        _execution_policy(other, binding["local_signals"])
        for k in (
            "domain",
            "instrument",
            "frequency",
            "clock",
            "kind",
            "start",
            "fields",
        ):
            require(
                extension["query"][k] == binding["query"][k],
                "only append an identical series",
            )
        require(
            q.manifest.envelope.source == other.manifest.envelope.source
            and q.at <= other.at,
            "source or cutoff regressed",
        )
        later_facts = {}
        full = other.sessions(facts=later_facts)
        later = [b for _, _, b in full]
        require(
            facts == later_facts
            and len(later) > len(bars)
            and full[: len(bars)] == history,
            "revised data requires restudy and a new binding",
        )
        bars = later
    rows, adjustments = _derive(
        bars, binding["versions"], loaded, _programs(root, binding.get("recipes", []))
    )
    ref = reference(slug("domain-" + q.ref.hex_digest[:16]), q.ref.version_key)
    panel = {
        **ref,
        "schema": "strategy-panel.v1",
        "partition": "development",
        "annual_periods": binding["annual_periods"],
        "factor_versions": binding["versions"],
        "provenance": q.ref.canonical_uri,
        "rows": rows,
    }
    summaries = [s for s, _ in loaded]
    venue = summaries[0]["venue"] if summaries else "local_worker"
    return panel, adjustments, summaries, venue


def extension(root, binding):
    check(optional(root / "next.json") is None, "conflict")
    value = optional(root / _extension_path(root, binding))
    if value is not None and value["binding"] == digest(binding):
        return value
    return None


def _extension_path(root, binding):
    if optional(root / "binding.json") == binding:
        return "next-source.json"
    return f"selections/extensions/{digest(binding)}.json"


def extend(root, binding, q, *, preview=False):
    prior = extension(root, binding)
    value = {"binding": digest(binding), "query": q.pin()}
    panel, *_ = render(root, binding, extension=value)
    if prior is not None:
        last, *_ = render(root, binding, extension=prior)
        prev = from_pin(local(root), prior["query"])
        prev_rows = prev.sessions()
        require(
            q.at >= prev.at
            and q.sessions()[: len(prev_rows)] == prev_rows
            and panel["rows"][: len(last["rows"])] == last["rows"],
            "cannot revise or rewind a live prefix",
        )
    if not preview:
        store(root, _extension_path(root, binding), value, replace=True)
    return panel["rows"][-1]["date"]
