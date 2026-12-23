"""One compact, publisher-only history for incremental inspection.

The history is a projection. Scheduling and acceptance always replay events.
"""

from ...core.research_plan import check_digest, check_int, digest, encode
from .events import View
from .exchange import Conflict, Exchange, Release, put

REASONS = (
    "none",
    "cancelled",
    "budget",
    "lease",
    "paused",
    "expiry",
    "expired",
    "ownership",
    "permission",
    "input",
    "conflict",
    "divergence",
    "no_score",
    "unverified",
    "incompatible",
    "holdout",
    "resources",
    "offline",
    "failed",
)
STATES = (
    "queued",
    "running",
    "paused",
    "blocked",
    "cancelled",
    "complete",
    "review",
    "expired",
)


def _check(record: dict, m: Release):
    r = m.request
    required = {
        "release",
        "revision",
        "sequence",
        "previous",
        "synced_at",
        "engine",
        "selection",
        "receipt",
        "report",
        "verdict",
        "status",
        "reason",
        "queue",
        "capability",
        "paper",
        "coverage",
        "resource_trend",
        "severity",
        "evidence",
        "next",
    }
    if (
        set(record) != required
        or record["release"] != m.key
        or record["engine"] != m.engine
    ):
        raise Conflict("Different summary protocol")
    check_int(record["revision"], low=0, high=128)
    check_int(record["sequence"], low=1, high=10000)
    check_int(record["synced_at"], low=1, high=2**40)
    check_digest(record["evidence"])
    if record["previous"]:
        check_digest(record["previous"])
    if (
        record["status"] not in STATES
        or record["reason"] not in REASONS
        or record["capability"] != r.compute
        or record["queue"] not in ("waiting", "ready", "active", "closed")
        or record["severity"] not in ("normal", "attention", "stop")
        or record["next"]
        not in ("wait", "reconcile", "inspect_report", "verify", "check_inputs", "none")
        or record["coverage"] not in ("unknown", "ready", "review", "blocked")
        or record["paper"] not in ("unknown", "review", "matched")
        or record["resource_trend"] not in ("unknown", "rising", "stable", "falling")
    ):
        raise Conflict("Invalid summary state")
    if record["status"] == "complete":
        for field in ("selection", "receipt", "report"):
            check_digest(record[field])
        valid = (
            ("simulation",)
            if r.snapshot == "synthetic"
            else ("rejected", "inconclusive")
        )
        if record["verdict"] not in valid or record["reason"] != "none":
            raise Conflict("Invalid research verdict")
    elif record["verdict"] != "unknown" or any(
        record[k] != "" for k in ("selection", "receipt", "report")
    ):
        raise Conflict("Unverified report")


def latest(ex: Exchange, m: Release) -> dict | None:
    records = ex.records(ex.inputs, f"v2-summary-{m.request.key}-")
    for record in records.values():
        _check(record, m)
    previous = ""
    revision = 0
    last = None
    for sequence, (key, record) in enumerate(
        sorted(records.items(), key=lambda row: row[1]["sequence"]), 1
    ):
        if (
            record["sequence"] != sequence
            or record["previous"] != previous
            or record["revision"] < revision
        ):
            raise Conflict("Summary history forked or missing")
        last, previous, revision = record, key, record["revision"]
    return last


def append(ex: Exchange, view: View, progress: dict, *, predecessor: dict | None):
    m = view.manifest
    key = m.request.key
    previous = latest(ex, m)
    status = progress["status"]
    complete = status == "complete"
    frozen = status in ("review", "blocked", "expired")
    record = {
        "release": m.key,
        "revision": view.directive.revision,
        "engine": m.engine,
        "selection": view.freeze if complete else "",
        "receipt": view.final_key if complete else "",
        "capability": m.request.compute,
        "queue": "closed"
        if status in ("complete", "cancelled", "expired")
        else "active"
        if view.active
        else "ready"
        if view.free
        else "waiting",
        "severity": "stop"
        if frozen
        else "attention"
        if (
            view.failures
            or progress["coverage"] in ("blocked", "review")
            or progress["paper"] == "review"
        )
        else "normal",
        "next": "inspect_report"
        if complete
        else "verify"
        if progress["reason"] == "unverified"
        else "reconcile"
        if status == "review"
        else "check_inputs"
        if status == "blocked"
        else "none"
        if status in ("cancelled", "expired")
        else "wait",
        "evidence": digest(encode(sorted(a.last.key for a in view.attempts.values()))),
        **{
            k: progress[k]
            for k in (
                "status",
                "reason",
                "verdict",
                "report",
                "coverage",
                "paper",
                "resource_trend",
            )
        },
    }
    if previous is not None:
        if previous["revision"] > view.directive.revision:
            raise Conflict("Stale publisher revision")
        if all(previous[k] == v for k, v in record.items()):
            return
    if previous != predecessor:
        # Never splice a projection computed before a different publisher
        # advanced the history onto the end of that newer history.
        raise Conflict("Concurrent summary update")
    record.update(
        {
            "previous": digest(encode(previous)) if previous is not None else "",
            "sequence": 1 if previous is None else previous["sequence"] + 1,
            "synced_at": progress["synced_at"],
        }
    )
    _check(record, m)
    if ex.directive(m.request, require_settled=True) != view.directive:
        raise Conflict("Stale summary control")
    raw = encode(record)
    put(ex.inputs, f"v2-summary-{key}-{digest(raw)}.json", raw)
    if latest(ex, m) != record:
        raise Conflict("Summary not visible")
