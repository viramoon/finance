"""Offline evaluation of one approved expectation feed at a pinned macro checkpoint."""

from collections import defaultdict
import re
from time import time_ns

from ..core.macro_event import TEXT, check_event, decimal_value, nanos
from ..core.research_plan import MAX_MARKS, check_digest, digest, exact
from .macro_archive import MacroArchive
from .macro_seed import document

GROUPS = ("core_pce", "cpi", "payrolls", "policy_rate", "eps")
RIGHTS = (
    "local_storage",
    "non_display",
    "remote_backup",
    "research_snapshot",
    "hosted",
)
METHODS = {
    "survey_consensus",
    "analyst_consensus",
    "market_consensus",
    "consensus",
    "estimate",
}
IDENTITY = ("series", "measure", "period", "release_id")
EPS = {"issuer", "issuer_id", "fiscal_period", "currency", "eps_basis", "split_basis"}
BREAKS = {"estimate_missing", "withdrawn", "schedule_moved"}


def _text(value):
    return isinstance(value, str) and TEXT.fullmatch(value) and value.strip()


def _identity(event):
    return tuple(event[k] for k in IDENTITY)


def _events(rows, cutoff):
    if not isinstance(rows, list) or not 2 <= len(rows) <= 1024:
        raise ValueError("reviewed event list required")
    periods = defaultdict(dict)
    rows_by_id = set()
    for event in rows:
        if (
            not isinstance(event, dict)
            or set(event)
            != {
                *IDENTITY,
                "group",
                "unit",
                "method",
                "basis",
                "scheduled_ns",
                "released_ns",
                "evidence_sha256",
            }
            or any(not _text(v) for k, v in event.items() if k != "basis")
            or event["group"] not in GROUPS
            or event["method"] not in METHODS
            or not 0 < nanos(event["released_ns"]) <= cutoff
            or not nanos(event["scheduled_ns"])
        ):
            raise ValueError("invalid trial event")
        check_digest(event["evidence_sha256"])
        basis = event["basis"]
        earnings = event["group"] == "eps"
        if (
            not isinstance(basis, dict)
            or set(basis) != (EPS if earnings else {"basis"})
            or not all(_text(v) for v in basis.values())
            or earnings
            and (
                basis["fiscal_period"] != event["period"]
                or not re.fullmatch("[A-Z]{3}", basis["currency"])
            )
        ):
            raise ValueError("review the expected unit and basis")
        key = (
            event["group"],
            event["series"],
            event["measure"],
            basis.get("issuer_id"),
        )
        sample = periods[key]
        if event["period"] in sample or _identity(event) in rows_by_id:
            raise ValueError("duplicate observation period")
        rows_by_id.add(_identity(event))
        sample[event["period"]] = (event["released_ns"], event["release_id"])
    if any(
        len({v[i] for v in sample.values()}) < 2
        for sample in periods.values()
        for i in (0, 1)
    ):
        raise ValueError("at least two distinct releases per series required")


def _validate(archive, alias, data):
    if (
        set(data)
        != {
            "schema",
            "source",
            "license",
            "expires_ns",
            "checkpoint",
            "cutoff_ns",
            "reviewed",
            "events",
            "rights",
            "terms_sha256",
            "monthly_cost",
            "currency",
            "monthly_hours",
        }
        or data["schema"] != "source-trial.v1"
        or data["reviewed"] is not True
        or data["source"] != archive.source(alias)
        or data["license"] != archive.license_id(alias)
        or data["currency"] not in {"USD", "EUR"}
    ):
        raise ValueError("unapproved source trial")
    check_digest(data["terms_sha256"])
    check_digest(data["checkpoint"])
    exact(data["monthly_cost"])
    exact(data["monthly_hours"])
    rights = data["rights"]
    if (
        not isinstance(rights, dict)
        or rights.keys() - {*RIGHTS, "post_subscription"}
        or any(type(rights[k]) is not bool for k in RIGHTS if k in rights)
        or rights.get("post_subscription", "unknown")
        not in {"retain", "delete", "unknown"}
        or not rights.get("local_storage")
        or not rights.get("non_display")
    ):
        raise ValueError("unapproved trial use")
    cutoff = nanos(data["cutoff_ns"])
    if cutoff > time_ns():
        raise ValueError("future evaluation cutoff")
    archive.authorize(nanos(data["expires_ns"]))
    grant = next(
        g for g in archive.settings["series"].values() if g["source"] == data["source"]
    )
    if nanos(data["expires_ns"]) > nanos(grant["expires_ns"]):
        raise ValueError("trial extends beyond archive permission")
    _events(data["events"], cutoff)


def _snapshot(row, event):
    info, kind = row["details"], row["kind"]
    captured = nanos(info["captured_ns"])
    recorded = nanos(row["recorded_ns"])
    published = nanos(info["published_ns"]) if "published_ns" in info else None
    flags = []
    if (
        row["evidence"] != "captured"
        or row["available_ns"] != info["captured_ns"]
        or recorded < captured
        or info["license"] != row["license"]
        or not all(
            _text(info[k])
            for k in ("review_ref", "snapshot_id", "publisher", "source_ref", "method")
        )
        or check_digest(info["evidence_sha256"]) == event["evidence_sha256"]
    ):
        flags.append("evidence_conflict")
    if row["unit"] != event["unit"]:
        flags.append("unit_mismatch")
    if kind == "forecast":
        if info["method"] != event["method"]:
            flags.append("method_mismatch")
        if any(info.get(k) != v for k, v in event["basis"].items()):
            flags.append("basis_mismatch")
        if captured >= nanos(info["scheduled_ns"]):
            flags.append("late_for_schedule")
        try:
            decimal_value(row["value"])
        except ValueError:
            flags.append("no_point_estimate")
    elif kind not in BREAKS:
        flags.append("not_comparable_forecast")
    size = info.get("sample_size")
    if size is not None and not re.fullmatch("[1-9][0-9]{0,8}", size):
        flags.append("invalid_sample_size")
    return {
        **{
            k: row[k]
            for k in (
                "kind",
                "unit",
                "recorded_ns",
                "batch",
                "source_version",
                "row_sha256",
            )
        },
        **{
            k: info.get(k)
            for k in (
                "snapshot_id",
                "snapshot_version",
                "scheduled_ns",
                "previous_scheduled_ns",
                "method",
                "source_tz",
                "sample_size",
                "published_ns",
                "captured_ns",
                "evidence_sha256",
            )
        },
        "review_sha256": digest(info["review_ref"].encode()),
        "delivery_delay_ns": None if published is None else str(captured - published),
        "recording_delay_ns": str(recorded - captured),
        "capture_lead_ns": str(nanos(event["released_ns"]) - captured),
        "flags": flags,
    }


def _coverage(history, event, *, recorded):
    # Filter by visibility before selecting the last captured update. A late
    # backfill never invalidates a snapshot already seen by the local reader.
    current = None
    schedule = event["scheduled_ns"]
    release = nanos(event["released_ns"])
    for item in history:
        if nanos(item["captured_ns"]) >= release or (
            recorded and nanos(item["recorded_ns"]) >= release
        ):
            continue
        if item["kind"] not in BREAKS | {"forecast"}:
            continue
        current = item
        if item["kind"] == "schedule_moved":
            if item["previous_scheduled_ns"] != schedule or item["flags"]:
                return {"covered": False, "reason": "schedule_conflict"}
            schedule = item["scheduled_ns"]
    if current is None:
        return {"covered": False, "reason": "missing_pre_release"}
    if current["kind"] in BREAKS:
        return {"covered": False, "reason": current["kind"]}
    if current["flags"]:
        return {"covered": False, "reason": current["flags"][0]}
    if any(
        not recorded or nanos(t) < release
        for t in current["conflicting_receipts"].values()
    ):
        return {"covered": False, "reason": "evidence_conflict"}
    if current["scheduled_ns"] != schedule:
        return {"covered": False, "reason": "stale_schedule"}
    return {"covered": True, "snapshot_id": current["snapshot_id"]}


def _evaluate(event, rows):
    release = nanos(event["released_ns"])
    history = []
    revisions = 0
    previous = None
    claims = {}
    for row in rows:
        snapshot = _snapshot(row, event)
        if row["kind"] == "forecast":
            value = (
                None
                if "no_point_estimate" in snapshot["flags"]
                else decimal_value(row["value"])
            )
            claim = (value, row["unit"], snapshot["method"])
            conflicts = {}
            for field in ("snapshot_version", "evidence_sha256"):
                if not snapshot[field]:
                    continue
                prior, ref, when = claims.setdefault(
                    (field, snapshot[field]),
                    (claim, row["row_sha256"], row["recorded_ns"]),
                )
                if prior != claim:
                    conflicts[ref] = when
            snapshot["conflicting_receipts"] = conflicts
            if not snapshot["flags"] and not conflicts:
                if previous is not None and value != previous:
                    revisions += 1
                previous = value
        history.append(snapshot)
    return {
        **event,
        "release_delay_ns": str(release - nanos(event["scheduled_ns"])),
        "schedule_moves": sum(s["kind"] == "schedule_moved" for s in history),
        "revisions": revisions,
        "captured": _coverage(history, event, recorded=False),
        "recorded": _coverage(history, event, recorded=True),
        "history": history,
    }


def report(archive: MacroArchive, alias: str, raw: bytes) -> dict:
    data = document(raw)
    _validate(archive, alias, data)
    histories: dict[tuple, list] = {_identity(e): [] for e in data["events"]}
    reviewed = ignored = 0
    for row in archive.read(
        alias,
        cutoff_ns=data["cutoff_ns"],
        visibility="recorded",
        checkpoint=data["checkpoint"],
        local_reader=True,
    ):
        key = _identity(row)
        if key not in histories:
            continue
        check_event(row, annotated=True)
        if row["details"].get("review_schema") != "macro-evidence.v1":
            ignored += 1
            continue
        reviewed += 1
        if reviewed > MAX_MARKS:
            raise ValueError("reduce the trial sample")
        histories[key].append(row)
    events = [_evaluate(e, histories[_identity(e)]) for e in data["events"]]

    def counts(sample):
        return {
            "sample_size": len(sample),
            "captured_before_release": sum(e["captured"]["covered"] for e in sample),
            "recorded_before_release": sum(e["recorded"]["covered"] for e in sample),
        }

    rights = {k: data["rights"].get(k, False) for k in RIGHTS}
    rights["post_subscription"] = data["rights"].get("post_subscription", "unknown")
    archive.source(alias)
    archive.authorize(nanos(data["expires_ns"]))
    return {
        **{
            k: data[k]
            for k in (
                "source",
                "license",
                "expires_ns",
                "checkpoint",
                "cutoff_ns",
                "terms_sha256",
                "monthly_cost",
                "currency",
                "monthly_hours",
            )
        },
        "schema": "source-trial-report.v1",
        "review_sha256": digest(raw),
        "rights": rights,
        **counts(events),
        "by_group": {g: counts([e for e in events if e["group"] == g]) for g in GROUPS},
        "ignored_unreviewed": ignored,
        "events": events,
    }
