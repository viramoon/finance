"""Compare an approved minute feed prefix against existing Paper triage.

The original and revised evaluators never share model state. Signal times
remain in the protected report. Only categories and counts enter the weekly
summary. No database is opened.
"""

import argparse
from collections import Counter
from collections.abc import Callable
from dataclasses import dataclass
from io import BytesIO
import json
from pathlib import Path
import re
import sys
import time

from ...core.market_protocol import BarClosed, DecimalText, Event, U64Text
from ...core.research_plan import MAX_PART, check_digest, digest, encode
from ...domain.accounting import token
from ...domain.minute_strategy import Candle, MinuteEvaluator, MinutePlan
from ...domain.strategy_evaluation import _unique_object
from .. import strategy_library
from ..diagnostics import ACTIVE_CODES
from ..execution_checks import BUY_BLOCKS, order_key
from ..minute_inputs import MinuteInputs
from ..minute_report import _binding, _votes
from ..minute_session import MinuteClock
from ..trial import minute_catalog
from .paper_drill import run as run_drill
from .paper_orders import (
    ORDER_STATES,
    CloseBaseline,
    Continuity,
    Finding,
    attempt_evidence,
    audit,
)
from .storage import external

SCHEMA = "fertile.finance/paper-replay/v1"
_FIELDS = ("open", "high", "low", "close", "volume")
_FRAME = {
    "trace",
    "following",
    "lag_ms",
    "minute",
    "warmed",
    "required",
    "missing",
    "gates",
    "sleeves",
    "target",
    "attempt",
    "order",
    "probe",
}
_BINDING = {"match", "reference_count", "reference_lag_ms"}
_MODEL_STAGES = {
    "risk": "execution",
    "not_sent": "execution",
    "rejection": "confirmation",
    "cancelled": "cancellation",
    "partial": "fill",
    "carry": "position",
    "position": "position",
}
_STAGES = {
    "binding",
    "market",
    "reference",
    "warmup",
    "factors",
    "votes",
    "risk",
    "target",
    "attempt",
    "execution",
    "confirmation",
    "cancellation",
    "fill",
    "position",
    "recovery",
    "ordering",
}


def _require(condition):
    if not condition:
        raise ValueError("invalid_replay_evidence")


def _integer(n, limit):
    return type(n) is int and 0 <= n <= limit


def _execution_codes(row):
    attempt, probe = row["attempt"], row["probe"]
    return (
        isinstance(attempt, str)
        and attempt in ACTIVE_CODES | {"no_ledger", "unobserved"}
        and attempt not in ("verified", "probe_offline")
        and isinstance(probe, str)
        and probe in ACTIVE_CODES | {"unobserved"}
        and probe not in ("checked", "closed", "closed_skip")
        and isinstance(row["order"], str)
        and row["order"] in ORDER_STATES
    )


def _check_summary(summary):
    _require(
        isinstance(summary, dict)
        and summary.keys()
        == {
            "schema",
            "count",
            "reasons",
            "orders",
            "frames",
        }
    )
    frames = summary["frames"]
    _require(
        summary["schema"] == "fertile.finance/minute-triage/v1"
        and isinstance(frames, list)
        and _integer(summary["count"], 1000)
        and summary["count"] == len(frames)
    )
    ordered = {}
    reasons = Counter()
    orders = Counter()
    for row in frames:
        _require(isinstance(row, dict) and row.keys() in (_FRAME, _FRAME | _BINDING))
        trace = row["trace"]
        _require(
            isinstance(trace, str)
            and re.fullmatch("[0-9a-f]{32}", trace)
            and trace not in ordered
            and type(row["following"]) is bool
            and (
                type(row["lag_ms"]) is int
                if row["following"]
                else row["lag_ms"] is None
            )
            and _integer(row["minute"], 390)
            and _integer(row["warmed"], 242)
            and _integer(row["required"], 242)
            and _integer(row["missing"], 24)
            and row["target"] in ("none", "flat", "long")
            and _execution_codes(row)
            and isinstance(row["sleeves"], list)
            and len(row["sleeves"]) <= 8
            and isinstance(row["gates"], list)
            and all(code in ACTIVE_CODES for code in row["gates"])
        )
        if "match" in row:
            _require(
                row["match"] in ("historical", "synthetic", "unmatched")
                and _integer(row["reference_count"], 3)
                and _integer(row["reference_lag_ms"], 90_000)
            )
        for leg in row["sleeves"]:
            _require(
                isinstance(leg, dict)
                and leg.keys() == {"entry", "exit", "reason", "held", "cooldown"}
                and all(re.fullmatch(r"[+?-]{1,12}", leg[k]) for k in ("entry", "exit"))
                and leg["reason"] in ACTIVE_CODES
                and _integer(leg["held"], 390)
                and _integer(leg["cooldown"], 390)
            )
        reasons.update(set(row["gates"]) | {leg["reason"] for leg in row["sleeves"]})
        orders[row["order"]] += 1
        ordered[trace] = row
    _require(encode(dict(reasons)) == encode(summary["reasons"]))
    _require(encode(dict(orders)) == encode(summary["orders"]))
    return ordered


def _hash(value):
    return digest(encode(value))


def seal_decision(plan, raw, evidence, shares, committed_ns, lifecycle=None):
    """For an authorized source-side exporter using the committed observation."""
    target, references = MinuteInputs(plan).unpack(raw)
    return {
        "target_sha256": _hash(json.loads(target, object_pairs_hook=_unique_object)),
        "references_sha256": _hash(references),
        "factors_sha256": _hash(evidence["factors"]),
        "target_shares": None if shares is None else U64Text(str(shares)),
        "committed_ns": U64Text(str(committed_ns)),
        "lifecycle": lifecycle,
    }


class _Gap(Exception):
    """Stop at the first unsafe input. Error fields have no user-supplied text."""

    def __init__(self, stage, code):
        self.issue = {"stage": stage, "code": code}


def _at(condition, stage, code):
    if not condition:
        raise _Gap(stage, code)


@dataclass
class _Input:
    trace: str
    end: int
    available: int
    slot: tuple[str, int, int]
    bars: dict[str, Candle]
    hashes: tuple[str, str]
    binding: dict


def _prefix(plan, feed, label, check_approval: Callable[[], None] | None):
    clock = MinuteClock()
    inputs = MinuteInputs(plan)
    previous = catalog = None
    _require(isinstance(feed, bytes) and len(feed) <= MAX_PART)
    for seq, raw in enumerate(BytesIO(feed), 1):
        if check_approval is not None:
            check_approval()
        _at(raw.endswith(b"\n") and len(raw) <= 1_048_576, "market", "incomplete_feed")
        try:
            target, references = inputs.unpack(raw)
        except ValueError:
            raise _Gap("reference", "reference_missing") from None
        try:
            event = Event.from_json(target)
        except (ValueError, RecursionError):
            raise _Gap("market", "invalid_event") from None
        _at(event.license == label, "market", "permission_mismatch")
        _at(
            event.instrument_id == plan.instrument_id
            and event.asset_kind == plan.spec["asset"]
            and event.venue == plan.instrument_id.rsplit(".", 1)[1],
            "binding",
            "wrong_target",
        )
        if event.seq.integer != seq:
            reason = (
                "duplicate"
                if previous and event.seq == previous.seq
                else "sequence_gap"
            )
            raise _Gap("market", reason)
        try:
            event.validate_successor(previous)
        except ValueError:
            raise _Gap("market", "stream_changed") from None
        if event.exchange_ts is None or not isinstance(event.payload, BarClosed):
            raise _Gap("market", "not_closed")
        end = event.exchange_ts.integer
        available = event.first_available_ts.integer
        _at(end <= available <= end + 90_000_000_000, "market", "invalid_latency")
        _at(
            previous is None or previous.first_available_ts.integer <= available,
            "market",
            "receipt_regressed",
        )
        current = minute_catalog(event, plan.content_sha256)
        _at(current is not None, "binding", "invalid_feed_binding")
        _at(previous is None or current == catalog, "market", "collector_changed")
        _at(event.payload.low.decimal > 0, "market", "invalid_bar")
        try:
            inputs.check(event, references)
        except ValueError:
            raise _Gap("reference", "invalid_reference") from None
        try:
            slot = clock.advance(end)
        except (KeyError, ValueError, OSError, OverflowError):
            raise _Gap("market", "minute_gap") from None
        bar = Candle(*(getattr(event.payload, k).decimal for k in _FIELDS))
        yield _Input(
            token("decision", plan.content_sha256, end),
            end,
            available,
            slot,
            {"target": bar, **inputs.candles},
            (_hash(json.loads(target)), _hash(references)),
            _binding({"binding": inputs.audit()})
            if plan.instruments is not None
            else {},
        )
        previous, catalog = event, current


def _simulate(engine, packet, bars):
    decision = engine.evaluate(
        bars["target"],
        packet.end,
        *packet.slot,
        references={k: v for k, v in bars.items() if k != "target"},
    )
    evidence = engine.evidence
    shares = int(decision.target_shares) if decision is not None else None
    return {
        "warmup": (evidence["minute"], evidence["warmed"], evidence["required"]),
        "factors": (
            sum(v is None for v in evidence["factors"].values()),
            _hash(evidence["factors"]),
        ),
        "votes": [(_votes(s["entry"]), _votes(s["exit"])) for s in evidence["sleeves"]],
        "risk": (
            evidence["reasons"],
            [(s["reason"], s["held"], s["cooldown"]) for s in evidence["sleeves"]],
        ),
        "target": (
            "none" if shares is None else "flat" if shares == 0 else "long",
            shares,
        ),
    }


def _observed(row, detail, packet, expected, missing):
    binding = {k: row[k] for k in _BINDING if k in row}
    result: Finding | None = None
    if binding != packet.binding:
        result = ("reference", "binding_mismatch")
    if (
        row["following"]
        and row["lag_ms"] < (packet.available - packet.end) // 1_000_000
    ):
        result = ("market", "future_input")
    if detail is None:
        missing.update(("market", "factors"))
        if packet.binding:
            missing.add("reference")
        if row["target"] == "long":
            missing.add("target")
        factors_hash = expected["factors"][1]
        shares = expected["target"][1]
        committed = packet.available
        lifecycle = None
    else:
        _require(
            isinstance(detail, dict)
            and detail.keys()
            == {
                "target_sha256",
                "references_sha256",
                "factors_sha256",
                "target_shares",
                "committed_ns",
                "lifecycle",
            }
        )
        committed = U64Text(detail["committed_ns"]).integer
        target_hash = check_digest(detail["target_sha256"])
        reference_hash = check_digest(detail["references_sha256"])
        factors_hash = check_digest(detail["factors_sha256"])
        shares = detail["target_shares"]
        if shares is not None:
            shares = U64Text(shares).integer
        lifecycle = detail["lifecycle"]
        if committed < packet.available:
            result = ("market", "future_input")
        elif (
            row["following"] and row["lag_ms"] != (committed - packet.end) // 1_000_000
        ):
            result = ("market", "commit_time_mismatch")
        elif target_hash != packet.hashes[0]:
            result = ("market", "bar_mismatch")
        elif reference_hash != packet.hashes[1]:
            result = ("reference", "reference_mismatch")
    reported = {
        "warmup": (row["minute"], row["warmed"], row["required"]),
        "factors": (row["missing"], factors_hash),
        "votes": [(s["entry"], s["exit"]) for s in row["sleeves"]],
        "risk": (
            row["gates"],
            [(s["reason"], s["held"], s["cooldown"]) for s in row["sleeves"]],
        ),
        "target": (row["target"], shares),
    }
    if result is None:
        result = _difference(expected, reported)
    return result, committed, lifecycle


def _difference(before, after) -> Finding | None:
    for stage in ("warmup", "factors", "votes", "risk", "target"):
        if before[stage] != after[stage]:
            return (stage, "decision_mismatch")
    return None


def _revisions(plan, edits):
    _require(isinstance(edits, list) and len(edits) <= 4000)
    result = {}
    for row in edits:
        _require(
            isinstance(row, dict)
            and row.keys() == {"trace", "role", "available_ns", "bar"}
        )
        trace, role, fields = row["trace"], row["role"], row["bar"]
        _require(isinstance(trace, str) and re.fullmatch("[0-9a-f]{32}", trace))
        _require(
            role in ("target", *plan.references)
            and role not in result.setdefault(trace, {})
        )
        _require(isinstance(fields, dict) and fields.keys() == set(_FIELDS))
        bar = Candle(*(DecimalText(fields[k]).decimal for k in _FIELDS))
        _require(
            0 < bar.low <= bar.open <= bar.high and bar.low <= bar.close <= bar.high
        )
        _require(
            bar.volume >= 0
            and (plan.spec.get("inputs", {}).get(role) != "index" or not bar.volume)
        )
        result[trace][role] = (U64Text(row["available_ns"]).integer, bar)
    return result


def _model(frame):
    """Difference from the local full-fill-at-close assumption, not a fault."""
    order = frame["order"]
    if order in BUY_BLOCKS:
        return "risk"
    if frame["attempt"] == "order_rejected" and order in ("pending", "none", "unknown"):
        return "rejection"
    if order in ("not_sent", "partial", "cancelled"):
        return order
    return None


def _issue(trace, finding):
    return {"trace": trace, "stage": finding[0], "code": finding[1]}


def _status(blocked, first, first_model, rows):
    if blocked:
        return "blocked"
    if first:
        return "diverged"
    if first_model:
        return "model_difference"
    if any(row["missing"] for row in rows):
        return "insufficient_evidence"
    return "matched"


def compare(
    plan: MinutePlan,
    feed: bytes,
    triage: dict,
    *,
    license_label: str,
    details: dict | None = None,
    revisions: list | None = None,
    expires_at: int | None = None,
    source: str = "synthetic",
    check_approval: Callable[[], None] | None = None,
) -> dict:
    """Caller supplies only an authorized, pinned plan and matching local inputs."""
    _require(source in ("synthetic", "observed"))
    _require(license_label != "synthetic" or source == "synthetic")
    ordered = _check_summary(triage)
    details = {} if details is None else details
    _require(
        isinstance(details, dict)
        and details.keys() <= ordered.keys()
        and all(isinstance(item, dict) for item in details.values())
    )
    edits = _revisions(plan, revisions if revisions is not None else [])
    model = MinuteEvaluator(plan)
    revised = MinuteEvaluator(plan) if edits else None
    chain = Continuity()
    baseline = CloseBaseline()
    first_model = None
    first = blocked = revision = revised_decision = None
    known_revision_times = True
    last_commit = 0
    next_trace = iter(ordered)
    wanted = next(next_trace, None)
    rows = []
    prefix = changed_targets = 0
    try:
        for packet in _prefix(plan, feed, license_label, check_approval):
            if expires_at is not None:
                _require(time.time() < expires_at)
            trace = packet.trace
            expected = _simulate(model, packet, packet.bars)
            if revised is not None:
                if check_approval is not None:
                    check_approval()
                bars = packet.bars.copy()
                for role, (available, replacement) in edits.pop(trace, {}).items():
                    _require(available > packet.available)
                    if trace in details:
                        _require(
                            available > U64Text(details[trace]["committed_ns"]).integer
                        )
                    elif trace in ordered and ordered[trace]["following"]:
                        # lag_ms truncates sub-millisecond time. Require a full
                        # later bucket to establish that a revision was ex post.
                        elapsed = (available - packet.end) // 1_000_000
                        known_revision_times &= elapsed > ordered[trace]["lag_ms"] >= 0
                    else:
                        known_revision_times = False
                    if bars[role] != replacement and revision is None:
                        revision = _issue(
                            trace,
                            (
                                "market" if role == "target" else "reference",
                                "revised_bar",
                            ),
                        )
                    bars[role] = replacement
                alternate = _simulate(revised, packet, bars)
                delta = _difference(expected, alternate)
                if delta and revised_decision is None:
                    revised_decision = _issue(trace, delta)
                changed_targets += expected["target"] != alternate["target"]

            if not rows and trace not in ordered:
                prefix += 1
                continue
            _at(trace == wanted, "ordering", "missing_or_reordered_trace")
            wanted = next(next_trace, None)
            row = ordered[trace]
            missing = set()
            finding, committed, lifecycle = _observed(
                row, details.get(trace), packet, expected, missing
            )
            if trace in details:
                if committed < last_commit:
                    missing.add("ordering")
                last_commit = max(last_commit, committed)
            checks = audit(
                chain,
                row,
                lifecycle,
                target=expected["target"][1],
                key=order_key(plan.content_sha256, plan.instrument_id, packet.end),
                committed_ns=committed,
            )
            missing.update(checks.missing)
            simulated = baseline.compare(
                plan.instrument_id,
                packet.bars["target"].close,
                expected["target"][1],
                lifecycle,
                chain.previous,
            )
            model_gap = _model(row) or simulated
            if model_gap is not None and first_model is None:
                first_model = _issue(trace, (_MODEL_STAGES[model_gap], model_gap))
            finding = finding or checks.first
            difference = _issue(trace, finding) if finding else None
            first = first or difference
            rows.append(
                {
                    "trace": trace,
                    "signal_utc": packet.end // 1_000_000_000,
                    "difference": difference,
                    "missing": sorted(missing),
                    "attempt": row["attempt"],
                    "probe": row["probe"],
                    "order": row["order"],
                    "model_gap": model_gap,
                    "duplicate_fills": checks.duplicate_fills,
                }
            )
        _at(bool(rows) and wanted is None, "ordering", "trace_unavailable")
    except _Gap as exc:
        blocked = exc.issue
    return {
        "schema": SCHEMA,
        "status": _status(blocked, first, first_model, rows),
        "source": source,
        "prefix": prefix,
        "frames": rows,
        "first_difference": first,
        "first_model_difference": first_model,
        "blocked": blocked,
        "counterfactual": None
        if revised is None
        else {
            "first_input": revision,
            "first_decision": revised_decision,
            "changed_targets": changed_targets,
            "complete": blocked is None and not edits,
            "timing_verified": known_revision_times and not edits and blocked is None,
        },
    }


def _validate_issue(item, *, blocked=False):
    fields = {"stage", "code"} if blocked else {"trace", "stage", "code"}
    _require(
        isinstance(item, dict)
        and item.keys() == fields
        and isinstance(item["stage"], str)
        and item["stage"] in _STAGES
        and isinstance(item["code"], str)
        and re.fullmatch("[a-z_]{1,64}", item["code"])
    )
    if not blocked:
        _require(
            isinstance(item["trace"], str)
            and re.fullmatch("[0-9a-f]{32}", item["trace"])
        )


def _validate_report(report):
    _require(
        isinstance(report, dict)
        and report.keys()
        == {
            "schema",
            "source",
            "status",
            "prefix",
            "frames",
            "blocked",
            "first_difference",
            "first_model_difference",
            "counterfactual",
        }
        and report["schema"] == SCHEMA
        and report["source"] in ("observed", "synthetic")
        and isinstance(report["frames"], list)
        and len(report["frames"]) <= 1000
        and (report["frames"] or report["blocked"])
        and _integer(report["prefix"], MAX_PART)
    )
    if report["blocked"] is not None:
        _validate_issue(report["blocked"], blocked=True)
    revised = report["counterfactual"]
    if revised is not None:
        _require(
            isinstance(revised, dict)
            and revised.keys()
            == {
                "first_input",
                "first_decision",
                "changed_targets",
                "complete",
                "timing_verified",
            }
            and _integer(revised["changed_targets"], MAX_PART)
            and type(revised["complete"]) is bool
            and type(revised["timing_verified"]) is bool
            and (not revised["timing_verified"] or revised["complete"])
            and (not report["blocked"] or not revised["complete"])
        )
        for item in (revised["first_input"], revised["first_decision"]):
            if item is not None:
                _validate_issue(item)
    first = model = None
    seen = set()
    previous = -1
    for frame in report["frames"]:
        _require(
            isinstance(frame, dict)
            and frame.keys()
            == {
                "trace",
                "signal_utc",
                "difference",
                "missing",
                "attempt",
                "probe",
                "order",
                "model_gap",
                "duplicate_fills",
            }
        )
        trace = frame["trace"]
        _require(
            isinstance(trace, str)
            and re.fullmatch("[0-9a-f]{32}", trace)
            and trace not in seen
            and _integer(frame["signal_utc"], 2**35)
            and previous < frame["signal_utc"]
            and frame["signal_utc"] % 60 == 0
            and _execution_codes(frame)
            and _integer(frame["duplicate_fills"], 512)
            and isinstance(frame["missing"], list)
            and all(
                isinstance(stage, str) and stage in _STAGES
                for stage in frame["missing"]
            )
            and frame["missing"] == sorted(set(frame["missing"]))
        )
        seen.add(trace)
        previous = frame["signal_utc"]
        diff = frame["difference"]
        if diff is not None:
            _validate_issue(diff)
            _require(diff["trace"] == trace)
            first = first or diff
        gap = frame["model_gap"]
        expected_gap = _model(frame)
        if expected_gap is not None:
            _require(gap == expected_gap)
        if frame["order"] in ("pending", "unknown") and diff is None:
            _require(
                bool({"execution", "confirmation", "recovery"} & set(frame["missing"]))
            )
        if gap is not None:
            _require(isinstance(gap, str) and gap in _MODEL_STAGES)
            model = model or _issue(trace, (_MODEL_STAGES[gap], gap))
        attempt = attempt_evidence(frame["attempt"], frame["order"])
        if attempt.first:
            _require(diff is not None)
        elif frame["attempt"] != "order_rejected" or gap != "rejection":
            _require(attempt.missing.issubset(frame["missing"]))
    _require(
        report["first_difference"] == first
        and report["first_model_difference"] == model
        and report["status"]
        == _status(report["blocked"], first, model, report["frames"])
    )


def load_report(path: Path) -> dict:
    """A full trace window can exceed the size limit for small policy files."""
    report = _json(strategy_library._read(external(path), MAX_PART))
    _validate_report(report)
    return report


def weekly(reports, *, start: int | None = None, end: int | None = None) -> dict:
    """Count each trace once. Do not mix drills and real observation windows."""
    if start is None and end is None:
        start, end = 0, 2**35
    if type(start) is not int or type(end) is not int or not 0 <= start < end:
        raise ValueError("invalid_replay_window")
    rows, conflicts = {}, set()
    blocked, undated = set(), set()
    for report in reports:
        _validate_report(report)
        if report["source"] == "synthetic":
            continue
        selected = [f for f in report["frames"] if start <= f["signal_utc"] < end]
        if report["blocked"] is not None:
            if not report["frames"]:
                undated.add(_hash(report))
            elif selected and selected[-1] == report["frames"][-1]:
                blocked.add(_hash(report))
        for frame in selected:
            trace = frame["trace"]
            if rows.setdefault(trace, frame) != frame:
                conflicts.add(trace)
    missing, differences, model_gaps, attempts = (
        Counter(),
        Counter(),
        Counter(),
        Counter(),
    )
    for trace, row in rows.items():
        if trace in conflicts:
            continue
        attempts[row["attempt"]] += 1
        missing.update(set(row["missing"]))
        if row["difference"] is not None:
            stage = row["difference"]["stage"]
            differences[stage] += 1
        if row["model_gap"] is not None:
            gap = row["model_gap"]
            model_gaps[gap] += 1
    status = (
        "review"
        if differences or model_gaps or conflicts or blocked
        else ("unknown" if missing or undated or not rows else "matched")
    )
    return {
        "status": status,
        "traces": len(rows),
        "attempts": dict(attempts),
        "first_divergences": dict(differences),
        "missing": dict(missing),
        "model_gaps": dict(model_gaps),
        "blocked": len(blocked),
        "undated_blocked": len(undated),
        "conflicts": len(conflicts),
    }


def _json(raw):
    def invalid(_):
        raise ValueError("invalid_number")

    return json.loads(
        raw.decode("utf-8"),
        object_pairs_hook=_unique_object,
        parse_float=invalid,
        parse_constant=invalid,
    )


def _grant_version(path: Path):
    info = strategy_library._private(path)
    return info.st_dev, info.st_ino, info.st_ctime_ns, info.st_mtime_ns


def approved_compare(
    *,
    plan: Path,
    feed: Path,
    triage: Path,
    grant: Path,
    details: Path | None = None,
    revisions: Path | None = None,
):
    """Owner-only, independently approved local copies. Never reads a ledger."""
    grant = external(grant)
    version = _grant_version(grant)
    pinned = strategy_library._read(grant)
    _require(version == _grant_version(grant))
    approval = _json(pinned)
    files = {
        "plan": plan,
        "feed": feed,
        "triage": triage,
        "details": details,
        "revisions": revisions,
    }
    _require(
        isinstance(approval, dict)
        and approval.keys()
        == {"schema", "source", "local_replay", "expires_at", "license", "sha256"}
        and approval["schema"] == "fertile.finance/paper-replay-grant/v1"
        and approval["source"] in ("synthetic", "observed")
        and (approval["license"] != "synthetic" or approval["source"] == "synthetic")
        and approval["local_replay"] is True
        and type(approval["expires_at"]) is int
        and time.time() < approval["expires_at"] < 2**40
        and isinstance(approval["license"], str)
        and re.fullmatch("[a-z0-9][a-z0-9_.-]{0,63}", approval["license"])
        and isinstance(approval["sha256"], dict)
        and approval["sha256"].keys() == files.keys()
    )
    # Reject a missing, extraneous or malformed permit before opening *any*
    # input, including files appearing earlier in the argument list.
    for key, path in files.items():
        expected = approval["sha256"][key]
        if path is None:
            _require(key in ("details", "revisions") and expected is None)
        else:
            check_digest(expected)

    def check_approval():
        # Replacement (even with identical bytes), in-place edits, expiry and
        # permission changes invalidate this run. The next run must start over.
        _require(
            time.time() < approval["expires_at"]
            and version == _grant_version(grant)
            and strategy_library._read(grant) == pinned
            and version == _grant_version(grant)
            and time.time() < approval["expires_at"]
        )

    inputs = {}
    for key, path in files.items():
        if path is None:
            inputs[key] = None
        else:
            source = external(path)
            limit = strategy_library.SIZE if key == "plan" else MAX_PART
            check_approval()
            raw = strategy_library._read(source, limit)
            check_approval()
            _require(digest(raw) == approval["sha256"][key])
            inputs[key] = raw if key in ("feed", "plan") else _json(raw)
            _require(inputs[key] is not None)

    # Same authoritative compiler, pinned version and readback receipt as Paper.
    # The research mirror must contain only the separately approved templates.
    check_approval()
    approved = strategy_library.load_plan(inputs["plan"], pinned=True)
    check_approval()
    _require(approved.content_sha256 == approval["sha256"]["plan"])
    report = compare(
        approved,
        inputs["feed"],
        inputs["triage"],
        license_label=approval["license"],
        details=inputs["details"],
        revisions=inputs["revisions"],
        expires_at=approval["expires_at"],
        source=approval["source"],
        check_approval=check_approval,
    )
    check_approval()
    return report


class _Parser(argparse.ArgumentParser):
    def error(self, message):
        raise ValueError("invalid_arguments")


def drill() -> dict:
    return run_drill(compare)


def main(argv=None):
    try:
        parser = _Parser(allow_abbrev=False)
        modes = parser.add_subparsers(dest="mode", required=True)
        modes.add_parser("drill")
        replay = modes.add_parser("compare", allow_abbrev=False)
        for option in ("plan", "feed", "triage", "grant", "details", "revisions"):
            replay.add_argument(
                "--" + option,
                type=Path,
                required=option not in ("details", "revisions"),
            )
        args = vars(parser.parse_args(argv))
        if args.pop("mode") == "drill":
            report = drill()
            code = int(bool(report["failures"]))
        else:
            report = approved_compare(**args)
            code = 2 if report["blocked"] or report["first_difference"] else 0
        print(encode(report).decode("ascii"))
        return code
    except (
        ValueError,
        OSError,
        KeyError,
        AttributeError,
        TypeError,
        RecursionError,
        ArithmeticError,
    ):
        print('{"error":"paper_replay_unavailable"}', file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
