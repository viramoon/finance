"""Small synthetic oracle for the Paper replay command. No account or SDK."""

from copy import deepcopy
from dataclasses import replace
from datetime import datetime
import json
from typing import TypedDict

from ...core.research_plan import digest, encode
from ...domain.accounting import token
from ...domain.minute_strategy import MinutePlan
from ..execution_checks import order_key
from ..minute_inputs import collector_digest
from ..minute_session import MINUTE


def _bar(price):
    return dict.fromkeys(("open", "high", "low", "close"), str(price)) | {
        "volume": "20"
    }


def _plan():
    def vote(op):
        return dict(at_least=1, rules=[dict(factor="x", op=op, threshold="0")])

    inputs = {"target": "stock", "peer": "stock"}
    mapping = {"target": "SYN.XNYS", "peer": "REF.XNAS"}
    spec = dict(
        inputs=inputs,
        asset="stock",
        factors={"x": dict(input="peer", use="return_bps", bars=1)},
        sleeves=[
            dict(
                id="unit",
                shares=2,
                entry=vote("gt"),
                exit=vote("lte"),
                stop_bps=100,
                trail_bps=100,
                take_bps=100,
                max_hold_bars=5,
                cooldown_bars=1,
            )
        ],
        risk=dict(
            max_shares=2,
            max_position_usd="100",
            min_volume="1",
            max_range_bps=1000,
            max_gap_bps=1000,
            max_drawdown_bps=1000,
            max_entries_per_session=1,
            open_delay_bars=0,
            flatten_before_close=1,
        ),
    )
    return MinutePlan(
        mapping["target"],
        digest(encode([spec, mapping])),
        2,
        spec,
        mapping,
        digest(encode(spec)),
        "synthetic",
    )


def _event(plan, seq, end):
    catalog = "00000000-0000-4000-8000-000000000001"
    return dict(
        target=dict(
            schema_version="1.0",
            channel="bars.1m",
            source="ibkr",
            product="underlying",
            instrument_id=plan.instrument_id,
            asset_kind="stock",
            venue="XNYS",
            exchange_ts=str(end),
            receive_ts=str(end + 1),
            first_available_ts=str(end + 1),
            epoch="1",
            seq=str(seq),
            cursor=f"{catalog}/{plan.content_sha256}/{end}",
            revision="0",
            license="synthetic",
            kind="bar_closed",
            payload=dict(_bar(10), open_ts=str(end - MINUTE)),
        ),
        references={
            "peer": dict(
                _bar(19 + seq),
                instrument_id=plan.references["peer"],
                end_ns=str(end),
                seen_ns=str(end),
                license="synthetic",
                config_sha256=collector_digest(catalog),
            )
        },
    )


def _lifecycle(end, *events):
    return dict(
        previous=0,
        events=[
            dict(
                dict(kind=row) if isinstance(row, str) else row,
                seq=seq,
                at_ns=str(end + 2 + seq),
            )
            for seq, row in enumerate(events, 1)
        ],
    )


class Specimen(TypedDict):
    plan: MinutePlan
    feed: bytes
    license_label: str
    triage: dict
    details: dict


def specimen(*, early_close=False, before_dst=False) -> Specimen:
    """Hand-computed truth: peer rises from 20 to 21, target price is constant."""
    plan = _plan()
    stamp = (
        "2024-11-29T18:00:00Z"
        if early_close
        else "2024-03-08T14:32:00Z"
        if before_dst
        else "2024-03-11T13:32:00Z"
    )
    end = int(datetime.fromisoformat(stamp).timestamp()) * 1_000_000_000
    trace = token("decision", plan.content_sha256, end)
    first, second = _event(plan, 1, end - MINUTE), _event(plan, 2, end)
    reason = "session_flatten" if early_close else "recipe_entry"
    order = "unchanged" if early_close else "full"
    row = dict(
        trace=trace,
        following=True,
        lag_ms=0,
        minute=210 if early_close else 2,
        warmed=2,
        required=2,
        missing=0,
        gates=[reason] if early_close else [],
        sleeves=[dict(entry="+", exit="-", reason=reason, held=0, cooldown=0)],
        target="flat" if early_close else "long",
        match="synthetic",
        reference_count=1,
        reference_lag_ms=0,
        attempt="checked",
        probe="unobserved",
        order=order,
    )
    submit = dict(
        kind="submit",
        key=order_key(plan.content_sha256, plan.instrument_id, end),
        role="target",
        delta=2,
        increase_allowed=True,
    )
    events = (
        [dict(kind="position", shares=0)]
        if early_close
        else [
            submit,
            "ack",
            dict(kind="fill", id="a" * 32, shares=2),
            dict(kind="position", shares=2),
        ]
    )
    detail = dict(
        target_sha256=digest(encode(second["target"])),
        references_sha256=digest(encode(second["references"])),
        factors_sha256=digest(encode({"x": "500.00000000"})),
        target_shares="0" if early_close else "2",
        committed_ns=str(end + 2),
        lifecycle=_lifecycle(end, *events),
    )
    return Specimen(
        plan=plan,
        feed=encode(first) + b"\n" + encode(second) + b"\n",
        license_label="synthetic",
        triage=dict(
            schema="fertile.finance/minute-triage/v1",
            count=1,
            reasons={reason: 1},
            orders={order: 1},
            frames=[row],
        ),
        details={trace: detail},
    )


def _cases():
    args = specimen()
    yield "after_dst", args, "matched"
    yield "before_dst", specimen(before_dst=True), "matched"
    yield "half_day", specimen(early_close=True), "matched"
    first, second = map(json.loads, args["feed"].splitlines())
    end = int(second["target"]["exchange_ts"])
    trace = args["triage"]["frames"][0]["trace"]
    events = args["details"][trace]["lifecycle"]["events"]
    submit = {k: v for k, v in events[0].items() if k not in ("seq", "at_ns")}
    fill = dict(kind="fill", id="a" * 32, shares=2)
    position = dict(kind="position", shares=2)

    def feed(*rows):
        return dict(args, feed=b"".join(encode(row) + b"\n" for row in rows))

    yield "gap", feed(first, _event(args["plan"], 2, end + MINUTE)), "minute_gap"
    yield "reordered", feed(second, first), "sequence_gap"
    yield "duplicate", feed(first, first), "duplicate"
    late = deepcopy(second)
    late["target"]["first_available_ts"] = str(end + 91_000_000_000)
    yield "late", feed(first, late), "invalid_latency"
    yield "no_peer", feed(first, dict(second, references={})), "reference_missing"
    for key, value, name in (
        ("instrument_id", "SYN.XNYS", "wrong_peer"),
        ("seen_ns", str(end + 3), "future_peer"),
    ):
        altered = deepcopy(second)
        altered["references"]["peer"][key] = value
        yield name, feed(first, altered), "invalid_reference"
    version = deepcopy(second)
    version["target"]["cursor"] = "unapproved"
    yield "wrong_version", feed(first, version), "invalid_feed_binding"
    yield "wrong_license", dict(args, license_label="other"), "permission_mismatch"
    yield "no_detail", dict(args, details=None), "missing"
    edit = dict(trace=trace, role="peer", available_ns=str(end + MINUTE), bar=_bar(19))
    yield "revision", dict(args, revisions=[edit]), "revised_target"
    for field, value, stage in (
        ("target_sha256", "0" * 64, "bar_mismatch"),
        ("references_sha256", "0" * 64, "reference_mismatch"),
        ("committed_ns", str(end), "future_input"),
        ("factors_sha256", "0" * 64, "factors"),
        ("target_shares", "1", "target"),
    ):
        altered = deepcopy(args)
        altered["details"][trace][field] = value
        yield field, altered, stage

    def execution(*rows, order="full", attempt="checked"):
        altered = deepcopy(args)
        altered["details"][trace]["lifecycle"] = _lifecycle(end, *rows)
        altered["triage"]["orders"] = {order: 1}
        altered["triage"]["frames"][0].update(order=order, attempt=attempt)
        return altered

    yield "lost_ack", execution(submit, order="pending"), "missing"
    yield "reserved", execution(order="pending", attempt="gateway_timeout"), "missing"
    yield (
        "ledger_clock",
        execution(attempt="ledger_clock", order="none"),
        "ledger_clock",
    )
    yield "detached_fill", execution(fill, position), "missing"
    yield "unsent", execution(submit, order="not_sent"), "unexpected_submission"
    probe = deepcopy(args)
    probe["triage"]["frames"][0]["probe"] = "probe_offline"
    yield "offline_probe", probe, "matched"
    for attempt, expected in (
        ("inconsistent_fill", "inconsistent_fill"),
        ("order_unconfirmed", "missing"),
        ("order_rejected", "rejection_mismatch"),
        ("closed_skip", "skip_submission_conflict"),
        ("stale_signal", "missing"),
    ):
        yield (
            "attempt_" + attempt,
            execution(submit, "ack", fill, position, attempt=attempt),
            expected,
        )
    yield (
        "duplicate_fill",
        execution(submit, "ack", fill, fill, position),
        "deduplicated",
    )
    yield (
        "fill_conflict",
        execution(submit, "ack", fill, dict(fill, shares=1)),
        "conflicting_fill",
    )
    yield (
        "reject",
        execution(submit, "rejected", order="pending", attempt="order_rejected"),
        "rejection",
    )
    yield (
        "disconnect",
        execution("disconnect", "reconnect", submit),
        "submission_before_reconciliation",
    )
    yield "restart_twice", execution(submit, "restart", submit), "duplicate_submission"
    yield (
        "restart",
        execution(
            submit,
            "ack",
            "disconnect",
            "restart",
            fill,
            dict(kind="reconciled", shares=2),
        ),
        "matched",
    )
    yield (
        "lost_position",
        execution(submit, "ack", fill, dict(position, shares=0)),
        "position_mismatch",
    )
    yield (
        "no_grant",
        execution(dict(submit, increase_allowed=False)),
        "increase_blocked",
    )
    yield "wrong_role", execution(dict(submit, role="peer")), "order_mismatch"
    yield (
        "cancel_race",
        execution(submit, "ack", "request_cancel", fill, "cancelled", position),
        "matched",
    )
    yield (
        "partial",
        execution(
            submit,
            "ack",
            dict(fill, shares=1),
            "request_cancel",
            "cancelled",
            dict(position, shares=1),
            order="partial",
        ),
        "partial",
    )
    yield (
        "late_fill",
        execution(submit, "ack", "request_cancel", "cancelled", fill),
        "fill_after_terminal",
    )


def _outcome(report):
    if report["blocked"]:
        return report["blocked"]["code"]
    if report["first_difference"]:
        issue = report["first_difference"]
        return issue["stage"] if issue["code"] == "decision_mismatch" else issue["code"]
    row = report["frames"][0]
    if row["model_gap"]:
        return row["model_gap"]
    if row["missing"]:
        return "missing"
    if row["duplicate_fills"] == 1:
        return "deduplicated"
    alternate = report["counterfactual"]
    if alternate and alternate["changed_targets"] == 1:
        return "revised_target"
    return "matched"


def _admission():
    """Use the same local vetoes as a worker. No host or Drive probes."""
    from .resources import Gate, fixture_policy, fixture_sample

    policy = fixture_policy()
    now = int(datetime.fromisoformat("2024-03-11T13:31:00Z").timestamp())
    clean = fixture_sample(now)
    for name, change, expected in (
        ("permission_revoked", dict(authorized=False), "terminate"),
        ("disk_full", dict(disk=0), "checkpoint"),
        ("unmounted", dict(mounted=False), "checkpoint"),
        ("low_memory", dict(memory=0), "checkpoint"),
        ("user_returned", dict(user_active=True), "checkpoint"),
        ("stale_quotes", dict(fresh=False), "checkpoint"),
        ("trading_protected", dict(protected=True), "checkpoint"),
    ):
        gate = Gate(policy)
        yield name, gate.observe(replace(clean, **change), now).action, expected
    gate = Gate(policy)
    high = replace(clean, core_bps=10_000)
    yield "cpu_spike", gate.observe(high, now).action, "drain"
    yield (
        "sustained_load",
        gate.observe(replace(high, observed=now + 1), now + 1).action,
        "checkpoint",
    )
    for name, stamp, expected in (
        ("protected_before_dst", "2024-03-08T14:31:00Z", "checkpoint"),
        ("protected_after_dst", "2024-03-11T13:31:00Z", "checkpoint"),
        ("protected_early_close", "2024-11-29T18:00:00Z", "checkpoint"),
        ("after_early_close", "2024-11-29T18:01:00Z", "accept"),
    ):
        now = int(datetime.fromisoformat(stamp).timestamp())
        gate = Gate(replace(policy, protect_market=True))
        yield name, gate.observe(fixture_sample(now), now).action, expected


def run(compare):
    cases = {}
    failures = []
    for name, inputs, expected in _cases():
        outcome = _outcome(compare(**inputs))
        cases[name] = outcome
        if outcome != expected:
            failures.append(name)
    for name, outcome, expected in _admission():
        cases[name] = outcome
        if outcome != expected:
            failures.append(name)
    return {
        "schema": "fertile.finance/paper-drill/v1",
        "source": "synthetic",
        "passed": len(cases) - len(failures),
        "total": len(cases),
        "failures": failures,
        "cases": cases,
    }
