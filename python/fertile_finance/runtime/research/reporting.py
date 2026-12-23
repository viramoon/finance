"""Protected evidence and anonymous read models. Nothing here can place orders."""

from dataclasses import asdict
from decimal import Decimal
from contextlib import contextmanager, closing
from pathlib import Path
import re
import time

from ...core.research_plan import (
    MAX_PART,
    check_digest,
    check_int,
    decode,
    digest,
    encode,
    verify,
)
from ...core.study_request import Control, Directive
from ...core.study_evidence import (
    load_request,
    experiment,
    EvidencePlan,
    EvidenceRequest,
)
from . import brief
from .events import View, checked_result, evaluate_trial, scoring_rules
from .disclosure import exposure
from .exchange import (
    Conflict,
    Exchange,
    Release,
    RequiresPublication,
    Stopped,
    check_grant,
    private_json,
    protocol,
)
from .ledger import Ledger, protected_db
from .package import EngineChanged
from .publish import synthetic
from .resources import Monitor, observations, summarize
from .storage import Local, external


def sessions(ex: Exchange, view: View) -> list[dict]:
    m, now = view.manifest, view.now
    recent = {}
    states = ("incompatible", "protected", "busy", "ready")
    for row in ex.records(
        ex.outputs, f"v2-session-{m.request.key}-", ephemeral=True
    ).values():
        if (
            set(row) != {"release", "session", "at", "capability", "availability"}
            or row["release"] != m.key
            or not isinstance(row["session"], str)
            or not re.fullmatch("[a-f0-9]{32}", row["session"])
            or row["capability"] not in ("cpu", "gpu")
            or row["availability"] not in states
        ):
            continue
        check_int(row["at"], low=1, high=2**40)
        if not 0 <= now - row["at"] <= 300:
            continue
        k = row["session"]
        if k not in recent or (row["at"], states.index(row["availability"])) > (
            recent[k]["at"],
            states.index(recent[k]["availability"]),
        ):
            recent[k] = row
    return [
        {
            "session": digest(k.encode())[:12],
            "capability": row["capability"],
            "availability": row["availability"],
            "attempts": sum(a.first.session == k for a in view.attempts.values()),
            "accepted": sum(
                a.first.session == k and a.state == "accepted"
                for a in view.attempts.values()
            ),
        }
        for k, row in sorted(recent.items())[:64]
    ]


class Deferred(PermissionError):
    """This verifier lacks resources. It cannot revoke a prior valid report."""


@contextmanager
def verifying(ex: Exchange, m: Release, monitor: Monitor):
    """Private, finite verification budget per request, including failed work."""
    limit = monitor.policy.attempts
    if not limit or monitor.check().action != "accept":
        raise Deferred("Verification not admitted")
    with closing(Ledger(ex, None)) as account:
        db = account.db
        with db:
            db.execute("BEGIN IMMEDIATE")
            if not account.fits(m, "cpu", monitor.policy, verification=True):
                raise Deferred("Local verification budget exhausted")
            row = db.execute(
                "INSERT INTO checks(request,started,outcome) VALUES(?,?,?)",
                (m.request.key, int(time.time()), "pending"),
            ).lastrowid
        start = time.monotonic()
        outcome = "interrupted"
        try:
            yield (
                account,
                start + min(monitor.policy.attempt_seconds, m.plan.attempt_seconds),
            )
            outcome = "verified"
        finally:
            with db:
                db.execute(
                    "UPDATE checks SET elapsed_ms=?, outcome=? WHERE id=?",
                    (int((time.monotonic() - start) * 1000), outcome, row),
                )


def verify_final(
    ex: Exchange, v: View, grant: Path | None, source: Local | None, monitor: Monitor
) -> tuple[str, str]:
    """The materialized report is derived from validated results, never peer assertions."""
    m = v.manifest
    r = m.request
    m.checked_worker("Unverified study")
    if v.final is None or not v.frozen or v.status != "complete":
        raise Conflict("Unverified study")

    # A completed local replay remains reusable only for this exact immutable
    # selection and receipt. Every reuse rechecks access and disclosure.
    with ex.authorized(r, grant, "research", "report", "holdout"):
        exposure(ex, m, v.freeze, grant)
        identity = digest(encode([m.key, v.freeze, v.final_key]))
        name = f"replayed-{identity}.json"
        cached = ex.state.get(name)
        if cached is not None:
            key = check_digest(decode(cached)["report"])
            report = decode(
                verify(ex.state.require(f"report-{key}.json", MAX_PART), key)
            )
            if (
                report["release"] != m.key
                or report["selection"] != v.freeze
                or report["receipt"] != v.final_key
                or report["final"] != v.final
                or encode(report) != encode(evidence_record(m, v.results, v.final))
                or ex.directive(r, require_settled=True) != v.directive
            ):
                raise Conflict("Changed verification evidence")
            m.checked_worker("Unverified study")
            return key, report["verdict"]
        if v.directive.state != "active" or not v.directive.limit:
            raise PermissionError("Verification stopped")
        m.checked_worker("Unverified study")
        with verifying(ex, m, monitor) as (account, deadline):
            account.grant = grant
            key, verdict = _replay(ex, v, grant, source, monitor, deadline, account)
        m.checked_worker("Unverified study")
        ex.state.put(name, encode({"report": key}))
        return key, verdict


def _replay(
    ex: Exchange,
    v: View,
    grant: Path | None,
    source: Local | None,
    monitor: Monitor,
    deadline: float,
    account: Ledger,
) -> tuple[str, str]:
    m = v.manifest
    r = m.request
    p = m.plan

    next_poll = 0.0

    def check(*, force=True):
        nonlocal next_poll
        for purpose in ("research", "report", "holdout"):
            check_grant(ex, r, grant, purpose)
        if force or time.monotonic() >= next_poll:
            if ex.directive(r, require_settled=True) != v.directive:
                raise Conflict("Control changed during verification")
            next_poll = time.monotonic() + 5
        if time.monotonic() >= deadline or monitor.check().action != "accept":
            raise Deferred("Resource protection active")

    check()
    study = account.load(m, monitor.policy)
    if isinstance(p, EvidencePlan):
        from ...domain.event_trial import evaluate_events
        from .event_inputs import generated_holdout

        frame = None
    else:
        from ...data_layer.research_snapshot import panel

        frame = panel(p, study)
    decisions = []
    for lag, result in sorted(v.results.items()):
        check()
        if isinstance(p, EvidencePlan):
            replay = evaluate_events(
                p, study, ex.state.require, lag, None, check=lambda: check(force=False)
            )
        else:
            assert frame is not None
            replay = evaluate_trial(p, *frame, lag, None)
        if encode(replay) != encode(result):
            raise Conflict("Candidate replay differs")
        decisions.append({"lag": lag, "result": replay})
    choose, _ = scoring_rules(p)
    selected = choose(decisions)
    check()
    v.reconfirm(ex)
    m.checked_worker("Unverified study")
    exposure(ex, m, v.freeze, grant)
    check()
    if isinstance(p, EvidencePlan):
        if not isinstance(r, EvidenceRequest):
            raise Conflict("Invalid evidence plan")
        if r.snapshot == "synthetic":
            reader = ex.state
            hidden = generated_holdout(r, p, reader)
        else:
            if source is None:
                raise PermissionError("Separate final input required")
            reader = source
            hidden = reader.require(f"part-{p.holdout}.bin")
        final = evaluate_events(
            p,
            hidden,
            reader.require,
            selected["lag"],
            selected["result"]["weights"],
            check=lambda: check(force=False),
        )
    else:
        if r.snapshot == "synthetic":
            hidden = encode(synthetic(p.seed)[r.train + r.validation :])
        else:
            if source is None:
                raise PermissionError("Separate final input required")
            hidden = source.require(f"part-{p.holdout}.bin", MAX_PART)
        final = evaluate_trial(
            p,
            *panel(p, study, verify(hidden, p.holdout)),
            selected["lag"],
            selected["result"]["weights"],
        )
    if encode(final) != encode(v.final):
        raise Conflict("Final replay differs")
    check()
    v.reconfirm(ex)
    report = evidence_record(m, v.results, final)
    if report["selection"] != v.freeze or report["receipt"] != v.final_key:
        raise Conflict("Reconstructed evidence changed")
    raw = encode(report)
    key = digest(raw)
    m.checked_worker("Unverified study")
    ex.state.put(f"report-{key}.json", raw)
    return key, report["verdict"]


def evidence_record(m: Release, accepted: dict[int, dict], final: dict) -> dict:
    """Rebuild the report from its validated candidate and holdout bodies."""
    r, p = m.request, m.plan
    if len(accepted) != r.trials or not set(accepted) <= set(r.lookbacks):
        raise Conflict("Incomplete candidate evidence")
    decisions = [
        {"lag": lag, "result": checked_result(m, lag, item, final=False)}
        for lag, item in sorted(accepted.items())
    ]
    from ...domain.research_search import freeze_round, selection_diagnostics

    choose, validation_score = scoring_rules(p)
    scores = {k: validation_score(row) for k, row in accepted.items()}
    evidence = {
        k: digest(encode({"experiment": experiment(p, k), "result": row}))
        for k, row in accepted.items()
    }
    frozen = freeze_round(
        r.lookbacks,
        context=m.key,
        method=r.method,
        seed=r.seed,
        budget=r.trials,
        batch_size=r.batch_size,
        scores=scores,
        evidence=evidence,
    )
    if frozen.candidates:
        raise Conflict("Not all frozen candidates were evaluated")
    pick = choose(decisions)
    lag, weights = pick["lag"], pick["result"]["weights"]
    checked_result(m, lag, final, final=True)
    selection = digest(encode([frozen.key, lag, weights]))
    receipt = digest(
        encode({"experiment": experiment(p, lag, frozen=weights), "result": final})
    )
    diagnostics = selection_diagnostics(r.lookbacks, scores)
    out = final["out_of_sample"]
    if isinstance(p, EvidencePlan):
        # There is no cross section. A weak single-window result can refute,
        # but never approve, a hypothesis or attest independent significance.
        negative = (out["score"] is not None and Decimal(out["score"]) <= 0) or (
            out["mean_net_return"] is not None and Decimal(out["mean_net_return"]) <= 0
        )
        verdict = (
            "simulation"
            if r.snapshot == "synthetic"
            else ("rejected" if negative else "inconclusive")
        )
    else:
        rank = out["rank_ic_1"]
        # Descriptive only. Do not imply generalization from a single study.
        verdict = (
            "simulation"
            if r.snapshot == "synthetic"
            else (
                "rejected"
                if (rank is not None and Decimal(rank) <= 0)
                or Decimal(out["net_return"]) <= Decimal(out["benchmark_net_return"])
                else "inconclusive"
            )
        )
    report = {
        "schema": "study-evidence.v2",
        "source": p.source,
        "plan": asdict(p),
        "protocol": protocol(r, p),
        "spec": asdict(r),
        "request": r.key,
        "release": m.key,
        "selection": selection,
        "method": r.method,
        "candidates": decisions,
        "diagnostics": diagnostics,
        "final": final,
        "receipt": receipt,
        "verdict": verdict,
        "hypothesis": "positive_forward_rank_ic_and_net_excess",
        "alternative": "market_drift_or_costs",
        "reject_if": ["nonpositive_holdout_rank_ic", "net_no_better_than_equal_weight"],
        "limits": ["single_window", "no_order_execution", "no_capacity_inference"],
        "next": "independent_period"
        if not diagnostics["boundary"]
        else "expand_neighborhood_on_fresh_data",
    }
    if isinstance(p, EvidencePlan):
        rules = protocol(r, p)
        report.update(
            schema=rules["report"],
            hypothesis=rules["hypothesis"],
            alternative=rules["alternative"],
            reject_if=rules["reject_if"],
            limits=[
                "dependent_rolling_windows",
                "no_significance",
                "no_order_execution",
                "no_factor_approval",
            ],
        )
    return report


def weekly(
    state: Local,
    *,
    start: int,
    end: int,
    cadence: int,
    paper: list[Path],
    coverage: Path | None,
) -> dict:
    from .coverage import summary

    samples = observations(state)
    health = summarize(samples, start, end, cadence)
    groups = {(s.role, s.period) for s in samples if start <= s.observed < end}
    periods = {
        role + "." + period: summarize(
            [s for s in samples if (s.role, s.period) == (role, period)],
            start,
            end,
            cadence,
        )
        for role, period in sorted(groups)
    }
    aggregate = {"status": "unknown"}
    if paper:
        from .paper_replay import weekly as paper_weekly, load_report

        aggregate = paper_weekly([load_report(p) for p in paper], start=start, end=end)
    covered = summary(
        private_json(coverage) if coverage else None, start=start, end=end
    )
    # Counts and machine statistics stay in the private account book.
    local = {
        "schema": "local-week.v2",
        "from": start,
        "through": end,
        "sensors": health,
        "by_role_and_period": periods,
        "paper": aggregate,
        "coverage": covered,
        "attempts": None,
        "checks": None,
    }
    db_path = state.root / "charges.sqlite"
    if db_path.exists():
        conn = protected_db(db_path, existing=True)
        try:
            rows = conn.execute(
                "SELECT state,device,elapsed_ms,cached FROM charges WHERE started>=? AND started<?",
                (start, end),
            ).fetchall()
            cpu, gpu, unknown, duplicates = conn.execute(
                """SELECT SUM(cpu_ms), SUM(gpu_wall_ms), count(*)-count(cpu_ms),
                    count(*)-count(DISTINCT experiment)
                    FROM charges WHERE started>=? AND started<?""",
                (start, end),
            ).fetchone()
            transferred = conn.execute(
                "SELECT SUM(transferred) FROM inputs WHERE started>=? AND started<?",
                (start, end),
            ).fetchone()[0]
            local["attempts"] = {
                "cpu_ms": cpu,
                "gpu_wall_ms": gpu,
                "unmeasured_usage": unknown,
                "repeated_computations": duplicates,
                "input_payload_bytes": transferred,
                "observations": len(rows),
                "accepted": sum(k == "accepted" for k, *_ in rows),
                "unconfirmed_acceptances": sum(
                    k == "pending_acceptance" for k, *_ in rows
                ),
                "unknown_duration": sum(ms is None for _, _, ms, _ in rows),
                "wall_ms": {
                    d: sum(ms for _, dev, ms, _ in rows if ms is not None and dev == d)
                    for d in ("cpu", "gpu")
                },
                "cache_hits": sum(bool(c) for *_, c in rows),
            }
        finally:
            conn.close()
    if db_path.exists():
        conn = protected_db(db_path, existing=True)
        try:
            checks = conn.execute(
                "SELECT outcome,elapsed_ms FROM checks WHERE started>=? AND started<?",
                (start, end),
            ).fetchall()
            local["checks"] = {
                "count": len(checks),
                "complete": sum(k == "verified" for k, _ in checks),
                "wall_ms": sum(ms for _, ms in checks if ms is not None),
                "unknown_duration": sum(ms is None for _, ms in checks),
            }
        finally:
            conn.close()
    body = encode(local)
    key = digest(body)
    state.put(f"week-{key}.json", body)
    return {
        "resource_trend": health["trend"],
        "paper": aggregate["status"],
        "coverage": covered["status"],
        "reference": key,
        "observation": "unknown" if not health["usable"] else "observed",
    }


def _confirmed_report(
    v: View, trusted: dict | None, previous: tuple[bytes, int] | None
) -> tuple[str, str, bool]:
    """Match an attestation to the complete immutable receipt set, not its name."""
    if v.final is None:
        raise Conflict("Missing final receipt")
    expected = evidence_record(v.manifest, v.results, v.final)
    report = digest(encode(expected))
    verdict = expected["verdict"]
    revision = v.directive.revision
    if expected["selection"] != v.freeze or expected["receipt"] != v.final_key:
        raise Conflict("Evidence changed")
    if trusted is not None and trusted["revision"] > revision:
        raise Conflict("Older local control")
    if (
        trusted is not None
        and trusted["revision"] == revision
        and trusted["status"] == "complete"
    ):
        if (
            trusted["selection"] != v.freeze
            or trusted["receipt"] != v.final_key
            or trusted["report"] != report
            or trusted["verdict"] != verdict
        ):
            raise Conflict("Conflicting publication")
        return report, verdict, False
    # A scoped --observe-only verifier may have updated this exact inbox
    # revision without sending anything to Drive. It conveys no right to
    # publish its attestation. Only reuse the content-addressed local proof.
    if (
        previous is not None
        and previous[1] == revision
        and v.directive.state == "active"
    ):
        local = decode(previous[0])
        if (
            isinstance(local, dict)
            and local.get("revision") == revision
            and local.get("status") == "complete"
            and local.get("reason") == "none"
            and local.get("report") == report
            and local.get("verdict") == verdict
        ):
            return report, verdict, True
    raise PermissionError("No matching verifier")


def _event_gaps(ex: Exchange, v: View, grant: Path | None) -> dict:
    """Report receipt diagnostics, never a verdict or an early holdout peek."""
    check_grant(ex, v.manifest.request, grant, "report")
    current = View.read(ex, v.manifest, int(time.time()))
    if (
        current.directive != v.directive
        or current.status != "blocked"
        or current.reason != "no_score"
        or current.freeze != v.freeze
        or current.evidence != v.evidence
        or current.final_key != v.final_key
    ):
        raise Conflict("Event receipts changed during diagnosis")
    if current.final is not None:
        phase = "holdout"
        windows = [current.final["out_of_sample"]]
    else:
        phase = "validation"
        windows = [item["validation"] for item in current.results.values()]
    # Each lag uses the same dates. Count the observations once, never
    # multiply them by the number of trials or trust inconsistent receipts.
    if not windows or any(row != windows[0] for row in windows):
        raise Conflict("Candidate diagnostics disagree")
    check_grant(ex, v.manifest.request, grant, "report")
    return {
        "phase": phase,
        "evaluated": windows[0]["evaluated"],
        "excluded": windows[0]["excluded"],
        "exclusions": windows[0]["reasons"],
    }


def snapshot(
    ex: Exchange,
    v: View,
    grant: Path | None,
    *,
    source: Local | None = None,
    monitor: Monitor | None = None,
    week: dict | None = None,
    deferred: set[str] | None = None,
    previous: tuple[bytes, int] | None = None,
    local_only: set[str] | None = None,
) -> dict:
    report = ""
    verdict = "unknown"
    status = v.status
    reason = v.reason
    if status == "complete":
        try:
            check_grant(ex, v.manifest.request, grant, "report")
            # Do not let a snapshot passed by an older caller stand in for
            # the current evidence, even on an observer with a warm cache.
            current = View.read(ex, v.manifest, int(time.time()))
            if (
                current.status != "complete"
                or current.freeze != v.freeze
                or current.final_key != v.final_key
                or current.directive != v.directive
            ):
                raise Conflict("Result set changed")
            v = current
            if monitor is not None:
                try:
                    report, verdict = verify_final(ex, v, grant, source, monitor)
                except Deferred:
                    if deferred is not None:
                        deferred.add(v.manifest.request.key)
                    check_grant(ex, v.manifest.request, grant, "report")
                    v.reconfirm(ex)
            if not report:
                report, verdict, private = _confirmed_report(
                    v,
                    brief.latest(ex, v.manifest),
                    previous if local_only is not None else None,
                )
                if private and local_only is not None:
                    local_only.add(v.manifest.request.key)
        except EngineChanged:
            raise
        except PermissionError:
            status, reason = "review", "unverified"
        except (ValueError, TypeError, KeyError, IndexError, ArithmeticError):
            status, reason = "review", "conflict"
    week = week or {}
    finding = {}
    if (
        status == "blocked"
        and reason == "no_score"
        and isinstance(v.manifest.plan, EvidencePlan)
    ):
        try:
            finding["event_gaps"] = _event_gaps(ex, v, grant)
        except PermissionError:
            status, reason = "blocked", "permission"
        except (ValueError, TypeError, KeyError, IndexError, ArithmeticError):
            status, reason = "review", "conflict"
    if status == "complete" and v.final is not None:
        from ...domain.research_search import selection_diagnostics

        _, validation_score = scoring_rules(v.manifest.plan)
        diag = selection_diagnostics(
            v.manifest.request.lookbacks,
            {lag: validation_score(row) for lag, row in v.results.items()},
        )
        final = v.final["out_of_sample"]
        p = v.manifest.plan
        if isinstance(p, EvidencePlan):
            finding["event_finding"] = {
                "chosen_lag": diag["best_lag"],
                "at_boundary": diag["boundary"],
                "tied": diag["tied"],
                "source_sha256": p.source_sha256,
                "development_sha256": p.study,
                "holdout_sha256": p.holdout,
                "code_sha256": p.runner,
                "checkpoint": p.checkpoint,
                "exclusions": final["reasons"],
                **{
                    k: final[k]
                    for k in (
                        "evaluated",
                        "excluded",
                        "overlapping",
                        "joint_misses",
                        "brier",
                        "baseline_brier",
                        "hit_rate",
                        "baseline_rate",
                        "score",
                        "mean_net_return",
                    )
                },
            }
        else:
            finding["finding"] = {
                "chosen_lag": diag["best_lag"],
                "at_boundary": diag["boundary"],
                "tied": diag["tied"],
                "rank_ic": final["rank_ic_1"],
                "net_return": final["net_return"],
                "benchmark": final["benchmark_net_return"],
                "drawdown": final["max_drawdown"],
                "turnover": final["turnover"],
            }
    return {
        **finding,
        "revision": v.directive.revision,
        "synced_at": v.now,
        "status": status,
        "reason": reason,
        "accepted": sorted(v.results),
        "pending": sorted(j.lag for j in v.pending if j.phase == "candidate"),
        "attempts": len(v.attempts),
        "failures": v.failures,
        "duplicates": v.duplicates,
        "conflicts": v.conflicts,
        "sessions": sessions(ex, v),
        "permission": "generated"
        if v.manifest.request.snapshot == "synthetic"
        else "report_approved",
        "report": report,
        "verdict": verdict,
        "resource_trend": week.get("resource_trend", "unknown"),
        "coverage": week.get("coverage", "unknown"),
        "paper": week.get("paper", "unknown"),
    }


def inactive(d: Directive, reason: str) -> dict:
    return {
        "revision": d.revision,
        "synced_at": int(time.time()),
        "status": "blocked" if reason in ("budget", "permission") else reason,
        "reason": reason,
        "accepted": [],
        "pending": [],
        "attempts": 0,
        "failures": 0,
        "duplicates": 0,
        "conflicts": 0,
        "sessions": [],
        "permission": "unknown",
        "report": "",
        "verdict": "unknown",
        "resource_trend": "unknown",
        "coverage": "unknown",
        "paper": "unknown",
    }


def propagate_stops(
    ex: Exchange,
    registry: Path,
    only: str | None,
    *,
    publishing: bool = False,
    grant: Path | None = None,
) -> int:
    """The ability to stop work cannot depend on optional reports or compute."""
    root = Local(external(registry) / "research-v2")
    failed = False
    found = False
    pending = 0
    empty: set[str] = set()
    with closing(protected_db(root.root / "requests.sqlite", existing=True)) as db:
        for key, body in db.execute("SELECT digest,canonical FROM requests").fetchall():
            if only is not None and key != only:
                continue
            found = True
            try:
                r = load_request(body.encode(), key)
                changes = [
                    Control(*row)
                    for row in db.execute(
                        "SELECT revision,action,value,created FROM controls WHERE digest=? ORDER BY revision",
                        (key,),
                    )
                ]
                if changes:
                    ex.tighten(r, changes, grant=grant, publishing=publishing)
                elif not publishing:
                    # Ordinary publication checks the history on admission.
                    # A stop-only sweep must also reject a rolled-back inbox.
                    empty.add(key)
            except RequiresPublication:
                # Finish independent stops. A scheduler can dispatch a normal
                # authorized pass, but must not attest all controls as applied.
                pending += 1
            except (ValueError, TypeError, KeyError, IndexError, OSError, RuntimeError):
                failed = True
    if failed or (only is not None and not found and not publishing):
        raise Conflict("A stop could not be confirmed")
    if empty:
        ex.confirm_no_controls(empty)
    if only is not None and pending:
        raise RequiresPublication("A stop could not be confirmed without publication")
    return pending


def sync(
    ex: Exchange,
    registry: Path,
    *,
    grant: Path | None = None,
    source: Local | None = None,
    monitor: Monitor | None = None,
    week: dict | None = None,
    publish: bool = True,
    only: str | None = None,
    verify_existing: bool = False,
) -> dict:
    """Bridge one local administrator inbox. Workers never depend on this host."""
    if verify_existing and (monitor is None or only is None):
        raise ValueError("Scope an independent verification to one request")
    root = Local(external(registry) / "research-v2")
    db = protected_db(root.root / "requests.sqlite", existing=True)
    receipts = {}
    deferred: set[str] = set()
    local_only: set[str] = set()
    try:
        rows = db.execute(
            "SELECT digest,canonical FROM requests ORDER BY created,digest"
        ).fetchall()
        for key, body in rows:
            if only is not None and key != only:
                continue
            try:
                # Keep the exact bytes for the conditional write, even if the
                # old projection cannot be decoded. Only proof reuse parses it.
                previous = db.execute(
                    "SELECT CAST(snapshot AS BLOB),revision FROM summaries WHERE digest=?",
                    (key,),
                ).fetchone()
                request = load_request(body.encode(), key)
                changes = [
                    Control(*row)
                    for row in db.execute(
                        "SELECT revision,action,value,created FROM controls WHERE digest=? ORDER BY revision",
                        (key,),
                    )
                ]
                directive = Directive.replay(request, changes)
                m = v = predecessor = None
                if request.expires_at <= time.time():
                    if publish and not verify_existing and changes:
                        ex.tighten(request, changes)
                    progress = inactive(
                        directive,
                        "cancelled" if directive.state == "cancelled" else "expired",
                    )
                else:
                    try:
                        if publish and not verify_existing:
                            m = ex.publish(
                                request, source=source, grant=grant, changes=changes
                            )
                        else:
                            m = ex.manifests()[key]
                        with ex.authorized(request, grant, "report"):
                            if publish:
                                predecessor = brief.latest(ex, m)
                            v = View.read(ex, m, int(time.time()))
                            if v.directive != directive:
                                raise Conflict("Controls not synchronized")
                            progress = snapshot(
                                ex,
                                v,
                                grant,
                                source=source,
                                monitor=monitor,
                                week=week,
                                deferred=deferred,
                                previous=previous,
                                local_only=local_only,
                            )
                    except Stopped:
                        progress = inactive(
                            directive,
                            directive.state
                            if directive.state != "active"
                            else "budget",
                        )
                    except PermissionError:
                        # Only a confirmed control can stand in for a report.
                        # An input write or mixed-suffix admission may itself
                        # have failed before publication returned a manifest.
                        if (
                            not publish
                            or verify_existing
                            or m is None
                            or directive.state == "active"
                            and directive.limit
                        ):
                            raise
                        progress = inactive(
                            directive,
                            directive.state
                            if directive.state != "active"
                            else "budget",
                        )
                with db:
                    # Never let an earlier read undo a concurrent pause or cancellation.
                    updated = db.execute(
                        """INSERT INTO summaries(digest,revision,snapshot)
                        SELECT ?,?,? WHERE (SELECT count(*) FROM controls WHERE digest=?)=?
                        ON CONFLICT(digest) DO UPDATE SET revision=excluded.revision,snapshot=excluded.snapshot
                        WHERE excluded.revision>=summaries.revision
                          AND CAST(summaries.snapshot AS BLOB) IS ?""",
                        (
                            key,
                            len(changes),
                            encode(progress).decode(),
                            key,
                            len(changes),
                            previous[0] if previous else None,
                        ),
                    ).rowcount
                if not updated:
                    raise Conflict("Newer local control")
                receipts[key] = (
                    "verification_deferred" if key in deferred else progress["status"]
                )
                if (
                    publish
                    and m is not None
                    and v is not None
                    and key not in deferred
                    and key not in local_only
                    and (not verify_existing or progress["status"] == "complete")
                ):
                    # Only the input writer can attest a verified report.
                    with ex.authorized(request, grant, "report", "publish"):
                        brief.append(ex, v, progress, predecessor=predecessor)
            except EngineChanged:
                receipts[key] = "restart_required"
            except PermissionError:
                receipts[key] = "permission"
            except (ValueError, TypeError, KeyError, IndexError):
                receipts[key] = "conflict"
    finally:
        db.close()
    return receipts
