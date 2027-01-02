"""Bounded host refresh. Reads private evidence, never opens a broker connection."""

import argparse
from contextlib import closing
from datetime import date
import json
from pathlib import Path
import sqlite3
import time
from typing import Any

from ..core.contract_spec import (
    SECOND,
    Unverified,
    canonical,
    fingerprint,
    require,
    time_ns,
)
from ..core.market_policy import FUTURES, INDEXES, POLICY_ID
from ..data_layer.contract_catalog import ContractCatalog
from ..data_layer.reference_details import discover
from ..data_layer.reference_queue import HistoryQueue, HistoryScope
from ..domain.reference_plan import Capacity, Grant, authorized, select
from .reference_controller import Controller, Receipt


def _input(path: Path):
    require(
        path.is_file()
        and path.absolute() == path.resolve()
        and not path.stat().st_mode & 0o077
        and path.stat().st_nlink == 1
        and path.stat().st_size <= 32 * 1024 * 1024,
        "missing_evidence",
    )
    return json.loads(path.read_bytes())


def _supported_root(root: Any) -> bool:
    return isinstance(root, str) and (
        root in INDEXES or bool(FUTURES.get(root, {}).get("depth"))
    )


def _root_kind(root: str) -> str:
    return "index" if root in INDEXES else "futures"


def _iso_day(value: Any) -> date:
    require(isinstance(value, str), "invalid_history_scope")
    try:
        parsed = date.fromisoformat(value)
    except ValueError:
        raise Unverified("invalid_history_scope") from None
    require(parsed.isoformat() == value, "invalid_history_scope")
    return parsed


def _parse_class_bounds(entry: dict) -> tuple[date | None, date | None]:
    raw_start = (
        entry["history_start"] if "history_start" in entry else entry.get("start")
    )
    raw_end = entry["history_end"] if "history_end" in entry else entry.get("end")
    raw_end_mode = (
        entry["history_end_mode"]
        if "history_end_mode" in entry
        else entry.get("end_mode")
    )
    if raw_end_mode is not None and raw_end_mode != "":
        require(
            isinstance(raw_end_mode, str) and raw_end_mode in ("continuous", "fixed"),
            "invalid_history_scope",
        )
    start_date = None if raw_start in (None, "") else _iso_day(raw_start)
    if raw_end_mode == "continuous":
        end_date = None
    elif raw_end in (None, "", "continuous"):
        require(raw_end_mode != "fixed", "invalid_history_scope")
        end_date = None
    else:
        end_date = _iso_day(raw_end)
    if start_date is not None and end_date is not None:
        require(start_date <= end_date, "invalid_history_scope")
    return start_date, end_date


def _parse_intent_scope(
    intent: dict,
) -> tuple[
    list[str],
    list[str],
    set[str] | None,
    dict[str, tuple[date | None, date | None]],
]:
    """Parse structured live/history/class date scope with legacy intent fallback."""
    require(isinstance(intent.get("roots"), list), "invalid_intent")
    raw_roots = sorted({r for r in intent["roots"] if _supported_root(r)})
    default_bounds: dict[str, tuple[date | None, date | None]] = {
        "index": (None, None),
        "futures": (None, None),
    }
    has_structured = any(
        k in intent for k in ("live_roots", "history_roots", "classes")
    )
    if not has_structured:
        return raw_roots, raw_roots, None, default_bounds

    cls_live: dict[str, bool] = {}
    cls_history: dict[str, bool] = {}
    cls_roots: dict[str, list[str]] = {}
    bounds = dict(default_bounds)

    if "classes" in intent and intent["classes"] is not None:
        raw_classes = intent["classes"]
        require(isinstance(raw_classes, dict), "invalid_intent")
        for kind, aliases in (
            ("index", ("index", "indexes", "indi")),
            ("futures", ("futures", "future")),
        ):
            entry = next((raw_classes[a] for a in aliases if a in raw_classes), None)
            if entry is None:
                continue
            require(isinstance(entry, dict), "invalid_intent")
            enabled = entry.get("enabled", True)
            require(type(enabled) is bool, "invalid_intent")
            live_flag = entry.get("live", True)
            history_flag = entry.get("history", True)
            require(
                type(live_flag) is bool and type(history_flag) is bool,
                "invalid_intent",
            )
            cls_live[kind] = bool(enabled and live_flag)
            cls_history[kind] = bool(enabled and history_flag)
            if "roots" in entry and entry["roots"] is not None:
                require(isinstance(entry["roots"], list), "invalid_intent")
                cls_roots[kind] = sorted(
                    {
                        r
                        for r in entry["roots"]
                        if _supported_root(r) and _root_kind(r) == kind
                    }
                )
            if cls_history[kind]:
                bounds[kind] = _parse_class_bounds(entry)

    if "live_roots" in intent and intent["live_roots"] is not None:
        require(isinstance(intent["live_roots"], list), "invalid_intent")
        live_set = {
            r
            for r in intent["live_roots"]
            if _supported_root(r) and cls_live.get(_root_kind(r), True)
        }
    else:
        live_set = set()
        for kind in ("index", "futures"):
            if not cls_live.get(kind, True):
                continue
            kind_roots = (
                cls_roots[kind]
                if kind in cls_roots
                else [r for r in raw_roots if _root_kind(r) == kind]
            )
            live_set.update(kind_roots)

    if "history_roots" in intent and intent["history_roots"] is not None:
        require(isinstance(intent["history_roots"], list), "invalid_intent")
        history_set = {
            r
            for r in intent["history_roots"]
            if _supported_root(r) and cls_history.get(_root_kind(r), True)
        }
    else:
        history_set = set()
        for kind in ("index", "futures"):
            if not cls_history.get(kind, True):
                continue
            kind_roots = (
                cls_roots[kind]
                if kind in cls_roots
                else [r for r in raw_roots if _root_kind(r) == kind]
            )
            history_set.update(kind_roots)

    all_roots = sorted(set(raw_roots) | live_set | history_set)
    return all_roots, sorted(live_set), history_set, bounds


def _grant_ends(grants, account, api, specs, now, monitors, live_roots=None):
    result = {}
    live_set = None if live_roots is None else set(live_roots)
    for purpose in ("realtime", "monitor"):
        eligible = authorized(specs, grants, account, api, now, purpose)
        for s in specs:
            uid = s.contract_id
            if uid not in eligible:
                continue
            if purpose == "realtime" and (live_set is None or s.root in live_set):
                checks = [g for g in grants if g.permits(s, account, api, purpose, now)]
                result[uid] = max(checks, key=lambda g: g.observed_ns).expires_ns
            elif purpose == "monitor" and uid in monitors:
                checks = [g for g in grants if g.permits(s, account, api, purpose, now)]
                result[uid] = max(checks, key=lambda g: g.observed_ns).expires_ns
    return result


def _advance(queue, window, ledger, now):
    if not ledger.is_file() or ledger.is_symlink():
        return
    # A session cannot be closed by the absence of a job. Closed holidays must
    # be proved by the actual versioned venue calendar, never weekday arithmetic.
    with closing(
        sqlite3.connect(ledger.as_uri() + "?mode=ro", uri=True, timeout=1)
    ) as db:
        db.execute("PRAGMA trusted_schema=OFF")
        db.row_factory = sqlite3.Row
        for page in window:
            day = page["since"]
            record = db.execute(
                """SELECT j.state,j.con_id,j.expected,j.actual,j.updated_ns,j.cause,j.daily,j.symbol,j.asset
                FROM jobs j JOIN handoff h ON h.id=1 AND h.version=1 AND h.ib_license=?
                WHERE j.day=? AND j.symbol=? AND j.venue=? AND j.source='ibkr'""",
                (page["scope"], day, page["name"], page["venue"]),
            ).fetchone()
            if (
                record is None
                or record["con_id"] != page["con_id"]
                or record["asset"] != queue.catalog.version(page["version"]).asset
                or not record["updated_ns"]
                or record["updated_ns"] > now
            ):
                continue
            state, cause = record["state"], record["cause"]
            proof = fingerprint(dict(record))
            if state in ("complete", "sparse"):
                from ..data_layer.ingest_minutes import reference_session, MINUTE
                from ..data_layer.ingest_archive import _settled_sparse_presence

                try:
                    session = reference_session(date.fromisoformat(day), page["name"])
                    expected = (session.closes - session.opens) // MINUTE
                    if (
                        expected != record["expected"]
                        or record["updated_ns"] < session.closes
                    ):
                        continue
                    _settled_sparse_presence(record, expected)
                except (TypeError, ValueError, KeyError, ArithmeticError):
                    continue
                queue.finish(
                    page["key"],
                    day,
                    now,
                    "complete" if record["actual"] else "no_trades",
                    proof,
                    owner=True,
                )
            elif state == "blocked" and cause in (
                "outside_lifecycle",
                "not_entitled",
                "contract",
            ):
                result = "no_permission" if cause == "not_entitled" else "unavailable"
                queue.finish(page["key"], day, now, result, proof, owner=True)


def _promotions(ledger: Path, now: int):
    """The owner is stdlib-only. Never import the ingest SDK on the live path."""
    if not ledger.is_file() or ledger.is_symlink():
        return {}
    with closing(
        sqlite3.connect(ledger.as_uri() + "?mode=ro", uri=True, timeout=1)
    ) as db:
        db.execute("PRAGMA trusted_schema=OFF")
        if not db.execute(
            "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='reference_terms'"
        ).fetchone():
            return {}
        result = {}
        for version, day, priority, created in db.execute(
            """SELECT t.version,t.day,d.priority,d.created_ms FROM reference_terms t
               JOIN task_demands d USING(day,symbol,task_sha256)
               LEFT JOIN jobs j USING(day,symbol)
               WHERE t.expires_ms>? AND t.con_id IS NOT NULL
                 AND (j.state IS NULL OR (j.state IN ('waiting','retry','running')
                      AND (j.con_id IS NULL OR j.con_id=t.con_id) AND j.source='ibkr'))
               ORDER BY d.priority DESC,d.created_ms,t.day""",
            (now // 1_000_000,),
        ):
            result.setdefault(version, []).append((day, priority, created))
    return result


def _history(
    evidence,
    scope,
    queue,
    selection,
    grants,
    now,
    ledger,
    *,
    allowed_roots: set[str] | None = None,
    bounds: dict[str, tuple[date | None, date | None]] | None = None,
):
    account, api = evidence["account"], evidence["api"]
    all_specs = {s.contract_id: s for s in queue.catalog.find(now, source="ibkr")}
    allowed = authorized(all_specs.values(), grants, account, api, now, "history")
    keys = set()
    permitted = []
    blocked = {}
    for uid, params in evidence.get("history", {}).items():
        if allowed_roots is not None:
            if not allowed_roots:
                continue
            spec_candidate = all_specs.get(uid)
            if spec_candidate is not None and spec_candidate.root not in allowed_roots:
                continue
        if uid not in all_specs or uid not in allowed:
            blocked[uid] = "no_permission"
            continue
        spec = all_specs[uid]
        try:
            g = max(
                (g for g in grants if g.permits(spec, account, api, "history", now)),
                key=lambda g: g.observed_ns,
            )
            dates = {
                key: date.fromisoformat(params[key])
                for key in (
                    "listing",
                    "permitted",
                    "earliest",
                    "requested",
                    "last",
                )
            }
            kind = "index" if spec.asset == "index" else "futures"
            start_bound, end_bound = (bounds or {}).get(kind, (None, None))
            if start_bound is not None:
                dates["requested"] = max(dates["requested"], start_bound)
            if end_bound is not None:
                dates["last"] = min(dates["last"], end_bound)
            if (start_bound is not None or end_bound is not None) and (
                max(
                    date(2007, 1, 3),
                    dates["listing"],
                    dates["permitted"],
                    dates["earliest"],
                    dates["requested"],
                )
                > min(
                    dates["last"],
                    date.fromisoformat(spec.name.split("-")[1])
                    if spec.asset == "future"
                    else dates["last"],
                )
            ):
                continue
            terms = HistoryScope(
                **(
                    params
                    | dates
                    | {"valid_until": min(g.expires_ns, params["valid_until"])}
                )
            )
            require(terms.license_id == scope, "wrong_license")
            keys.add(queue.enqueue(spec, terms, now, urgent=uid in selection.desired))
            first, last = terms.bounds(spec, now)
            permitted.append(
                (
                    spec.name,
                    uid,
                    spec.version,
                    spec.source_id,
                    str(first),
                    str(last),
                    min(terms.valid_until, terms.query_until),
                )
            )
        except (KeyError, ValueError, TypeError) as exc:
            blocked[uid] = (
                str(exc) if isinstance(exc, Unverified) else "invalid_history_scope"
            )
    promotions = _promotions(ledger, now)

    def window():
        return queue.window(selection.desired, now, keys, promotions=promotions)

    before = window()[0]
    _advance(queue, before, ledger, now)
    for page in window()[0]:
        closure = (
            evidence.get("closures", {}).get(page["identity"], {}).get(page["since"])
        )
        if (
            closure
            and time_ns(closure["available_ns"]) <= now
            and closure["evidence"]
            and closure["calendar"] == queue.catalog.version(page["version"]).calendar
        ):
            queue.finish(
                page["key"],
                page["since"],
                now,
                "no_trades",
                closure["evidence"],
                owner=True,
            )
    pages, more, conflicts = window()
    return (
        permitted,
        pages,
        dict(
            queued=more,
            conflicts=len(conflicts),
            blocked=len(blocked),
            window=len(pages),
        ),
    )


def refresh(path: Path, intent: dict, evidence: dict, now: int) -> dict[str, Any]:
    require(
        intent["schema"] == "market-intent.v1"
        and intent["policy"] == POLICY_ID
        and intent["generation"]
        and intent["account"]
        and evidence["schema"] == "reference-evidence.v1"
        and evidence["account"] == intent["account"]
        and evidence["api"] == intent["api"]
        and time_ns(evidence["observed_ns"])
        <= time_ns(now)
        < time_ns(evidence["expires_ns"]),
        "missing_account_evidence",
    )
    account, api = evidence["account"], evidence["api"]
    roots, live_roots, history_roots, history_bounds = _parse_intent_scope(intent)
    catalog = ContractCatalog(path)
    controller = Controller(catalog)
    previous = controller.current()
    unresolved = {}
    with closing(catalog.connect()) as db:
        db.executescript("""
            CREATE TABLE IF NOT EXISTS ib_details(root TEXT PRIMARY KEY,observed_ns INTEGER,body BLOB);
            CREATE TABLE IF NOT EXISTS ib_line_snapshot(id INTEGER PRIMARY KEY CHECK(id=1),
                observed_ns INTEGER,session TEXT,body TEXT);
            CREATE TABLE IF NOT EXISTS owner_report(generation TEXT PRIMARY KEY,body BLOB);
            CREATE TRIGGER IF NOT EXISTS expire_owner_heartbeat AFTER DELETE ON market_outbox
                BEGIN DELETE FROM owner_report WHERE generation=OLD.generation; END;
            CREATE TABLE IF NOT EXISTS owner_history(
                generation TEXT, name TEXT, identity TEXT, version TEXT, source_id TEXT,
                first TEXT, last TEXT, expires INTEGER, PRIMARY KEY(generation,identity));
        """)
        details = dict(
            db.execute(
                "SELECT root,body FROM ib_details WHERE observed_ns BETWEEN ? AND ?",
                (now - 900 * SECOND, now),
            )
        )
        snapshot = db.execute(
            "SELECT session,body FROM ib_line_snapshot WHERE observed_ns BETWEEN ? AND ?",
            (now - 15 * SECOND, now),
        ).fetchone()
    # Private calendars and an independent historical grant allow bounded
    # ContractDetails discovery without adding a line to the live CSV intent.
    grants = [Grant(**row) for row in evidence["grants"]]
    historical = {
        g.venue
        for g in grants
        if g.account == account
        and g.api == api
        and g.use == "history"
        and g.status == "granted"
        and g.evidence
        and g.observed_ns <= now < g.expires_ns
        and isinstance(
            terms := evidence.get("history", {}).get("ibkr." + g.source_id), dict
        )
        and terms.get("license_id") == intent["license"]
        and type(terms.get("valid_until")) is int
        and terms["valid_until"] > now
        and type(terms.get("query_until")) is int
        and terms["query_until"] > now
    }
    if history_roots is None:
        discovery = sorted(
            set(roots)
            | {
                root
                for root, calendars in evidence.get("calendars", {}).items()
                if calendars
                and _supported_root(root)
                and (INDEXES.get(root) or FUTURES[root]["venue"]) in historical
            }
        )
    else:
        discovery = sorted(set(live_roots) | history_roots)
    verified = set()
    for root in discovery:
        if root not in details:
            unresolved[root] = "waiting_details"
            continue
        accepted, rejected = discover(
            catalog,
            root,
            json.loads(details[root]),
            evidence.get("calendars", {}).get(root, []),
            now,
        )
        if rejected or not accepted:
            unresolved[root] = "invalid_details" if rejected else "empty_details"
        if root in roots:
            verified.update(s.contract_id for s in accepted)
    session, rows = snapshot or ("waiting", "[]")
    observed = [Receipt(**row) for row in json.loads(rows)]
    # Only the current line and revision can suspend a request. A stale
    # negative callback must not veto a new contract with the same display name.
    previous_lines = {line["identity"]: line for line in previous.get("lines", [])}
    rejected = {
        r.identity
        for r in observed
        if r.state in ("denied", "delayed", "silent")
        and r.session == session
        and (prior := previous_lines.get(r.identity)) is not None
        and prior["version"] == r.version
        and str(prior["con_id"]) == r.con_id
        and prior["requested_ns"] <= r.at <= now
    }
    active = previous.get("active", [])
    monitors = list(
        dict.fromkeys(
            uid
            for field in ("positions", "orders", "in_flight")
            for uid in evidence.get(field, [])
        )
    )
    specs = [
        s
        for s in catalog.find(now, source="ibkr")
        if s.contract_id in verified
        or s.contract_id in active
        or s.contract_id in monitors
    ]
    ends = _grant_ends(
        grants, account, api, specs, now, monitors, live_roots=live_roots
    )
    # In absence of measurements count each finite page as one shared line.
    capacity = Capacity(
        min(intent["lines"], evidence["total"]),
        evidence["other_peak"],
        max(5, intent["reserve"]),
    )
    slots = min(3, max(0, capacity.total - capacity.other_peak - capacity.physical))
    if evidence.get("history_lines") == "independent" and evidence.get("measurement"):
        slots = 3
    if history_roots is not None and not history_roots:
        slots = 0
    liquid = [
        uid
        for uid, q in evidence.get("liquid", {}).items()
        if q.get("type") == "realtime"
        and q.get("evidence")
        and now - 90 * SECOND <= q["observed_ns"] <= now
    ]
    selection = select(
        roots=live_roots,
        specs=specs,
        grants=grants,
        account=account,
        api=api,
        at=now,
        capacity=capacity,
        monitors=monitors,
        active=active,
        liquid=liquid,
        refused=rejected,
    )
    permitted, window, history = _history(
        evidence,
        intent["license"],
        HistoryQueue(catalog),
        selection,
        grants,
        now,
        path.with_name("minutes-v1.sqlite"),
        allowed_roots=history_roots,
        bounds=history_bounds,
    )
    plan = controller.step(
        selection,
        at=now,
        session=session,
        observations=observed,
        grant_ends=ends,
        roots=discovery,
        history=window,
        history_slots=slots,
        intent=intent["generation"],
        max_age=min(90 * SECOND, evidence["expires_ns"] - now),
        disabled=intent.get("disabled", False),
    )
    report = dict(
        asof=now,
        expires=plan["expires"],
        generation=plan["intent"],
        policy=POLICY_ID,
        configured=len(roots),
        resolved=len(verified),
        licensed=len(ends),
        monitors=len(monitors),
        monitoring_evidence=bool(evidence.get("monitoring_evidence")),
        unavailable_monitors=len(
            set(monitors) - (set(selection.monitors) & set(plan["targets"]))
        ),
        review=unresolved,
        counts=plan["counts"],
        allocation=plan["coverage"],
        history_slots=plan["history_slots"],
        constraints=dict(plan["reasons"]),
        depth=selection.depth,
        target_futures_met=plan["counts"]["realtime_futures"] >= 80,
        unresolved_lines=len(rejected),
        gaps=len(plan["gaps"]),
        history=history,
        trade_enabled=False,
        target_names=[selection.eligible[uid].name for uid in selection.desired],
    )
    with closing(catalog.connect()) as db, db:
        db.execute("BEGIN IMMEDIATE")
        generation = fingerprint(plan)
        require(
            db.execute("SELECT generation FROM market_head").fetchone()
            == (generation,),
            "superseded_plan",
        )
        # A finished page exits the registration window. It can still have
        # authorized local evidence. Never issue new requests from this table.
        db.execute("DELETE FROM owner_history")
        if not intent.get("disabled"):
            db.executemany(
                "INSERT INTO owner_history VALUES(?,?,?,?,?,?,?,?)",
                [(generation, *row) for row in permitted],
            )
        db.execute(
            "INSERT OR IGNORE INTO owner_report VALUES(?,?)",
            (generation, canonical(report)),
        )
    return report


def main():
    p = argparse.ArgumentParser(description=__doc__)
    for flag in ("catalog", "intent", "evidence"):
        p.add_argument("--" + flag, type=Path, required=True)
    args = p.parse_args()
    try:
        refresh(
            args.catalog, _input(args.intent), _input(args.evidence), time.time_ns()
        )
    except (OSError, ValueError, TypeError, KeyError, sqlite3.Error):
        raise SystemExit("reference_evidence_pending") from None


if __name__ == "__main__":
    main()
