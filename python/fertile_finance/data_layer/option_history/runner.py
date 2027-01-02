"""Run without HTTP-triggered writes. One private writer, independent read-only clients."""

from collections import Counter
from collections.abc import Callable
from datetime import date, datetime, timedelta
from hashlib import sha256
import json
import os
from time import monotonic_ns, time_ns

from ..history_partitions import sessions
from ..ingest_minutes import NY
from .analysis import merge_audit
from .. import backfill as admission
from .collect import SECOND, attempt, next_job, plan, plan_demands, read_live
from .project import publish
from .restore import reconcile
from .terminal import Terminal
from .nbbo import Read
from .store import (
    check_managed_grants,
    require_space,
    selected_scope,
    StorageLow,
    study_present,
)


def heartbeat(db, cfg, now):
    """Bound the sampling cost. Never publish symbols, prices, grants or file paths."""
    with db:
        allowed, flags = selected_scope(db, cfg)

        def count(source, args=()):
            return db.execute(
                f"SELECT count(*) FROM (SELECT 1 FROM {source} LIMIT 10000)", args
            ).fetchone()[0]

        problem = f"""work INDEXED BY problems WHERE state IN ('blocked','retry')
            AND ({allowed}) AND """
        blocked = count(
            problem + "state='blocked' AND (kind!='ohlc_live' OR attempts>0)", flags
        )
        retrying = count(
            problem + "state='retry' AND reason IS NOT 'unreported'", flags
        )
        due = count(
            "work INDEXED BY due WHERE state IN ('waiting','retry') AND next_ns<=?",
            (now,),
        )
        pending = count("dirty")
        db.execute(
            "INSERT OR REPLACE INTO option_health VALUES(1,?,?,?,?,?,?,?)",
            (os.getpid(), now, cfg.min_free_mb, blocked, retrying, due, pending),
        )


def status(db, start, end, root=None):
    filters = "day BETWEEN ? AND ?"
    params = [str(start), str(end)]
    if root:
        filters += " AND root=?"
        params.append(root)
    jobs = [
        dict(row)
        for row in db.execute(
            f"""SELECT kind,state,reason,count(*) AS jobs,sum(rows) AS records,min(day) AS earliest
        FROM work WHERE {filters} GROUP BY kind,state,reason ORDER BY kind,state,reason""",
            params,
        )
    ]
    recent = db.execute(
        f"SELECT count(*) FROM work WHERE {filters} AND completed_ns>=?",
        (*params, time_ns() - 3600 * SECOND),
    ).fetchone()[0]
    pending = db.execute(
        f"SELECT count(*) FROM dirty WHERE {filters}", params
    ).fetchone()[0]
    result: dict[str, object] = dict(
        work=jobs, completed_last_hour=recent, pending_reports=pending
    )
    if root:
        values = (
            json.loads(row[0])
            for row in db.execute(f"SELECT body FROM checks WHERE {filters}", params)
        )
        result["comparison"] = merge_audit(values)
        result["sessions"] = [
            dict(r)
            for r in db.execute(
                f"""SELECT day,json_extract(body,'$.contracts') AS contracts,
                json_extract(body,'$.live') AS live,json_extract(body,'$.recovered') AS recovered,
                json_extract(body,'$.interruptions') AS interruptions,json_extract(body,'$.released') AS released
                FROM reports WHERE {filters} ORDER BY day""",
                params,
            )
        ]
    return result


def schedule(db, cfg, today, now):
    # Independent planning cursor per coverage choice. Changing focus must not
    # advance the cursor for the former list, or imply it was always followed.
    key = sha256(cfg.scope()).hexdigest()
    old = db.execute(
        "SELECT through_day FROM schedules WHERE identity=?", (key,)
    ).fetchone()
    recent = sessions(today - timedelta(days=15), today)[-2:]
    start = date.fromisoformat(old[0]) if old else recent[0].day
    if start > today:
        raise ValueError("clock reversed")
    through = recent[-1].day
    eff_start, eff_end = cfg.effective_history_window()
    if eff_end:
        through = min(through, date.fromisoformat(eff_end))
    if eff_start:
        start = max(start, date.fromisoformat(eff_start))
    if start > through:
        return []
    plan(db, cfg, min(start, through), through, now)
    with db:
        db.execute("INSERT OR REPLACE INTO schedules VALUES(?,?)", (key, str(through)))
    return [
        x.day
        for x in recent
        if (not eff_start or str(x.day) >= eff_start)
        and (not eff_end or str(x.day) <= eff_end)
    ]


MAX_BACKFILL_PENDING = 50_000
MAX_BACKFILL_SCAN_DAYS = 64
BACKFILL_INTERVAL_NS = 15 * SECOND


def _latest_session_on_or_before(floor: date, cursor: date) -> date | None:
    hi = cursor
    while hi >= floor:
        lo = max(floor, hi - timedelta(days=30))
        days = sessions(lo, hi, allow_empty=True)
        if days:
            return days[-1].day
        hi = lo - timedelta(days=1)
    return None


def backfill_progress(db, cfg, today: date) -> dict[str, object]:
    pending = db.execute(
        """SELECT count(*) FROM (
             SELECT 1 FROM work INDEXED BY old_due
             WHERE state IN ('waiting','retry') AND day<? LIMIT ?
           )""",
        (str(today), MAX_BACKFILL_PENDING + 1),
    ).fetchone()[0]
    eff_start, eff_end = cfg.effective_history_window()
    if not eff_start:
        return {
            "enabled": False,
            "history_start": None,
            "history_end": eff_end,
            "next_day": None,
            "complete": True,
            "pending_historical": pending,
        }
    floor = date.fromisoformat(eff_start)
    ceiling = min(today, date.fromisoformat(eff_end)) if eff_end else today
    key = "before:" + sha256(cfg.scope()).hexdigest()
    old = db.execute(
        "SELECT through_day FROM schedules WHERE identity=?", (key,)
    ).fetchone()
    cursor = min(ceiling, date.fromisoformat(old[0])) if old else ceiling
    next_day = _latest_session_on_or_before(floor, cursor) if cursor >= floor else None
    return {
        "enabled": True,
        "history_start": eff_start,
        "history_end": eff_end,
        "next_day": str(next_day) if next_day is not None else None,
        "complete": next_day is None,
        "pending_historical": pending,
    }


def backfill(db, cfg, today, now, *, batch_days: int = 1):
    """Extend the same work queue backwards. Never enqueue decades in one pass."""
    eff_start, eff_end = cfg.effective_history_window()
    if not eff_start:
        return 0
    if type(batch_days) is not int or batch_days < 1:
        raise ValueError("invalid backfill batch window")
    key = "before:" + sha256(cfg.scope()).hexdigest()
    old = db.execute(
        "SELECT through_day FROM schedules WHERE identity=?", (key,)
    ).fetchone()
    floor = date.fromisoformat(eff_start)
    ceiling = min(today, date.fromisoformat(eff_end)) if eff_end else today
    cursor = min(ceiling, date.fromisoformat(old[0])) if old else ceiling
    if cursor < floor:
        return 0
    if db.execute(
        """SELECT 1 FROM work INDEXED BY old_due WHERE state IN ('waiting','retry')
                         AND day<? LIMIT 1 OFFSET ?""",
        (str(today), MAX_BACKFILL_PENDING),
    ).fetchone():
        return 0
    total = 0
    planned_days = 0
    scanned = 0
    while (
        cursor >= floor
        and planned_days < batch_days
        and scanned < MAX_BACKFILL_SCAN_DAYS
    ):
        through = _latest_session_on_or_before(floor, cursor)
        if through is None:
            with db:
                db.execute(
                    "INSERT OR REPLACE INTO schedules VALUES(?,?)",
                    (key, str(floor - timedelta(days=1))),
                )
            break
        added = plan(db, cfg, through, through, now)
        cursor = through - timedelta(days=1)
        # In a crash before this update, INSERT OR IGNORE will revisit the same day.
        with db:
            db.execute(
                "INSERT OR REPLACE INTO schedules VALUES(?,?)",
                (key, str(cursor)),
            )
        scanned += 1
        if added > 0:
            total += added
            planned_days += 1
    return total


def drain(
    db,
    cfg,
    base,
    stop,
    *,
    limit,
    follow,
    emit,
    quote_demand: Callable[[Terminal], Read | None] | None = None,
):
    signal = admission.signal_path()
    terminal = Terminal(base, cfg, stop)
    turn = 0
    failures = Counter()
    last_plan = None
    active = []
    last_publish = last_live = retry_after = next_heartbeat = next_backfill = 0
    updates = 0
    while not stop.is_set():
        now = time_ns()
        try:
            require_space(base, cfg)
            if follow and monotonic_ns() >= next_heartbeat:
                check_managed_grants()
                if not study_present(base):
                    raise RuntimeError("missing options database")
                heartbeat(db, cfg, now)
                next_heartbeat = monotonic_ns() + 30 * SECOND
            today = datetime.fromtimestamp(now // SECOND, NY).date()
            if follow and today != last_plan:
                active = schedule(db, cfg, today, now)
                last_plan = today
                last_live = 0
            available = admission.reason(signal, "thetadata", now // SECOND) is None
            if (
                available
                and follow
                and cfg.history_start
                and monotonic_ns() >= next_backfill
            ):
                backfill(db, cfg, today, now, batch_days=cfg.backfill_batch_days)
                next_backfill = monotonic_ns() + BACKFILL_INTERVAL_NS
            if follow and monotonic_ns() >= last_live:
                for d in active:
                    for root in cfg.focus:
                        if stop.is_set():
                            break
                        updates += read_live(db, cfg, base, d, root)
                last_live = monotonic_ns() + 10 * SECOND
            if monotonic_ns() >= last_publish:
                publish(db, cfg, 64)
                last_publish = monotonic_ns() + 15 * SECOND
            if not follow and turn >= limit:
                break
            job = None
            if monotonic_ns() >= retry_after:
                dispatch = time_ns()
                available = (
                    admission.reason(signal, "thetadata", dispatch // SECOND) is None
                )
                prioritized = bool(
                    available and signal and plan_demands(db, cfg, base, dispatch)
                )
                job = next_job(
                    db, dispatch, turn, prioritize=prioritized, background=available
                )
                # Only a trusted local worker can supply this callback. Yield to
                # live evidence, requested history and one ordinary backfill slot.
                if (
                    quote_demand is not None
                    and available
                    and (
                        not job
                        or (
                            turn % 5 != 4
                            and job[2] not in ("ohlc_live", "ordered")
                            and not (
                                prioritized
                                and db.execute(
                                    "SELECT 1 FROM theta_interest WHERE day=? AND symbol=? AND kind=? AND expires_ns>? LIMIT 1",
                                    (*job[:3], dispatch),
                                ).fetchone()
                            )
                        )
                    )
                    and not db.execute(
                        "SELECT 1 FROM terminal_pause WHERE id=1 AND until_ns>?",
                        (dispatch,),
                    ).fetchone()
                ):
                    read = quote_demand(terminal)
                    if read is not None:
                        if read.status == "waiting":
                            raise admission.Deferred("busy")
                        turn += 1
                        if read.status not in ("ready", "no_updates"):
                            failures[read.status] += 1
                        if read.status in ("rate_limited", "disconnected"):
                            retry_after = monotonic_ns() + 60 * SECOND
                            with db:
                                db.execute(
                                    """INSERT INTO terminal_pause VALUES(1,?)
                                    ON CONFLICT(id) DO UPDATE SET until_ns=max(until_ns,excluded.until_ns)""",
                                    (time_ns() + 60 * SECOND,),
                                )
                        emit(
                            dict(
                                attempted=turn,
                                quote_status=read.status,
                                failures=dict(failures),
                            )
                        )
                        continue
            if not job:
                if not follow:
                    break
                if (
                    available
                    and cfg.history_start
                    and monotonic_ns() >= retry_after
                    and backfill(
                        db, cfg, today, now, batch_days=cfg.backfill_batch_days
                    )
                ):
                    next_backfill = monotonic_ns() + BACKFILL_INTERVAL_NS
                    continue
                if publish(db, cfg, 64):
                    continue
                if stop.wait(2):
                    break
                continue
            if (
                (job[1] in cfg.focus or cfg.all_details)
                and job[2] in ("strict", "inclusive", "ordered")
                and (job[3] == cfg.start_minute * 60000 or job[2] == "ordered")
            ):
                updates += reconcile(
                    db, cfg, base, date.fromisoformat(job[0]), job[1], stop
                )
            try:
                outcome = attempt(db, cfg, terminal, job, today)
            except InterruptedError:
                if not stop.is_set():
                    raise
                break
            turn += 1
            if outcome not in ("ok", "split"):
                failures[outcome] += 1
                if outcome in ("throttled", "terminal"):
                    retry_after = monotonic_ns() + 60 * SECOND
            if follow and (
                turn % limit == 0 or outcome not in ("ok", "unreported", "split")
            ):
                emit(dict(attempted=turn, live_added=updates, failures=dict(failures)))
        except admission.Deferred as exc:
            if not follow:
                break
            emit(dict(state="waiting", reason=str(exc), attempted=turn))
            stop.wait(1)
        except StorageLow:
            if not follow:
                raise
            emit(dict(state="storage_low", attempted=turn))
            stop.wait(60)
    while not stop.is_set() and publish(db, cfg):
        pass
    if not follow and stop.is_set():
        failures["interrupted"] += 1
    return dict(attempted=turn, live_added=updates, failures=dict(failures))
