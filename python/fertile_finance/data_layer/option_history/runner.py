"""Run without HTTP-triggered writes. One private writer, independent read-only clients."""

from collections import Counter
from datetime import date, datetime, timedelta
from hashlib import sha256
import json
import os
from time import monotonic_ns, time_ns

from ..history_partitions import sessions
from ..ingest_minutes import NY
from .analysis import merge_audit
from .collect import SECOND, attempt, next_job, plan, read_live
from .project import publish
from .restore import reconcile
from .terminal import Terminal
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
    if cfg.history_start:
        start = max(start, date.fromisoformat(cfg.history_start))
        if start > through:
            return []
    plan(db, cfg, min(start, through), through, now)
    with db:
        db.execute("INSERT OR REPLACE INTO schedules VALUES(?,?)", (key, str(through)))
    return [
        x.day
        for x in recent
        if not cfg.history_start or str(x.day) >= cfg.history_start
    ]


def backfill(db, cfg, today, now):
    """Extend the same work queue backwards. Never enqueue decades in one pass."""
    if not cfg.history_start:
        return 0
    key = "before:" + sha256(cfg.scope()).hexdigest()
    old = db.execute(
        "SELECT through_day FROM schedules WHERE identity=?", (key,)
    ).fetchone()
    floor = date.fromisoformat(cfg.history_start)
    end = date.fromisoformat(old[0]) if old else today
    if end < floor:
        return 0
    if db.execute(
        """SELECT 1 FROM work INDEXED BY due WHERE state IN ('waiting','retry')
                         AND next_ns<=? AND day<? LIMIT 1 OFFSET 50000""",
        (now, str(today)),
    ).fetchone():
        return 0
    days = sessions(max(floor, end - timedelta(days=14)), end, allow_empty=True)
    through = days[-1].day if days else floor
    count = plan(db, cfg, through, through, now) if days else 0
    # In a crash before this update, INSERT OR IGNORE will revisit the same day.
    with db:
        db.execute(
            "INSERT OR REPLACE INTO schedules VALUES(?,?)",
            (key, str(through - timedelta(days=1))),
        )
    return count


def drain(db, cfg, base, stop, *, limit, follow, emit):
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
            if follow and cfg.history_start and monotonic_ns() >= next_backfill:
                backfill(db, cfg, today, now)
                next_backfill = monotonic_ns() + 60 * SECOND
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
            job = (
                next_job(db, time_ns(), turn) if monotonic_ns() >= retry_after else None
            )
            if not job:
                if not follow:
                    break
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
