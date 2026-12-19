"""Read the staging ledger without contacting a provider or exposing a raw feed."""

from datetime import date, datetime
import json
from pathlib import Path
from time import time_ns

from .history_partitions import MINUTE, sessions
from .ingest_minutes import MINUTES, OPTIONS, NY, ledger, seed_checked
from .ingest_snapshots import NAME as DAILY, daily_coverage
from .ingest_universe import SYMBOL


def coverage(base: Path, start: date, end: date, *, symbol: str | None = None) -> dict:
    if (end - start).days not in range(367):
        raise ValueError("invalid date window")
    result: dict = {}
    params = (str(start), str(end))
    if (base / MINUTES).exists():
        with ledger(base, MINUTES) as db:
            now = time_ns()
            local = datetime.fromtimestamp(now // 1_000_000_000, NY)
            closed = max(
                0, local.hour * 60 + local.minute - 570 - int(local.second < 2)
            )
            head = db.execute("""SELECT through_day,planned_through,roster_date,pause_until,imported_ns,digest,roster_digest,
                  (SELECT count(*) FROM listings WHERE until_day IS NULL) members FROM handoff WHERE id=1""").fetchone()
            window = {}
            for row in db.execute(
                """SELECT day,source,count(*) AS symbols,
                 sum(state='complete') AS complete, sum(actual) AS bars,sum(expected-actual) AS missing_minutes,
                 sum(max(0,case when day<? then expected when day=? then min(?,expected) else 0 end-actual)) AS missing_closed_minutes,
                 sum(state='blocked') AS blocked, sum(state='running') AS running,
                 sum(state='retry') AS retry,sum(state='waiting') AS waiting,
                 sum(state='sparse') AS seed_sparse,sum(tries) AS requests,sum(archive IS NOT NULL) AS archived
                 FROM jobs WHERE day BETWEEN ? AND ? GROUP BY day,source ORDER BY day""",
                (str(local.date()), str(local.date()), closed, *params),
            ):
                window[row["day"]] = {**dict(row), "causes": {}}
            for row in db.execute(
                """SELECT day,cause,count(*) FROM jobs WHERE day BETWEEN ? AND ?
                   AND cause IS NOT NULL GROUP BY day,cause""",
                params,
            ):
                window[row[0]]["causes"][row[1]] = row[2]
            result["minutes"] = {
                **dict(head),
                "seed_validation_required": not seed_checked(db),
                "seed": json.loads(
                    db.execute("SELECT seed_stats FROM handoff WHERE id=1").fetchone()[
                        0
                    ]
                ),
                "completed_last_hour": db.execute(
                    "SELECT count(*) FROM jobs WHERE source='ibkr' AND state='complete' AND updated_ns BETWEEN ? AND ?",
                    (now - 3600 * 10**9, now),
                ).fetchone()[0],
                "oldest_pending": db.execute(
                    "SELECT min(day) FROM jobs WHERE due_ms IS NOT NULL"
                ).fetchone()[0],
                "days": list(window.values()),
            }
            if symbol is not None:
                if not SYMBOL.fullmatch(symbol):
                    raise ValueError("invalid listing identifier")
                result["minutes"]["listing"] = [
                    dict(r)
                    for r in db.execute(
                        """SELECT day,symbol,venue,asset,source,expected,actual,state,cause,tries,closed_tries,due_ms,
                      archive IS NOT NULL AS archived FROM jobs WHERE day BETWEEN ? AND ? AND symbol=? ORDER BY day""",
                        (*params, symbol),
                    )
                ]
    if (base / OPTIONS).exists():
        with ledger(base, OPTIONS) as db:
            result["options"] = [
                dict(row)
                for row in db.execute(
                    """SELECT d.*,count(s.symbol) symbols,coalesce(sum(trades),0) trades,
                  coalesce(sum(unpaired),0) unpaired,coalesce(sum(corrections),0) corrections,
                  min(first_ms) first_ms,max(last_ms) last_ms, sum(archive IS NOT NULL) archived
                  FROM tape_days d LEFT JOIN tape_series s USING(day) WHERE d.day BETWEEN ? AND ?
                  GROUP BY d.day ORDER BY d.day""",
                    params,
                )
            ]
    if (base / DAILY).exists():
        result["option_days"] = daily_coverage(base, start, end)
    if not result:
        raise ValueError("no local ingestion ledger")
    return result


def retry_blocked(base: Path, day: date, reason: str) -> dict:
    with ledger(base, MINUTES, write=True) as db, db:
        now = time_ns() // 1_000_000
        changed = db.execute(
            """UPDATE jobs SET state='retry',cause=CASE WHEN cause='calendar' THEN 'calendar_reviewed' ELSE 'reviewed' END,
            actual=CASE WHEN cause='damaged' THEN 0 ELSE actual END,
            bars=CASE WHEN cause='damaged' THEN NULL ELSE bars END,
            updated_ns=CASE WHEN cause='damaged' THEN NULL ELSE updated_ns END,
            due_ms=?
            WHERE day=? AND source='ibkr' AND state='blocked' AND cause=?""",
            (now, str(day), reason),
        ).rowcount
        if reason == "calendar" and not changed:
            # A mistaken full-day closure advanced the watermark without
            # creating any rows. Recover only this reviewed XNYS session.
            allowed = db.execute(
                """SELECT 1 FROM handoff WHERE through_day<? AND planned_through>=?
                AND NOT EXISTS(SELECT 1 FROM jobs WHERE day=?)""",
                (str(day),) * 3,
            ).fetchone()
            if allowed and (daily := sessions(day, day, allow_empty=True)):
                session = daily[0]
                changed = db.execute(
                    """INSERT INTO jobs(day,symbol,venue,asset,con_id,source,expected,state,due_ms)
                    SELECT ?1,symbol,venue,asset,con_id,'ibkr',?2,'waiting',?3 FROM listings
                    WHERE since<=?1 AND (until_day IS NULL OR until_day>=?1)""",
                    (
                        str(day),
                        (session.closes - session.opens) // MINUTE,
                        max(now, (session.opens + MINUTE) // 1_000_000 + 3000),
                    ),
                ).rowcount
    return {"requeued": changed}
