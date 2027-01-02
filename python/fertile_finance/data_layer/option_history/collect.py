"""Idempotent, independently scheduled history; live tape remains the source of real-time evidence."""

from __future__ import annotations
from datetime import date, datetime
from collections import Counter
import csv
import http.client
import json
from itertools import groupby
import sqlite3
from time import time_ns

from ..ingest_archive import classify_session_gap
from ..ingest_continuity import hydrate
from ..ingest_minutes import NY, OPTIONS, ledger
from ..ingest_snapshots import RequestError
from . import demands
from ..option_terms import observe
from .analysis import dirty, rebuild
from . import bars
from .rows import (
    EmptyTrade,
    at,
    count,
    dump,
    greek,
    historical,
    identity,
    key as trade_key,
    live,
)
from .store import (
    ALIASES,
    DAY,
    MS,
    VARIANTS,
    check_managed_grants,
    following,
    midnight,
    root_name,
    sessions,
    verify_tape,
    require_space,
    writable,
)
from .terminal import request

plan_demands = demands.plan
SECOND = 1_000_000_000
JOB = "day=? AND root=? AND kind=? AND lo=? AND hi=?"


def classify_work_gap(state: str, reason: str | None = None) -> str:
    return classify_session_gap(state, reason, is_option=True)


def enqueue(db, day, root, kind, lo=0, hi=DAY, due=0):
    db.execute(
        """INSERT OR IGNORE INTO work(day,root,kind,lo,hi,next_ns) VALUES(?,?,?,?,?,?)""",
        (str(day), root, kind, lo, hi, due),
    )


def settle_bars(db, cfg, day, root):
    start, end = cfg.bounds(day, root)
    enqueue(
        db, day, root, "ohlc", start, end - 1, midnight(day) + (end - 1 + bars.LAG) * MS
    )


def plan_root(db, cfg, day, root, now, *, focus=True, daily_only=False):
    day_start = midnight(day)

    def after(ms):
        return day_start + ms * MS

    if cfg.allows_day("oi", day):
        enqueue(db, day, root, "oi", due=after(405 * 60000))
    if cfg.daily_greeks and cfg.allows_day("eod", day):
        enqueue(db, day, root, "eod", due=after(1040 * 60000))
    if daily_only:
        return
    start, end = cfg.bounds(day, root)
    if cfg.ohlc == "all" or (focus and cfg.ohlc == "focus"):
        if cfg.allows_day("ohlc", day):
            settle_bars(db, cfg, day, root)
        if focus and root in cfg.intraday_ohlc and now < after(end - 1 + bars.LAG):
            for lo in range(start, end - 1, bars.MINUTE):
                hi = lo + bars.MINUTE
                if now < after(hi + bars.LAG):
                    enqueue(db, day, root, "ohlc_live", lo, hi, after(hi) + 3 * SECOND)
    allow_tq = cfg.trade_quotes and cfg.allows_day("strict", day)
    allow_min = cfg.minutes and cfg.allows_day("minute", day)
    if not (focus or cfg.all_details) or not (allow_tq or allow_min):
        return
    next_day = day_start + DAY * MS
    step = cfg.slice_minutes * 60000
    # Clip early closes. Include the exact close tick in the final partition.
    for lo in range(start, end - 1, step):
        hi = min(lo + step, end)
        if hi == end - 1:
            hi = end
        if allow_tq:
            if now < next_day:
                enqueue(db, day, root, "ordered", lo, hi, after(hi) + 60 * SECOND)
            for variant in ("strict", "inclusive"):
                enqueue(db, day, root, variant, lo, hi, next_day + 90 * 60 * SECOND)
        if allow_min:
            enqueue(db, day, root, "minute", lo, hi, after(hi) + 60 * SECOND)


def plan(db, cfg, start, end, now, *, daily_only=False):
    eff_start, eff_end = cfg.effective_history_window()
    if eff_start and str(start) < eff_start:
        raise ValueError("session precedes subscription history")
    if end > datetime.fromtimestamp(now // SECOND, NY).date():
        raise ValueError("future session")
    writable(db, cfg)
    before = db.total_changes
    pending = db.execute("SELECT COUNT(*) FROM dirty").fetchone()[0]
    with db:
        for s in sessions(start, end):
            writable(db, cfg)
            if cfg.all_roots and cfg.allows_day("quotes", s.day):
                for kind in ("quotes", "trades"):
                    enqueue(db, s.day, "*", kind, due=s.closes + 3600 * SECOND)
                if (cfg.ohlc == "all" or cfg.all_details) and not daily_only:
                    if cfg.allows_day("ohlc", s.day) or cfg.all_details:
                        before += db.execute(
                            "INSERT OR IGNORE INTO ohlc_discovery VALUES(?)",
                            (str(s.day),),
                        ).rowcount
                    # Reuse an already fetched daily directory on upgrade.
                    for (symbol,) in db.execute(
                        "SELECT root FROM work WHERE day=? AND kind='oi'", (str(s.day),)
                    ).fetchall():
                        if cfg.all_details:
                            plan_root(db, cfg, s.day, symbol, now, focus=False)
                        elif cfg.allows_day("ohlc", s.day):
                            settle_bars(db, cfg, s.day, symbol)
                if cfg.daily_greeks and cfg.allows_day("eod", s.day):
                    # Reuse a completed directory when the EOD tier is added.
                    db.execute(
                        """INSERT OR IGNORE INTO work(day,root,kind,lo,hi,next_ns)
                        SELECT day,root,'eod',0,?,? FROM work WHERE day=? AND kind='oi'""",
                        (DAY, midnight(s.day) + 1040 * 60000 * MS, str(s.day)),
                    )
            if eff_end is not None and str(s.day) > eff_end:
                continue
            for root in cfg.focus:
                plan_root(db, cfg, s.day, root, now, daily_only=daily_only)
    return (
        db.total_changes
        - before
        - (db.execute("SELECT COUNT(*) FROM dirty").fetchone()[0] - pending)
    )


def since_listing(db, cfg, terminal, through, now):
    # Union dates by expiry, then ask the bulk per-root endpoints just once per day.
    # Last night's directory can omit a new listing. The live scheduler adds today.
    eff_start, eff_end = cfg.effective_history_window()
    upper = min(through, date.fromisoformat(eff_end)) if eff_end else through
    total = 0
    for root in cfg.focus:
        with terminal.rows("list/expirations", {"symbol": root}) as (items, _):
            expiries = set()
            for item in items:
                if item["symbol"] != root:
                    raise ValueError("wrong expiry root")
                exp = date.fromisoformat(item["expiration"])
                if exp >= through:
                    expiries.add(exp)
        days: set[date] = set()
        for exp in sorted(expiries):
            params = {"symbol": root, "expiration": exp.strftime("%Y%m%d")}
            with terminal.rows("list/dates/trade", params) as (items, _):
                days.update(date.fromisoformat(x["date"]) for x in items)
        for d in sorted(days):
            if d <= upper and (not eff_start or str(d) >= eff_start):
                writable(db, cfg)
                with db:
                    plan_root(db, cfg, d, root, now)
                total += 1
    return total


def insert_sql(kind):
    if kind not in VARIANTS:
        raise ValueError("unknown pairing")
    return f"""INSERT INTO pairs(day,root,ms,expiry,strike,right,seq,exchange,condition,{kind})
        VALUES(?,?,?,?,?,?,?,?,?,?) ON CONFLICT(day,root,ms,expiry,strike,right,seq,exchange,condition)
        DO UPDATE SET {kind}=excluded.{kind} WHERE pairs.{kind} IS NULL"""


def import_rows(db, cfg, job, items, ns):
    day, root, kind, lo, hi = job
    d = date.fromisoformat(day)
    n = 0
    if kind in bars.KINDS:
        return bars.import_bars(db, job, items, ns)
    if kind == "chain":
        for item in items:
            # The daily directory is a list of quoted contracts, not a quote stream.
            values = identity(item, root, d)
            db.execute(
                "INSERT INTO quoted_contracts VALUES(?,?,?,?,?,?)",
                (day, root, *values, ns),
            )
            n += 1
    elif kind in ("trades", "quotes"):
        roots = set()
        for x in items:
            roots.add(root_name(x["symbol"]))
            n += 1
        daily = not db.execute(
            "SELECT 1 FROM ohlc_discovery WHERE day=?", (day,)
        ).fetchone()
        for symbol in sorted(roots):
            plan_root(db, cfg, d, symbol, ns, focus=False, daily_only=daily)
    elif kind in ("oi", "minute", "eod"):
        for r in items:
            if kind == "oi":
                vals = identity(r, root, d)
                published = at(r["timestamp"], d)
                db.execute(
                    """INSERT INTO contracts(day,root,expiry,strike,right,oi,publication_ms,oi_ns)
                    VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(day,root,expiry,strike,right) DO UPDATE SET
                    oi=excluded.oi,publication_ms=excluded.publication_ms,oi_ns=excluded.oi_ns
                    WHERE contracts.oi IS NULL""",
                    (
                        day,
                        root,
                        *vals,
                        count(r["open_interest"]),
                        published,
                        max(ns, midnight(d) + published * MS),
                    ),
                )
                if db.execute("SELECT changes()").fetchone()[0] != 1:
                    raise ValueError("duplicate OI")
            else:
                vals, ms, data = greek(r, d, root, kind, lo, hi, ns)
                body = dump(data)
                if kind == "minute":
                    db.execute(
                        "INSERT INTO greeks VALUES(?,?,?,?,?,?,?)",
                        (day, root, *vals, ms, body),
                    )
                    db.execute(
                        """INSERT INTO contracts(day,root,expiry,strike,right,latest)
                        VALUES(?,?,?,?,?,?) ON CONFLICT(day,root,expiry,strike,right)
                        DO UPDATE SET latest=excluded.latest
                        WHERE contracts.latest IS NULL OR json_extract(contracts.latest,'$.ms')<?""",
                        (day, root, *vals, body, ms),
                    )
                else:
                    db.execute(
                        """INSERT INTO contracts(day,root,expiry,strike,right,eod)
                        VALUES(?,?,?,?,?,?) ON CONFLICT(day,root,expiry,strike,right) DO UPDATE SET
                        eod=excluded.eod WHERE contracts.eod IS NULL""",
                        (day, root, *vals, body),
                    )
                    if db.execute("SELECT changes()").fetchone()[0] != 1:
                        raise ValueError("duplicate end-of-day")
            observe(db, day, root, vals, kind, ns)
            n += 1
        dirty(db, day, root)
        if kind == "oi":
            # A late prior publication changes the next day's intersection.
            nxt = str(following(d))
            if db.execute(
                "SELECT 1 FROM reports WHERE day=? AND root=?", (nxt, root)
            ).fetchone():
                dirty(db, nxt, root)
    else:
        sql = insert_sql(kind)
        for row in items:
            try:
                key, body = historical(row, d, root, kind, lo, hi, ns)
                observe(db, day, root, key[1:4], kind, ns)
            except EmptyTrade:
                # Keep a reject per source and trade across retries/splits.
                # Malformed identities and unrelated errors still roll back.
                key = trade_key(
                    at(row["trade_timestamp"], d), identity(row, root, d), row
                )
                db.execute(
                    "INSERT OR IGNORE INTO rejected_history VALUES(?,?,?,?,?,?,?,?,?,?)",
                    (day, root, kind, *key),
                )
                dirty(db, day, root)
                continue
            result = db.execute(sql, (day, root, *key, dump(body)))
            if result.rowcount != 1:
                existing = db.execute(
                    f"""SELECT {kind} FROM pairs WHERE day=? AND root=? AND ms=? AND expiry=?
                  AND strike=? AND right=? AND seq=? AND exchange=? AND condition=?""",
                    (day, root, *key),
                ).fetchone()[0]
                # Preserve first availability when a late print prompts a second pass.
                old = json.loads(existing)
                if old != {**body, "available_ns": old["available_ns"]}:
                    raise ValueError("duplicate trade conflict")
                continue
            n += 1
        if n:
            rebuild(db, cfg, day, root, lo, hi)
    return n


def attempt(db, cfg, terminal, job, today):
    """Writer lock is held for the process. A crash before COMMIT leaves the job due."""
    kind = job[2]
    hydrate(db, cfg, job[0], job[1])
    try:
        path, params = request(job, today)
        require_space(terminal.base, cfg)
        rows = terminal.rows
        if kind in ("ordered", "ohlc_live") and job[0] == str(today):
            rows = getattr(terminal, "live_rows", rows)
        with rows(path, params) as (items, ns), db:
            if (
                kind == "ordered"
                and datetime.fromtimestamp(ns // SECOND, NY).date() != today
            ):
                raise ValueError("day rolled while reading ordered pairs")
            responses = 0

            def counted():
                nonlocal responses
                for item in items:
                    if responses % 16384 == 0:
                        require_space(terminal.base, cfg)
                    responses += 1
                    yield item

            n = import_rows(db, cfg, job, counted(), ns)
            partial = False
            if kind in VARIANTS and responses:
                n = db.execute(
                    f"""SELECT count(*) FROM pairs WHERE day=? AND root=? AND ms>=?
                    AND ms<? AND {kind} IS NOT NULL""",
                    (job[0], job[1], job[3], job[4]),
                ).fetchone()[0]
                # Preserve any usable rows, then recheck a partial first
                # response once. Explicitly reopening on a late print is
                # itself a recheck and must not trigger an unbounded loop.
                if kind == "ordered" and n:
                    partial = bool(
                        db.execute(
                            f"""SELECT 1 FROM work WHERE {JOB} AND completed_ns IS NULL
                            AND EXISTS(SELECT 1 FROM pairs WHERE day=work.day AND root=work.root
                            AND ms>=work.lo AND ms<work.hi AND live IS NOT NULL AND ordered IS NULL)""",
                            job,
                        ).fetchone()
                    )
            if kind == "ohlc":
                # One automatic second pass when the post-close response omitted
                # an actual print observed intraday. Never erase the preliminary row.
                partial = (
                    db.execute(
                        f"""SELECT 1 FROM work WHERE {JOB} AND completed_ns IS NULL
                    AND EXISTS(SELECT 1 FROM option_bars WHERE day=work.day AND root=work.root
                        AND provisional=1 AND volume>0 AND minute>=work.lo/60000 AND minute<work.hi/60000)""",
                        job,
                    ).fetchone()
                    is not None
                )
            # Empty snapshots are not evidence for zero open interest. Allow
            # time for the provider's initial morning publication and late batches.
            if (
                not n
                and kind != "ohlc_live"
                and not partial
                and (not responses or kind not in VARIANTS)
                and job[0] == str(today)
                and (
                    kind in ("oi", "eod", "quotes", "trades", "chain")
                    or ns < midnight(today) + job[4] * MS + 15 * 60 * SECOND
                    or (
                        kind != "ohlc"
                        and db.execute(
                            "SELECT 1 FROM pairs WHERE day=? AND root=? AND ms>=? AND ms<? AND live IS NOT NULL LIMIT 1",
                            (job[0], job[1], job[3], job[4]),
                        ).fetchone()
                    )
                )
            ):
                raise RequestError(472)
            if partial:
                db.execute(
                    f"""UPDATE work SET state='waiting',rows=?,completed_ns=?,attempts=attempts+1,
                    next_ns=?,reason='partial' WHERE {JOB}""",
                    (n, ns, ns + 60 * SECOND, *job),
                )
            else:
                db.execute(
                    f"UPDATE work SET state=?,rows=?,completed_ns=?,attempts=attempts+1,reason=NULL WHERE {JOB}",
                    ("done" if n else "empty", n, ns, *job),
                )
            if job[1] != "*" and kind not in bars.KINDS and kind != "chain":
                dirty(db, job[0], job[1])
            check_managed_grants()
        return "ok"
    except InterruptedError:
        raise
    except (
        http.client.HTTPException,
        ValueError,
        KeyError,
        ArithmeticError,
        OSError,
        csv.Error,
        sqlite3.IntegrityError,
    ) as err:
        check_managed_grants()
        code = err.status if isinstance(err, RequestError) else None
        reason = (
            "denied"
            if code in (401, 402, 403, 471)
            else "parameters"
            if code in (400, 404, 473, 476)
            else "oversized"
            if code == 570
            else "throttled"
            if code == 429
            else "unreported"
            if code == 472
            else "terminal"
            if isinstance(err, (OSError, http.client.HTTPException, RequestError))
            else "invalid"
        )
        if reason == "oversized" and kind in (
            "strict",
            "inclusive",
            "ordered",
            "minute",
            "ohlc",
        ):
            day, root, _, lo, hi = job
            half = (hi - lo) // 120000
            if half:
                pivot = lo + half * 60000
                with db:
                    db.execute(
                        f"UPDATE work SET state='split',reason=?,attempts=attempts+1 WHERE {JOB}",
                        (reason, *job),
                    )
                    enqueue(db, day, root, kind, lo, pivot)
                    enqueue(db, day, root, kind, pivot, hi)
                return "split"
        state = (
            "blocked" if reason in ("denied", "parameters", "oversized") else "retry"
        )
        attempts = db.execute(f"SELECT attempts FROM work WHERE {JOB}", job).fetchone()[
            0
        ]
        due = time_ns() + min(21600, 60 * 2 ** min(9, attempts)) * SECOND
        with db:
            db.execute(
                f"UPDATE work SET state=?,reason=?,next_ns=?,attempts=attempts+1 WHERE {JOB}",
                (state, reason, due, *job),
            )
            if reason in ("throttled", "terminal"):
                db.execute(
                    """INSERT INTO terminal_pause VALUES(1,?)
                    ON CONFLICT(id) DO UPDATE SET until_ns=max(until_ns,excluded.until_ns)""",
                    (time_ns() + 60 * SECOND,),
                )
            if kind == "ohlc_live" and reason == "denied":
                db.execute(
                    """UPDATE work SET state='blocked',reason=? WHERE day=? AND root=?
                    AND kind='ohlc_live' AND state IN ('waiting','retry')""",
                    (reason, job[0], job[1]),
                )
            if job[1] != "*" and kind not in bars.KINDS and kind != "chain":
                dirty(db, job[0], job[1])
        return reason


def next_job(db, now, turn, *, prioritize=False, background=True):
    if db.execute(
        "SELECT 1 FROM terminal_pause WHERE id=1 AND until_ns>?", (now,)
    ).fetchone():
        return None
    local = datetime.fromtimestamp(now // SECOND, NY)
    today = local.date()
    elapsed = ((local.hour * 60 + local.minute) * 60 + local.second) * 1000
    with db:
        # Do not chase a live backlog forever. The independent close batch
        # also covers restarts, skipped minutes and busy intraday periods.
        db.execute(
            """UPDATE work INDEXED BY bars_due SET state='expired',reason='rolled'
            WHERE kind='ohlc_live' AND state IN ('waiting','retry') AND (day,hi)<=(?,?)""",
            (str(today), elapsed - bars.LAG),
        )
        db.execute(
            """UPDATE work INDEXED BY problems SET state='expired',reason='rolled'
            WHERE state IN ('blocked','retry') AND state='blocked' AND kind='ohlc_live'
            AND (day,hi)<=(?,?)""",
            (str(today), elapsed - bars.LAG),
        )
        db.execute(
            """UPDATE work INDEXED BY overdue SET state='expired',reason='rolled' WHERE kind='ordered' AND day<?
                    AND state IN ('waiting','retry')""",
            (str(today),),
        )
    # Keep a slot for deeper initialization when current-day work is busy.
    if not db.execute(
        "SELECT 1 FROM work INDEXED BY due WHERE state IN ('waiting','retry') AND next_ns<=? LIMIT 1",
        (now,),
    ).fetchone():
        return None
    # At capacity, serve the least recently covered root first, choosing its
    # latest closed minute. No fixed alphabetical prefix gets all the slots.
    hot = db.execute(
        """SELECT ?1,hot.root,'ohlc_live',hot.last-60000,hot.last
        FROM (SELECT root,max(hi) AS last FROM work INDEXED BY bars_due
        WHERE kind='ohlc_live' AND state IN ('waiting','retry')
        AND day=?1 AND hi<=?2 AND next_ns<=?3 GROUP BY root) hot
        ORDER BY (SELECT hi FROM work INDEXED BY bars_served WHERE day=?1
        AND root=hot.root AND kind='ohlc_live' AND attempts>0
        ORDER BY hi DESC LIMIT 1),hot.last DESC,hot.root LIMIT 1""",
        (str(today), elapsed - 3000, now),
    ).fetchone()
    if hot and (
        not background
        or turn % 5 < 3
        or not db.execute(
            """SELECT 1 FROM work INDEXED BY due WHERE state IN ('waiting','retry')
        AND next_ns<=? AND kind!='ohlc_live' LIMIT 1""",
            (now,),
        ).fetchone()
    ):
        return tuple(hot)
    demand = None
    if prioritize and background and turn % 5 != 4:
        # A split parent is never fetched twice. Its still-due children
        # inherit exactly the same priority and retain their own backoff.
        demand = db.execute(
            """SELECT w.day,w.root,w.kind,w.lo,w.hi
            FROM theta_interest d CROSS JOIN work w
              ON w.day=d.day AND w.root=d.symbol AND w.kind=d.kind
            WHERE w.state IN ('waiting','retry') AND w.next_ns<=? AND w.day<=? AND d.expires_ns>?
            ORDER BY d.priority DESC,d.created_ms,w.next_ns,w.day,w.root,w.lo,w.hi LIMIT 1""",
            (now, str(today), now),
        ).fetchone()
    if demand or not background:
        # Keep today's non-replayable ordered evidence ahead of any
        # replayable historical demand, including during load shedding.
        ordered = db.execute(
            """SELECT day,root,kind,lo,hi FROM work
            WHERE day=? AND kind='ordered' AND state IN ('waiting','retry') AND next_ns<=?
            ORDER BY next_ns,root,lo,hi LIMIT 1""",
            (str(today), now),
        ).fetchone()
        selected = ordered or demand
        return tuple(selected) if selected else None
    index = "old_due" if turn % 5 == 4 else "new_due"
    order = (
        "day ASC, next_ns"
        if turn % 5 == 4
        else "day DESC, CASE WHEN kind='ordered' THEN 0 WHEN kind='oi' THEN 1 ELSE 2 END, next_ns DESC"
    )
    row = db.execute(
        f"""SELECT day,root,kind,lo,hi FROM work INDEXED BY {index} WHERE state IN ('waiting','retry')
        AND next_ns<=? AND kind!='ohlc_live'
        ORDER BY {order},root,lo,kind,hi LIMIT 1""",
        (now,),
    ).fetchone()
    return tuple(row) if row else None


def _pages(tape, day, root, lo, hi):
    """Bound each read transaction; no long-lived WAL reader while projecting."""
    symbol = ALIASES.get(root, root)
    last = (lo - 1, "", 0, 0, 0)
    while True:
        page = tape.execute(
            """SELECT * FROM prints WHERE day=? AND symbol=?
            AND (ms,contract,seq,exchange,condition)>(?,?,?,?,?) AND ms<?
            AND contract GLOB ? ORDER BY ms,contract,seq,exchange,condition LIMIT 2048""",
            (day, symbol, *last, hi, root + ":*"),
        ).fetchall()
        yield from page
        if len(page) < 2048:
            break
        last = tuple(
            page[-1][k] for k in ("ms", "contract", "seq", "exchange", "condition")
        )


def tape_coverage(tape, day, root, symbol):
    capture = tape.execute(
        """SELECT t.interruptions,t.invalid,s.trades,s.archive,
         (t.sealed=1 AND t.connections=0 AND t.interruptions=0 AND t.last_ns IS NULL) AS unknown,
         (t.active OR EXISTS(SELECT 1 FROM tape_intervals i WHERE i.day=t.day AND i.reason IS NULL)) AS open
         FROM tape_days t
         LEFT JOIN tape_series s ON s.day=t.day AND s.symbol=? WHERE t.day=?""",
        (symbol, day),
    ).fetchone()
    if not capture:
        return None, 0, 0
    conflict = tape.execute(
        """SELECT count(*) FROM print_conflicts
            WHERE day=? AND symbol=? AND contract GLOB ?""",
        (day, symbol, root + ":*"),
    ).fetchone()[0]
    released = int(
        bool(capture["archive"])
        and not tape.execute(
            "SELECT 1 FROM prints WHERE day=? AND symbol=? LIMIT 1", (day, symbol)
        ).fetchone()
    )
    return capture, conflict, released


def record_stream(db, day, root, capture, conflict, released):
    if capture["unknown"]:
        # A receipt from a pre-index machine proves a trade, never a gap-free
        # websocket connection. Keep the interruption count unknown.
        return
    # Stream-wide invalid messages cannot be attributed to an option root.
    # Keep them separate from per-root rejected rows and source conflicts.
    metadata = (
        capture["interruptions"],
        conflict,
        released,
        capture["invalid"],
        capture["open"],
    )
    existing = db.execute(
        """SELECT interruptions,conflicts,released,invalid,open FROM source_days
        LEFT JOIN stream_status USING(day,root) WHERE day=? AND root=?""",
        (day, root),
    ).fetchone()
    if not existing or tuple(existing) != metadata:
        db.execute(
            "INSERT OR REPLACE INTO source_days VALUES(?,?,?,?,?)",
            (day, root, *metadata[:3]),
        )
        db.execute(
            "INSERT OR REPLACE INTO stream_status VALUES(?,?,?,?)",
            (day, root, *metadata[3:]),
        )
        dirty(db, day, root)


def read_live(db, cfg, base, d, root, *, force=False, now=None):
    if not (base / OPTIONS).exists():
        return 0
    require_space(base, cfg)
    day = str(d)
    hydrate(db, cfg, day, root)
    symbol = ALIASES.get(root, root)
    lo, hi = cfg.bounds(d, root)
    count_new = 0
    now = time_ns() if now is None else now
    current = d == datetime.fromtimestamp(now // SECOND, NY).date()
    with ledger(base, OPTIONS) as tape:
        verify_tape(tape, cfg)
        capture, conflict, released = tape_coverage(tape, day, root, symbol)
        if not capture:
            return 0
        pinned = db.execute(
            "SELECT partition_key,digest FROM restored WHERE day=? AND root=?",
            (day, root),
        ).fetchone()
        if pinned:
            if not capture["archive"]:
                # Connection counts from a different machine/session cannot
                # stand in for those of the original archived source.
                return 0
            if capture["archive"] != f"{pinned[0]}:{pinned[1]}":
                raise ValueError("changed local tape revision")
        with db:
            record_stream(db, day, root, capture, conflict, released)
        if released or not capture["trades"]:
            return 0
        known = dict(
            db.execute(
                "SELECT minute,revision FROM revisions WHERE day=? AND root=?",
                (day, root),
            )
        )
        has_hints = tape.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='tape_minutes'"
        ).fetchone()
        hints = (
            dict(
                tape.execute(
                    "SELECT minute,revision FROM tape_minutes WHERE day=? AND root=?",
                    (day, root),
                )
            )
            if has_hints
            else {}
        )
        scanned = db.execute(
            "SELECT 1 FROM scanned WHERE day=? AND root=?", (day, root)
        ).fetchone()
        if not hints or not scanned or force:
            # Pre-upgrade evidence has no hints, or an earlier release left a
            # partially indexed day. Scan the requested root only on initial use.
            observed = dict(
                tape.execute(
                    """SELECT ms/60000,COUNT(*) FROM prints WHERE day=? AND symbol=?
                AND contract GLOB ? AND ms>=? AND ms<? GROUP BY ms/60000""",
                    (day, symbol, root + ":*", lo, hi),
                )
            )
            for minute, n in observed.items():
                hints.setdefault(minute, -n)
        changed = sorted(
            m
            for m, n in hints.items()
            if (force or known.get(m) != n) and lo // 60000 <= m <= (hi - 1) // 60000
        )
        for _, group in groupby(enumerate(changed), lambda x: x[1] - x[0]):
            run = [m for _, m in group]
            for i in range(0, len(run), 10):
                require_space(base, cfg)
                span = run[i : i + 10]
                start = max(lo, span[0] * 60000)
                end = min(hi, (span[-1] + 1) * 60000)
                sql = insert_sql("live")
                with db, tape:
                    # Keep all pages of this span on one WAL snapshot. A
                    # concurrent archive release can then be observed before
                    # the first page or after the last, never midway through.
                    tape.execute("BEGIN")
                    seen = 0
                    rejected = Counter()
                    previous = count_new
                    for row in _pages(tape, day, root, start, end):
                        seen += 1
                        try:
                            k, sample = live(row, d, root)
                            observe(db, day, root, k[1:4], "live", row["received_ns"])
                        except (KeyError, TypeError, ValueError, ArithmeticError):
                            # Invalid input stays in the raw evidence. Report it
                            # and continue without granting it a side or a value.
                            rejected[row["ms"] // 60000] += 1
                            continue
                        count_new += db.execute(
                            sql, (day, root, *k, dump(sample))
                        ).rowcount
                    if not seen:
                        latest, conflicts, gone = tape_coverage(tape, day, root, symbol)
                        if gone:
                            # The whole underlying was released atomically.
                            # Leave unread revisions for verified cold restore.
                            record_stream(db, day, root, latest, conflicts, gone)
                            return count_new
                    tape.commit()
                    if seen < sum(abs(hints[m]) for m in span if (m + 1) * 60000 <= hi):
                        raise ValueError("tape changed during read")
                    db.executemany(
                        "INSERT OR REPLACE INTO revisions VALUES(?,?,?,?,?)",
                        ((day, root, m, hints[m], rejected[m]) for m in span),
                    )
                    if (
                        cfg.trade_quotes
                        and current
                        and (root in cfg.focus or cfg.all_details)
                        and count_new > previous
                    ):
                        # Only a newly seen live identity can reopen a completed
                        # partition. Avoid retry loops on a permanently absent print.
                        db.execute(
                            """UPDATE work SET state='waiting', next_ns=?, reason='late'
                            WHERE root=? AND day=? AND kind='ordered' AND state IN ('done','empty')
                            AND hi>? AND lo<? AND EXISTS (SELECT 1 FROM pairs
                             WHERE day=work.day AND root=work.root AND ms>=work.lo AND ms<work.hi
                             AND live IS NOT NULL AND ordered IS NULL)""",
                            (now + 60 * SECOND, root, day, start, end),
                        )
                    rebuild(db, cfg, day, root, start, end)
        with db:
            # Also recheck a pre-upgrade tape with no revision hints: it
            # may have been released before the initial count query.
            latest, conflicts, gone = tape_coverage(tape, day, root, symbol)
            if gone:
                record_stream(db, day, root, latest, conflicts, gone)
                return count_new
            db.execute("INSERT OR IGNORE INTO scanned VALUES(?,?)", (day, root))
            if conflict:
                affected = set()
                for (body,) in tape.execute(
                    "SELECT payload FROM print_conflicts WHERE day=? AND symbol=? AND contract GLOB ?",
                    (day, symbol, root + ":*"),
                ):
                    t = json.loads(body)
                    if t["root"] != root:
                        raise ValueError("conflicting root")
                    changed_row = db.execute(
                        """UPDATE pairs SET disputed=1 WHERE day=? AND root=? AND ms=?
                        AND expiry=? AND strike=? AND right=? AND seq=? AND exchange=? AND condition=? AND disputed=0""",
                        (
                            day,
                            root,
                            t["ms_of_day"],
                            t["expiry"],
                            t["strike_millis"],
                            t["right"],
                            t["sequence"],
                            t["exchange"],
                            t["condition"],
                        ),
                    )
                    if changed_row.rowcount:
                        affected.add(t["ms_of_day"] // 60000)
                for minute in sorted(affected):
                    rebuild(db, cfg, day, root, minute * 60000, (minute + 1) * 60000)
    return count_new
