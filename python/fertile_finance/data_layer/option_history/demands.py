"""Finite interest in existing Theta Terminal jobs. No separate fetcher or cursor."""

from datetime import date
from hashlib import sha256

from ..demand_storage import MAILBOX, Blocked, attach_mailbox, mailbox
from . import bars
from .store import DAY, MS, midnight, root_name

# Dataset, native feed, writer job and requested output frequencies. Historical
# pairings use strict-before-trade quotes, never ordered/live or inclusive ticks.
PRODUCTS = {
    "option_ohlc": ("ohlc", "ohlc", ("1m", "1d")),
    "option_chain": ("chain", "chain", ("1d",)),
    "option_oi": ("open_interest", "oi", ("1d",)),
    "option_greeks": ("greeks_eod", "eod", ("1d",)),
    "option_greeks_second_order": ("greeks_second_order", "minute", ("1m",)),
    "option_trade_quote": ("trade_quote", "strict", ("event",)),
}
MINUTE = 60_000


def bounds(cfg, day, root, kind):
    """Return the half-open native window and earliest complete response."""
    root_name(root)
    if not cfg.history_start or not {
        "oi": True,
        "chain": True,
        "eod": cfg.daily_greeks,
        "minute": cfg.minutes,
        "strict": cfg.trade_quotes,
        "ohlc": cfg.ohlc != "off",
    }.get(kind):
        raise Blocked("permission")
    if str(day) < cfg.history_start:
        raise Blocked("outside_lifecycle")
    lo, hi = cfg.bounds(day, root)
    due_ms = {
        "oi": 405 * MINUTE,
        "eod": 1040 * MINUTE,
        "chain": hi - 1 + 60 * MINUTE,
        "ohlc": hi - 1 + bars.LAG,
        "minute": hi + MINUTE,
        "strict": DAY + 90 * MINUTE,
    }[kind]
    if kind in ("oi", "eod", "chain"):
        lo, hi = 0, DAY
    elif kind == "ohlc":
        hi -= 1
    return lo, hi, midnight(day) + due_ms * MS


def windows(cfg, day, root, kind):
    lo, hi, due = bounds(cfg, day, root, kind)
    if kind not in ("strict", "minute"):
        yield lo, hi, due
        return
    step = cfg.slice_minutes * MINUTE
    for start in range(lo, hi - 1, step):
        end = min(start + step, hi)
        yield start, hi if end == hi - 1 else end, due


def profile(cfg):
    return sha256(
        (cfg.license + "\0" + cfg.projection_version()).encode() + cfg.scope()
    ).hexdigest()


def register(base, cfg, request, day, root, kind, now, expires):
    if not now < expires or now < bounds(cfg, day, root, kind)[2]:
        raise Blocked("as_of")
    with mailbox(base) as db:
        db.execute("""CREATE TABLE IF NOT EXISTS theta_requests(
            day TEXT NOT NULL,symbol TEXT NOT NULL,kind TEXT NOT NULL,
            task_sha256 TEXT NOT NULL,priority INTEGER NOT NULL,created_ms INTEGER NOT NULL,
            expires_ns INTEGER NOT NULL,profile TEXT NOT NULL,
            PRIMARY KEY(day,symbol,kind,task_sha256)) WITHOUT ROWID""")
        db.execute(
            "CREATE INDEX IF NOT EXISTS theta_by_task ON theta_requests(task_sha256)"
        )
        db.execute(
            "CREATE INDEX IF NOT EXISTS theta_expiry ON theta_requests(expires_ns)"
        )
        db.execute("DELETE FROM theta_requests WHERE expires_ns<=?", (now,))
        db.execute(
            """INSERT INTO theta_requests VALUES(?,?,?,?,?,?,?,?)
            ON CONFLICT(day,symbol,kind,task_sha256) DO UPDATE SET
            priority=excluded.priority,expires_ns=excluded.expires_ns,profile=excluded.profile""",
            (
                str(day),
                root,
                kind,
                request.task,
                request.priority,
                request.created_ms,
                expires,
                profile(cfg),
            ),
        )


def release(base, task):
    if not (base / MAILBOX).exists():
        return
    with mailbox(base) as db:
        if db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='theta_requests'"
        ).fetchone():
            db.execute("DELETE FROM theta_requests WHERE task_sha256=?", (task,))


def plan(db, cfg, base, now):
    if not cfg.history_start or not attach_mailbox(db, base):
        return False
    # Read-only attachment. Existing OHLC-only interests retain their journal
    # keys until cleanup. Both layouts use a single dispatcher and writer.
    native = db.execute(
        "SELECT 1 FROM demand.sqlite_master WHERE type='table' AND name='theta_requests'"
    ).fetchone()
    with db:
        db.execute("CREATE TEMP TABLE IF NOT EXISTS theta_profile(id TEXT)")
        db.execute("DELETE FROM theta_profile")
        db.execute("INSERT INTO theta_profile VALUES(?)", (profile(cfg),))
        db.execute("DROP VIEW IF EXISTS temp.theta_interest")
        legacy = "SELECT day,symbol,'ohlc' AS kind,priority,created_ms,9223372036854775807 AS expires_ns FROM demand.task_demands"
        source = (
            legacy
            if not native
            else legacy
            + """ UNION ALL SELECT day,symbol,kind,priority,created_ms,expires_ns
                FROM demand.theta_requests WHERE profile=(SELECT id FROM theta_profile)"""
        )
        db.execute("CREATE TEMP VIEW theta_interest AS " + source)
        candidates = db.execute(
            """SELECT day,symbol,kind FROM theta_interest d
            WHERE expires_ns>? AND NOT EXISTS (SELECT 1 FROM work w WHERE w.day=d.day
            AND w.root=d.symbol AND w.kind=d.kind AND w.state!='paused')
            GROUP BY day,symbol,kind ORDER BY max(priority) DESC,min(created_ms),day,symbol,kind LIMIT 64""",
            (now,),
        ).fetchall()
        for stamp, root, kind in candidates:
            try:
                day = date.fromisoformat(stamp)
                intervals = tuple(windows(cfg, day, root, kind))
            except (ValueError, TypeError):
                continue
            if now < intervals[0][2]:
                continue
            # A split parent and its children remain authoritative across restarts.
            db.execute(
                """UPDATE work SET state=CASE WHEN attempts>0 THEN 'retry' ELSE 'waiting' END
                WHERE day=? AND root=? AND kind=? AND state='paused'""",
                (stamp, root, kind),
            )
            db.executemany(
                """INSERT OR IGNORE INTO work(day,root,kind,lo,hi,next_ns)
                VALUES(?,?,?,?,?,?)""",
                ((stamp, root, kind, *w) for w in intervals),
            )
    return True
