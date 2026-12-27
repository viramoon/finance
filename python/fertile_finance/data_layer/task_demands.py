"""Finite interest in reference, Databento and ThetaData jobs.

A demand never owns a broker connection, a retry counter or a coverage cursor.
Only the option writer may turn a mailbox entry into a ThetaData work item.
"""

from contextlib import closing, contextmanager
from dataclasses import dataclass
from datetime import date, datetime
import os
from pathlib import Path
import re
import sqlite3
import stat

from .history_partitions import MINUTE, document
from .history_storage import external, private
from .ingest_minutes import (
    MINUTES,
    ROOT,
    NY,
    ledger,
    session_for,
    future_spec,
    outside_lifecycle,
    reference_session,
)
from .ingest_universe import INDICES
from .option_history import bars
from .option_history.store import MS, Settings, midnight, root_name

MAILBOX = "option-demands-v1.sqlite"
SECOND = 1_000_000_000
GIB = 1 << 30
MAX_FAILURES = 5


class Blocked(ValueError):
    """Fixed public reason codes only."""


@dataclass(frozen=True)
class Demand:
    task: str
    priority: int
    created_ms: int

    def __post_init__(self):
        if (
            not re.fullmatch("[0-9a-f]{64}", self.task)
            or type(self.priority) is not int
            or not 0 <= self.priority <= 1000
            or type(self.created_ms) is not int
            or self.created_ms <= 0
        ):
            raise ValueError("invalid demand")

    def record(self, db, day: date, symbol: str):
        db.execute(
            """INSERT OR IGNORE INTO task_demands
            (day,symbol,task_sha256,priority,created_ms) VALUES(?,?,?,?,?)""",
            (
                str(day),
                market_symbol(symbol),
                self.task,
                self.priority,
                self.created_ms,
            ),
        )


def healthy(path: Path, source: str, now: int, *, require_source: bool = True) -> bool:
    """Fail closed per source without affecting the other provider or live work."""
    try:
        if path.lstat().st_mode & 0o777 != 0o600:
            return False
        raw = private(path)
        if len(raw) > 4096:
            return False
        sample = document(raw)
        numbers = {
            "observed",
            "valid_until",
            "cpu_bps",
            "load_bps",
            "memory",
            "swap",
            "disk",
            "cache_disk",
            "io_ms",
            "clock_error",
        }
        if (
            sample.keys() != numbers | {"schema", "ibkr_ready", "theta_ready"}
            or source not in ("ibkr", "thetadata", "databento")
            or sample["schema"] != "production-backfill.v1"
            or any(
                type(sample[k]) is not int or not 0 <= sample[k] < 2**64
                for k in numbers
            )
            or any(type(sample[k]) is not bool for k in ("ibkr_ready", "theta_ready"))
        ):
            return False
        return (
            (
                not require_source
                # This only registers local interest. The independent EQUS
                # worker checks configuration and price before any request.
                or source == "databento"
                or sample["ibkr_ready" if source == "ibkr" else "theta_ready"]
            )
            and 0
            < sample["observed"]
            <= now
            < sample["valid_until"]
            <= sample["observed"] + 30
            and sample["cpu_bps"] <= 7500
            and sample["load_bps"] <= 8500
            and sample["memory"] >= GIB
            and sample["swap"] <= GIB // 2
            and min(sample["disk"], sample["cache_disk"]) >= 2 * GIB
            and sample["io_ms"] <= 50
            and sample["clock_error"] <= 1
        )
    except (OSError, ValueError, RecursionError):
        return False


def has_table(db, name):
    return (
        db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (name,)
        ).fetchone()
        is not None
    )


def market_symbol(symbol: str):
    if isinstance(symbol, str) and future_spec(symbol):
        return symbol
    return root_name(symbol)


def reference(symbol: str):
    if symbol in INDICES:
        return "index"
    if future_spec(symbol):
        return "future"
    if re.fullmatch(r"(?:VX|VXM|ES|NQ|RTY|SOFR|6E|YM|ZN|ZB|GC|CL)-[0-9]*", symbol):
        raise Blocked("invalid")
    return None


def listing(db, day: date, symbol: str, license_id: str):
    """Return only the then-effective identity, including pinned reference venues."""
    stamp = str(day)
    handoff = db.execute(
        "SELECT through_day,ib_license FROM handoff WHERE id=1"
    ).fetchone()
    if not handoff or handoff["ib_license"] != license_id:
        raise Blocked("permission")
    asset = reference(market_symbol(symbol))
    if asset:
        if not has_table(db, "reference_scope"):
            raise Blocked("unconfigured")
        row = db.execute(
            "SELECT venue FROM reference_scope WHERE symbol=? AND since<=?",
            (symbol, stamp),
        ).fetchone()
        spec = future_spec(symbol)
        if not row or (spec and day >= spec[1]):
            raise Blocked("outside_lifecycle")
        if spec and row[0] != spec[0]:
            raise Blocked("contract")
        return row[0], asset, None
    if stamp <= handoff["through_day"]:
        raise Blocked("outside_lifecycle")
    candidates = db.execute(
        """SELECT venue,asset,con_id FROM listings
        WHERE symbol=? AND since<=? AND (until_day IS NULL OR until_day>=?) LIMIT 2""",
        (symbol, stamp, stamp),
    ).fetchall()
    if len(candidates) != 1:
        raise Blocked("unlisted")
    return tuple(candidates[0])


def ib_status(row):
    if not row:
        return False
    if row["source"] != "ibkr":
        raise Blocked("outside_lifecycle")
    if row["state"] == "blocked":
        cause = row["cause"]
        if cause == "outside_lifecycle":
            raise Blocked(cause)
        raise Blocked(
            cause if cause in ("not_entitled", "contract", "invalid") else "invalid"
        )
    if (
        row["state"] == "retry"
        and row["cause"]
        in ("timeout", "disconnected", "transport", "partial", "revision", "empty")
        and row["closed_tries"] >= MAX_FAILURES
    ):
        raise Blocked("retry_exhausted")
    if row["state"] == "sparse" and row["cause"] not in (
        "settled_sparse",
        "no_trade_confirmed",
    ):
        raise Blocked("invalid")
    return row["state"] in ("complete", "sparse")


def ib_demand(
    base: Path, license_id: str, demand: Demand, day: date, symbol: str, now_ns: int
):
    if outside_lifecycle(symbol, datetime.fromtimestamp(now_ns // SECOND, NY).date()):
        raise Blocked("outside_lifecycle")
    session = reference_session(day, symbol)
    if now_ns < session.opens + MINUTE + 3000 * MS:
        return
    with ledger(base, MINUTES, write=True) as db, db:
        if not has_table(db, "task_demands"):
            db.executescript((ROOT / "sql/market-minutes.sql").read_text())
        db.execute("BEGIN IMMEDIATE")
        venue, asset, con_id = listing(db, day, symbol, license_id)
        # v1 offline journals retain their local replay protocol. A queue
        # claimed by the production writer cannot accept equity jobs.
        if asset in ("stock", "etf") and has_table(db, "reference_mode"):
            raise Blocked("unconfigured")
        args = (str(day), symbol)
        row = db.execute("SELECT * FROM jobs WHERE day=? AND symbol=?", args).fetchone()
        if ib_status(row):
            return
        if row and (
            row["asset"] != asset
            or row["venue"] != venue
            or (con_id and row["con_id"] and row["con_id"] != con_id)
        ):
            raise Blocked("contract")
        # A foreground refusal may precede the continuous planner. Never
        # revive such a contract just because this manifest arrived first.
        if has_table(db, "early_denials"):
            for denial in db.execute(
                "SELECT * FROM early_denials WHERE day=? AND symbol=? ORDER BY con_id",
                args,
            ):
                if (
                    denial["venue"] == venue
                    or {denial["venue"], venue} == {"ISLAND", "NASDAQ"}
                ) and (not con_id or denial["con_id"] == con_id):
                    raise Blocked(
                        denial["cause"]
                        if denial["cause"] in ("not_entitled", "contract")
                        else "invalid"
                    )
        db.execute(
            """INSERT OR IGNORE INTO jobs
            (day,symbol,venue,asset,con_id,source,expected,state,due_ms)
            VALUES(?,?,?,?,?,'ibkr',?,'waiting',?)""",
            (
                *args,
                venue,
                asset,
                con_id,
                (session.closes - session.opens) // MINUTE,
                session.opens // MS + 63_000,
            ),
        )
        demand.record(db, day, symbol)


def option_bounds(cfg: Settings, day: date, root: str):
    root_name(root)
    if (
        not cfg.history_start
        or cfg.ohlc == "off"
        or (cfg.ohlc == "focus" and root not in cfg.focus)
    ):
        raise Blocked("permission")
    if str(day) < cfg.history_start:
        raise Blocked("outside_lifecycle")
    session_for(day)
    lo, end = cfg.bounds(day, root)
    return lo, end - 1, midnight(day) + (end - 1 + bars.LAG) * MS


def _mailbox(base, create):
    path = external(base / MAILBOX)
    if create:
        try:
            path.touch(mode=0o600, exist_ok=False)
        except FileExistsError:
            pass
    meta = path.lstat()
    if (
        not stat.S_ISREG(meta.st_mode)
        or meta.st_uid != os.getuid()
        or meta.st_nlink != 1
        or meta.st_mode & 0o077
    ):
        raise ValueError("unsafe option mailbox")
    return path


@contextmanager
def mailbox(base):
    path = _mailbox(base, True)
    with closing(sqlite3.connect(f"{path.as_uri()}?mode=rw", uri=True)) as db:
        db.execute("PRAGMA trusted_schema=OFF")
        if not has_table(db, "task_demands"):
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript("""CREATE TABLE IF NOT EXISTS task_demands(
                day TEXT NOT NULL,symbol TEXT NOT NULL,task_sha256 TEXT NOT NULL,
                priority INTEGER NOT NULL,created_ms INTEGER NOT NULL,
                PRIMARY KEY(day,symbol,task_sha256)) WITHOUT ROWID;
                CREATE INDEX IF NOT EXISTS by_priority ON task_demands(priority DESC,created_ms,day,symbol);
                CREATE INDEX IF NOT EXISTS by_task ON task_demands(task_sha256);""")
        with db:
            db.execute("BEGIN IMMEDIATE")
            yield db


def theta_demand(
    base: Path, cfg: Settings, demand: Demand, day: date, root: str, now_ns: int
):
    _, _, due = option_bounds(cfg, day, root)
    if now_ns >= due:
        with mailbox(base) as db:
            demand.record(db, day, root)


def attach_mailbox(db, base):
    """Attach metadata read-only. Work rows remain under the sole writer lock."""
    if any(row[1] == "demand" for row in db.execute("PRAGMA database_list")):
        return True
    try:
        path = _mailbox(base, False)
    except FileNotFoundError:
        return False
    db.execute("ATTACH DATABASE ? AS demand", (f"{path.as_uri()}?mode=ro",))
    if db.execute(
        "SELECT 1 FROM demand.sqlite_master WHERE type='table' AND name='task_demands'"
    ).fetchone():
        return True
    db.execute("DETACH DATABASE demand")
    return False


def cleanup(
    base: Path,
    task: str,
    source: str,
    symbol: str | None = None,
    day: str | None = None,
):
    """Delete only interest, including after a crash between DB commits."""
    if source == "databento":
        from . import databento_store as databento

        databento.cancel(base, task, symbol, date.fromisoformat(day) if day else None)
        return
    if not (base / (MINUTES if source == "ibkr" else MAILBOX)).exists():
        return
    with (
        ledger(base, MINUTES, write=True) if source == "ibkr" else mailbox(base) as db,
        db,
    ):
        if has_table(db, "task_demands"):
            db.execute(
                """DELETE FROM task_demands WHERE task_sha256=?
                AND (? IS NULL OR symbol=?) AND (? IS NULL OR day=?)""",
                (task, symbol, symbol, day, day),
            )
