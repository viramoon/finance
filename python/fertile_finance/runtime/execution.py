"""Consume committed targets locally. This CLI only supports simulation and Paper."""

import argparse
from calendar import timegm
from contextlib import (
    ExitStack,
    closing,
    contextmanager,
    redirect_stderr,
    redirect_stdout,
)
from dataclasses import dataclass
from datetime import datetime
from decimal import Decimal, localcontext
from zoneinfo import ZoneInfo
import fcntl
import hashlib
from itertools import groupby
import json
import logging
import os
from pathlib import Path
import re
import sqlite3
import stat
import sys
import time

from ..core.market_policy import cash_instrument
from ..domain.capital import notional
from ..domain.strategy_evaluation import _unique_object
from . import diagnostics, trial, pretrade_quotes
from .replay_wait import file_waiter
from .targets import BUNDLE_LIMITS_VERSION, digest_row
from .execution_checks import (
    BUY_BLOCKS,
    FINAL_STATUSES as _FINAL_STATUSES,
    Halt,
    ledger_state,
    order_key,
    require,
)
from .execution_layer import (
    Book,
    Intent,
    Market,
    ModelClose,
    Simulation,
    Snapshot,
    money,
    route,
)


@dataclass(frozen=True)
class Target:
    offset: int
    plan: str
    symbol: str
    stamp: str
    shares: int
    reference: str | None
    available_ns: str

    def key(self):
        # Independent of local byte offsets so replaying the same signal is safe.
        return order_key(self.plan, self.symbol, self.stamp)


@dataclass(frozen=True)
class Limits:
    plan_sha256: str
    contracts: dict[str, int]
    max_shares: int
    max_order_usd: str
    max_deviation_bps: int
    max_signal_age_seconds: int
    max_session_buys: int | None = None
    max_session_buy_usd: str | None = None

    def __post_init__(self):
        require(re.fullmatch("[0-9a-f]{64}", self.plan_sha256), "invalid_plan")
        require(
            isinstance(self.contracts, dict) and 0 < len(self.contracts) <= 100,
            "invalid_contracts",
        )
        for name, con_id in self.contracts.items():
            require(
                isinstance(name, str)
                and cash_instrument(name)
                and type(con_id) is int
                and 0 < con_id < 2**31 - 1,
                "invalid_contract",
            )
        require(
            len(set(self.contracts.values())) == len(self.contracts),
            "duplicate_contract",
        )
        for value, bound in (
            (self.max_shares, 1_000_000),
            (self.max_deviation_bps, 1000),
            (self.max_signal_age_seconds, 96 * 3600),
        ):
            require(type(value) is int and 0 < value <= bound, "invalid_limit")
        money(self.max_order_usd)
        if self.max_session_buys is not None or self.max_session_buy_usd is not None:
            require(
                type(self.max_session_buys) is int
                and 1 <= self.max_session_buys <= 10000
                and isinstance(self.max_session_buy_usd, str),
                "invalid_limit",
            )
            money(self.max_session_buy_usd)

    def validate(self, target):
        require(
            target.plan == self.plan_sha256 and target.symbol in self.contracts,
            "unapproved_target",
        )
        require(
            type(target.shares) is int and 0 <= target.shares <= self.max_shares,
            "position_limit",
        )
        now = time.time_ns()
        require(
            int(target.stamp) <= int(target.available_ns) <= now, "signal_unavailable"
        )
        require(
            0 <= now - int(target.stamp) <= self.max_signal_age_seconds * 10**9,
            "stale_signal",
        )
        return money(target.reference)

    def price(self, target, delta, bid, ask, tick):
        reference = self.validate(target)
        require(0 < bid <= ask and tick > 0, "invalid_quote")
        limit = ask if delta > 0 else bid
        require(limit % tick == 0, "invalid_increment")
        require(
            max(abs(limit - reference), ask - bid) * 10000
            <= reference * self.max_deviation_bps,
            "price_deviation",
        )
        require(
            abs(delta) <= self.max_shares
            and notional(abs(delta), limit) <= money(self.max_order_usd),
            "order_limit",
        )
        return limit


def initialize(db):
    # Local ledger only. Keep each frame and each pre-submit reservation durable
    # while allowing readers (including online backups) to retain a snapshot.
    db.execute("PRAGMA journal_mode=WAL").fetchone()
    db.execute("PRAGMA synchronous=FULL")
    db.executescript("""
        CREATE TABLE IF NOT EXISTS executions (
            ref TEXT PRIMARY KEY, replay_offset INTEGER NOT NULL,
            plan TEXT NOT NULL, instrument TEXT NOT NULL, signal_ns TEXT NOT NULL,
            target INTEGER NOT NULL, previous INTEGER NOT NULL, delta INTEGER NOT NULL,
            price TEXT, status TEXT NOT NULL, filled INTEGER,
            con_id INTEGER, created_ns TEXT NOT NULL
        );
        CREATE INDEX IF NOT EXISTS by_offset ON executions(replay_offset);
        CREATE INDEX IF NOT EXISTS by_pending ON executions(status) WHERE status='pending';
        CREATE INDEX IF NOT EXISTS by_instrument ON executions(instrument, replay_offset);
    """)


def journal(db, t, previous, price, status, filled, con_id=None):
    db.execute(
        "INSERT INTO executions VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?)",
        (
            t.key(),
            t.offset,
            t.plan,
            t.symbol,
            t.stamp,
            t.shares,
            previous,
            t.shares - previous,
            None if price is None else format(price, "f"),
            status,
            filled,
            con_id,
            str(time.time_ns()),
        ),
    )


def checkpoint(source):
    row = source.execute(
        "SELECT replay_offset FROM decision_checkpoint WHERE id=1"
    ).fetchone()
    require(row is not None, "no_checkpoint")
    return row[0]


_PAGE_SIZE = 256
_FOLLOW_POLL_SECONDS = 0.05
_HEARTBEAT_SECONDS = 45


def _target_rows(source, after, end):
    """Read an immutable committed prefix without holding a cursor over execution."""
    if after >= end:
        return
    bundle_tables = {
        name
        for (name,) in source.execute(
            """SELECT name FROM sqlite_schema WHERE type = 'table'
               AND name IN ('bundle_decisions', 'bundle_execution_frames')"""
        )
    }
    # Legacy bundle rows are audit evidence. Do not execute them, even if a
    # newer decision process has since added other, constrained frames.
    params = {"start": after + 1, "symbol": "", "end": end, "limit": _PAGE_SIZE + 1}
    if bundle_tables:
        columns = {
            row[1]
            for row in source.execute("PRAGMA table_info(bundle_execution_frames)")
        }
        if "targets_sha256" not in columns:
            return
        # Drive the range from the certificates. An unmatched LEFT JOIN row
        # preserves an entirely missing frame until its own transaction.
        # Seek into wide frames without excluding earlier IDs in later ones.
        params["version"] = BUNDLE_LIMITS_VERSION
        query = """
            SELECT frame.replay_offset, target.instrument_id, target.plan_sha256,
                   signal_ns, shares, reference, available_ns, frame.targets_sha256,
                   CASE WHEN frame.plan_sha256 IS NOT target.plan_sha256
                        THEN frame.plan_sha256 END
            FROM bundle_execution_frames AS frame
            LEFT JOIN execution_targets AS target
              ON target.replay_offset = frame.replay_offset
             AND target.instrument_id >=
                 CASE WHEN frame.replay_offset = :start THEN :symbol ELSE '' END
            WHERE frame.limits_version = :version
              AND frame.replay_offset BETWEEN :start AND :end
            ORDER BY frame.replay_offset, target.instrument_id LIMIT :limit"""
    else:
        query = """
            SELECT replay_offset, instrument_id, plan_sha256, signal_ns,
                   shares, reference, available_ns, NULL, NULL
            FROM execution_targets
            WHERE (replay_offset, instrument_id) >= (:start, :symbol)
              AND replay_offset <= :end
            ORDER BY replay_offset, instrument_id LIMIT :limit"""
    while True:
        rows = source.execute(query, params).fetchall()
        more = len(rows) > _PAGE_SIZE
        if more:
            offset, symbol = rows.pop()[:2]
            params.update(start=offset, symbol=symbol or "")
        yield from rows
        if not more:
            return


def _original_plan(source, offset):
    # Only consult the audit table on a missing target or a plan mismatch.
    # The normal read path performs no lookup per decision.
    if not source.execute(
        "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='bundle_decisions'"
    ).fetchone():
        return None
    row = source.execute(
        "SELECT plan_sha256 FROM bundle_decisions WHERE replay_offset=? LIMIT 1",
        (offset,),
    ).fetchone()
    return row[0] if row else None


def _checked_frame(source, rows):
    # Paper consumes a complete list before any submission. Simulation reads
    # through the same boundary inside one transaction, even across pages.
    digest = None
    expected = None
    skipped = False
    for (
        offset,
        instrument,
        plan,
        stamp,
        shares,
        price,
        available,
        proof,
        mismatch,
    ) in rows:
        if mismatch is not None:
            # Ignore a foreign certificate, never a foreign row mixed into
            # a verified frame. The original decision identifies which plan
            # changed when no target matches the certificate.
            if not skipped:
                require(digest is None, "inconsistent_bundle_frame")
                original = _original_plan(source, offset)
                if instrument is None:
                    if original is None or original == mismatch:
                        require(
                            proof == hashlib.sha256().hexdigest(),
                            "inconsistent_bundle_frame",
                        )
                else:
                    require(original != mismatch, "inconsistent_bundle_frame")
                skipped = True
            continue
        require(not skipped, "inconsistent_bundle_frame")
        try:
            quantity = int(shares)
            if proof is not None:
                if digest is None:
                    digest = hashlib.sha256()
                    expected = proof
                digest_row(
                    digest, (offset, plan, instrument, stamp, shares, price, available)
                )
        except (ValueError, TypeError, OverflowError):
            raise Halt(
                "inconsistent_bundle_frame"
                if proof is not None
                else "unsupported_quantity"
            ) from None
        yield Target(offset, plan, instrument, stamp, quantity, price, available)
    if digest is not None:
        require(digest.hexdigest() == expected, "inconsistent_bundle_frame")


def batch(source, offset):
    return list(_checked_frame(source, _target_rows(source, offset - 1, offset)))


def _ledger_offset(db):
    return db.execute(
        "SELECT COALESCE(MAX(replay_offset),0) FROM executions"
    ).fetchone()[0]


def simulate(source, db, market: Market | None = None, venue="local", *, end=None):
    """Simulate committed closes or the latest frame against a live feed."""
    last = _ledger_offset(db)
    if end is None:
        end = checkpoint(source)
    require(last <= end, "checkpoint_regressed")
    count = 0
    after = last if market is None else max(last, end - 1)
    # One writer owns this ledger. A cache miss reads the latest journal entry,
    # including writes in the current transaction. A failed run discards the cache.
    holdings = {}
    # Group raw rows so looking ahead never decodes a corrupt next frame
    # inside the current frame's transaction.
    for offset, frame in groupby(
        _target_rows(source, after, end), key=lambda row: row[0]
    ):
        with db:
            for t in _checked_frame(source, frame):
                row = holdings.get(t.symbol)
                if row is None:
                    row = db.execute(
                        "SELECT target,plan FROM executions WHERE instrument=? ORDER BY replay_offset DESC LIMIT 1",
                        (t.symbol,),
                    ).fetchone()
                    if len(holdings) >= _PAGE_SIZE:
                        holdings.clear()
                require(not row or row[1] == t.plan, "plan_changed")
                previous = row[0] if row else 0
                holdings[t.symbol] = (t.shares, t.plan)
                amount = abs(t.shares - previous)
                # The execution ledger uses signed SQLite integers. An extreme
                # target must never prevent the decision process committing.
                require(max(abs(t.shares), amount) < 2**63, "unsupported_quantity")
                if not amount:
                    journal(db, t, previous, None, "unchanged", 0)
                    continue
                if market is not None:
                    require(
                        int(t.stamp) <= int(t.available_ns) <= time.time_ns(),
                        "signal_unavailable",
                    )

                def fill(price):
                    journal(db, t, previous, price, "simulated", amount)

                route(
                    Intent(venue, t.symbol, previous, t.shares),
                    market or ModelClose(t.reference),
                    Simulation(fill),
                )
                count += 1
            if market is not None:
                require(checkpoint(source) == offset, "superseded")
    return count


def settle(db, ref, status, filled):
    require(status in _FINAL_STATUSES, "order_unconfirmed")
    (qty,) = db.execute(
        "SELECT abs(delta) FROM executions WHERE ref=?", (ref,)
    ).fetchone()
    require(
        filled is not None and 0 <= filled <= qty and int(filled) == filled,
        "unknown_fill",
    )
    require(status != "Filled" or filled == qty, "inconsistent_fill")
    with db:
        db.execute(
            "UPDATE executions SET status=?,filled=? WHERE ref=?",
            (status, int(filled), ref),
        )
    require(filled == qty, "incomplete_fill")


def _has_heartbeat(source):
    return (
        source.execute(
            "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='trial_heartbeat'"
        ).fetchone()
        is not None
    )


def _decision_snapshot(source):
    # A decision can commit while the follower is checking freshness. Read
    # both records in one SQLite snapshot, without pinning it during an order.
    row = source.execute(
        """SELECT c.replay_offset,h.state,h.plan_sha256,h.following,h.at_ns,h.replay_offset
           FROM decision_checkpoint c LEFT JOIN trial_heartbeat h ON h.id=c.id
           WHERE c.id=1"""
    ).fetchone()
    require(row is not None, "no_checkpoint")
    return row


def _check_heartbeat(row, plan, state):
    require(
        row[1:4] == (state, plan, 1)
        and row[5] == row[0]
        and 0 <= time.time_ns() - row[4] <= _HEARTBEAT_SECONDS * 10**9,
        "inactive_decision",
    )


def _check_paper_heartbeat(row, plan):
    # A failed replay can leave a committed intermediate checkpoint behind.
    # Restarting Paper must not make it executable.
    if row[3] == 1:
        _check_heartbeat(row, plan, "following")
    else:
        require(
            row[1:4] == ("finished", plan, 0) and row[5] == row[0],
            "inactive_decision",
        )


def _paper_checkpoint(source, plan):
    if not _has_heartbeat(source):
        return checkpoint(source)
    row = _decision_snapshot(source)
    _check_paper_heartbeat(row, plan)
    return row[0]


def _active_decision(source, plan, *, offset=None):
    row = _decision_snapshot(source)
    require(offset is None or row[0] == offset, "superseded")
    _check_heartbeat(row, plan, "following")


def _approved_minute(root, limits, source):
    """Bind execution to verified bytes before opening a gateway session."""
    from .strategy_library import checked_file

    minute = (
        source is not None
        and source.execute(
            "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='minute_decisions'"
        ).fetchone()
    )
    path = root / "private-strategies" / (limits.plan_sha256 + ".json")
    if not path.exists() and not path.is_symlink():
        path = path.parent / ".bindings" / path.name
        if not minute and not path.exists() and not path.is_symlink():
            return None
    if minute:
        row = source.execute(
            "SELECT plan_sha256 FROM decision_checkpoint WHERE id=1"
        ).fetchone()
        require(row == (limits.plan_sha256,), "unapproved_target")
    require(
        limits.max_signal_age_seconds <= 180
        and limits.max_session_buys is not None
        and limits.max_session_buy_usd is not None,
        "minute_policy_required",
    )
    try:
        plan = checked_file(path)
    except (OSError, ValueError):
        raise Halt("strategy_not_verified") from None
    require(
        plan.content_sha256 == limits.plan_sha256
        and plan.instrument_id in limits.contracts
        and (plan.instruments is None or set(limits.contracts) == {plan.instrument_id}),
        "unapproved_target",
    )
    return plan


def _check_window(db, limits, approved, *, pin=False):
    """One binding per ledger and replay window. No offsets across plans."""
    bound = approved is not None and approved.instruments is not None
    existing = db.execute(
        "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='minute_binding'"
    ).fetchone()
    if existing:
        plan = db.execute("SELECT plan FROM minute_binding WHERE id=1").fetchone()
        require(bound and plan == (limits.plan_sha256,), "plan_changed")
    elif bound:
        require(
            db.execute(
                "SELECT 1 FROM executions WHERE plan IS NOT ? LIMIT 1",
                (limits.plan_sha256,),
            ).fetchone()
            is None,
            "plan_changed",
        )
        if pin:
            with db:
                db.execute("BEGIN IMMEDIATE")
                db.execute(
                    "CREATE TABLE minute_binding(id INTEGER PRIMARY KEY CHECK(id=1),plan TEXT NOT NULL) STRICT"
                )
                db.execute(
                    "INSERT INTO minute_binding VALUES(1,?)", (limits.plan_sha256,)
                )


def _minute_limit(source, observed, targets, offset, limits, intraday, approved):
    minute = source.execute(
        "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='minute_decisions'"
    ).fetchone()
    marked = observed is not None and observed[2] == "ib_strategy"
    if not minute and not marked:
        require(approved is None, "inconsistent_minute")
        return None
    require(
        intraday
        and limits.max_session_buys is not None
        and limits.max_session_buy_usd is not None,
        "minute_policy_required",
    )
    if not offset:
        return None
    require(minute and marked, "inconsistent_minute")
    row = source.execute(
        """SELECT m.plan_sha256,signal_ns,m.instrument_id,m.target_shares,reference,
                  max_position_usd,d.decision_ts,d.instrument_id,d.exchange_ts,d.target_shares
           FROM minute_decisions m LEFT JOIN decisions d USING(replay_offset,plan_sha256)
           WHERE m.replay_offset=?""",
        (offset,),
    ).fetchone()
    require(
        row is not None
        and row[:2] == (limits.plan_sha256, observed[4])
        and row[2] in limits.contracts,
        "inconsistent_minute",
    )
    if approved is not None:
        risk = approved.spec["risk"]
        require(
            row[2] == approved.instrument_id
            and row[5] == risk["max_position_usd"]
            and all(
                0
                <= t.shares
                <= min(
                    risk["max_shares"],
                    sum(leg["shares"] for leg in approved.spec["sleeves"]),
                )
                for t in targets
            ),
            "inconsistent_minute",
        )
    if row[3] is None:
        require(
            not targets and row[6:] == (None, None, None, None), "inconsistent_minute"
        )
    else:
        require(len(targets) == 1, "inconsistent_minute")
        t = targets[0]
        require(
            (t.plan, t.stamp, t.symbol, str(t.shares), t.reference) == row[:5]
            and row[6:] == (t.available_ns, t.symbol, t.stamp, str(t.shares)),
            "inconsistent_minute",
        )
    return money(row[5])


class _BuyHistory:
    """One verified prefix per exclusively owned execution connection."""

    def __init__(self, db: sqlite3.Connection):
        self.db = db
        self.prefix = None
        # data_version detects other connections only. Invalidate on local
        # edits to the checked prefix, including rowid changes and REPLACE.
        # Pending -> terminal updates above the watermark are normal appends.
        db.create_function("invalidate_buy_history", 1, self._changed)
        db.create_function("buy_history_owner", 0, lambda: id(self))
        for action, body in (
            ("INSERT", "SELECT invalidate_buy_history(NEW.rowid)"),
            ("UPDATE", "SELECT invalidate_buy_history(min(OLD.rowid,NEW.rowid))"),
            ("DELETE", "SELECT invalidate_buy_history(OLD.rowid)"),
        ):
            db.execute(f"""CREATE TEMP TRIGGER IF NOT EXISTS buy_history_{action}
                AFTER {action} ON main.executions BEGIN {body}; END""")
        # REPLACE can implicitly delete a conflicting row without firing its
        # DELETE trigger. Check the old key before both forms of REPLACE.
        for name, action in (("insert", "INSERT"), ("update", "UPDATE OF ref")):
            db.execute(f"""CREATE TEMP TRIGGER IF NOT EXISTS buy_history_replace_{name}
                BEFORE {action} ON main.executions BEGIN
                SELECT invalidate_buy_history(rowid) FROM executions WHERE ref=NEW.ref;
                END""")

    def _changed(self, rowid):
        if (
            self.prefix is not None
            and self.prefix[0] is not None
            and rowid <= self.prefix[0]
        ):
            self.prefix = None

    def totals(self, now, since):
        db = self.db
        if db.in_transaction or db.execute("SELECT buy_history_owner()").fetchone() != (
            id(self),
        ):
            # Uncommitted rows can roll back. A second follower on a reused
            # connection takes over its callbacks. Neither prefix is reusable.
            return _read_buys(db, now, since)[1:]
        version = db.execute("PRAGMA main.data_version").fetchone()
        if (
            self.prefix is None
            or self.version != version
            or self.since != since
            or self.now > now
        ):
            prefix = _read_buys(db, now, since)
        else:
            prefix = _read_buys(db, now, since, *self.prefix)
        require(
            db.execute("PRAGMA main.data_version").fetchone() == version,
            "inconsistent_ledger",
        )
        self.version, self.since, self.now = version, since, now
        self.prefix = prefix
        return prefix[1:]


def _read_buys(db, now, since, through=None, spent=Decimal(0), count=0):
    # Validate before filtering. SQLite CAST would silently turn corrupted
    # text into zero, or omit a buy with a damaged delta from the budget.
    query = """SELECT rowid,target,previous,delta,price,status,filled,created_ns,signal_ns
               FROM executions"""
    if through is None:
        rows = db.execute(query + " ORDER BY rowid")
    else:
        rows = db.execute(query + " WHERE rowid>? ORDER BY rowid", (through,))
    for through, target, previous, delta, limit, status, filled, stamp, signal in rows:
        require(
            isinstance(stamp, str)
            and re.fullmatch("[1-9][0-9]{0,18}", stamp)
            and isinstance(signal, str)
            and re.fullmatch("[1-9][0-9]{0,18}", signal)
            and int(signal) <= int(stamp) <= now,
            "ledger_clock",
        )
        state = ledger_state(target, previous, delta, status, filled)
        require(state != "inconsistent_ledger", "inconsistent_ledger")
        require(state != "pending", "order_unconfirmed")
        if status in BUY_BLOCKS or status in ("not_sent", "unchanged"):
            continue
        if delta > 0 and int(stamp) >= since:
            count += 1
            spent += delta * money(limit)
    return through, spent, count


def _buy_gate(db, limits, intent, price, position_limit, *, history=None):
    # A cancelled/partial submission still consumed an attempt and its full
    # reserved notional. Read the account ledger across plan changes/restarts.
    if intent.delta <= 0:
        return None
    if position_limit is not None and price * intent.target > position_limit:
        return "position_value_limit"
    if limits.max_session_buys is None:
        return None
    now = time.time_ns()
    midnight = datetime.fromtimestamp(
        now // 10**9, ZoneInfo("America/New_York")
    ).replace(hour=0, minute=0, second=0, microsecond=0)
    since = timegm(midnight.utctimetuple()) * 10**9
    if history is None:
        _, spent, count = _read_buys(db, now, since)
    else:
        require(history.db is db, "inconsistent_ledger")
        spent, count = history.totals(now, since)
    if count >= limits.max_session_buys:
        return "session_buy_count"
    if spent + price * intent.delta > money(limits.max_session_buy_usd):
        return "session_buy_budget"
    return None


def account_path(root):
    """Verify the existing private ledger, including sidecars, without creating it."""
    from .strategy_library import _private
    from .subaccount_coordinator import default_subaccounts_db_path

    path = default_subaccounts_db_path(root, create_dir=False)
    if not os.path.lexists(path):
        return None
    _private(path)
    for ext in ("-shm", "-wal", "-journal"):
        sidecar = Path(str(path) + ext)
        if os.path.lexists(sidecar):
            _private(sidecar)
    return path


def require_standalone(root, channel):
    """A stopped account binding still owns its channel. Never fall back to orders."""
    try:
        path = account_path(root)
        if path is None:
            return
        with closing(
            sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=1)
        ) as db:
            db.execute("PRAGMA trusted_schema=OFF")
            managed = db.execute(
                """SELECT 1 FROM subaccount_strategy_bindings b
                JOIN entity_accounts e USING(account_id)
                WHERE b.strategy_id IS NOT NULL AND e.environment=? LIMIT 1""",
                (channel,),
            ).fetchone()
            if (
                not managed
                and db.execute(
                    "SELECT 1 FROM sqlite_master WHERE type='table' AND name='ibkr_entity_bindings'"
                ).fetchone()
            ):
                managed = db.execute(
                    """SELECT 1 FROM ibkr_entity_bindings JOIN entity_accounts USING(account_id)
                       WHERE environment=? LIMIT 1""",
                    (channel,),
                ).fetchone()
            require(not managed, "account_binding_required")
    except (OSError, ValueError, sqlite3.Error):
        raise Halt("account_binding_required") from None


class IsolatedContractVenue:
    """A durable local receiver. It has no IB client, socket, credentials or live flag."""

    def __init__(self, path, catalog, initial):
        from .contract_account import AccountJournal

        self.journal = AccountJournal(path, catalog, initial)
        with closing(sqlite3.connect(path)) as db, db:
            db.execute(
                "CREATE TABLE IF NOT EXISTS simulated_receipts(seq INTEGER PRIMARY KEY,order_id TEXT UNIQUE,payload BLOB)"
            )

    def post(self, event):
        from ..core.contract_spec import canonical, require as check

        receipt = self.journal.post(event)
        route = receipt["details"].get("route")
        if receipt["status"] == "applied" and route is not None:
            order = event.order
            check(
                order
                and order.version == route["version"]
                and order.contract_id == route["contract_id"]
                and order.quote.source_id == route["source_id"]
                and Decimal(route["limit"]) == order.quote.raw
                and route["quantity"] == abs(receipt["details"]["delta"]),
                "route_identity",
            )
            raw = canonical(route)
            with closing(sqlite3.connect(self.journal.path)) as db, db:
                db.execute(
                    "INSERT OR IGNORE INTO simulated_receipts(order_id,payload) VALUES (?,?)",
                    (order.id, raw),
                )
                check(
                    db.execute(
                        "SELECT payload FROM simulated_receipts WHERE order_id=?",
                        (order.id,),
                    ).fetchone()
                    == (raw,),
                    "route_conflict",
                )
        return receipt

    def received(self):
        with closing(sqlite3.connect(self.journal.path)) as db:
            return [
                json.loads(row[0])
                for row in db.execute(
                    "SELECT payload FROM simulated_receipts ORDER BY seq"
                )
            ]


class PaperVenue:
    """Apply broker constraints to an already selected market book."""

    def __init__(
        self,
        source,
        db,
        limits,
        broker,
        target,
        cid,
        *,
        intraday=False,
        position_limit=None,
        history=None,
        standalone=None,
    ):
        self.history = history
        self.standalone = standalone
        self.intraday = intraday
        self.position_limit = position_limit
        self.blocked = False
        self.source, self.db, self.limits, self.broker = source, db, limits, broker
        self.target, self.cid = target, cid

    def execute(self, intent: Intent, book: Book):
        t = self.target
        require(not book.diagnostic_only, "option_execution_disabled")
        require(
            intent.venue == "ibkr"
            and intent.symbol == t.symbol
            and intent.target == t.shares,
            "route_mismatch",
        )
        tick = self.broker.tick_size(book.side(intent.delta))
        price = self.limits.price(t, intent.delta, book.bid, book.ask, tick)

        def check_signal():
            self.limits.validate(t)

        def validate():
            if self.standalone is not None:
                self.standalone()
            if self.intraday:
                _active_decision(self.source, self.limits.plan_sha256, offset=t.offset)
            else:
                require(
                    _paper_checkpoint(self.source, t.plan) == t.offset, "superseded"
                )
            check_signal()

        reason = _buy_gate(
            self.db,
            self.limits,
            intent,
            price,
            self.position_limit,
            history=self.history,
        )
        if reason:
            # Record a terminal no-submit result with the same deduplication
            # key. Keep following the feed so later reductions still execute.
            validate()
            with self.db:
                journal(self.db, t, intent.previous, price, reason, 0, self.cid)
            self.blocked = True
            return

        def reserve():
            with self.db:
                journal(self.db, t, intent.previous, price, "pending", None, self.cid)

        def abort():
            # Keep the original reference for audit and deduplication. If this
            # write fails the durable pending row still forces reconciliation.
            with self.db:
                changed = self.db.execute(
                    """UPDATE executions SET status='not_sent', filled=0
                       WHERE ref=? AND status='pending'""",
                    (t.key(),),
                )
                require(changed.rowcount == 1, "order_unconfirmed")

        outcome = self.broker.submit(
            t.key(),
            self.cid,
            intent.delta,
            price,
            intent.previous,
            book.guard(
                intent.delta,
                price,
                reserve,
                validate=validate,
                check_signal=check_signal,
                abort=abort,
            ),
        )
        settle(self.db, t.key(), *outcome)


def reconcile_pending(db, broker):
    # Reconcile even when a newer decision superseded an uncertain submission.
    broker.check_open_orders()
    for ref, con_id, delta in db.execute(
        "SELECT ref,con_id,delta FROM executions WHERE status='pending'"
    ).fetchall():
        settle(db, ref, *broker.reconcile(ref, con_id, delta))


def paper(
    source,
    db,
    limits,
    broker,
    market: Market,
    *,
    expected_offset=None,
    inspect_idle=False,
    intraday=False,
    approved=None,
    history=None,
    expected_positions=None,
    standalone=None,
):
    if standalone is not None:
        standalone()
    _check_window(db, limits, approved)
    reconcile_pending(db, broker)
    snapshot = _decision_snapshot(source) if _has_heartbeat(source) else None
    offset = snapshot[0] if snapshot else checkpoint(source)
    require(_ledger_offset(db) <= offset, "checkpoint_regressed")
    require(expected_offset is None or offset == expected_offset, "superseded")
    targets = batch(source, offset)
    observed = None
    if source.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='trial_frames'"
    ).fetchone():
        observed = source.execute(
            "SELECT plan_sha256,targets,input_kind,following,event_ns FROM trial_frames WHERE replay_offset=?",
            (offset,),
        ).fetchone()
        if observed is not None:
            require(observed[0] == limits.plan_sha256, "unapproved_target")
            require(observed[1] == len(targets), "inconsistent_target_count")
    if snapshot and not intraday:
        _check_paper_heartbeat(snapshot, limits.plan_sha256)
    position_limit = _minute_limit(
        source, observed, targets, offset, limits, intraday, approved
    )
    if intraday and offset:
        # Older writers could mark a mixed historical warmup as a continuous
        # Paper stream. Never use a pre-upgrade classification to authorize it.
        if (
            source.execute(
                "SELECT 1 FROM sqlite_master WHERE type='table' AND name='decision_warmup'"
            ).fetchone()
            and source.execute("SELECT 1 FROM decision_warmup LIMIT 1").fetchone()
        ):
            raise Halt("live_minute_required")
        if (
            observed is None
            or observed[2] not in ("ib_minutes", "ib_strategy")
            or observed[3] != 1
        ):
            raise Halt("live_minute_required")
        require(
            all(t.stamp == observed[4] for t in targets), "inconsistent_target_time"
        )
        if trial.skipped(db, offset, limits.plan_sha256, observed[2], observed[4]):
            _checked_positions(broker, limits)
            raise Halt("outside_regular_session")
    todo = []
    incomplete_reduction = False
    for t in targets:
        prior = db.execute(
            "SELECT target,con_id,delta,status,filled FROM executions WHERE ref=?",
            (t.key(),),
        ).fetchone()
        if prior:
            target, con_id, delta, status, filled = prior
            require(
                target == t.shares and con_id == limits.contracts.get(t.symbol),
                "target_changed",
            )
            # The same signal can have a different replay offset on recovery.
            # Deduplicating a sell does not prove that it released capacity.
            if delta < 0 and (status not in _FINAL_STATUSES or filled != -delta):
                incomplete_reduction = True
            continue
        limits.validate(t)
        todo.append(t)
    if not todo and not inspect_idle:
        return 0

    holdings = _checked_positions(broker, limits)
    if expected_positions is not None:
        # A single-session owner must not adopt a manual or another strategy's position.
        require(
            {cid: holdings.get(cid, 0) for cid in limits.contracts.values()}
            == expected_positions,
            "unexpected_position",
        )
    orders = []
    for t in todo:
        cid = limits.contracts[t.symbol]
        held = holdings.get(cid, 0)
        orders.append((t.shares - int(held), t, cid, int(held)))
    count = 0
    # Complete reductions before increasing exposure. A no-op must not
    # create a write that makes a pre-submission closed session ambiguous.
    for delta, t, cid, previous in sorted(orders, key=lambda x: (x[0] == 0, x[0])):
        if delta > 0:
            require(not incomplete_reduction, "incomplete_reduction")
        if not delta:
            with db:
                require(_paper_checkpoint(source, t.plan) == t.offset, "superseded")
                journal(db, t, previous, None, "unchanged", 0, cid)
            continue
        if intraday:
            _active_decision(source, limits.plan_sha256, offset=t.offset)
        intent = Intent("ibkr", t.symbol, previous, t.shares)
        broker.prepare(t.symbol, cid)
        venue = PaperVenue(
            source,
            db,
            limits,
            broker,
            t,
            cid,
            intraday=intraday,
            position_limit=position_limit,
            history=history,
            standalone=standalone,
        )
        route(intent, market, venue)
        count += int(not venue.blocked)
    return count


@contextmanager
def quiet_sdk():
    previous = logging.root.manager.disable
    logging.disable(logging.CRITICAL)
    try:
        with (
            open(os.devnull, "w") as sink,
            redirect_stdout(sink),
            redirect_stderr(sink),
        ):
            yield
    finally:
        logging.disable(previous)


def _paper_setup(policy, *, strict=False):
    from .paper_gateway import clients, endpoint

    account = os.environ.get("IB_ALLOWED_ACCOUNT", "")
    require(
        os.environ.get("IB_ACCOUNT_MODE") == "paper"
        and re.fullmatch(r"DU[0-9]+", account),
        "paper_account_required",
    )
    endpoint()
    clients()
    limits, _ = _read_policy(policy, strict)
    name = "paper-" + hashlib.sha256(account.encode()).hexdigest()[:24]
    return account, name, limits


def _read_policy(policy, strict):
    require(policy.is_absolute(), "invalid_policy")
    try:
        require(policy.parent.resolve() == policy.parent, "unsafe_policy")
        fd = os.open(policy, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
        with os.fdopen(fd, "rb") as stream:
            meta = os.fstat(fd)
            require(
                stat.S_ISREG(meta.st_mode)
                and meta.st_uid == os.getuid()
                and meta.st_nlink == 1
                and (
                    stat.S_IMODE(meta.st_mode) == 0o600
                    or (
                        not strict
                        and not meta.st_mode & 0o022
                        and policy.parent.stat().st_uid == os.getuid()
                        and stat.S_IMODE(policy.parent.stat().st_mode) == 0o700
                    )
                ),
                "unsafe_policy",
            )
            data = stream.read(65537)
        require(len(data) <= 65536, "invalid_policy")
        limits = Limits(**json.loads(data, object_pairs_hook=_unique_object))
    except (OSError, TypeError, ValueError, RecursionError):
        raise Halt("invalid_policy") from None
    return limits, hashlib.sha256(data).hexdigest()


def preflight(
    root,
    policy,
    symbol,
    market=None,
    *,
    minute_plan=None,
    live=None,
    quote_selection=None,
):
    """Neither path creates an execution ledger, settles orders, or calls submit."""
    from .paper_gateway import Gateway, IBQuotes, _native, endpoint

    if live is None:
        account, name, limits = _paper_setup(policy, strict=True)
    else:
        require(
            minute_plan is not None
            and (market is None or isinstance(market, pretrade_quotes.Equity)),
            "live_minute_required",
        )
        account, name, limits = live.identity
        Gateway, IBQuotes, endpoint = live.gateway, live.quotes, live.endpoint
    directory = root / "finance-state/decisions"
    path = directory / (name + ".sqlite3")
    require(
        directory.resolve().is_relative_to(root) and not path.is_symlink(),
        "unsafe_path",
    )
    source_path = directory / "decisions.sqlite3"
    require(not source_path.is_symlink(), "unsafe_path")
    if source_path.exists():
        with closing(
            sqlite3.connect(source_path.as_uri() + "?mode=ro", uri=True)
        ) as source:
            approved = _approved_minute(root, limits, source)
    else:
        approved = _approved_minute(root, limits, None)
    # Before the first decision, an absent minute cache is indistinguishable
    # from a legacy policy. An explicitly selected plan must never fall back.
    if minute_plan is not None:
        from .strategy_library import checked_file

        # pin and bind export outside the data root. Reading the cache as
        # both inputs would not verify the operator's separate copy.
        require(
            approved is not None and not minute_plan.is_relative_to(root),
            "strategy_not_verified",
        )
        try:
            selected = checked_file(minute_plan)
            if live is not None:
                require(selected.match == "historical", "live_history_required")
        except (OSError, ValueError):
            raise Halt("strategy_not_verified") from None
        require(
            selected.content_sha256 == limits.plan_sha256
            and set(limits.contracts) == {selected.instrument_id},
            "unapproved_target",
        )
    if path.exists():
        with closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True)) as db:
            require(
                db.execute(
                    "SELECT 1 FROM executions WHERE status='pending' LIMIT 1"
                ).fetchone()
                is None,
                "order_unconfirmed",
            )
            _check_window(db, limits, approved)
    if symbol is not None:
        require(symbol in limits.contracts, "unapproved_target")
    if quote_selection is not None:
        # CLI probes must check the account, binding and ledger first. Never
        # turn a missing local grant into the legacy broker-quote default.
        require(market is None, "invalid_source")
        market = pretrade_quotes.select(*quote_selection, offline=symbol is None)
    with quiet_sdk():
        _native()
        if symbol is not None:
            cid = limits.contracts[symbol]
            with ExitStack() as stack:
                gw = stack.enter_context(Gateway(account))
                _inspect(gw, limits)
                gw.prepare(symbol, cid)
                feed = (
                    market
                    if market is not None
                    else stack.enter_context(IBQuotes(account, limits.contracts))
                )
                book = feed.book(symbol)
                bid, ask = book.bid, book.ask
                require(0 < bid <= ask, "invalid_quote")
                require(
                    (ask - bid) * 10000 <= bid * limits.max_deviation_bps,
                    "price_deviation",
                )
                for price in (bid, ask):
                    tick = gw.tick_size(price)
                    require(tick > 0 and price % tick == 0, "invalid_increment")
                book.verify()
                with gw.cv:
                    require(
                        gw.confirmed
                        and not gw.failure
                        and not gw.open
                        and gw._current(),
                        "session_changed",
                    )
    return {
        "mode": "paper" if live is None else "live",
        "port": endpoint(),
        "approved": len(limits.contracts),
        "check": "account_and_book" if symbol is not None else "offline",
        "minute_plan": (
            "verified"
            if minute_plan is not None
            else "cache_only"
            if approved is not None
            else "not_checked"
        ),
        "order_permission": "unverified",
        "orders": 0,
    }


def _inspect(gateway, limits):
    gateway.check_open_orders()
    _checked_positions(gateway, limits)


def _checked_positions(gateway, limits):
    holdings = gateway.positions()
    for cid in limits.contracts.values():
        held = holdings.get(cid, 0)
        require(
            0 <= held <= limits.max_shares and int(held) == held, "unsupported_position"
        )
    return holdings


def _follow_paper(
    source,
    db,
    account,
    limits,
    follow,
    market,
    wait_for_open,
    verify_every,
    intraday,
    approved,
    *,
    live=None,
    wait_for_input=None,
    standalone=None,
):
    from .paper_gateway import Gateway, IBQuotes, endpoint, clients

    if live is not None:
        require(
            follow
            and intraday
            and approved is not None
            and (market is None or isinstance(market, pretrade_quotes.Equity)),
            "live_minute_required",
        )
        Gateway, IBQuotes = live.gateway, live.quotes
        endpoint, clients = live.endpoint, live.clients
    quote = (
        market.source
        if isinstance(market, (Snapshot, pretrade_quotes.Equity))
        else None
    )
    policy = hashlib.sha256(
        json.dumps(
            [
                {k: v for k, v in vars(limits).items() if v is not None},
                endpoint(),
                clients(),
                quote,
                wait_for_open,
                verify_every,
                intraday,
            ],
            sort_keys=True,
        ).encode()
    ).hexdigest()
    _check_window(db, limits, approved, pin=True)
    trial.setup(db, decisions=False, policy=policy)
    history = (
        _BuyHistory(db) if follow and limits.max_session_buys is not None else None
    )
    progress = trial.Progress(
        db, limits.plan_sha256, follow, source=source if approved is not None else None
    )
    seen, waiting = None, None
    retry_probe = False
    catchup_since = None
    retry_at = 0
    verify_at = 0
    offset = 0
    if live is not None:
        # An approval never releases a target from before the operator armed.
        seen = offset = checkpoint(source)
        require(_ledger_offset(db) <= offset, "checkpoint_regressed")
        verify_at = time.monotonic() + verify_every
    target_count = None
    check_started = None
    probe_offset = None
    watch_heartbeat = follow and (intraday or _has_heartbeat(source))
    try:
        while True:
            if live is not None:
                live.guard()
            probe_offset = None
            check_started = time.monotonic_ns()
            snapshot = _decision_snapshot(source) if watch_heartbeat else None
            current = snapshot[0] if snapshot else checkpoint(source)
            require(current >= offset, "checkpoint_regressed")
            offset = current
            target_count = None
            now = time.monotonic()
            if catchup_since is not None:
                require(now - catchup_since < _HEARTBEAT_SECONDS, "inactive_decision")
            if snapshot and snapshot[1] in (
                "rebuilding",
                "partial_input",
                "awaiting_time",
            ):
                # A wakeup can fall between two writes of one frame. Neither
                # a state change nor a fresh heartbeat extends the deadline.
                if catchup_since is None:
                    catchup_since = now
                    if (
                        seen is None
                        and db.execute(
                            "SELECT 1 FROM executions WHERE status='pending' LIMIT 1"
                        ).fetchone()
                    ):
                        with quiet_sdk(), Gateway(account) as gateway:
                            reconcile_pending(db, gateway)
                _check_heartbeat(snapshot, limits.plan_sha256, snapshot[1])
                progress.beat("rebuilding", seen or 0)
                (wait_for_input or time.sleep)(_FOLLOW_POLL_SECONDS)
                continue
            if snapshot and (live is not None or catchup_since is not None):
                _check_heartbeat(snapshot, limits.plan_sha256, "following")
            elif (
                snapshot and not intraday and (seen is not None or waiting is not None)
            ):
                _check_paper_heartbeat(snapshot, limits.plan_sha256)
            catchup_since = None
            if waiting == offset and now < retry_at:
                progress.beat("waiting_session", offset)
            elif seen is not None and (retry_probe or seen == offset):
                if verify_every and now >= verify_at:
                    probe_offset = seen
                    progress.beat("verifying", seen)
                    try:
                        with quiet_sdk(), Gateway(account) as gateway:
                            _inspect(gateway, limits)
                    except Halt as exc:
                        # A known idle, read-only probe can straddle the nightly
                        # reset. Do not advance or re-send any execution here.
                        if live is not None or str(exc) not in (
                            "gateway_timeout",
                            "gateway_unavailable",
                            "disconnected",
                        ):
                            raise
                        progress.beat(
                            "reconnecting", seen, result="probe_offline", count=0
                        )
                        diagnostics.execution(
                            source,
                            limits.plan_sha256,
                            seen,
                            "probe_offline",
                            started=check_started,
                        )
                        retry_probe = True
                        verify_at = time.monotonic() + 60
                    else:
                        progress.beat("following", seen, result="verified", count=0)
                        diagnostics.execution(
                            source,
                            limits.plan_sha256,
                            seen,
                            "verified",
                            started=check_started,
                        )
                        retry_probe = False
                        verify_at = time.monotonic() + verify_every
                else:
                    progress.beat("reconnecting" if retry_probe else "following", seen)
            else:
                target_count = source.execute(
                    "SELECT count(*) FROM execution_targets WHERE replay_offset=?",
                    (offset,),
                ).fetchone()[0]
                if live is not None:
                    live.check_frame(source, offset)
                progress.beat("checking", offset)
                before = db.total_changes
                try:
                    if standalone is not None:
                        standalone()
                    with quiet_sdk(), ExitStack() as stack:
                        gateway = stack.enter_context(Gateway(account))
                        feed = (
                            market
                            if market is not None
                            else stack.enter_context(
                                IBQuotes(account, limits.contracts)
                            )
                        )
                        count = paper(
                            source,
                            db,
                            limits,
                            gateway,
                            feed,
                            expected_offset=offset,
                            inspect_idle=True,
                            intraday=intraday,
                            approved=approved,
                            history=history,
                            standalone=standalone,
                        )
                except Halt as exc:
                    # Only a closed session found BEFORE any write can wait.
                    # Never retry a reservation, a recovery or an ambiguous send.
                    if not (
                        (wait_for_open or intraday)
                        and str(exc) == "outside_regular_session"
                        and db.total_changes == before
                        and not db.in_transaction
                    ):
                        raise
                    if intraday:
                        # The last closed minute is valid for indicator history.
                        # Never carry its unexecuted intent to the next session.
                        progress.beat(
                            "following",
                            offset,
                            result="closed_skip",
                            count=0,
                            targets=target_count,
                        )
                        diagnostics.execution(
                            source,
                            limits.plan_sha256,
                            offset,
                            "closed_skip",
                            0,
                            target_count,
                            check_started,
                        )
                        seen, waiting = offset, None
                        verify_at = time.monotonic() + verify_every
                    else:
                        progress.beat(
                            "waiting_session",
                            offset,
                            result="closed",
                            count=0,
                            targets=target_count,
                        )
                        diagnostics.execution(
                            source,
                            limits.plan_sha256,
                            offset,
                            "closed",
                            0,
                            target_count,
                            check_started,
                        )
                        waiting = offset
                        retry_at = time.monotonic() + 60
                else:
                    progress.beat(
                        "following" if follow else "finished",
                        offset,
                        result="checked",
                        count=count,
                        targets=target_count,
                    )
                    diagnostics.execution(
                        source,
                        limits.plan_sha256,
                        offset,
                        "checked",
                        count,
                        target_count,
                        check_started,
                        ledger=db,
                    )
                    print(
                        json.dumps(
                            {
                                "mode": "paper" if live is None else "live",
                                "venue": "ibkr",
                                "offset": offset,
                                "orders": count,
                            }
                        ),
                        flush=True,
                    )
                    seen, waiting = offset, None
                    verify_at = time.monotonic() + verify_every
            if not follow:
                return
            (wait_for_input or time.sleep)(_FOLLOW_POLL_SECONDS)
    except KeyboardInterrupt:
        if db.in_transaction:
            db.rollback()
        progress.beat("stopped", offset)
        raise
    except Exception as exc:
        # Preserve pending rows on disconnect. Do not log broker text.
        if db.in_transaction:
            db.rollback()
        reason = str(exc) if isinstance(exc, Halt) else "execution_unavailable"
        failed_at = offset if probe_offset is None else probe_offset
        progress.beat(
            "halted",
            failed_at,
            result=reason,
            targets=target_count,
            probe=probe_offset is not None,
        )
        diagnostics.execution(
            source,
            limits.plan_sha256,
            failed_at,
            reason,
            total=target_count,
            started=check_started,
            probe=probe_offset is not None,
        )
        raise


def reconcile_only(root, policy, *, live=None):
    from .paper_gateway import Gateway

    if live is None:
        account, name, _ = _paper_setup(policy, strict=True)
    else:
        account, name, _ = live.identity
        Gateway = live.gateway
    path = root / "finance-state/decisions" / (name + ".sqlite3")
    require(
        path.resolve().is_relative_to(root)
        and path.is_file()
        and not path.is_symlink(),
        "missing_paper_ledger" if live is None else "missing_live_ledger",
    )
    with (
        open(path, "rb") as lock,
        closing(sqlite3.connect(path.as_uri() + "?mode=rw", uri=True)) as db,
    ):
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        db.execute("PRAGMA synchronous=FULL")
        with quiet_sdk(), Gateway(account) as gateway:
            reconcile_pending(db, gateway)
        return {
            "mode": "paper" if live is None else "live",
            "check": "reconciled",
            "orders": 0,
        }


def run(
    root,
    policy,
    follow,
    *,
    market=None,
    venue=None,
    wait_for_open=False,
    intraday=False,
    verify_every=0,
    strict=False,
    wait_for_input=None,
):
    directory = root / "finance-state/decisions"
    source_path = directory / "decisions.sqlite3"
    require(
        directory.resolve().is_relative_to(root) and not source_path.is_symlink(),
        "unsafe_path",
    )
    mode = "paper" if policy is not None else "simulate"
    venue = venue or ("ibkr" if policy is not None else "local")
    require(re.fullmatch(r"[a-z][a-z0-9_]{0,31}", venue), "invalid_venue")
    name = mode
    if policy is None:
        if venue != "local":
            name += "-venue-" + venue
        if market is not None:
            name += "-book"
    else:
        require(venue == "ibkr", "unsupported_venue")
    account = ""
    limits = None
    if policy is not None:
        account, name, limits = _paper_setup(policy, strict=strict)
    require(
        not (wait_for_open or verify_every or intraday)
        or (follow and limits is not None),
        "paper_follow_required",
    )
    if intraday:
        require(
            not wait_for_open
            and limits is not None
            and limits.max_signal_age_seconds <= 180,
            "intraday_policy_required",
        )
    require(verify_every == 0 or 60 <= verify_every <= 3600, "invalid_probe_interval")
    path = directory / (name + ".sqlite3")
    require(not path.is_symlink(), "unsafe_path")
    with (
        closing(sqlite3.connect(source_path.as_uri() + "?mode=ro", uri=True)) as source,
        open(path, "ab") as lock,
        closing(sqlite3.connect(path)) as db,
        localcontext() as ctx,
    ):
        ctx.prec = 80
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        initialize(db)
        if limits is not None:
            approved = _approved_minute(root, limits, source)
            require(approved is None or intraday, "minute_policy_required")
            _follow_paper(
                source,
                db,
                account,
                limits,
                follow,
                market,
                wait_for_open,
                verify_every,
                intraday,
                approved,
                wait_for_input=wait_for_input,
                standalone=lambda: require_standalone(root, "paper"),
            )
            return
        seen = None
        while True:
            offset = checkpoint(source)
            if seen != offset:
                count = simulate(source, db, market, venue, end=offset)
                print(
                    json.dumps(
                        {
                            "mode": mode,
                            "venue": venue,
                            "offset": offset,
                            "orders": count,
                        }
                    ),
                    flush=True,
                )
                seen = offset
            if not follow:
                return
            (wait_for_input or time.sleep)(_FOLLOW_POLL_SECONDS)


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("--mode", choices=("simulate", "paper"), default="simulate")
    parser.add_argument("--policy", type=Path)
    parser.add_argument(
        "--minute-plan",
        type=Path,
        help="require this exact verified private minute plan during --check or --probe",
    )
    parser.add_argument("--venue", help="simulation venue name, or ibkr for paper")
    parser.add_argument(
        "--quote-file",
        type=Path,
        help="absolute private EQUS.MINI grant or external BBO snapshot",
    )
    parser.add_argument(
        "--quote-source",
        help="equs-mini (Paper default), ibkr-frozen (rollback), or simulation snapshot publisher",
    )
    parser.add_argument("--follow", action="store_true")
    action = parser.add_mutually_exclusive_group()
    action.add_argument(
        "--check",
        action="store_true",
        help="validate Paper settings and installed SDK offline, never submit",
    )
    action.add_argument(
        "--probe",
        metavar="SYMBOL",
        help="read the Paper account, contract and quote, never submit",
    )
    action.add_argument(
        "--reconcile-only",
        action="store_true",
        help="settle pending Paper references without submitting new orders",
    )
    session = parser.add_mutually_exclusive_group()
    session.add_argument(
        "--intraday",
        action="store_true",
        help="IB minute follow only. Skip closed-session targets permanently.",
    )
    session.add_argument(
        "--wait-for-open",
        action="store_true",
        help="in Paper follow mode, wait on pre-submit closed sessions only",
    )
    parser.add_argument(
        "--verify-every",
        type=int,
        default=0,
        metavar="SECONDS",
        help="optional read-only account check while following (60-3600)",
    )
    args = parser.parse_args()
    checking = args.check or args.probe is not None or args.reconcile_only
    if args.minute_plan is not None and not (args.check or args.probe is not None):
        parser.error("--minute-plan requires --check or --probe")
    if checking and (
        args.mode != "paper"
        or args.follow
        or args.wait_for_open
        or args.verify_every
        or args.intraday
    ):
        parser.error("Paper checks cannot be combined with execution or follow options")
    if (args.wait_for_open or args.verify_every or args.intraday) and not (
        args.mode == "paper" and args.follow
    ):
        parser.error("session options and --verify-every require --mode paper --follow")
    if (args.mode == "paper") != (args.policy is not None):
        parser.error("--policy is required only in paper mode")
    if args.mode == "simulate" and (args.quote_file is None) != (
        args.quote_source is None
    ):
        parser.error("--quote-file and --quote-source must be provided together")
    try:
        os.umask(0o077)
        root = Path(os.environ.get("FERTILE_DATA_ROOT", ""))
        require(root.is_absolute() and root.is_dir(), "invalid_data_root")
        if checking:
            require(args.venue in (None, "ibkr"), "unsupported_venue")
            if args.reconcile_only:
                result = reconcile_only(root.resolve(), args.policy)
            else:
                result = preflight(
                    root.resolve(),
                    args.policy,
                    args.probe,
                    minute_plan=args.minute_plan,
                    quote_selection=(args.quote_source, args.quote_file),
                )
            print(json.dumps(result), flush=True)
            return 0
        market = (
            pretrade_quotes.select(args.quote_source, args.quote_file)
            if args.mode == "paper"
            else Snapshot(args.quote_file, args.quote_source)
            if args.quote_file is not None
            else None
        )
        root = root.resolve()
        with file_waiter(
            root / "finance-state/decisions/decisions.sqlite3" if args.follow else None
        ) as wait:
            run(
                root,
                args.policy,
                args.follow,
                market=market,
                venue=args.venue,
                wait_for_open=args.wait_for_open,
                intraday=args.intraday,
                verify_every=args.verify_every,
                strict=True,
                wait_for_input=wait,
            )
        return 0
    except Halt as exc:
        print(str(exc), file=sys.stderr)
    except Exception:
        print("execution_unavailable", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
