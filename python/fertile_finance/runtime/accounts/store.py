"""Transactional per-account journals. Only the two bounded views are served."""

from collections import defaultdict
from contextlib import contextmanager, closing
from dataclasses import asdict, replace
from decimal import localcontext
import fcntl
import os
import secrets
from pathlib import Path
import sqlite3
import stat

from ...domain.accounting import (
    DAY,
    EXTERNAL,
    dec,
    derived,
    excursions,
    ZERO,
    ensure,
    fmt,
    match_book,
    maybe,
    token,
)
from .inputs import annotations, encode, from_fill, from_movement, supplement, unpack
from . import ibkr, paper, report
from .. import diagnostics

HISTORY_LIMIT = 1500

SCHEMA = """
PRAGMA journal_mode=WAL;
PRAGMA synchronous=FULL;
PRAGMA trusted_schema=OFF;
CREATE TABLE IF NOT EXISTS sources(
 id TEXT PRIMARY KEY, scope TEXT NOT NULL, subject TEXT NOT NULL UNIQUE,
 initial INTEGER NOT NULL, last INTEGER NOT NULL, seeds TEXT NOT NULL, transfers TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS backfill(
 id TEXT PRIMARY KEY, scope TEXT NOT NULL, subject TEXT NOT NULL UNIQUE,
 next_ms INTEGER NOT NULL, warnings TEXT NOT NULL, selection TEXT NOT NULL, since_ms INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS coverage(id TEXT PRIMARY KEY, selection TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS entries(
 id TEXT NOT NULL, kind TEXT NOT NULL, ref TEXT NOT NULL, record TEXT NOT NULL,
 PRIMARY KEY(id,kind,ref)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS cash_coverage(
 id TEXT NOT NULL, start_ms INTEGER NOT NULL, end_ms INTEGER NOT NULL,
 PRIMARY KEY(id,start_ms,end_ms)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS valuations(
 id TEXT NOT NULL, day INTEGER NOT NULL, stamp INTEGER NOT NULL, equity TEXT, unrealized TEXT,
 PRIMARY KEY(id,day)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS marks(
 id TEXT NOT NULL, symbol TEXT NOT NULL, bucket TEXT NOT NULL, stamp INTEGER NOT NULL, value TEXT NOT NULL,
 PRIMARY KEY(id,symbol,bucket,stamp)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS marks_retention ON marks(id,stamp);
CREATE TABLE IF NOT EXISTS price_windows(
 id TEXT NOT NULL, symbol TEXT NOT NULL, bucket TEXT NOT NULL, opened INTEGER NOT NULL,
 closed INTEGER NOT NULL, low TEXT, high TEXT, samples INTEGER NOT NULL,
 PRIMARY KEY(id,symbol,bucket,opened,closed)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS account_configuration(
 singleton INTEGER PRIMARY KEY CHECK(singleton=1), generation TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS account_view(
 id TEXT PRIMARY KEY, scope TEXT NOT NULL, ordinal INTEGER NOT NULL, active INTEGER NOT NULL,
 refreshed INTEGER NOT NULL, interval_sec INTEGER NOT NULL, payload TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS activity_view(
 id TEXT NOT NULL, kind TEXT NOT NULL, event_id TEXT NOT NULL, at_ms INTEGER NOT NULL,
 symbol TEXT, strategy TEXT, payload TEXT NOT NULL, PRIMARY KEY(id,kind,event_id)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS account_page ON activity_view(id,kind,at_ms DESC,event_id DESC);
"""


def private_dir(root: Path, *, create=True):
    ensure(
        root.is_absolute() and root.resolve() == root and root.is_dir(), "unsafe_root"
    )
    store = root / "private-accounts"
    if create:
        store.mkdir(mode=0o700, exist_ok=True)
    elif not os.path.lexists(store):
        return store
    st = store.lstat()
    ensure(
        stat.S_ISDIR(st.st_mode)
        and stat.S_IMODE(st.st_mode) == 0o700
        and st.st_uid == os.getuid(),
        "unsafe_root",
    )
    return store


def check_storage(root):
    folder = private_dir(root, create=False)
    for suffix in ("", "-wal", "-shm", "-journal"):
        child = folder / ("ledger.sqlite3" + suffix)
        if child.exists() or child.is_symlink():
            meta = child.lstat()
            ensure(
                stat.S_ISREG(meta.st_mode)
                and meta.st_uid == os.getuid()
                and meta.st_nlink == 1
                and stat.S_IMODE(meta.st_mode) == 0o600,
                "unsafe_ledger",
            )
            if not suffix and meta.st_size:
                fd = os.open(child, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
                try:
                    ensure(
                        os.pread(fd, 16, 0) == b"SQLite format 3\x00", "unsafe_ledger"
                    )
                finally:
                    os.close(fd)
    return folder


@contextmanager
def writer(root):
    folder = private_dir(root)
    check_storage(root)
    path = folder / "ledger.sqlite3"
    # Keep the process lock off the SQLite inode.
    lock = os.open(folder, os.O_RDONLY | os.O_NOFOLLOW | os.O_DIRECTORY)
    try:
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        if not path.exists():
            os.close(
                os.open(path, os.O_RDWR | os.O_NOFOLLOW | os.O_CREAT | os.O_EXCL, 0o600)
            )
        with closing(sqlite3.connect(path, timeout=2)) as db:
            db.row_factory = sqlite3.Row
            db.executescript(SCHEMA)
            yield db
    finally:
        os.close(lock)


def binding(plan):
    # A change of identity or configuration hides the old view until reverified.
    # The sources table separately binds the immutable broker user id.
    source = ""
    if plan.source == "ibkr":
        source = plan.ibkr_account or os.environ.get("IB_ALLOWED_ACCOUNT", "")
    return token(
        plan.scope,
        os.environ.get("FINANCE_ACCOUNTS_GENERATION", ""),
        source,
        encode(plan.options),
        plan.credentials.get("address", plan.credentials.get("api_key", "")),
    )


def new_view(plan):
    # A random, public view identifier. Never publish the private binding,
    # which incorporates the provider identity and configuration.
    return dict(report.unavailable(plan), view_id=secrets.token_hex(16))


def configure(db, plans, interval):
    with db:
        generation = os.environ.get("FINANCE_ACCOUNTS_GENERATION", "")
        ensure(
            not generation
            or len(generation) == 64
            and all(c in "0123456789abcdef" for c in generation),
            "invalid_configuration",
        )
        db.execute(
            "INSERT OR REPLACE INTO account_configuration VALUES (1,?)", (generation,)
        )
        db.execute("UPDATE account_view SET active=0")
        for index, plan in enumerate(plans):
            # Never expose a past account as a result for a new configuration.
            db.execute(
                """INSERT INTO account_view VALUES (?,?,?,1,0,?,?)
                ON CONFLICT(id) DO UPDATE SET ordinal=excluded.ordinal,active=1,interval_sec=excluded.interval_sec,
                refreshed=CASE WHEN scope=excluded.scope THEN refreshed ELSE 0 END,
                payload=CASE WHEN scope=excluded.scope THEN payload ELSE excluded.payload END, scope=excluded.scope""",
                (
                    plan.name,
                    binding(plan),
                    index,
                    interval,
                    encode(new_view(plan)),
                ),
            )
        # A revoked, then restored channel must obtain a fresh view first.
        db.execute("UPDATE account_view SET scope='' WHERE active=0")


def failure(db, plan, at, reason):
    with db:
        result = db.execute(
            "SELECT payload FROM account_view WHERE id=?", (plan.name,)
        ).fetchone()
        summary = unpack(result[0])
        if reason in (
            "account_mismatch",
            "source_changed",
            "duplicate_account",
            "read_only_required",
            "unsafe_file",
            "permissions",
            "currency_mismatch",
            "unsupported_margin",
        ):
            summary = new_view(plan)
        summary["state"] = "error"
        summary["failure"] = reason
        db.execute(
            "UPDATE account_view SET refreshed=?,payload=? WHERE id=?",
            (at, encode(summary), plan.name),
        )


def selection(plan):
    # Credentials may rotate, the economic account and history request must match.
    return token(
        plan.scope, plan.start, encode(sorted(plan.options.get("symbols", ())))
    )


def start_time(db, plan, now):
    page = db.execute(
        "SELECT next_ms,scope,selection,since_ms FROM backfill WHERE id=?", (plan.name,)
    ).fetchone()
    if page and page["scope"] == plan.scope:
        if page["selection"] != selection(plan):
            return min(page["since_ms"], now - plan.start)
        return page["next_ms"]
    row = db.execute("SELECT last FROM sources WHERE id=?", (plan.name,)).fetchone()
    if not row:
        return now - plan.start
    # Redownload the trailing day to pick up late fees and settlement updates.
    overlap = min(now, row["last"]) - min(DAY, plan.start)
    if plan.source.startswith("binance_"):
        prior = db.execute(
            "SELECT selection FROM coverage WHERE id=?", (plan.name,)
        ).fetchone()
        if not prior or prior[0] != selection(plan):
            return min(overlap, now - plan.start)
    return overlap


def _binding_check(db, plan, subject):
    # Neither a different alias nor a credential change may adopt a partial import.
    for row in db.execute(
        """SELECT id,scope,subject FROM sources WHERE id=? OR subject=?
        UNION ALL SELECT id,scope,subject FROM backfill WHERE id=? OR subject=?""",
        (plan.name, subject, plan.name, subject),
    ):
        ensure(row["id"] == plan.name, "duplicate_account")
        ensure(row["subject"] == subject, "source_changed")
        if row["scope"] != plan.scope:
            # A later attestation can resolve an unknown managed IB type, but
            # may never change the subject, currency, mode or an existing type.
            ensure(
                plan.source == "ibkr"
                and plan.ibkr_account is not None
                and plan.kind in ("cash", "margin")
                and row["scope"] == replace(plan, kind="unknown").scope,
                "source_changed",
            )


def stage(db, plan, page):
    """Persist validated facts and the resume point without publishing partial figures."""
    with db:
        db.execute("BEGIN IMMEDIATE")
        _binding_check(db, plan, page.subject)
        row = db.execute("SELECT * FROM backfill WHERE id=?", (plan.name,)).fetchone()
        same = row and row["selection"] == selection(plan)
        ensure(
            0 < page.start <= page.until
            and (
                not row
                or (same and row["next_ms"] == page.start)
                or (not same and page.start <= row["since_ms"])
            ),
            "invalid_time",
        )
        warnings = set(unpack(row["warnings"])) if row else set()
        warnings.update(page.warnings)
        for kind, facts in (("fill", page.fills), ("flow", page.moves)):
            for entry in facts:
                _put(db, plan, kind, entry)
        db.execute(
            """INSERT INTO backfill VALUES (?,?,?,?,?,?,?)
            ON CONFLICT(id) DO UPDATE SET next_ms=excluded.next_ms, warnings=excluded.warnings, selection=excluded.selection,since_ms=excluded.since_ms""",
            (
                plan.name,
                plan.scope,
                page.subject,
                page.until + 1,
                encode(sorted(warnings)),
                selection(plan),
                row["since_ms"] if same else page.start,
            ),
        )


def _put(db, plan, kind, entry):
    name = plan.name
    body = encode(asdict(entry))
    key = (name, kind, entry.key)
    old = db.execute(
        "SELECT record FROM entries WHERE id=? AND kind=? AND ref=?", key
    ).fetchone()
    if old:
        if body == old[0]:
            return
        if kind == "flow":
            before = from_movement(unpack(old[0]))
            # A credited Binance deposit may later obtain a completion
            # timestamp. Keep the time at which credit was first recognized.
            ensure(
                before == entry
                or (
                    plan.source == "binance_spot"
                    and entry.category == "deposit"
                    and before == replace(entry, at=before.at)
                ),
                "conflicting_record",
            )
            return
        previous = from_fill(unpack(old[0]))
        original = previous
        if plan.source == "ibkr":
            item = previous.instrument
            if item.asset in ("stock", "etf", "other") and entry.instrument.asset in (
                "stock",
                "etf",
                "other",
            ):
                item = replace(item, asset=entry.instrument.asset)
            previous = replace(
                previous, instrument=replace(item, sector=entry.instrument.sector)
            )
        if previous.revision > entry.revision:
            return
        if previous.revision == entry.revision:
            # A later commission report can fill a gap. A delayed execution
            # replay without a fee can never erase a known charge.
            merged_order = previous.order or entry.order
            ensure(
                previous.order in (None, merged_order)
                and entry.order in (None, merged_order)
                and replace(
                    previous,
                    order=merged_order,
                    fee=None,
                    inventory_fee=ZERO,
                    fee_currency=entry.fee_currency,
                )
                == replace(entry, order=merged_order, fee=None, inventory_fee=ZERO)
                and (
                    previous.fee is None
                    or entry.fee is None
                    or (
                        entry.fee == previous.fee
                        and entry.fee_currency == previous.fee_currency
                        and entry.inventory_fee == previous.inventory_fee
                    )
                ),
                "conflicting_record",
            )
            combined = replace(
                previous if previous.fee is not None or entry.fee is None else entry,
                order=merged_order,
            )
            if combined == original:
                return
            body = encode(asdict(combined))
        else:
            ensure(
                previous.instrument.key == entry.instrument.key, "conflicting_record"
            )
    db.execute("INSERT OR REPLACE INTO entries VALUES(?,?,?,?)", (*key, body))


def _ordered_hyperliquid(fills):
    # The venue's tid is a trade identity, not a sequence. At a given
    # millisecond accept only a unique chain of explicitly reported balances.
    groups = defaultdict(list)
    for f in fills:
        groups[f.instrument.key, f.at, f.opening].append(f)
    for rows in groups.values():
        if len(rows) > 1:
            edges = {f.before: f for f in rows}
            ensure(None not in edges and len(edges) == len(rows), "ambiguous_sequence")
            valid = {}
            for qty in ("quantity", "change"):
                ends = {f.before + getattr(f, qty) for f in rows}
                starts = edges.keys() - ends
                if len(starts) != 1:
                    continue
                step = next(iter(starts))
                ordered = []
                left = dict(edges)
                while step in left:
                    f = left.pop(step)
                    ordered.append(f)
                    step += getattr(f, qty)
                if not left:
                    valid[tuple(f.key for f in ordered)] = ordered
            ensure(len(valid) == 1, "ambiguous_sequence")
            rows = next(iter(valid.values()))
        for sequence, f in enumerate(rows):
            yield replace(
                f,
                sequence=sequence,
                before=None if f.instrument.asset == "spot" else f.before,
            )


def _journals(db, plan, batch):
    for f in batch.fills:
        _put(db, plan, "fill", f)
    for m in batch.moves:
        _put(db, plan, "flow", m)
    fills = []
    moves = []
    current = (
        {
            x.instrument.key: x.instrument
            for x in (*batch.fills, *batch.balance.positions)
        }
        if plan.source == "ibkr"
        else {}
    )
    for kind, body in db.execute(
        "SELECT kind,record FROM entries WHERE id=?", (plan.name,)
    ):
        if kind == "fill":
            fill = from_fill(unpack(body))
            if plan.source == "ibkr":
                item = fill.instrument
                symbol = item.stock_symbol or item.symbol.rpartition(":")[0]
                stock = item.stock_symbol is not None or item.asset in ("stock", "etf")
                asset, sector = plan.attributes(
                    symbol, "stock" if stock else item.asset
                )
                if not stock:
                    asset = item.asset
                recent = current.get(item.key)
                if recent is not None:
                    sector = recent.sector
                    if stock and (
                        recent.stock_symbol is not None
                        or recent.asset in ("stock", "etf")
                    ):
                        asset = recent.asset
                fill = replace(
                    fill, instrument=replace(item, asset=asset, sector=sector)
                )
            fills.append(fill)
        else:
            moves.append(from_movement(unpack(body)))
    if plan.source.startswith("hyperliquid"):
        fills = list(_ordered_hyperliquid(fills))
    # Never break a financially significant tie using a hash of the ID.
    ensure(
        len({(f.instrument.key, f.at, f.opening, f.sequence) for f in fills})
        == len(fills),
        "ambiguous_sequence",
    )
    fills.sort(key=lambda f: (f.at, f.sequence, f.key))
    moves.sort(key=lambda m: (m.at, m.key))
    return fills, moves


def _seed(anchor, fills, adjustments):
    # Preserve the observed first snapshot. Rebuild only its earlier history
    # as late fills arrive; never rebase to a subsequent mismatching balance.
    inventory = defaultdict(lambda: ZERO)
    for symbol, bucket, value in anchor["positions"]:
        inventory[symbol, bucket] += dec(value)
    for f in fills:
        if f.at <= anchor["at"]:
            inventory[f.instrument.key] -= f.change
    for at, key, qty in adjustments:
        if at <= anchor["at"]:
            inventory[key] -= qty
    opening = {f.instrument.key for f in fills if f.opening}
    return {k: v for k, v in inventory.items() if v and k not in opening}


class _History:
    """Reduce only a newly closed lot's time window, then keep its extrema.

    A repeated projection does not scan months of prices for every open
    position. Cached extrema are independent of quantity or fee corrections.
    """

    def __init__(self, db, name, at):
        self.db = db
        self.name = name
        self.at = at

    def excursions(self, entry, closing, qty):
        if not entry:
            return None, None, 0
        key = (self.name, *entry.instrument.key, entry.at, closing.at)
        cached = self.db.execute(
            """SELECT low,high,samples FROM price_windows
            WHERE id=? AND symbol=? AND bucket=? AND opened=? AND closed=?""",
            key,
        ).fetchone()
        if cached:
            return excursions(entry, qty, maybe(cached[0]), maybe(cached[1]), cached[2])
        low = high = None
        samples = 0
        for (value,) in self.db.execute(
            """SELECT value FROM marks
                WHERE id=? AND symbol=? AND bucket=? AND stamp BETWEEN ? AND ?""",
            key,
        ):
            price = dec(value)
            samples += 1
            low = price if low is None else min(low, price)
            high = price if high is None else max(high, price)
        # Samples have monotone timestamps. The last timestamp can still
        # be refreshed until at least one newer snapshot has been committed.
        if closing.at < self.at:
            self.db.execute(
                "INSERT INTO price_windows VALUES(?,?,?,?,?,?,?,?)",
                (*key, fmt(low), fmt(high), samples),
            )
        return excursions(entry, qty, low, high, samples)


def _observations(db, plan, balance, fills, warnings):
    name = plan.name
    at = balance.at
    stamp = (name, at, fmt(balance.equity), fmt(balance.unrealized))
    db.execute("INSERT OR IGNORE INTO valuations VALUES(?,-1,?,?,?)", stamp)
    db.execute(
        "UPDATE valuations SET equity=?,unrealized=? WHERE id=? AND day=-1 AND stamp=?",
        (*stamp[2:], name, at),
    )
    db.execute(
        "INSERT OR REPLACE INTO valuations VALUES(?,?,?,?,?)",
        (name, at // DAY, *stamp[1:]),
    )
    points = [
        (t, maybe(v), maybe(u))
        for t, v, u in db.execute(
            "SELECT DISTINCT stamp,equity,unrealized FROM valuations WHERE id=? ORDER BY stamp DESC LIMIT ?",
            (name, HISTORY_LIMIT + 1),
        )
    ]
    if len(points) > HISTORY_LIMIT:
        points = points[:HISTORY_LIMIT]
        warnings.add("history_window")
    points.reverse()
    db.executemany(
        "INSERT OR REPLACE INTO marks VALUES(?,?,?,?,?)",
        [
            (name, *p.instrument.key, at, fmt(p.mark))
            for p in balance.positions
            if p.mark is not None
        ],
    )
    # Keep a bounded, sampled 90-day range. All money events stay in the journal.
    db.execute("DELETE FROM marks WHERE id=? AND stamp<?", (name, at - 90 * DAY))
    keys = {f.instrument.key for f in fills}
    history = _History(db, name, at)
    if any(f.at < at - 90 * DAY for f in fills):
        warnings.add("marks_window")
    return points, {k: history for k in keys}


def _marks_and_positions(balance, book):
    # Derive a position cost for spot only if every remaining lot has a known basis.
    items = []
    for p in balance.positions:
        q = book.pending.get(p.instrument.key, ())
        if (
            p.instrument.asset == "spot"
            and p.cost is None
            and q
            and p.quantity > 0
            and p.instrument.key not in book.differences
            and all(lot.fill for lot in q)
        ):
            basis = sum((lot.fill.price * lot.remaining for lot in q), ZERO)
            p = replace(
                p,
                cost=derived(basis / p.quantity),
                unrealized=(
                    derived(p.value - basis * p.instrument.multiplier)
                    if p.unrealized is None and p.value is not None
                    else p.unrealized
                ),
            )
        items.append(p)
    pl = balance.unrealized
    if (
        pl is None
        and items
        and all(
            p.instrument.currency == balance.currency and p.unrealized is not None
            for p in items
        )
    ):
        pl = sum((p.unrealized for p in items if p.unrealized is not None), ZERO)
    return replace(balance, positions=items, unrealized=pl)


def _render(db, plan, batch, root, now):
    row = db.execute("SELECT * FROM sources WHERE id=?", (plan.name,)).fetchone()
    _binding_check(db, plan, batch.subject)
    if row:
        ensure(row["last"] <= batch.balance.at, "regressed_snapshot")
    ensure(batch.balance.currency == plan.currency, "currency_mismatch")
    ensure(batch.balance.at <= now + 10_000, "future_snapshot")
    warnings = set(batch.warnings)
    page = db.execute("SELECT * FROM backfill WHERE id=?", (plan.name,)).fetchone()
    if page:
        ensure(page["next_ms"] <= batch.balance.at, "regressed_snapshot")
        start = batch.history_start
        ensure(
            start is not None
            and (
                start == page["next_ms"]
                if page["selection"] == selection(plan)
                else start <= page["since_ms"]
            ),
            "history_limit",
        )
        warnings.update(unpack(page["warnings"]))
        db.execute("DELETE FROM backfill WHERE id=?", (plan.name,))
    if plan.source.startswith("binance_"):
        db.execute(
            "INSERT OR REPLACE INTO coverage VALUES (?,?)", (plan.name, selection(plan))
        )
    fills, moves = _journals(db, plan, batch)
    at = batch.balance.at
    ensure(
        not any(f.at > at for f in fills) and not any(m.at > at for m in moves),
        "future_snapshot",
    )
    transfers = dict(unpack(row["transfers"])) if row else {}
    transfers.update(batch.transfers)
    adjustments = [
        (m.at, (transfers[m.currency], "net"), m.amount)
        for m in moves
        if m.currency in transfers and m.category in EXTERNAL | {"commission"}
    ]
    # Charges paid from a third token (e.g. a fee discount) also reduce
    # wallet inventory. Their quote-currency value remains explicitly unknown.
    adjustments.extend(
        (f.at, (transfers[f.fee_currency], "net"), -f.fee)
        for f in fills
        if f.instrument.asset == "spot"
        and f.fee
        and not f.inventory_fee
        and f.fee_currency != f.instrument.currency
        and f.fee_currency in transfers
    )
    anchor = (
        unpack(row["seeds"])
        if row
        else dict(
            at=at,
            positions=[
                [*p.instrument.key, fmt(p.quantity)] for p in batch.balance.positions
            ],
        )
    )
    seeds = _seed(anchor, fills, adjustments)
    # A later private opening statement can replace an inferred basis exactly.
    for key in {f.instrument.key for f in fills if f.opening}:
        seeds.pop(key, None)
    if seeds:
        warnings.add("initial_holdings")
    if any(m.category == "adjustment" for m in moves):
        warnings.add("unclassified_flow")
    if any(
        m.currency != plan.currency and m.category in EXTERNAL for m in moves
    ) or any(
        p.quantity and p.instrument.currency != plan.currency
        for p in batch.balance.positions
    ):
        warnings.add("foreign_currency")
    first = min([at, *(f.at for f in fills), *(m.at for m in moves)])
    if row:
        first = min(row["initial"], first)
    db.execute(
        "INSERT OR REPLACE INTO sources VALUES(?,?,?,?,?,?,?)",
        (
            plan.name,
            plan.scope,
            batch.subject,
            first,
            at,
            encode(anchor),
            encode(transfers),
        ),
    )
    orders = []
    comparison = None
    if plan.source == "ibkr" and plan.options.get("reconcile_paper"):
        try:
            local = paper.load(root, ibkr.identity(plan)[0])
        except (OSError, sqlite3.Error, ValueError, KeyError):
            warnings.add("paper_ledger")
        else:
            fills, orders, comparison = paper.reconcile(
                fills, local, batch.balance.positions, warnings
            )
    notes = annotations(plan)
    for i, f in enumerate(fills):
        if f.order in notes:
            strategy, group, ref = notes[f.order]
            fills[i] = replace(
                f,
                strategy=strategy or f.strategy,
                group=group or f.group,
                reference=f.reference if f.reference is not None else ref,
            )
    points, marks = _observations(db, plan, batch.balance, fills, warnings)
    book = match_book(
        fills, moves, batch.balance.positions, seeds, marks, spot_transfers=adjustments
    )
    balance = _marks_and_positions(batch.balance, book)
    if balance.unrealized != batch.balance.unrealized:
        db.execute(
            "UPDATE valuations SET unrealized=? WHERE id=? AND stamp=?",
            (fmt(balance.unrealized), plan.name, at),
        )
        points[-1] = (at, balance.equity, balance.unrealized)
    db.executemany(
        "INSERT OR IGNORE INTO cash_coverage VALUES (?,?,?)",
        ((plan.name, a, b) for a, b in batch.cash_coverage),
    )
    intervals = []
    for start, end in db.execute(
        "SELECT start_ms,end_ms FROM cash_coverage WHERE id=? ORDER BY start_ms",
        (plan.name,),
    ):
        if intervals and start <= intervals[-1][1] + 1:
            intervals[-1] = (intervals[-1][0], max(intervals[-1][1], end))
        else:
            intervals.append((start, end))
    return report.project(
        plan,
        balance,
        points,
        fills,
        moves,
        book,
        orders,
        comparison,
        warnings,
        first,
        intervals,
    )


def _bounded_view(summary):
    """Keep account totals, bands and journal complete for high-cardinality histories."""
    target = 480_000
    rows = summary["statistics"]
    base = [r for r in rows if r["dimension"] in {"all", "band", "asset"}]
    parts = [r for r in rows if r["dimension"] not in {"all", "band", "asset"}]
    if len(rows) < 500:
        body = encode(summary)
        if len(body) <= target:
            return body
    summary["statistics"] = base
    budget = target - len(encode(summary)) - 32
    # Prioritize frequently traded names and put a cap on each high-cardinality
    # dimension so that long option histories cannot crowd out strategy data.
    seen = defaultdict(int)
    for row in sorted(
        parts, key=lambda x: (-x["trades"], x["dimension"], x["name"], x["currency"])
    ):
        dimension = row["dimension"]
        limit = {"day": 90, "symbol": 500}.get(dimension, 200)
        if seen[dimension] >= limit:
            continue
        cost = 1 + len(encode(row))
        if cost > budget:
            break
        budget -= cost
        seen[dimension] += 1
        base.append(row)
    if len(base) < len(rows):
        summary["issues"] = sorted(set(summary["issues"]) | {"statistics_window"})
    return encode(summary)


def commit(db, plan, batch, root, now, *, current=None) -> dict:
    """Commit facts, derived views and watermark together or leave the old cut intact."""
    batch = supplement(plan, batch)
    with db, localcontext() as context:
        context.prec = 80
        db.execute("BEGIN IMMEDIATE")
        summary, activity = _render(db, plan, batch, root, now)
        view = db.execute(
            "SELECT json_extract(payload,'$.view_id') FROM account_view WHERE id=? AND scope=?",
            (plan.name, binding(plan)),
        ).fetchone()
        summary["view_id"] = view[0] if view and view[0] else secrets.token_hex(16)
        body = _bounded_view(summary)
        ensure(len(body) <= 3_000_000, "response_limit")
        changed = []
        if diagnostics.mode() != "normal":
            previous = {
                k: body
                for k, body in db.execute(
                    "SELECT event_id,payload FROM activity_view WHERE id=? AND kind='order'",
                    (plan.name,),
                )
            }
            changed = [
                row
                for row in activity
                if row["kind"] == "order"
                and previous.get(row["event_id"]) != encode(row)
            ]
        # A correction can replace a previously matched lot. Remove only
        # obsolete keys, and keep unchanged records out of the WAL.
        keys = {(a["kind"], a["event_id"]) for a in activity}
        ensure(len(keys) == len(activity), "duplicate_key")
        stale = [
            (plan.name, k, i)
            for k, i in db.execute(
                "SELECT kind,event_id FROM activity_view WHERE id=?", (plan.name,)
            )
            if (k, i) not in keys
        ]
        db.executemany(
            "DELETE FROM activity_view WHERE id=? AND kind=? AND event_id=?", stale
        )
        db.executemany(
            """INSERT INTO activity_view VALUES (?,?,?,?,?,?,?)
            ON CONFLICT(id,kind,event_id) DO UPDATE SET
              at_ms=excluded.at_ms,symbol=excluded.symbol,strategy=excluded.strategy,payload=excluded.payload
            WHERE activity_view.payload!=excluded.payload""",
            (
                (
                    plan.name,
                    a["kind"],
                    a["event_id"],
                    a["at_ms"],
                    a.get("symbol"),
                    a.get("strategy"),
                    encode(a),
                )
                for a in activity
            ),
        )
        db.execute(
            "UPDATE account_view SET payload=?,refreshed=?,scope=? WHERE id=?",
            (body, now, binding(plan), plan.name),
        )
        if current is not None:
            ensure(current(), "snapshot_changed")
    if comparison := summary.get("reconciliation"):
        diagnostics.log(
            "reconciliation",
            "checked",
            count=comparison["confirmed"],
            total=comparison["orders"],
        )
    for row in changed:
        diagnostics.log("reconciliation", row["check"], trace=row["trace"])
    return summary
