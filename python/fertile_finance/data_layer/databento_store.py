"""EQUS sessions have their own immutable identities, separate from minutes-v1."""

from contextlib import closing, contextmanager
from datetime import date, datetime, timezone
from functools import lru_cache
import hmac
import os
from io import BytesIO
from pathlib import Path
import sqlite3
from time import time_ns

from ..core.epoch import unix_nanos
from ..core.market_protocol import DecimalText
from .databento_hot import SECOND, integer, ohlcv, validate_dataset
from .equity_products import (
    CHANNEL as CHANNEL,
    MINI as MINI,
    START as START,
    SUMMARY as SUMMARY,
)
from .history_archive import History
from .history_partitions import (
    MINUTE,
    VERSION,
    Partition,
    Series,
    canonical,
    document,
    minute_sequence,
    sessions,
)
from .history_storage import directory, external
from .ingest_minutes import NY, session_for, stamp
from .ingest_universe import SYMBOL, listing, table

STORE = "databento-v1.sqlite"
DAY = 86400 * SECOND

SCHEMA = """
CREATE TABLE IF NOT EXISTS definitions (
 symbol TEXT, since TEXT, until_day TEXT, available INTEGER, version TEXT,
 venue TEXT, asset TEXT, signature BLOB, PRIMARY KEY(symbol,since,available)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS actions (
 symbol TEXT, day TEXT, action TEXT, available INTEGER, version TEXT, factor TEXT,
 signature BLOB, PRIMARY KEY(symbol,day,action,version)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS received (
 feed TEXT, day TEXT, symbol TEXT, venue TEXT, asset TEXT, definition TEXT,
 instrument INTEGER, expected INTEGER, bound_ns INTEGER, actual INTEGER DEFAULT 0, archive TEXT,
 PRIMARY KEY(feed,day,symbol)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS pending ON received(feed,day,symbol)
 WHERE actual=expected AND archive IS NULL;
CREATE TABLE IF NOT EXISTS bars (
 feed TEXT, day TEXT, symbol TEXT, slot INTEGER, values_json BLOB, available INTEGER,
 PRIMARY KEY(feed,day,symbol,slot)
) WITHOUT ROWID;
CREATE TRIGGER IF NOT EXISTS bar_inserted AFTER INSERT ON bars BEGIN
 UPDATE received SET actual=actual+1 WHERE feed=NEW.feed AND day=NEW.day AND symbol=NEW.symbol;
END;
CREATE TABLE IF NOT EXISTS interest (
 feed TEXT, day TEXT, symbol TEXT, task TEXT, priority INTEGER, expires INTEGER,
 PRIMARY KEY(feed,day,symbol,task)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS deferred (
 feed TEXT, marker TEXT, retry_after INTEGER, PRIMARY KEY(feed,marker)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS reconciliation (
 feed TEXT, day TEXT, symbol TEXT, reason TEXT, retry_after INTEGER,
 PRIMARY KEY(feed,day,symbol)
) WITHOUT ROWID;
CREATE TRIGGER IF NOT EXISTS first_receipt AFTER UPDATE OF actual ON received
WHEN NEW.actual=1 AND NEW.actual<NEW.expected BEGIN
 UPDATE reconciliation SET reason='incomplete' WHERE reason='missing'
   AND feed=NEW.feed AND day=NEW.day AND symbol=NEW.symbol;
END;
CREATE TRIGGER IF NOT EXISTS reconciled AFTER UPDATE OF actual ON received
WHEN NEW.actual=NEW.expected BEGIN
 DELETE FROM reconciliation WHERE feed=NEW.feed AND day=NEW.day AND symbol=NEW.symbol;
END;
CREATE TABLE IF NOT EXISTS history_progress (
 feed TEXT PRIMARY KEY, batches INTEGER
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS archive_review (
 feed TEXT, day TEXT, symbol TEXT, reason TEXT, PRIMARY KEY(feed,day,symbol)
) WITHOUT ROWID;
CREATE TRIGGER IF NOT EXISTS retry_revised_listing AFTER INSERT ON definitions BEGIN
 DELETE FROM archive_review WHERE symbol=NEW.symbol AND day>=NEW.since;
END;
CREATE TABLE IF NOT EXISTS imports (
 feed TEXT, key TEXT, PRIMARY KEY(feed,key)
) WITHOUT ROWID;
"""


def check(series: Series):
    if (
        series.source != "databento"
        or series.product not in START
        or series.basis != "raw_unadjusted"
        or series.channel != CHANNEL[series.product]
    ):
        raise ValueError("wrong Databento series or price basis")


@contextmanager
def store(base: Path, *, create: bool = False):
    path = external(directory(base) / STORE)
    if create and not path.exists():
        path.touch(mode=0o600, exist_ok=True)
    info = path.lstat()
    if (
        not path.is_file()
        or info.st_uid != os.getuid()
        or info.st_nlink != 1
        or info.st_mode & 0o077
    ):
        raise ValueError("unsafe Databento ledger")
    with closing(sqlite3.connect(path, timeout=10)) as db, db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA trusted_schema=OFF")
        if create:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript(SCHEMA)
        yield db


def _signature(secret: bytes, kind: str, values: tuple):
    return hmac.digest(secret, canonical([kind, *values]), "sha256")


def _verify(secret: bytes, kind: str, row):
    if not hmac.compare_digest(_signature(secret, kind, row[:-1]), row[-1]):
        raise ValueError("damaged equity reference")
    return {k: row[k] for k in row.keys() if k != "signature"}


def references(db, path: Path, kind: str, secret: bytes):
    """Import reviewed, normalized point-in-time Definitions / corporate actions."""
    if kind not in ("definitions", "actions"):
        raise ValueError("unknown reference feed")
    now = time_ns()
    with table(path) as rows:
        for row in rows:
            symbol, version = row["symbol"], row["version"]
            available = unix_nanos(integer(row["available_ns"]))
            if (
                not SYMBOL.fullmatch(symbol)
                or not VERSION.fullmatch(version)
                or not 0 < available <= now
            ):
                raise ValueError("invalid equity reference")
            if kind == "definitions":
                item = listing(symbol, row["venue"], row["asset"])
                since = date.fromisoformat(row["since"])
                until = date.fromisoformat(row["until"]) if row["until"] else date.max
                if until < since:
                    raise ValueError("inverted listing window")
                values = (
                    symbol,
                    str(since),
                    str(until),
                    available,
                    version,
                    item.venue,
                    item.asset,
                )
                sql = """INSERT INTO definitions VALUES(?,?,?,?,?,?,?,?)
                 ON CONFLICT DO UPDATE SET signature=excluded.signature
                 WHERE signature=excluded.signature"""
            else:
                day = str(date.fromisoformat(row["day"]))
                factor = DecimalText(row["factor"])
                if factor.decimal <= 0 or not VERSION.fullmatch(row["action"]):
                    raise ValueError("invalid adjustment factor")
                values = (symbol, day, row["action"], available, version, factor)
                sql = """INSERT INTO actions VALUES(?,?,?,?,?,?,?)
                 ON CONFLICT DO UPDATE SET signature=excluded.signature
                 WHERE signature=excluded.signature"""
            if not db.execute(
                sql, (*values, _signature(secret, kind, values))
            ).rowcount:
                raise ValueError("conflicting immutable equity reference")


class ListingConflict(ValueError):
    """Only a reviewed change to this symbol's definition can unblock sealing."""


def definition(db, secret: bytes, symbol: str, day: date, as_of: int):
    # Apply availability BEFORE picking the latest revision of each listing.
    result = db.execute(
        """SELECT * FROM definitions d WHERE symbol=? AND since<=? AND until_day>=?
           AND available=(SELECT max(available) FROM definitions
            WHERE symbol=d.symbol AND since=d.since AND available<=?) LIMIT 2""",
        (symbol, str(day), str(day), unix_nanos(as_of)),
    ).fetchall()
    if not result:
        raise ListingConflict("unlisted")
    if len(result) != 1:
        raise ListingConflict("ambiguous equity listing")
    return _verify(secret, "definitions", result[0])


def members(db, secret: bytes, day: date, now: int):
    """One shared, authenticated as-of roster for historical and live filters."""
    existing = set()
    for row in db.execute(
        """SELECT * FROM definitions d WHERE since<=? AND until_day>=?
           AND available=(SELECT max(available) FROM definitions
            WHERE symbol=d.symbol AND since=d.since AND available<=?) ORDER BY symbol""",
        (str(day), str(day), now),
    ):
        _verify(secret, "definitions", row)
        if row["symbol"] in existing:
            raise ValueError("ambiguous equity listing")
        existing.add(row["symbol"])
    return existing


def actions(
    base: Path,
    history: History,
    symbol: str,
    through: date,
    *,
    version: str,
    as_of: int,
):
    """Return the chosen factor revision separately. Never adjust raw bars here."""
    with store(base) as db:
        return [
            _verify(history.secret, "actions", row)
            for row in db.execute(
                """SELECT * FROM actions WHERE symbol=? AND day<=? AND version=?
                   AND available<=? ORDER BY day,action""",
                (symbol, str(through), version, unix_nanos(as_of)),
            )
        ]


def key(series: Series, symbol: str, day: date):
    check(series)
    if not SYMBOL.fullmatch(symbol) or day < START[series.product]:
        raise ValueError("outside_lifecycle")
    return series.identity, str(day), symbol


def demand(
    base: Path,
    series: Series,
    symbol: str,
    day: date,
    priority: int,
    task: str = "",
    *,
    expires_ns: int | None = None,
):
    """Interest can advance an approved day, never expand an operator's grant."""
    if type(priority) is not int or not 0 <= priority <= 1000:
        raise ValueError("invalid demand")
    now = time_ns()
    until = now + DAY
    if expires_ns is not None:
        if type(expires_ns) is not int or expires_ns <= now:
            raise ValueError("expired demand")
        until = expires_ns
    primary = key(series, symbol, day)
    with store(base, create=True) as db:
        db.execute(
            """INSERT OR REPLACE INTO interest SELECT ?,?,?,?,?,?
               WHERE NOT EXISTS (SELECT 1 FROM received
                   WHERE feed=? AND day=? AND symbol=? AND archive IS NOT NULL)""",
            (*primary, task, priority, until, *primary),
        )


def release(base: Path, task: str):
    """Remove only this request's weight across all exact products and days."""
    cancel(base, task)


def cancel(base: Path, task: str, symbol: str | None = None, day: date | None = None):
    if (base / STORE).exists():
        with store(base) as db:
            db.execute(
                """DELETE FROM interest WHERE task=? AND (? IS NULL OR symbol=?)
                   AND (? IS NULL OR day=?)""",
                (task, symbol, symbol, day, str(day)),
            )


def ready(base: Path, series: Series, symbol: str, day: date):
    if not (base / STORE).exists():
        return False
    with store(base) as db:
        return (
            db.execute(
                """SELECT 1 FROM received WHERE feed=? AND day=? AND symbol=?
               AND actual=expected""",
                key(series, symbol, day),
            ).fetchone()
            is not None
        )


def _bind(db, series, secret, symbol, day, now, instrument):
    ref = definition(db, secret, symbol, day, now)
    session = session_for(day)
    expected = (
        1 if series.channel == "bars.1d" else (session.closes - session.opens) // MINUTE
    )
    primary = series.identity, str(day), symbol
    identity = ref["venue"], ref["asset"], ref["version"], instrument, expected
    # A request alone proves neither the instrument ID nor a single bar.
    # Only an empty reservation may be rebound by the first accepted record.
    db.execute(
        """INSERT INTO received
           (feed,day,symbol,venue,asset,definition,instrument,expected,bound_ns)
           VALUES(?,?,?,?,?,?,?,?,?)
           ON CONFLICT DO UPDATE SET venue=excluded.venue, asset=excluded.asset,
           definition=excluded.definition, instrument=excluded.instrument,
           expected=excluded.expected, bound_ns=excluded.bound_ns
           WHERE actual=0 AND instrument IS NULL AND archive IS NULL""",
        (*primary, *identity, now),
    )
    if instrument is None:
        return
    prior = db.execute(
        """SELECT venue,asset,definition,instrument,expected,archive FROM received
           WHERE feed=? AND day=? AND symbol=?""",
        primary,
    ).fetchone()
    if prior[:-1] != identity:
        raise ValueError("identity changed during equity session")
    return prior["archive"] is not None


def reserve(db, series, secret, day, symbols, now):
    """Record the approved scope before the quote, including zero receipts."""
    for symbol in symbols:
        _bind(db, series, secret, symbol, day, now, None)
        db.execute(
            """INSERT OR REPLACE INTO reconciliation
               SELECT feed,day,symbol,'pending',? FROM received
               WHERE feed=? AND day=? AND symbol=? AND actual<expected""",
            (now + 900 * SECOND, series.identity, str(day), symbol),
        )


def stage(
    db, series: Series, secret: bytes, rows, *, now: int, requested: date | None = None
) -> int:
    """Stage a batch transactionally. Same-key revisions require a new version."""
    check(series)
    feed, daily = series.identity, series.channel == "bars.1d"
    schema, rtype = ("ohlcv-1d", "35") if daily else ("ohlcv-1m", "33")

    @lru_cache(maxsize=50000)
    def opened(symbol, day, instrument):
        return _bind(db, series, secret, symbol, day, now, instrument)

    inserted = 0
    observed_day = datetime.fromtimestamp(unix_nanos(now) // SECOND, NY).date()
    for row in rows:
        validate_dataset(row, series.product.upper())
        if row.get("schema", schema) != schema or str(row.get("rtype", rtype)) not in (
            rtype,
            schema,
        ):
            raise ValueError("wrong equity dataset or schema")
        ts = unix_nanos(integer(row["ts_event"]))
        if daily:
            if ts % DAY:
                raise ValueError("invalid UTC day start")
            day, slot = datetime.fromtimestamp(ts // SECOND, timezone.utc).date(), 0
            end = session_for(day).closes
        else:
            day, minute = stamp(str(ts))
            if not minute:
                continue
            slot, end = minute - 571, ts + MINUTE
        if (
            day < START[series.product]
            or (requested is not None and requested != day)
            or end > now
            or (series.product == SUMMARY and day >= observed_day)
        ):
            raise ValueError("equity data outside authorized window")
        symbol = row["symbol"].replace(" ", ".")
        instrument = integer(row["instrument_id"], 1 << 32)
        if not instrument:
            raise ValueError("invalid instrument ID")
        values = canonical(ohlcv(row))
        if opened(symbol, day, instrument):
            # A replay cannot amend or recreate a sealed partition in this series.
            continue
        result = db.execute(
            """INSERT OR IGNORE INTO bars VALUES(?,?,?,?,?,?)""",
            (feed, str(day), symbol, slot, values, now),
        )
        if result.rowcount:
            inserted += 1
        elif (
            db.execute(
                "SELECT values_json FROM bars WHERE feed=? AND day=? AND symbol=? AND slot=?",
                (feed, str(day), symbol, slot),
            ).fetchone()[0]
            != values
        ):
            raise ValueError("conflicting equity bar")
    return inserted


@lru_cache(maxsize=4096)
def _daily_sequence(day: date):
    return len(sessions(START[SUMMARY], day))


def _frames(part: Partition, info, rows):
    series, session = part.series, part.session
    daily = series.channel == "bars.1d"
    start = _daily_sequence(session.day) if daily else minute_sequence(session.day)
    step = session.closes - session.opens if daily else MINUTE
    for slot, row in enumerate(rows):
        if slot != row["slot"]:
            raise ValueError("missing equity minute")
        ts = session.opens + slot * step
        yield (
            canonical(
                dict(
                    schema_version="1.0",
                    source="databento",
                    product=series.product,
                    channel=series.channel,
                    instrument_id=part.instrument,
                    asset_kind=info["asset"],
                    venue=info["venue"],
                    exchange_ts=str(ts + step),
                    receive_ts=str(row["available"]),
                    first_available_ts=str(row["available"]),
                    epoch="1",
                    seq=str(start + slot),
                    cursor=f"equs/{series.identity}/{info['definition']}/{ts}",
                    native_id=str(info["instrument"]),
                    revision="0",
                    license=series.license,
                    kind="bar_closed",
                    payload=dict(open_ts=str(ts), **document(row["values_json"])),
                )
            )
            + b"\n"
        )


def resolve(
    base: Path, history: History, alias: str, symbol: str, day: date
) -> Partition | None:
    """Resolve just one series, even if another product covers the missing minute."""
    series = history.series[alias]
    primary = key(series, symbol, day)
    if not (base / STORE).exists():
        return None
    with store(base) as db:
        info = db.execute(
            "SELECT * FROM received WHERE feed=? AND day=? AND symbol=?", primary
        ).fetchone()
        ref = definition(
            db, history.secret, symbol, day, info["bound_ns"] if info else time_ns()
        )
        if info and (info["venue"], info["asset"], info["definition"]) != (
            ref["venue"],
            ref["asset"],
            ref["version"],
        ):
            raise ListingConflict("equity definition changed")
        part = Partition(series, symbol + "." + ref["venue"], session_for(day))
        if not info:
            if not history.published(part):
                return None
            history.ensure_copies(part)
            return part
        if info["actual"] != info["expected"]:
            # A restored or interrupted local feed may lag the sealed replicas.
            if not history.published(part):
                return None
            history.ensure_copies(part)
            return part
        if info["archive"]:
            history.ensure_copies(part, info["archive"])
            return part
        rows = list(
            db.execute(
                "SELECT * FROM bars WHERE feed=? AND day=? AND symbol=? ORDER BY slot",
                primary,
            )
        )
    if len(rows) != info["expected"]:
        raise ValueError("missing local equity payload")
    receipt = history.publish(part, BytesIO(b"".join(_frames(part, info, rows))))
    marker = f"{part.key}:{receipt.sha256}"
    history.verify_copies(part, marker)
    with store(base) as db:
        db.execute(
            """UPDATE received SET archive=? WHERE feed=? AND day=? AND symbol=?
               AND archive IS NULL""",
            (marker, *primary),
        )
        db.execute("DELETE FROM bars WHERE feed=? AND day=? AND symbol=?", primary)
        db.execute("DELETE FROM interest WHERE feed=? AND day=? AND symbol=?", primary)
    return part
