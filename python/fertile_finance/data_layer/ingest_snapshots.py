"""Optional daily Theta Terminal v3 contract directory and published OI.

All responses are from loopback. The live OPRA WebSocket stays with finance-api.
"""

from contextlib import closing, contextmanager
import csv
from datetime import date, datetime, timedelta
import http.client
import json
import os
from pathlib import Path
import re
import sqlite3
import time
from threading import Event
from urllib.parse import urlencode
import zlib

from .backfill import dispatch
from ..core.option_contract import ALIASES
from ..core.source_events import observe
from ..core.market_protocol import DecimalText, U64Text
from .history_archive import History, PublicationBudget
from .history_partitions import canonical, sessions
from .history_storage import external
from .ingest_archive import _frame, batch_keys, Lines, save_progress
from .ingest_minutes import NY, OPTIONS, ledger, session_for
from .ingest_universe import SYMBOL
from typing import BinaryIO, cast

NAME = "option-days-v1.sqlite"
SCHEMA = """
CREATE TABLE IF NOT EXISTS owner(id INTEGER PRIMARY KEY CHECK(id=1), license TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS snapshots(
 day TEXT,root TEXT,chain BLOB,chain_count INTEGER,chain_ns INTEGER,
 oi BLOB,oi_count INTEGER,oi_ns INTEGER,state TEXT NOT NULL,
 chain_receipt TEXT,oi_receipt TEXT,next_ns INTEGER NOT NULL DEFAULT 0,
 PRIMARY KEY(day,root)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS pending_oi ON snapshots(next_ns,day,root) WHERE state='pending';
CREATE TABLE IF NOT EXISTS directory_retry(day TEXT PRIMARY KEY,next_ns INTEGER NOT NULL);
"""


class RequestError(ValueError):
    """Safe status only. Never echo a Terminal response body."""

    def __init__(self, status: int):
        self.status = status
        super().__init__("Theta Terminal request failed")


class DirectoryError(ValueError):
    """A malformed or incomplete daily response is retryable in follow mode."""


@contextmanager
def _store(base: Path, *, create=False):
    with ledger(base, OPTIONS) as tape:
        license_id = tape.execute(
            "SELECT license FROM tape_owner WHERE id=1"
        ).fetchone()[0]
    dbfile = external(base / NAME)
    if create and not dbfile.exists():
        dbfile.touch(mode=0o600, exist_ok=False)
    with ledger_path(dbfile) as db:
        if create:
            db.execute("PRAGMA journal_mode=WAL")
            db.executescript("BEGIN IMMEDIATE;\n" + SCHEMA)
            with db:
                if (
                    db.execute("SELECT 1 FROM snapshots LIMIT 1").fetchone()
                    and not db.execute("SELECT 1 FROM owner WHERE id=1").fetchone()
                ):
                    raise ValueError("snapshot owner missing")
                db.execute("INSERT OR IGNORE INTO owner VALUES(1,?)", (license_id,))
        elif not db.execute(
            "SELECT 1 FROM sqlite_master WHERE type='table' AND name='owner'"
        ).fetchone():
            raise FileNotFoundError("snapshot initialization pending")
        owner = db.execute("SELECT license FROM owner WHERE id=1").fetchone()
        if owner is None:
            raise FileNotFoundError("snapshot initialization pending")
        if owner[0] != license_id:
            raise ValueError("option owner mismatch")
        yield db, license_id


@contextmanager
def ledger_path(path: Path):
    info = path.lstat()  # Missing worker database is distinct from an unsafe one.
    if (
        not path.is_file()
        or info.st_nlink != 1
        or info.st_uid != os.getuid()
        or info.st_mode & 0o077
    ):
        raise ValueError("invalid snapshot file")
    with closing(
        sqlite3.connect(f"{path.as_uri()}?mode=rw", uri=True, timeout=5)
    ) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA trusted_schema=OFF")
        yield db


def _records(port: int, endpoint: str, params: dict):
    query = urlencode({**params, "format": "csv"})
    with (
        dispatch("thetadata"),
        observe("thetadata") as facts,
        closing(http.client.HTTPConnection("127.0.0.1", port, timeout=90)) as client,
    ):
        client.request(
            "GET", f"/v3/option/{endpoint}?{query}", headers={"Connection": "close"}
        )
        with client.getresponse() as res:
            if res.status == 472 and endpoint == "history/open_interest":
                facts["outcome"] = "not_found"
                return
            if res.status != 200:
                raise RequestError(res.status)
            expected = res.getheader("Content-Length")
            if expected and int(expected) > 512 * 1024**2:
                raise ValueError("oversized contract response")
            count = 0

            def lines():
                nonlocal count
                while raw := res.readline(16385):
                    count += len(raw)
                    if len(raw) > 16384 or count > 512 * 1024**2:
                        raise ValueError("oversized contract response")
                    yield raw.decode("utf-8-sig")

            reader = csv.DictReader(lines(), strict=True)
            fields = {"symbol", "expiration", "right", "strike"}
            if endpoint == "history/open_interest":
                fields.update(("timestamp", "open_interest"))
            if not fields.issubset(reader.fieldnames or []) or len(
                set(reader.fieldnames or [])
            ) != len(reader.fieldnames or []):
                raise ValueError("invalid contract response")
            for row in reader:
                if None in row or None in row.values():
                    raise ValueError("partial contract row")
                yield row
            facts["download_bytes"] = count
            if expected and int(expected) != count:
                raise ValueError("truncated contract response")


def _identity(row):
    root = row["symbol"]
    expiry = date.fromisoformat(row["expiration"])
    strike = DecimalText(row["strike"]).decimal
    numerator, denominator = strike.as_integer_ratio()
    millis, remainder = divmod(numerator * 1000, denominator)
    side = {"C": "C", "CALL": "C", "P": "P", "PUT": "P"}.get(row["right"].upper())
    if (
        not SYMBOL.fullmatch(root)
        or not side
        or strike <= 0
        or strike > 100_000_000
        or remainder
    ):
        raise ValueError("invalid listed option")
    key = f"{root}:{expiry}:{millis}:{side}"
    return root, key, {"strike": str(strike), "expiration": str(expiry), "right": side}


def _chain(db, port, day):
    if db.execute(
        "SELECT 1 FROM snapshots WHERE day=? LIMIT 1", (str(day),)
    ).fetchone():
        return
    db.execute(
        "CREATE TEMP TABLE contracts(root TEXT,k TEXT,body TEXT,PRIMARY KEY(root,k)) WITHOUT ROWID"
    )
    with db:
        for item in _records(
            port, "list/contracts/quote", {"date": day.strftime("%Y%m%d")}
        ):
            root, key, payload = _identity(item)
            if date.fromisoformat(payload["expiration"]) < day:
                raise ValueError("expired contract in quoted directory")
            db.execute(
                "INSERT INTO contracts VALUES(?,?,?)", (root, key, json.dumps(payload))
            )
        available = time.time_ns()
        if not db.execute("SELECT 1 FROM contracts LIMIT 1").fetchone():
            raise ValueError("empty quoted contract directory")
        for (root,) in db.execute("SELECT DISTINCT root FROM contracts"):
            rows = [
                (k, json.loads(v))
                for k, v in db.execute(
                    "SELECT k,body FROM contracts WHERE root=? ORDER BY k", (root,)
                )
            ]
            db.execute(
                "INSERT INTO snapshots(day,root,chain,chain_count,chain_ns,state) VALUES(?,?,?,?,?,'pending')",
                (str(day), root, zlib.compress(canonical(rows)), len(rows), available),
            )


def _interest(db, port, root, day):
    values = {}
    previous = sessions(day - timedelta(days=15), day - timedelta(days=1))[-1].day
    opening = session_for(day).opens - 570 * 60_000_000_000
    for record in _records(
        port,
        "history/open_interest",
        {"symbol": root, "expiration": "*", "date": day.strftime("%Y%m%d")},
    ):
        symbol, key, payload = _identity(record)
        if not re.fullmatch(
            r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?",
            record["timestamp"],
        ):
            raise ValueError("invalid OI publication timestamp")
        at = datetime.fromisoformat(record["timestamp"])
        if symbol != root or key in values or at.date() != day or at.tzinfo:
            raise ValueError("unexpected OI record")
        stamp = (
            opening
            + ((at.hour * 60 + at.minute) * 60 + at.second) * 1_000_000_000
            + at.microsecond * 1000
        )
        payload.update(
            open_interest=str(U64Text(record["open_interest"])),
            business_date=str(previous),
            publication_timestamp=str(stamp),
        )
        values[key] = payload
    ordered = sorted(
        values.items(),
        key=lambda pair: (int(pair[1]["publication_timestamp"]), pair[0]),
    )
    with db:
        db.execute(
            """UPDATE snapshots SET state=?,oi=?,oi_count=?,oi_ns=? WHERE day=? AND root=? AND state='pending'""",
            (
                "ready" if values else "not_reported",
                zlib.compress(canonical(ordered)) if values else None,
                len(values),
                time.time_ns(),
                str(day),
                root,
            ),
        )


def snapshot(
    base: Path,
    port: int,
    day: date,
    *,
    limit: int,
    interval_ms: int,
    stop: Event,
    backlog: bool = False,
) -> dict:
    if (
        not 1 <= port <= 65535
        or not 1 <= limit <= 50000
        or not 250 <= interval_ms <= 60000
    ):
        raise ValueError("invalid snapshot settings")
    if session_for(day).closes + 3600 * 10**9 > time.time_ns():
        raise ValueError("wait for the option session to close")
    errors = 0
    cooldown = False
    with _store(base, create=True) as (db, _):
        if (
            backlog
            and db.execute(
                "SELECT 1 FROM directory_retry WHERE day=? AND next_ns>?",
                (str(day), time.time_ns()),
            ).fetchone()
        ):
            errors += 1
        else:
            try:
                _chain(db, port, day)
            except (ValueError, csv.Error, sqlite3.IntegrityError) as exc:
                if isinstance(exc, RequestError) and (
                    not backlog or exc.status not in (400, 404, 422, 472)
                ):
                    raise
                if not backlog:
                    raise DirectoryError("invalid daily contract directory") from exc
                errors += 1
                with db:
                    db.execute(
                        "INSERT OR REPLACE INTO directory_retry VALUES(?,?)",
                        (str(day), time.time_ns() + 600 * 10**9),
                    )
            else:
                with db:
                    db.execute("DELETE FROM directory_retry WHERE day=?", (str(day),))
        keys = db.execute(
            """SELECT day,root FROM snapshots WHERE state='pending' AND next_ns<=? AND (? OR day=?)
            ORDER BY next_ns,day,root LIMIT ?""",
            (time.time_ns(), backlog, str(day), limit),
        ).fetchall()
        for item in keys:
            if stop.wait(interval_ms / 1000):
                break
            try:
                _interest(db, port, item["root"], date.fromisoformat(item["day"]))
            except (OSError, ValueError, csv.Error, http.client.HTTPException) as exc:
                errors += 1
                with db:
                    db.execute(
                        "UPDATE snapshots SET next_ns=? WHERE day=? AND root=?",
                        (time.time_ns() + 600 * 10**9, item["day"], item["root"]),
                    )
                if isinstance(exc, RequestError) and exc.status in (400, 404, 422):
                    continue
                if isinstance(exc, (OSError, http.client.HTTPException, RequestError)):
                    cooldown = True
                    break
        return {
            "errors": errors,
            "cooldown": cooldown,
            "directory_pending": db.execute(
                "SELECT count(*) FROM directory_retry"
            ).fetchone()[0],
            "due": db.execute(
                """SELECT count(*) FROM snapshots WHERE state='pending' AND next_ns<=? AND (? OR day=?)""",
                (time.time_ns(), backlog, str(day)),
            ).fetchone()[0],
            **dict(
                db.execute(
                    """SELECT count(*) roots,sum(chain_count) contracts,
            sum(state='not_reported') not_reported,sum(state='pending') pending,
            coalesce(sum(oi_count),0) open_interest_rows FROM snapshots WHERE day=?""",
                    (str(day),),
                ).fetchone()
            ),
        }


def latest(base: Path) -> date:
    today = datetime.now(NY).date()
    now = time.time_ns()
    due = max(
        s.day
        for s in sessions(today - timedelta(days=15), today)
        if s.closes + 3600 * 10**9 <= now
    )
    if (base / NAME).exists():
        # Resume an interrupted initialization only on the writing worker.
        with _store(base, create=True) as (db, _):
            captured = {
                date.fromisoformat(row[0])
                for row in db.execute(
                    "SELECT DISTINCT day FROM snapshots WHERE day<=?", (str(due),)
                )
            }
            failed = {
                date.fromisoformat(d): next_ns
                for d, next_ns in db.execute(
                    "SELECT day,next_ns FROM directory_retry WHERE day<=?", (str(due),)
                )
            }
            if captured or failed:
                for session in sessions(min(captured.union(failed)), due):
                    if (
                        session.day not in captured
                        and failed.get(session.day, 0) <= now
                    ):
                        return session.day
    return due


def daily_coverage(base: Path, start: date, end: date) -> list[dict]:
    with _store(base) as (db, _):
        return [
            dict(r)
            for r in db.execute(
                """SELECT day,count(*) roots,sum(chain_count) contracts,
            sum(state='pending') pending,sum(state='not_reported') not_reported,
            coalesce(sum(oi_count),0) open_interest_rows,
            sum(chain_receipt IS NOT NULL) archived_chain,sum(oi_receipt IS NOT NULL) archived_oi
            FROM snapshots WHERE day BETWEEN ? AND ? GROUP BY day ORDER BY day""",
                (str(start), str(end)),
            )
        ]


# Match finance_collector::radar::underlying. The contract identifier retains
# the exchange root even when the strategy reads one underlying partition.
ROOT_GROUPS = {
    symbol: (symbol, *(root for root, target in ALIASES.items() if target == symbol))
    for symbol in sorted(set(ALIASES.values()))
}
_UNDERLYING = (
    "CASE root "
    + " ".join(
        f"WHEN '{root}' THEN '{symbol}'"
        for symbol, group in ROOT_GROUPS.items()
        for root in group
        if root != symbol
    )
    + " ELSE root END"
)


def _daily_rows(db, day, symbol, field):
    roots = ROOT_GROUPS.get(symbol, (symbol,))
    slots = ",".join("?" for _ in roots)
    siblings = db.execute(
        f"SELECT root,state,{field},{field}_ns,{field}_count,{field}_receipt FROM snapshots WHERE day=? AND root IN ({slots}) ORDER BY root",
        (day, *roots),
    ).fetchall()
    if field == "oi":
        if any(row["state"] == "pending" for row in siblings):
            return []
        siblings = [row for row in siblings if row["state"] == "ready"]
    return siblings


def _daily_frames(rows, field, part):
    merged = []
    for row in rows:
        if row[field] is None:
            raise ValueError("cannot combine a previously released sibling root")
        records = json.loads(zlib.decompress(row[field]))
        if not records or len(records) != row[field + "_count"]:
            raise ValueError("invalid snapshot")
        for key, payload in records:
            if (
                not isinstance(key, str)
                or not isinstance(payload, dict)
                or not key.startswith(row["root"] + ":")
            ):
                raise ValueError("unexpected snapshot root")
            stamp = int(payload.get("publication_timestamp", part.session.closes))
            merged.append((stamp, key, row[field + "_ns"], payload))
    for stamp, key, observed, payload in sorted(merged, key=lambda record: record[:2]):
        yield _frame(part.series, part.instrument, key, stamp, observed, payload)


def _daily_parts(history: History, alias, day, symbol, rows, field):
    """Resume the immutable per-root layout used by older daily writers."""
    (group,) = history.window(alias, symbol, day, day)
    marker = field + "_receipt"
    if any(
        row[marker] is not None and not isinstance(row[marker], str) for row in rows
    ):
        raise ValueError("invalid snapshot marker")
    if symbol not in ROOT_GROUPS:
        return [(group, rows)]
    parts = {r["root"]: history.window(alias, r["root"], day, day)[0] for r in rows}
    prior = {row[marker] for row in rows}
    if (
        len(prior) == 1
        and None not in prior
        and next(iter(prior)).startswith(group.key + ":")
    ):
        return [(group, rows)]
    by_root = any(row[marker] is not None for row in rows)
    if not by_root:
        # A crash can leave an authenticated archive without a local marker.
        # Detect sibling partitions and a partially published parent root.
        by_root = any(
            history.published(p) for name, p in parts.items() if name != symbol
        )
        if (
            not by_root
            and len(rows) > 1
            and symbol in parts
            and history.published(group)
        ):
            with history.lease(group) as (_, receipt):
                by_root = receipt.rows == next(
                    row[field + "_count"] for row in rows if row["root"] == symbol
                )
    if not by_root:
        return [(group, rows)]
    for row in rows:
        if row[marker] is not None and not row[marker].startswith(
            parts[row["root"]].key + ":"
        ):
            raise ValueError("different snapshot version")
    return [(parts[row["root"]], [row]) for row in rows if row[field] is not None]


def _publish_daily(db, history, part, day, rows, field, release, budget):
    marker = field + "_receipt"
    prior = rows[0][marker]
    if any(row[marker] != prior for row in rows) or (
        prior is not None and not prior.startswith(part.key + ":")
    ):
        raise ValueError("different snapshot version")
    lines = _daily_frames(rows, field, part)
    receipt = history.publish(
        part, cast(BinaryIO, Lines(lines)), expected_marker=prior, budget=budget
    )
    key = f"{receipt.key}:{receipt.sha256}"
    if prior not in (None, key):
        raise ValueError("different snapshot revision")
    with db:
        for row in rows:
            updated = db.execute(
                f"""UPDATE snapshots SET {marker}=?,{field}=CASE WHEN ? THEN NULL ELSE {field} END
                    WHERE day=? AND root=? AND {marker} IS ? AND {field}_ns=? AND {field} IS NOT NULL""",
                (key, release, day, row["root"], prior, row[field + "_ns"]),
            )
            if updated.rowcount != 1:
                raise ValueError("snapshot staging changed during archive")
    return receipt.rows


_PARTITION_ERRORS = (
    ValueError,
    KeyError,
    TypeError,
    OverflowError,
    OSError,
    zlib.error,
    sqlite3.Error,
)


def archive_daily(
    base: Path,
    history: History,
    alias: str,
    *,
    limit: int,
    release: bool,
    stop: Event | None = None,
    start=None,
    end=None,
) -> dict:
    series = history.series[alias]
    field = {"option.chain": "chain", "option.oi": "oi"}[series.channel]
    if (
        not 1 <= limit <= 100000
        or (start and end and start > end)
        or (series.source, series.product, series.basis)
        != ("thetadata", "options", "native")
    ):
        raise ValueError("unexpected snapshot series")
    result = {"partitions": 0, "released": 0, "rows": 0, "errors": 0}
    budget = PublicationBudget(limit)
    with _store(base) as (db, license_id):
        if series.license != license_id:
            raise ValueError("snapshot license mismatch")
        where = "" if release else f"AND {field}_receipt IS NULL"
        items = batch_keys(
            db,
            series,
            f"""SELECT DISTINCT day,{_UNDERLYING} AS underlying FROM snapshots
                WHERE {field} IS NOT NULL AND day BETWEEN ? AND ? {where}""",
            (str(start or date.min), str(end or date.max)),
            "underlying",
            limit,
        )
        for day, symbol in items:
            if stop is not None and stop.is_set():
                break
            try:
                rows = _daily_rows(db, day, symbol, field)
                if not rows:
                    continue
                d = date.fromisoformat(day)
                parts = _daily_parts(history, alias, d, symbol, rows, field)
                # Old layouts have several independent receipts for the same
                # underlying. A failed upload can consume the entire batch.
                # Each legacy group needs its own position across restarts.
                if len(parts) > 1:
                    queue = f"{series.identity}/{day}/{symbol}"
                    prior = db.execute(
                        "SELECT name FROM archive_progress WHERE series=?", (queue,)
                    ).fetchone()
                    if prior:
                        parts.sort(key=lambda item: item[0].instrument <= prior[0])
            except _PARTITION_ERRORS:
                result["errors"] += 1
                continue
            for part, batch in parts:
                if not budget.remaining or (stop is not None and stop.is_set()):
                    break
                if not release and batch[0][field + "_receipt"] is not None:
                    continue
                try:
                    if len(parts) > 1:
                        save_progress(db, queue, day, part.instrument)
                    result["rows"] += _publish_daily(
                        db, history, part, day, batch, field, release, budget
                    )
                    result["partitions"] += 1
                    result["released"] += int(release)
                except _PARTITION_ERRORS:
                    result["errors"] += 1
            if not budget.remaining:
                # Several roots may have spent slots intended for later
                # groups. Resume after the last group actually visited.
                if (day, symbol) != tuple(items[-1]):
                    save_progress(db, series.identity, day, symbol)
                break
    return result
