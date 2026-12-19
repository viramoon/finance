"""One physical handoff: private Databento OHLCV-1m files -> IBKR only."""

from contextlib import closing, contextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import fcntl
from functools import lru_cache
import hashlib
import json
import os
from pathlib import Path
import sqlite3
import stat
from tempfile import TemporaryDirectory
from time import time_ns
from zoneinfo import ZoneInfo

import pyarrow as pa

from ..core.epoch import unix_nanos
from ..core.market_protocol import DecimalText
from .history_partitions import MINUTE, TOKEN, canonical, sessions
from .history_storage import directory, external, flush
from .ingest_universe import Listing, file_digest, table

ROOT = Path(__file__).resolve().parents[3]
NY = ZoneInfo("America/New_York")
MINUTES = "minutes-v1.sqlite"
OPTIONS = "tape-v1.sqlite"
FIELDS = ("open", "high", "low", "close", "volume")


def radar_root(root: Path, *, create: bool = False) -> Path:
    path = external(root / "market-radar")
    if not root.is_dir() or (not create and not path.is_dir()):
        raise ValueError("missing private radar directory")
    return directory(path)


@contextmanager
def ledger(base: Path, name: str, *, write: bool = False):
    path = external(base / name)
    info = path.lstat()
    if (
        not stat.S_ISREG(info.st_mode)
        or info.st_nlink != 1
        or info.st_uid != os.getuid()
    ):
        raise ValueError("unsafe staging ledger")
    mode = "rw" if write else "ro"
    with closing(
        sqlite3.connect(f"{path.as_uri()}?mode={mode}", uri=True, timeout=5)
    ) as db:
        db.row_factory = sqlite3.Row
        db.execute("PRAGMA trusted_schema=OFF")
        if not write:
            db.execute("PRAGMA query_only=ON")
        info_table = "handoff" if name == MINUTES else "tape_owner"
        if not db.execute(
            f"SELECT 1 FROM {info_table} WHERE version=1 AND id=1"
        ).fetchone():
            raise ValueError("uninitialized market history")
        yield db


@lru_cache(maxsize=1024)
def session_for(day: date):
    return sessions(day, day)[0]


@lru_cache(maxsize=8192)
def stamp(value: str):
    if value.isascii() and value.isdecimal():
        ns = unix_nanos(int(value))
    else:
        # Databento's ts_event is the start of the UTC interval.
        dt = datetime.fromisoformat(value)
        if dt.utcoffset() != timedelta() or dt.second or dt.microsecond:
            raise ValueError("expected UTC minute start")
        if "." in value and value.split(".", 1)[1].split("+")[0].rstrip("Z").strip("0"):
            raise ValueError("sub-minute timestamp")
        diff = dt - datetime(1970, 1, 1, tzinfo=timezone.utc)
        ns = unix_nanos((diff.days * 86400 + diff.seconds) * 1_000_000_000)
    if ns % MINUTE:
        raise ValueError("unaligned minute")
    day = datetime.fromtimestamp(ns // 1_000_000_000, NY).date()
    session = session_for(day)
    if not session.opens <= ns < session.closes:
        return day, 0
    return day, 571 + (ns - session.opens) // MINUTE


def _price(value: str, fixed: bool) -> str:
    if fixed:
        if not value.isascii() or not value.isdecimal():
            raise ValueError("invalid fixed price")
        # Never let a strategy's ambient Decimal precision round vendor ticks.
        digits = DecimalText(value)
        return (digits[:-9] or "0") + "." + digits[-9:].zfill(9)
    return str(DecimalText(value))


def _row(row: dict, fixed: bool):
    values = [_price(row[field], fixed) for field in FIELDS[:4]]
    o, h, low, c = map(Decimal, values)
    v = DecimalText(row["volume"])
    if not (
        0 < low <= min(o, c) <= max(o, c) <= h <= 100_000_000
        and 0 <= v.decimal <= 10_000_000_000_000
    ):
        raise ValueError("invalid OHLCV")
    return ",".join([*values, v])


def _packed(rows: list[tuple[int, str]]):
    # Keep prices as checked decimal tokens. Only source files use this compact
    # encoding; Rust writes IBKR snapshots as exact decimal JSON maps.
    raw = "".join(f"{minute},{values}\n" for minute, values in rows).encode("ascii")
    return b"Z1" + len(raw).to_bytes(4, "big") + bytes(pa.compress(raw, codec="zstd"))


def bars_for(row: sqlite3.Row) -> dict[int, dict]:
    raw = row["bars"]
    if not raw:
        raise ValueError("minute payload no longer staged")
    if row["source"] == "ibkr":
        return {int(k): v for k, v in json.loads(raw).items()}
    size = int.from_bytes(raw[2:6], "big")
    if raw[:2] != b"Z1" or size > 1024 * 1024:
        raise ValueError("invalid seed partition")
    text = bytes(pa.decompress(raw[6:], decompressed_size=size, codec="zstd")).decode(
        "ascii"
    )
    out = {}
    for line in text.splitlines():
        m, *values = line.split(",")
        out[int(m)] = dict(zip(FIELDS, values, strict=True))
    return out


def _stage(
    db: sqlite3.Connection,
    files: list[Path],
    members: dict[str, Listing],
    through: date,
    fixed: bool,
    skip_unlisted: bool,
    now: int,
):
    # An external sort handles the vendor's time-major cross-symbol export
    # without holding one large market day or the full history in RAM.
    db.execute("ATTACH DATABASE '' AS scratch")
    db.execute("PRAGMA scratch.cache_size=-65536")
    db.execute(
        "CREATE TABLE scratch.bars(day TEXT,symbol TEXT,m INTEGER,p TEXT,PRIMARY KEY(day,symbol,m)) WITHOUT ROWID"
    )
    stats = dict(minutes=0, non_rth=0, unlisted=0, complete=0, sparse=0)

    def data():
        for path in files:
            with table(path) as reader:
                if not {"ts_event", "symbol", *FIELDS}.issubset(
                    reader.fieldnames or []
                ):
                    raise ValueError("expected mapped Databento OHLCV-1m CSV")
                for row in reader:
                    if (
                        None in row
                        or None in row.values()
                        or row.get("rtype", "33") not in {"33", "ohlcv-1m"}
                    ):
                        raise ValueError("wrong Databento schema")
                    day, minute = stamp(row["ts_event"])
                    if day > through or session_for(day).closes > now:
                        raise ValueError("source beyond handoff")
                    if not minute:
                        stats["non_rth"] += 1
                        continue
                    symbol = row["symbol"].replace(" ", ".")
                    if symbol not in members:
                        if not skip_unlisted:
                            raise ValueError("unknown source symbol")
                        stats["unlisted"] += 1
                        continue
                    stats["minutes"] += 1
                    yield day.isoformat(), symbol, minute, _row(row, fixed)

    db.executemany("INSERT INTO scratch.bars VALUES(?,?,?,?)", data())
    if not stats["minutes"]:
        raise ValueError("empty RTH import")
    from itertools import groupby

    observed_days = set()
    for (day, symbol), group in groupby(
        db.execute("SELECT day,symbol,m,p FROM scratch.bars ORDER BY day,symbol,m"),
        lambda r: r[:2],
    ):
        listing = members[symbol]
        observed_days.add(day)
        session = session_for(date.fromisoformat(day))
        expected = (session.closes - session.opens) // MINUTE
        rows = [(r[2], r[3]) for r in group]
        state = "complete" if len(rows) == expected else "sparse"
        stats[state] += 1
        db.execute(
            """INSERT INTO jobs(day,symbol,venue,asset,con_id,source,expected,actual,state,cause,bars,updated_ns)
            VALUES(?,?,?,?,?,'databento',?,?,?,?,?,?)""",
            (
                day,
                symbol,
                listing.venue,
                listing.asset,
                listing.con_id,
                expected,
                len(rows),
                state,
                "missing_minutes" if state == "sparse" else None,
                _packed(rows),
                now,
            ),
        )
    first = min(observed_days)
    expected_days = sessions(date.fromisoformat(first), through)
    return {
        **stats,
        "first_day": first,
        "last_day": max(observed_days),
        "absent_sessions": [
            str(s.day) for s in expected_days if str(s.day) not in observed_days
        ],
    }


def initialize(
    base: Path,
    members: dict[str, Listing],
    roster_hash: str,
    through: date,
    ib_license: str,
    *,
    files: list[Path],
    seed_license: str | None,
    price_format: str | None,
    no_seed: bool = False,
    skip_unlisted: bool = False,
) -> dict:
    """Commit the handoff only after the whole import succeeds. No vendor client."""
    now = time_ns()
    if (
        not TOKEN.fullmatch(ib_license)
        or not date(2007, 1, 1) <= through <= datetime.now(NY).date()
    ):
        raise ValueError("invalid minute feed handoff")
    if (
        through == datetime.now(NY).date()
        and sessions(through - timedelta(days=14), through)[-1].closes > now
    ):
        raise ValueError("handoff must cover only closed sessions")
    if no_seed:
        if files or seed_license or price_format or skip_unlisted:
            raise ValueError("conflicting seed settings")
    elif (
        not files
        or not seed_license
        or not TOKEN.fullmatch(seed_license)
        or price_format not in ("decimal", "fixed-1e9")
    ):
        raise ValueError("missing explicit seed format, source license or input")
    hashes = [file_digest(f) for f in files]
    identity = hashlib.sha256(
        canonical(
            [
                sorted(hashes),
                roster_hash,
                str(through),
                seed_license,
                ib_license,
                price_format,
                skip_unlisted,
            ]
        )
    ).hexdigest()
    target = base / MINUTES
    with closing_fd(base):
        if target.exists():
            with ledger(base, MINUTES) as db:
                row = db.execute("SELECT digest,seed_stats FROM handoff").fetchone()
                if row[0] != identity:
                    raise ValueError("Databento initialization already committed")
                return {**json.loads(row[1]), "reused": True}
        with TemporaryDirectory(dir=base) as tmp:
            path = Path(tmp) / MINUTES
            path.touch(mode=0o600)
            with closing(sqlite3.connect(path)) as db, db:
                db.executescript((ROOT / "sql/market-minutes.sql").read_text())
                db.executemany(
                    "INSERT INTO listings(symbol,venue,asset,con_id,since) VALUES(?,?,?,?,?)",
                    [(*item, through.isoformat()) for item in members.values()],
                )
                stats = (
                    _stage(
                        db,
                        files,
                        members,
                        through,
                        price_format == "fixed-1e9",
                        skip_unlisted,
                        now,
                    )
                    if files
                    else {}
                )
                if hashes != [file_digest(f) for f in files]:
                    raise ValueError("seed files changed")
                db.execute(
                    """INSERT INTO handoff(id,version,seed_license,ib_license,digest,through_day,planned_through,
                             roster_date,roster_digest,imported_ns,seed_stats)
                             VALUES(1,1,?,?,?,?,?,?,?,?,?)""",
                    (
                        seed_license,
                        ib_license,
                        identity,
                        str(through),
                        str(through),
                        str(through),
                        roster_hash,
                        time_ns(),
                        json.dumps(stats),
                    ),
                )
            os.link(path, target)
        flush(base)
    return {**stats, "reused": False}


@contextmanager
def closing_fd(base: Path):
    fd = os.open(base, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield
    finally:
        os.close(fd)
