"""Legacy equity handoff, IBKR reference sessions and isolated futures seeds."""

from contextlib import closing, contextmanager
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
import fcntl
from functools import lru_cache
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import struct
from tempfile import TemporaryDirectory
from time import time_ns
from zoneinfo import ZoneInfo

import pyarrow as pa
import pyarrow.parquet as pq

from ..core.market_policy import FUTURES
from ..core.epoch import unix_nanos
from ..core.atomic_file import create_new
from ..core.historical_types import future_spec as future_spec
from ..core.market_protocol import DecimalText
from .history_partitions import (
    MINUTE,
    TOKEN,
    Session,
    canonical,
    sessions,
    futures_session,
)
from .history_storage import directory, external, flush
from .ingest_universe import Listing, file_digest, table, input_file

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


def reference_session(day: date, symbol: str) -> Session:
    if future_spec(symbol) is not None:
        return futures_session(day)
    return session_for(day)


def outside_lifecycle(symbol: str, today: date) -> bool:
    spec = future_spec(symbol)
    if spec is None:
        return False
    _, expiry = spec
    if expiry.year > today.year - 2:
        return False
    try:
        limit = expiry.replace(year=expiry.year + 2)
    except ValueError:
        limit = expiry.replace(year=expiry.year + 2, day=28)
    return today > limit


@lru_cache(maxsize=1024)
def _trading_day(day: date):
    daily = sessions(day, day, allow_empty=True)
    return daily[0] if daily else None


@lru_cache(maxsize=8192)
def stamp(value: str):
    if value.isascii() and value.isdecimal():
        ns = unix_nanos(int(value))
    else:
        # Databento's ts_event is the start of the UTC interval.
        if not re.fullmatch(
            r"[0-9]{4}-[0-9]{2}-[0-9]{2}[T ][0-9]{2}:[0-9]{2}(?::00(?:[.,]0+)?)?(?:Z|\+00:?00)",
            value,
        ):
            raise ValueError("expected UTC minute start")
        dt = datetime.fromisoformat(value)
        diff = dt - datetime(1970, 1, 1, tzinfo=timezone.utc)
        ns = unix_nanos((diff.days * 86400 + diff.seconds) * 1_000_000_000)
    if ns % MINUTE:
        raise ValueError("unaligned minute")
    day = datetime.fromtimestamp(ns // 1_000_000_000, NY).date()
    session = _trading_day(day)
    if session is None or not session.opens <= ns < session.closes:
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


def _row(row: dict, fixed: bool, *, reference: str | None = None):
    values = [_price(row[field], fixed) for field in FIELDS[:4]]
    o, h, low, c = map(Decimal, values)
    v = DecimalText(row["volume"])
    if not (
        (low > 0 or (reference in ("TICK-NYSE", "TICK-NASD") and low >= -100_000_000))
        and low <= min(o, c) <= max(o, c) <= h <= 100_000_000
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


def _vendor_id(row: dict, field: str, bits: int):
    if field not in row:
        return None
    value = row[field]
    if not value.isascii() or not value.isdecimal() or not 0 < int(value) < 2**bits:
        raise ValueError("invalid source identity")
    return int(value)


def _stage(
    db: sqlite3.Connection,
    scratch: Path,
    files: list[Path],
    members: dict[str, Listing],
    through: date,
    fixed: bool,
    skip_unlisted: bool,
    now: int,
):
    # An external sort handles the vendor's time-major cross-symbol export
    # without holding one large market day or the full history in RAM.
    scratch.touch(mode=0o600, exist_ok=False)
    db.execute("ATTACH DATABASE ? AS scratch", (str(scratch),))
    db.execute("PRAGMA scratch.cache_size=-65536")
    db.execute(
        "CREATE TABLE scratch.bars(day TEXT,symbol TEXT,m INTEGER,p TEXT,publisher INTEGER,instrument INTEGER,PRIMARY KEY(day,symbol,m)) WITHOUT ROWID"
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
                    if not minute:
                        stats["non_rth"] += 1
                        continue
                    if day > through or session_for(day).closes > now:
                        raise ValueError("source beyond handoff")
                    symbol = row["symbol"].replace(" ", ".")
                    if symbol not in members:
                        if not skip_unlisted:
                            raise ValueError("unknown source symbol")
                        stats["unlisted"] += 1
                        continue
                    stats["minutes"] += 1
                    yield (
                        day.isoformat(),
                        symbol,
                        minute,
                        _row(row, fixed),
                        _vendor_id(row, "publisher_id", 16),
                        _vendor_id(row, "instrument_id", 32),
                    )

    db.executemany("INSERT INTO scratch.bars VALUES(?,?,?,?,?,?)", data())
    if not stats["minutes"]:
        raise ValueError("empty RTH import")
    from itertools import groupby

    observed_days = set()
    for (day, symbol), group in groupby(
        db.execute(
            "SELECT day,symbol,m,p,publisher,instrument FROM scratch.bars ORDER BY day,symbol,m"
        ),
        lambda r: r[:2],
    ):
        listing = members[symbol]
        observed_days.add(day)
        session = session_for(date.fromisoformat(day))
        expected = (session.closes - session.opens) // MINUTE
        partition = list(group)
        identities = {r[4:] for r in partition}
        if len(identities) != 1:
            raise ValueError("conflicting Databento identity within a session")
        identity = identities.pop()
        if identity != (None, None):
            db.execute(
                "INSERT INTO seed_identity VALUES (?,?,?,?)", (day, symbol, *identity)
            )
        rows = [(r[2], r[3]) for r in partition]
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
        "identity_checked": True,
        "first_day": first,
        "last_day": max(observed_days),
        "absent_sessions": [
            str(s.day) for s in expected_days if str(s.day) not in observed_days
        ],
    }


def seed_checked(db: sqlite3.Connection) -> bool:
    owner = db.execute(
        "SELECT seed_license,seed_stats FROM handoff WHERE id=1"
    ).fetchone()
    # The collector may create new tables on upgrade. The table alone does
    # not prove that a previous export passed the stricter validation.
    return owner[0] is None or (
        json.loads(owner[1]).get("identity_checked") is True
        and db.execute(
            "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='seed_identity'"
        ).fetchone()
        is not None
    )


def _certify_existing(
    base: Path, checked: sqlite3.Connection, digest: str, stats: dict
):
    """Validate the identical private export. Never replace bars or their handoff."""
    checked.row_factory = sqlite3.Row
    query = """SELECT day,symbol,venue,asset,con_id,expected,actual,state,source,bars
               FROM jobs WHERE source='databento' ORDER BY day,symbol"""
    with ledger(base, MINUTES, write=True) as old, old:
        old.executescript((ROOT / "sql/market-minutes.sql").read_text())
        old.execute("BEGIN")
        for prior, fresh in zip(
            old.execute(query), checked.execute(query), strict=True
        ):
            if prior[:-1] != fresh[:-1] or (
                prior["bars"] is not None and bars_for(prior) != bars_for(fresh)
            ):
                raise ValueError("legacy Databento partition differs from export")
        if old.execute("SELECT 1 FROM seed_identity LIMIT 1").fetchone():
            raise ValueError("unexpected legacy Databento identity records")
        old.executemany(
            "INSERT INTO seed_identity VALUES(?,?,?,?)",
            checked.execute(
                "SELECT day,symbol,publisher_id,instrument_id FROM seed_identity"
            ),
        )
        if (
            old.execute(
                "UPDATE handoff SET seed_stats=? WHERE id=1 AND digest=?",
                (json.dumps(stats), digest),
            ).rowcount
            != 1
        ):
            raise ValueError("Databento handoff changed")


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
        existing = target.exists()
        if existing:
            with ledger(base, MINUTES) as db:
                row = db.execute("SELECT digest,seed_stats FROM handoff").fetchone()
                if row[0] != identity:
                    raise ValueError("Databento initialization already committed")
                if seed_checked(db):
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
                        Path(tmp) / "seed-sort.sqlite",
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
                if existing:
                    _certify_existing(base, db, identity, stats)
                    return {**stats, "reused": True}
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


@contextmanager
def _dbn_file(base: Path, path: Path):
    if path.suffix == ".dbn":
        yield path
        return
    # One metadata header and at most one 56-byte bar per session minute.
    limit = 8 + 1_048_576 + 1380 * 56
    with (
        TemporaryDirectory(dir=base) as stage,
        input_file(path) as source,
        pa.input_stream(source, compression="zstd") as stream,
    ):
        data = stream.read(limit + 1)
        if len(data) > limit:
            raise ValueError("oversized futures DBN")
        raw = Path(stage) / "one.dbn"
        raw.touch(mode=0o600)
        raw.write_bytes(data)
        yield raw


def _dbn_minutes(path, session, symbol, raw_symbol, instrument_id):
    from .databento_history import check_delivery

    root = symbol.partition("-")[0]
    if (
        not raw_symbol
        or not (
            code := re.fullmatch(
                re.escape(FUTURES.get(root, {}).get("class", root))
                + r"([FGHJKMNQUVXZ])([0-9]{1,2})",
                raw_symbol,
            )
        )
        or type(instrument_id) is not int
        or not 0 < instrument_id < 2**32
    ):
        raise ValueError("expected reviewed DBN definition")
    spec = future_spec(symbol)
    if not spec:
        raise ValueError("unsupported expiry")
    # These contracts expire in their quoted delivery month. Others (e.g.
    # CL and SR3) may expire in a different month and require reviewed mapping.
    if FUTURES[root]["model"] in {"quarter", "fx", "metal"} and (
        code[1] != "FGHJKMNQUVXZ"[spec[1].month - 1]
        or not str(spec[1].year).endswith(code[2])
    ):
        raise ValueError("DBN delivery month differs from expiry")
    check_delivery(
        path,
        dict(
            dataset="XCBF.PITCH" if spec[0] == "CFE" else "GLBX.MDP3",
            schema="ohlcv-1m",
            symbol=raw_symbol,
            start_ns=session.opens,
            end_ns=session.closes,
        ),
    )
    with input_file(path) as stream:
        prefix = stream.read(8)
        size = int.from_bytes(prefix[4:], "little")
        if not 120 <= size <= 1_048_576 or len(stream.read(size)) != size:
            raise ValueError("invalid DBN metadata size")
        publisher = None
        record = struct.Struct("<BBHIQqqqqQ")
        while raw := stream.read(record.size):
            if len(raw) != record.size:
                raise ValueError("truncated DBN record")
            n, kind, pub, contract, ts, *values = record.unpack(raw)
            if (
                n * 4 != record.size
                or kind != 33
                or not pub
                or contract != instrument_id
                or publisher not in (None, pub)
            ):
                raise ValueError("conflicting DBN record identity")
            publisher = pub
            yield dict(
                ts_event=str(ts),
                symbol=symbol,
                publisher_id=str(pub),
                instrument_id=str(contract),
                **dict(zip(FIELDS, map(str, values), strict=True)),
            )


def _seed_path(base: Path, symbol: str, day: date) -> Path:
    if not future_spec(symbol):
        raise ValueError("expected a dated reference contract")
    return external(base / "future-seed-v1" / symbol / f"{day}.parquet")


def read_future_seed(
    base: Path, *, symbol: str, day: date, license_id: str
) -> pa.Table:
    """Read an explicitly approved offline handoff without filling an IBKR page."""
    path = _seed_path(base, symbol, day)
    with input_file(path) as stream:
        parquet = pq.ParquetFile(stream)
        if not 0 < parquet.metadata.num_rows <= 1380:
            raise ValueError("invalid futures partition size")
        bars = parquet.read()
    meta = bars.schema.metadata or {}
    if (
        not TOKEN.fullmatch(license_id)
        or meta.get(b"schema") != b"offline-future.1m.v1"
        or meta.get(b"license") != license_id.encode()
        or meta.get(b"symbol") != symbol.encode()
        or meta.get(b"day") != str(day).encode()
        or meta.get(b"content")
        != hashlib.sha256(canonical(bars.to_pylist())).hexdigest().encode()
    ):
        raise ValueError("wrong futures seed identity or content")
    return bars


def seed_future(
    base: Path,
    *,
    symbol: str,
    day: date,
    path: Path,
    license_id: str,
    price_format: str,
    dbn_symbol: str | None = None,
    instrument_id: int | None = None,
) -> dict:
    """One reviewed, expired contract and trade date. Missing minutes remain absent."""
    spec = future_spec(symbol)
    if (
        not spec
        or day >= spec[1]
        or not outside_lifecycle(symbol, datetime.now(NY).date())
        or not TOKEN.fullmatch(license_id)
        or price_format not in ("decimal", "fixed-1e9")
    ):
        raise ValueError("invalid offline futures handoff")
    session = reference_session(day, symbol)
    source = file_digest(path)
    fixed = price_format == "fixed-1e9"
    rows: dict[int, dict] = {}
    identities = set()

    def collect(records):
        for row in records:
            if (
                None in row
                or None in row.values()
                or not {"ts_event", "symbol", *FIELDS}.issubset(row)
                or row["symbol"] != symbol
                or row.get("rtype", "33") not in ("33", "ohlcv-1m")
                or not row["ts_event"].isascii()
                or not row["ts_event"].isdecimal()
            ):
                raise ValueError("wrong futures seed schema")
            identities.add(
                (
                    _vendor_id(row, "publisher_id", 16),
                    _vendor_id(row, "instrument_id", 32),
                )
            )
            if len(identities) != 1:
                raise ValueError("conflicting futures identity")
            ns = unix_nanos(int(row["ts_event"]))
            if ns % MINUTE or not session.opens <= ns < session.closes or ns in rows:
                raise ValueError("duplicate or out-of-session futures bar")
            values = _row(row, fixed).split(",")
            rows[ns] = dict(ts_event=ns, **dict(zip(FIELDS, values, strict=True)))

    if path.suffix == ".dbn" or path.name.endswith(".dbn.zst"):
        if not fixed:
            raise ValueError("DBN requires fixed-1e9")
        with _dbn_file(base, path) as raw:
            collect(_dbn_minutes(raw, session, symbol, dbn_symbol, instrument_id))
    else:
        if dbn_symbol is not None or instrument_id is not None:
            raise ValueError("unexpected DBN identity for CSV")
        with table(path) as reader:
            collect(reader)
    if not rows or source != file_digest(path):
        raise ValueError("empty or changed futures seed")
    data = [rows[t] for t in sorted(rows)]
    metadata = {
        b"schema": b"offline-future.1m.v1",
        b"symbol": symbol.encode(),
        b"venue": spec[0].encode(),
        b"day": str(day).encode(),
        b"license": license_id.encode(),
        b"input": source.encode(),
        b"basis": b"raw_unadjusted",
        b"content": hashlib.sha256(canonical(data)).hexdigest().encode(),
        b"definition": canonical([dbn_symbol, *next(iter(identities))]),
    }
    target = _seed_path(base, symbol, day)
    directory(target.parent)
    reuse = False
    try:
        with create_new(target) as output:
            pq.write_table(
                pa.Table.from_pylist(data).replace_schema_metadata(
                    {**metadata, b"available_ns": str(time_ns()).encode()}
                ),
                output,
                compression="zstd",
            )
    except FileExistsError:
        reuse = True
    flush(target.parent)
    actual = read_future_seed(base, symbol=symbol, day=day, license_id=license_id)
    if any((actual.schema.metadata or {}).get(k) != v for k, v in metadata.items()):
        raise ValueError("conflicting futures seed")
    return {
        "reused": reuse,
        "minutes": len(rows),
        "expected": (session.closes - session.opens) // MINUTE,
    }
