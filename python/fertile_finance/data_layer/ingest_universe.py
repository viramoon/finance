"""Build the independent US cash equity roster from approved local reference files."""

from contextlib import contextmanager
import csv
from datetime import date, datetime, timedelta
import hashlib
import io
import os
from pathlib import Path
import re
import sqlite3
import stat
from typing import NamedTuple

import pyarrow as pa

from ..core.historical_types import REFERENCE_INDEX_ROOTS as INDICES, FUTURE_VENUES
from .history_partitions import canonical
from .history_storage import external

# IBKR primary exchanges, not price feeds. Keep a class separator in the root.
VENUES = {"A": "AMEX", "N": "NYSE", "P": "ARCA", "Z": "BATS", "V": "IEX"}
SYMBOL = re.compile(r"(?=.{1,24}\Z)[A-Z][A-Z0-9-]*(?:\.[A-Z0-9][A-Z0-9-]*)*")
EXCLUDED = re.compile(
    r"\b(?:warrants?|rights?|preferred|preference|notes?|debentures?|bonds?|etns?|acquisition units?|purchase contracts?)\b|(?:^|[- ])units?(?:[ ,]|$)",
    re.I,
)
EQUITY = re.compile(
    r"\b(?:common|ordinary|capital stock|class [A-Z] shares|depositary (?:shares|receipts)|beneficial interest|limited partnership|REIT|ADRs?|ADSs?|registered shares)\b",
    re.I,
)


class Listing(NamedTuple):
    symbol: str
    venue: str
    asset: str
    con_id: int | None


def listing(symbol: str, venue: str, asset: str, con_id: str = "") -> Listing:
    value = int(con_id) if con_id else None
    if (
        not SYMBOL.fullmatch(symbol)
        or symbol in INDICES
        or re.search(r"-[0-9]{6,8}$", symbol)
        or ("-" in symbol and symbol.partition("-")[0] in FUTURE_VENUES)
        or re.fullmatch(r"D?U[0-9]+", symbol)
        or not re.fullmatch(r"[A-Z][A-Z0-9]{0,15}", venue)
        or asset not in ("stock", "etf")
        or (value is not None and not 0 < value < 2**31)
    ):
        raise ValueError("invalid or non-equity listing")
    return Listing(symbol, venue, asset, value)


@contextmanager
def input_file(path: Path):
    """Check a regular source and detect replacement or edits during a pass."""
    external(path)
    with os.fdopen(
        os.open(path, os.O_NOFOLLOW | os.O_RDONLY | os.O_NONBLOCK), "rb"
    ) as stream:
        before = os.fstat(stream.fileno())
        if (
            not stat.S_ISREG(before.st_mode)
            or before.st_nlink != 1
            or before.st_uid != os.getuid()
            or before.st_mode & 0o077
        ):
            raise ValueError("expected a private local input")
        yield stream
        after = path.lstat()
        if not os.path.samestat(before, after) or (
            before.st_size,
            before.st_ctime_ns,
        ) != (after.st_size, after.st_ctime_ns):
            raise ValueError("input changed during ingestion")


@contextmanager
def table(path: Path, delimiter: str = ","):
    codec = {".zst": "zstd", ".gz": "gzip"}.get(path.suffix)
    with (
        input_file(path) as source,
        pa.input_stream(source, compression=codec) as raw,
        io.TextIOWrapper(raw, encoding="utf-8-sig", newline="") as lines,
    ):
        reader = csv.DictReader(lines, delimiter=delimiter, strict=True)
        if not reader.fieldnames or len(reader.fieldnames) != len(
            set(reader.fieldnames)
        ):
            raise ValueError("expected unique CSV headers")
        yield reader


def file_digest(path: Path) -> str:
    with input_file(path) as source:
        return hashlib.file_digest(source, "sha256").hexdigest()


def _official(path: Path, nasdaq: bool, stats: dict):
    key = "Symbol" if nasdaq else "ACT Symbol"
    with table(path, "|") as reader:
        required = {key, "Security Name", "ETF", "Test Issue"}
        if not nasdaq:
            required.add("Exchange")
        if not required.issubset(reader.fieldnames or []):
            raise ValueError("unexpected symbol directory")
        footer = False
        for row in reader:
            if footer or None in row or row[key] is None:
                raise ValueError("malformed symbol directory")
            symbol = row[key].strip()
            if symbol.startswith("File Creation Time"):
                # The eight-column otherlisted file can omit the last empty
                # NASDAQ Symbol field on its timestamp line, never a listing.
                if (
                    not nasdaq
                    and reader.fieldnames
                    == [
                        "ACT Symbol",
                        "Security Name",
                        "Exchange",
                        "CQS Symbol",
                        "ETF",
                        "Round Lot Size",
                        "Test Issue",
                        "NASDAQ Symbol",
                    ]
                    and row["NASDAQ Symbol"] is None
                ):
                    row["NASDAQ Symbol"] = ""
                if any(v != "" for k, v in row.items() if k != key):
                    raise ValueError("malformed symbol directory footer")
                match = re.fullmatch(
                    r"File Creation Time:\s*([0-9]{8})\s*([0-9]{2}):?([0-9]{2})", symbol
                )
                if not match:
                    raise ValueError("invalid symbol directory timestamp")
                created = (
                    datetime.strptime("".join(match.groups()), "%m%d%Y%H%M")
                    .date()
                    .isoformat()
                )
                if stats.setdefault("directory_day", created) != created:
                    raise ValueError("mismatched symbol directory dates")
                footer = True
                continue
            if None in row.values():
                raise ValueError("malformed symbol directory")
            if row["Test Issue"] not in ("Y", "N") or row["ETF"] not in ("Y", "N"):
                raise ValueError("incomplete symbol reference")
            etf = row["ETF"] == "Y"
            venue = "NASDAQ" if nasdaq else VENUES.get(row["Exchange"])
            name = row["Security Name"]
            if row["Test Issue"] == "Y":
                stats["test_issues"] += 1
            elif (
                etf
                and re.search(r"\b(?:ETNs?|exchange[- ]traded notes?)\b", name, re.I)
            ) or (not etf and (EXCLUDED.search(name) or not EQUITY.search(name))):
                stats["other_or_unclassified"] += 1
            elif venue is None or not SYMBOL.fullmatch(symbol):
                stats["unsupported"] += 1
            else:
                yield listing(symbol, venue, "etf" if etf else "stock")
        if not footer:
            raise ValueError("truncated symbol directory")


def roster(manual: Path | None, listed: Path | None, other: Path | None):
    stats = {"test_issues": 0, "other_or_unclassified": 0, "unsupported": 0}
    output: dict[str, Listing] = {}

    def add(item):
        if not manual and output.get(item.symbol) == item:
            stats["duplicates"] = stats.get("duplicates", 0) + 1
            return
        if item.symbol in output or len(output) >= 50000:
            raise ValueError("duplicate or oversized reference roster")
        output[item.symbol] = item

    if manual and not listed and not other:
        with table(manual) as records:
            if set(records.fieldnames or []) - {"con_id"} != {
                "symbol",
                "venue",
                "asset",
            }:
                raise ValueError("unexpected roster headers")
            for row in records:
                if None in row or None in row.values():
                    raise ValueError("incomplete listing")
                add(listing(**row))
    elif listed and other and not manual:
        for path, is_primary in ((listed, True), (other, False)):
            start = len(output)
            for entry in _official(path, is_primary, stats):
                add(entry)
            if len(output) == start:
                raise ValueError("empty listing directory")
    else:
        raise ValueError("supply an approved roster or both symbol directory files")
    if not output:
        raise ValueError("empty reference roster")
    stats["stocks"] = sum(s.asset == "stock" for s in output.values())
    stats["etfs"] = len(output) - stats["stocks"]
    return output, hashlib.sha256(canonical(output)).hexdigest(), stats


def refresh(
    db: sqlite3.Connection,
    listings: dict[str, Listing],
    digest: str,
    day: date,
    *,
    accept_shrink: bool = False,
) -> dict:
    """Change only future membership, preserving each earlier session's identity."""
    with db:
        db.execute("BEGIN IMMEDIATE")
        meta = db.execute(
            """SELECT roster_date,roster_digest,max(planned_through,
            coalesce((SELECT max(day) FROM jobs),planned_through)) FROM handoff WHERE id=1"""
        ).fetchone()
        old = {
            row[0]: Listing(*row)
            for row in db.execute(
                "SELECT symbol,venue,asset,con_id FROM listings WHERE until_day IS NULL"
            )
        }
        if day.isoformat() == meta[0] and meta[1] == digest:
            return {"unchanged": True, "members": len(old)}
        if day.isoformat() <= max(meta[0], meta[2]):
            raise ValueError(
                "roster must start after the last scheduled or effective day"
            )
        if not accept_shrink and len(listings) * 10 < len(old) * 9:
            raise ValueError(
                "review universe shrink before accepting a removal over 10 percent"
            )
        changed = [item for item in listings.values() if old.get(item.symbol) != item]
        ended = [key for key, value in old.items() if listings.get(key) != value]
        db.executemany(
            "UPDATE listings SET until_day=?1 WHERE symbol=?2 AND until_day IS NULL",
            [((day - timedelta(days=1)).isoformat(), key) for key in ended],
        )
        db.executemany(
            "INSERT INTO listings(symbol,venue,asset,con_id,since) VALUES(?,?,?,?,?)",
            [(*s, day.isoformat()) for s in changed],
        )
        db.execute(
            "UPDATE handoff SET roster_date=?,roster_digest=? WHERE id=1",
            (day.isoformat(), digest),
        )
    return {
        "members": len(listings),
        "added_or_changed": len(changed),
        "closed": len(ended),
    }
