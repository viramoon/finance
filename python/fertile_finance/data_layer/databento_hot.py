"""Local, opt-in EQUS.MINI fine-grained observations. No History/Drive writer."""

from collections.abc import Iterable
from datetime import date, datetime, timedelta
from hashlib import sha256
from heapq import heappop, heappush
from io import BytesIO
import os
from pathlib import Path
from time import time_ns

import pyarrow as pa
import pyarrow.parquet as pq

from ..core.atomic_file import create_new
from ..core.epoch import unix_nanos
from .history_archive import _locked
from .history_partitions import Series, sessions
from .history_storage import directory, external
from .ingest_minutes import NY, _price, session_for
from .ingest_universe import SYMBOL

SECOND = 1_000_000_000
L1 = {"mbp-1", "tbbo", "trades"}
HOT = L1 | {"ohlcv-1s"}
HOT_RECORDS = {
    "ohlcv-1s": ("32", "ohlcv-1s"),
    "tbbo": ("1", "mbp-1"),
    "mbp-1": ("1", "mbp-1"),
    "trades": ("0", "mbp-0"),
}
# Databento 0.94 publisher IDs. A mapped export can supply a dataset
# declaration instead. Contradictory metadata must never cross streams.
PUBLISHER = {"EQUS.SUMMARY": 90, "EQUS.MINI": 95}


def validate_dataset(row: dict, dataset: str):
    if (
        ("publisher_id" not in row and "dataset" not in row)
        or row.get("dataset", dataset) != dataset
        or integer(row.get("publisher_id", PUBLISHER[dataset])) != PUBLISHER[dataset]
    ):
        raise ValueError("wrong Databento publisher")


def integer(value, maximum=(1 << 63) - 1) -> int:
    if (
        type(value) not in (int, str)
        or len(str(value)) > 20
        or not str(value).isascii()
        or not str(value).isdecimal()
        or not 0 <= int(value) < maximum
    ):
        raise ValueError("invalid Databento integer")
    return int(value)


def price(value) -> str:
    raw = integer(value)
    if not raw:
        raise ValueError("nonpositive equity price")
    return _price(str(raw), True)


def ohlcv(row: dict) -> dict:
    # DBN prices are i64 nanodollars. Share counts are unscaled integers.
    values = {k: integer(row[k]) for k in ("open", "high", "low", "close")}
    lo, hi = values["low"], values["high"]
    if not (0 < lo <= values["open"] <= hi and lo <= values["close"] <= hi):
        raise ValueError("invalid equity OHLC")
    return {
        **{k: price(v) for k, v in values.items()},
        "volume": str(integer(row["volume"], 1 << 64)),
    }


def quote(schema: str, row: dict) -> dict:
    """Retain exchange side only for trades. Never infer it from the midpoint."""
    side, action = row["side"], row["action"]
    if (
        schema not in L1
        or side not in ("A", "B", "N")
        or action not in ("A", "C", "M", "R", "T", "F", "N")
        or (schema != "mbp-1" and action != "T")
    ):
        raise ValueError("invalid L1 side or action")
    values = dict(
        ts_event=integer(row["ts_event"]),
        instrument_id=integer(row["instrument_id"], 1 << 32),
        sequence=integer(row["sequence"], 1 << 32),
        action=action,
        side=side,
        aggressor=side if action == "T" else None,
        price=price(row["price"]) if action in ("T", "F") else None,
        size=str(integer(row["size"], 1 << 32)),
    )
    if schema != "trades":
        for name in ("bid", "ask"):
            raw = row[name + "_px_00"]
            qty = integer(row[name + "_sz_00"], 1 << 32)
            # DBN UNDEF_PRICE for an absent side is not an observed price.
            if str(raw) == str((1 << 63) - 1) and not qty:
                values[name] = values[name + "_size"] = None
            else:
                values[name] = price(raw)
                values[name + "_size"] = str(qty)
    return values


class HotCache:
    """Immutable Zstd Parquet chunks. Enforce a common byte budget under one lock."""

    def __init__(self, base: Path, series: Series, config: dict):
        self.symbols = config["symbols"]
        self.pins = config.get("protected", [])
        self.limit = config["max_bytes"]
        self.window = config["hot_sessions"]
        if (
            series.source != "databento"
            or series.product != "equs.mini"
            or series.basis != "raw_unadjusted"
            or series.channel != "bars.1m"
            or set(config) - {"symbols", "protected", "max_bytes", "hot_sessions"}
            or not isinstance(self.symbols, list)
            or not 1 <= len(self.symbols) <= 32
            or any(not SYMBOL.fullmatch(s) for s in self.symbols)
            or len(set(self.symbols)) != len(self.symbols)
            or not isinstance(self.pins, list)
            or not set(self.pins) <= set(self.symbols)
            or type(self.limit) is not int
            or not 0 < self.limit <= 16 * 1024**3
            or type(self.window) is not int
            or not 1 <= self.window <= 5
        ):
            raise ValueError("invalid local Databento cache")
        self.root = directory(base / "databento-hot-v1")
        self.identity = series.identity
        self.lock = external(self.root / "write.lock")
        self.symbols = tuple(self.symbols)
        self.pins = frozenset(self.pins)
        self._revision = None
        self._used = 0

    def _admit(self, symbol: str, schema: str, day: date, now: int):
        today = datetime.fromtimestamp(unix_nanos(now) // SECOND, NY).date()
        if (
            schema not in HOT
            or symbol not in self.symbols
            or day > today
            or (today - day).days > 366
            or len(sessions(day, today)) > self.window
        ):
            raise ValueError("not in the approved fine-grained window")
        return session_for(day)

    def _trim(self, now: int, incoming: int):
        today = datetime.fromtimestamp(now // SECOND, NY).date()
        # A full walk on every tick burst would grow quadratically. If the
        # directory changed outside this writer or the day rolled, rescan.
        if (
            self._revision == (today, self.root.stat().st_mtime_ns)
            and self._used + incoming <= self.limit
        ):
            return
        active = sessions(today - timedelta(days=31), today)[-self.window :]
        oldest = str(active[0].day)
        total = incoming
        candidates = []
        for path in self.root.glob("*.parquet"):
            external(path)
            identity, symbol, day, _, _, _ = path.name.split("_")
            info = path.lstat()
            if not path.is_file() or info.st_nlink != 1:
                raise ValueError("unsafe hot partition")
            expired = (
                day < oldest or symbol not in self.symbols or identity != self.identity
            )
            if symbol in self.pins:
                if expired:
                    raise ValueError("pinned data exceeds hot session limit")
            elif expired:
                path.unlink()
                continue
            else:
                candidates.append((info.st_mtime_ns, path, info.st_size))
            total += info.st_size
        evict = []
        target = self.limit if total <= self.limit else self.limit * 9 // 10
        for _, path, size in sorted(candidates):
            if total <= target:
                break
            evict.append(path)
            total -= size
        if total > self.limit:
            raise ValueError("pinned data exceeds hot byte limit")
        for path in evict:
            path.unlink()
        self._used = total - incoming
        self._revision = today, self.root.stat().st_mtime_ns

    def trim(self, *, now: int | None = None):
        with _locked(self.lock):
            self._trim(time_ns() if now is None else now, 0)

    def write(
        self,
        symbol: str,
        schema: str,
        day: date,
        rows: Iterable[dict],
        *,
        now: int | None = None,
    ):
        now = time_ns() if now is None else now
        session = self._admit(symbol, schema, day, now)
        batch = []
        instrument = None
        for row in rows:
            validate_dataset(row, "EQUS.MINI")
            stamp = integer(row["ts_event"])
            if (
                row.get("symbol") != symbol
                or row.get("schema") != schema
                or ("rtype" in row and str(row["rtype"]) not in HOT_RECORDS[schema])
                or any(
                    field.startswith(
                        (
                            "bid_px_",
                            "ask_px_",
                            "bid_sz_",
                            "ask_sz_",
                            "bid_ct_",
                            "ask_ct_",
                        )
                    )
                    and not field.endswith("_00")
                    for field in row
                )
                or not session.opens <= stamp < session.closes
                or stamp > now
                or len(batch) >= 65536
            ):
                raise ValueError("wrong hot observation")
            observed = integer(row["instrument_id"], 1 << 32)
            if not observed or instrument not in (None, observed):
                raise ValueError("contract changed in hot batch")
            instrument = observed
            if schema == "ohlcv-1s":
                if stamp % SECOND or stamp + SECOND > now:
                    raise ValueError("invalid second bar")
                values = dict(
                    ts_event=stamp,
                    instrument_id=integer(row["instrument_id"]),
                    **ohlcv(row),
                )
            else:
                values = quote(schema, row)
            batch.append(values)
        if not batch:
            raise ValueError("empty hot partition")
        batch.sort(key=lambda item: (item["ts_event"], item.get("sequence", 0)))
        first = batch[0]["ts_event"]
        out = BytesIO()
        pq.write_table(pa.Table.from_pylist(batch), out, compression="zstd")
        data = out.getvalue()
        if len(data) > self.limit:
            raise ValueError("observation exceeds hot byte limit")
        path = external(
            self.root
            / f"{self.identity}_{symbol}_{day}_{schema}_{first:019d}_{sha256(data).hexdigest()}.parquet"
        )
        with _locked(self.lock):
            if path.exists():
                if external(path).read_bytes() != data:
                    raise ValueError("damaged local hot partition")
                return 0
            self._trim(now, len(data))
            with create_new(path) as stream:
                stream.write(data)
            self._used += len(data)
            self._revision = (
                datetime.fromtimestamp(now // SECOND, NY).date(),
                self.root.stat().st_mtime_ns,
            )
        return len(data)

    def read(self, symbol: str, schema: str, day: date, *, now: int | None = None):
        self._admit(symbol, schema, day, time_ns() if now is None else now)
        pattern = f"{self.identity}_{symbol}_{day}_{schema}_*.parquet"
        # File names sort by their earliest event. Bring overlapping chunks into
        # the merge only when needed, leaving later sessions on disk.
        active = []
        previous = None

        def advance(rows, index):
            row = next(rows, None)
            if row is not None:
                key = (row["ts_event"], row.get("sequence", 0))
                heappush(active, (key, index, row, rows))

        with _locked(self.lock):
            paths = iter(enumerate(sorted(self.root.glob(pattern))))
            upcoming = next(paths, None)
            while active or upcoming:
                if upcoming and (
                    not active
                    or int(upcoming[1].stem.split("_")[-2]) <= active[0][0][0]
                ):
                    index, path = upcoming
                    data = external(path).read_bytes()
                    if not path.stem.endswith("_" + sha256(data).hexdigest()):
                        raise ValueError("damaged local hot partition")
                    os.utime(path, follow_symlinks=False)
                    rows = pq.read_table(BytesIO(data), use_threads=False).to_pylist()
                    advance(iter(rows), index)
                    upcoming = next(paths, None)
                    continue
                key, index, row, rows = heappop(active)
                advance(rows, index)
                if previous is not None and key == previous[0]:
                    if row != previous[1]:
                        raise ValueError("conflicting hot observation")
                    continue
                previous = key, row
                yield row
