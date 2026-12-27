"""Immutable, reviewed XNYS session inputs. Preserve exact replay bytes and availability."""

from bisect import bisect_right
from dataclasses import dataclass
from datetime import date, datetime, time, timedelta
from functools import lru_cache
import hashlib
from io import FileIO
import json
from pathlib import Path
import re
from typing import BinaryIO, Generator
from zoneinfo import ZoneInfo

import exchange_calendars
import pyarrow as pa
import pyarrow.parquet as pq

from .history_storage import HISTORY_RIGHTS
from ..core.epoch import unix_nanos
from ..core.market_protocol import AssetKind, BarClosed, DecimalText, Event, U64Text

MINUTE = 60_000_000_000
MAX_FRAME = 1_048_576
HOT_SESSIONS = {
    "ingest.rows": 7,
    "bars.1m": 30,
    "bars.1d": None,
    "option.trade_quote": 7,
    "option.1m": 30,
    "option.chain": 30,
    "option.oi": 90,
}
TOKEN = re.compile(r"[a-z0-9][a-z0-9_.-]{0,63}")
VERSION = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.@-]{0,159}")
INSTRUMENT = re.compile(r"(?=.{1,129}\Z)[A-Z0-9][A-Z0-9_-]*(?:\.[A-Z0-9][A-Z0-9_-]*)*")
SCHEMA = pa.schema(
    [
        ("exchange_ts", pa.int64()),
        ("first_available_ts", pa.int64()),
        ("frame", pa.binary()),
    ]
)


def _unique(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("duplicate history field")
        result[key] = value
    return result


def _invalid_number(_):
    raise ValueError("use exact decimal strings in history")


def document(raw: bytes) -> dict:
    value = json.loads(
        raw.decode(),
        object_pairs_hook=_unique,
        parse_float=_invalid_number,
        parse_constant=_invalid_number,
    )
    if not isinstance(value, dict):
        raise ValueError("expected a history object")
    return value


def canonical(value) -> bytes:
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), allow_nan=False
    ).encode()


@dataclass(frozen=True)
class Series:
    source: str
    product: str
    channel: str
    license: str
    version: str
    hot_sessions: int | None
    basis: str

    @classmethod
    def approved(cls, entry: dict) -> "Series":
        # A disaster recovery grant alone is insufficient for remote history.
        rights = HISTORY_RIGHTS
        fields = ("source", "product", "channel", "license", "version")
        if (
            not isinstance(entry, dict)
            or set(entry) - {"hot_sessions", "basis"} != rights.union(fields)
            or any(entry[k] is not True for k in rights)
            or any(
                not isinstance(entry[k], str)
                or not (VERSION if k == "version" else TOKEN).fullmatch(entry[k])
                for k in fields
            )
            or entry["channel"] not in HOT_SESSIONS
        ):
            raise ValueError("missing explicit history permissions or invalid series")
        hot = entry.get("hot_sessions", HOT_SESSIONS[entry["channel"]])
        if hot is not None and (type(hot) is not int or hot < 0):
            raise ValueError("invalid hot session count")
        basis = entry.get("basis", "native")
        if basis not in (
            "raw_unadjusted",
            "native",
            "split_adjusted",
            "raw_split_free_reviewed",
        ):
            raise ValueError("unknown history price basis")
        return cls(
            entry["source"],
            entry["product"],
            entry["channel"],
            entry["license"],
            entry["version"],
            hot,
            basis,
        )

    @property
    def identity(self) -> str:
        # Version includes the provider revision, price basis and calendar convention.
        fields = [
            "xnys-history-v1",
            self.source,
            self.product,
            self.channel,
            self.license,
            self.version,
            self.basis,
        ]
        return hashlib.sha256(canonical(fields)).hexdigest()


@dataclass(frozen=True)
class Session:
    day: date
    opens: int
    closes: int


@lru_cache(maxsize=1)
def _calendar():
    # Importing the Nautilus catalog would make the SMA CLI depend on a native build.
    return exchange_calendars.get_calendar(
        "XNYS", start="1970-01-01", end="2100-12-31"
    ).schedule


def sessions(start: date, end: date, *, allow_empty: bool = False) -> list[Session]:
    if not date(1970, 1, 1) <= start <= end <= date(2100, 12, 31):
        raise ValueError("invalid XNYS history window")
    schedule = _calendar().loc[str(start) : str(end), ["open", "close"]]
    result = [
        Session(day.date(), int(a.value), int(b.value))
        for day, a, b in schedule.itertuples()
    ]
    if not result and not allow_empty:
        raise ValueError("no trading sessions in history window")
    return result


@lru_cache(maxsize=1)
def _futures_calendar():
    return exchange_calendars.get_calendar(
        "CMES", start="2007-01-01", end="2100-12-31"
    ).schedule


def futures_days(start: date, end: date) -> tuple[date, ...]:
    return tuple(d.date() for d in _futures_calendar().loc[str(start) : str(end)].index)


@lru_cache(maxsize=1024)
def futures_session(day: date) -> Session:
    calendar = _futures_calendar()
    if str(day) not in calendar.index:
        raise ValueError("closed futures trade date")
    opening = calendar.at[str(day), "open"]
    closing = calendar.at[str(day), "close"]
    return Session(day, int(opening.value), int(closing.value))


@lru_cache(maxsize=1)
def _minute_offsets() -> dict[date, int]:
    offsets = {}
    seq = 1
    for day, a, b in _calendar()[["open", "close"]].itertuples():
        offsets[day.date()] = seq
        seq += (int(b.value) - int(a.value)) // MINUTE
    return offsets


def minute_sequence(day: date) -> int:
    """Stable F1 numbering across separately imported, adjacent sessions."""
    return _minute_offsets()[day]


def warmup_start(end: date, channel: str, bars: int) -> date:
    """Walk actual closed XNYS sessions backwards until the plan can start."""
    if not date(1970, 1, 1) <= end <= date(2100, 12, 31) or bars <= 0:
        raise ValueError("expected a nonempty warmup period")
    calendar = _calendar().loc[: str(end), ["open", "close"]]
    # A trading day contributes at least one bar. Half days contribute
    # fewer minute bars than a normal day and may require one more session.
    for label, opening, close in calendar.tail(bars).iloc[::-1].itertuples():
        bars -= (close.value - opening.value) // MINUTE if channel == "bars.1m" else 1
        if bars <= 0:
            return label.date()
    raise ValueError("insufficient calendar history for warmup")


def hot_since(count: int | None, now: int) -> str:
    if count is None:
        return date.min.isoformat()
    if count == 0:
        return date.max.isoformat()
    calendar = _calendar()
    # Search using the actual close (including half days) in nanoseconds.
    end = bisect_right(
        range(len(calendar)), now, key=lambda idx: calendar["close"].iloc[idx].value
    )
    return calendar.index[max(0, int(end) - count)].date().isoformat()


@dataclass(frozen=True)
class Partition:
    series: Series
    instrument: str
    session: Session

    def __post_init__(self):
        if not INSTRUMENT.fullmatch(self.instrument):
            raise ValueError("invalid history instrument")

    @property
    def key(self) -> str:
        return hashlib.sha256(
            canonical(
                [self.series.identity, self.instrument, self.session.day.isoformat()]
            )
        ).hexdigest()


def _option(raw: bytes, part: Partition) -> tuple[int, int]:
    row = document(raw)
    series = part.series
    identity = {
        "source": series.source,
        "product": series.product,
        "channel": series.channel,
        "license": series.license,
        "instrument_id": part.instrument,
    }
    if (
        row.keys()
        != {*identity, "exchange_ts", "first_available_ts", "contract", "payload"}
        or any(row[k] != v for k, v in identity.items())
        or not isinstance(row["contract"], str)
        or not row["contract"]
        or not isinstance(row["payload"], dict)
    ):
        raise ValueError("option history identity or payload mismatch")
    timestamp = unix_nanos(U64Text(row["exchange_ts"]).integer)
    available = unix_nanos(U64Text(row["first_available_ts"]).integer)
    payload = row["payload"]
    fields = {
        "option.trade_quote": ("price", "size", "bid", "ask", "bid_size", "ask_size"),
        "option.1m": ("open", "high", "low", "close", "volume"),
        "option.chain": ("strike",),
        "option.oi": ("open_interest",),
    }[series.channel]
    if series.channel == "option.trade_quote" and payload.get(
        "quote_status", "paired"
    ) not in ("missing", "incomplete", "paired"):
        raise ValueError("unknown option quote status")
    if (
        series.channel == "option.trade_quote"
        and payload.get("quote_status") == "missing"
    ):
        if any(
            k not in payload or payload[k] is not None
            for k in ("bid", "ask", "bid_size", "ask_size", "quote_ts")
        ):
            raise ValueError("missing book must not contain inferred prices")
        fields = ("price", "size")
    elif (
        series.channel == "option.trade_quote"
        and payload.get("quote_status") == "incomplete"
    ):
        if (
            "bid_size" not in payload
            or "ask_size" not in payload
            or (payload["bid_size"] is not None and payload["ask_size"] is not None)
        ):
            raise ValueError("incomplete book must mark absent sizes")
        fields = tuple(
            k for k in fields if not k.endswith("_size") or payload[k] is not None
        )
    if not all(k in payload and DecimalText(payload[k]).decimal >= 0 for k in fields):
        raise ValueError("invalid option history values")
    if (
        series.channel == "option.trade_quote"
        and payload.get("quote_status") != "missing"
        and (
            "quote_ts" not in payload
            or not part.session.opens - 570 * MINUTE
            <= U64Text(payload["quote_ts"]).integer
            <= timestamp
        )
    ):
        raise ValueError("trade requires a contemporaneous or earlier quote")
    return timestamp, available


def pack(
    stream: BinaryIO, part: Partition, output: FileIO, now: int
) -> tuple[int, int]:
    """Validate one closed partition before either replica sees it."""
    session, series = part.session, part.series
    if session.closes > now:
        raise ValueError("cannot archive an open session")
    step = MINUTE if series.channel == "bars.1m" else session.closes - session.opens
    previous = None
    last, end = session.opens, session.closes
    if series.channel in ("option.trade_quote", "option.1m", "option.oi"):
        # OPRA includes post-16:00 ETF/index prints and pre-open OI reports.
        # Use the local trading date, including its actual UTC offset.
        zone = ZoneInfo("America/New_York")
        epoch = datetime(1970, 1, 1, tzinfo=ZoneInfo("UTC"))
        begin = datetime.combine(session.day, time.min, zone)
        last = (begin - epoch) // timedelta(seconds=1) * 1_000_000_000
        end = (begin + timedelta(days=1) - epoch) // timedelta(
            seconds=1
        ) * 1_000_000_000 - 1
    latest = count = size = 0
    batch = []
    with pq.ParquetWriter(output, SCHEMA, compression="zstd") as writer:
        while raw := stream.readline(MAX_FRAME + 1):
            if len(raw) > MAX_FRAME or not raw.endswith(b"\n"):
                raise ValueError("invalid history frame boundary")
            if series.channel == "ingest.rows":
                # These are evidence rows, never a synthetic F1 price or an
                # option trade. Their own timestamps remain in the payload.
                row = document(raw)
                if (
                    set(row) != {"table", "day", "symbol", "values", "captured_ns"}
                    or row["day"] != str(session.day)
                    or not isinstance(row["table"], str)
                    or not isinstance(row["values"], list)
                    or not part.instrument.startswith(row["symbol"] + ".R")
                ):
                    raise ValueError("wrong study partition")
                timestamp = session.closes
                available = unix_nanos(int(row["captured_ns"]))
            elif series.channel.startswith("bars."):
                event = Event.from_json(raw)
                event.validate_successor(previous)
                if (
                    event.stream_key
                    != (series.source, series.product, series.channel, part.instrument)
                    or event.license != series.license
                    or event.asset_kind not in (AssetKind.STOCK, AssetKind.ETF)
                    or (
                        previous is not None and previous.asset_kind != event.asset_kind
                    )
                    or not isinstance(event.payload, BarClosed)
                    or event.exchange_ts is None
                    or event.exchange_ts.integer != last + step
                    or event.payload.open_ts.integer != last
                ):
                    raise ValueError("bar coverage or history identity mismatch")
                previous = event
                timestamp = unix_nanos(event.exchange_ts.integer)
                available = unix_nanos(event.first_available_ts.integer)
            else:
                timestamp, available = _option(raw, part)
            if not last <= timestamp <= end or not timestamp <= available <= now:
                raise ValueError("unordered, out-of-session or unavailable history")
            last = timestamp
            latest = max(latest, available)
            count += 1
            size += len(raw)
            batch.append(
                {
                    "exchange_ts": timestamp,
                    "first_available_ts": available,
                    "frame": raw,
                }
            )
            if size >= 4 * MAX_FRAME or len(batch) >= 4096:
                writer.write_table(pa.Table.from_pylist(batch, schema=SCHEMA))
                batch, size = [], 0
        if batch:
            writer.write_table(pa.Table.from_pylist(batch, schema=SCHEMA))
    if not count or (previous is not None and last != session.closes):
        raise ValueError("empty or incomplete history session")
    return count, latest


def frames(path: Path, count: int) -> Generator[bytes, None, None]:
    with pq.ParquetFile(path) as file:
        if file.schema_arrow != SCHEMA or file.metadata.num_rows != count:
            raise ValueError("unexpected history partition schema or row count")
        for group in file.iter_batches(
            batch_size=512, columns=["frame"], use_threads=False
        ):
            yield from group.column(0).to_pylist()
