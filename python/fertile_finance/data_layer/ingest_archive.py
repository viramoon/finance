"""Stream closed staging partitions into the authenticated two-replica archive."""

from datetime import date, datetime, timedelta
from decimal import Decimal
from io import FileIO
from hashlib import sha256
import json
import sqlite3
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Event as Stop
from time import time_ns
from typing import BinaryIO, Iterable, Iterator, cast

import pyarrow as pa
import pyarrow.parquet as pq

from ..core.epoch import unix_nanos
from ..core.object_ref import ObjectRef
from .source_plan import (
    SEED,
    MINI,
    SUMMARY,
    TRADES,
    Access,
    Candidate,
    Plan,
    Request,
    Window,
    resolve,
    verify,
    grants_by_id,
    EQUITIES,
)
from ..core.market_protocol import AssetKind, BarClosed, Event, Gap
from .history_archive import (
    MAX_PARTITION,
    History,
    PublicationBudget,
    Receipt,
    RevisionMismatch,
    _StagingFile,
    _locked,
)
from .history_partitions import (
    MAX_FRAME,
    MINUTE,
    SCHEMA,
    Partition,
    Series,
    canonical,
    document,
    frames,
    minute_sequence,
    sessions,
)
from .history_storage import digest
from .ingest_minutes import (
    MINUTES,
    OPTIONS,
    NY,
    bars_for,
    ledger,
    seed_checked,
    session_for,
)

SETTLED_SPARSE_SCHEMA = "settled-sparse.v1"
SETTLED_SPARSE_CAUSES = ("settled_sparse", "no_trade_confirmed")
GAP_CLASSES = (
    "regular_bar",
    "explicit_zero_trade",
    "settled_sparse",
    "market_closed",
    "unlisted",
    "outside_lifecycle",
    "unreported",
    "unauthorized",
    "unsupported",
    "retryable_missing",
    "isolated",
)


def classify_session_gap(
    state: str, reason: str | None = None, *, is_option: bool = False
) -> str:
    """Classify a session or work state into the unified zero-fill-free gap taxonomy."""
    if state in ("complete", "archived", "seed", "done"):
        return "regular_bar"
    if state == "closed":
        return "market_closed"
    if state == "unlisted":
        return "unlisted"
    if state == "outside":
        return "outside_lifecycle"
    if state == "settled_sparse" or (
        state == "sparse" and reason in SETTLED_SPARSE_CAUSES
    ):
        return "settled_sparse"
    if is_option and state in ("checked", "empty"):
        return "settled_sparse"
    if state == "paused":
        return "isolated"
    if state == "blocked":
        if reason in ("not_entitled", "denied"):
            return "unauthorized"
        if reason in ("parameters", "oversized", "contract", "invalid"):
            return "unsupported"
        return "isolated"
    if state == "retry":
        if reason == "unreported":
            return "unreported"
        return "retryable_missing"
    if state in ("pending", "waiting", "running", "partial", "unplanned"):
        return "retryable_missing"
    return "isolated"


def classify_minute_code(
    code: str, session_state: str, reason: str | None = None
) -> str:
    """Classify a single coverage minute code without inferring fake zero bars."""
    if len(code) != 1:
        raise ValueError("expected a single minute coverage code")
    if code in ("b", "p", "a", "s"):
        return "regular_bar"
    if code in ("z", "q"):
        return "explicit_zero_trade"
    if code == "n":
        if session_state == "settled_sparse" or reason in SETTLED_SPARSE_CAUSES:
            return "settled_sparse"
        return "retryable_missing"
    if code in ("l", "w", "f"):
        return "retryable_missing"
    if code == "r":
        return "unreported" if reason == "unreported" else "retryable_missing"
    if code == "u":
        return "unlisted" if session_state == "unlisted" else "retryable_missing"
    if code == "x":
        return classify_session_gap(session_state, reason)
    raise ValueError(f"unknown minute coverage code: {code!r}")


class SeedValidationRequired(ValueError):
    """An older handoff has no proof that vendor identities were checked."""


class Lines:
    """The Parquet writer consumes a bounded row at a time and checks length."""

    def __init__(self, frames):
        self.iterator = iter(frames)

    def readline(self, limit):
        row = next(self.iterator, b"")
        if len(row) > limit:
            raise ValueError("oversized observation")
        return row


def _check_bars(series: Series):
    # IBKR TRADES incorporates splits as of the request, excluding dividends.
    # A later request may therefore have a different basis across a split.
    expected = {"databento": "raw_unadjusted", "ibkr": "split_adjusted"}
    if (
        series.channel != "bars.1m"
        or series.product != "underlying"
        or expected.get(series.source) != series.basis
    ):
        raise ValueError("wrong provider or price basis for underlying minutes")


def _settled_sparse_presence(row, expected: int) -> str | None:
    if row["state"] == "complete":
        return None
    if (
        row["source"] != "ibkr"
        or row["state"] != "sparse"
        or row["cause"] not in SETTLED_SPARSE_CAUSES
    ):
        raise ValueError("session is not settled for archival")
    raw_daily = row["daily"]
    if not isinstance(raw_daily, (str, bytes)) or not raw_daily:
        raise ValueError("missing settled sparse presence metadata")
    meta = document(raw_daily.encode() if isinstance(raw_daily, str) else raw_daily)
    actual = row["actual"]
    presence = meta.get("presence")
    confirmations = meta.get("confirmations")
    observed_bar = meta.get("observed_bar")
    if (
        meta.get("schema") != SETTLED_SPARSE_SCHEMA
        or meta.get("expected") != expected
        or meta.get("observed") != actual
        or type(actual) is not int
        or not 0 <= actual < expected
        or type(confirmations) is not int
        or confirmations < 2
        or not isinstance(presence, str)
        or len(presence) != expected
        or not set(presence) <= {"b", "n"}
        or presence.count("b") != actual
        or (row["cause"] == "no_trade_confirmed") != (actual == 0)
        or (observed_bar is None) != (actual == 0)
    ):
        raise ValueError("invalid settled sparse presence metadata")
    if observed_bar is not None:
        if (
            not isinstance(observed_bar, dict)
            or set(observed_bar) != {"open", "high", "low", "close", "volume"}
            or not all(isinstance(v, str) for v in observed_bar.values())
        ):
            raise ValueError("invalid settled sparse summary bar")
        o, h, low, c = (
            Decimal(observed_bar[k]) for k in ("open", "high", "low", "close")
        )
        vol = Decimal(observed_bar["volume"])
        if not (
            (
                low > 0
                or (
                    "symbol" in row.keys()
                    and row["symbol"] in ("TICK-NYSE", "TICK-NASD")
                    and row["asset"] == "index"
                    and low >= -100_000_000
                )
            )
            and low <= min(o, c) <= max(o, c) <= h <= Decimal(100_000_000)
            and Decimal(0) <= vol <= Decimal(10_000_000_000_000)
        ):
            raise ValueError("out-of-range settled sparse summary bar")
    return presence


def _validate_session_records(
    records: tuple[bytes, ...], part: Partition, presence: str | None
) -> None:
    session = part.session
    expected = (session.closes - session.opens) // MINUTE
    if len(records) != expected:
        raise ValueError("unexpected session event count")
    previous: Event | None = None
    for idx, raw in enumerate(records):
        event = Event.from_json(raw)
        event.validate_successor(previous)
        stamp = session.opens + (idx + 1) * MINUTE
        if (
            event.stream_key
            != (
                part.series.source,
                part.series.product,
                part.series.channel,
                part.instrument,
            )
            or event.license != part.series.license
            or event.asset_kind not in (AssetKind.STOCK, AssetKind.ETF)
            or (previous is not None and previous.asset_kind != event.asset_kind)
            or event.exchange_ts is None
            or event.exchange_ts.integer != stamp
        ):
            raise ValueError("bar coverage or history identity mismatch")
        if presence is None or presence[idx] == "b":
            if (
                not isinstance(event.payload, BarClosed)
                or event.payload.open_ts.integer != stamp - MINUTE
            ):
                raise ValueError("expected closed bar at present minute")
        else:
            if (
                not isinstance(event.payload, Gap)
                or event.payload.from_ts.integer != stamp - MINUTE
                or event.payload.to_ts.integer != stamp
                or event.payload.reason != "no_trade_confirmed"
            ):
                raise ValueError("expected confirmed no-trade gap at omitted minute")
        previous = event


def decode_session_frames(
    records: Iterable[bytes],
) -> tuple[dict[int, dict[str, str]], str]:
    """Decode archived session events into observed end-minute bars and presence mask.

    Never fabricates OHLCV rows for confirmed no-trade omitted minutes.
    """
    observed: dict[int, dict[str, str]] = {}
    mask: list[str] = []
    previous: Event | None = None
    for idx, raw in enumerate(records):
        event = Event.from_json(raw)
        event.validate_successor(previous)
        minute = 571 + idx
        if isinstance(event.payload, BarClosed):
            mask.append("b")
            observed[minute] = {
                "open": str(event.payload.open),
                "high": str(event.payload.high),
                "low": str(event.payload.low),
                "close": str(event.payload.close),
                "volume": str(event.payload.volume),
            }
        elif (
            isinstance(event.payload, Gap)
            and event.payload.reason == "no_trade_confirmed"
        ):
            mask.append("n")
        else:
            raise ValueError("unexpected event payload in archived session")
        previous = event
    return observed, "".join(mask)


def _pack_sparse_bars(
    stream: BinaryIO, part: Partition, presence: str, output: FileIO, now: int
) -> tuple[int, int]:
    session, series = part.session, part.series
    if session.closes > now:
        raise ValueError("cannot archive an open session")
    expected = (session.closes - session.opens) // MINUTE
    if len(presence) != expected or "n" not in presence:
        raise ValueError("invalid settled sparse presence mask")
    previous: Event | None = None
    last = session.opens
    latest = count = size = 0
    batch = []
    with pq.ParquetWriter(output, SCHEMA, compression="zstd") as writer:
        while raw := stream.readline(MAX_FRAME + 1):
            if len(raw) > MAX_FRAME or not raw.endswith(b"\n") or count >= expected:
                raise ValueError("invalid history frame boundary")
            event = Event.from_json(raw)
            event.validate_successor(previous)
            if (
                event.stream_key
                != (series.source, series.product, series.channel, part.instrument)
                or event.license != series.license
                or event.asset_kind not in (AssetKind.STOCK, AssetKind.ETF)
                or (previous is not None and previous.asset_kind != event.asset_kind)
                or event.exchange_ts is None
                or event.exchange_ts.integer != last + MINUTE
            ):
                raise ValueError("bar coverage or history identity mismatch")
            if presence[count] == "b":
                if (
                    not isinstance(event.payload, BarClosed)
                    or event.payload.open_ts.integer != last
                ):
                    raise ValueError("bar coverage or history identity mismatch")
            else:
                if (
                    not isinstance(event.payload, Gap)
                    or event.payload.from_ts.integer != last
                    or event.payload.to_ts.integer != last + MINUTE
                    or event.payload.reason != "no_trade_confirmed"
                ):
                    raise ValueError("sparse gap coverage mismatch")
            previous = event
            timestamp = unix_nanos(event.exchange_ts.integer)
            available = unix_nanos(event.first_available_ts.integer)
            if (
                not last <= timestamp <= session.closes
                or not timestamp <= available <= now
            ):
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
    if count != expected or last != session.closes:
        raise ValueError("empty or incomplete history session")
    return count, latest


def _publish_sparse_bars(
    history: History,
    part: Partition,
    stream: BinaryIO,
    presence: str,
    *,
    expected_marker: str | None = None,
    budget: PublicationBudget | None = None,
) -> Receipt:
    history._authorize(part)
    key = part.key
    with _locked(history._lock(key)), TemporaryDirectory(dir=history.root) as temp:
        body = Path(temp) / "body"
        with _StagingFile(
            body, min(MAX_PARTITION, history.budget), history.levels[3]
        ) as output:
            count, latest = _pack_sparse_bars(stream, part, presence, output, time_ns())
        item = Receipt(key, digest(body), body.stat().st_size, count, latest)
        if expected_marker is not None and expected_marker != f"{key}:{item.sha256}":
            raise RevisionMismatch("staged data differs from committed history")
        if item.size > min(MAX_PARTITION, history.budget):
            raise ValueError("history partition too large")
        index = Path(temp) / "receipt"
        signed = item.encode(history.secret)
        index.write_bytes(signed)
        with history._index() as db:
            prior = db.execute(
                "SELECT receipt FROM cache WHERE key=?", (key,)
            ).fetchone()
        if prior and prior["receipt"] != signed:
            raise RevisionMismatch("conflicting local history receipt")
        index_hash = digest(index)

        def check_receipts(conflict: type[ValueError] = ValueError):
            for volume in history.volumes:
                if (
                    volume.exists(key + ".json")
                    and volume.checksum(key + ".json") != index_hash
                ):
                    raise conflict("conflicting or damaged history archive")

        check_receipts(RevisionMismatch)
        if budget is not None:
            budget.reserve()
        for name, path, expected in (
            (item.object, body, item.sha256),
            (key + ".json", index, index_hash),
        ):
            if path == index:
                check_receipts()
            for volume in history.volumes:
                volume.put(name, path)
                if volume.checksum(name) != expected:
                    raise ValueError("conflicting or damaged history archive")
        with _locked(history.root / "admission.lock"):
            with history._index() as db:
                existing = db.execute(
                    "SELECT size FROM cache WHERE key=?", (key,)
                ).fetchone()
            delta = item.size - (existing[0] if existing else 0)
            history._make_room(key, max(0, delta), staged=True)
            history._install(part, item, body, 0)
    return item


def _handoff(owner, session, instrument, seed, broker, history, *, bound=None):
    """The v1 day boundary selects a whole series, never individual minutes."""
    # Cold recovery creates an empty reference handoff dated yesterday.
    # Without a seed license this date conveys no Databento ownership.
    is_seed = (
        owner["seed_license"] is not None and str(session.day) <= owner["through_day"]
    )
    feed = SEED if is_seed else TRADES
    series = (
        bound.series
        if bound is not None
        else history.series[seed if is_seed else broker]
    )
    _check_bars(series)
    part = Partition(series, instrument, session)
    if (
        feed.source != series.source
        or series.license != owner["seed_license" if is_seed else "ib_license"]
    ):
        raise ValueError("different history provider or license")
    return part, feed


def _candidate(history, part, feed, owner, row):
    day = part.session
    available = max(owner["imported_ns"], row["updated_ns"])
    expected = (day.closes - day.opens) // MINUTE
    presence = _settled_sparse_presence(row, expected)
    marker = row["archive"]
    cached = history.cached_receipt(part)
    if cached:
        actual = f"{cached.key}:{cached.sha256}"
        if (
            marker not in (None, actual)
            or cached.rows != expected
            or row["expected"] != expected
        ):
            raise ValueError("staged history receipt mismatch")
        if marker is None:
            # Publication may have stopped before updating the ledger. Resolving
            # never repairs this marker or mutates lease/access timestamps.
            raise ValueError("reconcile unmarked cached history before binding")
        marker = actual
        available = max(available, cached.available)
    if marker is not None:
        key, _, content = marker.partition(":")
        if key != part.key:
            raise ValueError("staged history receipt mismatch")
        local = cached is not None
    else:
        records = tuple(_bars(row, part.series, part.instrument, owner["imported_ns"]))
        _validate_session_records(records, part, presence)
        content = sha256(b"".join(records)).hexdigest()
        local = True
    # The v1 series version is opaque. Preserve it in Series; the pre-existing
    # partition key covers version, license and basis, and the ref pins its bytes.
    seconds, nanos = divmod(row["updated_ns"], 1_000_000_000)
    encoding = "parquet" if marker else "frames"
    ref = ObjectRef(
        "dataset_bars",
        f"minutes/{part.key}/{encoding}",
        f"r{seconds}.{nanos}",
        "sha256:" + content,
    )
    return Candidate(
        part.series,
        feed.stream,
        part.instrument,
        row["symbol"],
        AssetKind(row["asset"]),
        Window(day.day, "xnys-history-v1", ((day.opens, day.closes),)),
        ref,
        available,
        row["updated_ns"],
        receipt=marker,
        local=local,
        state="settled_sparse" if presence else "regular_bar",
        listing_id=row["con_id"],
    )


def _equity_candidate(part: Partition, feed, receipt, asset):
    seconds, nanos = divmod(receipt.available, 1_000_000_000)
    session = part.session
    if receipt.rows != (session.closes - session.opens) // MINUTE:
        raise ValueError("incomplete EQUS session")
    return Candidate(
        part.series,
        feed.stream,
        part.instrument,
        part.instrument.rpartition(".")[0],
        asset,
        Window(session.day, "xnys-history-v1", ((session.opens, session.closes),)),
        ObjectRef(
            "dataset_bars",
            f"minutes/{part.key}/parquet",
            f"r{seconds}.{nanos}",
            "sha256:" + receipt.sha256,
        ),
        receipt.available,
        receipt.available,
        receipt=part.key + ":" + receipt.sha256,
    )


def _equity_plan(history, request, access, checked_ns):
    # Unlike the dated v1 handoff there can be multiple datasets on a day.
    # A plan pins exactly one, including when one of its sessions is cold.
    feed = request.feed
    grants = grants_by_id(access)
    choices = [
        s
        for s in history.series.values()
        if (s.source, s.product, s.channel, s.basis)
        == (feed.source, feed.product, "bars.1m", "raw_unadjusted")
        and (feed, s.license) in grants
    ]
    if len(choices) > 1:
        raise ValueError("ambiguous EQUS series version")
    parts = []
    if choices:
        series = choices[0]
        right = grants[feed, series.license]
        if right.configured and right.permits(request, checked_ns):
            for session in sessions(request.start, request.end):
                part = Partition(series, request.key, session)
                receipt = history.cached_receipt(part)
                if receipt is not None:
                    parts.append(_equity_candidate(part, feed, receipt, request.asset))
    return resolve(request, parts, grants.values(), checked_ns=checked_ns)


def _equity_sessions(history, request, items):
    for session in sessions(request.start, request.end):
        item = items[session.day]
        if (
            item.synthetic
            or item.feed != request.feed
            or item.feed not in (MINI, SUMMARY)
        ):
            raise ValueError("unexpected bound equity source")
        part = Partition(item.series, request.key, session)
        with history.lease(part, as_of=request.cutoff_ns, local_only=True) as (
            path,
            receipt,
        ):
            if item != _equity_candidate(part, item.feed, receipt, request.asset):
                raise ValueError("equity receipt changed after binding")
            rows = tuple(frames(path, receipt.rows))
        _validate_session_records(rows, part, None)
        if Event.from_json(rows[0]).asset_kind != request.asset:
            raise ValueError("different instrument kind")
        yield part, rows


def plan_minutes(
    base: Path,
    history: History,
    request: Request,
    *,
    seed: str = "",
    broker: str = "",
    access: Iterable[Access],
    checked_ns: int,
) -> Plan:
    """Snapshot the v1 ledger locally. Never contact an archive replica or supplier."""
    if (
        request.asset not in EQUITIES
        or request.mode != "history"
        or request.channel != "bars.1m"
    ):
        raise ValueError("unsupported by minutes-v1 reader")
    if request.feed in (MINI, SUMMARY):
        return _equity_plan(history, request, access, checked_ns)
    symbol, _, venue = request.key.rpartition(".")
    items = []
    gaps = {}
    rights = grants_by_id(access)
    with ledger(base, MINUTES) as db:
        db.execute("BEGIN")
        owner = db.execute("SELECT * FROM handoff WHERE id=1").fetchone()
        for day in sessions(request.start, request.end):
            if (
                str(day.day) <= owner["through_day"]
                and owner["seed_license"] is None
                and not db.execute(
                    """SELECT 1 FROM jobs WHERE day=? AND symbol=? AND venue=?
                       AND source='ibkr' AND archive IS NOT NULL""",
                    (str(day.day), symbol, venue),
                ).fetchone()
            ):
                continue
            part, feed = _handoff(owner, day, request.key, seed, broker, history)
            if request.feed is not None and request.feed != feed:
                gaps[day.day] = "different_feed"
                continue
            if request.basis not in ("segmented", part.series.basis):
                gaps[day.day] = "incompatible_basis"
                continue
            grant = rights.get((feed, part.series.license))
            if not grant or not grant.permits(request, checked_ns):
                gaps[day.day] = "unauthorized"
                continue
            if grant.configured is not True:
                gaps[day.day] = "disabled"
                continue
            if feed == SEED and not seed_checked(db):
                raise SeedValidationRequired(
                    "revalidate original Databento export with init"
                )
            row = db.execute(
                "SELECT * FROM jobs WHERE day=? AND symbol=? AND venue=? AND source=?",
                (str(day.day), symbol, venue, feed.source),
            ).fetchone()
            if row is None:
                continue
            if row["asset"] != request.asset:
                raise ValueError("different instrument kind")
            state = classify_session_gap(row["state"], row["cause"])
            if state not in ("regular_bar", "settled_sparse"):
                gaps[day.day] = state
                continue
            items.append(_candidate(history, part, feed, owner, row))
    return resolve(request, items, rights.values(), checked_ns=checked_ns, missing=gaps)


def read_sessions(
    base: Path,
    history: History,
    instrument: str,
    start: date,
    end: date,
    *,
    seed: str = "",
    broker: str = "",
    as_of: int | None = None,
    allow_sparse: bool = False,
    plan: Plan | None = None,
    access: Iterable[Access] = (),
) -> Iterator[tuple[Partition, tuple[bytes, ...]]]:
    """Yield one labelled session at a time. Never splice unlike price bases.

    Prefer an authenticated archive receipt once published. Otherwise validate
    the local, complete staging page under the same explicit series grant.
    When ``allow_sparse=True``, post-close re-verified IBKR sparse sessions are
    also yielded with explicit ``gap`` (``no_trade_confirmed``) frames at omitted
    minutes, never zero-filled bars.
    """
    pinned = {}
    rights = {}
    if plan is not None:
        req = plan.request
        if (instrument, start, end) != (req.key, req.start, req.end) or (
            as_of is not None and as_of != req.cutoff_ns
        ):
            raise ValueError("different bound instrument, dates or cutoff")
        access = tuple(access)
        rights = grants_by_id(access)
        pinned = {
            item.window.day: item for item in verify(plan, access, checked_ns=time_ns())
        }
        if req.feed in (MINI, SUMMARY):
            if (
                req.mode != "history"
                or req.channel != "bars.1m"
                or req.asset not in EQUITIES
            ):
                raise ValueError("unsupported EQUS reader")
            yield from _equity_sessions(history, req, pinned)
            return
        for item in pinned.values():
            item.require_legacy_writer()
            if item.synthetic or req.mode != "history":
                raise ValueError("unsupported v1 reader")
        as_of = req.cutoff_ns
        allow_sparse = req.allow_sparse
    cutoff = unix_nanos(time_ns() if as_of is None else as_of)
    symbol, _, venue = instrument.rpartition(".")
    asset = con_id = None
    state_clause = (
        "(state='complete' OR (source='ibkr' AND state='sparse' AND cause IN ('settled_sparse','no_trade_confirmed')))"
        if allow_sparse
        else "state='complete'"
    )
    with ledger(base, MINUTES) as db:
        owner = db.execute(
            "SELECT through_day,seed_license,ib_license,imported_ns FROM handoff WHERE id=1"
        ).fetchone()
        days = sessions(start, end)
        if str(days[0].day) <= owner["through_day"] and not seed_checked(db):
            raise SeedValidationRequired(
                "revalidate original Databento export with init"
            )
        for session in days:
            day = str(session.day)
            bound = pinned[session.day] if plan is not None else None
            part, feed = _handoff(
                owner, session, instrument, seed, broker, history, bound=bound
            )
            source = feed.source
            row = db.execute(
                f"""SELECT * FROM jobs WHERE day=? AND symbol=? AND venue=? AND source=?
                          AND asset IN ('stock','etf')
                          AND {state_clause} AND updated_ns<=?""",
                (day, symbol, venue, source, cutoff),
            ).fetchone()
            if (
                row is None
                or (
                    owner["seed_license"] is None
                    and day <= owner["through_day"]
                    and row["archive"] is None
                )
                or session.closes > cutoff
                or owner["imported_ns"] > cutoff
                or row["updated_ns"] < session.closes
            ):
                raise ValueError("no complete history at strategy time")
            if (asset is not None and row["asset"] != asset) or (
                con_id is not None and row["con_id"] not in (None, con_id)
            ):
                raise ValueError("listing identity changed across history sessions")
            asset, con_id = row["asset"], row["con_id"] or con_id
            expected_count = (session.closes - session.opens) // MINUTE
            presence = _settled_sparse_presence(row, expected_count)
            marker = row["archive"]
            if bound is not None:
                if bound != _candidate(history, part, feed, owner, row):
                    raise ValueError("minute partition changed after binding")
                marker = bound.receipt
            if marker is None:
                records = (
                    _staged_bars(history, part, row, owner["imported_ns"], cutoff)
                    if bound is None
                    else tuple(
                        _bars(row, part.series, part.instrument, owner["imported_ns"])
                    )
                )
                _validate_session_records(records, part, presence)
            else:
                with history.lease(
                    part, as_of=cutoff, local_only=bound is not None
                ) as (path, receipt):
                    if (
                        f"{receipt.key}:{receipt.sha256}" != marker
                        or receipt.rows != row["expected"]
                        or row["expected"] != expected_count
                    ):
                        raise ValueError("staged history receipt mismatch")
                    records = tuple(frames(path, receipt.rows))
                _validate_session_records(records, part, presence)
            if plan is not None and bound is not None:
                if not rights[bound.feed, bound.series.license].permits(
                    plan.request, time_ns()
                ):
                    raise ValueError("expired or revoked minute permission")
            yield part, records


def _staged_bars(history: History, part: Partition, row, imported_ns: int, cutoff: int):
    values = tuple(_bars(row, part.series, part.instrument, imported_ns))
    if row["archive"] is None and not history.published(part):
        return values
    with history.lease(part, as_of=cutoff) as (path, receipt):
        if row["archive"] not in (None, f"{receipt.key}:{receipt.sha256}"):
            raise ValueError("staged history receipt mismatch")
        verified = tuple(frames(path, receipt.rows))
    if values == verified:
        return values
    # Older radar cursors lack the confirmed conId or the new seed check.
    # Preserve exact bytes only for a verified pre-existing publication.
    if (
        row["state"] == "complete"
        and (part.series.source == "databento" or row["con_id"] is not None)
        and verified
        == tuple(_bars(row, part.series, part.instrument, imported_ns, legacy=True))
    ):
        return verified
    raise ValueError("staged version conflicts with published history")


def _bars(row, series, instrument: str, imported_ns: int, *, legacy: bool = False):
    day = date.fromisoformat(row["day"])
    session = session_for(day)
    count = (session.closes - session.opens) // MINUTE
    presence = _settled_sparse_presence(row, count)
    bars = bars_for(row)
    if presence is None:
        if len(bars) != count or row["actual"] != count or row["expected"] != count:
            raise ValueError("inconsistent minute coverage")
    else:
        if legacy:
            raise RevisionMismatch("settled sparse sessions have no legacy format")
        if len(bars) != row["actual"] or row["expected"] != count:
            raise ValueError("inconsistent settled sparse coverage")
    start = minute_sequence(day)
    identity = ""
    if not legacy:
        if series.source == "databento":
            identity = "checked/"
        elif row["con_id"] is not None:
            identity = f"{row['con_id']}/"
    for i in range(count):
        stamp = session.opens + (i + 1) * MINUTE
        minute = 571 + i
        if presence is None or presence[i] == "b":
            if minute not in bars:
                raise ValueError("inconsistent minute coverage")
            values = bars[minute]
            if set(values) != {"open", "high", "low", "close", "volume"}:
                raise ValueError("invalid bar")
            kind = "bar_closed"
            payload: dict[str, str] = {"open_ts": str(stamp - MINUTE), **values}
        else:
            if minute in bars:
                raise ValueError("unexpected bar in confirmed no-trade minute")
            kind = "gap"
            payload = {
                "from_ts": str(stamp - MINUTE),
                "to_ts": str(stamp),
                "reason": "no_trade_confirmed",
            }
        yield (
            canonical(
                dict(
                    schema_version="1.0",
                    source=series.source,
                    product=series.product,
                    channel=series.channel,
                    asset_kind=row["asset"],
                    instrument_id=instrument,
                    venue=row["venue"],
                    exchange_ts=str(stamp),
                    receive_ts=str(row["updated_ns"]),
                    first_available_ts=str(max(row["updated_ns"], imported_ns)),
                    epoch="1",
                    seq=str(start + i),
                    cursor=f"historical/{series.source}/{identity}{stamp}",
                    revision="0",
                    license=series.license,
                    kind=kind,
                    payload=payload,
                )
            )
            + b"\n"
        )


def _frame(series, symbol, contract, ts, available, payload):
    return (
        canonical(
            dict(
                source=series.source,
                product=series.product,
                license=series.license,
                channel=series.channel,
                instrument_id=symbol,
                contract=contract,
                exchange_ts=str(ts),
                first_available_ts=str(max(available, ts)),
                payload=payload,
            )
        )
        + b"\n"
    )


def _trades(db, series, symbol: str, day: date, expected: int):
    # US equity trading days cannot contain a DST transition. ms_of_day is ET.
    midnight = session_for(day).opens - 570 * MINUTE
    count = 0
    cursor = db.execute(
        """SELECT contract,ms,received_ns,payload FROM prints WHERE day=? AND symbol=?
        ORDER BY ms,contract,seq,exchange,condition""",
        (str(day), symbol),
    )
    for row in cursor:
        info = json.loads(row["payload"])
        book = info.pop("quote")
        info["size"] = str(info["size"])
        info["received_ns"] = str(row["received_ns"])
        info["correction"] = info["condition"] in (40, 41, 42, 43, 44, 117)
        if book is None:
            info.update(
                quote_status="missing",
                bid=None,
                ask=None,
                bid_size=None,
                ask_size=None,
                quote_ts=None,
            )
        else:
            info.update(
                quote_status="paired",
                quote_ts=str(midnight + book.pop("ms_of_day") * 1_000_000),
            )
            for key in ("bid_size", "ask_size"):
                if book[key] is None:
                    info["quote_status"] = "incomplete"
                else:
                    book[key] = str(book[key])
            info.update(book)
        ts = midnight + row["ms"] * 1_000_000
        count += 1
        yield _frame(series, symbol, row["contract"], ts, row["received_ns"], info)
    if count != expected:
        raise ValueError("incomplete option partition")


def _aggregates(db, series, symbol: str, day: date, expected: int, *, legacy=False):
    """Per-contract, observed trades only. Never invent a zero-volume minute."""
    midnight = session_for(day).opens - 570 * MINUTE
    bucket = None
    active = {}
    count = 0

    def emit(at):
        for contract, (o, h, low, c, volume, available) in sorted(active.items()):
            yield _frame(
                series,
                symbol,
                contract,
                at,
                available,
                dict(
                    open=format(o, "f"),
                    high=format(h, "f"),
                    low=format(low, "f"),
                    close=format(c, "f"),
                    volume=str(volume),
                    basis="observed_non_correction_trades",
                ),
            )

    # A signed sequence number is not a global clock across exchanges.
    # Match the research projection for simultaneous prints. Retain the
    # original sequence ordering for evidence predating stream positions.
    position = (
        ""
        if legacy
        else """
        CAST(json_extract(payload,'$.stream_start_ns') AS INTEGER) NULLS LAST,
        CAST(json_extract(payload,'$.trade_order') AS INTEGER) NULLS LAST,"""
    )
    for row in db.execute(
        f"""SELECT ms,contract,received_ns,payload FROM prints WHERE day=? AND symbol=?
        ORDER BY ms,contract,{position}seq,exchange,condition""",
        (str(day), symbol),
    ):
        count += 1
        p = json.loads(row["payload"])
        if (
            p["condition"] in (40, 41, 42, 43, 44, 117)
            or p["size"] <= 0
            or Decimal(p["price"]) <= 0
            or date.fromisoformat(p["expiry"]) < day
        ):
            continue
        ts = midnight + (row["ms"] // 60_000 + 1) * MINUTE
        if bucket is not None and bucket != ts:
            yield from emit(bucket)
            active = {}
        bucket = ts
        price = Decimal(p["price"])
        contract = row["contract"]
        o, h, low, _, volume, available = active.get(
            contract, (price, price, price, price, 0, 0)
        )
        active[contract] = (
            o,
            max(h, price),
            min(low, price),
            price,
            volume + p["size"],
            max(available, row["received_ns"]),
        )
    if count != expected:
        raise ValueError("incomplete input for option bars")
    if bucket is not None:
        yield from emit(bucket)


def save_progress(db, queue: str, day: str, name: str):
    with db:
        db.execute(
            "INSERT OR REPLACE INTO archive_progress VALUES(?,?,?)",
            (queue, day, name),
        )


def batch_keys(db, series: Series, query: str, parameters, name: str, limit: int):
    """Rotate each staging queue even when its first partition stays invalid.

    A cursor is only a scheduling hint. Each visit rechecks both eligibility and
    the receipt, including after a crash or a wrap to an older eligible day.
    """
    if name not in ("symbol", "underlying"):
        raise ValueError("unexpected archive key")
    db.execute("""CREATE TABLE IF NOT EXISTS archive_progress(
        series TEXT PRIMARY KEY, day TEXT NOT NULL, name TEXT NOT NULL)""")
    cursor = db.execute(
        "SELECT day,name FROM archive_progress WHERE series=?", (series.identity,)
    ).fetchone()
    after = tuple(cursor) if cursor else ("", "")
    keys = []
    for op in (">", "<="):
        room = limit - len(keys)
        if not room or (op == "<=" and not cursor):
            break
        keys.extend(
            db.execute(
                query + f" AND (day,{name}) {op} (?,?) ORDER BY day,{name} LIMIT ?",
                (*parameters, *after, room),
            ).fetchall()
        )
    if keys:
        save_progress(db, series.identity, *keys[-1])
    return keys


def _minute_dependency(history, alias, license_id, instrument, day, marker):
    names = [
        key
        for key, s in history.series.items()
        if (alias is True or key == alias)
        and (s.source, s.product, s.channel, s.basis, s.license)
        == ("thetadata", "options", "option.1m", "native", license_id)
    ]
    if len(names) != 1:
        raise ValueError("ambiguous option minute series")
    (part,) = history.window(names[0], instrument, day, day)
    if not isinstance(marker, str) or not marker.startswith(part.key + ":"):
        raise ValueError("different option minute version")
    try:
        history.verify_copies(part, marker)
    except FileNotFoundError:
        # A marked minute series is normally skipped by the derived writer.
        # Recover to empty stores only if neither index exists. A surviving
        # replica or an unreadable store must still fail the release check.
        if history.published(part, remote_only=True):
            raise
        return part
    return None


def _publish_minutes(history, db, part, row, budget):
    marker = row["minute_archive"]

    def write(*, legacy):
        frames = _aggregates(
            db,
            part.series,
            part.instrument,
            part.session.day,
            row["trades"],
            legacy=legacy,
        )
        return history.publish(
            part, cast(BinaryIO, Lines(frames)), expected_marker=marker, budget=budget
        )

    try:
        return write(legacy=False)
    except RevisionMismatch:
        # Earlier producers always used sequence order. Only reproduce those
        # bytes when bound to the exact prior digest, including a crash after
        # publication but before the staging marker was recorded.
        if marker is None:
            with history.lease(part) as (_, prior):
                marker = f"{prior.key}:{prior.sha256}"
        return write(legacy=True)


def _restore_minutes(history, db, part, row, budget):
    restored = _publish_minutes(history, db, part, row, budget)
    history.verify_copies(part, row["minute_archive"])
    return restored.rows


def publish(
    base: Path,
    history: History,
    alias: str,
    *,
    limit: int = 100,
    release: bool = False,
    require_minutes: bool | str = False,
    minute_budget: PublicationBudget | None = None,
    stop: Stop | None = None,
    start: date | None = None,
    end: date | None = None,
    only_symbol: str | None = None,
) -> dict:
    """A successful publish includes independent readback of both signed copies."""
    series = history.series[alias]
    bars = series.channel == "bars.1m"
    trades = series.channel == "option.trade_quote"
    if not 1 <= limit <= 100_000 or (start and end and start > end):
        raise ValueError("invalid archive batch size")
    if minute_budget is None:
        minute_budget = PublicationBudget(limit)
    if not 0 <= minute_budget.remaining <= limit:
        raise ValueError("invalid option minute recovery budget")
    if bars:
        _check_bars(series)
    elif not (
        series.source == "thetadata"
        and series.product == "options"
        and series.basis == "native"
        and (trades or series.channel == "option.1m")
    ):
        raise ValueError("unexpected capture series")
    if release and not (trades or bars):
        raise ValueError(
            "only the original trade tape or complete minute input can authorize release"
        )
    last = (
        datetime.now(NY).date() if bars else datetime.now(NY).date() - timedelta(days=1)
    )
    first = start or date.min
    last = min(end or last, last)
    status = {"partitions": 0, "released": 0, "rows": 0, "errors": 0}
    marker = "archive" if bars or trades else "minute_archive"
    with ledger(base, MINUTES if bars else OPTIONS, write=True) as db:
        if bars:
            if series.source == "databento" and not seed_checked(db):
                raise SeedValidationRequired(
                    "revalidate original Databento export with init"
                )
            grants = db.execute(
                "SELECT ib_license,seed_license,imported_ns FROM handoff WHERE id=1"
            ).fetchone()
            license_id = grants[0 if series.source == "ibkr" else 1]
            imported_ns = grants["imported_ns"]
            query = """SELECT day,symbol FROM jobs
                      WHERE (state='complete' OR (source='ibkr' AND state='sparse' AND cause IN ('settled_sparse','no_trade_confirmed')))
                      AND source=? AND day BETWEEN ? AND ?
                      AND asset IN ('stock','etf')
                      AND bars IS NOT NULL"""
            parameters = (series.source, str(first), str(last))
        else:
            imported_ns = 0
            license_id = db.execute(
                "SELECT license FROM tape_owner WHERE id=1"
            ).fetchone()[0]
            query = """SELECT day,symbol FROM tape_series WHERE day BETWEEN ? AND ? AND
                      day IN (SELECT day FROM tape_days WHERE active=0)
                      AND NOT EXISTS(SELECT 1 FROM print_conflicts c WHERE c.day=tape_series.day AND c.symbol=tape_series.symbol)
                      AND EXISTS(SELECT 1 FROM prints p WHERE p.day=tape_series.day AND p.symbol=tape_series.symbol)"""
            parameters = (str(first), str(last))
            if trades and release and require_minutes:
                # A failed or empty derivative must not prevent archival of
                # the original evidence. Only its local release needs to wait.
                query += " AND (archive IS NULL OR minute_archive IS NOT NULL)"
        if license_id != series.license:
            raise ValueError("archive license does not match the local owner")
        if not release:
            query += f" AND {marker} IS NULL"
        if only_symbol is None:
            keys = batch_keys(db, series, query, parameters, "symbol", limit)
        else:
            # One request must not consume or move the continuous batch cursor.
            if not bars or not start or start != end or release:
                raise ValueError(
                    "targeted publication requires a single retained session"
                )
            keys = db.execute(
                query + " AND symbol=?", (*parameters, only_symbol)
            ).fetchall()
        for date_text, symbol in keys:
            if stop is not None and stop.is_set():
                break
            day = date.fromisoformat(date_text)
            try:
                can_release = release
                sparse_presence: str | None = None
                if bars:
                    row = db.execute(
                        "SELECT * FROM jobs WHERE day=? AND symbol=?",
                        (date_text, symbol),
                    ).fetchone()
                    if (
                        row is None
                        or row["bars"] is None
                        or row["source"] != series.source
                    ):
                        raise ValueError("minute staging changed")
                    expected_count = (
                        session_for(day).closes - session_for(day).opens
                    ) // MINUTE
                    sparse_presence = _settled_sparse_presence(row, expected_count)
                    instrument = f"{symbol}.{row['venue']}"
                    frames = _bars(row, series, instrument, imported_ns)
                else:
                    with db:
                        db.execute(
                            "UPDATE tape_days SET sealed=1 WHERE day=? AND active=0 AND sealed=0",
                            (date_text,),
                        )
                    row = db.execute(
                        """SELECT s.* FROM tape_series s JOIN tape_days t USING(day)
                                   WHERE day=? AND symbol=? AND sealed=1 AND active=0
                                   AND NOT EXISTS(SELECT 1 FROM print_conflicts c WHERE c.day=s.day AND c.symbol=s.symbol)""",
                        (date_text, symbol),
                    ).fetchone()
                    if row is None:
                        raise ValueError("still recording this day")
                    if trades and require_minutes and row["minute_archive"] is None:
                        can_release = False
                    instrument = symbol
                    if trades:
                        frames = _trades(db, series, symbol, day, row["trades"])
                (part,) = history.window(alias, instrument, day, day)
                if (
                    bars
                    and row[marker] is None
                    and (series.source == "databento" or row["con_id"] is not None)
                ):
                    frames = iter(
                        _staged_bars(history, part, row, imported_ns, time_ns())
                    )
                if row[marker] is not None and not row[marker].startswith(
                    part.key + ":"
                ):
                    raise ValueError("different history version")
                if not bars and not trades:
                    receipt = _publish_minutes(history, db, part, row, minute_budget)
                elif sparse_presence is not None:
                    receipt = _publish_sparse_bars(
                        history,
                        part,
                        cast(BinaryIO, Lines(frames)),
                        sparse_presence,
                        expected_marker=row[marker],
                    )
                else:
                    try:
                        receipt = history.publish(
                            part,
                            cast(BinaryIO, Lines(frames)),
                            expected_marker=row[marker],
                        )
                    except RevisionMismatch:
                        # Re-create old producer bytes even on empty replacement
                        # storage, but only under the exact existing marker.
                        if not bars or row[marker] is None:
                            raise
                        legacy = _bars(
                            row, series, instrument, imported_ns, legacy=True
                        )
                        receipt = history.publish(
                            part,
                            cast(BinaryIO, Lines(legacy)),
                            expected_marker=row[marker],
                        )
                mark = f"{receipt.key}:{receipt.sha256}"
                if row[marker] is not None and row[marker] != mark:
                    raise ValueError("refusing to release a different archive revision")
                if trades and can_release and require_minutes:
                    try:
                        missing = _minute_dependency(
                            history,
                            require_minutes,
                            license_id,
                            symbol,
                            day,
                            row["minute_archive"],
                        )
                        if missing is not None and minute_budget.remaining:
                            recovered = _restore_minutes(
                                history, db, missing, row, minute_budget
                            )
                            status["partitions"] += 1
                            status["rows"] += recovered
                        elif missing is not None:
                            # The main minute writer used this batch's budget.
                            # Keep the verified raw archive and retry release.
                            can_release = False
                    except (OSError, TypeError, ValueError, KeyError):
                        # The raw backup remains useful even if an associated
                        # derivative has changed version or lost a replica.
                        can_release = False
                        status["errors"] += 1
                with db:
                    if bars:
                        updated = db.execute(
                            """UPDATE jobs SET archive=?,bars=CASE WHEN ? THEN NULL ELSE bars END
                            WHERE day=? AND symbol=? AND updated_ns=? AND state=? AND cause IS ?
                            AND bars IS NOT NULL AND archive IS ?""",
                            (
                                mark,
                                can_release,
                                date_text,
                                symbol,
                                row["updated_ns"],
                                row["state"],
                                row["cause"],
                                row["archive"],
                            ),
                        )
                    else:
                        updated = db.execute(
                            f"""UPDATE tape_series SET {marker}=? WHERE day=? AND symbol=? AND trades=?
                                AND archive IS ? AND minute_archive IS ?
                                AND EXISTS(SELECT 1 FROM prints p WHERE p.day=tape_series.day AND p.symbol=tape_series.symbol)""",
                            (
                                mark,
                                date_text,
                                symbol,
                                row["trades"],
                                row["archive"],
                                row["minute_archive"],
                            ),
                        )
                        if can_release:
                            deleted = db.execute(
                                "DELETE FROM prints WHERE day=? AND symbol=?",
                                (date_text, symbol),
                            ).rowcount
                            if deleted != receipt.rows:
                                raise ValueError("input changed during archive")
                    if updated.rowcount != 1:
                        raise ValueError("staging changed during archive")
                status["partitions"] += 1
                status["released"] += int(can_release)
                status["rows"] += receipt.rows
            except (ValueError, OSError, KeyError, TypeError, sqlite3.Error):
                status["errors"] += 1
    return status
