"""Stream closed staging partitions into the authenticated two-replica archive."""

from datetime import date, datetime, timedelta
from decimal import Decimal
import json
import sqlite3
from pathlib import Path
from threading import Event as Stop
from time import time_ns
from typing import BinaryIO, Iterator, cast

from ..core.epoch import unix_nanos
from ..core.market_protocol import Event
from .history_archive import History, PublicationBudget, RevisionMismatch
from .history_partitions import (
    MINUTE,
    Partition,
    Series,
    canonical,
    frames,
    minute_sequence,
    sessions,
)
from .ingest_minutes import (
    MINUTES,
    OPTIONS,
    NY,
    bars_for,
    ledger,
    seed_checked,
    session_for,
)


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


def read_sessions(
    base: Path,
    history: History,
    instrument: str,
    start: date,
    end: date,
    *,
    seed: str,
    broker: str,
    as_of: int | None = None,
) -> Iterator[tuple[Partition, tuple[bytes, ...]]]:
    """Yield one labelled session at a time. Never splice unlike price bases.

    Prefer an authenticated archive receipt once published. Otherwise validate
    the local, complete staging page under the same explicit series grant.
    """
    cutoff = unix_nanos(time_ns() if as_of is None else as_of)
    symbol, _, venue = instrument.rpartition(".")
    asset = con_id = None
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
            is_seed = day <= owner["through_day"]
            source = "databento" if is_seed else "ibkr"
            alias = seed if is_seed else broker
            series = history.series[alias]
            _check_bars(series)
            part = Partition(series, instrument, session)
            if (
                source != series.source
                or series.license != owner["seed_license" if is_seed else "ib_license"]
            ):
                raise ValueError("different history provider or license")
            row = db.execute(
                """SELECT * FROM jobs WHERE day=? AND symbol=? AND venue=? AND source=?
                          AND asset IN ('stock','etf')
                          AND state='complete' AND updated_ns<=?""",
                (day, symbol, venue, source, cutoff),
            ).fetchone()
            if (
                row is None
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
            if row["archive"] is None:
                records = _staged_bars(history, part, row, owner["imported_ns"], cutoff)
                for raw in records:
                    Event.from_json(raw)
            else:
                with history.lease(part, as_of=cutoff) as (path, receipt):
                    if (
                        f"{receipt.key}:{receipt.sha256}" != row["archive"]
                        or receipt.rows != row["expected"]
                    ):
                        raise ValueError("staged history receipt mismatch")
                    records = tuple(frames(path, receipt.rows))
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
        part.series.source == "databento" or row["con_id"] is not None
    ) and verified == tuple(
        _bars(row, part.series, part.instrument, imported_ns, legacy=True)
    ):
        return verified
    raise ValueError("staged version conflicts with published history")


def _bars(row, series, instrument: str, imported_ns: int, *, legacy: bool = False):
    day = date.fromisoformat(row["day"])
    session = session_for(day)
    count = (session.closes - session.opens) // MINUTE
    bars = bars_for(row)
    if len(bars) != count or row["actual"] != count or row["expected"] != count:
        raise ValueError("inconsistent minute coverage")
    start = minute_sequence(day)
    identity = ""
    if not legacy:
        if series.source == "databento":
            identity = "checked/"
        elif row["con_id"] is not None:
            identity = f"{row['con_id']}/"
    for i in range(count):
        stamp = session.opens + (i + 1) * MINUTE
        values = bars[571 + i]
        if set(values) != {"open", "high", "low", "close", "volume"}:
            raise ValueError("invalid bar")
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
                    kind="bar_closed",
                    payload={"open_ts": str(stamp - MINUTE), **values},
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
        if p["condition"] in (40, 41, 42, 43, 44, 117) or p["size"] == 0:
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
            query = """SELECT day,symbol FROM jobs WHERE state='complete' AND source=? AND day BETWEEN ? AND ?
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
        keys = batch_keys(db, series, query, parameters, "symbol", limit)
        for date_text, symbol in keys:
            if stop is not None and stop.is_set():
                break
            day = date.fromisoformat(date_text)
            try:
                can_release = release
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
                            WHERE day=? AND symbol=? AND updated_ns=? AND state='complete'
                            AND bars IS NOT NULL AND archive IS ?""",
                            (
                                mark,
                                can_release,
                                date_text,
                                symbol,
                                row["updated_ns"],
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
