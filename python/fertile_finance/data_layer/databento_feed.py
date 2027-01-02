"""Opt-in EQUS transports. No SDK DataFrame or pretty-price conversion."""

from collections import defaultdict
from datetime import date, datetime, timezone
from decimal import Decimal
from hashlib import sha256
from importlib import import_module
from pathlib import Path
from tempfile import TemporaryDirectory
from time import time_ns
import warnings

from ..core.epoch import EPOCH
from ..core.source_events import observe, record
from . import backfill
from .databento_history import Historical, usd
from .databento_hot import HOT, L1, SECOND, HotCache, quote, validate_dataset
from .databento_store import (
    DAY,
    MINI,
    START,
    check,
    members,
    reserve,
    stage,
    store,
)
from .history_partitions import Series, canonical, sessions
from .ingest_minutes import NY, session_for
from .ingest_universe import SYMBOL


def sdk():
    try:
        return import_module("databento")
    except ImportError:
        raise RuntimeError("Databento SDK unavailable") from None


def decode(msg, dataset: str, schema: str, symbol: str) -> dict:
    """Convert only whitelisted SDK records, preserving native integers."""
    kind = str(msg.rtype)
    if (
        schema not in HOT | {"ohlcv-1m", "ohlcv-1d"}
        or kind != {"tbbo": "mbp-1", "trades": "mbp-0"}.get(schema, schema)
        or not isinstance(symbol, str)
    ):
        raise ValueError("wrong EQUS record")
    row = dict(
        dataset=dataset,
        schema=schema,
        symbol=symbol.replace(" ", "."),
        instrument_id=msg.instrument_id,
        publisher_id=msg.publisher_id,
        ts_event=msg.ts_event,
    )
    if schema.startswith("ohlcv-"):
        row.update(
            open=msg.open,
            high=msg.high,
            low=msg.low,
            close=msg.close,
            volume=msg.volume,
        )
    else:
        row.update(
            action=str(msg.action),
            side=str(msg.side),
            price=msg.price,
            size=msg.size,
            sequence=msg.sequence,
        )
        if schema != "trades":
            (top,) = msg.levels
            row.update(
                bid_px_00=top.bid_px,
                ask_px_00=top.ask_px,
                bid_sz_00=top.bid_sz,
                ask_sz_00=top.ask_sz,
            )
    return row


def dbn(
    path: Path,
    series: Series,
    schema: str,
    request: dict | None = None,
    *,
    rejected: dict[str, str] | None = None,
):
    check(series)
    if schema not in (HOT | {"ohlcv-1m"} if series.product == MINI else {"ohlcv-1d"}):
        raise ValueError("wrong EQUS schema")
    client = sdk()
    data = client.DBNStore.from_file(path)
    # The SDK caches a file handle on the store, including for empty responses.
    with data.reader:
        yield from _records(client, data, series, schema, request, rejected)


def _records(client, data, series, schema, request, rejected):
    meta = data.metadata
    if (
        meta.dataset != series.product.upper()
        or str(meta.schema) != schema
        or (
            request
            and (meta.start, meta.end) != (request["start_ns"], request["end_ns"])
        )
    ):
        raise ValueError("unexpected EQUS delivery")
    # A provider can reject some requested symbols while delivering the rest.
    # Local file imports have no authenticated request scope to reconcile.
    for reason, names in (("partial", meta.partial), ("not_found", meta.not_found)):
        for name in names:
            if (
                rejected is None
                or not request
                or name not in request["symbol"].split(",")
            ):
                raise ValueError("unexpected EQUS delivery")
            rejected[name.replace(" ", ".")] = reason
    symbols = client.InstrumentMap()
    symbols.insert_metadata(meta)
    with warnings.catch_warnings():
        warnings.filterwarnings("error", module=r"databento\..*")
        for msg in data:
            day = datetime.fromtimestamp(msg.ts_event // SECOND, timezone.utc).date()
            symbol = symbols.resolve(msg.instrument_id, day)
            if rejected and symbol and symbol.replace(" ", ".") in rejected:
                continue
            yield decode(msg, meta.dataset, schema, symbol)


def _next_request(
    db,
    secret: bytes,
    series: Series,
    start: date,
    now: int,
    *,
    end: date | None = None,
):
    """Only operator-scheduled history. Research can change order, never scope."""
    check(series)
    if start < START[series.product]:
        raise ValueError("before Databento history boundary")
    today = datetime.fromtimestamp(now // SECOND, NY).date()
    if end is not None:
        if end < start:
            raise ValueError("history end precedes start")
        upper = min(today, end)
    else:
        upper = today
    if start > upper:
        return None
    days = sessions(start, upper, allow_empty=True)
    # MINI can replay a fully closed session. SUMMARY is unavailable until T+1.
    days = [
        s for s in days if s.day < today or (series.product == MINI and s.closes <= now)
    ]
    if not days:
        return None
    feed = series.identity
    tasks = {
        (day, symbol): priority
        for day, symbol, priority in db.execute(
            """SELECT day,symbol,max(priority) FROM interest
               WHERE feed=? AND expires>? GROUP BY day,symbol""",
            (feed, now),
        )
    }
    # A refreshed point-in-time definition file may add delisted symbols.
    generation = db.execute(
        "SELECT count(*) FROM imports WHERE feed='definitions'"
    ).fetchone()[0]
    priorities = defaultdict(lambda: -1)
    for (day, _), priority in tasks.items():
        priorities[day] = max(priorities[day], priority)
    # A valid but sparse delivery advances the rotation, never the coverage.
    progress = db.execute(
        "SELECT batches FROM history_progress WHERE feed=?", (feed,)
    ).fetchone()
    if progress and progress[0] % 5 == 4:
        tasks.clear()
        days.sort(key=lambda s: s.opens)
    else:
        days.sort(key=lambda s: (-priorities[str(s.day)], -s.opens))
    # Honor the 15-minute crash guard from a pre-reconciliation writer.
    legacy = dict(
        db.execute(
            "SELECT marker,retry_after FROM deferred WHERE feed=? AND length(marker)=64 AND retry_after>?",
            (feed, now),
        )
    )
    for session in days:
        day = str(session.day)
        # Legacy roster-* and group hashes were written even for empty deliveries.
        # Recheck them once against the authenticated roster and per-symbol counts.
        completed = f"verified-{generation}:{day}"
        if (
            db.execute(
                "SELECT 1 FROM imports WHERE feed=? AND key=?", (feed, completed)
            ).fetchone()
            or db.execute(
                "SELECT 1 FROM deferred WHERE feed=? AND marker=? AND retry_after>?",
                (feed, completed, now),
            ).fetchone()
        ):
            continue
        symbols = members(db, secret, session.day, now)
        if not symbols:
            continue
        missing = symbols.difference(
            row[0]
            for row in db.execute(
                "SELECT symbol FROM received WHERE feed=? AND day=? AND actual=expected",
                (feed, day),
            )
        )
        if not missing:
            db.execute("INSERT OR IGNORE INTO imports VALUES(?,?)", (feed, completed))
            db.execute(
                "DELETE FROM deferred WHERE feed=? AND marker=?", (feed, completed)
            )
            continue
        retry = dict(
            db.execute(
                "SELECT symbol,retry_after FROM reconciliation WHERE feed=? AND day=?",
                (feed, day),
            )
        )
        if legacy:
            roster = sorted(symbols)
            for i in range(0, len(roster), 128):
                group = roster[i : i + 128]
                until = legacy.get(sha256(canonical([day, group])).hexdigest())
                if until:
                    for symbol in group:
                        retry[symbol] = max(retry.get(symbol, 0), until)
        # Pack only due symbols. At equal priority serve untouched symbols
        # before repeats, then rotate stale gaps by their oldest retry time.
        remaining = sorted(
            (s for s in missing if retry.get(s, 0) <= now),
            key=lambda s: (-tasks.get((day, s), -1), retry.get(s, 0), s),
        )[:128]
        if not remaining:
            # Avoid scanning an entire sparse roster on every five-second poll.
            db.execute(
                "INSERT OR REPLACE INTO deferred VALUES(?,?,?)",
                (feed, completed, min(retry[s] for s in missing)),
            )
            continue
        daily = series.channel == "bars.1d"
        begin = (session.day - EPOCH).days * DAY if daily else session.opens
        return (
            session.day,
            remaining,
            dict(
                dataset=series.product.upper(),
                schema="ohlcv-1d" if daily else "ohlcv-1m",
                symbol=",".join(s.replace(".", " ") for s in remaining),
                start_ns=begin,
                end_ns=begin + DAY if daily else session.closes,
            ),
        )
    return None


def collect(
    base: Path,
    secret: bytes,
    series: Series,
    start: date,
    credential: bytes,
    *,
    unmetered_only: bool,
    end: date | None = None,
    authorize=None,
    realtime=None,
):
    """No automatic purchases. Requires a subscription with provider-side hard cap."""
    if unmetered_only is not True:
        raise ValueError("metered equity downloads disabled")
    backfill.check("databento")
    with store(base) as db:
        pending = _next_request(db, secret, series, start, time_ns(), end=end)
    if not pending:
        return 0
    sdk()  # fail before the first request when the decoder is missing
    day, remaining, request = pending
    allowed = set(remaining)
    rejected: dict[str, str] = {}
    client = Historical()

    def admit():
        if authorize:
            authorize()
        if realtime:
            realtime()
        backfill.check("databento")

    def validated(path):
        for row in dbn(
            path, series, str(request["schema"]), request, rejected=rejected
        ):
            if row["symbol"] not in allowed:
                raise ValueError("unexpected symbol in historical response")
            yield row

    with TemporaryDirectory(dir=base) as temp:
        path = Path(temp) / "session.dbn"
        reserved = False
        try:
            with backfill.dispatch("databento"):
                admit()
                with store(base) as db:
                    reserve(db, series, secret, day, remaining, time_ns())
                reserved = True
                with observe("databento"):
                    if Decimal(usd(client.cost(credential, request))) != 0:
                        raise ValueError("payment_required")
                admit()
                with observe("databento") as facts, path.open("xb") as output:
                    client.download(credential, request, output)
                    facts["download_bytes"] = output.tell()
            if authorize:
                authorize()
            with store(base) as db:
                count = stage(
                    db, series, secret, validated(path), now=time_ns(), requested=day
                )
                # Full symbols are cleared atomically by the ledger trigger,
                # including those completed by a concurrent live delivery.
                db.executemany(
                    """UPDATE reconciliation AS r SET reason=coalesce(?,(
                       SELECT CASE WHEN actual=0 THEN 'missing' ELSE 'incomplete' END
                       FROM received WHERE (feed,day,symbol)=(r.feed,r.day,r.symbol)))
                       WHERE feed=? AND day=? AND symbol=?""",
                    [
                        (rejected.get(s), series.identity, str(day), s)
                        for s in remaining
                    ],
                )
                db.execute(
                    """INSERT INTO history_progress VALUES(?,1)
                       ON CONFLICT DO UPDATE SET batches=batches+1""",
                    (series.identity,),
                )
            return count
        except Exception as exc:
            if reserved:
                # Keep the crash guard on vendor errors. A host veto between
                # quote and download has no penalty and must be re-quoted.
                veto = isinstance(exc, backfill.Deferred)
                reason = "pending" if veto else backfill.failure(exc)
                with store(base) as db:
                    db.executemany(
                        """UPDATE reconciliation SET reason=?,
                           retry_after=CASE WHEN ? THEN 0 ELSE retry_after END
                           WHERE feed=? AND day=? AND symbol=?""",
                        [
                            (reason, veto, series.identity, str(day), s)
                            for s in remaining
                        ],
                    )
            raise


def live_config(series: Series, config: dict):
    check(series)
    schemas, symbols = config["schemas"], config["symbols"]
    if (
        series.product != MINI
        or set(config) != {"series", "schemas", "symbols"}
        or not isinstance(schemas, list)
        or not schemas
        or len(set(schemas)) != len(schemas)
        or not set(schemas) <= L1 | {"ohlcv-1m"}
        or {"mbp-1", "tbbo"} <= set(schemas)
        or not isinstance(symbols, list)
        or not 1 <= len(symbols) <= 50000
        or len(set(symbols)) != len(symbols)
        or (
            symbols != ["ALL_SYMBOLS"] and any(not SYMBOL.fullmatch(s) for s in symbols)
        )
    ):
        raise ValueError("invalid live equity grant")


def stream(
    base: Path,
    series: Series,
    secret: bytes,
    config: dict,
    credential: bytes,
    hot: HotCache | None,
    on_quote=None,
    guard=None,
):
    """A new client and empty state per connection. Never replay prior L1 on restart."""
    live_config(series, config)
    client = sdk().Live(key=credential.decode("ascii"))
    schemas, symbols = config["schemas"], config["symbols"]
    active = set()
    day = None
    refreshed = 0
    batch = []
    chunks = defaultdict(list)
    last = 0

    next_chunk = 0

    def flush(*, force: bool = False):
        nonlocal next_chunk
        if guard:
            guard.check()
        if batch:
            # One malformed instrument cannot roll back all the other minutes.
            with store(base) as db:
                try:
                    inserted = stage(db, series, secret, batch, now=time_ns())
                except (TypeError, ValueError, KeyError):
                    db.rollback()
                    inserted = 0
                    db.execute("BEGIN")
                    for item in batch:
                        db.execute("SAVEPOINT frame")
                        try:
                            inserted += stage(db, series, secret, [item], now=time_ns())
                        except (TypeError, ValueError, KeyError):
                            db.execute("ROLLBACK TO frame")
                            record("databento", "data_anomaly")
                        finally:
                            db.execute("RELEASE frame")
            record("databento", "persist", new_rows=inserted)
            batch.clear()
        if hot and (force or time_ns() >= next_chunk):
            next_chunk = time_ns() + 15 * SECOND
            for (symbol, schema, when), rows in chunks.items():
                try:
                    hot.write(symbol, schema, when, rows)
                except (OSError, TypeError, ValueError, KeyError):
                    record("databento", "data_anomaly")
            chunks.clear()

    try:
        if guard:
            guard.client = client
            guard.check()
        for schema in schemas:
            client.subscribe(
                dataset="EQUS.MINI",
                schema=schema,
                symbols=[s.replace(".", " ") for s in symbols],
            )
        for msg in client:
            now = time_ns()
            if guard:
                # SDK system messages also prove liveness outside trading hours.
                guard.observed(msg, now)
            kind = str(msg.rtype)
            if now - last >= SECOND:
                flush()
                last = now
            if kind in ("system", "symbol-mapping"):
                continue
            schema = {
                "mbp-0": "trades",
                "mbp-1": "tbbo" if "tbbo" in schemas else "mbp-1",
            }.get(kind, kind)
            if schema not in schemas:
                raise ValueError("unrequested Databento record")
            today = datetime.fromtimestamp(now // SECOND, NY).date()
            if today != day or now - refreshed >= 60 * SECOND:
                with store(base) as db:
                    active = members(db, secret, today, now)
                if symbols != ["ALL_SYMBOLS"]:
                    active.intersection_update(symbols)
                if day is None:
                    record("databento", "connect")
                day, refreshed = today, now
            try:
                symbol = client.symbology_map.get(msg.instrument_id)
                row = decode(msg, "EQUS.MINI", schema, symbol)
                validate_dataset(row, "EQUS.MINI")
                if row["symbol"] not in active:
                    continue
                if schema == "ohlcv-1m":
                    batch.append(row)
                    if len(batch) >= 2048:
                        flush()
                else:
                    values = quote(schema, row)
                    if on_quote:
                        on_quote(row["symbol"], schema, values)
                    if hot and row["symbol"] in hot.symbols:
                        session = session_for(today)
                        if session.opens <= row["ts_event"] < session.closes:
                            group = chunks[row["symbol"], schema, today]
                            group.append(row)
                            if len(group) >= 4096:
                                flush(force=True)
            except (KeyError, ValueError, TypeError):
                record("databento", "data_anomaly")
    finally:
        try:
            # LiveIterator also ends by raising on a lost connection. Preserve
            # already accepted events, subject to the same final grant check.
            flush(force=True)
        finally:
            if guard:
                guard.live_ns = 0
                guard.client = None
            record("databento", "disconnect")
            client.terminate()
