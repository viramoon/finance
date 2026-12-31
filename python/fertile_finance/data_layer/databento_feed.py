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


def dbn(path: Path, series: Series, schema: str, request: dict | None = None):
    client = sdk()
    data = client.DBNStore.from_file(path)
    meta = data.metadata
    if (
        meta.dataset != series.product.upper()
        or str(meta.schema) != schema
        or meta.partial
        or meta.not_found
        or (
            request
            and (meta.start, meta.end) != (request["start_ns"], request["end_ns"])
        )
    ):
        raise ValueError("unexpected EQUS delivery")
    symbols = client.InstrumentMap()
    symbols.insert_metadata(meta)
    with warnings.catch_warnings():
        warnings.filterwarnings("error", module=r"databento\..*")
        for msg in data:
            day = datetime.fromtimestamp(msg.ts_event // SECOND, timezone.utc).date()
            symbol = symbols.resolve(msg.instrument_id, day)
            yield decode(msg, meta.dataset, schema, symbol)


def _next_request(db, secret: bytes, series: Series, start: date, now: int):
    """Only operator-scheduled history. Research can change order, never scope."""
    check(series)
    if start < START[series.product]:
        raise ValueError("before Databento history boundary")
    today = datetime.fromtimestamp(now // SECOND, NY).date()
    if start > today:
        return None
    days = sessions(start, today, allow_empty=True)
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
    # Reconsider the affected roster, but retain all confirmed batch receipts.
    generation = db.execute(
        "SELECT count(*) FROM imports WHERE feed='definitions'"
    ).fetchone()[0]
    priorities = defaultdict(lambda: -1)
    for (day, _), priority in tasks.items():
        priorities[day] = max(priorities[day], priority)
    # Count committed batches, not polls. Every fifth one visits the oldest
    # unserved session even under a continuous stream of research requests.
    batches = db.execute(
        "SELECT count(*) FROM imports WHERE feed=? AND length(key)=64", (feed,)
    ).fetchone()[0]
    if batches % 5 == 4:
        tasks.clear()
        days.sort(key=lambda s: s.opens)
    else:
        days.sort(key=lambda s: (-priorities[str(s.day)], -s.opens))
    for session in days:
        day = str(session.day)
        completed = f"roster-{generation}:{day}"
        if db.execute(
            "SELECT 1 FROM imports WHERE feed=? AND key=?", (feed, completed)
        ).fetchone():
            continue
        symbols = sorted(members(db, secret, session.day, now))
        if not symbols:
            continue
        # Fixed groups keep the resumable cursor stable when task priorities change.
        groups = [symbols[i : i + 128] for i in range(0, len(symbols), 128)]
        groups.sort(key=lambda group: -max(tasks.get((day, s), -1) for s in group))
        # Keep each receipt keyed by its original roster group. A research
        # promotion must not request symbols already sealed in that same group.
        complete = {
            row[0]
            for row in db.execute(
                "SELECT symbol FROM received WHERE feed=? AND day=? AND actual=expected",
                (feed, day),
            )
        }
        deferred = False
        for group in groups:
            marker = sha256(canonical([day, group])).hexdigest()
            if db.execute(
                "SELECT 1 FROM imports WHERE feed=? AND key=?", (feed, marker)
            ).fetchone():
                continue
            if db.execute(
                "SELECT 1 FROM deferred WHERE feed=? AND marker=? AND retry_after>?",
                (feed, marker, now),
            ).fetchone():
                deferred = True
                continue
            remaining = [symbol for symbol in group if symbol not in complete]
            if not remaining:
                continue
            daily = series.channel == "bars.1d"
            begin = (session.day - EPOCH).days * DAY if daily else session.opens
            return (
                session.day,
                marker,
                dict(
                    dataset=series.product.upper(),
                    schema="ohlcv-1d" if daily else "ohlcv-1m",
                    symbol=",".join(s.replace(".", " ") for s in remaining),
                    start_ns=begin,
                    end_ns=begin + DAY if daily else session.closes,
                ),
            )
        if not deferred:
            db.execute("INSERT OR IGNORE INTO imports VALUES(?,?)", (feed, completed))
    return None


def collect(
    base: Path,
    secret: bytes,
    series: Series,
    start: date,
    credential: bytes,
    *,
    unmetered_only: bool,
    authorize=None,
    realtime=None,
):
    """No automatic purchases. Requires a subscription with provider-side hard cap."""
    if unmetered_only is not True:
        raise ValueError("metered equity downloads disabled")
    backfill.check("databento")
    with store(base) as db:
        pending = _next_request(db, secret, series, start, time_ns())
    if not pending:
        return 0
    sdk()  # fail before the first request when the decoder is missing
    day, marker, request = pending
    client = Historical()
    with TemporaryDirectory(dir=base) as temp:
        path = Path(temp) / "session.dbn"
        with backfill.dispatch("databento"):
            # Reserve before the first outbound request. Keep the crash guard
            # on vendor errors, but do not charge a host veto as a failure.
            with store(base) as db:
                db.execute(
                    "INSERT OR REPLACE INTO deferred VALUES(?,?,?)",
                    (series.identity, marker, time_ns() + 900 * SECOND),
                )

            def admit():
                if authorize:
                    authorize()
                if realtime:
                    realtime()
                backfill.check("databento")

            try:
                admit()
                with observe("databento"):
                    if Decimal(usd(client.cost(credential, request))) != 0:
                        raise ValueError("payment_required")
                admit()
                with observe("databento") as facts, path.open("xb") as output:
                    client.download(credential, request, output)
                    facts["download_bytes"] = output.tell()
            except backfill.Deferred:
                with store(base) as db:
                    db.execute(
                        "DELETE FROM deferred WHERE feed=? AND marker=?",
                        (series.identity, marker),
                    )
                raise
        allowed = {s.replace(" ", ".") for s in str(request["symbol"]).split(",")}

        def validated():
            for row in dbn(path, series, str(request["schema"]), request):
                if row["symbol"] not in allowed:
                    raise ValueError("unexpected symbol in historical response")
                yield row

        if authorize:
            authorize()
        with store(base) as db:
            count = stage(db, series, secret, validated(), now=time_ns(), requested=day)
            db.execute("INSERT INTO imports VALUES(?,?)", (series.identity, marker))
            db.execute(
                "DELETE FROM deferred WHERE feed=? AND marker=?",
                (series.identity, marker),
            )
        return count


def live_config(series: Series, config: dict):
    check(series)
    schemas, symbols = config["schemas"], config["symbols"]
    if (
        series.product != MINI
        or set(config) != {"series", "schemas", "symbols"}
        or not isinstance(schemas, list)
        or "ohlcv-1m" not in schemas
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
