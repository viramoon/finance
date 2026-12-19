"""Read approved F11 IBKR historical minutes without opening a broker connection."""

import fcntl
from io import BytesIO
from pathlib import Path

from nautilus_trader.persistence.catalog.parquet import ParquetDataCatalog

from ..core.epoch import unix_nanos
from ..core.history_paths import history_path
from .historical_pull import IbkrMinute
from .history_archive import History
from .history_partitions import MINUTE, Partition, canonical, document, minute_sequence
from .history_storage import external


def _day(
    catalog: Path, state: Path, part: Partition, asset: str, available: int
) -> bytes:
    symbol = part.instrument
    spec = IbkrMinute.spec
    private = history_path(catalog, ".finance-collector")
    kind = f"{symbol}-{spec}-EXTERNAL"
    layout = history_path(catalog, "data", "bar", kind)
    session = part.session
    if available < session.closes:
        raise ValueError("historical batch cannot be available before close")
    # Do not take a writer lock across a remote upload. F11 owns the files,
    # watermarks and recovery protocol; this reader never edits them.
    with history_path(private, "writer.lock").open("rb") as lock:
        fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
        marker = document(history_path(private, "source.json").read_bytes())
        if (
            marker != document(history_path(state, "catalog.json").read_bytes())
            or marker.get("source") != IbkrMinute.name
            or marker.get("spec") != spec
            or marker.get("source_metadata") != IbkrMinute.catalog_metadata
        ):
            raise ValueError("wrong IBKR historical catalog")
        for file in layout.glob("*.parquet"):
            history_path(layout, file.name)
        bars = ParquetDataCatalog(catalog).bars(
            bar_types=[kind], start=session.opens + 1, end=session.closes
        )
    out = BytesIO()
    for index, bar in enumerate(bars):
        timestamp = unix_nanos(bar.ts_event)
        if (
            str(bar.bar_type) != kind
            or bar.ts_init != timestamp
            or timestamp != session.opens + (index + 1) * MINUTE
        ):
            raise ValueError("wrong IBKR series or incomplete history")
        price = {
            k: format(getattr(bar, k).as_decimal(), "f")
            for k in ("open", "high", "low", "close", "volume")
        }
        # Never use a Paper feed cursor. This timestamp records when the
        # historical import became known, not a simulated live observation.
        row = dict(
            schema_version="1.0",
            source="ibkr",
            product="underlying",
            channel="bars.1m",
            asset_kind=asset,
            instrument_id=symbol,
            venue=symbol.rsplit(".", 1)[-1],
            exchange_ts=str(timestamp),
            receive_ts=str(available),
            first_available_ts=str(available),
            epoch="1",
            seq=str(minute_sequence(session.day) + index),
            cursor=f"historical/{timestamp}",
            revision="0",
            license=part.series.license,
            kind="bar_closed",
            payload={"open_ts": str(timestamp - MINUTE), **price},
        )
        out.write(canonical(row) + b"\n")
    return out.getvalue()


def import_minutes(
    archive: History, root: Path, parts: list[Partition], asset: str, available: int
) -> int:
    if not parts or any(p.series != parts[0].series for p in parts):
        raise ValueError("expected one IBKR minute series")
    series = parts[0].series
    if (series.source, series.product, series.channel, series.basis) != (
        "ibkr",
        "underlying",
        "bars.1m",
        "split_adjusted",
    ) or asset not in ("stock", "etf"):
        raise ValueError("expected split-adjusted IBKR TRADES stock or ETF minutes")
    root = external(root)
    suffix = ("historical", IbkrMinute.name, IbkrMinute.spec)
    catalog = history_path(root, "catalog", *suffix)
    state = history_path(root, "finance-state", *suffix)
    count = 0
    for part in parts:
        raw = _day(catalog, state, part, asset, unix_nanos(available))
        count += archive.publish(part, BytesIO(raw)).rows
    return count
