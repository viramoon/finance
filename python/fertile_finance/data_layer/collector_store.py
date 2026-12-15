"""Single-writer bridge to the pinned, source-built Nautilus ParquetDataCatalog."""

import fcntl
import json
import os
from pathlib import Path
import re
import shutil
import sys
import tempfile
from uuid import uuid4
from collections import defaultdict, deque
from contextlib import contextmanager
from datetime import date
from decimal import Decimal

import pyarrow as pa
import pyarrow.parquet as pq
from nautilus_trader.model.data import Bar, BarType
from nautilus_trader.model.objects import FIXED_PRECISION, Price, Quantity
from nautilus_trader.persistence.catalog.parquet import (
    ParquetDataCatalog,
    _timestamps_to_filename,
)
from nautilus_trader.persistence.wranglers_v2 import BarDataWranglerV2
from nautilus_trader.serialization.arrow.schema import NAUTILUS_ARROW_SCHEMA

from ..core.epoch import EPOCH, unix_nanos
from ..core.history_paths import history_path


NS_PER_DAY = 86_400_000_000_000
DECIMAL = re.compile(r"-?[0-9]+(?:\.[0-9]+)?")
INSTRUMENT = re.compile(r"[A-Za-z0-9][A-Za-z0-9._-]*\.[A-Za-z0-9_]+")


def fsync_dir(path):
    fd = os.open(path, os.O_DIRECTORY | os.O_RDONLY)
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def ensure_dir(path):
    if not path.is_dir():
        ensure_dir(path.parent)
        path.mkdir(exist_ok=True)
        fsync_dir(path.parent)


def atomic_publish(src, dest):
    """Publish a completed file staged on the destination filesystem."""
    ensure_dir(dest.parent)
    with src.open("rb") as file:
        os.fsync(file.fileno())
    os.replace(src, dest)
    fsync_dir(dest.parent)


def atomic_json(target, value):
    state = target.parent
    with tempfile.NamedTemporaryFile(
        "w", dir=state, prefix=".watermarks-", delete=False
    ) as output:
        temp = Path(output.name)
        try:
            json.dump(value, output, sort_keys=True)
            output.write("\n")
            output.flush()
            os.fsync(output.fileno())
            os.replace(temp, target)
            fsync_dir(state)
        finally:
            temp.unlink(missing_ok=True)


def checkpoint(state, marks):
    atomic_json(state / "watermarks.json", marks)


def check_provenance(catalog, state, source, spec, source_metadata=None):
    marker = catalog / ".finance-collector/source.json"
    binding = state / "catalog.json"
    if marker.exists():
        metadata = json.loads(marker.read_text())
        if (metadata["source"], metadata["spec"]) != (source, spec):
            raise ValueError(
                "catalog belongs to another source or bar spec; select a separate data root"
            )
        if metadata.get("source_metadata") != source_metadata:
            raise ValueError(
                "catalog uses different source metadata; select a separate data root"
            )
    else:
        if binding.exists() or any((catalog / "data/bar").glob("*/*.parquet")):
            raise ValueError("existing catalog or state without matching provenance")
        metadata = {"source": source, "spec": spec, "id": str(uuid4())}
        if source_metadata is not None:
            metadata["source_metadata"] = source_metadata
        atomic_json(marker, metadata)
    if binding.exists():
        if json.loads(binding.read_text()) != metadata:
            raise ValueError("collector state belongs to another catalog")
    else:
        atomic_json(binding, metadata)


def fixed(value, cls):
    if not isinstance(value, str) or not DECIMAL.fullmatch(value):
        raise ValueError(f"{cls.__name__} must be decimal text")
    parsed = cls.from_str(value)
    if parsed.as_decimal() != Decimal(value):
        raise ValueError(
            f"{cls.__name__} precision exceeds source-built Nautilus precision"
        )
    # Nautilus encodes a shared display precision in Parquet schema metadata.
    # Use the build's precision even across files with different input scales.
    return cls.from_raw(parsed.raw, FIXED_PRECISION)


def _tail_watermark(directory: Path, instrument: str) -> int | None:
    # Nautilus uses fixed-width UTC names and disjoint closed intervals.
    # Keep the largest end among *all* other files: a long interval can
    # contain the last two starts. Decode only the selected tail below.
    name = None
    previous_end = ""
    with os.scandir(directory) as entries:
        for entry in entries:
            candidate = entry.name
            if not candidate.endswith(".parquet"):
                continue
            if name is None or candidate > name:
                name, candidate = candidate, name
            if candidate is not None:
                end = candidate.removesuffix(".parquet").partition("_")[2]
                previous_end = max(previous_end, end)
    if name is None:
        return None

    path = directory / name
    precision = str(FIXED_PRECISION).encode()
    expected = {
        b"bar_type": directory.name.encode(),
        b"instrument_id": instrument.encode(),
        b"price_precision": precision,
        b"size_precision": precision,
    }
    try:
        if previous_end and previous_end >= name.partition("_")[0]:
            raise ValueError("bar interval overlaps an earlier file")
        if path.is_symlink() or not path.is_file():
            raise ValueError("expected a regular Parquet file")
        with pq.ParquetFile(
            path, pre_buffer=False, page_checksum_verification=True
        ) as parquet:
            schema = parquet.schema_arrow
            metadata = schema.metadata or {}
            if not schema.equals(NAUTILUS_ARROW_SCHEMA[Bar]) or any(
                metadata.get(key) != value for key, value in expected.items()
            ):
                raise ValueError("unexpected bar schema or metadata")
            # Arrow checks byte widths. Decode each batch with the catalog's
            # native Bar decoder for exact raw bounds and sentinel handling.
            # A catalog query could reorder rows across physical row groups.
            decoder = BarDataWranglerV2(
                directory.name, FIXED_PRECISION, FIXED_PRECISION
            )
            first = None
            last = -1
            for batch in parquet.iter_batches(batch_size=4096, use_threads=False):
                times = batch.column("ts_event")
                if any(
                    column.null_count for column in batch.columns
                ) or not times.equals(batch.column("ts_init")):
                    raise ValueError(
                        "missing bar value or inconsistent event and init times"
                    )
                bars = decoder.from_arrow(pa.Table.from_batches([batch]))
                for bar in bars:
                    ts = bar.ts_event
                    if unix_nanos(ts) <= last:
                        raise ValueError("bar times must strictly increase")
                    if first is None:
                        first = ts
                    last = ts
            if (
                first is None
                or first // NS_PER_DAY != last // NS_PER_DAY
                or name != _timestamps_to_filename(first, last)
            ):
                raise ValueError("empty or inconsistent bar interval")
            return last
    except (OSError, ValueError) as error:
        raise ValueError(
            f"invalid collector tail for {instrument} in {name}: {error}"
        ) from error


class Store:
    def __init__(self, catalog, state, staging, spec, *, historical):
        self.root = catalog
        self.state = state
        self.staging = staging
        self.writer = ParquetDataCatalog(staging)
        self.spec = spec
        BarType.from_str(f"SPY.XNYS-{spec}-EXTERNAL")
        self.marks = {}
        self.reader = ParquetDataCatalog(catalog)
        layout = catalog / "data/bar"
        suffix = f"-{spec}-EXTERNAL"
        for directory in layout.glob(f"*{suffix}"):
            if historical:
                history_path(layout, directory.name)
            if directory.is_dir():
                instrument = directory.name.removesuffix(suffix)
                last = _tail_watermark(directory, instrument)
                if last is not None:
                    self.marks[instrument] = last

    def _groups(self, batch, *, append_only):
        if not isinstance(batch, list):
            raise ValueError("expected a list of bars")
        groups = defaultdict(dict)
        for row in batch:
            instrument = row["instrument"]
            if not INSTRUMENT.fullmatch(instrument):
                raise ValueError(
                    "expected a path-safe Nautilus instrument ID such as SPY.XNYS"
                )
            ts = unix_nanos(row["ts_ns"])
            if append_only and ts <= self.marks.get(instrument, -1):
                continue  # producer supplies ordered closed bars after replay/backfill
            kind = BarType.from_str(f"{instrument}-{self.spec}-EXTERNAL")
            bar = Bar(
                kind,
                *(fixed(row[k], Price) for k in ("open", "high", "low", "close")),
                fixed(row["volume"], Quantity),
                ts,
                ts,
            )
            group = groups[instrument, ts // NS_PER_DAY]
            if ts in group and group[ts] != bar:
                raise ValueError(
                    "conflicting closed bars for the same instrument and time"
                )
            group[ts] = bar
        return groups

    def _publish(self, instrument, bars, *, replace=None, historical=False):
        self.writer.write_data(bars)
        # The staging catalog contains exactly the upstream-generated file.
        (src,) = self.staging.glob("data/bar/*/*.parquet")
        relative = src.relative_to(self.staging)
        dest = (
            history_path(self.root, *relative.parts)
            if historical
            else self.root / relative
        )
        if historical:
            if (replace is not None and dest != replace) or (
                replace is None and dest.exists()
            ):
                raise ValueError(
                    "unexpected historical Parquet interval while publishing"
                )
        atomic_publish(src, dest)
        self.marks[instrument] = max(bars[-1].ts_event, self.marks.get(instrument, -1))

    def append(self, batch):
        groups = self._groups(batch, append_only=True)
        for (instrument, _day), by_ts in sorted(groups.items()):
            self._publish(instrument, [by_ts[ts] for ts in sorted(by_ts)])
        if groups:
            checkpoint(self.state, self.marks)

    def _day_files(self, instrument, day):
        if not INSTRUMENT.fullmatch(instrument):
            raise ValueError("expected a path-safe Nautilus instrument ID")
        name = f"{instrument}-{self.spec}-EXTERNAL"
        directory = history_path(self.root, "data", "bar", name)
        prefix = date.fromordinal(EPOCH.toordinal() + day).isoformat()
        return [
            history_path(directory, file.name)
            for file in sorted(directory.glob(f"{prefix}T*.parquet"))
        ]

    def history_timestamps(self, instrument, start, end):
        """Inspect actual rows. File bounds and maximum timestamps do not prove coverage."""
        files = [
            str(file)
            for day in range(start // NS_PER_DAY, end // NS_PER_DAY + 1)
            for file in self._day_files(instrument, day)
        ]
        if not files:
            return set()
        return {
            row.ts_event
            for row in self.reader.query(Bar, start=start, end=end, files=files)
        }

    def merge_history(self, batch):
        """Fill gaps in an isolated history catalog, retaining every committed row."""
        groups = self._groups(batch, append_only=False)
        for (instrument, day), by_ts in sorted(groups.items()):
            remaining = deque(sorted(by_ts))
            for file in self._day_files(instrument, day):
                if not remaining:
                    break
                old = self.reader.query(Bar, files=[str(file)])
                before = []
                while remaining and remaining[0] < old[0].ts_event:
                    before.append(by_ts[remaining.popleft()])
                if before:
                    self._publish(instrument, before, historical=True)
                merged = {bar.ts_event: bar for bar in old}
                missing = []
                while remaining and remaining[0] <= old[-1].ts_event:
                    ts = remaining.popleft()
                    if ts not in merged:
                        missing.append(ts)
                if missing:
                    merged.update((ts, by_ts[ts]) for ts in missing)
                    # Bounds stay the same. Readers see either complete version of this file.
                    self._publish(
                        instrument,
                        [merged[ts] for ts in sorted(merged)],
                        replace=file,
                        historical=True,
                    )
            if remaining:
                self._publish(
                    instrument, [by_ts[ts] for ts in remaining], historical=True
                )
        if groups:
            checkpoint(self.state, self.marks)


@contextmanager
def open_store(
    catalog, state, spec, source="replay", *, historical=False, source_metadata=None
):
    if not catalog.is_absolute() or not state.is_absolute():
        raise ValueError("catalog and state paths must be absolute")
    private = catalog / ".finance-collector"
    if historical:
        for file in ("writer.lock", "source.json", "active"):
            history_path(catalog, ".finance-collector", file)
        for file in ("writer.lock", "catalog.json", "watermarks.json"):
            history_path(state, file)
        history_path(catalog, "data", "bar")
    ensure_dir(private)
    ensure_dir(state)
    with (
        (private / "writer.lock").open("a") as lock,
        (state / "writer.lock").open("a") as state_lock,
    ):
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        fcntl.flock(state_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        check_provenance(catalog, state, source, spec, source_metadata)
        staging = private / "active"
        store = Store(catalog, state, staging, spec, historical=historical)
        # Reconcile every instrument before discarding any interrupted batch.
        if staging.exists():
            shutil.rmtree(staging)
        staging.mkdir()
        checkpoint(state, store.marks)
        yield store


def main():
    catalog, state, spec, source = sys.argv[1:]
    with open_store(Path(catalog), Path(state), spec, source) as store:
        print(json.dumps(store.marks), flush=True)
        for line in sys.stdin:
            store.append(json.loads(line))
            print(json.dumps(store.marks), flush=True)


if __name__ == "__main__":
    main()
