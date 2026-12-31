"""Offline timings for a full history window, local snapshot I/O and PIT lookup.

Run from the repository root with PYTHONPATH=python python -B -S tests/benchmark_history_data.py
"""

from datetime import date, timedelta
from functools import partial
from hashlib import sha256
from pathlib import Path
from statistics import median
from tempfile import TemporaryDirectory
from timeit import repeat
import tracemalloc
from unittest.mock import patch

from fertile_finance.core.research_dataset import (
    EquityBarRecord,
    PitUniverseMembershipEntry,
    validate_pit_equity_slice,
)
from fertile_finance.data_layer.contract_catalog import ContractCatalog
from fertile_finance.data_layer.reference_queue import HistoryQueue, HistoryScope
from fertile_finance.data_layer.research_drive_snapshot import LocalDirectoryTransport
from market_examples import DAY, NOW, future


def measure(label, operation, *, memory=False):
    elapsed = median(repeat(operation, number=1, repeat=5))
    print(f"{label}: median={elapsed * 1000:.3f}ms", end="")
    if memory:
        tracemalloc.start()
        try:
            operation()
            peak = tracemalloc.get_traced_memory()[1]
        finally:
            tracemalloc.stop()
        print(f" peak={peak:,}B", end="")
    print()


def history(root: Path):
    catalog = ContractCatalog(root / "contracts.sqlite")
    queue = HistoryQueue(catalog)
    day = date(2026, 12, 28)
    scope = HistoryScope(
        license_id="demo",
        listing=date(2026, 1, 2),
        permitted=day,
        earliest=day,
        requested=day,
        last=day,
        valid_until=NOW + DAY,
        query_until=NOW + DAY,
        include_expired=True,
    )
    specs = [
        future("VX", str(date(2027, 1, 8) + timedelta(days=i)), 100 + i)
        for i in range(101)
    ]
    catalog.append(specs)
    keys = {queue.enqueue(spec, scope, NOW) for spec in specs}
    window = partial(queue.window, (), NOW, keys)
    with patch.object(catalog, "connect", wraps=catalog.connect) as connect:
        selected, waiting, conflicts = window()
        assert (len(selected), waiting, conflicts) == (100, 1, set())
        print(f"window connections={connect.call_count}")
    measure("window 100/101", window)


def snapshot(root: Path):
    local = LocalDirectoryTransport(root)
    payload = bytes(32 * 1024**2)
    retry = partial(local.put_bytes, "partition", payload)
    retry()
    digest = partial(local.stat_sha256_and_size, "partition")
    assert digest() == ("sha256:" + sha256(payload).hexdigest(), len(payload))
    local.put_bytes("tiny", b"x")
    read = partial(local.get_bytes, "tiny", max_bytes=len(payload))
    assert read() == b"x"
    measure("retry 32 MiB", retry, memory=True)
    measure("digest 32 MiB", digest, memory=True)
    measure("read 1 B, limit 32 MiB", read, memory=True)


def equity(assets: int, revisions: int, periods: int):
    names = [f"A{i:04}" for i in range(assets)]
    entries = tuple(
        PitUniverseMembershipEntry(name, name, t, t, t, True)
        for t in range(revisions)
        for name in names
    )
    bars = tuple(
        EquityBarRecord(
            name,
            name,
            "1m",
            "UTC",
            "XNYS",
            "raw_unadjusted",
            "orig",
            t,
            t,
            t,
            "missing",
        )
        for t in range(periods)
        for name in names
    )
    validate = partial(
        validate_pit_equity_slice, bars, cutoff_ns=periods, memberships=entries
    )
    assert validate() == bars
    measure(f"PIT assets={assets} entries={len(entries)} bars={len(bars)}", validate)


if __name__ == "__main__":
    with TemporaryDirectory() as directory:
        history(Path(directory))
        snapshot(Path(directory) / "local")
    equity(1, 2000, 2000)
    equity(1000, 1, 30)
    equity(1, 1, 10000)
