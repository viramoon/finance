"""Restart validation on actual source-built Nautilus files."""

import json
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import pyarrow as pa
import pyarrow.parquet as pq
from nautilus_trader.model.data import Bar
from nautilus_trader.model.objects import (
    FIXED_PRECISION,
    PRICE_MAX,
    PRICE_MIN,
    QUANTITY_MAX,
)
from nautilus_trader.persistence.catalog.parquet import (
    ParquetDataCatalog,
    _timestamps_to_filename,
)

from fertile_finance.data_layer.collector_store import NS_PER_DAY, open_store

SPEC = "1-MINUTE-LAST"
PRICE_LIMIT = int(PRICE_MAX) * 10**FIXED_PRECISION
PRICE_FLOOR = int(PRICE_MIN) * 10**FIXED_PRECISION
SIZE_LIMIT = int(QUANTITY_MAX) * 10**FIXED_PRECISION


def with_raw(table, column, values):
    field = table.schema.field(column)
    encoded = [
        value.to_bytes(field.type.byte_width, "little", signed=column != "volume")
        for value in values
    ]
    return table.set_column(
        table.schema.get_field_index(column), field, pa.array(encoded, type=field.type)
    )


def row(ts, instrument="SPY.ARCA"):
    return dict(
        instrument=instrument,
        ts_ns=ts,
        open="4",
        high="5",
        low="3",
        close="4.0000000000000001",
        volume="9.0000000000000001",
    )


class CollectorRecovery(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        root = Path(temp.name)
        self.catalog = root / "catalog"
        self.state = root / "state"
        self.checkpoint = self.state / "watermarks.json"
        with open_store(self.catalog, self.state, SPEC) as store:
            store.append([row(0), row(0, "IBM.XNYS")])
            store.append(
                [
                    row(NS_PER_DAY + n, symbol)
                    for symbol in ("SPY.ARCA", "QQQ.ARCA")
                    for n in range(4)
                ]
            )
        self.old, self.tail = sorted(self.catalog.glob("data/bar/SPY.ARCA-*/*.parquet"))
        (self.other,) = self.catalog.glob("data/bar/QQQ.ARCA-*/*.parquet")
        self.checkpoint.write_text('{"SPY.ARCA": 0}')
        self.interrupted = (
            self.catalog / ".finance-collector/active/interrupted.parquet"
        )
        self.interrupted.write_bytes(b"uncommitted")

    def test_restart_reads_one_tail_per_instrument_and_repairs_old_watermark(self):
        expected = {
            "SPY.ARCA": NS_PER_DAY + 3,
            "QQQ.ARCA": NS_PER_DAY + 3,
            "IBM.XNYS": 0,
        }
        with patch.object(pq, "ParquetFile", wraps=pq.ParquetFile) as reads:
            with open_store(self.catalog, self.state, SPEC) as store:
                self.assertEqual(store.marks, expected)
        self.assertEqual(reads.call_count, 3)
        self.assertFalse(self.interrupted.exists())
        self.assertEqual(json.loads(self.checkpoint.read_text()), expected)

    def test_bad_tail_preserves_checkpoint_and_file(self):
        with pq.ParquetFile(self.tail) as parquet:
            table = parquet.read(use_threads=False)
        original = self.checkpoint.read_bytes()

        def reject():
            evidence = self.tail.read_bytes()
            with self.assertRaisesRegex(ValueError, "collector tail.*SPY.ARCA"):
                with open_store(self.catalog, self.state, SPEC):
                    self.fail("damaged tail reached the writer")
            self.assertEqual(self.checkpoint.read_bytes(), original)
            self.assertEqual(self.tail.read_bytes(), evidence)
            self.assertEqual(self.interrupted.read_bytes(), b"uncommitted")

        for name, data in [
            ("zero bytes", b""),
            ("truncated", self.tail.read_bytes()[:-8]),
            ("different day", self.old.read_bytes()),
            ("different instrument", self.other.read_bytes()),
        ]:
            with self.subTest(name=name):
                self.tail.write_bytes(data)
                reject()
        for name, damaged in [
            ("empty table", table.slice(0, 0)),
            ("missing metadata", table.replace_schema_metadata(None)),
            ("missing first", table.slice(1)),
            ("missing last", table.slice(0, 3)),
            ("physical order", table.take([0, 2, 1, 3])),
            ("duplicate", table.take([0, 1, 1, 3])),
            (
                "init time",
                table.set_column(
                    6,
                    table.schema.field("ts_init"),
                    table["ts_init"].take([0, 2, 1, 3]),
                ),
            ),
            (
                "wrong price type",
                table.set_column(
                    0, pa.field("open", pa.uint64(), nullable=False), table["ts_event"]
                ),
            ),
        ]:
            with self.subTest(name=name):
                pq.write_table(damaged, self.tail, row_group_size=2)
                reject()
        for key in (
            b"bar_type",
            b"instrument_id",
            b"price_precision",
            b"size_precision",
        ):
            with self.subTest(key=key):
                pq.write_table(
                    table.replace_schema_metadata({**table.schema.metadata, key: b"0"}),
                    self.tail,
                )
                reject()

    def test_managed_writer_exits_without_handshake_on_corrupt_tail(self):
        self.tail.write_bytes(b"broken")
        result = subprocess.run(
            [
                sys.executable,
                "-u",
                "python/fertile_finance/collector_store.py",
                "--managed",
                str(self.catalog),
                str(self.state),
                SPEC,
                "replay",
            ],
            cwd=Path(__file__).resolve().parents[1],
            stdin=subprocess.DEVNULL,
            capture_output=True,
            timeout=30,
        )
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(result.stdout, b"")
        self.assertIn(b"collector tail", result.stderr)
        self.assertEqual(self.checkpoint.read_text(), '{"SPY.ARCA": 0}')

    def test_undecodable_values_do_not_advance_checkpoint(self):
        with pq.ParquetFile(self.tail) as parquet:
            table = parquet.read(use_threads=False)
        bits = table.schema.field("open").type.byte_width * 8
        reader = ParquetDataCatalog(self.catalog)
        for field, value in (
            ("open", 2 ** (bits - 1) - 1),
            ("high", PRICE_LIMIT + 1),
            ("low", PRICE_FLOOR - 1),
            ("close", PRICE_LIMIT + 1),
            ("volume", 2**bits - 1),
            ("volume", SIZE_LIMIT + 1),
        ):
            with self.subTest(field=field, raw=value):
                damaged = with_raw(table, field, [1, 2, value, 4])
                pq.write_table(damaged, self.tail, row_group_size=2)
                evidence = self.tail.read_bytes()
                with self.assertRaisesRegex(ValueError, field):
                    reader.query(Bar, files=[str(self.tail)])
                with self.assertRaisesRegex(ValueError, "collector tail.*SPY.ARCA"):
                    with open_store(self.catalog, self.state, SPEC):
                        self.fail("undecodable bar reached the writer")
                self.assertEqual(self.tail.read_bytes(), evidence)
                self.assertEqual(self.checkpoint.read_text(), '{"SPY.ARCA": 0}')
                self.assertEqual(self.interrupted.read_bytes(), b"uncommitted")

    def test_native_fixed_point_boundaries_round_trip(self):
        with pq.ParquetFile(self.tail) as parquet:
            table = parquet.read(use_threads=False)
        prices = [PRICE_FLOOR, -1, 1, PRICE_LIMIT]
        sizes = [0, 1, SIZE_LIMIT - 1, SIZE_LIMIT]
        for field in ("open", "high", "low", "close"):
            table = with_raw(table, field, prices)
        pq.write_table(with_raw(table, "volume", sizes), self.tail)
        with open_store(self.catalog, self.state, SPEC) as store:
            self.assertEqual(store.marks["SPY.ARCA"], NS_PER_DAY + 3)
            bars = store.reader.query(Bar, files=[str(self.tail)])
            self.assertEqual([bar.open.raw for bar in bars], prices)
            self.assertEqual([bar.volume.raw for bar in bars], sizes)

    def test_tail_must_be_disjoint_from_all_earlier_files(self):
        with pq.ParquetFile(self.tail) as parquet:
            table = parquet.read(use_threads=False)
        for intervals in ([(1, 2)], [(3, 3)], [(0, 1)], [(1, 1), (2, 2)]):
            with self.subTest(intervals=intervals):
                extra = {}
                for start, end in intervals:
                    path = self.tail.with_name(
                        _timestamps_to_filename(NS_PER_DAY + start, NS_PER_DAY + end)
                    )
                    pq.write_table(table.slice(start, end - start + 1), path)
                    extra[path] = path.read_bytes()
                try:
                    with self.assertRaisesRegex(ValueError, "overlap"):
                        with open_store(self.catalog, self.state, SPEC):
                            self.fail("overlapping tail reached the writer")
                    self.assertEqual(self.checkpoint.read_text(), '{"SPY.ARCA": 0}')
                    self.assertEqual(self.interrupted.read_bytes(), b"uncommitted")
                    for path, data in extra.items():
                        self.assertEqual(path.read_bytes(), data)
                finally:
                    for path in extra:
                        path.unlink()

    def test_disjoint_files_can_be_consolidated_and_reopened(self):
        with open_store(self.catalog, self.state, SPEC) as store:
            store.append([row(NS_PER_DAY + 4)])
            store.append([row(NS_PER_DAY + 7)])
        with open_store(self.catalog, self.state, SPEC) as store:
            self.assertEqual(store.marks["SPY.ARCA"], NS_PER_DAY + 7)
        ParquetDataCatalog(self.catalog).consolidate_data(
            Bar,
            identifier=self.tail.parent.name,
            start=NS_PER_DAY,
            ensure_contiguous_files=False,
        )
        self.assertEqual(len(list(self.tail.parent.glob("*.parquet"))), 2)
        with open_store(self.catalog, self.state, SPEC) as store:
            self.assertEqual(store.marks["SPY.ARCA"], NS_PER_DAY + 7)
