from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from nautilus_trader.model.data import Bar, BarType
from nautilus_trader.model.objects import Price, Quantity
from nautilus_trader.persistence.catalog.parquet import ParquetDataCatalog

from fertile_finance.data_layer.historical_equity import audit_fixed_close


BAR_TYPE = BarType.from_str("SPY.ARCA-1-DAY-LAST-EXTERNAL")
DATES = tuple(
    date.fromisoformat(day)
    for day in ("2024-01-03", "2024-07-02", "2024-07-03", "2024-11-29")
)


def native_timestamp(day, hour):
    epoch = date(1970, 1, 1)
    return ((day - epoch).days * 86400 + hour * 3600) * 10**9


def contents(path):
    return {
        entry.relative_to(path): entry.read_bytes()
        for entry in path.rglob("*")
        if entry.is_file()
    }


class FixedCloseAuditTests(unittest.TestCase):
    def setUp(self):
        temporary = TemporaryDirectory(dir="/tmp")
        self.addCleanup(temporary.cleanup)
        self.root = Path(temporary.name)
        self.legacy = self.root / "legacy"

    def write_legacy(self, days=DATES, hours=None):
        hours = (21,) * len(days) if hours is None else hours
        price = Price.from_str("150.00")
        bars = [
            Bar(
                BAR_TYPE, price, price, price, price, Quantity.from_int(100), when, when
            )
            for when in map(native_timestamp, days, hours)
        ]
        self.legacy.mkdir()
        ParquetDataCatalog(self.legacy).write_data(bars)

    def audit(self):
        return audit_fixed_close(ParquetDataCatalog(self.legacy).bars(), "SPY.ARCA")

    def test_reports_legacy_timestamps_without_creating_or_writing_anything(self):
        self.write_legacy()
        before = contents(self.root)
        paths = sorted(self.root.rglob("*"))
        report = self.audit()
        self.assertEqual(contents(self.root), before)
        self.assertEqual(sorted(self.root.rglob("*")), paths)
        self.assertEqual(report["instrument"], "SPY.ARCA")
        self.assertEqual(report["first"], "2024-01-03")
        self.assertEqual(report["last"], "2024-11-29")
        self.assertEqual(report["observations"], 4)
        self.assertGreater(report["missing_sessions"], 0)
        expected = {
            "standard_time": (DATES[0], 21),
            "daylight_time": (DATES[1], 20),
            "early_close": (DATES[2], 17),
        }
        for kind, (day, hour) in expected.items():
            row = report["session_close_samples"][kind]
            self.assertEqual(
                row,
                {
                    "date": str(day),
                    "legacy_ns": str(native_timestamp(day, 21)),
                    "session_close_ns": str(native_timestamp(day, hour)),
                },
            )

    def test_single_standard_session_does_not_prove_legacy_format(self):
        self.write_legacy(DATES[:1])
        with self.assertRaisesRegex(
            ValueError, "Insufficient evidence.*daylight_time, early_close"
        ):
            self.audit()

    def test_rejects_series_that_already_uses_summer_close(self):
        self.write_legacy(hours=(21, 20, 21, 21))
        with self.assertRaisesRegex(
            ValueError, "2024-07-02 has a ts_event other than 21:00 UTC"
        ):
            self.audit()

    def test_rejects_relabelled_instrument_or_duplicate_session(self):
        self.write_legacy()
        bars = ParquetDataCatalog(self.legacy).bars()
        with self.assertRaisesRegex(ValueError, "Unexpected instrument"):
            audit_fixed_close(bars, "SPY.XNYS")
        with self.assertRaisesRegex(ValueError, "Duplicate"):
            audit_fixed_close(bars + bars, "SPY.ARCA")
