from concurrent.futures import ThreadPoolExecutor
from dataclasses import replace
from datetime import date
from decimal import Decimal
from pathlib import Path
from tempfile import TemporaryDirectory
from threading import Barrier
import unittest
from unittest.mock import patch

from nautilus_trader.persistence.catalog.parquet import ParquetDataCatalog

from fertile_finance.runtime.backtest_research import run_research
from fertile_finance.data_layer.historical_catalog import HistoricalCatalog
from fertile_finance.data_layer.historical_records import FredDailyObservation
from fertile_finance.core.historical_types import EpochDiscard, guard_epoch
from fertile_finance.research_catalog import ResearchError
from fertile_finance.research_factors import load_fred, load_ken_french


FIXTURES = Path(__file__).parent / "fixtures" / "historical"


class HistoricalCatalogTests(unittest.TestCase):
    def setUp(self):
        self.tmp = TemporaryDirectory(dir="/tmp")
        self.addCleanup(self.tmp.cleanup)
        self.data_root = Path(self.tmp.name)
        with patch.dict("os.environ", {"FERTILE_DATA_ROOT": str(self.data_root)}):
            self.catalog = HistoricalCatalog()

    def snapshot(self, source, series_id):
        return (
            self.data_root / "catalog" / "historical" / source / series_id / "current"
        )

    def test_index_is_reference_and_official_job_cannot_register_it(self):
        with self.assertRaises(ResearchError) as rejected:
            run_research(
                self.catalog.root,
                dict(
                    strategy="SmaCrossover",
                    instrument="GSPC.INDEX",
                    start="2024-07-01T00:00:00Z",
                    end="2024-07-05T00:00:00Z",
                    params=dict(fast_period=2, slow_period=3, shares=1),
                ),
            )
        self.assertEqual(rejected.exception.code, "invalid_instrument")

    def test_date_guard_keeps_exact_bounds_outside_nanosecond_range(self):
        pre_epoch = date(1600, 1, 1)
        epoch = date(1970, 1, 1)
        dates = (pre_epoch, date.max, date.min, epoch)
        with self.assertRaisesRegex(ValueError, "Pre-epoch observation 1600-01-01"):
            guard_epoch(dates, date_of=lambda day: day, policy="reject")
        kept, discarded = guard_epoch(dates, date_of=lambda day: day, policy="drop")
        self.assertEqual(kept, (date.max, epoch))
        self.assertEqual(discarded, EpochDiscard(2, date.min, pre_epoch))

    def observations(self):
        return load_fred(FIXTURES / "fred_dgs10_observations.json", series_id="DGS10")

    def test_epoch_guard_reports_only_rows_really_written(self):
        path = FIXTURES / "fred_dgs10_daily.csv"
        with self.assertRaisesRegex(ValueError, "Pre-epoch observation 1969-12-31"):
            load_fred(path, series_id="DGS10")
        batch = load_fred(path, series_id="DGS10", pre_epoch="drop")
        discarded = date(1969, 12, 31)
        report = self.catalog.write_fred(batch, start=discarded)
        stored = self.catalog.read_fred(batch.series_id)
        self.assertEqual(stored.rows, batch.rows)
        self.assertEqual(
            report.dropped_pre_epoch, EpochDiscard(1, discarded, discarded)
        )
        self.assertEqual(
            (report.first, report.last, report.observations),
            (date(1970, 1, 2), date(2024, 7, 4), 3),
        )
        direct = replace(
            batch, rows=(replace(batch.rows[0], observation_date=discarded),)
        )
        with self.assertRaisesRegex(ValueError, "Pre-epoch observation"):
            self.catalog.write_fred(direct, mode="replace")
        self.assertEqual(self.catalog.read_fred(batch.series_id), stored)

    def test_replace_same_range_publishes_new_rows_and_only_replaces_scoped_dates(self):
        batch = self.observations()
        initial = self.catalog.write_fred(batch)
        snapshot = self.snapshot("fred", batch.series_id)
        before = snapshot.readlink()
        day = batch.rows[0].observation_date
        for value in (Decimal("149.9900"), Decimal("150.00500")):
            changed = replace(
                batch.rows[0], value=value, realtime_end=date(2024, 12, 4)
            )
            correction = replace(batch, rows=(changed,))
            report = self.catalog.write_fred(
                correction, mode="replace", start=day, end=day
            )
            self.assertNotEqual(snapshot.readlink(), before)
            self.assertEqual(
                (report.first, report.last, report.observations), (day, day, 1)
            )
            intermediate = self.catalog.read_fred(batch.series_id)
            self.assertEqual(intermediate.rows[0], changed)
            assert intermediate.rows[0].value is not None
            self.assertEqual(intermediate.rows[0].value.as_tuple(), value.as_tuple())
            self.assertEqual(intermediate.rows[1:], batch.rows[1:])
            self.assertEqual(intermediate.rows[-1].observation_date, initial.last)

    def test_append_requires_disjoint_ranges_including_observation_gaps(self):
        batch = self.observations()
        first = replace(batch, rows=batch.rows[:1])
        later = replace(batch, rows=batch.rows[2:])
        self.catalog.write_fred(first)
        with self.assertRaisesRegex(ValueError, "overlaps the stored range"):
            self.catalog.write_fred(first)
        self.catalog.write_fred(later)
        with self.assertRaisesRegex(ValueError, "overlaps the stored range"):
            self.catalog.write_fred(replace(batch, rows=batch.rows[1:2]))
        self.assertEqual(
            self.catalog.read_fred(batch.series_id).rows, first.rows + later.rows
        )

    def test_failed_writer_verification_preserves_previous_snapshot(self):
        batch = self.observations()
        self.catalog.write_fred(batch)
        previous = self.catalog.read_fred(batch.series_id)
        snapshot = self.snapshot("fred", batch.series_id)
        published = snapshot.readlink()
        with patch.object(ParquetDataCatalog, "write_data", return_value=None):
            with self.assertRaisesRegex(
                RuntimeError, "Nautilus write verification failed"
            ):
                self.catalog.write_fred(batch, mode="replace")
        self.assertEqual(snapshot.readlink(), published)
        self.assertEqual(self.catalog.read_fred(batch.series_id), previous)

    def test_concurrent_append_checks_overlap_against_committed_data(self):
        batch = self.observations()
        start = Barrier(2)

        def append():
            start.wait(timeout=5)
            try:
                return self.catalog.write_fred(batch)
            except ValueError as exc:
                return exc

        with ThreadPoolExecutor(max_workers=2) as executor:
            tasks = [executor.submit(append) for _ in range(2)]
            results = [task.result(timeout=10) for task in tasks]
        errors = [error for error in results if isinstance(error, ValueError)]
        self.assertEqual(len(errors), 1)
        self.assertRegex(str(errors[0]), "overlaps the stored range")
        self.assertEqual(
            len(self.catalog.read_fred(batch.series_id).rows), len(batch.rows)
        )

    def test_french_factors_and_availability_round_trip(self):
        batch = load_ken_french(
            FIXTURES / "french_daily.csv",
            momentum_path=FIXTURES / "french_momentum_daily.csv",
            pre_epoch="drop",
        )
        report = self.catalog.write_french(batch)
        history = self.catalog.read_french()
        self.assertEqual(history.rows, batch.rows)
        self.assertEqual(report.observations, 4)
        self.assertEqual(report.first, date(1970, 1, 2))
        self.assertEqual(report.dropped_pre_epoch.count, 1)
        (sample,) = self.catalog.read_french(
            start=date(2024, 7, 3), end=date(2024, 7, 3)
        ).rows
        self.assertEqual(
            (sample.rf, sample.mom), (Decimal("0.0002"), Decimal("-0.0017"))
        )
        self.assertIsNone(sample.available_on)
        self.assertIsNone(history.rows[-1].rf)

    def test_fred_native_units_missing_vintage_and_epoch_boundary_round_trip(self):
        batch = load_fred(FIXTURES / "fred_dgs10_observations.json", series_id="DGS10")
        first_day = date(1970, 1, 1)
        epoch_row = replace(batch.rows[0], observation_date=first_day)
        report = self.catalog.write_fred(replace(batch, rows=(epoch_row, *batch.rows)))
        self.assertEqual(
            (report.first, report.last, report.observations),
            (first_day, date(2024, 7, 5), 4),
        )
        read = self.catalog.read_fred("DGS10", start=date(2024, 7, 3))
        self.assertEqual(read.rows, batch.rows)
        assert read.rows[0].value is not None and read.rows[2].value is not None
        self.assertEqual(
            read.rows[0].value.as_tuple(),
            Decimal("4.12345678901234567890123456789").as_tuple(),
        )
        self.assertEqual(read.rows[0].realtime_start, date(2024, 7, 10))
        self.assertIsNone(read.rows[1].value)
        self.assertEqual(read.rows[2].value.as_tuple(), Decimal("4.3900").as_tuple())
        native = ParquetDataCatalog(self.snapshot("fred", "DGS10"))
        row = native.custom_data(FredDailyObservation)[0].data
        self.assertEqual((row.ts_event, row.ts_init), (0, 0))


if __name__ == "__main__":
    unittest.main()
