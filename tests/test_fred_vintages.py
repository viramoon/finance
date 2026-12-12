"""Offline FRED date-level vintage selection using synthetic releases."""

from datetime import date, datetime
from decimal import Decimal
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from fertile_finance.research_factors import FredObservation, load_fred


def observation(day, start, end, value):
    return dict(date=day, realtime_start=start, realtime_end=end, value=value)


class FredVintageTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.path = Path(directory.name) / "synthetic.json"
        self.rows = [
            observation("2024-01-02", "2024-02-01", "2024-02-29", "."),
            observation("2024-03-04", "2024-01-01", "2024-12-31", "8"),
            observation("2024-01-02", "2024-03-01", "2024-12-31", "3.2500"),
            observation(
                "2024-01-02", "2024-01-17", "2024-01-31", "2.100000000000000000001"
            ),
        ]
        self.write_archive()

    def write_archive(self, **metadata):
        payload = {
            "realtime_start": "2024-01-01",
            "realtime_end": "2024-12-31",
            "observations": self.rows,
            **metadata,
        }
        self.path.write_text(json.dumps(payload), encoding="utf-8")

    def read(self, cutoff):
        return load_fred(self.path, series_id="SYNTH", as_of=cutoff)

    def test_selects_effective_revision_inclusively_and_preserves_missingness(self):
        self.assertEqual(self.read(date(2024, 1, 16)).rows, ())
        original = FredObservation(
            date(2024, 1, 2),
            Decimal("2.100000000000000000001"),
            date(2024, 1, 17),
            date(2024, 1, 31),
        )
        for cutoff in (date(2024, 1, 17), date(2024, 1, 31)):
            self.assertEqual(self.read(cutoff).rows, (original,))
        for cutoff in (date(2024, 2, 1), date(2024, 2, 29)):
            (missing,) = self.read(cutoff).rows
            self.assertIsNone(missing.value)
            self.assertEqual(missing.realtime_start, date(2024, 2, 1))
        (revised,) = self.read(date(2024, 3, 1)).rows
        self.assertEqual(str(revised.value), "3.2500")
        self.assertEqual(
            [row.observation_date for row in self.read(date(2024, 3, 4)).rows],
            [date(2024, 1, 2), date(2024, 3, 4)],
        )

    def test_rejects_ambiguous_vintages_in_the_selected_period(self):
        self.rows.append(observation("2024-01-02", "2024-01-31", "2024-01-31", "3.0"))
        self.write_archive()
        self.assertEqual(len(self.read(date(2024, 1, 30)).rows), 1)
        with self.assertRaisesRegex(ValueError, "2024-01-02"):
            self.read(date(2024, 1, 31))
        with self.assertRaisesRegex(ValueError, "one vintage per observation date"):
            load_fred(self.path, series_id="SYNTH")

    def test_requires_dated_complete_archive_covering_cutoff(self):
        with self.assertRaisesRegex(ValueError, "realtime period"):
            self.read(date(2023, 12, 31))
        for metadata in ({"offset": 1}, {"count": len(self.rows) + 1}):
            self.write_archive(**metadata)
            with self.assertRaisesRegex(ValueError, "complete"):
                self.read(date(2024, 1, 17))
        self.path.write_text("DATE,SYNTH\n2024-01-02,1\n")
        with self.assertRaisesRegex(ValueError, "JSON"):
            self.read(date(2024, 1, 17))
        with self.assertRaisesRegex(ValueError, "calendar date"):
            self.read(datetime(2024, 1, 17, 9))

    def test_default_single_date_api_response_supports_only_its_own_vintage(self):
        archive = (
            Path(__file__).parent / "fixtures/historical/fred_dgs10_observations.json"
        )
        original = load_fred(archive, series_id="DGS10")
        self.assertEqual(
            load_fred(archive, series_id="DGS10", as_of=date(2024, 7, 10)), original
        )
        for cutoff in (date(2024, 7, 9), date(2024, 7, 11)):
            with self.assertRaisesRegex(ValueError, "realtime period"):
                load_fred(archive, series_id="DGS10", as_of=cutoff)
        del self.rows[0]["realtime_start"]
        self.write_archive()
        with self.assertRaisesRegex(ValueError, "realtime period"):
            self.read(date(2024, 1, 17))

    def test_epoch_policy_applies_to_the_visible_vintage(self):
        self.rows.extend(
            [
                observation("1969-12-31", "2024-07-01", "2024-07-31", "1.1"),
                observation("1969-12-31", "2024-08-01", "2024-12-31", "1.2"),
            ]
        )
        self.write_archive()
        self.assertEqual(self.read(date(2024, 6, 30)).dropped_pre_epoch.count, 0)
        with self.assertRaisesRegex(ValueError, "Pre-epoch observation 1969-12-31"):
            self.read(date(2024, 7, 1))
        selected = load_fred(
            self.path, series_id="SYNTH", as_of=date(2024, 8, 1), pre_epoch="drop"
        )
        self.assertEqual(selected.dropped_pre_epoch.count, 1)
        self.assertEqual(selected.dropped_pre_epoch.first, date(1969, 12, 31))
