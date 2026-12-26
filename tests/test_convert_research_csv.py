"""Only synthetic exact text enters the offline review and native backtest."""

import csv
from contextlib import redirect_stderr, redirect_stdout
from datetime import date
from decimal import Decimal, localcontext
import hashlib
from io import StringIO
import json
import os
from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from nautilus_trader.persistence.catalog.parquet import ParquetDataCatalog

from fertile_finance.runtime.backtest_job import execute
from fertile_finance.data_layer.convert_research_csv import main
from fertile_finance.research_catalog import sessions

REPO = Path(__file__).resolve().parents[1]
FIELDS = ("date", "open", "high", "low", "close", "volume")
START = date(2024, 1, 2)
END = date(2024, 12, 31)
SOURCE = "Constructed USD daily fixture"


class ConvertResearchCSV(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.source = self.root / "source.csv"
        self.csv = self.root / "candidate.csv"
        self.research = self.root / "research"
        self.env = {
            "PYTHONPATH": str(REPO / "python"),
            "PYTHONDONTWRITEBYTECODE": "1",
            "FERTILE_RESEARCH_ROOT": str(self.research),
            "FERTILE_DATA_ROOT": str(self.root / "unused"),
        }
        self.review = [
            "--instrument",
            "IBM.XNYS",
            "--asset-type",
            "stock",
            "--source",
            SOURCE,
            "--raw-split-free-reviewed",
        ]

    def write(self, rows):
        with self.source.open("w", newline="") as stream:
            writer = csv.writer(stream)
            writer.writerow(FIELDS)
            writer.writerows(rows)

    def convert(self, *args, review=None):
        output = StringIO()
        stderr = StringIO()
        with redirect_stdout(output), redirect_stderr(stderr):
            code = 0
            try:
                main(
                    [
                        str(self.source),
                        *(self.review if review is None else review),
                        *args,
                        "--output",
                        str(self.csv),
                    ]
                )
            except SystemExit as exc:
                code = exc.code
        return code, output.getvalue(), stderr.getvalue()

    def export(self, *args):
        code, result, stderr = self.convert(*args)
        self.assertEqual(code, 0, stderr)
        audit = json.loads(result)
        self.assertEqual(
            audit["input_sha256"], hashlib.sha256(self.source.read_bytes()).hexdigest()
        )
        self.assertEqual(
            audit["sha256"], hashlib.sha256(self.csv.read_bytes()).hexdigest()
        )
        self.assertEqual(
            (audit["series_id"], audit["source"], audit["price_basis"]),
            ("IBM.XNYS", SOURCE, "raw_unadjusted"),
        )
        return audit

    def publish(self, audit):
        result = subprocess.run(
            [
                sys.executable,
                "-m",
                "fertile_finance.research_catalog",
                str(self.csv),
                *self.review,
                "--kind",
                "fixture",
            ],
            capture_output=True,
            text=True,
            env=self.env,
            timeout=60,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        dataset = json.loads(result.stdout)
        self.assertEqual(dataset["source_sha256"], audit["sha256"])
        self.assertEqual(dataset["corporate_actions"], audit["corporate_actions"])
        return dataset

    def test_subrange_exports_unadjusted_prices_and_imports_official_csv(self):
        self.write(
            [
                ("2024-01-03", "148.1234567890123456", 153, 140, 149, 12345678),
                ("2024-07-02", 149, 151, 147, 150, 23456789),
            ]
        )
        audit = self.export("--start", "2024-07-01", "--end", "2024-07-02")
        self.assertEqual(
            (audit["first_session"], audit["last_session"], audit["observations"]),
            ("2024-07-02", "2024-07-02", 1),
        )
        self.assertFalse((self.root / "unused").exists())
        self.assertFalse(self.research.exists())
        with self.csv.open(newline="") as stream:
            self.assertEqual(
                list(csv.reader(stream)),
                [
                    list(FIELDS),
                    ["2024-07-02", "149.00", "151.00", "147.00", "150.00", "23456789"],
                ],
            )
        self.publish(audit)
        (bar,) = ParquetDataCatalog(self.research / "IBM.XNYS").bars()
        self.assertEqual(bar.close.as_decimal(), Decimal("150"))

    def test_missing_sessions_are_counted_without_substitution_and_zero_volume_is_preserved(
        self,
    ):
        self.write(
            [
                ("2024-07-01", 100, 100, 100, 100, 500),
                ("2024-07-02", None, None, None, None, None),
                ("2024-07-03", 110, 110, 110, 110, 100),
                ("2024-07-04", None, None, None, None, None),
                ("2024-07-05", 120, 120, 120, 120, 0),
            ]
        )
        audit = self.export()
        self.assertEqual(
            (
                audit["observations"],
                audit["missing_sessions"],
                audit["missing_quote_rows"],
                audit["skipped_missing_non_sessions"],
            ),
            (3, 1, 1, 1),
        )
        with self.csv.open(newline="") as stream:
            self.assertEqual(
                [(r["date"], r["close"], r["volume"]) for r in csv.DictReader(stream)],
                [
                    ("2024-07-01", "100.00", "500"),
                    ("2024-07-03", "110.00", "100"),
                    ("2024-07-05", "120.00", "0"),
                ],
            )

    def test_reject_ambiguous_prices_partial_rows_non_sessions_and_fractional_volume(
        self,
    ):
        for row in [
            ("2024-07-02", "150.1234567890123456", 151, 140, 150, 1000),
            ("2024-07-02", "150.00002000000001", 151, 140, 150, 1000),
            ("2024-07-02", "150.00001", 150, 140, 150, 1000),
            ("2024-07-02", 150, 151, 140, None, 1000),
            ("2024-07-02", 150, 151, 140, 150, "1.5"),
            ("2024-07-02", 150, 151, 140, 150, 10**12),
            ("2024-07-04", 150, 151, 140, 150, 1000),
            ("2024-07-04", None, None, None, None, None),
            ("1969-12-31", 150, 151, 140, 150, 1000),
            ("2100-12-30", 150, 151, 140, 150, 1000),
        ]:
            with self.subTest(row=row):
                self.write([row])
                code, output, stderr = self.convert()
                self.assertEqual((code, output), (1, ""), stderr)
                self.assertFalse(self.csv.exists())

    def test_unclosed_session_rejected_and_existing_output_preserved(self):
        self.write([("2024-07-03", "150.00002", 151, 140, 150, 1000)])
        close = sessions(date(2024, 7, 3), date(2024, 7, 3))[date(2024, 7, 3)]
        with patch(
            "fertile_finance.convert_research_csv.time_ns", return_value=close - 1
        ):
            self.assertIn("has not closed", self.convert()[2])
            self.assertFalse(self.csv.exists())
        self.csv.write_bytes(b"existing content")
        self.assertIn("Output already exists", self.convert()[2])
        self.assertEqual(self.csv.read_bytes(), b"existing content")
        self.assertEqual(list(self.root.glob(".research-csv-*")), [])

    def test_old_formats_unattested_splits_and_unsupported_venues_are_not_accepted(
        self,
    ):
        self.write([("2024-07-03", 150, 151, 140, 150, 1000)])
        for review in (
            self.review[:-1],
            [*self.review, "--yahoo-json", "legacy"],
            [*self.review, "--historical-data-root", "legacy"],
            [*self.review, "--yahoo-split-normalized-evidence", "legacy"],
            [*self.review, "--source", "Yahoo Finance"],
            [*self.review, "--instrument", "SPY.ARCA"],
            [*self.review, "--instrument", "GSPC.INDEX"],
        ):
            with self.subTest(review=review):
                code, output, stderr = self.convert(review=review)
                self.assertEqual((code, output), (2, ""), stderr)
                self.assertFalse(self.csv.exists())

    def run_job(self, start, end, dataset):
        target = self.root / "result.json"
        with patch.dict(os.environ, self.env):
            execute(
                {
                    "strategy": "SmaCrossover",
                    "instrument": "IBM.XNYS",
                    "start": f"{start}T00:00:00Z",
                    "end": f"{end}T00:00:00Z",
                    "params": {"fast_period": 10, "slow_period": 30, "shares": 1},
                },
                target,
            )
        summary = json.loads(target.read_text())["research"]
        self.assertEqual(summary["dataset"], dataset)
        self.assertGreater(summary["audit"]["fills"], 0)
        self.assertEqual(
            (summary["actual_start"], summary["actual_end"], summary["observations"]),
            (str(start), str(end), dataset["observations"]),
        )
        self.assertEqual(summary["risk_free_rate"], "0")
        self.assertFalse((self.root / "unused").exists())
        windows = summary["windows"]
        self.assertEqual(
            [row["window"] for row in windows], ["50y", "10y", "5y", "longest_sample"]
        )
        return windows

    def test_annual_cent_tolerance_example_and_official_job(self):
        calendar = sessions(START, END)
        rows: list[tuple] = [(START, "162.8300018310547", "165.00998", 160, 163, 1000)]
        for index, day in enumerate(list(calendar)[1:], 1):
            close = 200 - abs(index % 80 - 40)
            rows.append((day, close, close + 2, close - 2, close, 1000))
        self.write(rows)
        with localcontext() as context:
            context.prec = 4
            audit = self.export()
        self.assertEqual(
            (
                audit["normalized_price_count"],
                audit["observations"],
                audit["missing_sessions"],
            ),
            (2, 252, 0),
        )
        self.assertEqual(
            self.csv.read_text().splitlines()[1],
            "2024-01-02,162.83,165.01,160.00,163.00,1000",
        )
        windows = self.run_job(START, END, self.publish(audit))
        for window in windows[:3]:
            self.assertEqual(window["coverage"], "insufficient")
            self.assertIsNone(window["metrics"])
        longest = windows[-1]
        self.assertEqual(
            (longest["coverage"], longest["rf_source"], longest["observations"]),
            ("full", "rf=0", 223),
        )
        self.assertTrue(Decimal(longest["metrics"]["sharpe"]).is_finite())

    def test_split_free_precise_prices_run_all_four_official_windows(self):
        start, end = date(1975, 11, 25), date(2025, 12, 31)
        calendar = sessions(start, end)
        rows = []
        for index, day in enumerate(calendar):
            cents = 4200 - abs(index % 80 - 40) * 5
            price = f"{cents // 100}.{cents % 100:02d}"
            rows.append((day, price, price, price, price, 1000))
        self.write(rows)
        audit = self.export()
        self.assertEqual(
            (audit["observations"], audit["normalized_price_count"]), (len(calendar), 0)
        )
        self.assertEqual(
            self.csv.read_text().splitlines()[1],
            ",".join((str(start), *(["40.00"] * 4), "1000")),
        )
        for window in self.run_job(start, end, self.publish(audit)):
            self.assertEqual(
                (window["coverage"], window["actual_end"], window["rf_source"]),
                ("full", str(end), "rf=0"),
            )
            self.assertTrue(Decimal(window["metrics"]["sharpe"]).is_finite())
