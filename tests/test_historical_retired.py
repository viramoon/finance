"""Reject retired acquisition and storage entry points before any side effects."""

from importlib.util import find_spec
from io import StringIO
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch


class RetiredMarketSource(unittest.TestCase):
    def test_downloader_reader_and_legacy_migration_modules_removed(self):
        for boundary in ("fertile_finance", "fertile_finance.data_layer"):
            for name in ("download_yahoo_daily", "yahoo_daily", "migrate_spy"):
                with self.subTest(boundary=boundary, module=name):
                    self.assertIsNone(find_spec(f"{boundary}.{name}"))

    def test_historical_catalog_and_records_have_no_legacy_adapter(self):
        from fertile_finance.data_layer import (
            historical_catalog,
            historical_equity,
            historical_records,
            historical_pull,
        )

        for module in (
            historical_catalog,
            historical_equity,
            historical_records,
            historical_pull,
            historical_catalog.HistoricalCatalog,
        ):
            with self.subTest(boundary=module.__name__):
                self.assertEqual(
                    [name for name in dir(module) if "yahoo" in name.lower()], []
                )
        self.assertFalse(hasattr(historical_pull, "EquityDaily"))

    def test_decommissioned_source_cannot_touch_network_or_existing_data(self):
        from fertile_finance.data_layer.historical_pull import main

        with TemporaryDirectory() as work:
            root = Path(work)
            old = root / "catalog/historical/yahoo/IBM.XNYS"
            old.mkdir(parents=True)
            marker = old / "signed"
            marker.write_bytes(b"synthetic legacy evidence")
            before = sorted(root.rglob("*"))
            with (
                patch(
                    "socket.socket.connect", side_effect=AssertionError("network")
                ) as connect,
                patch("sys.stderr", new_callable=StringIO) as stderr,
                self.assertRaises(SystemExit) as rejected,
            ):
                main(
                    [
                        "yahoo-daily",
                        "--allow-download",
                        "--data-root",
                        work,
                        "--start",
                        "2024-07-02",
                        "--end",
                        "2024-07-03",
                    ]
                )
            self.assertEqual(rejected.exception.code, 2)
            self.assertIn("invalid choice", stderr.getvalue())
            self.assertEqual(sorted(root.rglob("*")), before)
            self.assertEqual(marker.read_bytes(), b"synthetic legacy evidence")
            connect.assert_not_called()
