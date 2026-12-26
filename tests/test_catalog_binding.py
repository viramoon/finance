"""Offline catalog and replay admission, including retry and revocation."""

from datetime import date
import hashlib
import json
import os
from pathlib import Path
from tempfile import TemporaryDirectory
import time
from typing import Any
import unittest
from unittest.mock import patch

from nautilus_trader.model.data import Bar
from nautilus_trader.model.identifiers import Symbol
from nautilus_trader.model.instruments import Equity
from nautilus_trader.model.objects import Price, Quantity
from nautilus_trader.persistence.catalog.parquet import ParquetDataCatalog

from fertile_finance.data_layer.research_catalog import (
    BINDING_SCHEMA,
    ResearchError,
    bar_type,
    import_catalog,
    load_interval,
)
from fertile_finance.runtime.backtest_job import execute
from fertile_finance.runtime.strategy_backtest_job import _pinned_bytes


class CatalogBindingTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.source = self.root / "source.csv"
        self.source.write_text(
            "date,open,high,low,close,volume\n"
            "2024-07-02,101,110,100,103,10\n"
            "2024-07-03,101,110,100,105,0\n"
            "2024-07-05,105,111,102,107,80\n"
            "2024-07-08,108,119,107,115,100\n"
        )
        self.key = "SYN.XNYS"
        self.start, self.end = date(2024, 7, 2), date(2024, 7, 8)
        self.catalog = self.root / "catalog"
        self.manifest = self.catalog / self.key / "dataset.json"
        self.queue = self.root / "jobs.sqlite3"
        self.params: dict[str, Any] = dict(
            instrument=self.key,
            asset_type="stock",
            source="Reviewed data",
            kind="fixture",
        )
        self.request = {
            "strategy": "SmaCrossover",
            "instrument": self.key,
            "start": f"{self.start}T00:00:00Z",
            "end": f"{self.end}T00:00:00Z",
            "params": {"fast_period": 2, "slow_period": 3, "shares": 1},
        }

    def publish(self):
        before = time.time_ns()
        metadata = import_catalog(self.catalog, self.source, **self.params)
        self.assertGreaterEqual(metadata["recorded_ns"], before)
        return {
            "schema": BINDING_SCHEMA,
            "visibility": "public",
            "role": "asset",
            "dataset": metadata,
            "channel": "bars",
            "timeframe": "1d",
            "start": str(self.start),
            "end": str(self.end),
            "warmup_sessions": 3,
            "manifest_sha256": hashlib.sha256(self.manifest.read_bytes()).hexdigest(),
            "frozen_ns": time.time_ns(),
        }

    def load(self, binding=None):
        return load_interval(
            self.catalog, self.key, self.start, self.end, binding=binding
        )

    def test_import_needs_reviewed_public_visibility_and_authority(self):
        for changes in (
            {"source": "YaHoo daily"},
            {"kind": "historical"},
            {"kind": "historical", "license_id": "local"},
            {
                "kind": "historical",
                "license_id": "local",
                "available_at_close_reviewed": True,
            },
            {"license_expires_ns": 1},
            {"source": "current"},
            {"source": "Reviewed (LATEST)"},
            {"source": "archive/current/v1"},
        ):
            with self.subTest(changes=changes), self.assertRaises(ResearchError):
                import_catalog(self.catalog, self.source, **(self.params | changes))
        self.assertFalse(self.manifest.exists())
        import_catalog(
            self.catalog,
            self.source,
            **(self.params | {"kind": "historical"}),
            license_id="local",
            available_at_close_reviewed=True,
            raw_split_free_reviewed=True,
        )
        self.assertEqual(self.load()[0]["license"]["license_id"], "local")

    def test_returns_exact_manifest_digest_and_rejects_replaced_bytes_during_read(self):
        binding = self.publish()
        result = load_interval(
            self.catalog, self.key, self.start, self.end, with_manifest_sha256=True
        )
        self.assertEqual(len(result), 5)
        self.assertEqual(result[-1], binding["manifest_sha256"])
        self.assertEqual(len(self.load()), 4)
        bars = result[2]

        def replaced(**kwargs):
            self.manifest.write_bytes(self.manifest.read_bytes() + b"\n")
            return bars

        with patch.object(ParquetDataCatalog, "bars", side_effect=replaced):
            with self.assertRaisesRegex(ResearchError, "changed during read"):
                self.load()

    def test_manifest_coverage_must_agree_with_the_bars_even_when_pinned(self):
        binding = self.publish()
        for change in (
            {"first_session": "2024-07-03"},
            {"last_session": "2024-07-05"},
            {"first_session": "2024-06-30"},
            {"last_session": "2024-07-13"},
            {"observations": 3},
            {"observations": 5},
        ):
            metadata = binding["dataset"] | change
            raw = json.dumps(metadata).encode()
            self.manifest.write_bytes(raw)
            pinned = binding | {
                "dataset": metadata,
                "manifest_sha256": hashlib.sha256(raw).hexdigest(),
            }
            for receipt in (None, pinned):
                with self.subTest(change=change, pinned=receipt is not None):
                    with self.assertRaises(ResearchError) as failure:
                        self.load(receipt)
                    self.assertEqual(failure.exception.code, "invalid_source")

    def test_partial_read_checks_counts_without_loading_unrequested_bars(self):
        binding = self.publish()
        start, end = date(2024, 7, 3), date(2024, 7, 5)

        def partial():
            return load_interval(self.catalog, self.key, start, end)

        catalog = ParquetDataCatalog(self.manifest.parent)
        with patch.object(ParquetDataCatalog, "bars", wraps=catalog.bars) as read:
            metadata, _, bars, _ = partial()
            self.assertEqual(metadata["observations"], 4)
            self.assertEqual(len(bars), 2)
            read.assert_called_once_with(
                bar_types=[str(bar_type(self.key))],
                start=bars[0].ts_event,
                end=bars[-1].ts_event,
            )
        # Both endpoints lie outside this two-bar window.
        self.manifest.write_text(json.dumps(binding["dataset"] | {"observations": 3}))
        with self.assertRaises(ResearchError) as failure:
            partial()
        self.assertEqual(failure.exception.code, "invalid_source")
        for rows, code in (([], "no_data"), (bars[:1], "missing_sessions")):
            with patch.object(ParquetDataCatalog, "bars", return_value=rows):
                with self.assertRaises(ResearchError) as failure:
                    partial()
                self.assertEqual(failure.exception.code, code)

    def test_rejects_relabelled_revised_or_fractional_native_data(self):
        self.publish()
        _, equity, bars, _ = self.load()
        first = bars[0]
        fields = dict(
            bar_type=first.bar_type,
            open=first.open,
            high=first.high,
            low=first.low,
            close=first.close,
            volume=first.volume,
            ts_event=first.ts_event,
            ts_init=first.ts_init,
        )
        for changes in (
            {"bar_type": bar_type("OTHER.XNYS")},
            {"is_revision": True},
            {"volume": Quantity.from_str("10.5")},
            {"low": Price.from_str("0.00")},
            {
                "open": Price.from_str("101.001"),
                "high": Price.from_str("110.000"),
                "low": Price.from_str("100.000"),
                "close": Price.from_str("103.000"),
            },
        ):
            changed = Bar(**(fields | changes))
            with (
                self.subTest(changes=changes),
                patch.object(
                    ParquetDataCatalog, "bars", return_value=[changed, *bars[1:]]
                ),
            ):
                with self.assertRaises(ResearchError) as failure:
                    self.load()
                self.assertEqual(failure.exception.code, "invalid_bar")
        relabelled = Equity(
            equity.id,
            Symbol("OTHER"),
            equity.quote_currency,
            equity.price_precision,
            equity.price_increment,
            equity.lot_size,
            0,
            0,
        )
        with (
            patch.object(ParquetDataCatalog, "instruments", return_value=[relabelled]),
            self.assertRaises(ResearchError) as failure,
        ):
            self.load()
        self.assertEqual(failure.exception.code, "invalid_instrument")
        relotted = Equity(
            equity.id,
            equity.raw_symbol,
            equity.quote_currency,
            equity.price_precision,
            equity.price_increment,
            Quantity.from_int(100),
            0,
            0,
        )
        with (
            patch.object(ParquetDataCatalog, "instruments", return_value=[relotted]),
            self.assertRaises(ResearchError) as failure,
        ):
            self.load()
        self.assertEqual(failure.exception.code, "invalid_instrument")

    def test_recovery_rechecks_both_manifest_and_immutable_data(self):
        binding = self.publish()
        first = self.load(binding)
        self.assertEqual(first[2][1].volume.as_decimal(), 0)
        self.assertEqual(first[2], self.load(binding)[2])
        for change in (
            {"frozen_ns": 1},
            {"role": "benchmark"},
            {"start": "2024-07-03"},
            {"visibility": "recorded"},
            {"manifest_sha256": "0" * 64},
        ):
            with self.subTest(change=change), self.assertRaises(ResearchError):
                self.load(binding | change)
        original = self.manifest.read_bytes()
        for change in (
            {"source": "Other approved source"},
            {"price_basis": "split_adjusted"},
            {"asset_type": "index"},
            {"license": binding["dataset"]["license"] | {"revoked": True}},
        ):
            self.manifest.write_text(json.dumps(binding["dataset"] | change))
            with self.subTest(change=change), self.assertRaises(ResearchError):
                self.load(binding)
        with self.assertRaises(ResearchError):
            self.load()
        self.manifest.write_bytes(original)
        part = next(self.manifest.parent.rglob("*.parquet"))
        part.write_bytes(part.read_bytes() + b"changed")
        with self.assertRaisesRegex(ResearchError, "digest"):
            self.load(binding)

    def test_queue_never_rebinds_legacy_jobs_or_reads_a_new_default(self):
        binding = self.publish()
        target = self.root / "summary.json"
        with (
            patch.dict(os.environ, {"FERTILE_RESEARCH_ROOT": str(self.catalog)}),
            patch(
                "socket.socket.connect", side_effect=AssertionError("network")
            ) as network,
        ):
            execute(self.request, target, queue=self.queue)
            self.assertEqual(
                json.loads(target.read_text()), {"research_error": "invalid_source"}
            )
            bound = self.request | {"catalog_binding": binding}
            execute(bound, target, queue=self.queue)
            first = json.loads(target.read_text())
            self.assertEqual(first["research"]["dataset"], binding["dataset"])
            execute(bound, target, queue=self.queue)
            self.assertEqual(
                first["research"], json.loads(target.read_text())["research"]
            )
            self.manifest.write_text(
                json.dumps(binding["dataset"] | {"source": "Replacement"})
            )
            execute(bound, target, queue=self.queue)
            self.assertEqual(
                json.loads(target.read_text()), {"research_error": "invalid_source"}
            )
            network.assert_not_called()

    def test_configured_snapshot_revocation_also_blocks_pinned_bytes(self):
        digest = hashlib.sha256(b"synthetic").hexdigest()
        denied = self.queue.parent / "revoked"
        denied.mkdir()
        (denied / digest).touch()
        with self.assertRaises(ResearchError) as failure:
            _pinned_bytes(digest, b"synthetic", self.queue)
        self.assertEqual(failure.exception.code, "license_denied")

    def test_configured_worker_requires_a_valid_enqueue_clock_before_reading(self):
        from test_bundle_decision import _plan

        request = {
            "strategy": "StrategyBundle",
            "plan": _plan(ranking=False),
            "start": self.request["start"],
            "end": self.request["end"],
            "snapshot_sha256": hashlib.sha256(b"synthetic").hexdigest(),
        }
        target = self.root / "result.json"
        with patch(
            "fertile_finance.runtime.strategy_backtest_job._pinned_bytes"
        ) as read:
            for fields in (
                {},
                {"frozen_ns": None},
                {"frozen_ns": 0},
                {"frozen_ns": True},
                {"frozen_ns": str(time.time_ns())},
                {"frozen_ns": time.time_ns() + 86_400_000_000_000},
            ):
                with self.subTest(fields=fields):
                    execute(request | fields, target, queue=self.queue)
                    self.assertEqual(
                        json.loads(target.read_text()),
                        {"strategy_error": "strategy_snapshot_invalid"},
                    )
                    read.assert_not_called()
