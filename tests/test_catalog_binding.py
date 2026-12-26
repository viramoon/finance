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

from fertile_finance.data_layer.research_catalog import (
    BINDING_SCHEMA,
    ResearchError,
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
