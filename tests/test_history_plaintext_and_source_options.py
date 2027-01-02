"""Offline synthetic verification for #460 / fertile#310 Findings #2 & #3.

Covers:
1. Plaintext Drive (primary-only and primary+backup) and constrained local alias
   history.conf support alongside legacy v1.1.1 dual-crypt compatibility, plus
   keyless research Parquet read-back verification.
2. Databento per-product MINI 4-way mode, independent MINI/SUMMARY fixed end date
   vs continuous update, and independent Trades vs MBP-1 live subscription plans.
3. ThetaData 7-item option switches, tier bounds, shared/per-product fixed end
   date truncation in historical backfill plans without restricting live_trades,
   and legacy options.json backward compatibility.
"""

from __future__ import annotations

from datetime import date
from decimal import Decimal
import json
from pathlib import Path
import secrets
import shutil
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

import pyarrow.parquet as pq

from fertile_finance.data_layer import databento, databento_feed as feed
from fertile_finance.data_layer.databento_store import store as databento_store
from fertile_finance.data_layer.history_archive import History
from fertile_finance.data_layer.history_partitions import canonical, frames
from fertile_finance.data_layer.history_storage import (
    HISTORY_RIGHTS,
    Drive,
    Mounted,
    digest,
    drive_folders,
    replicas,
)
from fertile_finance.data_layer.ingest_index import Index
from fertile_finance.data_layer.ingest_minutes import session_for
from fertile_finance.data_layer.option_history import collect as opt_collect
from fertile_finance.data_layer.option_history import demands as opt_demands
from fertile_finance.data_layer.option_history import runner as opt_runner
from fertile_finance.data_layer.option_history.store import Settings, research
from fertile_finance.data_layer.demand_storage import Blocked
from fertile_finance.runtime.research import task_storage
from fertile_finance.runtime.research.storage import Local


def _write_private(path: Path, content: str | bytes) -> Path:
    data = content.encode("utf-8") if isinstance(content, str) else content
    path.write_bytes(data)
    path.chmod(0o600)
    return path


def _write_json(path: Path, payload: dict) -> Path:
    return _write_private(path, json.dumps(payload, sort_keys=True))


def _daily_bar_line(day: date, symbol: str = "TEST.XNYS") -> bytes:
    session = session_for(day)
    return (
        canonical(
            {
                "schema_version": "1.0",
                "channel": "bars.1d",
                "source": "databento",
                "product": "equs.summary",
                "instrument_id": symbol,
                "asset_kind": "stock",
                "venue": "XNYS",
                "exchange_ts": str(session.closes),
                "receive_ts": str(session.closes),
                "first_available_ts": str(session.closes),
                "epoch": "1",
                "seq": "1",
                "cursor": "synthetic-1",
                "revision": "0",
                "license": "synthetic-equities",
                "kind": "bar_closed",
                "payload": {
                    "open_ts": str(session.opens),
                    "open": "101.25",
                    "high": "103.50",
                    "low": "100.75",
                    "close": "102.625",
                    "volume": "12500",
                },
            }
        )
        + b"\n"
    )


class PlaintextHistoryStorageTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.root.chmod(0o700)
        self.cache = self.root / "cache"
        self.cache.mkdir(mode=0o700)
        self.catalog_key = "11" * 32

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _history_json(self, storage: dict) -> Path:
        return _write_json(
            self.root / "history.json",
            {
                "version": 1,
                "cache": str(self.cache),
                "max_bytes": 64 * 1024 * 1024,
                "catalog_key": self.catalog_key,
                "storage": storage,
                "series": {
                    "daily": {
                        "source": "databento",
                        "product": "equs.summary",
                        "license": "synthetic-equities",
                        "channel": "bars.1d",
                        "version": "v1",
                        "basis": "raw_unadjusted",
                        **{right: True for right in HISTORY_RIGHTS},
                    },
                    "mini": {
                        "source": "databento",
                        "product": "equs.mini",
                        "license": "synthetic-equities",
                        "channel": "bars.1m",
                        "version": "v1",
                        "basis": "raw_unadjusted",
                        **{right: True for right in HISTORY_RIGHTS},
                    },
                },
            },
        )

    def test_plaintext_drive_single_primary_and_primary_backup_configs(self) -> None:
        single_conf = _write_private(
            self.root / "history-single.conf",
            (
                "[history]\n"
                "type = drive\n"
                "scope = drive.file\n"
                "root_folder_id = plain-primary-folder-001\n"
                'token = {"access_token":"synthetic"}\n'
            ),
        )
        vols = replicas(
            {"rclone_config": str(single_conf), "timeout_seconds": 30},
            self.cache / "history-v1",
        )
        self.assertEqual(len(vols), 1)
        self.assertEqual(vols[0], Drive(single_conf, "history:", 30))
        self.assertEqual(drive_folders(single_conf), ("plain-primary-folder-001",))
        history_single = History(
            self._history_json(
                {"rclone_config": str(single_conf), "timeout_seconds": 30}
            )
        )
        self.assertEqual(len(history_single.volumes), 1)

        dual_conf = _write_private(
            self.root / "history-dual.conf",
            (
                "[history]\n"
                "type = drive\n"
                "scope = drive.file\n"
                "root_folder_id = plain-primary-folder-001\n"
                'token = {"access_token":"synthetic"}\n\n'
                "[history-backup]\n"
                "type = drive\n"
                "scope = drive.file\n"
                "root_folder_id = plain-backup-folder-002\n"
                'token = {"access_token":"synthetic"}\n'
            ),
        )
        vols_dual = replicas(
            {"rclone_config": str(dual_conf), "timeout_seconds": 45},
            self.cache / "history-v1",
        )
        self.assertEqual(len(vols_dual), 2)
        self.assertEqual(
            vols_dual,
            (Drive(dual_conf, "history:", 45), Drive(dual_conf, "history-backup:", 45)),
        )
        self.assertEqual(
            drive_folders(dual_conf),
            ("plain-primary-folder-001", "plain-backup-folder-002"),
        )
        history_dual = History(
            self._history_json({"rclone_config": str(dual_conf), "timeout_seconds": 45})
        )
        self.assertEqual(len(history_dual.volumes), 2)

        # Reject duplicate Drive folder IDs, crypt password inside plaintext Drive, or stray sections.
        for bad_name, bad_text in (
            (
                "dup.conf",
                "[history]\ntype = drive\nroot_folder_id = same-folder-001\n"
                "[history-backup]\ntype = drive\nroot_folder_id = same-folder-001\n",
            ),
            (
                "pw.conf",
                "[history]\ntype = drive\nroot_folder_id = plain-folder-001\npassword = nope\n",
            ),
            (
                "extra.conf",
                "[history]\ntype = drive\nroot_folder_id = plain-folder-001\n"
                "[unrelated]\ntype = drive\nroot_folder_id = other-folder-002\n",
            ),
        ):
            bad_path = _write_private(self.root / bad_name, bad_text)
            with self.assertRaises(ValueError):
                replicas(
                    {"rclone_config": str(bad_path), "timeout_seconds": 30},
                    self.cache / "history-v1",
                )

    def test_legacy_v111_dual_crypt_still_supported_and_validated(self) -> None:
        legacy_conf = _write_private(
            self.root / "legacy-crypt.conf",
            (
                "[history-drive]\n"
                "type = drive\n"
                "root_folder_id = legacy-primary-folder-001\n"
                "[history]\n"
                "type = crypt\n"
                "remote = history-drive:\n"
                "password = obscured-synthetic-secret\n"
                "[history-backup-drive]\n"
                "type = drive\n"
                "root_folder_id = legacy-backup-folder-002\n"
                "[history-backup]\n"
                "type = crypt\n"
                "remote = history-backup-drive:\n"
                "password = obscured-synthetic-secret\n"
            ),
        )
        vols = replicas(
            {"rclone_config": str(legacy_conf), "timeout_seconds": 60},
            self.cache / "history-v1",
        )
        self.assertEqual(
            vols,
            (
                Drive(legacy_conf, "history:", 60),
                Drive(legacy_conf, "history-backup:", 60),
            ),
        )
        self.assertEqual(
            drive_folders(legacy_conf),
            ("legacy-primary-folder-001", "legacy-backup-folder-002"),
        )

    def test_task_storage_accepts_plaintext_history_and_enforces_disjoint_roots(
        self,
    ) -> None:
        hist_conf = _write_private(
            self.root / "history-plain.conf",
            "[history]\ntype = drive\nroot_folder_id = plain-history-root-001\n",
        )
        history = History(
            self._history_json({"rclone_config": str(hist_conf), "timeout_seconds": 30})
        )
        local = Local(self.root / "research-local")
        research_conf = _write_private(
            self.root / "research.conf",
            (
                "[research-in]\ntype = drive\nroot_folder_id = research-in-root-002\n"
                "[research-data]\ntype = drive\nroot_folder_id = research-data-root-003\n"
                "[research-out]\ntype = drive\nroot_folder_id = research-out-root-004\n"
            ),
        )
        remotes = task_storage.folders(local, research_conf, history)
        self.assertEqual(len(remotes), 3)

        overlap_conf = _write_private(
            self.root / "research-overlap.conf",
            (
                "[research-in]\ntype = drive\nroot_folder_id = plain-history-root-001\n"
                "[research-data]\ntype = drive\nroot_folder_id = research-data-root-003\n"
                "[research-out]\ntype = drive\nroot_folder_id = research-out-root-004\n"
            ),
        )
        with self.assertRaisesRegex(ValueError, "disjoint Drive roots"):
            task_storage.folders(local, overlap_conf, history)

    def test_single_primary_mounted_storage_round_trip_and_keyless_verify(self) -> None:
        primary = self.root / "mounted-primary"
        primary.mkdir(mode=0o700)
        cfg_path = self._history_json({"primary": str(primary)})
        history = History(cfg_path)
        self.assertEqual(len(history.volumes), 1)
        self.assertIsInstance(history.volumes[0], Mounted)

        day = date(2025, 7, 2)
        (part,) = history.window("daily", "TEST.XNYS", day, day)
        from io import BytesIO

        receipt = history.publish(part, BytesIO(_daily_bar_line(day)))
        history.verify_copies(part, f"{part.key}:{receipt.sha256}")
        history.trim(all_cold=True)
        read_back = list(history.read("daily", "TEST.XNYS", day, day))
        self.assertEqual(len(read_back), 1)
        self.assertEqual(json.loads(read_back[0])["payload"]["close"], "102.625")

        # Keyless research reader verifies plaintext Parquet & receipt directly on primary.
        parquet_path = primary / receipt.sha256[:2] / f"{receipt.sha256}.parquet"
        self.assertTrue(parquet_path.is_file())
        self.assertTrue(parquet_path.read_bytes().startswith(b"PAR1"))
        self.assertEqual(digest(parquet_path), receipt.sha256)
        with pq.ParquetFile(parquet_path) as pf:
            self.assertEqual(pf.metadata.num_rows, 1)
        decoded = list(frames(parquet_path, receipt.rows))
        self.assertEqual(
            Decimal(json.loads(decoded[0])["payload"]["close"]), Decimal("102.625")
        )

    @unittest.skipUnless(shutil.which("rclone"), "rclone not installed on this host")
    def test_rclone_plaintext_single_and_dual_round_trip_and_index_sync(self) -> None:
        for mode in ("single", "dual"):
            with self.subTest(mode=mode):
                sub = self.root / f"rclone-{mode}"
                sub.mkdir(mode=0o700)
                cache_dir = sub / "cache"
                cache_dir.mkdir(mode=0o700)
                vol_a = sub / "vol-primary"
                vol_a.mkdir(mode=0o700)
                conf_lines = f"[history]\ntype = alias\nremote = {vol_a}\n"
                vol_b = None
                if mode == "dual":
                    vol_b = sub / "vol-backup"
                    vol_b.mkdir(mode=0o700)
                    conf_lines += f"[history-backup]\ntype = alias\nremote = {vol_b}\n"
                rclone_conf = _write_private(sub / "history.conf", conf_lines)
                cfg_path = _write_json(
                    sub / "history.json",
                    {
                        "version": 1,
                        "cache": str(cache_dir),
                        "max_bytes": 64 * 1024 * 1024,
                        "catalog_key": self.catalog_key,
                        "storage": {
                            "rclone_config": str(rclone_conf),
                            "timeout_seconds": 30,
                        },
                        "series": {
                            "daily": {
                                "source": "databento",
                                "product": "equs.summary",
                                "license": "synthetic-equities",
                                "channel": "bars.1d",
                                "version": "v1",
                                "basis": "raw_unadjusted",
                                **{right: True for right in HISTORY_RIGHTS},
                            },
                            "idx": {
                                "source": "ibkr",
                                "product": "underlying",
                                "license": "synthetic-idx",
                                "channel": "ingest.rows",
                                "version": "v1",
                                "basis": "native",
                                **{right: True for right in HISTORY_RIGHTS},
                            },
                        },
                    },
                )
                history = History(cfg_path)
                self.assertEqual(len(history.volumes), 1 if mode == "single" else 2)
                day = date(2025, 7, 2)
                (part,) = history.window("daily", "TEST.XNYS", day, day)
                from io import BytesIO

                receipt = history.publish(part, BytesIO(_daily_bar_line(day)))
                history.verify_copies(part, f"{part.key}:{receipt.sha256}")
                history.trim(all_cold=True)
                rows = list(history.read("daily", "TEST.XNYS", day, day))
                self.assertEqual(len(rows), 1)
                self.assertEqual(json.loads(rows[0])["payload"]["close"], "102.625")

                # Verify keyless research read directly on the plaintext remote directory.
                rel = Path(receipt.sha256[:2]) / f"{receipt.sha256}.parquet"
                for vol in (vol_a,) if vol_b is None else (vol_a, vol_b):
                    obj = vol / rel
                    self.assertTrue(obj.is_file())
                    self.assertTrue(obj.read_bytes().startswith(b"PAR1"))
                    self.assertEqual(digest(obj), receipt.sha256)

                # Verify coverage index sync works in both single and dual plaintext modes.
                idx = Index(history, "idx", "minutes")
                seq = idx.sync(
                    owner={"license": "synthetic-idx"},
                    changes=[
                        {
                            "day": "2025-07-02",
                            "symbol": "TEST",
                            "marker": f"{part.key}:{receipt.sha256}",
                        }
                    ],
                )
                self.assertEqual(seq, 1)


class DatabentoSourceOptionsTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.root.chmod(0o700)
        self.base = self.root / "data"
        self.base.mkdir(mode=0o700)
        self.cache = self.root / "cache"
        self.cache.mkdir(mode=0o700)
        self.vol_a = self.root / "primary"
        self.vol_a.mkdir(mode=0o700)
        self.catalog_key = "22" * 32
        self.history_path = _write_json(
            self.root / "history.json",
            {
                "version": 1,
                "cache": str(self.cache),
                "max_bytes": 64 * 1024 * 1024,
                "catalog_key": self.catalog_key,
                "storage": {"primary": str(self.vol_a)},
                "series": {
                    "mini": {
                        "source": "databento",
                        "product": "equs.mini",
                        "license": "synthetic-equities",
                        "channel": "bars.1m",
                        "version": "v1",
                        "basis": "raw_unadjusted",
                        **{right: True for right in HISTORY_RIGHTS},
                    },
                    "daily": {
                        "source": "databento",
                        "product": "equs.summary",
                        "license": "synthetic-equities",
                        "channel": "bars.1d",
                        "version": "v1",
                        "basis": "raw_unadjusted",
                        **{right: True for right in HISTORY_RIGHTS},
                    },
                },
            },
        )
        self.history = History(self.history_path)
        self.definitions_path = _write_private(
            self.root / "definitions.csv",
            (
                "symbol,venue,asset,since,until,available_ns,version\n"
                "EXAMPLE,XNYS,stock,2020-01-01,,1600000000000000000,v1\n"
            ),
        )
        self.cred_path = _write_private(self.root / "databento-key", "synthetic-db-key")

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _equities_config(self, extra: dict) -> Path:
        payload = {
            "version": 1,
            "history": str(self.history_path),
            "definitions": str(self.definitions_path),
            "credential": str(self.cred_path),
            "series": ["mini"],
            **extra,
        }
        return _write_json(self.root / f"equities-{secrets.token_hex(4)}.json", payload)

    def _seed_definitions(self) -> None:
        with databento_store(self.base, create=True) as db:
            databento.references(
                db, self.definitions_path, "definitions", self.history.secret
            )

    def test_mini_fixed_end_date_keeps_live_and_truncates_history_requests(
        self,
    ) -> None:
        cfg_path = self._equities_config(
            {
                "series": ["mini"],
                "live": {
                    "series": "mini",
                    "symbols": ["EXAMPLE"],
                    "schemas": ["ohlcv-1m"],
                },
                "unmetered_only": True,
                "history_start": {"mini": "2025-07-01"},
                "history_end": {"mini": "2025-07-03"},
            }
        )
        plan = databento.request_plan(self.base, cfg_path)
        self.assertEqual(plan["mini_mode"], "live_and_history")
        self.assertEqual(plan["live"]["schemas"], ["ohlcv-1m"])
        self.assertEqual(plan["history"]["mini"]["start"], "2025-07-01")
        self.assertEqual(plan["history"]["mini"]["end"], "2025-07-03")
        self.assertEqual(plan["history"]["mini"]["end_mode"], "fixed")

        # Verify offline _next_request never requests sessions past 2025-07-03 (inclusive).
        self._seed_definitions()
        now = session_for(date(2025, 7, 15)).closes + 60_000_000_000
        with databento_store(self.base) as db:
            req = feed._next_request(
                db,
                self.history.secret,
                self.history.series["mini"],
                date(2025, 7, 1),
                now,
                end=date(2025, 7, 3),
            )
        self.assertIsNotNone(req)
        req_day, req_symbols, req_body = req
        self.assertEqual(req_day, date(2025, 7, 3))
        self.assertEqual(req_symbols, ["EXAMPLE"])
        self.assertEqual(req_body["schema"], "ohlcv-1m")

        # Verify run() passes end=date(2025, 7, 3) into feed.collect().
        captured: list[dict] = []

        def fake_collect(
            base,
            secret,
            series,
            start,
            credential,
            *,
            unmetered_only,
            end=None,
            authorize=None,
            realtime=None,
        ):
            captured.append(
                {
                    "product": series.product,
                    "start": start,
                    "end": end,
                    "unmetered_only": unmetered_only,
                }
            )
            return 0

        with (
            patch.object(feed, "sdk", return_value=SimpleNamespace()),
            patch.object(feed, "collect", side_effect=fake_collect),
        ):
            databento.run(self.base, cfg_path, follow=False)
        self.assertEqual(
            captured,
            [
                {
                    "product": "equs.mini",
                    "start": date(2025, 7, 1),
                    "end": date(2025, 7, 3),
                    "unmetered_only": True,
                }
            ],
        )

    def test_mbp1_live_and_trades_live_are_independent_and_honored(self) -> None:
        # 1) MBP-1 live (exact fertile #310 payload): includes mbp-1, excludes trades.
        mbp1_cfg = self._equities_config(
            {
                "live": {
                    "series": "mini",
                    "symbols": ["EXAMPLE"],
                    "schemas": ["ohlcv-1m", "mbp-1"],
                },
                "ticks": {"trades": "off", "mbp1": "live"},
            }
        )
        mbp1_plan = databento.request_plan(self.base, mbp1_cfg)
        self.assertEqual(mbp1_plan["live"]["schemas"], ["ohlcv-1m", "mbp-1"])
        self.assertTrue(mbp1_plan["ticks"]["mbp1_live"])
        self.assertFalse(mbp1_plan["ticks"]["trades_live"])

        # 2) Trades live with MINI live (exact fertile #310 payload where live.schemas omitted trades):
        #    MUST merge "trades" into live.schemas without adding "mbp-1".
        trades_with_mini_cfg = self._equities_config(
            {
                "live": {
                    "series": "mini",
                    "symbols": ["EXAMPLE"],
                    "schemas": ["ohlcv-1m"],
                },
                "ticks": {"trades": "live", "mbp1": "off"},
            }
        )
        trades_mini_plan = databento.request_plan(self.base, trades_with_mini_cfg)
        self.assertEqual(trades_mini_plan["live"]["schemas"], ["ohlcv-1m", "trades"])
        self.assertTrue(trades_mini_plan["ticks"]["trades_live"])
        self.assertFalse(trades_mini_plan["ticks"]["mbp1_live"])

        # 3) Trades live ONLY (no MINI live block, or explicit schemas=["trades"]):
        #    MUST produce live subscription with ONLY ["trades"], no ohlcv-1m and no mbp-1!
        trades_only_cfg = self._equities_config(
            {
                "ticks": {"trades": "live", "mbp1": "off"},
            }
        )
        trades_only_plan = databento.request_plan(self.base, trades_only_cfg)
        self.assertIsNotNone(trades_only_plan["live"])
        self.assertEqual(trades_only_plan["live"]["schemas"], ["trades"])
        self.assertEqual(trades_only_plan["live"]["symbols"], ["EXAMPLE"])
        self.assertTrue(trades_only_plan["ticks"]["trades_live"])
        self.assertFalse(trades_only_plan["ticks"]["mbp1_live"])

        # Also accept flat tick aliases (trades_live / tick_trades_live / live_trades / l1 / live_l1).
        flat_trades_cfg = self._equities_config({"trades_live": True})
        self.assertEqual(
            databento.request_plan(self.base, flat_trades_cfg)["live"]["schemas"],
            ["trades"],
        )
        flat_l1_cfg = self._equities_config({"live_l1": True})
        self.assertEqual(
            databento.request_plan(self.base, flat_l1_cfg)["live"]["schemas"],
            ["mbp-1"],
        )

        # Verify feed.stream() actually subscribes to "trades" and decodes exact Decimal trade price.
        self._seed_definitions()
        day = date(2025, 7, 2)
        session = session_for(day)
        trade_msg = SimpleNamespace(
            rtype="mbp-0",
            instrument_id=41,
            publisher_id=95,
            ts_event=session.opens + 1000,
            ts_recv=session.opens + 1000,
            action="T",
            side="B",
            price=123456789000,
            size=15,
            sequence=7,
        )
        subscribed: list[dict] = []
        observed_quotes: list[tuple[str, str, dict]] = []

        class FakeLive:
            def __init__(self, key):
                self.symbology_map = {41: "EXAMPLE"}

            def subscribe(self, **kwargs):
                subscribed.append(kwargs)

            def terminate(self):
                pass

            def __iter__(self):
                return iter([trade_msg])

        with (
            patch.object(feed, "sdk", return_value=SimpleNamespace(Live=FakeLive)),
            patch.object(feed, "time_ns", return_value=session.opens + 2000),
        ):
            feed.stream(
                self.base,
                self.history.series["mini"],
                self.history.secret,
                trades_only_plan["live"],
                b"synthetic-db-key",
                None,
                on_quote=lambda sym, sch, vals: observed_quotes.append(
                    (sym, sch, vals)
                ),
            )
        self.assertEqual([s["schema"] for s in subscribed], ["trades"])
        self.assertEqual(len(observed_quotes), 1)
        self.assertEqual(observed_quotes[0][0], "EXAMPLE")
        self.assertEqual(observed_quotes[0][1], "trades")
        self.assertEqual(Decimal(observed_quotes[0][2]["price"]), Decimal("123.456789"))

    def test_mini_live_only_plus_summary_history_and_independent_dates(self) -> None:
        cfg_path = self._equities_config(
            {
                "series": ["mini", "daily"],
                "mini_mode": "live_only",
                "live": {
                    "series": "mini",
                    "symbols": ["EXAMPLE"],
                    "schemas": ["ohlcv-1m"],
                },
                "unmetered_only": True,
                "history_start": {"daily": "2024-06-03"},
            }
        )
        plan = databento.request_plan(self.base, cfg_path)
        self.assertEqual(plan["mini_mode"], "live_only")
        self.assertEqual(list(plan["history"]), ["daily"])
        self.assertIsNone(plan["history"]["daily"]["end"])
        self.assertEqual(plan["history"]["daily"]["end_mode"], "continuous")

        called_products: list[tuple[str, date, date | None]] = []

        def fake_collect(
            base, secret, series, start, credential, *, unmetered_only, end=None, **_
        ):
            called_products.append((series.product, start, end))
            return 0

        with (
            patch.object(feed, "sdk", return_value=SimpleNamespace()),
            patch.object(feed, "collect", side_effect=fake_collect),
        ):
            databento.run(self.base, cfg_path, follow=False)
        self.assertEqual(called_products, [("equs.summary", date(2024, 6, 3), None)])

        # Independent SUMMARY fixed end vs MINI continuous.
        indep_cfg = self._equities_config(
            {
                "series": ["mini", "daily"],
                "unmetered_only": True,
                "history_start": {"mini": "2025-07-01", "daily": "2025-06-02"},
                "history_end": {"daily": "2025-06-04", "mini": None},
            }
        )
        indep_plan = databento.request_plan(self.base, indep_cfg)
        self.assertEqual(indep_plan["history"]["daily"]["end"], "2025-06-04")
        self.assertEqual(indep_plan["history"]["daily"]["end_mode"], "fixed")
        self.assertIsNone(indep_plan["history"]["mini"]["end"])
        self.assertEqual(indep_plan["history"]["mini"]["end_mode"], "continuous")

        # Reject invalid combinations.
        for bad in (
            {
                "mini_mode": "live_only",
                "unmetered_only": True,
                "history_start": {"mini": "2025-07-01"},
            },
            {
                "unmetered_only": True,
                "history_start": {"mini": "2025-07-10"},
                "history_end": {"mini": "2025-07-01"},
            },
            {
                "ticks": {"trades": "live", "mbp1": "off"},
                "trades_live": False,
            },
        ):
            bad_path = self._equities_config(bad)
            with self.assertRaises(ValueError):
                databento.request_plan(self.base, bad_path)


class ThetaOptionSettingsAndBackfillTests(unittest.TestCase):
    def setUp(self) -> None:
        self._tmp = TemporaryDirectory()
        self.root = Path(self._tmp.name)
        self.root.chmod(0o700)
        self.base = self.root / "options"
        self.base.mkdir(mode=0o700)

    def tearDown(self) -> None:
        self._tmp.cleanup()

    def _write_options(self, payload: dict) -> Path:
        base = {
            "record_local": True,
            "derive_non_display": True,
            "display_live": True,
            "license": "private-options",
            "focus": ["SPY", "QQQ"],
            **payload,
        }
        return _write_json(self.root / f"options-{secrets.token_hex(4)}.json", base)

    def test_load_fertile_310_options_json_and_all_7_switches(self) -> None:
        # Exact shape written by fertile production_policy.py (previously raised unexpected keyword 'chain').
        path = self._write_options(
            {
                "all_roots": True,
                "all_details": True,
                "ohlc": "all",
                "intraday_ohlc": ["SPY"],
                "history_start": "2025-07-01",
                "history_end": "2025-07-03",
                "history_end_mode": "fixed",
                "tier": "pro",
                "chain": True,
                "daily_oi": True,
                "minute_ohlcv": True,
                "trade_quotes": True,
                "daily_greeks": True,
                "minutes": True,
                "live_trades": True,
            }
        )
        cfg = Settings.load(path)
        self.assertTrue(cfg.chain)
        self.assertTrue(cfg.daily_oi)
        self.assertTrue(cfg.minute_ohlcv)
        self.assertTrue(cfg.historical_trades_quotes)
        self.assertTrue(cfg.eod_greeks)
        self.assertTrue(cfg.minute_greeks)
        self.assertTrue(cfg.live_trades)
        self.assertEqual(cfg.history_start, "2025-07-01")
        self.assertEqual(cfg.history_end, "2025-07-03")
        self.assertEqual(cfg.history_end_mode, "fixed")

        # live_trades MUST remain unaffected by history_end!
        plan = cfg.history_plan()
        self.assertTrue(plan["items"]["live_trades"]["enabled"])
        self.assertTrue(plan["items"]["live_trades"]["live_only"])
        self.assertIsNone(plan["items"]["live_trades"]["history_start"])
        self.assertIsNone(plan["items"]["live_trades"]["history_end"])

        # Canonical Comment 12 item names & Pro with live_trades=False keeping Pro history!
        pro_no_live = Settings.load(
            self._write_options(
                {
                    "tier": "pro",
                    "chain": True,
                    "daily_oi": True,
                    "minute_ohlcv": True,
                    "historical_trades_quotes": True,
                    "eod_greeks": True,
                    "minute_greeks": True,
                    "live_trades": False,
                    "start_date": "2025-07-01",
                    "end_date": "2025-07-03",
                }
            )
        )
        self.assertFalse(pro_no_live.live_trades)
        self.assertTrue(pro_no_live.minute_greeks)
        self.assertTrue(pro_no_live.eod_greeks)
        self.assertTrue(pro_no_live.historical_trades_quotes)
        self.assertEqual(pro_no_live.ohlc, "focus")
        self.assertEqual(pro_no_live.history_end, "2025-07-03")

    def test_tier_validation_and_live_trades_rejects_history_dates(self) -> None:
        # Value tier cannot enable eod_greeks / historical_trades_quotes / minute_greeks / live_trades.
        with self.assertRaisesRegex(ValueError, "tier"):
            Settings.load(
                self._write_options(
                    {
                        "tier": "value",
                        "history_start": "2024-01-02",
                        "eod_greeks": True,
                        "historical_trades_quotes": False,
                    }
                )
            )
        # Value tier with only allowed items succeeds.
        val_cfg = Settings.load(
            self._write_options(
                {
                    "tier": "value",
                    "history_start": "2024-01-02",
                    "chain": True,
                    "daily_oi": True,
                    "minute_ohlcv": True,
                    "historical_trades_quotes": False,
                    "eod_greeks": False,
                    "minute_greeks": False,
                    "live_trades": False,
                }
            )
        )
        self.assertEqual(val_cfg.tier, "value")
        self.assertTrue(val_cfg.minute_ohlcv)
        self.assertFalse(val_cfg.eod_greeks)

        # live_trades MUST reject historical date bounds.
        with self.assertRaisesRegex(ValueError, "live_trades"):
            Settings.load(
                self._write_options(
                    {
                        "tier": "pro",
                        "history_start": "2025-07-01",
                        "items": {
                            "live_trades": {
                                "enabled": True,
                                "history_end": "2025-07-03",
                            }
                        },
                    }
                )
            )

    def test_fixed_end_date_truncates_backfill_schedule_and_demands(self) -> None:
        cfg = Settings.load(
            self._write_options(
                {
                    "tier": "pro",
                    "focus": ["SPY"],
                    "history_start": "2025-07-01",
                    "history_end": "2025-07-03",
                    "history_end_mode": "fixed",
                    "chain": True,
                    "daily_oi": True,
                    "minute_ohlcv": True,
                    "historical_trades_quotes": False,
                    "eod_greeks": True,
                    "minute_greeks": False,
                    "live_trades": True,
                    "per_product_dates": {
                        "eod_greeks": {
                            "history_start": "2025-07-01",
                            "history_end": "2025-07-02",
                        }
                    },
                }
            )
        )
        today = date(2025, 7, 15)
        now = session_for(today).closes
        with research(self.base, cfg, write=True) as db:
            # schedule() on 2025-07-15 must enqueue nothing past fixed end 2025-07-03.
            self.assertEqual(opt_runner.schedule(db, cfg, today, now), [])
            # backfill() must walk backwards from 2025-07-03 (inclusive) to 2025-07-01 only.
            added = opt_runner.backfill(db, cfg, today, now, batch_days=10)
            self.assertGreater(added, 0)
            rows = db.execute(
                "SELECT DISTINCT day, kind FROM work ORDER BY day, kind"
            ).fetchall()
            days_by_kind: dict[str, list[str]] = {}
            for row in rows:
                days_by_kind.setdefault(row["kind"], []).append(row["day"])
            # 2025-07-01, 2025-07-02, 2025-07-03 are trading days (July 4 is holiday).
            self.assertEqual(
                days_by_kind["oi"], ["2025-07-01", "2025-07-02", "2025-07-03"]
            )
            self.assertEqual(
                days_by_kind["ohlc"], ["2025-07-01", "2025-07-02", "2025-07-03"]
            )
            # Per-product override truncated eod_greeks at 2025-07-02!
            self.assertEqual(days_by_kind["eod"], ["2025-07-01", "2025-07-02"])
            # Disabled items enqueued nothing.
            self.assertNotIn("strict", days_by_kind)
            self.assertNotIn("minute", days_by_kind)

            progress = opt_runner.backfill_progress(db, cfg, today)
            self.assertEqual(progress["history_start"], "2025-07-01")
            self.assertEqual(progress["history_end"], "2025-07-03")
            self.assertTrue(progress["complete"])

        # demands.bounds enforces fixed end date and per-item bounds.
        opt_demands.bounds(cfg, date(2025, 7, 3), "SPY", "oi")
        with self.assertRaises(Blocked):
            opt_demands.bounds(cfg, date(2025, 7, 7), "SPY", "oi")
        with self.assertRaises(Blocked):
            opt_demands.bounds(cfg, date(2025, 7, 3), "SPY", "eod")
        with self.assertRaises(Blocked):
            opt_demands.bounds(cfg, date(2025, 7, 2), "SPY", "strict")

        # live_trades remains enabled even though today (2025-07-15) > history_end (2025-07-03).
        self.assertTrue(cfg.live_trades)

    def test_legacy_options_json_backward_compatibility_and_scope_stability(
        self,
    ) -> None:
        legacy_path = self._write_options(
            {
                "focus": ["SPY"],
                "all_roots": False,
                "daily_greeks": True,
                "trade_quotes": True,
                "minutes": False,
                "ohlc": "off",
                "history_start": "2020-01-02",
            }
        )
        cfg = Settings.load(legacy_path)
        self.assertTrue(cfg.chain)
        self.assertTrue(cfg.daily_oi)
        self.assertFalse(cfg.item_enabled("minute_ohlcv"))
        self.assertFalse(cfg.live_trades)
        self.assertIsNone(cfg.history_end)
        self.assertEqual(cfg.history_end_mode, "continuous")
        # Legacy scope identity must remain byte-for-byte identical to pre-#460 layout.
        self.assertEqual(
            cfg.scope(),
            canonical([["SPY"], True, False, False, "2020-01-02"]),
        )
        # Ensure collect.plan works normally on continuous legacy settings.
        day = date(2025, 7, 2)
        with research(self.base, cfg, write=True) as db:
            added = opt_collect.plan(db, cfg, day, day, session_for(day).closes)
            self.assertGreater(added, 0)


if __name__ == "__main__":
    unittest.main()
