"""Production routing and compatibility, with private temporary journals only."""

from dataclasses import replace
from datetime import date
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

import test_ingest_source_plan as synthetic
from test_ingest_drive_colab import package
from fertile_finance.core.market_protocol import AssetKind
from fertile_finance.data_layer import ingest_auto, source_plan as plan
from fertile_finance.data_layer.ingest_minutes import (
    MINUTES,
    closing_fd,
    ledger,
    radar_root,
)
from fertile_finance.data_layer.research_bars import Sources
from fertile_finance.data_layer.task_demands import Blocked
from fertile_finance.runtime.research.storage import Local
from fertile_finance.runtime.research.task_ledger import journal
from fertile_finance.runtime.research.task_package import parse, digest


class ThreeSources(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.base = radar_root(self.root, create=True)

    def test_automatic_is_idempotent_under_radar_lock_and_never_downloads(self):
        self.assertFalse(hasattr(ingest_auto, "download"))
        with patch("socket.socket.connect", side_effect=AssertionError):
            self.assertTrue(ingest_auto.maintain(self.base, "synthetic")["initialized"])
            with closing_fd(self.base):
                result = ingest_auto.maintain(self.base, "synthetic")
                self.assertEqual(
                    result, dict(initialized=False, members=0, equities="disabled")
                )
                with self.assertRaisesRegex(ValueError, "different broker"):
                    ingest_auto.maintain(self.base, "other")
            with ledger(self.base, MINUTES) as db:
                for name in ("listings", "jobs"):
                    self.assertEqual(
                        db.execute(f"SELECT count(*) FROM {name}").fetchone()[0], 0
                    )

    def test_production_job_without_grants_never_uses_ib_equities(self):
        raw = package(symbols=["SYN", "SPX", "6E-20261214"], option_roots=["OPT"])
        task = parse(raw, digest(raw))
        sources = Sources(self.base, Mock(series={}), None, production=True)
        with journal(Local(self.root / "tasks")) as jobs:
            jobs.discover(task, raw, 1)
            jobs.start_check(task, 2, legacy=sources.legacy)
            requests = {r["symbol"]: r["source"] for r in jobs.pending(task.sha, 10)}
            self.assertEqual(
                requests,
                {
                    "SYN": "databento",
                    "SPX": "ibkr",
                    "6E-20261214": "ibkr",
                    "OPT": "thetadata",
                },
            )
        stock = next(task.needs(legacy=False))
        self.assertIn("equs.mini", stock.name)
        with self.assertRaisesRegex(Blocked, "unconfigured"):
            sources.resolve(stock, None, 1)
        self.assertFalse((self.base / MINUTES).exists())
        raw = package(equity_dataset="EQUS.MINI")
        self.assertIn("equs.mini", next(parse(raw, digest(raw)).needs()).name)
        for dataset in ("EQUS.SUMMARY", "OPRA.PILLAR", "mbp-10", "mbo", "ohlcv-1s"):
            raw = package(equity_dataset=dataset)
            with self.assertRaises(ValueError):
                parse(raw, digest(raw))

    def test_legacy_daily_migration_preserves_native_product(self):
        for extra in ({}, {"equity_dataset": "EQUS.SUMMARY"}):
            raw = package(frequency="1d", **extra)
            task = parse(raw, digest(raw))
            self.assertEqual(task.dataset, "equs.summary")
            self.assertIn("equs.summary.1d", next(task.needs(legacy=False)).name)

    def test_mini_start_applies_to_unpinned_candidates_without_blocking_seed(self):
        fixture = synthetic.PlannerTests()
        fixture.setUp()
        day = date(2023, 3, 27)
        req = replace(fixture.req, start=day, end=day)
        (window,) = plan.equity_windows(day, day)
        mini, seed = [
            fixture.candidate(feed, request=req, window=window)
            for feed in (plan.MINI, plan.SEED)
        ]
        for request in (req, replace(req, feed=plan.MINI)):
            for items in ([], [mini]):
                segment = plan.resolve(
                    request,
                    items,
                    [synthetic.grant(plan.MINI)],
                    checked_ns=req.cutoff_ns,
                ).segments[0]
                self.assertEqual(segment.gap, "outside_lifecycle")
        result = plan.resolve(
            req, [mini, seed], [synthetic.grant(plan.SEED)], checked_ns=req.cutoff_ns
        )
        self.assertIsNone(result.segments[0].gap)
        with self.assertRaises(ValueError):
            replace(req, feed=plan.Feed("databento", "equs.summary", "ohlcv-1m"))

    def test_overnight_is_independent_of_the_cash_calendar(self):
        raw = package(
            symbols=["ES-20261218", "SYN"],
            start_date="2025-11-27",
            end_date="2025-11-28",
        )
        task = parse(raw, digest(raw))
        self.assertEqual(
            [(n.symbol, n.day.day) for n in task.needs(legacy=False)],
            [("ES-20261218", 27), ("ES-20261218", 28), ("SYN", 28)],
        )

    def test_disable_equity_backfill_and_bound_recent_l1(self):
        day = date(2024, 1, 3)
        req = plan.Request(
            "SYN.ARCA",
            AssetKind.ETF,
            day,
            day,
            1750000000000000000,
            basis="split_adjusted",
            feed=plan.TRADES,
        )
        with self.assertRaises(ValueError):
            replace(req, mode="backfill", purpose="ingest")
        legacy = plan.resolve(
            req, [], [synthetic.grant(plan.TRADES)], checked_ns=req.cutoff_ns
        )
        self.assertEqual(plan.plan_backfill(legacy)[0][1], "review")
        eq = replace(req, basis="raw_unadjusted", feed=plan.MINI)
        with self.assertRaises(ValueError):
            replace(
                eq,
                feed=plan.MINI_SECOND,
                channel="bars.1s",
                frequency="1s",
                purpose="backtest",
            )
        for depth in ("mbo", "mbp-10"):
            with self.assertRaises(ValueError):
                replace(
                    eq,
                    feed=plan.Feed("databento", "equs.mini", depth),
                    channel="quote",
                    frequency="event",
                    purpose="hot_cache",
                )
        l1 = replace(
            eq,
            feed=plan.MINI_L1[0],
            channel="quote",
            frequency="event",
            purpose="hot_cache",
        )
        old = plan.resolve(
            l1, [], [synthetic.grant(plan.MINI_L1[0])], checked_ns=l1.cutoff_ns
        )
        self.assertEqual(old.segments[0].gap, "outside_lifecycle")

    def test_two_distinct_days_cannot_smuggle_in_a_change_of_dataset(self):
        fixture = synthetic.PlannerTests()
        fixture.setUp()
        req = replace(fixture.req, start=date(2025, 7, 2))
        windows = plan.equity_windows(req.start, req.end)
        feeds = (plan.MINI, plan.SEED)
        items = [
            fixture.candidate(feed, request=req, window=w)
            for feed, w in zip(feeds, windows)
        ]
        with self.assertRaisesRegex(ValueError, "pin one equity dataset"):
            plan.resolve(
                req, items, map(synthetic.grant, feeds), checked_ns=req.cutoff_ns
            )


class RetiredDirectory(unittest.TestCase):
    def test_dated_request_does_not_stage_or_modify_a_roster(self):
        with (
            TemporaryDirectory() as work,
            patch(
                "tempfile.TemporaryDirectory.__init__",
                side_effect=AssertionError("staging"),
            ),
        ):
            base = Path(work)
            with self.assertRaisesRegex(ValueError, "disabled"):
                ingest_auto.maintain(base, "synthetic", today=date(2024, 11, 29))
            self.assertFalse(hasattr(ingest_auto, "download"))
            self.assertEqual(list(base.iterdir()), [])
