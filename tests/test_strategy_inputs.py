"""Synthetic, local regression tests for direct configured strategy inputs."""

from dataclasses import replace
from datetime import date, timedelta
from decimal import Decimal
import unittest
from unittest.mock import patch

from fertile_finance.core.research_errors import ResearchError
from fertile_finance.data_layer.session_calendar import nyse
from fertile_finance.runtime.strategy_backtest import run_config_strategy_backtest
from test_strategy_backtest import _input, _plan
from test_strategy_replay import fixture, load


class StrategyInputTests(unittest.TestCase):
    def setUp(self):
        self.start = date(2024, 1, 3)
        self.replay = load(fixture(), start=self.start)

    def run_replay(self, **overrides):
        replay = self.replay
        args = dict(
            plan=_plan(("Sleeve",)),
            assets=replay.assets,
            universe=replay.membership,
            start=replay.start,
            end=replay.end,
            history_start=replay.history_start,
            indicator_evaluator=lambda *_: Decimal(1),
        )
        return run_config_strategy_backtest(**{**args, **overrides})

    def test_rejects_replaced_warmup_and_execution_bars_before_simulation(self):
        asset = self.replay.assets[0]
        for index in (0, 1, 2):
            alternate = fixture()
            for key in ("open", "high", "low", "close"):
                alternate["bars"][index][key] = "99.00"
            changed = load(alternate, start=self.start).assets[0]
            with self.subTest(index=index), self.assertRaises(ResearchError) as caught:
                self.run_replay(assets=(replace(asset, bars=changed.bars),))
            self.assertEqual(caught.exception.code, "binding_mismatch")
        with self.assertRaises(ResearchError) as caught:
            self.run_replay(history_start=self.replay.history_start - timedelta(days=1))
        self.assertEqual(caught.exception.code, "binding_mismatch")

    def test_original_calendar_and_permission_checked_again_on_direct_call(self):
        schedule = nyse().schedule
        key = self.start.isoformat()
        original_open = schedule.at[key, "open"]
        try:
            schedule.at[key, "open"] = original_open + timedelta(hours=1)
            with self.assertRaises(ResearchError) as caught:
                self.run_replay()
            self.assertEqual(caught.exception.code, "binding_mismatch")
        finally:
            schedule.at[key, "open"] = original_open
        with (
            patch(
                "fertile_finance.data_layer.replay_session.LicensePolicy.allows_target",
                return_value=False,
            ),
            self.assertRaises(ResearchError) as caught,
        ):
            self.run_replay()
        self.assertEqual(caught.exception.code, "license_denied")

    def test_strategy_snapshot_cannot_be_extended_or_reassigned(self):
        _, extra, _ = _input(["100.00"] * 3, [1000] * 3)
        with self.assertRaises(ResearchError) as caught:
            self.run_replay(assets=(*self.replay.assets, *extra))
        self.assertEqual(caught.exception.code, "binding_mismatch")
        different = _plan(("Sleeve",))
        different["bundle"]["spec"]["data"] = {"bars": "other.snapshot@1.0.0"}
        with self.assertRaises(ResearchError) as caught:
            self.run_replay(plan=different)
        self.assertEqual(caught.exception.code, "binding_mismatch")
        different = _plan(("Sleeve",))
        different["bundle"]["spec"]["universe"] = {"ref": "other.universe@1.0.0"}
        with self.assertRaises(ResearchError) as caught:
            self.run_replay(plan=different)
        self.assertEqual(caught.exception.code, "binding_mismatch")
        original = self.replay.membership[0]
        for altered in (
            replace(original, members=()),
            replace(original, available_ts=original.available_ts - 1),
        ):
            with (
                self.subTest(altered=altered),
                self.assertRaises(ResearchError) as caught,
            ):
                self.run_replay(universe=(altered,))
            self.assertEqual(caught.exception.code, "binding_mismatch")

    def test_direct_and_native_inputs_bind_each_warmup_observation(self):
        original = self.run_replay()
        self.assertEqual(original.input_manifest, self.replay.data["input_manifest"])
        self.assertEqual(original.fills[0]["signal_date"], self.start)
        self.assertEqual(original.fills[0]["fill_date"], self.replay.end)

        def direct(warmup):
            dates, assets, universe = _input([warmup, "100.00", "100.00"], [1000] * 3)
            supplied = list(assets[0].bars)
            asset = replace(assets[0], bars=supplied)
            supplied.clear()
            return self.run_replay(
                assets=(asset,), universe=universe, history_start=dates[0]
            ).input_manifest

        native = direct("100.00")
        self.assertEqual(native["history_start"], str(self.replay.history_start))
        self.assertEqual(native["start"], str(self.start))
        self.assertEqual(native["inputs"][0]["rows"], 3)
        self.assertEqual(native, direct("100.00"))
        self.assertNotEqual(native, direct("99.00"))

    def test_native_strategy_binds_members_and_their_availability(self):
        days, assets, (snapshot,) = _input(["100.00"] * 3, [1000] * 3)

        def direct(row, **options):
            return self.run_replay(
                assets=assets, universe=(row,), history_start=days[0], **options
            )

        included = direct(snapshot)
        excluded = direct(replace(snapshot, members=()))
        self.assertEqual(len(included.fills), 1)
        self.assertEqual(excluded.fills, ())
        manifest = included.input_manifest
        self.assertNotEqual(manifest, excluded.input_manifest)
        self.assertEqual(manifest["universe_ref"], "native_memory")
        earlier = direct(replace(snapshot, available_ts=snapshot.available_ts - 1))
        for result in (excluded, earlier):
            self.assertEqual(result.input_manifest["inputs"], manifest["inputs"])
            self.assertNotEqual(
                result.input_manifest["membership_sha256"],
                manifest["membership_sha256"],
            )
        plan = _plan(("Sleeve",))
        plan["bundle"]["spec"]["universe"] = {"ref": "approved.universe@1.0.0"}
        named = direct(snapshot, plan=plan).input_manifest
        self.assertEqual(named, manifest | {"universe_ref": "approved.universe@1.0.0"})
        for field, value in (
            ("universe", {"ref": "members@current"}),
            ("data", {"bars": "YFinance.daily"}),
        ):
            plan = _plan(("Sleeve",))
            plan["bundle"]["spec"][field] = value
            with self.subTest(field=field), self.assertRaises(ResearchError):
                direct(snapshot, plan=plan)
