"""End-to-end checks use private temporary files and synthetic data only."""

import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest

from fertile_finance.runtime.strategy_lab import (
    dispatch,
    load,
    decode,
    store,
    Refused,
    LibraryError,
)
from fertile_finance.runtime.strategy_lab_setup import register
from test_strategy_lab import config, series


class RuntimeTests(unittest.TestCase):
    def setUp(self):
        directory = TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)
        self.base = {"strategy_id": "pair", "version": "1"}
        self.book = {
            "schema": "strategy-lab.v1",
            "documents": [],
            "factors": [{"id": i, "version": "1"} for i in ("one", "two")],
            "strategies": [
                {
                    "id": "pair",
                    "version": "1",
                    "factor_ids": ["one", "two"],
                    "config": config(),
                },
            ],
            "links": [
                {"from": "strategy:pair@1", "to": f"factor:{i}@1", "relation": "uses"}
                for i in ("one", "two")
            ],
        }
        self.panel = {
            "schema": "strategy-panel.v1",
            "id": "fixture",
            "version": "1",
            "annual_periods": 252,
            "partition": "development",
            "provenance": "synthetic only",
            "factor_versions": {"one": "1", "two": "1"},
            "rows": series(100, 98, 102, 105, 97, 106, 98, 104, 105, 92, 103, 104, 98),
        }
        store(self.root, "catalog.json", self.book)
        self.key = register(self.root, self.panel, allow_signals=True)

    def catalog(self):
        return dispatch(self.root, "catalog", {})["strategies"][0]

    def run_test(self, **changes):
        return dispatch(
            self.root, "backtest", dict(self.base, config=config(**changes))
        )

    def switch(self, run, *, start=True, confirm=True):
        return dispatch(
            self.root,
            "activate" if start else "deactivate",
            dict(self.base, run_id=run["run_id"], confirm=confirm),
        )

    def test_replay_selection_frozen_signal_and_stop(self):
        self.assertTrue(self.catalog()["ready"])
        run = self.run_test(percent="0.2")
        # A historical panel grants computation, with no evidence for a price overlay.
        self.assertTrue(run["equity_curve"])
        self.assertTrue(all("benchmark_return" not in p for p in run["equity_curve"]))
        self.assertEqual(self.run_test(percent="0.2"), run)
        self.assertEqual(run["validation_metrics"]["sharpe"], run["validation_sharpe"])
        self.assertEqual(set(run["validation_metrics"]), set(run["metrics"]))
        self.assertEqual(
            run["training_periods"] + run["validation_periods"],
            len(self.panel["rows"]) - 1,
        )
        self.assertEqual(self.catalog()["best"]["run_id"], run["run_id"])
        with self.assertRaisesRegex(Refused, "forbidden"):
            self.switch(run, confirm=False)
        self.assertEqual(self.switch(run)["status"], "active")
        self.assertEqual(self.catalog()["active"]["run_id"], run["run_id"])
        req = {"as_of": "2020-01-15", "budgets": {"pair@1": "300"}}
        with self.assertRaisesRegex(Refused, "conflict"):
            dispatch(self.root, "signals", req)
        append = dict(self.panel["rows"][-1], date=req["as_of"])
        ext = {
            "rows": [append],
            "panel": self.key,
            "factor_versions": self.panel["factor_versions"],
            "partition": "development",
        }
        store(self.root, "next.json", ext)
        receipt = dispatch(self.root, "signals", req)
        self.assertEqual(receipt, dispatch(self.root, "signals", req))
        self.assertEqual(len(list((self.root / "signals").glob("*.json"))), 1)
        self.assertEqual(receipt["signals"][0]["decision"]["amount"], "60")
        self.assertEqual(receipt["signals"][0]["execution"], "signals_only")
        self.switch(run, start=False)
        self.assertIsNone(self.catalog()["active"])
        self.assertFalse(
            dispatch(self.root, "signals", dict(req, budgets={}))["signals"]
        )

    def test_tuning_does_not_silently_replace_active_or_change_cost_basis(self):
        first = self.run_test()
        self.switch(first)
        other = self.run_test(initial_cash="50000")
        self.assertNotEqual(first["run_id"], other["run_id"])
        with self.assertRaisesRegex(Refused, "conflict"):
            self.switch(other, start=False)
        self.assertEqual(self.catalog()["active"]["run_id"], first["run_id"])
        self.assertEqual(self.catalog()["best"]["run_id"], first["run_id"])

    def test_tamper_and_turnover(self):
        run = self.run_test()
        target = f"strategies/backtests/{run['run_id']}.json"
        store(
            self.root,
            target,
            dict(load(self.root / target), validation_sharpe="9999"),
            replace=True,
        )
        with self.assertRaisesRegex(Refused, "conflict"):
            self.switch(run)

    def test_reregistration_rejects_an_old_result_and_resets_active(self):
        run = self.run_test()
        self.switch(run)
        register(self.root, dict(self.panel, version="2"), allow_signals=True)
        self.assertIsNone(self.catalog()["active"])
        self.assertIsNone(self.catalog()["best"])
        with self.assertRaisesRegex(Refused, "conflict"):
            self.switch(run)
        store(
            self.root,
            "catalog.json",
            dict(self.book, documents=[{"id": "new", "version": "1"}]),
            replace=True,
        )
        self.assertFalse(self.catalog()["ready"])

    def test_holdout_extra_factor_and_stale_extension_rejected(self):
        for bad in (
            dict(self.panel, partition="holdout"),
            dict(self.panel, factor_versions={"one": "2"}),
        ):
            with self.assertRaises(Refused):
                register(self.root, bad)
        run = self.run_test()
        self.switch(run)
        store(
            self.root,
            "next.json",
            dict(
                panel=self.key,
                factor_versions=self.panel["factor_versions"],
                partition="development",
                rows=[
                    dict(
                        self.panel["rows"][-1],
                        date="2020-01-15",
                        factors={"one": "1", "two": "1", "three": "1"},
                    )
                ],
            ),
        )
        with self.assertRaisesRegex(Refused, "conflict"):
            dispatch(
                self.root, "signal", dict(self.base, equity="50", as_of="2020-01-15")
            )

    def test_no_evidence_and_no_permission(self):
        empty = self.run_test(threshold="123")
        for metrics in (empty["metrics"], empty["validation_metrics"]):
            self.assertEqual(metrics["trades"], 0)
            self.assertEqual(metrics["annual_return"], "0")
            self.assertEqual(metrics["max_drawdown"], "0")
            self.assertIsNone(metrics["sharpe"])
        self.assertIsNone(empty["validation_sharpe"])
        self.assertIsNone(self.catalog()["best"])
        with self.assertRaisesRegex(Refused, "conflict"):
            self.switch(empty)
        register(self.root, self.panel)
        with self.assertRaisesRegex(Refused, "forbidden"):
            self.switch(self.run_test())

    def test_reject_duplicate_keys_floats_and_client_panels(self):
        for raw in (b'{"a":1,"a":2}', b'{"rate":1.01}', b'{"x":NaN}'):
            with self.assertRaises(Refused):
                decode(raw)
        with self.assertRaises(Refused):
            dispatch(self.root, "backtest", dict(self.base, config=config(), rows=[]))
        original = self.root / "catalog.json"
        original.rename(self.root / "other.json")
        original.symlink_to("other.json")
        with self.assertRaises(LibraryError):
            self.catalog()

    def test_persisted_results_only_reference_the_approved_panel(self):
        run = self.run_test()
        record = load(self.root / f"strategies/backtests/{run['run_id']}.json")
        diagnostics = load(self.root / f"factors/evaluations/{run['run_id']}.json")
        self.assertEqual(record["panel"], self.key)
        self.assertEqual(diagnostics["factors"], run["factors"])
        self.assertNotIn('"rows"', json.dumps(record))
