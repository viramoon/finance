"""Exercise native cursor advancement and retained input on real XNYS sessions."""

from collections import Counter
from contextlib import closing
from decimal import Decimal
import json
import os
from pathlib import Path
import sqlite3
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from nautilus_trader.model.data import Bar
from nautilus_trader.model.objects import Price, Quantity

from fertile_finance.data_layer.research_catalog import bar_type, nyse
from fertile_finance.domain.strategy_indicators import evaluate_indicator
from fertile_finance.domain.strategy_signals import (
    BundleSession,
    BundleSignalEvaluator,
    SleeveState,
)
from fertile_finance.runtime import decision
from test_bundle_decision import _encode, _plan, _session_frame


A, B = "AAA.XNYS", "BBB.XNYS"
EMA = "indicator.ema@1.0.0"
PARAMS = {"period": 7}


def compile_plan(*, delayed=False, dependency=False, inactive=False):
    bundle = _plan(ranking=not delayed)["bundle"]
    spec = bundle["spec"]
    if inactive:
        spec["portfolio"]["sleeves"][0]["budget_weight"] = "0"
    ema = {"use": EMA, "params": PARAMS}
    if delayed:
        spec["factors"]["leave"] = ema
        spec["modules"]["B2"] = {
            "kind": "exit",
            "use": "exit.below_when_long@1.0.0",
            "params": {"factor": "leave", "threshold": "100"},
        }
    else:
        spec["factors"]["momentum"] = ema
    if dependency:
        ema["depends_on"] = ["ready"]
        spec["factors"]["ready"] = {"use": "indicator.vwap@1.0.0", "params": {}}
    compiler = os.environ.get("FINANCE_STRATEGY_BIN", "finance-strategy")
    return json.loads(
        subprocess.check_output(
            [compiler, "compile", "--format", "json", "-"],
            input=json.dumps(bundle).encode(),
            timeout=20,
        )
    )


def frames(plan, count, *, members=lambda _: (A,), held=(), missing=(), zero=()):
    recipe = plan["sleeves"][0]["recipe"]
    clock = nyse().schedule.loc["2022-01-03":"2024-12-31"].iloc[:count]
    for i, (day, opening, closing_time) in enumerate(
        clock[["open", "close"]].itertuples(name=None)
    ):
        stamp = closing_time.value
        price = Price.from_str(f"{95 + (i * 17) % 13}.{i % 100:02}")
        volume = Quantity.from_int(0 if i in zero else 100)
        current = frozenset(members(i))
        bars = {
            key: Bar(bar_type(key), price, price, price, price, volume, stamp, stamp)
            for key in current
            if i not in missing
        }
        shares = {A: 1} if i in held else {}
        yield BundleSession(
            day.date(),
            opening.value,
            stamp,
            bars,
            current,
            Decimal("10000"),
            {recipe: SleeveState(shares, dict.fromkeys(shares, 2), frozenset())},
            {},
            i >= plan["bundle"]["spec"]["clock"]["warmup_sessions"],
        )


class IndicatorHistoryTests(unittest.TestCase):
    def native(self, plan):
        evaluator = self.enterContext(closing(BundleSignalEvaluator(plan)))
        backend = evaluator.indicator_backend
        assert backend is not None
        send = backend._request
        counts = Counter()

        def observe(request):
            counts[request["action"]] += 1
            counts["bars"] += len(request.get("bars", ()))
            return send(request)

        self.enterContext(patch.object(backend, "_request", observe))
        return evaluator, counts

    def test_recursive_native_state_consumes_each_bar_once(self):
        plan = compile_plan()
        evaluator, counts = self.native(plan)
        history = []
        for i, frame in enumerate(frames(plan, 320)):
            history.append(frame.bars[A])
            evaluator.evaluate(frame)
            if i in (30, 31, 255, 319):
                self.assertEqual(
                    evaluator.observed_indicators((A, "topTwo"))["momentum"],
                    evaluate_indicator(history, EMA, PARAMS),
                )
        self.assertEqual((counts["start"], counts["bars"]), (1, 320))
        self.assertLessEqual(len(evaluator.history[A]), 1)
        self.assertLessEqual(len(evaluator.session_times), 1)

    def test_late_exit_keeps_its_seed_then_releases_shared_prefix(self):
        plan = compile_plan(delayed=True)
        evaluator, counts = self.native(plan)
        history = []
        samples = frames(
            plan,
            283,
            members=lambda i: (A, B) if i < 277 else (A,),
            held=(*range(275, 280), 281),
        )
        for i, frame in enumerate(samples):
            history.append(frame.bars[A])
            evaluator.evaluate(frame)
            if i in (275, 279, 281):
                self.assertEqual(
                    evaluator.observed_indicators((A, "A1_B2"))["leave"],
                    evaluate_indicator(history, EMA, PARAMS),
                )
            if i == 276:
                self.assertLessEqual(len(evaluator.history[A]), 2)
                self.assertEqual(len(evaluator.history[B]), 277)
                self.assertEqual(len(evaluator.session_times), 277)
        self.assertEqual(counts["start"], 3)
        self.assertEqual(counts["drop"], 1)
        self.assertEqual(counts["bars"], 283 + 282 + 277)
        self.assertLessEqual(len(evaluator.history[A]), 2)
        self.assertLessEqual(len(evaluator.session_times), 2)

    def test_missing_dependency_delays_start_and_can_pause_one_series(self):
        plan = compile_plan(dependency=True)
        evaluator, counts = self.native(plan)
        history = []
        for i, frame in enumerate(frames(plan, 75, zero=(*range(60), 62, 63, 64))):
            history.append(frame.bars[A])
            evaluator.evaluate(frame)
            if i >= 30:
                value = evaluator.observed_indicators((A, "topTwo"))["momentum"]
                if i < 60 or 62 <= i <= 64:
                    self.assertIsNone(value)
                elif i in (60, 65, 74):
                    self.assertEqual(value, evaluate_indicator(history, EMA, PARAMS))
        self.assertEqual((counts["start"], counts["bars"]), (2, 150))
        self.assertLessEqual(len(evaluator.history[A]), 1)

    def test_missing_bar_and_membership_exit_reset_history_and_clocks(self):
        plan = compile_plan()
        evaluator, counts = self.native(plan)
        history = []
        for i, frame in enumerate(
            frames(plan, 66, missing=(40,), members=lambda i: () if i == 54 else (A,))
        ):
            evaluator.evaluate(frame)
            if i in (40, 54):
                self.assertFalse(evaluator.history)
                self.assertEqual(len(evaluator.session_times), 0)
                history.clear()
                continue
            history.append(frame.bars[A])
            if i in (41, 47, 55, 61, 65):
                self.assertEqual(
                    evaluator.observed_indicators((A, "topTwo"))["momentum"],
                    evaluate_indicator(history, EMA, PARAMS),
                )
        self.assertEqual((counts["start"], counts["drop"], counts["bars"]), (3, 2, 64))

    def test_zero_budget_sleeve_needs_no_indicator_history_for_exits(self):
        plan = compile_plan(inactive=True)
        evaluator, counts = self.native(plan)
        for frame in frames(plan, 60, held=range(30, 60)):
            signal = evaluator.evaluate(frame)
            if frame.emit:
                self.assertEqual(signal.targets, {(A, "topTwo"): 0})
        self.assertFalse(counts)
        self.assertLessEqual(len(evaluator.history[A]), 1)
        self.assertLessEqual(len(evaluator.session_times), 1)

    def test_external_evaluator_receives_every_contiguous_prefix(self):
        plan = compile_plan()
        observed = []

        def callback(bars, component, parameters):
            self.assertEqual((component, parameters), (EMA, PARAMS))
            observed.append(len(bars))
            return Decimal("1.25")

        evaluator = self.enterContext(
            closing(BundleSignalEvaluator(plan, indicator_evaluator=callback))
        )
        for frame in frames(plan, 96, missing=(80,)):
            evaluator.evaluate(frame)
        self.assertEqual(observed, [*range(31, 81), *range(1, 16)])

    def test_checkpoint_rebuild_reproduces_uninterrupted_ledger(self):
        plan = compile_plan()
        raw = [_encode(_session_frame(frame)) for frame in frames(plan, 73)]
        root = Path(self.enterContext(TemporaryDirectory()))

        def replay(name, stops):
            path = root / name
            db = root / (name + ".sqlite3")
            for count in stops:
                path.write_bytes(b"".join(raw[:count]))
                decision._consume(plan, path, db, follow=False, stopped=lambda: False)
            with closing(sqlite3.connect(db)) as source:
                return (
                    source.execute("SELECT * FROM decision_checkpoint").fetchall(),
                    source.execute(
                        "SELECT * FROM bundle_decisions ORDER BY replay_offset"
                    ).fetchall(),
                    source.execute(
                        "SELECT * FROM execution_targets ORDER BY replay_offset"
                    ).fetchall(),
                )

        uninterrupted = replay("all", [73])
        self.assertEqual(len(uninterrupted[1]), 43)
        self.assertEqual(replay("split", [53, 73, 73]), uninterrupted)
