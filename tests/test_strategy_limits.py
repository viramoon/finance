"""Budget, volume and cash limits applied to synthetic position snapshots."""

from dataclasses import replace
from decimal import Decimal
import unittest

from nautilus_trader.model.objects import Quantity

from fertile_finance.domain.strategy_signals import (
    BundleSession,
    BundleSignalEvaluator,
    SleeveState,
)
from test_strategy_backtest import SYMBOL, _input, _plan
from test_strategy_margin import _allocator
from test_strategy_priority_regressions import SECOND, SESSION, choose, make_strategy


class StrategyLimitsTests(unittest.TestCase):
    def test_zero_budget_existing_position_exits_even_when_unpriced(self):
        days, assets, _ = _input(["100.00"] * 2, [10] * 2)
        bar = assets[0].bars[1]
        for ranked in (True, False):
            plan = _plan(("Disabled",))
            plan["sleeves"][0]["budget_weight"] = "0"
            if ranked:
                _allocator(plan, "Disabled", short=False)
            evaluator = BundleSignalEvaluator(
                plan, indicator_evaluator=lambda bars, component, parameters: Decimal(1)
            )
            for marked in (True, False):
                with self.subTest(ranked=ranked, marked=marked):
                    session = BundleSession(
                        days[1],
                        bar.ts_event - 1,
                        bar.ts_event,
                        {SYMBOL: bar} if marked else {},
                        frozenset([SYMBOL]),
                        Decimal(0),
                        {
                            "Disabled": SleeveState(
                                {SYMBOL: 1}, {SYMBOL: 0}, frozenset()
                            )
                        },
                        {},
                        True,
                    )
                    signal = evaluator.evaluate(session)
                    self.assertEqual(signal.targets, {(SYMBOL, "Disabled"): 0})
                    self.assertEqual(
                        signal.reasons, {(SYMBOL, "Disabled"): "sleeve_gross_limit"}
                    )

    def test_volume_clipped_sale_preserves_final_buyer_cash_shortfall(self):
        strategy, closes = make_strategy(
            _plan(("Rotate",)),
            {SYMBOL: "100.00", SECOND: "100.00"},
            {"Rotate": "0.00"},
            {("Rotate", SYMBOL): 10},
        )
        strategy.settings = replace(
            strategy.settings, enforce_volume=True, fill_timing="next_close"
        )
        strategy.inputs.bars[SESSION][SYMBOL].volume = Quantity.from_int(3)
        strategy.inputs.bars[SESSION][SECOND].volume = Quantity.from_int(8)
        sell, buy = (SYMBOL, "Rotate"), (SECOND, "Rotate")
        fills, _, reasons = choose(strategy, closes, {sell: -10, buy: 10})
        self.assertEqual((fills[sell].quantity, fills[buy].quantity), (-3, 3))
        self.assertEqual(reasons, {sell: "insufficient_volume", buy: "sleeve_cash"})
        self.assertEqual(strategy.review_cash_shortfalls, {buy: Decimal(100)})
        self.assertEqual(
            [
                (row.instrument, row.volume_limit, row.filled_quantity)
                for row in strategy.volume_audit
            ],
            [(SYMBOL, 3, 3), (SECOND, 8, 3)],
        )
