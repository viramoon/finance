"""Budget, volume and cash limits applied to synthetic position snapshots."""

from dataclasses import replace
from decimal import Decimal
import unittest

from nautilus_trader.model.objects import Quantity

from fertile_finance.domain.backtest_account import account_parameters
from fertile_finance.domain.strategy_signals import (
    BundleSession,
    BundleSignalEvaluator,
    SleeveState,
)
from test_strategy_backtest import SYMBOL, _input, _plan
from test_strategy_margin import _allocator, _constant_factor, _margin_plan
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

    def test_own_cash_limit_does_not_shrink_other_margin_claims(self):
        for balances, leverage, expected in (
            ({"Cash": "400", "Margin": "400", "Last": "200"}, "1.1", (40, 60, 10)),
            ({"Cash": "500", "Margin": "500"}, "2", (50, 75)),
        ):
            plan = _margin_plan(*balances, max_leverage=leverage)
            spec = plan["bundle"]["spec"]
            spec["modules"]["cash"] = {
                "use": "risk.long_only_cash@1.0.0",
                "params": {"allow_borrow": False, "max_gross_weight": "1"},
            }
            spec["recipes"]["Cash"]["risk"] = ["cash"]
            for row in plan["sleeves"]:
                recipe = row["recipe"]
                row["budget_weight"] = str(Decimal(balances[recipe]) / 1000)
                row["priority"] = 2 if recipe == "Last" else 1
            strategy, closes = make_strategy(plan, {SYMBOL: "10.00"}, balances, {})
            strategy.margin = account_parameters("margin", spec["portfolio"]["margin"])
            claims = {
                (SYMBOL, name): int(amount) * 3 // 20
                for name, amount in balances.items()
            }
            fills, orders, reasons = choose(strategy, closes, claims)
            self.assertEqual(tuple(fills[key].quantity for key in claims), expected)
            self.assertEqual(orders[SYMBOL].quantity, sum(expected))
            self.assertEqual(
                fills[SYMBOL, "Cash"].cash_delta, -Decimal(balances["Cash"])
            )
            self.assertNotIn((SYMBOL, "Margin"), reasons)
            self.assertEqual(reasons[SYMBOL, "Cash"], "sleeve_cash")
            if "Last" in balances:
                self.assertEqual(reasons[SYMBOL, "Last"], "max_leverage_exceeded")

    def test_volume_reallocates_buy_capacity_after_seller_loses_proceeds(self):
        for priority in (1, 2):
            plan = _plan(("A", "B"))
            plan["sleeves"][0]["priority"] = 1
            plan["sleeves"][1]["priority"] = priority
            strategy, closes = make_strategy(
                plan,
                {SYMBOL: "10.00", SECOND: "10.00"},
                {"A": "0.00", "B": "50.00"},
                {("A", SYMBOL): 5},
            )
            strategy.settings = replace(
                strategy.settings, enforce_volume=True, fill_timing="next_close"
            )
            strategy.inputs.bars[SESSION][SYMBOL].volume = Quantity.from_int(1)
            strategy.inputs.bars[SESSION][SECOND].volume = Quantity.from_int(5)
            sale, first, second = (SYMBOL, "A"), (SECOND, "A"), (SECOND, "B")
            fills, orders, reasons = choose(
                strategy, closes, {sale: -5, first: 5, second: 4}
            )
            self.assertEqual(
                {key: fill.quantity for key, fill in fills.items()},
                {sale: -1, first: 1, second: 4},
            )
            self.assertEqual(orders[SECOND].quantity, 5)
            self.assertNotIn(second, reasons)
            audit = next(
                row for row in strategy.volume_audit if row.instrument == SECOND
            )
            self.assertEqual(
                (audit.requested_quantity, audit.filled_quantity, audit.volume_limit),
                (9, 5, 5),
            )

    def test_entry_budget_counts_retained_shares_after_exit_and_pending_sale(self):
        days, assets, _ = _input(["10.00"] * 2, [10] * 2)
        bar = assets[0].bars[1]
        for exit_due, removed, pending, expected in (
            (False, True, 0, 100),
            (True, True, 0, 100),
            (False, False, 40, 40),
            (False, False, 100, 100),
        ):
            evaluator = BundleSignalEvaluator(
                _plan(("Only",)), indicator_evaluator=_constant_factor
            )
            session = BundleSession(
                days[1],
                bar.ts_event - 1,
                bar.ts_event,
                {SYMBOL: bar, SECOND: bar},
                frozenset([SECOND] if removed else [SYMBOL, SECOND]),
                Decimal(0),
                {
                    "Only": SleeveState(
                        {SYMBOL: 100}, {SYMBOL: int(exit_due)}, frozenset()
                    )
                },
                {(SYMBOL, "Only"): -pending} if pending else {},
                True,
            )
            signal = evaluator.evaluate(session)
            targets = {(SYMBOL, "Only"): 100 - expected, (SECOND, "Only"): expected}
            self.assertEqual(signal.targets, targets)
            self.assertEqual(evaluator.cash_targets(session, signal), targets)
            if removed:
                self.assertEqual(signal.reasons[SYMBOL, "Only"], "universe_exit")
            unmarked = replace(session, bars={SECOND: bar})
            missing = evaluator.evaluate(unmarked)
            self.assertIsNone(missing.equity)
            self.assertNotIn((SECOND, "Only"), missing.targets)

    def test_reentry_filter_precedes_tied_rank_and_equal_weight_denominator(self):
        days, assets, _ = _input(["10.00"] * 2, [10] * 2)
        bar = assets[0].bars[1]
        for short in (False, True):
            for reentry in (False, True):
                for count in (1, 2):
                    plan = _margin_plan("Only") if short else _plan(("Only",))
                    _allocator(plan, "Only", short=short)
                    spec = plan["bundle"]["spec"]
                    spec["modules"]["Only"]["params"]["top_n"] = count
                    spec["policy"]["same_session_reentry"] = reentry
                    evaluator = BundleSignalEvaluator(
                        plan,
                        indicator_evaluator=_constant_factor,
                        allow_margin=True,
                        capture_observations=True,
                    )
                    held = -150 if short else 100
                    session = BundleSession(
                        days[1],
                        bar.ts_event - 1,
                        bar.ts_event,
                        {SYMBOL: bar, SECOND: bar},
                        frozenset([SYMBOL, SECOND]),
                        Decimal(1000 - held * 10),
                        {
                            "Only": SleeveState(
                                {SECOND: held}, {SECOND: 1}, frozenset([SYMBOL])
                            )
                        },
                        {},
                        True,
                    )
                    signal = evaluator.evaluate(session)
                    second = (held // 2 if count == 2 else 0) if reentry else held
                    self.assertEqual(
                        signal.targets,
                        {(SYMBOL, "Only"): held - second, (SECOND, "Only"): second},
                    )
                    self.assertEqual(
                        evaluator.factor_ranks[SECOND, "Only"], 2 if reentry else 1
                    )
                    self.assertEqual(
                        (SYMBOL, "Only") in evaluator.factor_ranks, reentry
                    )
                    self.assertEqual(
                        evaluator.filter_counts["held_or_no_reentry"], int(not reentry)
                    )
