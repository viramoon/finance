"""Synthetic signed strategy allocations and bar-volume execution."""

from decimal import Decimal
import unittest

from fertile_finance.data_layer.research_catalog import ResearchError
from fertile_finance.domain.strategy_signals import BundleSignalEvaluator
from fertile_finance.runtime.strategy_backtest import run_config_strategy_backtest
from test_strategy_backtest import SYMBOL, _input, _plan


def _margin_plan(*names, **overrides):
    plan = _plan(names)
    spec = plan["bundle"]["spec"]
    spec["portfolio"].update(
        account_type="margin",
        margin={
            "initial_margin_rate": "0.5",
            "maintenance_margin_rate": "0.3",
            "financing_annual_rate": "0.365",
            "short_borrow_annual_rate": "0.365",
            "max_leverage": "2",
            **overrides,
        },
        max_gross_weight="1.5",
        max_weight_per_asset="2",
    )
    spec["modules"]["size"]["params"]["max_weight_per_asset"] = "2"
    return plan


def _allocator(plan, sleeve, *, short):
    spec = plan["bundle"]["spec"]
    spec["modules"][sleeve] = {
        "use": "allocator.bottom_n_short@1.0.0" if short else "allocator.top_n@1.0.0",
        "params": {"factor": sleeve, "top_n": 1},
    }
    spec["recipes"][sleeve] = {
        "type": "target_weights",
        "allocator": sleeve,
        "filters": ["volume"],
        "risk": [],
    }


def _constant_factor(bars, component, parameters):
    return Decimal(1)


def _run(plan, closes, volumes):
    dates, assets, universe = _input(closes, volumes)
    return run_config_strategy_backtest(
        plan=plan,
        assets=assets,
        universe=universe,
        start=dates[1],
        end=dates[-1],
        indicator_evaluator=_constant_factor,
    )


class StrategyMarginTests(unittest.TestCase):
    def test_margin_selection_requires_each_explicit_parameter(self):
        plan = _margin_plan("Long")
        del plan["bundle"]["spec"]["portfolio"]["margin"]["short_borrow_annual_rate"]
        with self.assertRaisesRegex(ResearchError, "short_borrow_annual_rate") as error:
            _run(plan, ["10.00"] * 3, [1000] * 3)
        self.assertEqual(error.exception.code, "missing_margin_parameters")

    def test_margin_debit_and_financing_post_to_account_ledger(self):
        result = _run(_margin_plan("Long"), ["10.00"] * 4, [1000] * 4)
        self.assertEqual(result.account["account_type"], "margin")
        self.assertEqual(result.cash, Decimal("-500.50"))
        self.assertEqual(result.positions, {SYMBOL: Decimal(150)})
        self.assertEqual(result.sleeves[0]["cash"], Decimal(-500))
        self.assertEqual(result.margin_carry[-1].costs.financing, Decimal("0.50"))
        self.assertEqual(list(result.equity.values())[-1], Decimal("999.50"))

    def test_short_borrow_charge_and_native_signed_positions(self):
        plan = _margin_plan("Short")
        _allocator(plan, "Short", short=True)
        with self.assertRaisesRegex(ResearchError, "require backtest execution"):
            BundleSignalEvaluator(plan, indicator_evaluator=_constant_factor)
        result = _run(plan, ["10.00"] * 4, [1000] * 4)
        self.assertEqual(result.positions, {SYMBOL: Decimal(-150)})
        self.assertEqual(result.sleeves[0]["positions"], result.positions)
        self.assertEqual(result.fills[0]["side"], "sell")
        self.assertEqual(result.cash, Decimal("2498.50"))
        self.assertEqual(result.margin_carry[-1].costs.short_borrow, Decimal("1.50"))

    def test_initial_margin_rejects_even_one_share_after_a_price_jump(self):
        result = _run(_margin_plan("Long"), ["10.00", "10.00", "3000.00"], [1000] * 3)
        self.assertEqual(result.fills, ())
        rejection = next(
            row for row in result.attribution if row["status"] == "rejected"
        )
        self.assertEqual(rejection["reason"], "insufficient_initial_margin")
        self.assertEqual(rejection["requested_quantity"], Decimal(150))
        self.assertEqual(rejection["accepted_quantity"], Decimal(0))

    def test_leverage_can_clip_to_a_whole_share_and_maintenance_can_fail(self):
        result = _run(
            _margin_plan("Long", max_leverage="1.2"), ["10.00"] * 3, [1000] * 3
        )
        self.assertEqual(result.positions, {SYMBOL: Decimal(120)})
        self.assertEqual(result.attribution[0]["reason"], "max_leverage_exceeded")
        self.assertEqual(result.attribution[0]["status"], "clipped")

        with self.assertRaises(ResearchError) as error:
            _run(_margin_plan("Long"), ["10.00"] * 3 + ["3.00"], [1000] * 4)
        self.assertEqual(error.exception.code, "margin_maintenance_breach")

    def test_cash_remains_legacy_unless_volume_is_requested(self):
        plan = _plan(("Long",))
        result = _run(plan, ["10.00"] * 3, [10] * 3)
        self.assertEqual(result.account, {"account_type": "cash"})
        self.assertEqual(result.cash, Decimal(0))
        self.assertEqual(result.positions, {SYMBOL: Decimal(100)})
        self.assertEqual(result.volume_audit, ())

        plan["bundle"]["spec"]["execution"]["enforce_volume"] = True
        for volume in (10, 0):
            with self.subTest(volume=volume):
                result = _run(plan, ["10.00"] * 3, [10, 10, volume])
                self.assertEqual(result.cash, Decimal(1000 - 10 * volume))
                audit = result.volume_audit[0]
                self.assertEqual(audit.requested_quantity, 100)
                self.assertEqual(audit.filled_quantity, volume)
                self.assertEqual(audit.unfilled_quantity, 100 - volume)
                self.assertEqual(audit.reason, "insufficient_volume")
                self.assertEqual(
                    result.attribution[0]["unfilled_quantity"], Decimal(100 - volume)
                )

    def test_virtual_longs_and_shorts_can_cross_without_external_volume(self):
        plan = _margin_plan("Buy", "Sell")
        _allocator(plan, "Buy", short=False)
        _allocator(plan, "Sell", short=True)
        result = _run(plan, ["10.00"] * 3, [1000, 1000, 0])
        self.assertEqual(result.fills, ())
        self.assertEqual(result.cash, Decimal(1000))
        self.assertEqual(result.positions, {})
        self.assertEqual(result.volume_audit, ())
        self.assertEqual(
            [row["accepted_quantity"] for row in result.attribution],
            [Decimal(75), Decimal(-75)],
        )
        self.assertEqual(
            [row["netted_quantity"] for row in result.attribution],
            [Decimal(75), Decimal(75)],
        )

    def test_existing_short_can_be_covered_before_clipping_a_larger_buy(self):
        plan = _margin_plan(
            "Short",
            "Cover",
            maintenance_margin_rate="0.01",
            short_borrow_annual_rate="0",
        )
        _allocator(plan, "Short", short=True)
        _allocator(plan, "Cover", short=False)
        plan["bundle"]["spec"]["portfolio"].update(
            max_gross_weight="100", max_weight_per_asset="100"
        )
        dates, assets, universe = _input(
            ["20.00", "20.00", "20.00", "29.00"], [1000, 1000, 100, 1000]
        )

        def indicator(bars, component, parameters):
            signal_length = 2 if parameters["lookback_sessions"] == 1 else 3
            return Decimal(1) if len(bars) == signal_length else None

        result = run_config_strategy_backtest(
            plan=plan,
            assets=assets,
            universe=universe,
            start=dates[1],
            end=dates[-1],
            indicator_evaluator=indicator,
        )
        self.assertEqual(
            [(fill["side"], fill["quantity"]) for fill in result.fills],
            [("sell", Decimal(100)), ("buy", Decimal(106))],
        )
        self.assertEqual(result.positions, {SYMBOL: Decimal(6)})
        self.assertEqual(
            result.attribution[-1]["reason"], "insufficient_initial_margin"
        )
