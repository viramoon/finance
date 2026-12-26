"""Synthetic, network-free checks for price grids, depth limits and IOC bounds."""

from dataclasses import replace
from decimal import Decimal as D, localcontext
from typing import Any
import unittest

from fertile_finance.core.web3_types import Web3RiskError
from fertile_finance.domain.arbitrage_state import (
    CancelQuoteAction,
    CancelReplaceQuoteAction,
    InventorySkewOutput,
    KeepQuoteAction,
    ModifyQuoteAction,
    PlaceQuoteAction,
    Quote,
    QuoteKey,
    diff_quotes,
    net_edge_bps,
    protective_price,
    protective_quote,
    safe_maker_qty,
)
from test_web3_cross_account_group_and_gate import BN, HL, slot


class LadderTests(unittest.TestCase):
    def setUp(self):
        self.spec = slot("maker", HL).spec

    def test_inventory_skew_applies_before_hyperliquid_price_and_size_grids(self):
        skew = InventorySkewOutput(D("-1"), D("-1"), D(".5"), D("1.2"))
        with localcontext(prec=3):
            actions = diff_quotes(
                self.spec,
                (
                    Quote("buy", D("12345.67"), D("1.99")),
                    Quote("sell", D("12346.11"), D("1.01")),
                ),
                {},
                skew=skew,
            )
        self.assertEqual(
            actions,
            (
                PlaceQuoteAction(("buy", 0), Quote("buy", D(12344), D(".99"))),
                PlaceQuoteAction(("sell", 0), Quote("sell", D(12346), D("1.21"))),
            ),
        )

    def test_exact_thresholds_and_no_churn_when_unchanged(self):
        old = Quote("buy", D(100), D(2))
        key = ("buy", 0)
        working: dict[QuoteKey, Quote] = {key: old}

        def diff(price, qty, *, can_modify=False):
            return diff_quotes(
                self.spec,
                [Quote("buy", D(price), D(qty))],
                working,
                min_reprice_ticks=2,
                min_resize_ratio=D(".1"),
                can_modify=can_modify,
            )

        self.assertEqual(diff("100.019", "1.81"), (KeepQuoteAction(key, old),))
        self.assertEqual(
            diff("100.02", 2),
            (CancelReplaceQuoteAction(key, Quote("buy", D("100.02"), D(2))),),
        )
        self.assertEqual(
            diff(100, "1.8", can_modify=True),
            (ModifyQuoteAction(key, Quote("buy", D(100), D("1.8"))),),
        )
        self.assertEqual(
            diff_quotes(self.spec, [old], working), (KeepQuoteAction(key, old),)
        )

    def test_zero_skew_and_dust_pull_old_levels_without_renumbering(self):
        bid = Quote("buy", D(99), D(1))
        ask = Quote("sell", D(101), D(1))
        working = {("buy", 0): bid, ("buy", 1): bid, ("buy", 2): bid, ("sell", 0): ask}
        targets = (replace(bid, qty=D(".019")), ask, replace(bid, qty=D(".009")), bid)
        self.assertEqual(
            diff_quotes(
                self.spec,
                targets,
                working,
                skew=InventorySkewOutput(ask_qty_ratio=D(0)),
            ),
            (
                CancelQuoteAction(("buy", 0)),
                CancelQuoteAction(("buy", 1)),
                CancelQuoteAction(("sell", 0)),
                KeepQuoteAction(("buy", 2), bid),
            ),
        )
        self.assertEqual(
            diff_quotes(self.spec, [], {("buy", 0): bid}),
            (CancelQuoteAction(("buy", 0)),),
        )

    def test_crossed_target_and_cross_created_by_retention_are_rejected(self):
        bid = Quote("buy", D(100), D(1))
        ask = Quote("sell", D(100), D(1))
        with self.assertRaisesRegex(Web3RiskError, "crossed_quotes"):
            diff_quotes(self.spec, (bid, ask), {})
        with self.assertRaisesRegex(Web3RiskError, "crossed_quotes"):
            diff_quotes(
                self.spec,
                (replace(bid, price=D("99.99")), ask),
                {("buy", 0): bid, ("sell", 0): replace(ask, price=D(101))},
                min_reprice_ticks=2,
            )


class DepthAndProtectionTests(unittest.TestCase):
    def setUp(self):
        self.maker = replace(
            slot("maker", HL).spec, step_size=D(".02"), contract_multiplier=D(3)
        )
        self.hedge = replace(
            slot("hedge", BN).spec, step_size=D(".05"), contract_multiplier=D(2)
        )

    def clip(self, **overrides):
        args: dict[str, Any] = dict(
            maker_spec=self.maker,
            hedge_spec=self.hedge,
            requested_qty=D(2),
            maker_price=D(99),
            hedge_side="sell",
            levels=((D(100), D("1.3")), (D("99.90"), D("1.25")), (D("99.89"), D(10))),
            max_slippage_bps=D(10),
            depth_haircut_ratio=D(".5"),
            max_levels=3,
        )
        return safe_maker_qty(**(args | overrides))

    def test_touch_band_depth_haircut_then_common_base_lot(self):
        # Common base lot of .06 and .10 is .30. At the 10 bps inclusive
        # boundary 2.55 base are eligible, yielding 2.40 base or .80 maker.
        with localcontext(prec=2):
            self.assertEqual(self.clip(), D(".80"))
            self.assertEqual(self.clip(max_levels=1), D(".40"))
            self.assertEqual(self.clip(requested_qty=D(".59")), D(".50"))
            self.assertEqual(
                self.clip(
                    hedge_side="buy",
                    levels=(
                        (D(100), D("1.3")),
                        (D("100.1"), D("1.25")),
                        (D("100.11"), D(10)),
                    ),
                ),
                D(".80"),
            )

    def test_both_venue_minima_and_insufficient_depth(self):
        self.assertEqual(self.clip(levels=()), D(0))
        self.assertEqual(self.clip(levels=((D(100), D(".29")),)), D(0))
        self.assertEqual(self.clip(depth_haircut_ratio=D(0)), D(0))
        self.assertEqual(
            self.clip(hedge_spec=replace(self.hedge, min_qty=D("1.21"))), D(0)
        )
        self.assertEqual(
            self.clip(hedge_spec=replace(self.hedge, min_notional=D(240))), D(0)
        )
        self.assertEqual(
            self.clip(maker_spec=replace(self.maker, min_qty=D(".81"))), D(0)
        )
        self.assertEqual(
            self.clip(maker_spec=replace(self.maker, min_notional=D(238))), D(0)
        )

    def test_invalid_depth_configuration_and_book_cannot_inflate_size(self):
        for overrides in (
            {"hedge_side": "unknown"},
            {"depth_haircut_ratio": D("1.01")},
            {"max_slippage_bps": D(10_000)},
            {"hedge_spec": replace(self.hedge, base_asset="OTHER")},
            {"levels": ((D(100), D(1)), (D(100), D(1)))},
            {"levels": ((D(100), D(1)), (D(101), D(1)))},
        ):
            with self.subTest(overrides=overrides), self.assertRaises(Web3RiskError):
                self.clip(**overrides)

    def test_signed_residual_changes_side_and_venue_changes_contracts(self):
        with localcontext(prec=3):
            self.assertEqual(
                protective_quote(self.hedge, D(100), D(".6"), D("3.9")),
                Quote("sell", D("99.97"), D(".30")),
            )
            self.assertEqual(
                protective_quote(self.maker, D(100), D("-.6"), D("3.9")),
                Quote("buy", D("100.03"), D(".20")),
            )
        with self.assertRaisesRegex(Web3RiskError, "unhedgeable_residual"):
            protective_quote(self.hedge, D(100), D(".06"), D(0))
        with self.assertRaisesRegex(Web3RiskError, "min_notional"):
            protective_quote(self.hedge, D(1), D(".1"), D(0))

    def test_protective_prices_round_inside_budget_even_at_precision_boundary(self):
        self.assertEqual(
            protective_price(self.maker, "buy", D("12345"), D(1)), D(12346)
        )
        self.assertEqual(
            protective_price(self.maker, "sell", D("12345"), D(1)), D(12344)
        )
        spec = replace(self.hedge, tick_size=D("1e-32"))
        price = D("1.00000000000000000000000000000001")
        for side in ("buy", "sell"):
            self.assertEqual(protective_price(spec, side, price, D("1e-32")), price)

    def test_fx_rebate_dual_fees_slippage_and_signed_funding(self):
        with localcontext(prec=3):
            # $99.90 paid including rebate, $100.899 received after fees.
            entry = net_edge_bps(
                self.maker,
                self.hedge,
                D(100),
                D(100),
                buy_maker=True,
                sell_maker=False,
                buy_fx=D(1),
                sell_fx=D("1.01"),
                slippage_bps=D(2),
                funding_bps=D("3.5"),
            )
            exit_edge = net_edge_bps(
                self.hedge,
                self.maker,
                D(100),
                D(100),
                buy_maker=False,
                sell_maker=False,
                buy_fx=D(1),
                sell_fx=D(1),
                slippage_bps=D(1),
                funding_bps=D(-2),
            )
        self.assertEqual(entry, D("101.4"))
        self.assertEqual(exit_edge, D(-23))

    def test_no_inexact_or_boolean_trading_inputs(self):
        bad: Any
        for bad in (False, 1.0):
            with self.assertRaises(TypeError):
                Quote("buy", bad, D(1))
            with self.assertRaises(TypeError):
                InventorySkewOutput(bid_qty_ratio=bad)
            with self.assertRaises(TypeError):
                diff_quotes(self.maker, (), {}, min_reprice_ticks=bad)
            with self.assertRaises(TypeError):
                protective_price(self.hedge, "buy", D(100), bad)
            with self.assertRaises(TypeError):
                self.clip(levels=((D(100), bad),))
            with self.assertRaises(TypeError):
                net_edge_bps(
                    self.maker,
                    self.hedge,
                    D(100),
                    D(100),
                    buy_maker=True,
                    sell_maker=True,
                    buy_fx=bad,
                    sell_fx=D(1),
                    slippage_bps=D(0),
                )
