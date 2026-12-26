"""Pure synthetic checks of linear PnL, execution grids and cross-venue exposure."""

from collections.abc import Callable
from dataclasses import fields, replace
from typing import Any
from decimal import Decimal as D, localcontext
import unittest

from fertile_finance.core.web3_types import (
    AccountSlotId,
    CryptoInstrumentSpec,
    Web3Environment,
    Web3RiskError,
    Web3VenueProduct,
)
from fertile_finance.domain.cross_account_group import (
    AccountSlotLedger,
    CrossAccountRiskProfile,
    StablecoinValuationPolicy,
    StrategyAccountGroup,
)


HL = Web3VenueProduct.HYPERLIQUID_PERP
BN = Web3VenueProduct.BINANCE_USDM
PERP = CryptoInstrumentSpec(
    "SYN",
    HL,
    "SYN",
    "USDC",
    "USDC",
    D("0.01"),
    D("0.1"),
    D("0.2"),
    D(5),
    D("-0.0001"),
    D("0.001"),
    D(3),
    D("0.05"),
)
OTHER = replace(PERP, venue_product=BN, quote_asset="USDT", settlement_currency="USDT")
LIMITS = CrossAccountRiskProfile(D(200), 50, D(300), D(1000), D(500), 10, D(200))
SIM = Web3Environment.SIMULATE


class Web3DomainTests(unittest.TestCase):
    def test_aliases_and_products(self):
        for alias in (
            "wallet-a",
            "test0xabc",
            "alias" + "1" * 6,
            "a" * 33,
            "Upper",
            "",
        ):
            with self.subTest(alias=alias), self.assertRaises(Web3RiskError):
                AccountSlotId(alias)
        for env in Web3Environment:
            s = AccountSlotLedger("a" * 32, PERP, env, D(10))
            self.assertEqual(s.slot_id, "a" * 32)
            self.assertEqual(s.environment, env)
            self.assertFalse(s.entity.execution_enabled)
        self.assertEqual(len({p.market_key for p in Web3VenueProduct}), 4)

    def test_grids_multiplier_and_minimum(self):
        self.assertEqual(PERP.normalize_price(D("12345.6"), "buy"), D(12345))
        self.assertEqual(PERP.normalize_price(D("12345.6"), "sell"), D(12346))
        self.assertEqual(OTHER.normalize_price(D("12345.6"), "sell"), D("12345.6"))
        spec = replace(PERP, contract_multiplier=D("0.1"))
        spec.validate_price_and_qty(D(100), D("0.5"))
        for px, qty in (
            ("100", "0.4"),
            ("100", "0.51"),
            ("100.001", "1"),
            ("12345.6", "1"),
            ("1000", "0.1"),
        ):
            with self.subTest(px=px, qty=qty), self.assertRaises(Web3RiskError):
                spec.validate_price_and_qty(D(px), D(qty))

    def test_all_numeric_boundaries_reject_float_and_bool(self):
        slot = AccountSlotLedger("hype", PERP, SIM, D(100))
        group = StrategyAccountGroup("desk", "market_making", [slot], LIMITS)
        for bad in (False, 1.0):
            for source in (PERP, LIMITS):
                for field in fields(source):
                    if type(getattr(source, field.name)) in (D, int):
                        with (
                            self.subTest(field=field.name, value=bad),
                            self.assertRaises(TypeError),
                        ):
                            replace(source, **{field.name: bad})
            invalid_calls: list[tuple[Callable[..., object], tuple, dict]] = [
                (AccountSlotLedger, ("hype", PERP, SIM, bad), {}),
                (AccountSlotLedger, ("hype", PERP, SIM, D(100), bad), {}),
                (PERP.normalize_price, (bad, "buy"), {}),
                (PERP.validate_price_and_qty, (bad, D(1)), {}),
                (PERP.validate_price_and_qty, (D(100), bad), {}),
                (slot.record_fill, ("buy", bad, D(100)), {}),
                (slot.record_fill, ("buy", D(1), bad), {}),
                (slot.record_fill, ("buy", D(1), D(100)), {"fee": bad}),
                (slot.record_fill, ("buy", D(1), D(100)), {"at_ms": bad}),
                (slot.update_mark, (bad,), {}),
                (StablecoinValuationPolicy, (bad,), {}),
                (StablecoinValuationPolicy, (D(1), bad), {}),
                (group.valuation.update, ("USDC", D(1), bad), {}),
                (group.valuation.update, ("USDC", bad, 1), {}),
                (group.equity_usd, (bad,), {}),
                (group.net_base_delta, ({"hype": bad},), {}),
                (group.validate_exposure, (1,), {"unhedged_since_ns": bad}),
                (group.unhedged_notional_usd, (1,), {"prices": {"hype": bad}}),
            ]
            for function, args, kwargs in invalid_calls:
                with (
                    self.subTest(api=function, value=bad),
                    self.assertRaises(TypeError),
                ):
                    function(*args, **kwargs)
            for field in ("at_ms", "position_qty", "mark_price", "funding_rate"):
                params: dict[str, Any] = dict(
                    at_ms=1, position_qty=D(0), mark_price=D(100), funding_rate=D(1)
                )
                params[field] = bad
                with self.subTest(field=field), self.assertRaises(TypeError):
                    slot.record_funding_settlement("f", symbol="SYN", **params)
        self.assertEqual(slot.position_qty, D(0))
        self.assertFalse(slot.funding_settlements)

    def test_spot_cash_partial_fill_and_fifo_cost(self):
        with self.assertRaises(Web3RiskError):
            replace(OTHER, venue_product=Web3VenueProduct.BINANCE_SPOT)
        spec = replace(
            OTHER,
            venue_product=Web3VenueProduct.BINANCE_SPOT,
            max_leverage=D(1),
            maintenance_margin_rate=D(0),
        )
        s = AccountSlotLedger("spot", spec, SIM, D(100))
        with self.assertRaisesRegex(Web3RiskError, "insufficient_cash"):
            s.record_fill("buy", D(1), D(100))
        with self.assertRaisesRegex(Web3RiskError, "spot_short_forbidden"):
            s.record_fill("sell", D(1), D(100))
        s.record_fill("buy", D("0.1"), D(10), maker=True)
        s.record_fill("buy", D("0.5"), D(20), fee=D(0))
        self.assertEqual(s.cash, D("89.0001"))
        s.update_mark(D(25))
        s.record_fill("sell", D("0.2"), D(30))
        self.assertEqual(s.mark_price, D(25))
        self.assertEqual(s.realized_pnl, D(3))
        self.assertEqual(s.cash, D("94.9941"))
        self.assertEqual(s.available_margin, s.cash)
        self.assertEqual(s.slot_equity, D("104.9941"))
        with self.assertRaisesRegex(Web3RiskError, "invalid_funding_instrument"):
            s.record_funding_settlement("fund", 1, "SYN", s.position_qty, D(25), D(0))

    def test_perpetual_short_funding_cash_and_reversal(self):
        s = AccountSlotLedger("perp", PERP, SIM, D(100), D(3))
        s.record_fill("sell", D(3), D(100), maker=True)
        self.assertEqual(s.maker_rebates_earned, D("0.03"))
        self.assertEqual(s.used_initial_margin, D(100))
        self.assertEqual(s.cash, D("100.03"))
        self.assertEqual(s.maintenance_margin_required, D(15))
        self.assertEqual(s.available_margin, D("0.03"))
        for key, rate, cash in [("a", D(".001"), D(".3")), ("b", D("-.002"), D("-.6"))]:
            args = (key, 1, "SYN", s.position_qty, D(100), rate)
            self.assertEqual(s.record_funding_settlement(*args), cash)
            self.assertEqual(s.record_funding_settlement(*args), D(0))
        self.assertEqual(s.funding_pnl, D("-0.3"))
        self.assertEqual(s.available_margin, D("-0.27"))
        with self.assertRaisesRegex(Web3RiskError, "funding_settlement_conflict"):
            s.record_funding_settlement("b", 1, "SYN", D(-3), D(110), D("-.002"))
        s.record_fill("buy", D(4), D(90))
        self.assertEqual(s.position_qty, D(1))
        self.assertEqual(s.realized_pnl, D(30))
        self.assertEqual(s.trading_fees_paid, D(".36"))
        self.assertEqual(
            s.record_funding_settlement("c", 2, "SYN", D(1), D(90), D(".01")), D("-.9")
        )
        self.assertEqual(s.cash, D("128.47"))
        self.assertEqual(s.entity.verify_invariant(), D(100))

    def test_digest_and_thresholds(self):
        self.assertEqual(
            LIMITS.digest, replace(LIMITS, max_drawdown_bps=D("200.00")).digest
        )
        self.assertNotEqual(LIMITS.digest, replace(LIMITS, version=2).digest)
        with self.assertRaisesRegex(Web3RiskError, "invalid_margin_thresholds"):
            replace(LIMITS, margin_derisk_ratio_bps=D(1000))

    def test_cross_currency_reservations_age_limits_and_depeg(self):
        a = AccountSlotLedger("hype", PERP, SIM, D(100))
        b = AccountSlotLedger("bn", OTHER, SIM, D(100))
        values = StablecoinValuationPolicy(D(50), 100)
        g = StrategyAccountGroup("desk", "spread_arb", [a, b], LIMITS, values)
        a.record_fill("buy", D(1), D(100), fee=D(0))
        b.record_fill("sell", D(1), D(100), fee=D(0))
        values.update("USDC", D("1.005"), 1)
        self.assertEqual(g.equity_usd(1), D("200.5"))
        self.assertEqual(g.net_base_delta(), {"SYN": D(0)})
        self.assertEqual(g.unhedged_notional_usd(1), D(0))
        g.validate_exposure(1, steady=True)
        r = {"bn": D(-1)}
        self.assertEqual(g.unhedged_notional_usd(1, r), D("100.5"))
        g.validate_exposure(51, r, unhedged_since_ns=1)
        with self.assertRaisesRegex(Web3RiskError, "max_unhedged_duration_exceeded"):
            g.validate_exposure(52, r, unhedged_since_ns=1)
        with self.assertRaisesRegex(Web3RiskError, "max_unhedged_notional_exceeded"):
            g.validate_exposure(1, {"bn": D(2)}, unhedged_since_ns=1)
        with self.assertRaisesRegex(Web3RiskError, "nonzero_steady_delta"):
            g.validate_exposure(1, r, steady=True)
        with self.assertRaisesRegex(Web3RiskError, "stale_fx_quote"):
            g.validate_exposure(102)
        values.update("USDC", D("0.98"), 102)
        with self.assertRaisesRegex(Web3RiskError, "stablecoin_depeg_breach"):
            g.validate_exposure(102)

    def test_single_side_distress_equal_base_reduction_with_contract_multiplier(self):
        a = AccountSlotLedger(
            "hype", replace(PERP, step_size=D("0.3")), SIM, D(100), D(3)
        )
        b = AccountSlotLedger(
            "bn",
            replace(OTHER, contract_multiplier=D("0.1"), step_size=D(2)),
            SIM,
            D(100),
            D(3),
        )
        g = StrategyAccountGroup("desk", "funding_arb", [a, b], LIMITS)
        a.record_fill("buy", D(3), D(100), fee=D(0))
        b.record_fill("sell", D(30), D(100), fee=D(0))
        self.assertEqual(b.effective_leverage, D(3))
        self.assertFalse(g.reduce_only_warning)
        for slot in (a, b):
            slot.update_mark(D(116))
        self.assertTrue(g.reduce_only_warning)
        self.assertEqual(g.derisk_intents(), ())
        for slot in (a, b):
            slot.update_mark(D(122))
        self.assertEqual(g.net_base_delta(), {"SYN": D(0)})
        with localcontext() as low_precision:
            low_precision.prec = 3
            (intent,) = g.derisk_intents()
        self.assertEqual((intent.long_slot_id, intent.short_slot_id), ("hype", "bn"))
        self.assertEqual(intent.reduce_base_qty, D("1.2"))
        a.record_fill("sell", D("1.2"), D(122))
        b.record_fill("buy", D(12), D(122))
        self.assertFalse(g.reduce_only_warning)
        self.assertEqual(g.net_base_delta(), {"SYN": D(0)})
        self.assertEqual(g.equity_usd(1), D("199.7072"))
