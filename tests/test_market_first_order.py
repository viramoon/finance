"""Exercise the real coordinator/ledger with isolated broker doubles."""

import unittest
from decimal import Decimal

import test_subaccount_regressions as harness
from fertile_finance.domain.subaccount_ledger import (
    TargetConversionError,
    convert_research_weights_to_targets,
)
from fertile_finance.runtime.subaccount_risk import PreOrderRequest


class FirstOrder(harness.AccountCase):
    def test_unbound_derivative_or_index_never_reaches_adapter(self):
        for symbol, px in [
            ("ES-20270319", "6000"),
            ("NQ-20270319", "20000"),
            ("SPX", "6000"),
            ("SPXW270319C06000000", "5"),
            ("XYZ-20270319", "1"),
            ("ES-20270319.XNYS", "1"),
        ]:
            for overrides in ({}, {"multiplier": 1}, {"multiplier": 50}):
                with self.subTest(symbol=symbol, values=overrides):
                    outcome = self.send(1, symbol, px, **overrides)
                    self.assertFalse(outcome.parent_orders)
                    self.assertEqual(
                        outcome.outcomes[0].reason, "unverified_instrument"
                    )
        self.assertFalse(self.broker.submitted_orders)
        self.assertEqual(self.row("order_reservations", "count(*)"), (0,))
        self.restart()
        decision = self.engine.evaluate_and_reserve(
            PreOrderRequest(
                "attempt",
                harness.AID,
                "sub_a",
                "ES-20270319",
                "buy",
                1,
                6000,
                self.now,
                self.now,
                self.now,
            )
        )
        self.assertFalse(decision.allowed)
        self.assertEqual(decision.reason, "unverified_instrument")
        self.assertEqual(
            self.engine.inspect_scope_state(harness.AID).reserved_cash, Decimal(0)
        )

    def test_unknown_external_execution_survives_without_stock_debit(self):
        from fertile_finance.runtime.subaccount_coordinator import BrokerFillFact

        before = self.row("virtual_sub_accounts", "available_cash")
        fact = BrokerFillFact(
            "external-leg",
            "ES-20270319",
            "buy",
            1,
            6000,
            self.now // 10**6,
            broker_fee=2,
            tracking_id="lost-order",
        )
        self.assertEqual(self.settle(fact).attribution_source, "external_unassigned")
        self.restart()
        self.assertTrue(self.settle(fact).duplicate_ignored)
        self.assertEqual(
            self.row(
                "coordinated_fill_receipts", "count(*),filled_quantity,fill_price"
            ),
            (1, 1, "6000"),
        )
        self.assertEqual(self.row("entity_accounts", "reconciliation_clean"), (0,))
        self.assertEqual(self.row("virtual_sub_accounts", "available_cash"), before)
        self.assertEqual(self.row("symbol_quarantine_fences", "active"), (1,))

    def test_weights_need_verified_identity_even_with_explicit_multiplier(self):
        for symbol, price in (("ES-20270319", 6000), ("NQ-20270319", 20000)):
            for multipliers in (None, {}, {symbol: 1}, {symbol: 50}):
                with self.subTest(symbol=symbol, multipliers=multipliers):
                    with self.assertRaises(TargetConversionError):
                        convert_research_weights_to_targets(
                            {symbol: 1},
                            allocatable_capital=600000,
                            reference_prices={symbol: price},
                            multipliers=multipliers,
                        )


if __name__ == "__main__":
    unittest.main()
