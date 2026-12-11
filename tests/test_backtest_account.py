"""Synthetic margin rules and exact USD carrying cost boundaries."""

from decimal import Decimal
import unittest

from fertile_finance.data_layer.research_catalog import ResearchError
from fertile_finance.domain.backtest_account import (
    MarginParameters,
    account_metadata,
    account_parameters,
    carry_costs,
    margin_status,
)


class BacktestAccountTests(unittest.TestCase):
    def setUp(self):
        self.parameters = {
            "initial_margin_rate": "0.5",
            "maintenance_margin_rate": "0.3",
            "financing_annual_rate": "0.05",
            "short_borrow_annual_rate": "0.1",
            "max_leverage": "1.5",
        }
        self.margin = MarginParameters(
            **{name: Decimal(value) for name, value in self.parameters.items()}
        )

    def test_each_missing_parameter_is_named_and_cash_does_not_accept_margin(self):
        for missing in self.parameters:
            with self.subTest(missing=missing):
                supplied = {
                    name: value
                    for name, value in self.parameters.items()
                    if name != missing
                }
                with self.assertRaisesRegex(ResearchError, missing) as failure:
                    account_parameters("margin", supplied)
                self.assertEqual(failure.exception.code, "missing_margin_parameters")
        self.assertEqual(account_parameters("margin", self.parameters), self.margin)
        self.assertEqual(
            account_metadata("cash", account_parameters("cash", None)),
            {"account_type": "cash"},
        )
        with self.assertRaisesRegex(ResearchError, "account_type='margin'"):
            account_parameters("cash", self.margin)

    def test_leverage_uses_gross_and_maintenance_uses_marked_equity(self):
        holdings = {"AAA": Decimal(6), "BBB": Decimal(-4)}
        prices = {"AAA": Decimal(10), "BBB": Decimal(10)}
        admission = margin_status(
            self.margin, Decimal(40), holdings, prices, initial=True
        )
        self.assertEqual(
            (admission.equity, admission.gross_exposure), (Decimal(60), Decimal(100))
        )
        self.assertEqual(admission.reason, "max_leverage_exceeded")
        self.assertTrue(
            margin_status(
                self.margin, Decimal(40), holdings, prices, initial=False
            ).satisfied
        )
        prices["BBB"] = Decimal(16)
        maintenance = margin_status(
            self.margin, Decimal(40), holdings, prices, initial=False
        )
        self.assertEqual(
            (maintenance.equity, maintenance.required_equity),
            (Decimal(36), Decimal("37.2")),
        )
        self.assertEqual(maintenance.reason, "insufficient_maintenance_margin")

    def test_financing_and_short_borrow_accrue_separately_over_calendar_days(self):
        holdings = {"AAA": Decimal(-2), "BBB": Decimal(1)}
        prices = {"AAA": Decimal("23"), "BBB": Decimal("100")}
        costs = carry_costs(
            self.margin, Decimal("-36.50"), holdings, prices, elapsed_days=3
        )
        self.assertEqual(costs.financing, Decimal("0.02"))
        self.assertEqual(costs.short_borrow, Decimal("0.04"))
        self.assertEqual(costs.total, Decimal("0.06"))

    def test_direct_decimal_margin_threshold_is_exact_beyond_context_precision(self):
        rate = Decimal("0.12345678901234567890123456789012345")
        margin = MarginParameters(rate, Decimal(0), Decimal(0), Decimal(0), Decimal(10))
        status = margin_status(
            margin,
            Decimal(10),
            {"AAA": 1},
            {"AAA": Decimal(10)},
            initial=True,
        )
        self.assertTrue(status.satisfied)
        self.assertEqual(
            status.required_equity, Decimal("1.23456789012345678901234567890123450")
        )


if __name__ == "__main__":
    unittest.main()
