from dataclasses import replace
from datetime import date
from decimal import Decimal
import unittest

from nautilus_trader.model.data import Bar
from nautilus_trader.model.objects import Price, Quantity

from fertile_finance.runtime.portfolio_backtest import (
    MarginParameters,
    PortfolioAsset,
    PortfolioConfig,
    TargetWeights,
    UniverseSnapshot,
    run_portfolio_backtest,
)
from fertile_finance.research_catalog import (
    ResearchError,
    bar_type,
    cash_equity,
    nyse,
    sessions,
)


A = "ALPHA.XNYS"
B = "BETA.XNYS"
MARGIN = MarginParameters(
    Decimal("0.5"), Decimal("0.25"), Decimal("0.365"), Decimal("0.365"), Decimal(2)
)


class PortfolioMarginTests(unittest.TestCase):
    def setUp(self):
        self.start, self.end = date(2025, 1, 2), date(2025, 1, 7)
        self.closes = sessions(self.start, self.end)
        self.days = tuple(self.closes)
        first_open = int(nyse().schedule.at[self.start.isoformat(), "open"].value)
        self.universe = (UniverseSnapshot(self.start, first_open, (A, B)),)
        self.config = PortfolioConfig(
            fill_timing="next_close",
            initial_cash=Decimal(1000),
            rebalance_every=100,
            account_type="margin",
            margin=MARGIN,
        )

    def asset(self, key, *, volumes=(100, 100, 100, 100), quotes=("100",) * 4):
        bars = []
        for ts, quote, volume in zip(
            self.closes.values(), quotes, volumes, strict=True
        ):
            if quote is not None:
                price = Price.from_str(f"{quote}.00")
                bars.append(
                    Bar(
                        bar_type(key),
                        price,
                        price,
                        price,
                        price,
                        Quantity.from_int(volume),
                        ts,
                        ts,
                    )
                )
        return PortfolioAsset(
            cash_equity(key), tuple(bars), raw_split_free_reviewed=True
        )

    def simulate(self, weights, *, config=None, assets=None, targets=None):
        return run_portfolio_backtest(
            assets=(self.asset(A), self.asset(B)) if assets is None else assets,
            universe=self.universe,
            start=self.start,
            end=self.end,
            config=self.config if config is None else config,
            targets=(TargetWeights(self.start, self.closes[self.start], weights),)
            if targets is None
            else targets,
        )

    def test_margin_requires_all_parameters_and_cash_rejects_signed_weights(self):
        with self.assertRaises(ResearchError) as missing:
            PortfolioConfig(
                account_type="margin", margin={"initial_margin_rate": Decimal("0.5")}
            )
        self.assertEqual(missing.exception.code, "missing_margin_parameters")
        for name in (
            "maintenance_margin_rate",
            "financing_annual_rate",
            "short_borrow_annual_rate",
            "max_leverage",
        ):
            self.assertIn(name, str(missing.exception))
        with self.assertRaises(ResearchError) as cash:
            self.simulate({A: Decimal("-0.20")}, config=PortfolioConfig())
        self.assertEqual(cash.exception.code, "invalid_weights")

    def test_signed_positions_and_calendar_carry_allow_borrowing_and_shorting(self):
        for timing in ("next_open", "next_close"):
            with self.subTest(timing=timing):
                report = self.simulate(
                    {A: Decimal("1.5"), B: Decimal("-0.29")},
                    config=replace(self.config, fill_timing=timing),
                )
                self.assertEqual(report.account["account_type"], "margin")
                self.assertEqual(
                    report.account["margin"]["financing_annual_rate"],
                    MARGIN.financing_annual_rate,
                )
                self.assertEqual(report.positions, {A: Decimal(15), B: Decimal(-2)})
                self.assertEqual(report.equity[self.days[1]], Decimal(1000))
                self.assertEqual(report.equity[self.days[2]], Decimal("998.50"))
                self.assertEqual(report.equity[self.end], Decimal("998.00"))
                self.assertEqual(report.cash, Decimal("-302.00"))
                friday, monday, tuesday = report.margin_carry
                self.assertEqual(
                    (
                        friday.costs.total,
                        monday.costs.financing,
                        monday.costs.short_borrow,
                        tuesday.costs.total,
                    ),
                    (Decimal(0), Decimal("0.90"), Decimal("0.60"), Decimal("0.50")),
                )

    def test_initial_margin_and_leverage_rejections_are_audited(self):
        result = self.simulate({A: Decimal("2.1")})
        self.assertEqual(result.fills, ())
        self.assertEqual(
            tuple(gap.kind for gap in result.gaps), ("insufficient_initial_margin",)
        )

        capped = replace(MARGIN, max_leverage=Decimal("1.25"))
        result = self.simulate(
            {A: Decimal("1.5")}, config=replace(self.config, margin=capped)
        )
        self.assertEqual(
            tuple(gap.kind for gap in result.gaps), ("max_leverage_exceeded",)
        )
        self.assertEqual(result.cash, Decimal(1000))

    def test_clipped_reversal_frees_margin_before_new_short_regardless_of_id(self):
        day, execution = self.days[1:3]
        config = replace(
            self.config,
            margin=replace(
                MARGIN, initial_margin_rate=Decimal(1), max_leverage=Decimal(1)
            ),
            rebalance_every=1,
            enforce_volume=True,
        )
        for held, new in ((B, A), (A, B)):
            for exits in (False, True):
                with self.subTest(held=held, exits=exits):
                    universe = self.universe
                    if exits:
                        opening = int(nyse().schedule.at[str(execution), "open"].value)
                        universe += (UniverseSnapshot(execution, opening, (new,)),)
                    result = run_portfolio_backtest(
                        assets=(
                            self.asset(held, volumes=(100, 100, 10, 100)),
                            self.asset(new),
                        ),
                        universe=universe,
                        config=config,
                        start=self.start,
                        end=execution,
                        targets=(
                            TargetWeights(
                                self.start, self.closes[self.start], {held: Decimal(1)}
                            ),
                            TargetWeights(
                                day,
                                self.closes[day],
                                dict.fromkeys((held, new), Decimal("-0.5")),
                            ),
                        ),
                    )
                    self.assertEqual(
                        [
                            (row.instrument_id, row.quantity)
                            for row in result.fills
                            if row.fill_date == execution
                        ],
                        [(held, Decimal(10)), (new, Decimal(5))],
                    )
                    self.assertEqual(result.positions, {new: Decimal(-5)})
                    self.assertEqual(result.cash, Decimal(1500))
                    if not exits:
                        (audit,) = result.volume_audit
                        self.assertEqual(
                            (audit.requested_quantity, audit.filled_quantity), (15, 10)
                        )

    def test_marked_maintenance_breach_and_missing_mark_fail_closed(self):
        for quote, reason in (
            ("58", "margin_maintenance_breach"),
            (None, "margin_mark_unavailable"),
        ):
            with self.subTest(quote=quote):
                with self.assertRaises(ResearchError) as failure:
                    self.simulate(
                        {A: Decimal("1.90")},
                        assets=(
                            self.asset(A, quotes=("100", "100", quote, "100")),
                            self.asset(B),
                        ),
                    )
                self.assertEqual(failure.exception.code, reason)

    def test_cover_and_reverse_reconcile_with_native_net_positions(self):
        targets = (
            TargetWeights(self.start, self.closes[self.start], {A: Decimal("0.2")}),
            TargetWeights(
                self.days[1], self.closes[self.days[1]], {A: Decimal("-0.2")}
            ),
            TargetWeights(self.days[2], self.closes[self.days[2]], {}),
        )
        report = self.simulate(
            {}, targets=targets, config=replace(self.config, rebalance_every=1)
        )
        self.assertEqual(
            [(fill.side, fill.quantity) for fill in report.fills],
            [("buy", Decimal(2)), ("sell", Decimal(4)), ("buy", Decimal(2))],
        )
        self.assertEqual(report.positions, {})
        self.assertEqual(report.cash, Decimal("999.80"))

    def test_multiple_covers_can_repair_a_maintenance_deficit(self):
        assets = tuple(
            self.asset(key, quotes=("100", "100", "190", "190")) for key in (A, B)
        )
        entry = TargetWeights(
            self.start,
            self.closes[self.start],
            {A: Decimal("-0.5"), B: Decimal("-0.5")},
        )
        margin = replace(MARGIN, short_borrow_annual_rate=Decimal(0))
        for timing in ("next_open", "next_close"):
            with self.subTest(timing=timing):
                config = replace(
                    self.config, rebalance_every=1, fill_timing=timing, margin=margin
                )
                exit_both = TargetWeights(self.days[1], self.closes[self.days[1]], {})
                result = self.simulate(
                    {}, config=config, assets=assets, targets=(entry, exit_both)
                )
                covers = [
                    fill for fill in result.fills if fill.fill_date == self.days[2]
                ]
                self.assertEqual(
                    [(fill.instrument_id, fill.side, fill.quantity) for fill in covers],
                    [(A, "buy", Decimal(5)), (B, "buy", Decimal(5))],
                )
                self.assertEqual(result.equity[self.days[2]], Decimal(100))
                self.assertEqual(result.positions, {})

                exit_one = TargetWeights(
                    self.days[1], self.closes[self.days[1]], {B: Decimal("-0.5")}
                )
                with self.assertRaises(ResearchError) as failed:
                    self.simulate(
                        {}, config=config, assets=assets, targets=(entry, exit_one)
                    )
                self.assertEqual(failed.exception.code, "margin_maintenance_breach")
                self.assertIn("237.50", str(failed.exception))

    def test_membership_exit_keeps_marking_and_only_reduces_the_inactive_holding(self):
        exit_day = self.days[2]
        exit_open = int(nyse().schedule.at[exit_day.isoformat(), "open"].value)
        result = run_portfolio_backtest(
            assets=(self.asset(A, volumes=(100, 100, 100, 3)), self.asset(B)),
            universe=(*self.universe, UniverseSnapshot(exit_day, exit_open, (B,))),
            config=replace(self.config, rebalance_every=1, enforce_volume=True),
            start=self.start,
            end=self.end,
            targets=(
                TargetWeights(self.start, self.closes[self.start], {A: Decimal("0.5")}),
                TargetWeights(
                    self.days[1], self.closes[self.days[1]], {A: Decimal("0.6")}
                ),
            ),
        )
        self.assertEqual(result.equity[exit_day], Decimal(1000))
        self.assertEqual(result.equity[self.end], Decimal(1000))
        self.assertEqual(
            [(fill.side, fill.quantity) for fill in result.fills],
            [("buy", Decimal(5)), ("sell", Decimal(3))],
        )
        self.assertEqual(result.positions, {A: Decimal(2)})
        self.assertIn(
            (exit_day, "execution_inactive"),
            [(gap.date, gap.kind) for gap in result.gaps],
        )
        (audit,) = result.volume_audit
        self.assertEqual(
            (audit.requested_quantity, audit.volume_limit, audit.filled_quantity),
            (5, 3, 3),
        )

    def test_zero_equity_remains_in_the_ledger_and_out_of_positive_nav_metrics(self):
        margin = replace(
            MARGIN, maintenance_margin_rate=Decimal(0), financing_annual_rate=Decimal(0)
        )
        result = self.simulate(
            {A: Decimal(2)},
            config=replace(self.config, margin=margin),
            assets=(
                self.asset(A, quotes=("100", "100", "50", "50")),
                self.asset(B),
            ),
        )
        self.assertEqual(result.equity[self.days[2]], Decimal(0))
        self.assertEqual(result.equity[self.end], Decimal(0))
        self.assertEqual(result.longest_sample["missing_sessions"], 2)
        self.assertIsNone(result.longest_sample["metrics"])

    def test_bar_volume_partially_fills_or_blocks_and_legacy_remains_unlimited(self):
        config = PortfolioConfig(
            fill_timing="next_close", initial_cash=Decimal(1000), rebalance_every=100
        )
        for volume in (3, 0):
            with self.subTest(volume=volume):
                assets = (self.asset(A, volumes=(100, volume, 100, 100)), self.asset(B))
                result = self.simulate(
                    {A: Decimal(1)},
                    assets=assets,
                    config=replace(config, enforce_volume=True),
                )
                (audit,) = result.volume_audit
                self.assertEqual(result.liquidity_model, "bar_volume")
                self.assertEqual(result.impact_model, "none")
                self.assertEqual(
                    (audit.session, audit.instrument, audit.reason),
                    (self.days[1], A, "insufficient_volume"),
                )
                self.assertEqual(
                    (
                        audit.requested_quantity,
                        audit.volume_limit,
                        audit.filled_quantity,
                        audit.unfilled_quantity,
                    ),
                    (10, volume, volume, 10 - volume),
                )
                self.assertEqual(
                    result.positions, {A: Decimal(volume)} if volume else {}
                )
        baseline = self.simulate(
            {A: Decimal(1)},
            assets=(self.asset(A, volumes=(100, 3, 100, 100)), self.asset(B)),
            config=config,
        )
        self.assertEqual(baseline.account, {"account_type": "cash"})
        self.assertEqual(baseline.liquidity_model, "unlimited")
        self.assertEqual(baseline.positions, {A: Decimal(10)})
        self.assertEqual(baseline.volume_audit, ())
        with self.assertRaisesRegex(ResearchError, "requires next_close"):
            PortfolioConfig(enforce_volume=True)

    def test_volume_audit_distinguishes_capacity_from_separate_margin_rejection(self):
        result = self.simulate(
            {A: Decimal(3)},
            config=replace(self.config, enforce_volume=True),
            assets=(
                self.asset(A, volumes=(100, 25, 100, 100)),
                self.asset(B),
            ),
        )
        (audit,) = result.volume_audit
        self.assertEqual(
            (audit.requested_quantity, audit.volume_limit, audit.filled_quantity),
            (30, 25, 0),
        )
        self.assertIn("insufficient_initial_margin", {gap.kind for gap in result.gaps})
