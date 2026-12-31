"""Offline synthetic unit and SQLite persistence tests for Issue D1.

Covers exact Decimal Entity -> Virtual Sub-Account ledger invariants,
float rejection, Tensor -> Target conversion guard, Parent-Child risk profile
dominance, concurrent pre-order aggregate parent cap interception, real-equity
(realized + mark-to-market) drawdown circuit breakers, durable 3-tier
stop_new_orders fences, and process restart keeping execution off.
"""

from contextlib import closing
from decimal import Decimal as D
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import threading
import time
import unittest

from fertile_finance.domain.subaccount_ledger import (
    AllocationFloorError,
    EntityLedger,
    LedgerError,
    OverAllocationError,
    TargetConversionError,
    convert_research_weights_to_targets,
)
from fertile_finance.runtime.subaccount_risk import (
    DominanceViolationError,
    PreOrderRequest,
    RiskError,
    RiskProfile,
    SubAccountRiskEngine,
)

AT_MS = 1_700_000_000_000
BASE_NS = 1_700_000_000_000_000_000
SYM_A = "SYN.XNYS"
SYM_B = "ALT.XNAS"


class _FakeTensorScalar:
    """Duck-typed scalar research tensor stub without requiring PyTorch."""

    def __init__(self, value: object) -> None:
        self._value = value

    def tolist(self) -> object:
        return [self._value]


def _make_parent_profile(
    profile_id: str = "entity-parent",
    version: int = 1,
    **overrides: object,
) -> RiskProfile:
    defaults: dict[str, object] = {
        "risk_profile_id": profile_id,
        "version": version,
        "max_order_notional": D("40000"),
        "max_symbol_notional": D("50000"),
        "max_symbol_weight": D("0.50"),
        "max_gross_exposure": D("80000"),
        "max_daily_buy_notional": D("80000"),
        "max_daily_orders": 20,
        "max_daily_loss": D("5000"),
        "max_drawdown_bps": D("800"),
        "max_quote_age_ns": 3_000_000_000,
        "max_signal_age_ns": 120_000_000_000,
        "emergency_disabled": False,
    }
    defaults.update(overrides)
    return RiskProfile.from_dict(defaults)


def _make_child_profile(
    profile_id: str = "sub-child",
    version: int = 1,
    **overrides: object,
) -> RiskProfile:
    defaults: dict[str, object] = {
        "risk_profile_id": profile_id,
        "version": version,
        "max_order_notional": D("25000"),
        "max_symbol_notional": D("30000"),
        "max_symbol_weight": D("0.50"),
        "max_gross_exposure": D("50000"),
        "max_daily_buy_notional": D("50000"),
        "max_daily_orders": 10,
        "max_daily_loss": D("2500"),
        "max_drawdown_bps": D("500"),
        "max_quote_age_ns": 2_000_000_000,
        "max_signal_age_ns": 60_000_000_000,
        "emergency_disabled": False,
    }
    defaults.update(overrides)
    return RiskProfile.from_dict(defaults)


class SubAccountLedgerDomainTests(unittest.TestCase):
    def test_100k_split_60k_30k_10k_and_whole_account_default(self) -> None:
        ledger = EntityLedger(
            account_id="entity_main",
            environment="paper",
            currency="USD",
            verified_capital="100000.00",
        )
        self.assertFalse(ledger.execution_enabled)
        self.assertTrue(ledger.is_whole_account_mode)
        self.assertEqual(ledger.portfolio_mode, "whole_account")
        self.assertEqual(ledger.unallocated_cash, D("100000.00"))

        sub_a = ledger.register_sub_account(
            "strat_alpha",
            "60000.00",
            strategy_version_ref="alpha-v1",
            risk_profile_ref="child-alpha@v1",
        )
        sub_b = ledger.register_sub_account(
            "strat_beta",
            "30000.00",
            strategy_version_ref="beta-v2",
            risk_profile_ref="child-beta@v1",
        )

        self.assertFalse(ledger.is_whole_account_mode)
        self.assertEqual(ledger.portfolio_mode, "virtual_subaccounts")
        self.assertFalse(sub_a.execution_enabled)
        self.assertFalse(sub_b.execution_enabled)
        self.assertEqual(sub_a.allocated_capital, D("60000.00"))
        self.assertEqual(sub_a.available_cash, D("60000.00"))
        self.assertEqual(sub_b.allocated_capital, D("30000.00"))
        self.assertEqual(sub_b.available_cash, D("30000.00"))
        self.assertEqual(ledger.unallocated_cash, D("10000.00"))
        self.assertEqual(ledger.verify_invariant(), D("100000.00"))

    def test_over_allocation_95k_plus_10k_strictly_rejected(self) -> None:
        ledger = EntityLedger(
            account_id="entity_cap",
            environment="simulate",
            currency="USD",
            verified_capital=D("100000"),
        )
        with self.assertRaises(OverAllocationError) as ctx:
            ledger.allocate_fixed({"sub_a": D("95000"), "sub_b": D("10000")})
        self.assertEqual(ctx.exception.code, "over_allocation")
        self.assertEqual(ledger.sub_accounts, {})
        self.assertEqual(ledger.unallocated_cash, D("100000"))

        ledger.register_sub_account("sub_a", D("95000"))
        with self.assertRaises(OverAllocationError):
            ledger.register_sub_account("sub_b", D("10000"))
        self.assertNotIn("sub_b", ledger.sub_accounts)
        self.assertEqual(ledger.unallocated_cash, D("5000"))

        with self.assertRaises(OverAllocationError):
            ledger.allocate_ratios({"sub_a": D("0.95"), "sub_b": D("0.10")}, merge=True)

    def test_exact_decimal_ratio_allocation_and_committed_floor_guard(self) -> None:
        ledger = EntityLedger(
            account_id="entity_ratio",
            environment="paper",
            currency="USD",
            verified_capital=D("100000.00"),
        )
        allocs = ledger.allocate_ratios(
            {"sub_a": D("0.33333333"), "sub_b": D("0.33333333")},
            quantum=D("0.01"),
        )
        self.assertEqual(allocs["sub_a"], D("33333.33"))
        self.assertEqual(allocs["sub_b"], D("33333.33"))
        self.assertEqual(ledger.unallocated_cash, D("33333.34"))
        self.assertEqual(ledger.verify_invariant(), D("100000.00"))

        # Reserve 5,000 and open 200 shares @ 100.00 (= 20,000 cost basis).
        ledger.reserve_cash("sub_a", D("5000.00"))
        ledger.apply_subaccount_fill(
            "sub_a",
            fill_id="fill-open-1",
            at_ms=AT_MS,
            symbol=SYM_A,
            quantity=D("200"),
            fill_price=D("100.00"),
            fee=D("1.25"),
        )
        sub_a = ledger.sub_accounts["sub_a"]
        self.assertEqual(sub_a.committed_capital, D("25000.00"))
        self.assertEqual(sub_a.available_cash, D("8332.08"))

        # Reducing sub_a below committed_capital (25,000) or withdrawing more than available_cash fails.
        with self.assertRaises(AllocationFloorError):
            ledger.set_subaccount_allocation("sub_a", D("24999.99"))
        with self.assertRaises(AllocationFloorError):
            ledger.set_subaccount_allocation("sub_a", D("25000.00"))

        # Withdrawing 8,000 (<= available_cash 8,332.08 and leaving 25,333.33 >= 25,000) succeeds.
        ledger.set_subaccount_allocation("sub_a", D("25333.33"))
        self.assertEqual(sub_a.available_cash, D("332.08"))
        self.assertEqual(ledger.unallocated_cash, D("41333.34"))
        self.assertEqual(ledger.verify_invariant(), D("99998.75"))

    def test_allocating_another_child_does_not_withdraw_reinvested_gains(self):
        ledger = EntityLedger(
            account_id="paper_main",
            environment="paper",
            currency="USD",
            verified_capital=D("500"),
        )
        ledger.allocate_fixed({"leg_a": "100", "leg_b": "300"})
        for i, (qty, price) in enumerate(((1, "100"), (-1, "120"), (1, "110"))):
            ledger.apply_subaccount_fill(
                "leg_a",
                fill_id=f"synthetic-{i}",
                at_ms=AT_MS + i,
                symbol=SYM_A,
                quantity=qty,
                fill_price=price,
                asset="etf",
            )
        a = ledger.sub_accounts["leg_a"]
        self.assertEqual((a.committed_capital, a.available_cash), (D("110"), D("10")))
        ledger.allocate_fixed({"leg_b": "310"}, merge=True)
        self.assertEqual(ledger.unallocated_cash, D("90"))
        with self.assertRaises(AllocationFloorError):
            ledger.allocate_fixed({"leg_a": "99"}, merge=True)
        with self.assertRaises(AllocationFloorError):
            ledger.allocate_fixed({"leg_b": "310"}, merge=False)
        self.assertEqual(ledger.verify_invariant(), D("520"))

    def test_fifo_lots_pnl_external_unassigned_and_broker_reconciliation(self) -> None:
        ledger = EntityLedger(
            account_id="entity_fifo",
            environment="paper",
            currency="USD",
            verified_capital=D("100000"),
        )
        ledger.allocate_fixed({"sub_a": D("60000"), "sub_b": D("30000")})

        # Buy 100 @ 50.00 (fee 1.00) and 50 @ 60.00 (fee 0.50) in sub_a.
        ledger.apply_subaccount_fill(
            "sub_a",
            fill_id="buy-lot-1",
            at_ms=AT_MS + 1,
            symbol=SYM_A,
            quantity=100,
            fill_price="50.00",
            fee="1.00",
        )
        ledger.apply_subaccount_fill(
            "sub_a",
            fill_id="buy-lot-2",
            at_ms=AT_MS + 2,
            symbol=SYM_A,
            quantity=50,
            fill_price="60.00",
            fee="0.50",
        )
        # Sell 120 @ 70.00 (fee 1.20): closes all 100 of lot 1 (+2000 gross) and 20 of lot 2 (+200 gross).
        matches = ledger.apply_subaccount_fill(
            "sub_a",
            fill_id="sell-fifo-1",
            at_ms=AT_MS + 3,
            symbol=SYM_A,
            quantity=-120,
            fill_price="70.00",
            fee="1.20",
        )
        self.assertEqual(len(matches), 2)
        sub_a = ledger.sub_accounts["sub_a"]
        # Remaining open lot: 30 shares @ 60.00 -> cost_basis = 1,800.00, remaining entry fee = 0.30.
        self.assertEqual(sub_a.position_quantity(SYM_A), D("30"))
        self.assertEqual(sub_a.cost_basis, D("1800.00"))
        self.assertEqual(sub_a.gross_realized_pnl, D("2200.00"))
        # Closed fees = 1.00 (lot 1) + 0.20 (20/50 of lot 2) + 1.20 (exit) = 2.40 -> net realized = 2197.60.
        self.assertEqual(sub_a.realized_pnl, D("2197.60"))
        self.assertEqual(sub_a.fees_paid, D("2.70"))

        ledger.mark_to_market({SYM_A: D("75.00")}, observed_ns=BASE_NS)
        # Unrealized on 30 shares @ (75 - 60) = +450.00.
        self.assertEqual(sub_a.unrealized_pnl, D("450.00"))
        self.assertEqual(
            sub_a.positions[SYM_A].to_accounting_position().quantity, D("30")
        )
        self.assertEqual(sub_a.strict_equity(), D("62647.30"))

        # Clean broker reconciliation before any external manual trade.
        clean_report = ledger.reconcile_broker_facts(
            broker_cash=ledger.entity_cash,
            broker_positions={SYM_A: D("30")},
            broker_cost_basis=D("1800.00"),
        )
        self.assertTrue(clean_report.is_clean)
        self.assertEqual(clean_report.cash_discrepancy, D("0"))

        # Inject an external manual broker trade (10 shares SYM_B @ 25.00, fee 0.50) + adjustment (+15.00).
        ledger.record_external_fill(
            fill_id="ext-manual-1",
            at_ms=AT_MS + 10,
            symbol=SYM_B,
            quantity=10,
            fill_price="25.00",
            fee="0.50",
        )
        ledger.record_external_cash_adjustment(
            event_id="ext-div-1",
            at_ms=AT_MS + 11,
            category="dividend",
            amount="15.00",
        )
        # Invariant holds penny-for-penny across sub-accounts + unallocated + external_unassigned.
        lhs = (
            sum(s.cash_plus_cost_basis for s in ledger.sub_accounts.values())
            + ledger.unallocated_cash
            + ledger.external_unassigned.cash_plus_cost_basis
        )
        self.assertEqual(lhs, ledger.entity_cash_plus_cost_basis)

        # Broker report surfaces external_unassigned activity and any unrecorded broker mismatch.
        mismatch_report = ledger.reconcile_broker_facts(
            broker_cash=ledger.entity_cash - D("0.01"),
            broker_positions={SYM_A: D("30"), SYM_B: D("12")},
            broker_cost_basis=ledger.entity_cost_basis,
        )
        self.assertFalse(mismatch_report.is_clean)
        self.assertEqual(mismatch_report.cash_discrepancy, D("-0.01"))
        self.assertEqual(
            mismatch_report.position_discrepancies, {SYM_B: (D("10"), D("12"))}
        )
        self.assertTrue(mismatch_report.has_external_unassigned)
        self.assertIn("cash_discrepancy", mismatch_report.reasons)
        self.assertIn("position_discrepancy", mismatch_report.reasons)
        self.assertIn("external_unassigned_activity", mismatch_report.reasons)

    def test_tensor_to_target_conversion_guard(self) -> None:
        intents = convert_research_weights_to_targets(
            {
                SYM_A: _FakeTensorScalar(0.5),
                SYM_B: "0.25",
            },
            allocatable_capital=D("60000"),
            reference_prices={SYM_A: D("101.00"), SYM_B: D("40.00")},
            lot_size=10,
            max_weight=D("0.60"),
            max_gross_weight=D("0.80"),
        )
        # 60,000 * 0.5 = 30,000 / (101 * 10) = 29.70 lots -> floor 29 lots = 290 shares.
        self.assertEqual(intents[SYM_A].target_shares, 290)
        self.assertEqual(intents[SYM_A].exact_weight, D("0.5"))
        # 60,000 * 0.25 = 15,000 / (40 * 10) = 37.5 lots -> floor 37 lots = 370 shares.
        self.assertEqual(intents[SYM_B].target_shares, 370)

        for bad_weight in (
            float("nan"),
            float("inf"),
            float("-inf"),
            "NaN",
            "Infinity",
            D("NaN"),
            _FakeTensorScalar(float("nan")),
        ):
            with self.assertRaises(TargetConversionError) as ctx:
                convert_research_weights_to_targets(
                    {SYM_A: bad_weight},
                    allocatable_capital=D("10000"),
                    reference_prices={SYM_A: D("50")},
                )
            self.assertEqual(ctx.exception.code, "non_finite_weight")

        # Out-of-bounds single weight, negative weight when long-only, and gross sum > 1.0.
        with self.assertRaises(TargetConversionError):
            convert_research_weights_to_targets(
                {SYM_A: "-0.10"},
                allocatable_capital=D("10000"),
                reference_prices={SYM_A: D("50")},
                allow_short=False,
            )
        with self.assertRaises(TargetConversionError) as gross_ctx:
            convert_research_weights_to_targets(
                {SYM_A: "0.60", SYM_B: "0.55"},
                allocatable_capital=D("10000"),
                reference_prices={SYM_A: D("50"), SYM_B: D("50")},
                max_weight=D("0.70"),
                max_gross_weight=D("1.00"),
            )
        self.assertEqual(gross_ctx.exception.code, "gross_weight_exceeded")

    def test_float_inputs_strictly_rejected_everywhere(self) -> None:
        with self.assertRaises(TypeError):
            EntityLedger(
                account_id="bad_float",
                environment="paper",
                currency="USD",
                verified_capital=100000.0,  # type: ignore[arg-type]
            )

        ledger = EntityLedger(
            account_id="strict_dec",
            environment="paper",
            currency="USD",
            verified_capital=D("100000"),
        )
        with self.assertRaises(TypeError):
            ledger.register_sub_account("sub_a", 60000.0)  # type: ignore[arg-type]
        ledger.register_sub_account("sub_a", D("60000"))

        with self.assertRaises(TypeError):
            ledger.allocate_ratios({"sub_a": 0.6})  # type: ignore[dict-item]
        with self.assertRaises(TypeError):
            ledger.reserve_cash("sub_a", 100.0)  # type: ignore[arg-type]
        with self.assertRaises(TypeError):
            ledger.apply_subaccount_fill(
                "sub_a",
                fill_id="f1",
                at_ms=AT_MS,
                symbol=SYM_A,
                quantity=10,
                fill_price=50.0,  # type: ignore[arg-type]
            )
        with self.assertRaises(TypeError):
            ledger.mark_to_market({SYM_A: 50.5})  # type: ignore[dict-item]
        with self.assertRaises(TypeError):
            convert_research_weights_to_targets(
                {SYM_A: "0.5"},
                allocatable_capital=60000.0,  # type: ignore[arg-type]
                reference_prices={SYM_A: D("50")},
            )
        with self.assertRaises(TypeError):
            _make_child_profile(max_order_notional=1000.0)
        with self.assertRaises(TypeError):
            _make_child_profile(max_drawdown_bps=500.0)


class SubAccountRiskRuntimeTests(unittest.TestCase):
    def setUp(self) -> None:
        self.tmpdir = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.db_path = self.tmpdir / "subaccount-risk.sqlite3"

    def _bootstrap_engine(self) -> SubAccountRiskEngine:
        engine = SubAccountRiskEngine(self.db_path)
        engine.register_entity_account(
            "paper_main",
            environment="paper",
            currency="USD",
            verified_capital=D("100000"),
            now_ns=BASE_NS,
        )
        engine.allocate_fixed(
            "paper_main",
            {"sub_a": D("60000"), "sub_b": D("30000")},
            now_ns=BASE_NS,
        )
        parent = _make_parent_profile()
        child_a = _make_child_profile(
            profile_id="child-a",
            max_order_notional=D("30000"),
            max_symbol_notional=D("35000"),
            max_symbol_weight=D("0.50"),
            max_gross_exposure=D("55000"),
            max_daily_buy_notional=D("55000"),
        )
        child_b = _make_child_profile(
            profile_id="child-b",
            max_order_notional=D("30000"),
            max_symbol_notional=D("30000"),
            max_symbol_weight=D("0.50"),
            max_gross_exposure=D("30000"),
            max_daily_buy_notional=D("30000"),
        )
        engine.bind_entity_risk_profile("paper_main", parent, now_ns=BASE_NS)
        engine.bind_subaccount_risk_profile(
            "paper_main", "sub_a", child_a, now_ns=BASE_NS
        )
        engine.bind_subaccount_risk_profile(
            "paper_main", "sub_b", child_b, now_ns=BASE_NS
        )
        return engine

    def test_child_relaxing_parent_or_allocation_rejected_and_previewable(self) -> None:
        with self._bootstrap_engine() as engine:
            relaxations = [
                {"max_order_notional": D("45000")},
                {"max_symbol_notional": D("55000")},
                {"max_symbol_weight": D("0.55")},
                {"max_gross_exposure": D("85000")},
                {"max_daily_buy_notional": D("85000")},
                {"max_daily_orders": 25},
                {"max_daily_loss": D("6000")},
                {"max_drawdown_bps": D("900")},
                {"max_quote_age_ns": 4_000_000_000},
                {"max_signal_age_ns": 180_000_000_000},
            ]
            for idx, bad_change in enumerate(relaxations, start=2):
                candidate = _make_child_profile(
                    profile_id="child-relax", version=idx, **bad_change
                )
                preview = engine.preview_subaccount_risk_profile(
                    "paper_main", "sub_a", candidate
                )
                self.assertFalse(preview.valid)
                self.assertTrue(preview.dominance_violations)
                with self.assertRaises(DominanceViolationError):
                    engine.bind_subaccount_risk_profile(
                        "paper_main", "sub_a", candidate, now_ns=BASE_NS + idx
                    )

            # Exceeding sub_b's 30,000 allocated capital even when <= parent 40,000 cap is rejected!
            over_sub_b = _make_child_profile(
                profile_id="child-over-alloc",
                version=1,
                max_order_notional=D("35000"),
                max_symbol_notional=D("35000"),
                max_gross_exposure=D("35000"),
                max_daily_buy_notional=D("35000"),
            )
            with self.assertRaises(DominanceViolationError) as alloc_err:
                engine.bind_subaccount_risk_profile(
                    "paper_main", "sub_b", over_sub_b, now_ns=BASE_NS + 50
                )
            self.assertIn(
                "child_max_order_notional_exceeds_allocation",
                alloc_err.exception.violations,
            )

            # Tightening parent below already-bound child_a is also rejected until child_a tightens.
            too_tight_parent = _make_parent_profile(
                version=2, max_order_notional=D("20000")
            )
            with self.assertRaises(DominanceViolationError):
                engine.bind_entity_risk_profile(
                    "paper_main", too_tight_parent, now_ns=BASE_NS + 60
                )

            # Digest tamper check.
            valid_prof = _make_child_profile(profile_id="digest-check")
            tampered = valid_prof.to_dict()
            tampered["max_daily_orders"] = 9
            with self.assertRaises(RiskError) as digest_err:
                RiskProfile.from_dict(tampered)
            self.assertEqual(digest_err.exception.code, "profile_digest_mismatch")

    def test_concurrent_signals_exceeding_aggregate_parent_cap_blocked_atomically(
        self,
    ) -> None:
        with self._bootstrap_engine() as engine:
            # Enable execution on paper_main, sub_a, and sub_b.
            engine.set_entity_execution_enabled("paper_main", True, now_ns=BASE_NS + 1)
            engine.set_subaccount_execution_enabled(
                "paper_main", "sub_a", True, now_ns=BASE_NS + 1
            )
            engine.set_subaccount_execution_enabled(
                "paper_main", "sub_b", True, now_ns=BASE_NS + 1
            )

            # Parent effective symbol cap on SYM_A = 50,000 (0.50 * 100,000).
            # Child A effective symbol cap = 30,000 (0.50 * 60,000).
            # Child B effective symbol cap = 15,000 (0.50 * 30,000) unless weight is raised to 1.0 within parent.
            # Let's bind parent with max_symbol_weight=0.50 (50,000) and max_gross_exposure=50,000,
            # while child_a and child_b each allow 30,000 gross/order on distinct or same symbols!
            parent_v2 = _make_parent_profile(
                version=2,
                max_order_notional=D("30000"),
                max_symbol_notional=D("50000"),
                max_symbol_weight=None,
                max_gross_exposure=D("50000"),
            )
            child_a_v2 = _make_child_profile(
                profile_id="child-a",
                version=2,
                max_order_notional=D("30000"),
                max_symbol_notional=D("30000"),
                max_symbol_weight=None,
                max_gross_exposure=D("30000"),
                max_daily_buy_notional=D("30000"),
            )
            child_b_v2 = _make_child_profile(
                profile_id="child-b",
                version=2,
                max_order_notional=D("30000"),
                max_symbol_notional=D("30000"),
                max_symbol_weight=None,
                max_gross_exposure=D("30000"),
                max_daily_buy_notional=D("30000"),
            )
            # Swap children first if needed, then parent, or bind clean v2 profiles.
            engine.bind_subaccount_risk_profile(
                "paper_main", "sub_a", child_a_v2, now_ns=BASE_NS + 2
            )
            engine.bind_subaccount_risk_profile(
                "paper_main", "sub_b", child_b_v2, now_ns=BASE_NS + 2
            )
            engine.bind_entity_risk_profile("paper_main", parent_v2, now_ns=BASE_NS + 3)

            barrier = threading.Barrier(2)
            outcomes: list[object] = []
            outcomes_lock = threading.Lock()

            def worker(sub_id: str, tracking_id: str) -> None:
                req = PreOrderRequest(
                    tracking_id=tracking_id,
                    account_id="paper_main",
                    sub_account_id=sub_id,
                    symbol=SYM_A,
                    side="buy",
                    quantity=300,
                    limit_price=D("100.00"),
                    quote_ts_ns=BASE_NS + 100,
                    signal_ts_ns=BASE_NS + 100,
                    now_ns=BASE_NS + 200,
                )
                barrier.wait(timeout=5.0)
                decision = engine.evaluate_and_reserve(req)
                with outcomes_lock:
                    outcomes.append(decision)

            t1 = threading.Thread(target=worker, args=("sub_a", "trk-conc-a"))
            t2 = threading.Thread(target=worker, args=("sub_b", "trk-conc-b"))
            t1.start()
            t2.start()
            t1.join(timeout=5.0)
            t2.join(timeout=5.0)

            self.assertEqual(len(outcomes), 2)
            allowed = [d for d in outcomes if getattr(d, "allowed")]
            blocked = [d for d in outcomes if not getattr(d, "allowed")]
            self.assertEqual(len(allowed), 1)
            self.assertEqual(len(blocked), 1)
            self.assertEqual(
                getattr(blocked[0], "reason"),
                "parent_max_symbol_exposure_exceeded",
            )

            snap = engine.inspect_scope_state("paper_main")
            self.assertEqual(len(snap.open_orders), 1)
            self.assertEqual(snap.reserved_cash, D("30000"))

            audits = engine.list_audit_log(account_id="paper_main")
            self.assertEqual(len(audits), 2)
            self.assertEqual({a.decision for a in audits}, {"allowed", "blocked"})
            for a in audits:
                self.assertEqual(a.parent_profile_version, 2)
                self.assertEqual(a.parent_profile_digest, parent_v2.digest)

    def test_upgrade_v1_reservation_preserves_original_cash_stock_settlement(self):
        with self._bootstrap_engine() as engine:
            engine.set_entity_execution_enabled("paper_main", True, now_ns=BASE_NS)
            engine.set_subaccount_execution_enabled(
                "paper_main", "sub_a", True, now_ns=BASE_NS
            )
            order = PreOrderRequest(
                tracking_id="existing-order",
                account_id="paper_main",
                sub_account_id="sub_a",
                symbol=SYM_A,
                side="buy",
                quantity=1,
                limit_price="100",
                quote_ts_ns=BASE_NS + 10,
                signal_ts_ns=BASE_NS + 10,
                now_ns=BASE_NS + 20,
            )
            self.assertTrue(engine.evaluate_and_reserve(order).allowed)
        # Reproduce a live, unfilled reservation from the pre-asset schema.
        with closing(sqlite3.connect(self.db_path)) as db, db:
            db.execute("ALTER TABLE order_reservations DROP COLUMN asset")
        with SubAccountRiskEngine(self.db_path) as engine:
            settled = engine.settle_reservation_fill(
                "existing-order",
                fill_id="legacy",
                filled_quantity=1,
                fill_price="100",
                at_ms=AT_MS,
                now_ns=BASE_NS + 30,
            )
            self.assertEqual((settled.asset, settled.status), ("stock", "filled"))

    def test_etf_reservation_survives_partial_fill_restart_and_conflicting_asset(self):
        def request(tid, asset):
            return PreOrderRequest(
                tracking_id=tid,
                account_id="paper_main",
                sub_account_id="sub_a",
                symbol=SYM_A,
                side="buy",
                quantity=2,
                limit_price="100",
                quote_ts_ns=BASE_NS + 10,
                signal_ts_ns=BASE_NS + 10,
                now_ns=BASE_NS + 20,
                asset=asset,
            )

        with self._bootstrap_engine() as engine:
            engine.set_entity_execution_enabled("paper_main", True, now_ns=BASE_NS)
            engine.set_subaccount_execution_enabled(
                "paper_main", "sub_a", True, now_ns=BASE_NS
            )
            self.assertTrue(
                engine.evaluate_and_reserve(request("etf-order", "etf")).allowed
            )
            self.assertEqual(
                engine.evaluate_and_reserve(request("wrong", "stock")).reason,
                "instrument_asset_mismatch",
            )
            engine.settle_reservation_fill(
                "etf-order",
                fill_id="first",
                filled_quantity=1,
                fill_price="100",
                at_ms=AT_MS,
                now_ns=BASE_NS + 30,
            )
        with SubAccountRiskEngine(self.db_path) as engine:
            last = engine.settle_reservation_fill(
                "etf-order",
                fill_id="last",
                filled_quantity=1,
                fill_price="99",
                at_ms=AT_MS,
                now_ns=BASE_NS + 40,
            )
            self.assertEqual((last.asset, last.status), ("etf", "filled"))
            position = (
                engine.load_entity_ledger("paper_main")
                .sub_accounts["sub_a"]
                .positions[SYM_A]
            )
            self.assertEqual(position.cost_basis, D("199"))
            self.assertEqual(
                [lot.instrument.asset for lot in position.lots], ["etf", "etf"]
            )

    def test_real_equity_mtm_peak_drawdown_breaker(self) -> None:
        with self._bootstrap_engine() as engine:
            engine.set_entity_execution_enabled("paper_main", True, now_ns=BASE_NS)
            engine.set_subaccount_execution_enabled(
                "paper_main", "sub_a", True, now_ns=BASE_NS
            )

            # Sub A buys 250 shares @ 100.00 (= 25,000 notional) and fills.
            d1 = engine.evaluate_and_reserve(
                PreOrderRequest(
                    tracking_id="trk-dd-open",
                    account_id="paper_main",
                    sub_account_id="sub_a",
                    symbol=SYM_A,
                    side="buy",
                    quantity=250,
                    limit_price=D("100.00"),
                    quote_ts_ns=BASE_NS + 10,
                    signal_ts_ns=BASE_NS + 10,
                    now_ns=BASE_NS + 20,
                )
            )
            self.assertTrue(d1.allowed)
            engine.settle_reservation_fill(
                "trk-dd-open",
                fill_id="fill-dd-1",
                filled_quantity=250,
                fill_price=D("100.00"),
                fee=D("0"),
                at_ms=AT_MS + 1,
                now_ns=BASE_NS + 30,
            )

            # Mark rises to 140.00 -> unrealized PnL = +10,000 -> real equity peak = 70,000!
            engine.update_marks(
                "paper_main", {SYM_A: D("140.00")}, observed_ns=BASE_NS + 100
            )
            snap_high = engine.inspect_scope_state("paper_main", "sub_a")
            self.assertEqual(snap_high.equity, D("70000"))
            self.assertEqual(snap_high.equity_peak, D("70000"))

            # Mark drops to 125.00 -> real equity = 66,250 (still +6,250 above initial 60,000!).
            # Drawdown from 70,000 real MTM peak = 3,750 / 70,000 = 535.71 bps >= child 500 bps cap!
            engine.update_marks(
                "paper_main", {SYM_A: D("125.00")}, observed_ns=BASE_NS + 200
            )
            blocked_buy = engine.evaluate_and_reserve(
                PreOrderRequest(
                    tracking_id="trk-dd-buy-blocked",
                    account_id="paper_main",
                    sub_account_id="sub_a",
                    symbol=SYM_A,
                    side="buy",
                    quantity=10,
                    limit_price=D("125.00"),
                    quote_ts_ns=BASE_NS + 200,
                    signal_ts_ns=BASE_NS + 200,
                    now_ns=BASE_NS + 250,
                )
            )
            self.assertFalse(blocked_buy.allowed)
            self.assertEqual(blocked_buy.reason, "child_max_drawdown_breached")

            # Risk-reducing sell of held inventory remains allowed so positions can de-risk.
            allowed_sell = engine.evaluate_and_reserve(
                PreOrderRequest(
                    tracking_id="trk-dd-sell-reduce",
                    account_id="paper_main",
                    sub_account_id="sub_a",
                    symbol=SYM_A,
                    side="sell",
                    quantity=50,
                    limit_price=D("125.00"),
                    quote_ts_ns=BASE_NS + 200,
                    signal_ts_ns=BASE_NS + 200,
                    now_ns=BASE_NS + 260,
                )
            )
            self.assertTrue(allowed_sell.allowed)

    def test_three_tier_stop_new_orders_preserves_open_orders_and_positions(
        self,
    ) -> None:
        with self._bootstrap_engine() as engine:
            # Also register a second entity account to verify entity vs global fence isolation.
            engine.register_entity_account(
                "paper_secondary",
                environment="paper",
                currency="USD",
                verified_capital=D("50000"),
                now_ns=BASE_NS,
            )
            engine.register_sub_account(
                "paper_secondary",
                "sub_c",
                allocated_capital=D("40000"),
                now_ns=BASE_NS,
            )
            p2 = _make_parent_profile(
                profile_id="parent-sec",
                max_order_notional=D("20000"),
                max_symbol_notional=D("30000"),
                max_gross_exposure=D("40000"),
                max_daily_buy_notional=D("40000"),
                max_daily_loss=D("3000"),
            )
            c2 = _make_child_profile(
                profile_id="child-sec",
                max_order_notional=D("15000"),
                max_symbol_notional=D("20000"),
                max_gross_exposure=D("30000"),
                max_daily_buy_notional=D("30000"),
                max_daily_loss=D("2000"),
            )
            engine.bind_entity_risk_profile("paper_secondary", p2, now_ns=BASE_NS)
            engine.bind_subaccount_risk_profile(
                "paper_secondary", "sub_c", c2, now_ns=BASE_NS
            )

            for aid, subs in (
                ("paper_main", ("sub_a", "sub_b")),
                ("paper_secondary", ("sub_c",)),
            ):
                engine.set_entity_execution_enabled(aid, True, now_ns=BASE_NS)
                for sid in subs:
                    engine.set_subaccount_execution_enabled(
                        aid, sid, True, now_ns=BASE_NS
                    )

            # Create 1 filled position and 1 open in-flight order on sub_a.
            r_pos = engine.evaluate_and_reserve(
                PreOrderRequest(
                    tracking_id="trk-fence-pos",
                    account_id="paper_main",
                    sub_account_id="sub_a",
                    symbol=SYM_A,
                    side="buy",
                    quantity=50,
                    limit_price=D("100.00"),
                    quote_ts_ns=BASE_NS + 10,
                    signal_ts_ns=BASE_NS + 10,
                    now_ns=BASE_NS + 20,
                )
            )
            self.assertTrue(r_pos.allowed)
            engine.settle_reservation_fill(
                "trk-fence-pos",
                fill_id="fill-fence-pos",
                filled_quantity=50,
                fill_price=D("100.00"),
                at_ms=AT_MS + 1,
                now_ns=BASE_NS + 30,
            )

            r_open = engine.evaluate_and_reserve(
                PreOrderRequest(
                    tracking_id="trk-fence-inflight",
                    account_id="paper_main",
                    sub_account_id="sub_a",
                    symbol=SYM_A,
                    side="buy",
                    quantity=20,
                    limit_price=D("100.00"),
                    quote_ts_ns=BASE_NS + 40,
                    signal_ts_ns=BASE_NS + 40,
                    now_ns=BASE_NS + 50,
                )
            )
            self.assertTrue(r_open.allowed)
            engine.mark_order_submitted("trk-fence-inflight", now_ns=BASE_NS + 55)

            # Tier 1: Sub-account fence on paper_main/sub_a.
            snap_sub = engine.trigger_stop_new_orders(
                "sub_account",
                account_id="paper_main",
                sub_account_id="sub_a",
                operator="admin_ops",
                reason="drift_investigation",
                triggered_at_ns=BASE_NS + 100,
            )
            self.assertEqual(len(snap_sub.open_orders), 1)
            self.assertEqual(snap_sub.open_orders[0].tracking_id, "trk-fence-inflight")
            self.assertEqual(
                snap_sub.open_positions["paper_main/sub_a"][SYM_A], D("50")
            )

            b_sub_a = engine.evaluate_and_reserve(
                PreOrderRequest(
                    tracking_id="trk-after-sub-fence",
                    account_id="paper_main",
                    sub_account_id="sub_a",
                    symbol=SYM_A,
                    side="buy",
                    quantity=10,
                    limit_price=D("100.00"),
                    quote_ts_ns=BASE_NS + 110,
                    signal_ts_ns=BASE_NS + 110,
                    now_ns=BASE_NS + 120,
                )
            )
            self.assertFalse(b_sub_a.allowed)
            self.assertEqual(b_sub_a.reason, "stop_new_orders_sub_account")

            # Sibling sub_b on the same entity is unaffected!
            ok_sub_b = engine.evaluate_and_reserve(
                PreOrderRequest(
                    tracking_id="trk-sub-b-ok",
                    account_id="paper_main",
                    sub_account_id="sub_b",
                    symbol=SYM_B,
                    side="buy",
                    quantity=10,
                    limit_price=D("50.00"),
                    quote_ts_ns=BASE_NS + 110,
                    signal_ts_ns=BASE_NS + 110,
                    now_ns=BASE_NS + 120,
                )
            )
            self.assertTrue(ok_sub_b.allowed)

            # Tier 2: Entity fence on paper_main blocks sub_b, while paper_secondary/sub_c continues.
            engine.trigger_stop_new_orders(
                "entity",
                account_id="paper_main",
                operator="admin_ops",
                reason="entity_maintenance",
                triggered_at_ns=BASE_NS + 200,
            )
            b_sub_b = engine.evaluate_and_reserve(
                PreOrderRequest(
                    tracking_id="trk-sub-b-blocked",
                    account_id="paper_main",
                    sub_account_id="sub_b",
                    symbol=SYM_B,
                    side="buy",
                    quantity=10,
                    limit_price=D("50.00"),
                    quote_ts_ns=BASE_NS + 210,
                    signal_ts_ns=BASE_NS + 210,
                    now_ns=BASE_NS + 220,
                )
            )
            self.assertFalse(b_sub_b.allowed)
            self.assertEqual(b_sub_b.reason, "stop_new_orders_entity")

            ok_sub_c = engine.evaluate_and_reserve(
                PreOrderRequest(
                    tracking_id="trk-sub-c-ok",
                    account_id="paper_secondary",
                    sub_account_id="sub_c",
                    symbol=SYM_B,
                    side="buy",
                    quantity=10,
                    limit_price=D("50.00"),
                    quote_ts_ns=BASE_NS + 210,
                    signal_ts_ns=BASE_NS + 210,
                    now_ns=BASE_NS + 220,
                )
            )
            self.assertTrue(ok_sub_c.allowed)

            # Tier 3: Global fence blocks paper_secondary/sub_c as well.
            global_snap = engine.trigger_stop_new_orders(
                "global",
                operator="chief_risk",
                reason="market_wide_halt",
                triggered_at_ns=BASE_NS + 300,
            )
            self.assertEqual(len(global_snap.open_orders), 3)
            b_global = engine.evaluate_and_reserve(
                PreOrderRequest(
                    tracking_id="trk-global-blocked",
                    account_id="paper_secondary",
                    sub_account_id="sub_c",
                    symbol=SYM_B,
                    side="buy",
                    quantity=10,
                    limit_price=D("50.00"),
                    quote_ts_ns=BASE_NS + 310,
                    signal_ts_ns=BASE_NS + 310,
                    now_ns=BASE_NS + 320,
                )
            )
            self.assertFalse(b_global.allowed)
            self.assertEqual(b_global.reason, "stop_new_orders_global")

    def test_restart_keeps_execution_off_and_paper_open_while_live_closed(
        self,
    ) -> None:
        now = time.time_ns()
        with self._bootstrap_engine() as engine:
            # Register a Live entity alongside Paper entity.
            engine.register_entity_account(
                "live_main",
                environment="live",
                currency="USD",
                verified_capital=D("100000"),
                now_ns=now,
            )
            engine.register_sub_account(
                "live_main",
                "live_sub",
                allocated_capital=D("50000"),
                now_ns=now,
            )
            lp = _make_parent_profile(profile_id="live-parent")
            lc = _make_child_profile(
                profile_id="live-child",
                max_order_notional=D("20000"),
                max_symbol_notional=D("25000"),
                max_gross_exposure=D("40000"),
                max_daily_buy_notional=D("40000"),
                max_daily_loss=D("2000"),
            )
            engine.bind_entity_risk_profile("live_main", lp, now_ns=now)
            engine.bind_subaccount_risk_profile("live_main", "live_sub", lc, now_ns=now)

            # Default execution_enabled is False everywhere; enabling Live without authorization fails.
            with self.assertRaises(RiskError) as live_err:
                engine.set_entity_execution_enabled("live_main", True, now_ns=now + 10)
            self.assertEqual(live_err.exception.code, "live_authorization_missing")

            # Paper open while Live closed -> Paper succeeds, Live orders = 0!
            engine.set_entity_execution_enabled("paper_main", True, now_ns=now + 10)
            engine.set_subaccount_execution_enabled(
                "paper_main", "sub_a", True, now_ns=now + 10
            )
            paper_ok = engine.evaluate_and_reserve(
                PreOrderRequest(
                    tracking_id="trk-paper-open-1",
                    account_id="paper_main",
                    sub_account_id="sub_a",
                    symbol=SYM_A,
                    side="buy",
                    quantity=10,
                    limit_price=D("100.00"),
                    quote_ts_ns=now + 20,
                    signal_ts_ns=now + 20,
                    now_ns=now + 30,
                )
            )
            self.assertTrue(paper_ok.allowed)

            live_closed_attempt = engine.evaluate_and_reserve(
                PreOrderRequest(
                    tracking_id="trk-live-closed-1",
                    account_id="live_main",
                    sub_account_id="live_sub",
                    symbol=SYM_A,
                    side="buy",
                    quantity=10,
                    limit_price=D("100.00"),
                    quote_ts_ns=now + 20,
                    signal_ts_ns=now + 20,
                    now_ns=now + 30,
                )
            )
            self.assertFalse(live_closed_attempt.allowed)
            self.assertEqual(live_closed_attempt.reason, "entity_execution_disabled")
            self.assertEqual(
                len(engine.inspect_scope_state("live_main").open_orders), 0
            )

            # Explicitly authorize and enable Live, verify reconnect disarms Live.
            engine.authorize_live_execution(
                "live_main",
                operator="local_admin",
                issued_ns=now + 40,
                now_ns=now + 50,
            )
            engine.set_entity_execution_enabled("live_main", True, now_ns=now + 55)
            engine.set_subaccount_execution_enabled(
                "live_main", "live_sub", True, now_ns=now + 55
            )
            engine.handle_reconnect("live_main", now_ns=now + 60)
            after_reconnect = engine.inspect_scope_state("live_main", "live_sub")
            self.assertFalse(after_reconnect.entity_execution_enabled)
            self.assertFalse(after_reconnect.sub_account_execution_enabled)
            self.assertFalse(after_reconnect.live_authorized)

            # Re-authorize Live before simulated process exit so we prove cold restart ALSO disarms!
            engine.authorize_live_execution(
                "live_main",
                operator="local_admin",
                issued_ns=now + 70,
                now_ns=now + 80,
            )
            engine.set_entity_execution_enabled("live_main", True, now_ns=now + 85)
            engine.set_subaccount_execution_enabled(
                "live_main", "live_sub", True, now_ns=now + 85
            )
            engine.trigger_stop_new_orders(
                "sub_account",
                account_id="paper_main",
                sub_account_id="sub_b",
                operator="admin_ops",
                reason="persisted_across_restart",
                triggered_at_ns=now + 90,
            )

        # Simulate cold process restart by reopening SQLite DB in a fresh SubAccountRiskEngine.
        with SubAccountRiskEngine(self.db_path) as restarted:
            paper_state = restarted.inspect_scope_state("paper_main", "sub_a")
            live_state = restarted.inspect_scope_state("live_main", "live_sub")

            self.assertFalse(paper_state.entity_execution_enabled)
            self.assertFalse(paper_state.sub_account_execution_enabled)
            self.assertFalse(live_state.entity_execution_enabled)
            self.assertFalse(live_state.sub_account_execution_enabled)
            self.assertFalse(live_state.live_authorized)

            # Durable reservation, balances, and stop_new_orders fence remain 100% preserved!
            self.assertEqual(len(paper_state.open_orders), 1)
            self.assertEqual(paper_state.reserved_cash, D("1000.00"))
            self.assertEqual(
                len(
                    restarted.active_fences(
                        account_id="paper_main", sub_account_id="sub_b"
                    )
                ),
                1,
            )
            reloaded_ledger = restarted.load_entity_ledger("paper_main")
            self.assertEqual(reloaded_ledger.verify_invariant(), D("100000"))

            post_restart_order = restarted.evaluate_and_reserve(
                PreOrderRequest(
                    tracking_id="trk-post-restart-blocked",
                    account_id="live_main",
                    sub_account_id="live_sub",
                    symbol=SYM_A,
                    side="buy",
                    quantity=5,
                    limit_price=D("100.00"),
                    quote_ts_ns=now + 100,
                    signal_ts_ns=now + 100,
                    now_ns=now + 110,
                )
            )
            self.assertFalse(post_restart_order.allowed)
            self.assertEqual(post_restart_order.reason, "entity_execution_disabled")

    def test_stale_quote_and_reconciliation_conflict_isolate_only_affected_scope(
        self,
    ) -> None:
        with self._bootstrap_engine() as engine:
            engine.register_entity_account(
                "paper_clean",
                environment="paper",
                currency="USD",
                verified_capital=D("50000"),
                now_ns=BASE_NS,
            )
            engine.register_sub_account(
                "paper_clean",
                "sub_clean",
                allocated_capital=D("40000"),
                now_ns=BASE_NS,
            )
            engine.bind_entity_risk_profile(
                "paper_clean",
                _make_parent_profile(
                    profile_id="clean-p",
                    max_order_notional=D("20000"),
                    max_symbol_notional=D("25000"),
                    max_gross_exposure=D("40000"),
                    max_daily_buy_notional=D("40000"),
                    max_daily_loss=D("2000"),
                ),
                now_ns=BASE_NS,
            )
            engine.bind_subaccount_risk_profile(
                "paper_clean",
                "sub_clean",
                _make_child_profile(
                    profile_id="clean-c",
                    max_order_notional=D("15000"),
                    max_symbol_notional=D("20000"),
                    max_gross_exposure=D("30000"),
                    max_daily_buy_notional=D("30000"),
                    max_daily_loss=D("1500"),
                ),
                now_ns=BASE_NS,
            )
            for aid, sid in (("paper_main", "sub_a"), ("paper_clean", "sub_clean")):
                engine.set_entity_execution_enabled(aid, True, now_ns=BASE_NS)
                engine.set_subaccount_execution_enabled(aid, sid, True, now_ns=BASE_NS)

            # Stale quote (> 2s child max_quote_age_ns) is blocked.
            stale = engine.evaluate_and_reserve(
                PreOrderRequest(
                    tracking_id="trk-stale-quote",
                    account_id="paper_main",
                    sub_account_id="sub_a",
                    symbol=SYM_A,
                    side="buy",
                    quantity=10,
                    limit_price=D("100.00"),
                    quote_ts_ns=BASE_NS,
                    signal_ts_ns=BASE_NS + 2_500_000_000,
                    now_ns=BASE_NS + 2_500_000_001,
                )
            )
            self.assertFalse(stale.allowed)
            self.assertEqual(stale.reason, "stale_or_invalid_quote")

            # External manual trade on paper_main quarantines paper_main while paper_clean continues!
            engine.record_external_manual_fill(
                "paper_main",
                fill_id="manual-broker-fill",
                at_ms=AT_MS + 5,
                symbol=SYM_B,
                quantity=10,
                fill_price=D("50.00"),
                fee=D("1.00"),
                now_ns=BASE_NS + 100,
            )
            quarantined = engine.evaluate_and_reserve(
                PreOrderRequest(
                    tracking_id="trk-quarantined",
                    account_id="paper_main",
                    sub_account_id="sub_a",
                    symbol=SYM_A,
                    side="buy",
                    quantity=10,
                    limit_price=D("100.00"),
                    quote_ts_ns=BASE_NS + 110,
                    signal_ts_ns=BASE_NS + 110,
                    now_ns=BASE_NS + 120,
                )
            )
            self.assertFalse(quarantined.allowed)
            self.assertEqual(quarantined.reason, "external_unassigned_quarantine")

            unaffected = engine.evaluate_and_reserve(
                PreOrderRequest(
                    tracking_id="trk-clean-continues",
                    account_id="paper_clean",
                    sub_account_id="sub_clean",
                    symbol=SYM_A,
                    side="buy",
                    quantity=10,
                    limit_price=D("100.00"),
                    quote_ts_ns=BASE_NS + 110,
                    signal_ts_ns=BASE_NS + 110,
                    now_ns=BASE_NS + 120,
                )
            )
            self.assertTrue(unaffected.allowed)

            # Float inputs in runtime PreOrderRequest are strictly rejected with TypeError.
            with self.assertRaises(TypeError):
                engine.evaluate_and_reserve(
                    PreOrderRequest(
                        tracking_id="trk-float-rejected",
                        account_id="paper_clean",
                        sub_account_id="sub_clean",
                        symbol=SYM_A,
                        side="buy",
                        quantity=10,
                        limit_price=100.0,  # type: ignore[arg-type]
                        quote_ts_ns=BASE_NS + 110,
                        signal_ts_ns=BASE_NS + 110,
                        now_ns=BASE_NS + 120,
                    )
                )

    def test_partial_fill_cancel_release_daily_caps_and_account_redaction(
        self,
    ) -> None:
        # Raw IBKR-like account numbers must never be accepted as ledger aliases.
        for forbidden_alias in ("du" + "123456", "u" + "987654"):
            with self.assertRaises(LedgerError):
                EntityLedger(
                    account_id=forbidden_alias,
                    environment="paper",
                    currency="USD",
                    verified_capital=D("10000"),
                )

        with self._bootstrap_engine() as engine:
            tight_child = _make_child_profile(
                profile_id="child-tight-daily",
                max_order_notional=D("20000"),
                max_symbol_notional=D("25000"),
                max_gross_exposure=D("30000"),
                max_daily_buy_notional=D("15000"),
                max_daily_orders=2,
                max_daily_loss=D("1000"),
            )
            engine.bind_subaccount_risk_profile(
                "paper_main", "sub_a", tight_child, now_ns=BASE_NS
            )
            engine.set_entity_execution_enabled("paper_main", True, now_ns=BASE_NS)
            engine.set_subaccount_execution_enabled(
                "paper_main", "sub_a", True, now_ns=BASE_NS
            )

            # Reserve 100 shares @ 100.00 (+ 2.00 estimated fee -> reserved_cash = 10,002.00).
            res_decision = engine.evaluate_and_reserve(
                PreOrderRequest(
                    tracking_id="trk-partial-1",
                    account_id="paper_main",
                    sub_account_id="sub_a",
                    symbol=SYM_A,
                    side="buy",
                    quantity=100,
                    limit_price=D("100.00"),
                    estimated_fee=D("2.00"),
                    quote_ts_ns=BASE_NS + 10,
                    signal_ts_ns=BASE_NS + 10,
                    now_ns=BASE_NS + 20,
                )
            )
            self.assertTrue(res_decision.allowed)

            # Partial fill of 40 shares @ 99.50 with 0.80 actual fee.
            partial = engine.settle_reservation_fill(
                "trk-partial-1",
                fill_id="fill-partial-40",
                filled_quantity=40,
                fill_price=D("99.50"),
                fee=D("0.80"),
                at_ms=AT_MS + 1,
                now_ns=BASE_NS + 30,
            )
            self.assertEqual(partial.status, "submitted_open")
            self.assertEqual(partial.remaining_quantity, 60)

            # While 60 shares remain open (total 10,000 active buy notional), another 6,000 buy exceeds 15,000 daily buy cap!
            over_daily_buy = engine.evaluate_and_reserve(
                PreOrderRequest(
                    tracking_id="trk-over-daily-buy",
                    account_id="paper_main",
                    sub_account_id="sub_a",
                    symbol=SYM_A,
                    side="buy",
                    quantity=60,
                    limit_price=D("100.00"),
                    quote_ts_ns=BASE_NS + 35,
                    signal_ts_ns=BASE_NS + 35,
                    now_ns=BASE_NS + 40,
                )
            )
            self.assertFalse(over_daily_buy.allowed)
            self.assertEqual(
                over_daily_buy.reason, "child_max_daily_buy_notional_exceeded"
            )

            # Cancel remaining 60 shares -> reserved_cash returns to 0 and daily buy notional drops to 4,000!
            cancelled = engine.release_reservation(
                "trk-partial-1",
                terminal_status="cancelled",
                now_ns=BASE_NS + 50,
            )
            self.assertEqual(cancelled.status, "cancelled")
            self.assertEqual(cancelled.reserved_cash, D("0"))
            ledger = engine.load_entity_ledger("paper_main")
            self.assertEqual(ledger.sub_accounts["sub_a"].reserved_cash, D("0"))
            self.assertEqual(ledger.verify_invariant(), D("99999.20"))

            # Order #2 (10,000 buy <= remaining 11,000 daily buy budget) now succeeds.
            order_2 = engine.evaluate_and_reserve(
                PreOrderRequest(
                    tracking_id="trk-order-2",
                    account_id="paper_main",
                    sub_account_id="sub_a",
                    symbol=SYM_A,
                    side="buy",
                    quantity=100,
                    limit_price=D("100.00"),
                    quote_ts_ns=BASE_NS + 60,
                    signal_ts_ns=BASE_NS + 60,
                    now_ns=BASE_NS + 70,
                )
            )
            self.assertTrue(order_2.allowed)

            # Order #3 exceeds max_daily_orders=2!
            order_3 = engine.evaluate_and_reserve(
                PreOrderRequest(
                    tracking_id="trk-order-3",
                    account_id="paper_main",
                    sub_account_id="sub_a",
                    symbol=SYM_A,
                    side="buy",
                    quantity=5,
                    limit_price=D("100.00"),
                    quote_ts_ns=BASE_NS + 80,
                    signal_ts_ns=BASE_NS + 80,
                    now_ns=BASE_NS + 90,
                )
            )
            self.assertFalse(order_3.allowed)
            self.assertEqual(order_3.reason, "child_max_daily_orders_exceeded")


if __name__ == "__main__":
    unittest.main()
