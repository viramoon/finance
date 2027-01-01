"""Synthetic offline verification for Margin/Cash broker valuation and funding reasons."""

from dataclasses import asdict
from decimal import Decimal
from pathlib import Path
import re
from tempfile import TemporaryDirectory
import threading
from types import SimpleNamespace as NS
import unittest

from fertile_finance.domain.accounting import token
from fertile_finance.domain.subaccount_ledger import LedgerError
from fertile_finance.runtime.accounts import ibkr, inputs, report, subaccount_reconcile
from fertile_finance.runtime.subaccount_coordinator import (
    DEFAULT_BROKER_SNAPSHOT_MAX_AGE_MS,
    INITIAL_FUNDING_UNVERIFIED_MESSAGES,
    INITIAL_FUNDING_UNVERIFIED_REASONS,
    CoordinatorError,
    SubAccountCoordinator,
    default_subaccounts_db_path,
)
from fertile_finance.runtime.subaccount_risk import (
    PreOrderRequest,
    RiskError,
    RiskProfile,
)

PAPER_ACCT = "DU" + "TEST901"
LIVE_ACCT = "U" + "7654321"
MODE_ACCT = {"paper": PAPER_ACCT, "live": LIVE_ACCT}
BASE_MS = 1_750_000_000_000
BASE_NS = BASE_MS * 1_000_000


class SyntheticReadOnlyGateway:
    """Offline read-only IB Gateway double emitting exact account valuation tags."""

    readonly = True
    version = 219
    currency: str | None = "USD"
    kind: str | None = "MARGIN"
    net_liquidation: str | None = "142850.37"
    total_cash: str | None = "-38419.63"
    settled_cash: str | None = "-38419.63"
    available_funds: str | None = "64120.50"
    excess_liquidity: str | None = "59800.25"
    unrealized_pnl: str | None = "11250.00"
    init_margin_req: str | None = "41200.00"
    cash_balance: str | None = None
    account_ready: str | None = "true"
    foreign = False
    open_orders = 0
    holdings: tuple[tuple[int, str, str], ...] = ()

    def __init__(self, wrapper):
        self.wrapper = wrapper
        self.stop = threading.Event()

    def connect(self, host, port, client):
        if host != "127.0.0.1" or client not in (97, 98):
            raise AssertionError("unexpected endpoint")
        self.name = {4002: PAPER_ACCT, 4001: LIVE_ACCT}[port]
        self.wrapper.managedAccounts(self.name)
        self.wrapper.nextValidId(1)

    def run(self):
        self.stop.wait(3)

    def disconnect(self):
        self.stop.set()

    def serverVersion(self):
        return self.version

    def reqConfigProtoBuf(self, query):
        settings = NS(
            HasField=lambda key: key == "readOnlyApi",
            readOnlyApi=self.readonly,
        )
        self.wrapper.configResponseProtoBuf(
            NS(reqId=query.reqId, api=NS(settings=settings))
        )

    def reqExecutions(self, request, query):
        if query.acctCode != self.name:
            raise AssertionError("wrong account")
        self.wrapper.execDetailsEnd(request)

    def reqAllOpenOrders(self):
        for idx in range(self.open_orders):
            self.wrapper.openOrder(
                idx + 1,
                None,
                NS(account=self.name, clientId=0),
                None,
            )
        self.wrapper.openOrderEnd()

    def reqAccountSummary(self, req_id, _names, _tags):
        if self.kind is not None:
            self.wrapper.accountSummary(req_id, self.name, "AccountType", self.kind, "")
        if self.settled_cash is not None and self.currency is not None:
            self.wrapper.accountSummary(
                req_id, self.name, "SettledCash", self.settled_cash, self.currency
            )
        if self.excess_liquidity is not None and self.currency is not None:
            self.wrapper.accountSummary(
                req_id,
                self.name,
                "ExcessLiquidity",
                self.excess_liquidity,
                self.currency,
            )
        self.wrapper.accountSummaryEnd(req_id)

    def reqAccountUpdates(self, enabled, account):
        if enabled is not True or account != self.name:
            raise AssertionError("wrong account")
        emit = self.wrapper.updateAccountValue
        if self.currency is not None:
            emit("Currency", self.currency, "BASE", account)
        if self.kind is not None:
            emit("AccountType", self.kind, "", account)
        if self.account_ready is not None:
            emit("AccountReady", self.account_ready, "", account)
        ccy = self.currency or "BASE"
        for tag, raw in (
            ("NetLiquidation", self.net_liquidation),
            ("TotalCashValue", self.total_cash),
            ("SettledCash", self.settled_cash),
            ("AvailableFunds", self.available_funds),
            ("ExcessLiquidity", self.excess_liquidity),
            ("UnrealizedPnL", self.unrealized_pnl),
            ("InitMarginReq", self.init_margin_req),
            ("CashBalance", self.cash_balance),
        ):
            if raw is not None:
                emit(tag, raw, ccy, account)
        if self.foreign:
            emit("CashBalance", "25.50", "EUR", account)
        for con_id, sym, qty in self.holdings:
            contract = NS(
                secType="STK",
                conId=con_id,
                symbol=sym,
                localSymbol=sym,
                currency=self.currency or "USD",
                multiplier="",
            )
            self.wrapper.updatePortfolio(
                contract,
                Decimal(qty),
                "181.25",
                "90625.00",
                "160.00",
                "10625.00",
                "0",
                account,
            )
        self.wrapper.accountDownloadEnd(account)


def make_sdk(**overrides):
    return (
        object,
        type("SyntheticReader", (SyntheticReadOnlyGateway,), overrides),
        NS,
        NS,
    )


def sample_profile(profile_id: str, cap: str) -> RiskProfile:
    cap_dec = Decimal(cap)
    return RiskProfile(
        risk_profile_id=profile_id,
        version=1,
        max_order_notional=cap_dec,
        max_symbol_notional=cap_dec,
        max_symbol_weight=Decimal("1"),
        max_gross_exposure=cap_dec,
        max_daily_buy_notional=cap_dec,
        max_daily_orders=10,
        max_daily_loss=cap_dec,
        max_drawdown_bps=Decimal("2000"),
        max_quote_age_ns=10_000_000_000,
        max_signal_age_ns=60_000_000_000,
    )


class MarginBrokerValuationTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.db_path = default_subaccounts_db_path(self.root)
        self.coord = SubAccountCoordinator(self.db_path)
        self.addCleanup(self.coord.close)

    def test_reason_messages_are_web_safe_ascii_and_free_of_account_numbers(self):
        safe_pattern = re.compile(r"^[A-Za-z0-9][A-Za-z0-9_./:@ -]{0,77}$")
        self.assertGreaterEqual(len(INITIAL_FUNDING_UNVERIFIED_REASONS), 14)
        for code, msg in INITIAL_FUNDING_UNVERIFIED_MESSAGES.items():
            self.assertRegex(code, r"^[a-z][a-z0-9_]{2,47}$")
            self.assertIsNotNone(safe_pattern.fullmatch(msg), f"unsafe message: {msg}")
            self.assertNotRegex(msg, r"(?i)\bD?U[0-9]{4,}\b")

    def test_margin_positive_nlv_with_negative_cash_never_seeds_allocatable_capital(
        self,
    ):
        sdk = make_sdk(
            holdings=((1001, "AAPL", "500"), (1002, "MSFT", "250")),
        )
        evidence = ibkr.onboarding("live", LIVE_ACCT, timeout=1, sdk=sdk)
        self.assertIsNone(evidence.verified_capital)
        self.assertEqual(evidence.account_type, "margin")
        self.assertEqual(evidence.currency, "USD")
        self.assertEqual(evidence.unverified_reason, "account_type_not_cash")
        self.assertEqual(evidence.equity, Decimal("142850.37"))
        self.assertEqual(evidence.cash, Decimal("-38419.63"))
        self.assertEqual(evidence.settled_cash, Decimal("-38419.63"))
        self.assertEqual(evidence.available, Decimal("64120.50"))
        self.assertEqual(evidence.excess_liquidity, Decimal("59800.25"))
        self.assertEqual(evidence.unrealized_pnl, Decimal("11250.00"))
        self.assertEqual(evidence.position_count, 2)
        self.assertEqual(evidence.open_order_count, 0)
        self.assertNotIn(LIVE_ACCT, str(asdict(evidence)))

        plan = inputs.Account("live_margin", "ibkr", "live", "margin", "USD")
        batch = ibkr.read(plan, BASE_MS, account=LIVE_ACCT, sdk=sdk, timeout=1)
        self.assertEqual(batch.balance.equity, Decimal("142850.37"))
        self.assertEqual(batch.balance.cash, Decimal("-38419.63"))
        self.assertEqual(batch.balance.settled_cash, Decimal("-38419.63"))
        self.assertEqual(batch.balance.available, Decimal("64120.50"))
        self.assertEqual(batch.balance.excess_liquidity, Decimal("59800.25"))
        summary, _ = report.project(
            plan,
            batch.balance,
            [(BASE_MS, batch.balance.equity, batch.balance.unrealized)],
            [],
            [],
            NS(matches=[], issues={}, differences={}, expected={}, pending={}),
            [],
            None,
            set(),
            BASE_MS,
        )
        self.assertEqual(summary["equity"], "142850.37")
        self.assertEqual(summary["cash"], "-38419.63")
        self.assertEqual(summary["settled_cash"], "-38419.63")
        self.assertEqual(summary["margin_available"], "64120.5")
        self.assertEqual(summary["excess_liquidity"], "59800.25")

        stamped = ibkr.Evidence(**{**asdict(evidence), "at_ms": BASE_MS})
        alias, ready = self.coord.onboard_ibkr_evidence(
            stamped, evidence_digest="a" * 64, now_ns=BASE_NS
        )
        self.assertFalse(ready)
        self.assertNotIn(LIVE_ACCT.lower(), alias.lower())

        inspected = self.coord.inspect_entity_broker_valuation(
            alias, now_ns=BASE_NS + 10_000_000_000
        )
        self.assertEqual(inspected.verified_capital, Decimal("0"))
        self.assertEqual(inspected.allocated_capital, Decimal("0"))
        self.assertEqual(inspected.unallocated_cash, Decimal("0"))
        self.assertFalse(inspected.execution_enabled)
        self.assertEqual(inspected.freshness, "fresh")
        self.assertTrue(inspected.complete)
        self.assertEqual(inspected.missing_fields, ())
        self.assertEqual(inspected.account_type, "margin")
        self.assertEqual(inspected.base_currency, "USD")
        self.assertEqual(inspected.net_liquidation, Decimal("142850.37"))
        self.assertEqual(inspected.cash_balance, Decimal("-38419.63"))
        self.assertEqual(inspected.settled_cash, Decimal("-38419.63"))
        self.assertEqual(inspected.available_funds, Decimal("64120.50"))
        self.assertEqual(inspected.excess_liquidity, Decimal("59800.25"))
        self.assertEqual(inspected.unrealized_pnl, Decimal("11250"))
        self.assertEqual(inspected.position_count, 2)
        self.assertEqual(inspected.open_order_count, 0)
        self.assertEqual(inspected.initial_funding_status, "unverified")
        self.assertFalse(inspected.initial_funding_verified)
        self.assertEqual(inspected.initial_funding_reason, "account_type_not_cash")
        self.assertTrue(inspected.invariant_holds)
        self.assertEqual(inspected.internal_tree_status, "zero_capital_placeholder")
        self.assertFalse(inspected.broker_reconciled)
        self.assertEqual(inspected.broker_status, "unverified_funding")

        # Attempting to allocate Margin NLV into a strategy subaccount must fail with over_allocation.
        with self.assertRaises(LedgerError):
            self.coord.allocate_fixed(alias, {"alpha": "1000"}, now_ns=BASE_NS)

        # Zero-cash reconciliation and quarantine ack cannot promote unverified funding to clean.
        rec = self.coord.risk_engine.reconcile_entity(
            alias, broker_cash="0", broker_positions={}, now_ns=BASE_NS
        )
        self.assertFalse(rec.is_clean)
        self.assertIn("initial_funding_unverified", rec.reasons)
        ro_rec = subaccount_reconcile.reconcile_subaccount_entity(
            self.db_path,
            alias,
            broker_cash="0",
            broker_positions={},
            persist_status=False,
            now_ns=BASE_NS,
        )
        self.assertFalse(ro_rec.is_clean)
        self.assertIn("initial_funding_unverified", ro_rec.broker_report.reasons)
        with self.assertRaises(RiskError) as ctx:
            self.coord.risk_engine.acknowledge_external_and_reconciliation(
                alias, operator="ops_admin", now_ns=BASE_NS
            )
        self.assertEqual(ctx.exception.code, "initial_funding_unverified")

    def test_negative_net_liquidation_is_preserved_without_zero_clamping(self):
        alias, ready = self.coord.onboard_ibkr(
            environment="paper",
            subject=token("ibkr", PAPER_ACCT),
            currency="USD",
            verified_capital=None,
            evidence_digest="b" * 64,
            account_type="margin",
            net_liquidation="-9412.88",
            cash_balance="-52100.04",
            settled_cash="-52100.04",
            available_funds="-12300.00",
            excess_liquidity="-15000.50",
            unrealized_pnl="-18900.12",
            position_count=1,
            open_order_count=0,
            as_of_ms=BASE_MS,
            unverified_reason="account_type_not_cash",
            now_ns=BASE_NS,
        )
        self.assertFalse(ready)
        inspected = self.coord.inspect_entity_broker_valuation(alias, now_ns=BASE_NS)
        self.assertEqual(inspected.net_liquidation, Decimal("-9412.88"))
        self.assertEqual(inspected.cash_balance, Decimal("-52100.04"))
        self.assertEqual(inspected.settled_cash, Decimal("-52100.04"))
        self.assertEqual(inspected.available_funds, Decimal("-12300"))
        self.assertEqual(inspected.excess_liquidity, Decimal("-15000.5"))
        self.assertEqual(inspected.unrealized_pnl, Decimal("-18900.12"))
        self.assertEqual(inspected.verified_capital, Decimal("0"))
        self.assertEqual(inspected.freshness, "fresh")

    def test_missing_incomplete_stale_and_true_zero_snapshots_are_distinct(self):
        # 1. Missing snapshot
        missing_alias, _ = self.coord.onboard_ibkr(
            environment="paper",
            subject="1" * 32,
            currency="USD",
            verified_capital=None,
            evidence_digest="c" * 64,
            now_ns=BASE_NS,
        )
        missing_view = self.coord.inspect_entity_broker_valuation(
            missing_alias, now_ns=BASE_NS
        )
        self.assertEqual(missing_view.freshness, "missing")
        self.assertFalse(missing_view.complete)
        self.assertIsNone(missing_view.as_of_ms)
        self.assertIsNone(missing_view.net_liquidation)
        self.assertEqual(missing_view.initial_funding_reason, "snapshot_missing")

        # 2. Incomplete snapshot (missing account_type and excess_liquidity)
        inc_view = self.coord.record_broker_valuation_snapshot(
            missing_alias,
            as_of_ms=BASE_MS,
            account_type="unknown",
            base_currency="USD",
            net_liquidation="500",
            cash_balance="500",
            available_funds="500",
            now_ns=BASE_NS,
        )
        self.assertEqual(inc_view.freshness, "fresh")
        self.assertFalse(inc_view.complete)
        self.assertEqual(inc_view.missing_fields, ("account_type", "excess_liquidity"))
        self.assertEqual(inc_view.initial_funding_reason, "snapshot_incomplete")

        # 3. Complete Cash snapshot that later becomes stale
        complete_view = self.coord.record_broker_valuation_snapshot(
            missing_alias,
            as_of_ms=BASE_MS + 1_000,
            account_type="cash",
            base_currency="USD",
            net_liquidation="500",
            cash_balance="500",
            available_funds="500",
            excess_liquidity="500",
            now_ns=BASE_NS + 1_000_000_000,
        )
        self.assertTrue(complete_view.complete)
        stale_now_ns = (
            BASE_MS + 1_000 + DEFAULT_BROKER_SNAPSHOT_MAX_AGE_MS + 1
        ) * 1_000_000
        stale_view = self.coord.inspect_entity_broker_valuation(
            missing_alias, now_ns=stale_now_ns
        )
        self.assertEqual(stale_view.freshness, "stale")
        self.assertEqual(stale_view.net_liquidation, Decimal("500"))
        self.assertEqual(stale_view.initial_funding_reason, "snapshot_stale")

        # Regressed timestamp and float inputs are rejected.
        with self.assertRaises(CoordinatorError) as reg_err:
            self.coord.record_broker_valuation_snapshot(
                missing_alias,
                as_of_ms=BASE_MS,
                account_type="cash",
                base_currency="USD",
                net_liquidation="500",
                now_ns=stale_now_ns,
            )
        self.assertEqual(reg_err.exception.code, "regressed_broker_snapshot")
        with self.assertRaises(TypeError):
            self.coord.record_broker_valuation_snapshot(
                missing_alias,
                as_of_ms=BASE_MS + 5_000,
                net_liquidation=100.5,  # type: ignore[arg-type]
                now_ns=stale_now_ns,
            )

        # 4. True zero fresh snapshot
        zero_sdk = make_sdk(
            kind="CASH",
            net_liquidation="0",
            total_cash="0",
            settled_cash="0",
            available_funds="0",
            excess_liquidity="0",
            unrealized_pnl="0",
            init_margin_req="0",
        )
        zero_ev = ibkr.onboarding("paper", PAPER_ACCT, timeout=1, sdk=zero_sdk)
        self.assertIsNone(zero_ev.verified_capital)
        self.assertEqual(zero_ev.unverified_reason, "zero_cash_balance")
        zero_stamped = ibkr.Evidence(**{**asdict(zero_ev), "at_ms": BASE_MS})
        zero_alias, zero_ready = self.coord.onboard_ibkr_evidence(
            zero_stamped, evidence_digest="d" * 64, now_ns=BASE_NS
        )
        self.assertFalse(zero_ready)
        zero_view = self.coord.inspect_entity_broker_valuation(
            zero_alias, now_ns=BASE_NS
        )
        self.assertEqual(zero_view.freshness, "fresh")
        self.assertTrue(zero_view.complete)
        self.assertEqual(zero_view.net_liquidation, Decimal("0"))
        self.assertEqual(zero_view.cash_balance, Decimal("0"))
        self.assertEqual(zero_view.available_funds, Decimal("0"))
        self.assertEqual(zero_view.excess_liquidity, Decimal("0"))
        self.assertEqual(zero_view.initial_funding_reason, "zero_cash_balance")

    def test_cash_verified_onboarding_reconciliation_and_all_unverified_classifications(
        self,
    ):
        cash_sdk = make_sdk(
            kind="CASH",
            net_liquidation="85000.50",
            total_cash="85000.50",
            settled_cash="85000.50",
            available_funds="85000.50",
            excess_liquidity="85000.50",
            unrealized_pnl="0",
            init_margin_req="0",
        )
        ev = ibkr.onboarding("paper", PAPER_ACCT, timeout=1, sdk=cash_sdk)
        self.assertEqual(ev.verified_capital, Decimal("85000.50"))
        self.assertIsNone(ev.unverified_reason)

        stamped = ibkr.Evidence(**{**asdict(ev), "at_ms": BASE_MS})
        alias, ready = self.coord.onboard_ibkr_evidence(
            stamped, evidence_digest="e" * 64, now_ns=BASE_NS
        )
        self.assertTrue(ready)
        view = self.coord.inspect_entity_broker_valuation(alias, now_ns=BASE_NS)
        self.assertEqual(view.verified_capital, Decimal("85000.50"))
        self.assertTrue(view.initial_funding_verified)
        self.assertEqual(view.initial_funding_status, "verified")
        self.assertIsNone(view.initial_funding_reason)
        self.assertEqual(view.internal_tree_status, "balanced")
        self.assertTrue(view.broker_reconciled)
        self.assertEqual(view.broker_status, "reconciled")

        # External cash drift in fresh broker snapshot surfaces broker discrepancy while tree stays balanced.
        drifted = self.coord.record_broker_valuation_snapshot(
            alias,
            as_of_ms=BASE_MS + 5_000,
            account_type="cash",
            base_currency="USD",
            net_liquidation="84000.50",
            cash_balance="84000.50",
            settled_cash="84000.50",
            available_funds="84000.50",
            excess_liquidity="84000.50",
            position_count=0,
            now_ns=BASE_NS + 5_000_000_000,
        )
        self.assertTrue(drifted.invariant_holds)
        self.assertEqual(drifted.internal_tree_status, "balanced")
        self.assertFalse(drifted.broker_reconciled)
        self.assertEqual(drifted.broker_status, "discrepancy")

        # Exhaustively verify every remaining _classify_initial_funding branch.
        base_cash = dict(
            kind="CASH",
            net_liquidation="1000",
            total_cash="1000",
            settled_cash="1000",
            available_funds="1000",
            excess_liquidity="1000",
            unrealized_pnl="0",
            init_margin_req="0",
        )
        cases = [
            (dict(version=218), "read_only_unverified"),
            (dict(currency="CAD"), "non_usd_base_currency"),
            (dict(kind="MARGIN"), "account_type_not_cash"),
            (dict(kind="INDIVIDUAL"), "snapshot_incomplete"),
            (dict(settled_cash=None), "snapshot_incomplete"),
            (dict(account_ready="false"), "account_not_ready"),
            (dict(foreign=True), "foreign_currency_balance_present"),
            (dict(holdings=((101, "SPY", "10"),)), "existing_positions_present"),
            (dict(open_orders=1), "open_orders_present"),
            (dict(init_margin_req="50"), "margin_requirement_present"),
            (
                dict(
                    net_liquidation="-10",
                    total_cash="-10",
                    settled_cash="-10",
                    available_funds="-10",
                ),
                "negative_cash_balance",
            ),
            (dict(settled_cash="950"), "cash_balances_unsettled_or_divergent"),
        ]
        for extra, expected_reason in cases:
            with self.subTest(expected_reason=expected_reason, extra=extra):
                facts = ibkr.onboarding(
                    "paper",
                    PAPER_ACCT,
                    timeout=1,
                    sdk=make_sdk(**{**base_cash, **extra}),
                )
                self.assertIsNone(facts.verified_capital)
                self.assertEqual(facts.unverified_reason, expected_reason)

    def test_paper_and_live_channels_isolate_snapshots_and_refresh_preserves_allocations(
        self,
    ):
        paper_alias, paper_ready = self.coord.onboard_ibkr(
            environment="paper",
            subject=token("ibkr", PAPER_ACCT),
            currency="USD",
            verified_capital=None,
            evidence_digest="1" * 64,
            account_type="margin",
            net_liquidation="210500.25",
            cash_balance="-45000.75",
            settled_cash="-45000.75",
            available_funds="92000.00",
            excess_liquidity="88000.00",
            position_count=3,
            open_order_count=0,
            as_of_ms=BASE_MS,
            unverified_reason="account_type_not_cash",
            now_ns=BASE_NS,
        )
        live_alias, live_ready = self.coord.onboard_ibkr(
            environment="live",
            subject=token("ibkr", LIVE_ACCT),
            currency="USD",
            verified_capital="100000",
            evidence_digest="2" * 64,
            account_type="cash",
            net_liquidation="100000",
            cash_balance="100000",
            settled_cash="100000",
            available_funds="100000",
            excess_liquidity="100000",
            position_count=0,
            open_order_count=0,
            as_of_ms=BASE_MS,
            now_ns=BASE_NS,
        )
        self.assertFalse(paper_ready)
        self.assertTrue(live_ready)
        self.assertNotEqual(paper_alias, live_alias)

        self.coord.allocate_fixed(
            live_alias,
            {"alpha": "60000", "beta": "30000"},
            now_ns=BASE_NS + 1_000_000_000,
        )

        # Reconnect / snapshot refresh on both channels must neither overwrite allocations nor enable trading.
        same_live, still_ready = self.coord.onboard_ibkr(
            environment="live",
            subject=token("ibkr", LIVE_ACCT),
            currency="USD",
            verified_capital="125000",
            evidence_digest="3" * 64,
            account_type="cash",
            net_liquidation="100000",
            cash_balance="100000",
            settled_cash="100000",
            available_funds="100000",
            excess_liquidity="100000",
            position_count=0,
            open_order_count=0,
            as_of_ms=BASE_MS + 60_000,
            now_ns=BASE_NS + 60_000_000_000,
        )
        self.assertEqual((same_live, still_ready), (live_alias, True))

        same_paper, paper_still_unverified = self.coord.onboard_ibkr(
            environment="paper",
            subject=token("ibkr", PAPER_ACCT),
            currency="USD",
            verified_capital=None,
            evidence_digest="4" * 64,
            account_type="margin",
            net_liquidation="215000.00",
            cash_balance="-44500.00",
            settled_cash="-44500.00",
            available_funds="95000.00",
            excess_liquidity="91000.00",
            position_count=3,
            open_order_count=0,
            as_of_ms=BASE_MS + 60_000,
            unverified_reason="account_type_not_cash",
            now_ns=BASE_NS + 60_000_000_000,
        )
        self.assertEqual((same_paper, paper_still_unverified), (paper_alias, False))

        paper_view = self.coord.inspect_entity_broker_valuation(
            paper_alias, now_ns=BASE_NS + 60_000_000_000
        )
        live_view = self.coord.inspect_entity_broker_valuation(
            live_alias, now_ns=BASE_NS + 60_000_000_000
        )
        self.assertEqual(paper_view.environment, "paper")
        self.assertEqual(paper_view.net_liquidation, Decimal("215000"))
        self.assertEqual(paper_view.cash_balance, Decimal("-44500"))
        self.assertEqual(paper_view.verified_capital, Decimal("0"))
        self.assertFalse(paper_view.initial_funding_verified)
        self.assertFalse(paper_view.execution_enabled)

        self.assertEqual(live_view.environment, "live")
        self.assertEqual(live_view.verified_capital, Decimal("100000"))
        self.assertEqual(live_view.allocated_capital, Decimal("90000"))
        self.assertEqual(live_view.unallocated_cash, Decimal("10000"))
        self.assertTrue(live_view.initial_funding_verified)
        self.assertTrue(live_view.broker_reconciled)
        self.assertFalse(live_view.execution_enabled)

        ledger = self.coord.risk_engine.load_entity_ledger(live_alias)
        self.assertEqual(
            ledger.sub_accounts["alpha"].allocated_capital, Decimal("60000")
        )
        self.assertEqual(
            ledger.sub_accounts["beta"].allocated_capital, Decimal("30000")
        )
        self.assertFalse(
            self.coord.risk_engine._conn.execute(
                "SELECT 1 FROM entity_live_grants"
            ).fetchone()
        )

        # Even if switches were forced on in SQLite, RiskEngine pre-order evaluation blocks Margin placeholder
        # with explicit initial_funding_unverified reason.
        self.coord.register_sub_account(paper_alias, "obs", now_ns=BASE_NS)
        parent_prof = sample_profile("p_prof", "1000")
        child_prof = sample_profile("c_prof", "1000")
        self.coord.risk_engine.register_risk_profile(parent_prof, now_ns=BASE_NS)
        self.coord.risk_engine.register_risk_profile(child_prof, now_ns=BASE_NS)
        with self.coord.risk_engine._immediate_tx() as db:
            db.execute(
                """UPDATE entity_accounts
                      SET execution_enabled = 1,
                          risk_profile_id = ?, risk_profile_version = 1, risk_profile_digest = ?
                    WHERE account_id = ?""",
                (parent_prof.risk_profile_id, parent_prof.digest, paper_alias),
            )
            db.execute(
                """UPDATE virtual_sub_accounts
                      SET execution_enabled = 1,
                          risk_profile_id = ?, risk_profile_version = 1, risk_profile_digest = ?
                    WHERE account_id = ? AND sub_account_id = 'obs'""",
                (child_prof.risk_profile_id, child_prof.digest, paper_alias),
            )
        decision = self.coord.risk_engine.evaluate_and_reserve(
            PreOrderRequest(
                tracking_id="trk_margin_block_1",
                account_id=paper_alias,
                sub_account_id="obs",
                symbol="AAPL.NASDAQ",
                side="buy",
                quantity=1,
                limit_price="100",
                signal_ts_ns=BASE_NS,
                quote_ts_ns=BASE_NS,
                mark_prices={"AAPL.NASDAQ": "100"},
                now_ns=BASE_NS,
            )
        )
        self.assertFalse(decision.allowed)
        self.assertEqual(decision.reason, "initial_funding_unverified")


if __name__ == "__main__":
    unittest.main()
