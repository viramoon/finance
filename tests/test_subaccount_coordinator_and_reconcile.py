"""Offline synthetic Stage D tests for Multi-Sub-Account Execution Coordinator and Reconciliation.

Covers:
- 100,000 -> 60,000 + 30,000 + 10,000 conservation & 95,000 + 10,000 over-allocation rejection
- Default disabled/signal_only modes across Paper & Live, restart & reconnect keeping execution off
- Paper ON while Live OFF -> Live submitted orders == 0
- Concurrent isolated Paper Strategy A + Live Strategy B doubles with zero cross-talk
- Same-symbol same-side aggregation, whole-share partial fill apportionment, and exact-cent/sub-cent fee conservation
- Same-symbol opposite-direction conflict deferral ("opposite_direction_conflict_deferred") without internal crossing
- External manual trade & unknown open order quarantine into external_unassigned
- 3-tier stop_new_orders fences (sub_account / entity / global) preserving open orders & positions
- Safe strategy switch FSM (pausing_old_binding -> in-flight guard -> retain_legacy vs transfer_to_new_binding, quota & timestamp preservation)
- Pre-send re-verification, cancel race guard, and disconnect read-before-retry (reconcile_open_orders)
- Both paper-*.sqlite3 and live-*.sqlite3 reconciliation + 5-bucket attribution with "unknown" marking
"""

from contextlib import closing
from decimal import Decimal as D
from hashlib import sha256
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import threading
import time
import unittest

from fertile_finance.domain.accounting import Fill, Instrument, Position
from fertile_finance.domain.subaccount_ledger import OverAllocationError
from fertile_finance.runtime.accounts.subaccount_reconcile import (
    build_attribution_breakdown,
    reconcile_channel_execution_ledger,
    reconcile_data_root_subaccounts,
    reconcile_subaccount_entity,
)
from fertile_finance.runtime.execution import initialize as init_execution_db
from fertile_finance.runtime.execution_checks import order_key
from fertile_finance.runtime.subaccount_coordinator import (
    BrokerFillFact,
    BrokerOpenOrderFact,
    CoordinatorError,
    IsolatedBrokerTestDouble,
    QuoteSnapshot,
    SubAccountCoordinator,
    SubAccountTargetIntent,
    apportion_broker_fee,
    apportion_whole_shares,
    default_subaccounts_db_path,
)
from fertile_finance.runtime.subaccount_risk import RiskProfile

SYM_A = "SYN.XNYS"
SYM_B = "ALT.XNAS"
DIGEST_A = "a" * 64
DIGEST_B = "b" * 64
DIGEST_C = "c" * 64
PREFLIGHT_DIGEST = "d" * 64
AT_MS = 1_700_000_000_000


def _parent_profile(
    profile_id: str = "parent-main",
    version: int = 1,
    max_cap: str = "85000",
) -> RiskProfile:
    cap = D(max_cap)
    return RiskProfile(
        risk_profile_id=profile_id,
        version=version,
        max_order_notional=min(D("50000"), cap),
        max_symbol_notional=min(D("60000"), cap),
        max_symbol_weight=D("0.75"),
        max_gross_exposure=cap,
        max_daily_buy_notional=cap,
        max_daily_orders=30,
        max_daily_loss=min(D("10000"), cap),
        max_drawdown_bps=D("1000"),
        max_quote_age_ns=5_000_000_000,
        max_signal_age_ns=120_000_000_000,
    )


def _child_profile(
    profile_id: str,
    alloc: str,
    version: int = 1,
) -> RiskProfile:
    cap = D(alloc)
    return RiskProfile(
        risk_profile_id=profile_id,
        version=version,
        max_order_notional=min(cap, D("30000")),
        max_symbol_notional=cap,
        max_symbol_weight=D("0.75"),
        max_gross_exposure=cap,
        max_daily_buy_notional=cap,
        max_daily_orders=12,
        max_daily_loss=cap / D(10),
        max_drawdown_bps=D("600"),
        max_quote_age_ns=3_000_000_000,
        max_signal_age_ns=60_000_000_000,
    )


def _quote(symbol: str, price: str, ts_ns: int) -> QuoteSnapshot:
    px = D(price)
    return QuoteSnapshot(
        symbol=symbol,
        bid=px - D("0.05"),
        ask=px,
        bid_size=500,
        ask_size=500,
        observed_ns=ts_ns,
    )


class SubAccountCoordinatorAndReconcileTests(unittest.TestCase):
    def test_100k_allocation_over_allocation_rejection_and_float_rejection(
        self,
    ) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            db_path = default_subaccounts_db_path(root)
            with SubAccountCoordinator(db_path) as coord:
                coord.register_entity_account(
                    "paper_main",
                    environment="paper",
                    currency="USD",
                    verified_capital="100000.00",
                )
                with self.assertRaises(OverAllocationError):
                    coord.allocate_fixed(
                        "paper_main",
                        {"sub_a": "95000.00", "sub_b": "10000.00"},
                    )
                with self.assertRaises(TypeError):
                    coord.allocate_fixed("paper_main", {"sub_a": 60000.0})  # type: ignore[dict-item]

                ledger = coord.allocate_fixed(
                    "paper_main",
                    {"sub_a": "60000.00", "sub_b": "30000.00"},
                )
                self.assertEqual(
                    ledger.sub_accounts["sub_a"].allocated_capital, D("60000.00")
                )
                self.assertEqual(
                    ledger.sub_accounts["sub_b"].allocated_capital, D("30000.00")
                )
                self.assertEqual(ledger.unallocated_cash, D("10000.00"))
                self.assertFalse(ledger.execution_enabled)
                self.assertFalse(ledger.sub_accounts["sub_a"].execution_enabled)
                self.assertFalse(ledger.sub_accounts["sub_b"].execution_enabled)

            rec = reconcile_subaccount_entity(
                db_path,
                "paper_main",
                broker_cash="100000.00",
                broker_positions={},
                broker_cost_basis="0",
            )
            self.assertTrue(rec.is_clean)
            self.assertTrue(rec.conservation_holds)
            self.assertEqual(rec.sub_accounts_cash_plus_cost, D("90000.00"))
            self.assertEqual(rec.unallocated_cash, D("10000.00"))
            self.assertEqual(rec.entity_cash_plus_cost, D("100000.00"))

    def test_default_off_paper_on_live_zero_orders_and_restart_disarms(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            db_path = default_subaccounts_db_path(root)
            now_ns = time.time_ns()

            paper_double = IsolatedBrokerTestDouble(
                account_id="paper_acct", environment="paper"
            )
            live_double = IsolatedBrokerTestDouble(
                account_id="live_acct",
                environment="live",
                read_only_market_gateway=True,
            )
            q_a = _quote(SYM_A, "100.00", now_ns)
            paper_double.set_quote(q_a)
            live_double.set_quote(q_a)

            with SubAccountCoordinator(db_path) as coord:
                coord.register_entity_account(
                    "paper_acct",
                    environment="paper",
                    currency="USD",
                    verified_capital="100000",
                )
                coord.register_entity_account(
                    "live_acct",
                    environment="live",
                    currency="USD",
                    verified_capital="100000",
                )
                coord.attach_venue_adapter("paper_acct", paper_double)
                coord.attach_venue_adapter("live_acct", live_double)

                coord.register_sub_account(
                    "paper_acct",
                    "strat_a",
                    allocated_capital="60000",
                    strategy_id="alpha.paper",
                    strategy_version="1.0.0",
                    strategy_digest=DIGEST_A,
                    now_ns=now_ns,
                )
                coord.register_sub_account(
                    "live_acct",
                    "strat_b",
                    allocated_capital="60000",
                    strategy_id="beta.live",
                    strategy_version="1.0.0",
                    strategy_digest=DIGEST_B,
                    now_ns=now_ns,
                )
                coord.bind_entity_risk_profile(
                    "paper_acct", _parent_profile("p-paper"), now_ns=now_ns
                )
                coord.bind_subaccount_risk_profile(
                    "paper_acct",
                    "strat_a",
                    _child_profile("c-paper", "60000"),
                    now_ns=now_ns,
                )
                coord.bind_entity_risk_profile(
                    "live_acct", _parent_profile("p-live"), now_ns=now_ns
                )
                coord.bind_subaccount_risk_profile(
                    "live_acct",
                    "strat_b",
                    _child_profile("c-live", "60000"),
                    now_ns=now_ns,
                )

                # Strategy catalog sync never enables execution.
                coord.sync_strategy_catalog(
                    [("alpha.paper", "1.0.0", DIGEST_A)], now_ns=now_ns
                )

                # Default signal_only: both Paper and Live submit 0 orders!
                rep_p0 = coord.coordinate_cycle(
                    "paper_acct",
                    [
                        SubAccountTargetIntent(
                            sub_account_id="strat_a",
                            symbol=SYM_A,
                            target_shares=10,
                            signal_ts_ns=now_ns,
                        )
                    ],
                    {SYM_A: q_a},
                    now_ns=now_ns + 10,
                )
                rep_l0 = coord.coordinate_cycle(
                    "live_acct",
                    [
                        SubAccountTargetIntent(
                            sub_account_id="strat_b",
                            symbol=SYM_A,
                            target_shares=10,
                            signal_ts_ns=now_ns,
                        )
                    ],
                    {SYM_A: q_a},
                    now_ns=now_ns + 10,
                )
                self.assertEqual(rep_p0.submitted_broker_order_count, 0)
                self.assertEqual(rep_l0.submitted_broker_order_count, 0)
                self.assertEqual(rep_p0.outcomes[0].outcome, "signal_only")
                self.assertEqual(rep_l0.outcomes[0].outcome, "signal_only")
                self.assertEqual(len(paper_double.submitted_orders), 0)
                self.assertEqual(len(live_double.submitted_orders), 0)

                # Enabling Paper while Live stays closed -> Paper orders == 1, Live orders == 0!
                coord.set_entity_execution_mode(
                    "paper_acct", "execution_enabled", now_ns=now_ns + 20
                )
                coord.set_subaccount_execution_mode(
                    "paper_acct",
                    "strat_a",
                    "execution_enabled",
                    now_ns=now_ns + 20,
                )
                rep_p1 = coord.coordinate_cycle(
                    "paper_acct",
                    [
                        SubAccountTargetIntent(
                            sub_account_id="strat_a",
                            symbol=SYM_A,
                            target_shares=10,
                            signal_ts_ns=now_ns + 30,
                        )
                    ],
                    {SYM_A: q_a},
                    now_ns=now_ns + 40,
                )
                rep_l1 = coord.coordinate_cycle(
                    "live_acct",
                    [
                        SubAccountTargetIntent(
                            sub_account_id="strat_b",
                            symbol=SYM_A,
                            target_shares=10,
                            signal_ts_ns=now_ns + 30,
                        )
                    ],
                    {SYM_A: q_a},
                    now_ns=now_ns + 40,
                )
                self.assertEqual(rep_p1.submitted_broker_order_count, 1)
                self.assertEqual(rep_l1.submitted_broker_order_count, 0)
                self.assertEqual(len(paper_double.submitted_orders), 1)
                self.assertEqual(len(live_double.submitted_orders), 0)

                # Live refuses execution_enabled without preflight + temporary Live grant.
                with self.assertRaises(CoordinatorError) as ctx:
                    coord.set_entity_execution_mode(
                        "live_acct", "execution_enabled", now_ns=now_ns + 50
                    )
                self.assertEqual(ctx.exception.code, "live_preflight_required")

                # Arm Live properly, then verify reconnect & restart disarm execution!
                coord.record_preflight_check(
                    "live_acct",
                    passed=True,
                    preflight_digest=PREFLIGHT_DIGEST,
                    read_only_market_gateway=True,
                    now_ns=now_ns + 60,
                )
                arm_now = time.time_ns()
                coord.authorize_live_execution(
                    "live_acct",
                    operator="ops-admin",
                    issued_ns=arm_now,
                    ttl_ns=600 * 10**9,
                    now_ns=arm_now,
                )
                coord.set_entity_execution_mode(
                    "live_acct", "execution_enabled", now_ns=arm_now
                )
                coord.set_subaccount_execution_mode(
                    "live_acct", "strat_b", "execution_enabled", now_ns=arm_now
                )

                coord.handle_broker_reconnect("live_acct", now_ns=arm_now + 10)
                snap_after_reconnect = coord.risk_engine.inspect_scope_state(
                    "live_acct", "strat_b"
                )
                self.assertFalse(snap_after_reconnect.entity_execution_enabled)
                self.assertFalse(snap_after_reconnect.sub_account_execution_enabled)
                self.assertFalse(snap_after_reconnect.live_authorized)

            # Restarting coordinator disarms Paper too (reset_execution_on_startup=True).
            with SubAccountCoordinator(db_path) as restarted:
                p_snap = restarted.risk_engine.inspect_scope_state(
                    "paper_acct", "strat_a"
                )
                l_snap = restarted.risk_engine.inspect_scope_state(
                    "live_acct", "strat_b"
                )
                self.assertFalse(p_snap.entity_execution_enabled)
                self.assertFalse(p_snap.sub_account_execution_enabled)
                self.assertFalse(l_snap.entity_execution_enabled)
                self.assertFalse(l_snap.sub_account_execution_enabled)

    def test_parallel_isolated_paper_and_live_doubles_zero_crosstalk(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            paper_db = root / "paper-coord.sqlite3"
            live_db = root / "live-coord.sqlite3"
            now_ns = time.time_ns()

            paper_double = IsolatedBrokerTestDouble(
                account_id="paper_iso", environment="paper"
            )
            live_double = IsolatedBrokerTestDouble(
                account_id="live_iso",
                environment="live",
                read_only_market_gateway=True,
            )
            # Non-read-only market gateway on Live is strictly rejected.
            bad_live_double = IsolatedBrokerTestDouble(
                account_id="live_iso",
                environment="live",
                read_only_market_gateway=False,
            )

            with (
                SubAccountCoordinator(paper_db) as p_coord,
                SubAccountCoordinator(live_db) as l_coord,
            ):
                p_coord.register_entity_account(
                    "paper_iso",
                    environment="paper",
                    currency="USD",
                    verified_capital="100000",
                    now_ns=now_ns,
                )
                l_coord.register_entity_account(
                    "live_iso",
                    environment="live",
                    currency="USD",
                    verified_capital="100000",
                    now_ns=now_ns,
                )
                with self.assertRaises(CoordinatorError) as bad_gw:
                    l_coord.attach_venue_adapter("live_iso", bad_live_double)
                self.assertEqual(
                    bad_gw.exception.code, "read_only_market_gateway_required"
                )

                p_coord.attach_venue_adapter("paper_iso", paper_double)
                l_coord.attach_venue_adapter("live_iso", live_double)

                p_coord.register_sub_account(
                    "paper_iso",
                    "strat_a",
                    allocated_capital="50000",
                    strategy_id="strat.a",
                    strategy_version="1.0.0",
                    strategy_digest=DIGEST_A,
                    now_ns=now_ns,
                )
                l_coord.register_sub_account(
                    "live_iso",
                    "strat_b",
                    allocated_capital="50000",
                    strategy_id="strat.b",
                    strategy_version="1.0.0",
                    strategy_digest=DIGEST_B,
                    now_ns=now_ns,
                )
                p_coord.bind_entity_risk_profile(
                    "paper_iso", _parent_profile("p-iso"), now_ns=now_ns
                )
                p_coord.bind_subaccount_risk_profile(
                    "paper_iso",
                    "strat_a",
                    _child_profile("c-iso-a", "50000"),
                    now_ns=now_ns,
                )
                l_coord.bind_entity_risk_profile(
                    "live_iso", _parent_profile("l-iso"), now_ns=now_ns
                )
                l_coord.bind_subaccount_risk_profile(
                    "live_iso",
                    "strat_b",
                    _child_profile("c-iso-b", "50000"),
                    now_ns=now_ns,
                )

                p_coord.set_entity_execution_mode(
                    "paper_iso", "execution_enabled", now_ns=now_ns
                )
                p_coord.set_subaccount_execution_mode(
                    "paper_iso", "strat_a", "execution_enabled", now_ns=now_ns
                )

                arm_ns = time.time_ns()
                l_coord.record_preflight_check(
                    "live_iso",
                    passed=True,
                    preflight_digest=PREFLIGHT_DIGEST,
                    read_only_market_gateway=True,
                    now_ns=arm_ns,
                )
                l_coord.authorize_live_execution(
                    "live_iso",
                    operator="ops-live",
                    issued_ns=arm_ns,
                    ttl_ns=600 * 10**9,
                    now_ns=arm_ns,
                )
                l_coord.set_entity_execution_mode(
                    "live_iso", "execution_enabled", now_ns=arm_ns
                )
                l_coord.set_subaccount_execution_mode(
                    "live_iso", "strat_b", "execution_enabled", now_ns=arm_ns
                )

                q_p = _quote(symbol=SYM_A, price="50.00", ts_ns=arm_ns + 5)
                q_l = _quote(symbol=SYM_B, price="200.00", ts_ns=arm_ns + 5)
                paper_double.set_quote(q_p)
                live_double.set_quote(q_l)

                barrier = threading.Barrier(2)
                errors: list[BaseException] = []

                def run_paper() -> None:
                    try:
                        barrier.wait(timeout=5)
                        rep = p_coord.coordinate_cycle(
                            "paper_iso",
                            [
                                SubAccountTargetIntent(
                                    sub_account_id="strat_a",
                                    symbol=SYM_A,
                                    target_shares=25,
                                    signal_ts_ns=arm_ns + 10,
                                )
                            ],
                            {SYM_A: q_p},
                            cycle_id="paper-c1",
                            now_ns=arm_ns + 20,
                        )
                        p_coord.handle_broker_fill(
                            "paper_iso",
                            BrokerFillFact(
                                broker_fill_id="p-fill-1",
                                symbol=SYM_A,
                                side="buy",
                                filled_quantity=25,
                                fill_price="50.00",
                                broker_fee="0.50",
                                at_ms=AT_MS,
                                tracking_id=rep.parent_orders[0].parent_tracking_id,
                            ),
                            now_ns=arm_ns + 30,
                        )
                    except BaseException as exc:  # pragma: no cover
                        errors.append(exc)

                def run_live() -> None:
                    try:
                        barrier.wait(timeout=5)
                        rep = l_coord.coordinate_cycle(
                            "live_iso",
                            [
                                SubAccountTargetIntent(
                                    sub_account_id="strat_b",
                                    symbol=SYM_B,
                                    target_shares=10,
                                    signal_ts_ns=arm_ns + 10,
                                )
                            ],
                            {SYM_B: q_l},
                            cycle_id="live-c1",
                            now_ns=arm_ns + 20,
                        )
                        l_coord.handle_broker_fill(
                            "live_iso",
                            BrokerFillFact(
                                broker_fill_id="l-fill-1",
                                symbol=SYM_B,
                                side="buy",
                                filled_quantity=10,
                                fill_price="200.00",
                                broker_fee="1.00",
                                at_ms=AT_MS,
                                tracking_id=rep.parent_orders[0].parent_tracking_id,
                            ),
                            now_ns=arm_ns + 30,
                        )
                    except BaseException as exc:  # pragma: no cover
                        errors.append(exc)

                t1 = threading.Thread(target=run_paper)
                t2 = threading.Thread(target=run_live)
                t1.start()
                t2.start()
                t1.join(timeout=5)
                t2.join(timeout=5)
                self.assertEqual(errors, [])

                self.assertEqual(len(paper_double.submitted_orders), 1)
                self.assertEqual(paper_double.submitted_orders[0].symbol, SYM_A)
                self.assertEqual(len(live_double.submitted_orders), 1)
                self.assertEqual(live_double.submitted_orders[0].symbol, SYM_B)

                p_ledger = p_coord.risk_engine.load_entity_ledger("paper_iso")
                l_ledger = l_coord.risk_engine.load_entity_ledger("live_iso")
                self.assertEqual(p_ledger.aggregated_positions(), {SYM_A: D("25")})
                self.assertEqual(l_ledger.aggregated_positions(), {SYM_B: D("10")})

    def test_same_symbol_partial_fill_and_cent_subcent_fee_conservation(
        self,
    ) -> None:
        # Pure mathematical property checks first:
        shares = apportion_whole_shares(
            7, [("sub_a", 10, 10), ("sub_b", 10, 5), ("sub_c", 10, 5)]
        )
        self.assertEqual(shares, {"sub_a": 3, "sub_b": 2, "sub_c": 2})
        fees_cent, rem_cent, q_cent = apportion_broker_fee(
            D("1.00"), [("sub_a", 3, 10), ("sub_b", 2, 5), ("sub_c", 2, 5)]
        )
        self.assertEqual(q_cent, D("0.01"))
        self.assertEqual(sum(fees_cent.values(), D(0)), D("1.00"))
        self.assertEqual(
            fees_cent,
            {"sub_a": D("0.43"), "sub_b": D("0.29"), "sub_c": D("0.28")},
        )
        self.assertEqual(rem_cent, {"sub_a": 1, "sub_b": 1, "sub_c": 0})

        # End-to-end SQLite & ledger conservation across 2 partial fills + duplicate callback:
        with TemporaryDirectory() as tmp:
            db_path = default_subaccounts_db_path(Path(tmp).resolve())
            now_ns = time.time_ns()
            double = IsolatedBrokerTestDouble(
                account_id="paper_agg", environment="paper"
            )
            q_a = _quote(SYM_A, "100.00", now_ns)
            double.set_quote(q_a)

            with SubAccountCoordinator(db_path) as coord:
                coord.register_entity_account(
                    "paper_agg",
                    environment="paper",
                    currency="USD",
                    verified_capital="100000.00",
                    now_ns=now_ns,
                )
                coord.attach_venue_adapter("paper_agg", double)
                coord.bind_entity_risk_profile(
                    "paper_agg",
                    _parent_profile("p-agg", max_cap="95000"),
                    now_ns=now_ns,
                )
                for sid, alloc in (
                    ("sub_a", "50000.00"),
                    ("sub_b", "30000.00"),
                    ("sub_c", "15000.00"),
                ):
                    coord.register_sub_account(
                        "paper_agg",
                        sid,
                        allocated_capital=alloc,
                        strategy_id=f"strat.{sid}",
                        strategy_version="1.0.0",
                        strategy_digest=DIGEST_A,
                        now_ns=now_ns,
                    )
                    coord.bind_subaccount_risk_profile(
                        "paper_agg",
                        sid,
                        _child_profile(f"c-{sid}", alloc),
                        now_ns=now_ns,
                    )
                    coord.set_subaccount_execution_mode(
                        "paper_agg", sid, "execution_enabled", now_ns=now_ns
                    )
                coord.set_entity_execution_mode(
                    "paper_agg", "execution_enabled", now_ns=now_ns
                )

                cycle = coord.coordinate_cycle(
                    "paper_agg",
                    [
                        SubAccountTargetIntent(
                            sub_account_id="sub_a",
                            symbol=SYM_A,
                            target_shares=10,
                            signal_ts_ns=now_ns + 5,
                            priority=10,
                            estimated_fee="2.00",
                        ),
                        SubAccountTargetIntent(
                            sub_account_id="sub_b",
                            symbol=SYM_A,
                            target_shares=10,
                            signal_ts_ns=now_ns + 5,
                            priority=5,
                            estimated_fee="2.00",
                        ),
                        SubAccountTargetIntent(
                            sub_account_id="sub_c",
                            symbol=SYM_A,
                            target_shares=10,
                            signal_ts_ns=now_ns + 5,
                            priority=5,
                            estimated_fee="2.00",
                        ),
                    ],
                    {SYM_A: q_a},
                    cycle_id="agg-cycle-1",
                    now_ns=now_ns + 10,
                )
                self.assertEqual(cycle.submitted_broker_order_count, 1)
                self.assertEqual(len(double.submitted_orders), 1)
                parent = cycle.parent_orders[0]
                self.assertEqual(parent.total_quantity, 30)

                # Partial fill 1: 7 shares @ 100.00, fee 1.00 USD
                r1 = coord.handle_broker_fill(
                    "paper_agg",
                    BrokerFillFact(
                        broker_fill_id="fill-part-1",
                        symbol=SYM_A,
                        side="buy",
                        filled_quantity=7,
                        fill_price="100.00",
                        broker_fee="1.00",
                        at_ms=AT_MS + 1,
                        tracking_id=parent.parent_tracking_id,
                    ),
                    now_ns=now_ns + 20,
                )
                self.assertFalse(r1.duplicate_ignored)
                self.assertEqual(sum(a.filled_shares for a in r1.allocations), 7)
                self.assertEqual(
                    sum((a.apportioned_fee for a in r1.allocations), D(0)),
                    D("1.00"),
                )

                # Duplicate callback with same broker_fill_id is idempotently ignored!
                r1_dup = coord.handle_broker_fill(
                    "paper_agg",
                    BrokerFillFact(
                        broker_fill_id="fill-part-1",
                        symbol=SYM_A,
                        side="buy",
                        filled_quantity=7,
                        fill_price="100.00",
                        broker_fee="1.00",
                        at_ms=AT_MS + 1,
                        tracking_id=parent.parent_tracking_id,
                    ),
                    now_ns=now_ns + 21,
                )
                self.assertTrue(r1_dup.duplicate_ignored)

                # Partial fill 2: remaining 23 shares @ 99.50, sub-cent fee 0.1003 USD
                r2 = coord.handle_broker_fill(
                    "paper_agg",
                    BrokerFillFact(
                        broker_fill_id="fill-part-2",
                        symbol=SYM_A,
                        side="buy",
                        filled_quantity=23,
                        fill_price="99.50",
                        broker_fee="0.1003",
                        at_ms=AT_MS + 2,
                        tracking_id=parent.parent_tracking_id,
                    ),
                    now_ns=now_ns + 30,
                )
                self.assertEqual(r2.fee_quantum, D("0.0001"))
                self.assertEqual(
                    sum((a.apportioned_fee for a in r2.allocations), D(0)),
                    D("0.1003"),
                )

                finished_parent = coord.get_parent_order(parent.parent_tracking_id)
                self.assertEqual(finished_parent.status, "filled")
                self.assertEqual(finished_parent.filled_quantity, 30)
                self.assertEqual(finished_parent.total_broker_fee, D("1.1003"))

                ledger = coord.risk_engine.load_entity_ledger("paper_agg")
                for sid in ("sub_a", "sub_b", "sub_c"):
                    self.assertEqual(
                        ledger.sub_accounts[sid].position_quantity(SYM_A),
                        D("10"),
                    )
                    self.assertEqual(ledger.sub_accounts[sid].reserved_cash, D("0"))
                self.assertEqual(ledger.total_fees_paid, D("1.1003"))

            total_cost = D("7") * D("100.00") + D("23") * D("99.50")
            expected_cash = D("100000.00") - total_cost - D("1.1003")
            rec = reconcile_subaccount_entity(
                db_path,
                "paper_agg",
                broker_cash=expected_cash,
                broker_positions={SYM_A: "30"},
                broker_cost_basis=total_cost,
            )
            self.assertTrue(rec.is_clean)
            self.assertTrue(rec.conservation_holds)

    def test_opposite_direction_conflict_deferred_never_fabricates_internal_fill(
        self,
    ) -> None:
        with TemporaryDirectory() as tmp:
            db_path = default_subaccounts_db_path(Path(tmp).resolve())
            now_ns = time.time_ns()
            double = IsolatedBrokerTestDouble(
                account_id="paper_conf", environment="paper"
            )
            q_a = _quote(SYM_A, "100.00", now_ns)
            double.set_quote(q_a)

            with SubAccountCoordinator(db_path) as coord:
                coord.register_entity_account(
                    "paper_conf",
                    environment="paper",
                    currency="USD",
                    verified_capital="100000",
                    now_ns=now_ns,
                )
                coord.attach_venue_adapter("paper_conf", double)
                coord.bind_entity_risk_profile(
                    "paper_conf", _parent_profile("p-conf"), now_ns=now_ns
                )
                for sid, alloc in (("sub_a", "50000"), ("sub_b", "40000")):
                    coord.register_sub_account(
                        "paper_conf",
                        sid,
                        allocated_capital=alloc,
                        strategy_id=f"strat.{sid}",
                        strategy_version="1.0.0",
                        strategy_digest=DIGEST_A,
                        now_ns=now_ns,
                    )
                    coord.bind_subaccount_risk_profile(
                        "paper_conf",
                        sid,
                        _child_profile(f"c-{sid}", alloc),
                        now_ns=now_ns,
                    )
                    coord.set_subaccount_execution_mode(
                        "paper_conf", sid, "execution_enabled", now_ns=now_ns
                    )
                coord.set_entity_execution_mode(
                    "paper_conf", "execution_enabled", now_ns=now_ns
                )

                # Step 1: sub_a buys 20 shares cleanly.
                c1 = coord.coordinate_cycle(
                    "paper_conf",
                    [
                        SubAccountTargetIntent(
                            sub_account_id="sub_a",
                            symbol=SYM_A,
                            target_shares=20,
                            signal_ts_ns=now_ns + 10,
                        )
                    ],
                    {SYM_A: q_a},
                    now_ns=now_ns + 20,
                )
                coord.handle_broker_fill(
                    "paper_conf",
                    BrokerFillFact(
                        broker_fill_id="open-sub-a",
                        symbol=SYM_A,
                        side="buy",
                        filled_quantity=20,
                        fill_price="100.00",
                        broker_fee="0.50",
                        at_ms=AT_MS,
                        tracking_id=c1.parent_orders[0].parent_tracking_id,
                    ),
                    now_ns=now_ns + 25,
                )

                # Step 2: Same cycle -> sub_a wants target 5 (SELL -15) while sub_b wants target 10 (BUY +10)!
                q_a2 = _quote(SYM_A, "101.00", now_ns + 30)
                double.set_quote(q_a2)
                c2 = coord.coordinate_cycle(
                    "paper_conf",
                    [
                        SubAccountTargetIntent(
                            sub_account_id="sub_a",
                            symbol=SYM_A,
                            target_shares=5,
                            signal_ts_ns=now_ns + 35,
                        ),
                        SubAccountTargetIntent(
                            sub_account_id="sub_b",
                            symbol=SYM_A,
                            target_shares=10,
                            signal_ts_ns=now_ns + 35,
                        ),
                    ],
                    {SYM_A: q_a2},
                    now_ns=now_ns + 40,
                )
                self.assertEqual(c2.submitted_broker_order_count, 0)
                self.assertEqual(len(double.submitted_orders), 1)
                self.assertEqual(
                    {o.reason for o in c2.outcomes},
                    {"opposite_direction_conflict_deferred"},
                )
                self.assertEqual({o.outcome for o in c2.outcomes}, {"deferred"})

                ledger = coord.risk_engine.load_entity_ledger("paper_conf")
                self.assertEqual(
                    ledger.sub_accounts["sub_a"].position_quantity(SYM_A),
                    D("20"),
                )
                self.assertEqual(
                    ledger.sub_accounts["sub_b"].position_quantity(SYM_A),
                    D("0"),
                )

    def test_external_manual_trade_quarantine_and_three_tier_stop_new_orders(
        self,
    ) -> None:
        with TemporaryDirectory() as tmp:
            db_path = default_subaccounts_db_path(Path(tmp).resolve())
            now_ns = time.time_ns()
            d1 = IsolatedBrokerTestDouble(account_id="acct_one", environment="paper")
            d2 = IsolatedBrokerTestDouble(account_id="acct_two", environment="paper")
            q_a = _quote(symbol=SYM_A, price="100.00", ts_ns=now_ns)
            q_b = _quote(symbol=SYM_B, price="50.00", ts_ns=now_ns)
            d1.set_quote(q_a)
            d1.set_quote(q_b)
            d2.set_quote(q_a)

            with SubAccountCoordinator(db_path) as coord:
                for aid, dbl in (("acct_one", d1), ("acct_two", d2)):
                    coord.register_entity_account(
                        aid,
                        environment="paper",
                        currency="USD",
                        verified_capital="100000",
                        now_ns=now_ns,
                    )
                    coord.attach_venue_adapter(aid, dbl)
                    coord.bind_entity_risk_profile(
                        aid, _parent_profile(f"p-{aid}"), now_ns=now_ns
                    )
                    for sid in ("sub_a", "sub_b"):
                        coord.register_sub_account(
                            aid,
                            sid,
                            allocated_capital="40000",
                            strategy_id=f"strat.{sid}",
                            strategy_version="1.0.0",
                            strategy_digest=DIGEST_A,
                            now_ns=now_ns,
                        )
                        coord.bind_subaccount_risk_profile(
                            aid,
                            sid,
                            _child_profile(f"c-{aid}-{sid}", "40000"),
                            now_ns=now_ns,
                        )
                        coord.set_subaccount_execution_mode(
                            aid, sid, "execution_enabled", now_ns=now_ns
                        )
                    coord.set_entity_execution_mode(
                        aid, "execution_enabled", now_ns=now_ns
                    )

                # External manual fill on SYM_A in acct_one (no coordinator tracking_id!)
                ext_receipt = coord.handle_broker_fill(
                    "acct_one",
                    BrokerFillFact(
                        broker_fill_id="manual-broker-fill-99",
                        symbol=SYM_A,
                        side="buy",
                        filled_quantity=5,
                        fill_price="100.00",
                        broker_fee="1.00",
                        at_ms=AT_MS,
                        tracking_id=None,
                    ),
                    quarantine_scope="symbol",
                    now_ns=now_ns + 10,
                )
                self.assertEqual(ext_receipt.attribution_source, "external_unassigned")
                ledger1 = coord.risk_engine.load_entity_ledger("acct_one")
                self.assertEqual(
                    ledger1.external_unassigned.positions[SYM_A].quantity,
                    D("5"),
                )
                self.assertEqual(
                    ledger1.sub_accounts["sub_a"].position_quantity(SYM_A),
                    D("0"),
                )

                # SYM_A on acct_one is quarantined, while SYM_B on acct_one and SYM_A on acct_two continue!
                rep_acct1 = coord.coordinate_cycle(
                    "acct_one",
                    [
                        SubAccountTargetIntent(
                            sub_account_id="sub_a",
                            symbol=SYM_A,
                            target_shares=10,
                            signal_ts_ns=now_ns + 20,
                        ),
                        SubAccountTargetIntent(
                            sub_account_id="sub_b",
                            symbol=SYM_B,
                            target_shares=10,
                            signal_ts_ns=now_ns + 20,
                        ),
                    ],
                    {SYM_A: q_a, SYM_B: q_b},
                    now_ns=now_ns + 25,
                )
                by_sub = {o.sub_account_id: o for o in rep_acct1.outcomes}
                self.assertEqual(
                    by_sub["sub_a"].reason,
                    "external_unassigned_symbol_quarantine",
                )
                self.assertEqual(by_sub["sub_b"].outcome, "submitted")

                rep_acct2 = coord.coordinate_cycle(
                    "acct_two",
                    [
                        SubAccountTargetIntent(
                            sub_account_id="sub_a",
                            symbol=SYM_A,
                            target_shares=10,
                            signal_ts_ns=now_ns + 20,
                        )
                    ],
                    {SYM_A: q_a},
                    now_ns=now_ns + 25,
                )
                self.assertEqual(rep_acct2.submitted_broker_order_count, 1)

                # Now test 3-tier stop_new_orders fences (sub_account -> entity -> global),
                # surfacing open orders without silent cancellation!
                sub_fence = coord.trigger_stop_new_orders(
                    "sub_account",
                    account_id="acct_two",
                    sub_account_id="sub_b",
                    operator="ops",
                    reason="drill_sub_fence",
                    triggered_at_ns=now_ns + 30,
                )
                self.assertTrue(sub_fence.fence.active)
                rep_sub_fenced = coord.coordinate_cycle(
                    "acct_two",
                    [
                        SubAccountTargetIntent(
                            sub_account_id="sub_b",
                            symbol=SYM_B,
                            target_shares=10,
                            signal_ts_ns=now_ns + 35,
                        )
                    ],
                    {SYM_A: q_a, SYM_B: q_b},
                    now_ns=now_ns + 40,
                )
                self.assertEqual(
                    rep_sub_fenced.outcomes[0].reason,
                    "stop_new_orders_sub_account",
                )

                ent_fence = coord.trigger_stop_new_orders(
                    "entity",
                    account_id="acct_two",
                    operator="ops",
                    reason="drill_entity_fence",
                    triggered_at_ns=now_ns + 45,
                )
                self.assertEqual(len(ent_fence.open_orders), 1)

                glob_fence = coord.trigger_stop_new_orders(
                    "global",
                    operator="ops",
                    reason="drill_global_fence",
                    triggered_at_ns=now_ns + 50,
                )
                self.assertEqual(len(glob_fence.open_orders), 2)

    def test_safe_strategy_switch_fsm_and_disconnect_reconcile_before_retry(
        self,
    ) -> None:
        with TemporaryDirectory() as tmp:
            db_path = default_subaccounts_db_path(Path(tmp).resolve())
            now_ns = time.time_ns()
            double = IsolatedBrokerTestDouble(
                account_id="paper_sw", environment="paper"
            )
            q_a = _quote(symbol=SYM_A, price="100.00", ts_ns=now_ns)
            q_b = _quote(symbol=SYM_B, price="50.00", ts_ns=now_ns)
            double.set_quote(q_a)
            double.set_quote(q_b)

            with SubAccountCoordinator(db_path) as coord:
                coord.register_entity_account(
                    "paper_sw",
                    environment="paper",
                    currency="USD",
                    verified_capital="100000",
                    now_ns=now_ns,
                )
                coord.attach_venue_adapter("paper_sw", double)
                coord.bind_entity_risk_profile(
                    "paper_sw", _parent_profile("p-sw"), now_ns=now_ns
                )
                for sid in ("sub_a", "sub_b"):
                    coord.register_sub_account(
                        "paper_sw",
                        sid,
                        allocated_capital="40000",
                        strategy_id=f"v1.{sid}",
                        strategy_version="1.0.0",
                        strategy_digest=DIGEST_A,
                        now_ns=now_ns,
                    )
                    coord.bind_subaccount_risk_profile(
                        "paper_sw",
                        sid,
                        _child_profile(f"c-sw-{sid}", "40000"),
                        now_ns=now_ns,
                    )
                    coord.set_subaccount_execution_mode(
                        "paper_sw", sid, "execution_enabled", now_ns=now_ns
                    )
                coord.set_entity_execution_mode(
                    "paper_sw", "execution_enabled", now_ns=now_ns
                )

                # sub_a opens 10 shares of SYM_A (fills) AND submits an open order on SYM_B.
                c1 = coord.coordinate_cycle(
                    "paper_sw",
                    [
                        SubAccountTargetIntent(
                            sub_account_id="sub_a",
                            symbol=SYM_A,
                            target_shares=10,
                            signal_ts_ns=now_ns + 10,
                        ),
                        SubAccountTargetIntent(
                            sub_account_id="sub_a",
                            symbol=SYM_B,
                            target_shares=8,
                            signal_ts_ns=now_ns + 10,
                        ),
                    ],
                    {SYM_A: q_a, SYM_B: q_b},
                    now_ns=now_ns + 15,
                )
                by_sym = {p.symbol: p for p in c1.parent_orders}
                coord.handle_broker_fill(
                    "paper_sw",
                    BrokerFillFact(
                        broker_fill_id="sw-fill-a",
                        symbol=SYM_A,
                        side="buy",
                        filled_quantity=10,
                        fill_price="100.00",
                        broker_fee="0.50",
                        at_ms=AT_MS,
                        tracking_id=by_sym[SYM_A].parent_tracking_id,
                    ),
                    now_ns=now_ns + 20,
                )

                # Begin strategy switch on sub_a while SYM_B order is still in-flight!
                sw1 = coord.begin_strategy_switch(
                    "paper_sw",
                    "sub_a",
                    new_strategy_id="v2.sub_a",
                    new_strategy_version="2.0.0",
                    new_strategy_digest=DIGEST_C,
                    operator="ops",
                    now_ns=now_ns + 30,
                )
                self.assertEqual(sw1.switch_state, "pausing_old_binding")
                self.assertFalse(sw1.execution_enabled)
                self.assertEqual(len(sw1.in_flight_orders), 1)
                self.assertEqual(sw1.residual_positions, {SYM_A: D("10")})
                self.assertEqual(sw1.daily_orders_used, 2)

                # Completing while in-flight order is still open is strictly rejected!
                with self.assertRaises(CoordinatorError) as pending_err:
                    coord.complete_strategy_switch(
                        "paper_sw",
                        "sub_a",
                        handoff_mode="transfer_to_new_binding",
                        operator="ops",
                        now_ns=now_ns + 35,
                    )
                self.assertEqual(pending_err.exception.code, "in_flight_orders_pending")

                # Cancel race guard: if broker reports 2 filled shares not yet settled locally, reject!
                with self.assertRaises(CoordinatorError) as race_err:
                    coord.handle_order_cancelled(
                        "paper_sw",
                        by_sym[SYM_B].parent_tracking_id,
                        broker_cumulative_filled=2,
                        now_ns=now_ns + 36,
                    )
                self.assertEqual(race_err.exception.code, "cancel_race_unsettled_fills")
                coord.risk_engine.acknowledge_external_and_reconciliation(
                    "paper_sw", operator="ops", now_ns=now_ns + 37
                )

                # Clean cancel of SYM_B order (0 filled) transitions sub_a to awaiting_handoff.
                double.cancel_broker_order(by_sym[SYM_B].broker_order_id or "")
                coord.handle_order_cancelled(
                    "paper_sw",
                    by_sym[SYM_B].parent_tracking_id,
                    broker_cumulative_filled=0,
                    now_ns=now_ns + 40,
                )
                sw2 = coord.complete_strategy_switch(
                    "paper_sw",
                    "sub_a",
                    handoff_mode="transfer_to_new_binding",
                    operator="ops",
                    now_ns=now_ns + 50,
                )
                self.assertEqual(sw2.switch_state, "steady")
                self.assertEqual(sw2.execution_mode, "signal_only")
                self.assertFalse(sw2.execution_enabled)
                self.assertEqual(sw2.active_strategy_ref, "v2.sub_a@v2.0.0")
                self.assertEqual(sw2.binding_revision, 2)
                # Intraday buy/order quotas preserved!
                self.assertEqual(sw2.daily_orders_used, 2)
                self.assertEqual(sw2.daily_buy_notional_used, D("1000.00"))

                coord.set_subaccount_execution_mode(
                    "paper_sw",
                    "sub_a",
                    "execution_enabled",
                    now_ns=now_ns + 55,
                )
                # Old pre-switch signal timestamp is rejected!
                old_sig = coord.coordinate_cycle(
                    "paper_sw",
                    [
                        SubAccountTargetIntent(
                            sub_account_id="sub_a",
                            symbol=SYM_A,
                            target_shares=15,
                            signal_ts_ns=now_ns + 45,
                        )
                    ],
                    {SYM_A: q_a},
                    now_ns=now_ns + 60,
                )
                self.assertEqual(
                    old_sig.outcomes[0].reason,
                    "pre_switch_or_replayed_signal_timestamp",
                )

                # New signal targeting 10 shares under transfer_to_new_binding sees existing 10 shares -> delta 0 (no duplicate open!).
                same_tgt = coord.coordinate_cycle(
                    "paper_sw",
                    [
                        SubAccountTargetIntent(
                            sub_account_id="sub_a",
                            symbol=SYM_A,
                            target_shares=10,
                            signal_ts_ns=now_ns + 65,
                        )
                    ],
                    {SYM_A: q_a},
                    now_ns=now_ns + 70,
                )
                self.assertEqual(same_tgt.outcomes[0].outcome, "noop")
                self.assertEqual(same_tgt.submitted_broker_order_count, 0)

                # Disconnect during send + read-before-retry recovery (reconcile_open_orders):
                double.fail_next_submit_disconnect = True
                double.drop_on_disconnect = True
                q_b2 = _quote(SYM_B, "50.00", now_ns + 75)
                double.set_quote(q_b2)
                disc_rep = coord.coordinate_cycle(
                    "paper_sw",
                    [
                        SubAccountTargetIntent(
                            sub_account_id="sub_b",
                            symbol=SYM_B,
                            target_shares=6,
                            signal_ts_ns=now_ns + 75,
                        )
                    ],
                    {SYM_B: q_b2},
                    now_ns=now_ns + 80,
                )
                self.assertEqual(disc_rep.submitted_broker_order_count, 0)
                self.assertEqual(
                    disc_rep.parent_orders[0].status, "uncertain_disconnected"
                )
                # Blind retry before reconcile_open_orders is blocked!
                blind = coord.coordinate_cycle(
                    "paper_sw",
                    [
                        SubAccountTargetIntent(
                            sub_account_id="sub_b",
                            symbol=SYM_B,
                            target_shares=6,
                            signal_ts_ns=now_ns + 85,
                        )
                    ],
                    {SYM_B: q_b2},
                    now_ns=now_ns + 90,
                )
                self.assertEqual(
                    blind.outcomes[0].reason, "reconcile_open_orders_required"
                )

                # Also inject an unknown manual open order at venue to verify quarantine detection.
                double.inject_external_open_order(
                    BrokerOpenOrderFact(
                        broker_order_id="manual-open-77",
                        symbol=SYM_A,
                        side="sell",
                        quantity=2,
                        filled_quantity=0,
                        limit_price=D("105.00"),
                        tracking_id=None,
                    )
                )
                rec_open = coord.reconcile_open_orders("paper_sw", now_ns=now_ns + 100)
                self.assertEqual(rec_open.released_unaccepted_orders, 1)
                self.assertEqual(rec_open.quarantined_external_open_orders, 1)
                self.assertEqual(rec_open.quarantined_symbols, (SYM_A,))

    def test_paper_and_live_sqlite_channel_reconcile_and_five_bucket_attribution(
        self,
    ) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            decisions_dir = root / "finance-state" / "decisions"
            decisions_dir.mkdir(parents=True, mode=0o700)

            plan_sha = "e" * 64
            sig_ns = "1700000000000000000"
            created_ns = "1700000001000000000"
            ref = order_key(plan_sha, SYM_A, sig_ns)
            ord_tok = sha256(f"order\0{ref}".encode()).hexdigest()[:32]

            dec_db_path = decisions_dir / "decisions.sqlite3"
            with closing(sqlite3.connect(dec_db_path)) as sdb:
                sdb.execute(
                    """
                    CREATE TABLE execution_targets (
                        replay_offset INTEGER NOT NULL,
                        plan_sha256 TEXT NOT NULL,
                        instrument_id TEXT NOT NULL,
                        signal_ns TEXT NOT NULL,
                        shares INTEGER NOT NULL,
                        reference TEXT
                    )
                    """
                )
                sdb.execute(
                    "INSERT INTO execution_targets VALUES (1, ?, ?, ?, 10, '100.00')",
                    (plan_sha, SYM_A, sig_ns),
                )
                sdb.commit()
            dec_db_path.chmod(0o600)

            for mode, acct_tok in (
                ("paper", "DU1234567"),
                ("live", "U7654321"),
            ):
                digest_prefix = sha256(acct_tok.encode()).hexdigest()[:24]
                ch_path = decisions_dir / f"{mode}-{digest_prefix}.sqlite3"
                with closing(sqlite3.connect(ch_path)) as cdb:
                    init_execution_db(cdb)
                    cdb.execute(
                        "INSERT INTO executions VALUES (?, 1, ?, ?, ?, 10, 0, 10, '100.00', 'Filled', 10, 37, ?)",
                        (ref, plan_sha, SYM_A, sig_ns, created_ns),
                    )
                    cdb.commit()
                ch_path.chmod(0o600)

                inst = Instrument(
                    symbol=f"{SYM_A}:37",
                    asset="stock",
                    currency="USD",
                    multiplier=D(1),
                    stock_symbol="SYN",
                )
                fill = Fill(
                    key="f" * 32,
                    at=1_700_000_002_000,
                    instrument=inst,
                    quantity=D("10"),
                    price=D("99.95"),
                    fee=D("0.25"),
                    fee_currency="USD",
                    order=ord_tok,
                )
                pos = Position(
                    instrument=inst,
                    quantity=D("10"),
                    cost=D("99.95"),
                    mark=D("100.00"),
                    value=D("1000.00"),
                    unrealized=D("0.50"),
                )
                ch_rec = reconcile_channel_execution_ledger(
                    root,
                    acct_tok,
                    mode=mode,
                    fills=[fill],
                    positions=[pos],
                )
                self.assertEqual(ch_rec.mode, mode)
                self.assertEqual(ch_rec.orders, 1)
                self.assertEqual(ch_rec.confirmed, 1)
                self.assertEqual(ch_rec.position_differences, 0)
                self.assertEqual(ch_rec.warnings, ())

            # Verify 5-bucket attribution separation & "unknown" state on missing fee:
            sub_db = default_subaccounts_db_path(root)
            now_ns = time.time_ns()
            double = IsolatedBrokerTestDouble(
                account_id="paper_attr", environment="paper"
            )
            q_a = _quote(SYM_A, "100.00", now_ns)
            double.set_quote(q_a)

            with SubAccountCoordinator(sub_db) as coord:
                coord.register_entity_account(
                    "paper_attr",
                    environment="paper",
                    currency="USD",
                    verified_capital="50000",
                    now_ns=now_ns,
                )
                coord.attach_venue_adapter("paper_attr", double)
                coord.register_sub_account(
                    "paper_attr",
                    "sub_a",
                    allocated_capital="30000",
                    strategy_id="strat.attr",
                    strategy_version="1.0.0",
                    strategy_digest=DIGEST_A,
                    now_ns=now_ns,
                )
                coord.bind_entity_risk_profile(
                    "paper_attr",
                    _parent_profile("p-attr", max_cap="40000"),
                    now_ns=now_ns,
                )
                coord.bind_subaccount_risk_profile(
                    "paper_attr",
                    "sub_a",
                    _child_profile("c-attr", "30000"),
                    now_ns=now_ns,
                )

                # 1) Unfilled signal in signal_only mode -> signal_hypothetical (never realized PnL!)
                coord.coordinate_cycle(
                    "paper_attr",
                    [
                        SubAccountTargetIntent(
                            sub_account_id="sub_a",
                            symbol=SYM_A,
                            target_shares=10,
                            signal_ts_ns=now_ns + 5,
                        )
                    ],
                    {SYM_A: q_a},
                    now_ns=now_ns + 6,
                )
                # 2) Backtest & simulation separated records
                coord.record_backtest_or_simulation_attribution(
                    "paper_attr",
                    venue_bucket="backtest",
                    sub_account_id="sub_a",
                    strategy_version_ref="strat.attr@v1.0.0",
                    symbol=SYM_A,
                    event_ref="bt-run-1",
                    at_ns=now_ns + 7,
                    filled_shares=10,
                    fill_price="95.00",
                    fee="0.50",
                    realized_pnl="42.50",
                )
                coord.record_backtest_or_simulation_attribution(
                    "paper_attr",
                    venue_bucket="simulation",
                    sub_account_id="sub_a",
                    strategy_version_ref="strat.attr@v1.0.0",
                    symbol=SYM_A,
                    event_ref="sim-run-1",
                    at_ns=now_ns + 8,
                    filled_shares=10,
                    fill_price="96.00",
                    fee="0",
                    realized_pnl="15.00",
                )
                # 3) Paper fill with missing fee (broker_fee=None) -> marks paper bucket "unknown"!
                coord.set_entity_execution_mode(
                    "paper_attr", "execution_enabled", now_ns=now_ns + 10
                )
                coord.set_subaccount_execution_mode(
                    "paper_attr",
                    "sub_a",
                    "execution_enabled",
                    now_ns=now_ns + 10,
                )
                c_exec = coord.coordinate_cycle(
                    "paper_attr",
                    [
                        SubAccountTargetIntent(
                            sub_account_id="sub_a",
                            symbol=SYM_A,
                            target_shares=5,
                            signal_ts_ns=now_ns + 15,
                        )
                    ],
                    {SYM_A: q_a},
                    now_ns=now_ns + 20,
                )
                coord.handle_broker_fill(
                    "paper_attr",
                    BrokerFillFact(
                        broker_fill_id="fill-no-fee",
                        symbol=SYM_A,
                        side="buy",
                        filled_quantity=5,
                        fill_price="100.00",
                        broker_fee=None,
                        at_ms=AT_MS,
                        tracking_id=c_exec.parent_orders[0].parent_tracking_id,
                    ),
                    now_ns=now_ns + 25,
                )

            attr = build_attribution_breakdown(sub_db, "paper_attr")
            self.assertEqual(
                set(attr.keys()),
                {
                    "signal_hypothetical",
                    "backtest",
                    "simulation",
                    "paper",
                    "live",
                },
            )
            self.assertFalse(attr["signal_hypothetical"].counts_toward_realized_pnl)
            self.assertIsNone(attr["signal_hypothetical"].net_realized_pnl)
            self.assertEqual(attr["signal_hypothetical"].event_count, 1)
            self.assertEqual(attr["backtest"].net_realized_pnl, D("42.50"))
            self.assertEqual(attr["simulation"].net_realized_pnl, D("15.00"))
            self.assertEqual(attr["paper"].completeness_status, "unknown")
            self.assertIn("missing_fee", attr["paper"].unknown_reasons)
            self.assertEqual(attr["paper"].to_dict()["known_fees"], "unknown")
            self.assertEqual(attr["paper"].to_dict()["net_realized_pnl"], "unknown")

            all_recs = reconcile_data_root_subaccounts(
                root,
                {
                    "paper_attr": {
                        "broker_cash": "49500",
                        "broker_positions": {SYM_A: "5"},
                    }
                },
            )
            self.assertTrue(all_recs["paper_attr"].is_clean)

    def test_retain_legacy_handoff_and_presend_quote_mutation_guard(self) -> None:
        with TemporaryDirectory() as tmp:
            db_path = default_subaccounts_db_path(Path(tmp).resolve())
            now_ns = time.time_ns()
            double = IsolatedBrokerTestDouble(
                account_id="paper_leg", environment="paper"
            )
            q_a = _quote(symbol=SYM_A, price="100.00", ts_ns=now_ns)
            q_b = _quote(symbol=SYM_B, price="50.00", ts_ns=now_ns)
            double.set_quote(q_a)
            double.set_quote(q_b)

            with SubAccountCoordinator(db_path) as coord:
                coord.register_entity_account(
                    "paper_leg",
                    environment="paper",
                    currency="USD",
                    verified_capital="80000",
                    now_ns=now_ns,
                )
                coord.attach_venue_adapter("paper_leg", double)
                coord.bind_entity_risk_profile(
                    "paper_leg",
                    _parent_profile("p-leg", max_cap="70000"),
                    now_ns=now_ns,
                )
                coord.register_sub_account(
                    "paper_leg",
                    "sub_a",
                    allocated_capital="50000",
                    strategy_id="legacy.v1",
                    strategy_version="1.0.0",
                    strategy_digest=DIGEST_A,
                    now_ns=now_ns,
                )
                coord.bind_subaccount_risk_profile(
                    "paper_leg",
                    "sub_a",
                    _child_profile("c-leg", "50000"),
                    now_ns=now_ns,
                )
                coord.set_entity_execution_mode(
                    "paper_leg", "execution_enabled", now_ns=now_ns
                )
                coord.set_subaccount_execution_mode(
                    "paper_leg", "sub_a", "execution_enabled", now_ns=now_ns
                )

                c1 = coord.coordinate_cycle(
                    "paper_leg",
                    [
                        SubAccountTargetIntent(
                            sub_account_id="sub_a",
                            symbol=SYM_A,
                            target_shares=12,
                            signal_ts_ns=now_ns + 5,
                        )
                    ],
                    {SYM_A: q_a},
                    now_ns=now_ns + 10,
                )
                coord.handle_broker_fill(
                    "paper_leg",
                    BrokerFillFact(
                        broker_fill_id="leg-fill-1",
                        symbol=SYM_A,
                        side="buy",
                        filled_quantity=12,
                        fill_price="100.00",
                        broker_fee="0.50",
                        at_ms=AT_MS,
                        tracking_id=c1.parent_orders[0].parent_tracking_id,
                    ),
                    now_ns=now_ns + 15,
                )

                coord.begin_strategy_switch(
                    "paper_leg",
                    "sub_a",
                    new_strategy_id="next.v2",
                    new_strategy_version="2.0.0",
                    new_strategy_digest=DIGEST_B,
                    operator="ops",
                    now_ns=now_ns + 20,
                )
                sw_done = coord.complete_strategy_switch(
                    "paper_leg",
                    "sub_a",
                    handoff_mode="retain_legacy",
                    operator="ops",
                    now_ns=now_ns + 25,
                )
                self.assertEqual(sw_done.legacy_strategy_ref, "legacy.v1@v1.0.0")
                self.assertEqual(sw_done.legacy_positions, {SYM_A: D("12")})
                self.assertFalse(sw_done.execution_enabled)

                coord.set_subaccount_execution_mode(
                    "paper_leg",
                    "sub_a",
                    "execution_enabled",
                    now_ns=now_ns + 30,
                )

                # SYM_A has retained legacy shares -> new strategy blocked from duplicate open on SYM_A,
                # while SYM_B is allowed (and tested with pre-send quote mutation releasing as not_sent!).
                def mutate_quote_before_send(_order: object) -> None:
                    double.set_quote(_quote(SYM_B, "50.25", now_ns + 36))

                c2 = coord.coordinate_cycle(
                    "paper_leg",
                    [
                        SubAccountTargetIntent(
                            sub_account_id="sub_a",
                            symbol=SYM_A,
                            target_shares=5,
                            signal_ts_ns=now_ns + 35,
                        ),
                        SubAccountTargetIntent(
                            sub_account_id="sub_a",
                            symbol=SYM_B,
                            target_shares=10,
                            signal_ts_ns=now_ns + 35,
                        ),
                    ],
                    {SYM_A: q_a, SYM_B: q_b},
                    now_ns=now_ns + 40,
                    pre_send_hook=mutate_quote_before_send,
                )
                self.assertEqual(c2.submitted_broker_order_count, 0)
                outcomes_by_sym = {o.symbol: o for o in c2.outcomes}
                self.assertEqual(
                    outcomes_by_sym[SYM_A].reason,
                    "legacy_position_retained_on_symbol",
                )
                self.assertEqual(
                    outcomes_by_sym[SYM_B].reason, "quote_changed_before_send"
                )
                self.assertEqual(c2.parent_orders[0].status, "not_sent")
                self.assertEqual(len(double.submitted_orders), 1)
                ledger = coord.risk_engine.load_entity_ledger("paper_leg")
                self.assertEqual(ledger.sub_accounts["sub_a"].reserved_cash, D("0"))


class QuoteVerificationTests(unittest.TestCase):
    def setUp(self) -> None:
        self.now = time.time_ns()
        root = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.coord = self.enterContext(
            SubAccountCoordinator(default_subaccounts_db_path(root))
        )
        self.broker = IsolatedBrokerTestDouble(
            account_id="paper_agg", environment="paper"
        )
        self.coord.register_entity_account(
            "paper_agg", environment="paper", currency="USD", verified_capital="100000"
        )
        self.coord.attach_venue_adapter("paper_agg", self.broker)
        self.coord.register_sub_account(
            "paper_agg",
            "sub_a",
            allocated_capital="50000",
            strategy_id="strat.a",
            strategy_version="1.0.0",
            strategy_digest=DIGEST_A,
            now_ns=self.now,
        )
        self.coord.bind_entity_risk_profile("paper_agg", _parent_profile())
        self.coord.bind_subaccount_risk_profile(
            "paper_agg", "sub_a", _child_profile("child", "50000")
        )
        self.coord.set_entity_execution_mode("paper_agg", "execution_enabled")
        self.coord.set_subaccount_execution_mode(
            "paper_agg", "sub_a", "execution_enabled"
        )
        # These quote tests generate new signals after both switches are armed.
        self.now = time.time_ns()

    def cycle(self, now, symbol, *quotes):
        return self.coord.coordinate_cycle(
            "paper_agg",
            [
                SubAccountTargetIntent(
                    sub_account_id="sub_a",
                    symbol=symbol,
                    target_shares=2,
                    signal_ts_ns=now,
                )
            ],
            {q.symbol: q for q in quotes},
            now_ns=now,
        )

    def test_each_position_keeps_its_quote_clock(self) -> None:
        first = _quote(SYM_A, "10", self.now)
        self.broker.set_quote(first)
        (order,) = self.cycle(self.now + 1, SYM_A, first).parent_orders
        self.coord.handle_broker_fill(
            "paper_agg",
            BrokerFillFact(
                broker_fill_id="fill-clock",
                symbol=SYM_A,
                side="buy",
                filled_quantity=2,
                fill_price="10",
                broker_fee="0",
                at_ms=self.now // 10**6,
                tracking_id=order.parent_tracking_id,
            ),
            now_ns=self.now + 2,
        )
        now = self.now + 5 * 10**9
        second = _quote(SYM_B, "20", now)
        self.broker.set_quote(second)
        report = self.cycle(now, SYM_B, first, second)
        self.assertEqual(report.outcomes[0].reason, "unknown_or_stale_position_mark")
        self.assertEqual(report.submitted_broker_order_count, 0)
        self.assertEqual(len(self.broker.submitted_orders), 1)
        self.assertEqual(
            self.cycle(
                now + 1, SYM_B, _quote(SYM_A, "10", now), second
            ).submitted_broker_order_count,
            1,
        )

    def test_reread_requires_both_sizes_and_present_quote(self) -> None:
        initial = _quote(SYM_A, "10", self.now)
        for index, reason in enumerate(
            ("missing_quote_before_send", "quote_changed_before_send"), 1
        ):
            if index == 2:
                self.broker.set_quote(
                    QuoteSnapshot(
                        SYM_A, initial.bid, initial.ask, initial.bid_size, 1, self.now
                    )
                )
            report = self.cycle(self.now + index, SYM_A, initial)
            self.assertEqual(report.outcomes[0].reason, reason)
            self.assertEqual(report.submitted_broker_order_count, 0)
            self.assertEqual(
                self.coord.risk_engine.inspect_scope_state("paper_agg").reserved_cash,
                D("0"),
            )
        self.assertEqual(self.broker.submitted_orders, ())


if __name__ == "__main__":
    unittest.main()
