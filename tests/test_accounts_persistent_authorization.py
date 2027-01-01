"""Offline controlled-clock tests for persistent Paper/Live trade authorization."""

from decimal import Decimal
import json
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch

from fertile_finance.domain.accounting import token
from fertile_finance.runtime.account_authority import Authority, identity
from fertile_finance.runtime.execution_checks import Halt
from fertile_finance.runtime.lab_files import digest, encode, store
from fertile_finance.runtime.strategy_lab_execution import _ledger
from fertile_finance.runtime.subaccount_coordinator import (
    BrokerFillFact,
    CoordinatorError,
    IsolatedBrokerTestDouble,
    QuoteSnapshot,
    SubAccountCoordinator,
    SubAccountTargetIntent,
)
from fertile_finance.runtime.subaccount_risk import (
    MAX_LIVE_AUTH_TTL_NS,
    PreOrderRequest,
    RiskError,
    RiskProfile,
)

D = Decimal
HOUR_NS = 3_600 * 10**9
SYM_A = "SYN.XNYS"
PREFLIGHT_DIGEST = "c" * 64
STRAT_DIGEST_A = "a" * 64


def _parent_profile(
    profile_id: str = "live-parent",
    *,
    version: int = 1,
    max_order: str = "25000",
) -> RiskProfile:
    return RiskProfile(
        risk_profile_id=profile_id,
        version=version,
        max_order_notional=D(max_order),
        max_gross_exposure=D("80000"),
        max_daily_buy_notional=D("60000"),
        max_daily_orders=20,
        max_daily_loss=D("5000"),
        max_drawdown_bps=D("1500"),
        max_quote_age_ns=60 * 10**9,
        max_signal_age_ns=60 * 10**9,
        max_symbol_notional=D("40000"),
        max_symbol_weight=D("0.50"),
    )


def _child_profile(profile_id: str = "live-child", *, version: int = 1) -> RiskProfile:
    return RiskProfile(
        risk_profile_id=profile_id,
        version=version,
        max_order_notional=D("10000"),
        max_gross_exposure=D("30000"),
        max_daily_buy_notional=D("25000"),
        max_daily_orders=10,
        max_daily_loss=D("2000"),
        max_drawdown_bps=D("1000"),
        max_quote_age_ns=30 * 10**9,
        max_signal_age_ns=30 * 10**9,
        max_symbol_notional=D("20000"),
        max_symbol_weight=D("0.50"),
    )


def _setup_live_and_paper(
    coord: SubAccountCoordinator,
    *,
    now_ns: int,
    live_account_number: str = "U9001001",
    paper_account_number: str = "DU9001001",
) -> tuple[str, str]:
    live_id, live_ready = coord.onboard_ibkr(
        environment="live",
        subject=token("ibkr", live_account_number),
        currency="USD",
        verified_capital=D("100000"),
        evidence_digest="1" * 64,
        account_type="cash",
        base_currency="USD",
        net_liquidation=D("100000"),
        cash_balance=D("100000"),
        settled_cash=D("100000"),
        available_funds=D("100000"),
        excess_liquidity=D("100000"),
        as_of_ms=now_ns // 1_000_000,
        now_ns=now_ns,
    )
    assert live_ready
    paper_id, paper_ready = coord.onboard_ibkr(
        environment="paper",
        subject=token("ibkr", paper_account_number),
        currency="USD",
        verified_capital=D("100000"),
        evidence_digest="2" * 64,
        account_type="cash",
        base_currency="USD",
        net_liquidation=D("100000"),
        cash_balance=D("100000"),
        settled_cash=D("100000"),
        available_funds=D("100000"),
        excess_liquidity=D("100000"),
        as_of_ms=now_ns // 1_000_000,
        now_ns=now_ns,
    )
    assert paper_ready

    for aid, p_name, c_name in (
        (live_id, "live-parent", "live-child"),
        (paper_id, "paper-parent", "paper-child"),
    ):
        coord.allocate_fixed(aid, {"alpha": D("50000")}, now_ns=now_ns)
        coord.bind_entity_risk_profile(aid, _parent_profile(p_name), now_ns=now_ns)
        coord.bind_subaccount_risk_profile(
            aid, "alpha", _child_profile(c_name), now_ns=now_ns
        )
        coord.bind_initial_strategy(
            aid,
            "alpha",
            strategy_id="strat.alpha",
            strategy_version="1.0.0",
            strategy_digest=STRAT_DIGEST_A,
            now_ns=now_ns,
        )
    coord.record_preflight_check(
        live_id,
        passed=True,
        preflight_digest=PREFLIGHT_DIGEST,
        read_only_market_gateway=True,
        now_ns=now_ns,
    )
    return live_id, paper_id


class PersistentTradeAuthorizationTests(unittest.TestCase):
    def test_persistent_live_grant_survives_beyond_8h_24h_and_72h(self) -> None:
        with TemporaryDirectory() as tmp:
            db_path = Path(tmp).resolve() / "subaccounts.sqlite3"
            t0 = 1_770_000_000_000_000_000
            mono0 = 10_000_000_000_000

            with SubAccountCoordinator(db_path) as coord:
                live_id, paper_id = _setup_live_and_paper(coord, now_ns=t0)
                live_dbl = IsolatedBrokerTestDouble(
                    account_id=live_id,
                    environment="live",
                    read_only_market_gateway=True,
                )
                paper_dbl = IsolatedBrokerTestDouble(
                    account_id=paper_id, environment="paper"
                )
                coord.attach_venue_adapter(live_id, live_dbl)
                coord.attach_venue_adapter(paper_id, paper_dbl)

                # Default off: Live unauthorized and Paper disabled.
                init_live = coord.risk_engine.inspect_scope_state(
                    live_id, "alpha", now_ns=t0
                )
                self.assertFalse(init_live.live_authorized)
                self.assertFalse(init_live.live_grant_persistent)
                self.assertEqual(init_live.live_grant_mode, "none")
                self.assertIsNone(init_live.live_grant_expires_ns)
                self.assertFalse(init_live.entity_execution_enabled)

                # Persistent grant does not require ttl_ns and ignores 8h ceiling.
                with patch(
                    "fertile_finance.runtime.subaccount_risk.time.monotonic_ns",
                    return_value=mono0,
                ):
                    grant = coord.authorize_live_execution(
                        live_id,
                        operator="owner-admin",
                        issued_ns=t0,
                        ttl_ns=None,
                        persistent=True,
                        now_ns=t0,
                    )
                self.assertTrue(grant.persistent)
                self.assertIsNone(grant.expires_ns)
                self.assertIsNone(grant.monotonic_deadline_ns)
                self.assertEqual(grant.account_subject, token("ibkr", "U9001001"))

                coord.set_entity_execution_mode(
                    live_id, "execution_enabled", now_ns=t0 + 10
                )
                coord.set_subaccount_execution_mode(
                    live_id, "alpha", "execution_enabled", now_ns=t0 + 10
                )

                # Advance wall & monotonic clocks by 24h and 72h (> 8h cap).
                for hours, target_shares in ((24, 10), (72, 15)):
                    now_t = t0 + hours * HOUR_NS
                    mono_t = mono0 + hours * HOUR_NS
                    q = QuoteSnapshot(
                        symbol=SYM_A,
                        bid="99.95",
                        ask="100.00",
                        bid_size=500,
                        ask_size=500,
                        observed_ns=now_t - 1_000_000,
                    )
                    live_dbl.set_quote(q)
                    with patch(
                        "fertile_finance.runtime.subaccount_risk.time.monotonic_ns",
                        return_value=mono_t,
                    ):
                        snap = coord.risk_engine.inspect_scope_state(
                            live_id, "alpha", now_ns=now_t
                        )
                        self.assertTrue(snap.live_authorized)
                        self.assertTrue(snap.live_grant_persistent)
                        self.assertEqual(snap.live_grant_mode, "persistent")
                        self.assertIsNone(snap.live_grant_expires_ns)

                        report = coord.coordinate_cycle(
                            live_id,
                            [
                                SubAccountTargetIntent(
                                    sub_account_id="alpha",
                                    symbol=SYM_A,
                                    target_shares=target_shares,
                                    signal_ts_ns=now_t - 1_000_000,
                                )
                            ],
                            {SYM_A: q},
                            cycle_id=f"persist-{hours}h",
                            now_ns=now_t,
                        )
                    self.assertEqual(report.submitted_broker_order_count, 1)
                    # Simulate fill so next 72h cycle adds incremental shares cleanly.
                    parent = report.parent_orders[0]
                    coord.handle_broker_fill(
                        live_id,
                        BrokerFillFact(
                            broker_fill_id=f"fill-{hours}h",
                            tracking_id=parent.parent_tracking_id,
                            broker_order_id=parent.broker_order_id,
                            symbol=SYM_A,
                            side="buy",
                            filled_quantity=parent.total_quantity,
                            fill_price=D("100.00"),
                            broker_fee=D("1.00"),
                            at_ms=now_t // 1_000_000,
                        ),
                        now_ns=now_t + 100,
                    )

                # Paper stayed completely isolated (0 orders submitted to paper double).
                self.assertEqual(len(paper_dbl.submitted_orders), 0)

                # Pre-approval signal (before armed_ns) is still rejected.
                pre_approval = coord.risk_engine.evaluate_and_reserve(
                    PreOrderRequest(
                        tracking_id="trk-pre-approval",
                        account_id=live_id,
                        sub_account_id="alpha",
                        symbol=SYM_A,
                        side="buy",
                        quantity=1,
                        limit_price=D("100.00"),
                        quote_ts_ns=t0 + 100,
                        signal_ts_ns=t0 - 1,
                        now_ns=t0 + 200,
                    )
                )
                self.assertFalse(pre_approval.allowed)
                self.assertEqual(pre_approval.reason, "live_preapproval_signal")

    def test_idempotent_enable_revoke_and_persisted_closed_state_across_restart_reconnect(
        self,
    ) -> None:
        with TemporaryDirectory() as tmp:
            db_path = Path(tmp).resolve() / "subaccounts.sqlite3"
            t0 = 1_770_000_000_000_000_000

            with SubAccountCoordinator(db_path) as coord:
                live_id, paper_id = _setup_live_and_paper(coord, now_ns=t0)

                # Paper strictly rejects Live authorization calls.
                with self.assertRaises(RiskError) as env_err:
                    coord.risk_engine.authorize_live_execution(
                        paper_id,
                        operator="owner-admin",
                        issued_ns=t0,
                        persistent=True,
                        now_ns=t0,
                    )
                self.assertEqual(env_err.exception.code, "live_environment_required")

                # Enable persistent Live grant, then repeat idempotently 12h later.
                g1 = coord.authorize_live_execution(
                    live_id,
                    operator="owner-admin",
                    issued_ns=t0,
                    persistent=True,
                    now_ns=t0,
                )
                g2 = coord.authorize_live_execution(
                    live_id,
                    operator="owner-admin",
                    issued_ns=t0 + 12 * HOUR_NS,
                    persistent=True,
                    now_ns=t0 + 12 * HOUR_NS,
                )
                self.assertEqual(g1.issued_ns, g2.issued_ns)
                self.assertEqual(g1.armed_ns, g2.armed_ns)
                self.assertTrue(g2.persistent)

                coord.set_entity_execution_mode(
                    live_id, "execution_enabled", now_ns=t0 + 12 * HOUR_NS + 10
                )
                coord.set_subaccount_execution_mode(
                    live_id,
                    "alpha",
                    "execution_enabled",
                    now_ns=t0 + 12 * HOUR_NS + 10,
                )

                # Idempotent close immediately revokes and blocks new orders.
                coord.revoke_live_execution(
                    live_id,
                    operator="owner-admin",
                    reason="operator_closed_switch",
                    now_ns=t0 + 13 * HOUR_NS,
                )
                coord.revoke_live_execution(
                    live_id,
                    operator="owner-admin",
                    reason="operator_closed_switch_retry",
                    now_ns=t0 + 13 * HOUR_NS + 10,
                )

                snap = coord.risk_engine.inspect_scope_state(
                    live_id, "alpha", now_ns=t0 + 13 * HOUR_NS + 20
                )
                self.assertFalse(snap.live_authorized)
                self.assertFalse(snap.live_grant_persistent)
                self.assertEqual(snap.live_grant_mode, "none")
                self.assertFalse(snap.entity_execution_enabled)
                self.assertFalse(snap.sub_account_execution_enabled)

                blocked = coord.risk_engine.evaluate_and_reserve(
                    PreOrderRequest(
                        tracking_id="trk-after-revoke",
                        account_id=live_id,
                        sub_account_id="alpha",
                        symbol=SYM_A,
                        side="buy",
                        quantity=5,
                        limit_price=D("100.00"),
                        quote_ts_ns=t0 + 13 * HOUR_NS + 25,
                        signal_ts_ns=t0 + 13 * HOUR_NS + 25,
                        now_ns=t0 + 13 * HOUR_NS + 30,
                    )
                )
                self.assertFalse(blocked.allowed)
                self.assertEqual(blocked.reason, "entity_execution_disabled")

                # Audit history captured authorize, idempotent authorize, revoke, idempotent revoke.
                history = coord.risk_engine.list_live_grant_history(account_id=live_id)
                self.assertEqual(
                    [h["action"] for h in history],
                    [
                        "authorize_persistent",
                        "authorize_persistent_idempotent",
                        "revoke",
                        "revoke_idempotent",
                    ],
                )

                # Reconnect keeps closed state closed.
                coord.handle_broker_reconnect(live_id, now_ns=t0 + 14 * HOUR_NS)
                self.assertFalse(
                    coord.risk_engine.inspect_scope_state(
                        live_id, now_ns=t0 + 14 * HOUR_NS + 10
                    ).live_authorized
                )

            # Cold restart keeps revoked persistent authorization closed.
            with SubAccountCoordinator(
                db_path, reset_execution_on_startup=False
            ) as restarted:
                snap2 = restarted.risk_engine.inspect_scope_state(
                    live_id, "alpha", now_ns=t0 + 15 * HOUR_NS
                )
                self.assertFalse(snap2.live_authorized)
                self.assertFalse(snap2.live_grant_persistent)
                self.assertFalse(snap2.entity_execution_enabled)
                with self.assertRaises(RiskError) as ctx:
                    restarted.set_entity_execution_mode(
                        live_id, "execution_enabled", now_ns=t0 + 15 * HOUR_NS + 5
                    )
                self.assertEqual(ctx.exception.code, "live_authorization_missing")

    def test_restart_and_reconnect_preserve_persistent_choice_but_gate_recovery(
        self,
    ) -> None:
        with TemporaryDirectory() as tmp:
            db_path = Path(tmp).resolve() / "subaccounts.sqlite3"
            t0 = 1_770_000_000_000_000_000

            with SubAccountCoordinator(db_path) as coord:
                live_id, paper_id = _setup_live_and_paper(coord, now_ns=t0)
                coord.authorize_live_execution(
                    live_id,
                    operator="owner-admin",
                    issued_ns=t0,
                    persistent=True,
                    now_ns=t0,
                )
                coord.set_entity_execution_mode(
                    live_id, "execution_enabled", now_ns=t0 + 10
                )
                coord.set_subaccount_execution_mode(
                    live_id, "alpha", "execution_enabled", now_ns=t0 + 10
                )
                coord.set_entity_execution_mode(
                    paper_id, "execution_enabled", now_ns=t0 + 10
                )
                coord.set_subaccount_execution_mode(
                    paper_id, "alpha", "execution_enabled", now_ns=t0 + 10
                )

                # Broker reconnect preserves persistent Live authorization choice,
                # disarms Live execution until recovery checks complete, and never touches Paper.
                coord.handle_broker_reconnect(live_id, now_ns=t0 + 100)
                after_rc = coord.risk_engine.inspect_scope_state(
                    live_id, "alpha", now_ns=t0 + 110
                )
                self.assertTrue(after_rc.live_authorized)
                self.assertTrue(after_rc.live_grant_persistent)
                self.assertEqual(after_rc.live_grant_mode, "persistent")
                self.assertFalse(after_rc.entity_execution_enabled)
                self.assertFalse(after_rc.sub_account_execution_enabled)

                paper_after_rc = coord.risk_engine.inspect_scope_state(
                    paper_id, "alpha", now_ns=t0 + 110
                )
                self.assertTrue(paper_after_rc.entity_execution_enabled)
                self.assertTrue(paper_after_rc.sub_account_execution_enabled)

                # If reconciliation is dirty after abnormal reconnect, re-enabling fails.
                with coord.risk_engine._immediate_tx() as db:
                    db.execute(
                        "UPDATE entity_accounts SET reconciliation_clean = 0, reconciliation_reason = 'position_mismatch' WHERE account_id = ?",
                        (live_id,),
                    )
                with self.assertRaises(CoordinatorError) as rec_err:
                    coord.set_entity_execution_mode(
                        live_id, "execution_enabled", now_ns=t0 + 120
                    )
                self.assertEqual(
                    rec_err.exception.code, "reconciliation_or_quarantine_block"
                )

                # Once reconciliation is verified clean, re-enable succeeds WITHOUT re-authorizing!
                coord.risk_engine.acknowledge_external_and_reconciliation(
                    live_id, operator="owner-admin", now_ns=t0 + 130
                )
                coord.set_entity_execution_mode(
                    live_id, "execution_enabled", now_ns=t0 + 140
                )
                coord.set_subaccount_execution_mode(
                    live_id, "alpha", "execution_enabled", now_ns=t0 + 140
                )

            # Cold restart (default reset_execution_on_startup=True):
            # persistent Live authorization choice is preserved, execution is disarmed until verified.
            with SubAccountCoordinator(
                db_path, reset_execution_on_startup=True
            ) as cold:
                t_cold = t0 + 20 * HOUR_NS
                cold_live = cold.risk_engine.inspect_scope_state(
                    live_id, "alpha", now_ns=t_cold
                )
                self.assertTrue(cold_live.live_authorized)
                self.assertTrue(cold_live.live_grant_persistent)
                self.assertFalse(cold_live.entity_execution_enabled)
                self.assertFalse(cold_live.sub_account_execution_enabled)

                # Re-arming after verification reuses the persistent grant > 8h later.
                cold.set_entity_execution_mode(
                    live_id, "execution_enabled", now_ns=t_cold + 10
                )
                cold.set_subaccount_execution_mode(
                    live_id, "alpha", "execution_enabled", now_ns=t_cold + 10
                )

                # An uncertain_disconnected order blocks new orders until reconciled (no duplicate send).
                dbl = IsolatedBrokerTestDouble(
                    account_id=live_id,
                    environment="live",
                    read_only_market_gateway=True,
                )
                dbl.fail_next_submit_disconnect = True
                cold.attach_venue_adapter(live_id, dbl)
                q1 = QuoteSnapshot(
                    symbol=SYM_A,
                    bid="99.95",
                    ask="100.00",
                    bid_size=500,
                    ask_size=500,
                    observed_ns=t_cold + 15,
                )
                dbl.set_quote(q1)
                rep1 = cold.coordinate_cycle(
                    live_id,
                    [
                        SubAccountTargetIntent(
                            sub_account_id="alpha",
                            symbol=SYM_A,
                            target_shares=5,
                            signal_ts_ns=t_cold + 15,
                        )
                    ],
                    {SYM_A: q1},
                    cycle_id="disconnect-1",
                    now_ns=t_cold + 20,
                )
                self.assertEqual(rep1.submitted_broker_order_count, 0)
                rep2 = cold.coordinate_cycle(
                    live_id,
                    [
                        SubAccountTargetIntent(
                            sub_account_id="alpha",
                            symbol=SYM_A,
                            target_shares=5,
                            signal_ts_ns=t_cold + 25,
                        )
                    ],
                    {SYM_A: q1},
                    cycle_id="disconnect-2",
                    now_ns=t_cold + 30,
                )
                self.assertEqual(rep2.submitted_broker_order_count, 0)
                self.assertEqual(
                    rep2.outcomes[0].reason, "reconcile_open_orders_required"
                )

    def test_account_rebind_and_profile_change_prevent_grant_transfer(self) -> None:
        with TemporaryDirectory() as tmp:
            db_path = Path(tmp).resolve() / "subaccounts.sqlite3"
            t0 = 1_770_000_000_000_000_000

            with SubAccountCoordinator(db_path) as coord:
                live_id, _ = _setup_live_and_paper(coord, now_ns=t0)
                coord.authorize_live_execution(
                    live_id,
                    operator="owner-admin",
                    issued_ns=t0,
                    persistent=True,
                    now_ns=t0,
                )
                coord.set_entity_execution_mode(
                    live_id, "execution_enabled", now_ns=t0 + 10
                )
                coord.set_subaccount_execution_mode(
                    live_id, "alpha", "execution_enabled", now_ns=t0 + 10
                )

                # Mutating bound IBKR subject to another account immediately blocks execution!
                with coord.risk_engine._immediate_tx() as db:
                    db.execute(
                        "UPDATE ibkr_entity_bindings SET subject = ? WHERE account_id = ?",
                        (token("ibkr", "U9999999"), live_id),
                    )
                blocked_rebind = coord.risk_engine.evaluate_and_reserve(
                    PreOrderRequest(
                        tracking_id="trk-rebound-account",
                        account_id=live_id,
                        sub_account_id="alpha",
                        symbol=SYM_A,
                        side="buy",
                        quantity=2,
                        limit_price=D("100.00"),
                        quote_ts_ns=t0 + 20,
                        signal_ts_ns=t0 + 20,
                        now_ns=t0 + 30,
                    )
                )
                self.assertFalse(blocked_rebind.allowed)
                self.assertEqual(
                    blocked_rebind.reason, "live_authorization_account_changed"
                )
                self.assertFalse(
                    coord.risk_engine.inspect_scope_state(
                        live_id, now_ns=t0 + 35
                    ).live_authorized
                )

                # Restore original IBKR subject and verify parent risk profile change revokes grant.
                with coord.risk_engine._immediate_tx() as db:
                    db.execute(
                        "UPDATE ibkr_entity_bindings SET subject = ? WHERE account_id = ?",
                        (token("ibkr", "U9001001"), live_id),
                    )
                self.assertTrue(
                    coord.risk_engine.inspect_scope_state(
                        live_id, now_ns=t0 + 40
                    ).live_authorized
                )
                coord.bind_entity_risk_profile(
                    live_id,
                    _parent_profile("live-parent", version=2, max_order="20000"),
                    now_ns=t0 + 50,
                )
                after_prof = coord.risk_engine.inspect_scope_state(
                    live_id, "alpha", now_ns=t0 + 60
                )
                self.assertFalse(after_prof.live_authorized)
                self.assertFalse(after_prof.entity_execution_enabled)
                self.assertFalse(after_prof.sub_account_execution_enabled)
                actions = [
                    h["action"]
                    for h in coord.risk_engine.list_live_grant_history(
                        account_id=live_id
                    )
                ]
                self.assertIn("revoke_profile_changed", actions)

    def test_legacy_database_migration_never_silently_upgrades_temporary_grants(
        self,
    ) -> None:
        with TemporaryDirectory() as tmp:
            db_path = Path(tmp).resolve() / "legacy-subaccounts.sqlite3"
            now = time.time_ns()

            # Bootstrap a current DB, then downgrade entity_live_grants to legacy schema
            # (without persistent / account_subject columns) with active & expired temp grants.
            with SubAccountCoordinator(db_path) as coord:
                for aid in ("live_active_legacy", "live_expired_legacy"):
                    coord.register_entity_account(
                        aid,
                        environment="live",
                        currency="USD",
                        verified_capital=D("100000"),
                        now_ns=now - 10_000,
                    )
                    coord.bind_entity_risk_profile(
                        aid, _parent_profile(f"{aid}-p"), now_ns=now - 9_000
                    )
                    coord.record_preflight_check(
                        aid,
                        passed=True,
                        preflight_digest=PREFLIGHT_DIGEST,
                        read_only_market_gateway=True,
                        now_ns=now - 8_000,
                    )

            with sqlite3.connect(db_path) as raw:
                dig_active = raw.execute(
                    "SELECT risk_profile_digest FROM entity_accounts WHERE account_id = 'live_active_legacy'"
                ).fetchone()[0]
                dig_expired = raw.execute(
                    "SELECT risk_profile_digest FROM entity_accounts WHERE account_id = 'live_expired_legacy'"
                ).fetchone()[0]
                raw.execute("DROP TABLE entity_live_grants")
                raw.execute(
                    """
                    CREATE TABLE entity_live_grants (
                        account_id TEXT PRIMARY KEY,
                        operator TEXT NOT NULL,
                        parent_profile_digest TEXT NOT NULL,
                        issued_ns INTEGER NOT NULL,
                        armed_ns INTEGER NOT NULL,
                        expires_ns INTEGER NOT NULL,
                        revoked INTEGER NOT NULL DEFAULT 0,
                        updated_ns INTEGER NOT NULL,
                        FOREIGN KEY (account_id) REFERENCES entity_accounts(account_id)
                    )
                    """
                )
                raw.execute(
                    """
                    INSERT INTO entity_live_grants VALUES
                    ('live_active_legacy', 'legacy-op', ?, ?, ?, ?, 0, ?),
                    ('live_expired_legacy', 'legacy-op', ?, ?, ?, ?, 0, ?)
                    """,
                    (
                        dig_active,
                        now - 1_000,
                        now - 1_000,
                        now + HOUR_NS,
                        now - 1_000,
                        dig_expired,
                        now - 2 * HOUR_NS,
                        now - 2 * HOUR_NS,
                        now - HOUR_NS,
                        now - 2 * HOUR_NS,
                    ),
                )
                raw.commit()

            # Reopen with reset_execution_on_startup=False to prove zero silent upgrade!
            with SubAccountCoordinator(
                db_path, reset_execution_on_startup=False
            ) as upgraded:
                with upgraded.risk_engine._immediate_tx() as db:
                    rows = {
                        r["account_id"]: (int(r["persistent"]), int(r["revoked"]))
                        for r in db.execute(
                            "SELECT account_id, persistent, revoked FROM entity_live_grants"
                        ).fetchall()
                    }
                self.assertEqual(rows["live_active_legacy"], (0, 1))
                self.assertEqual(rows["live_expired_legacy"], (0, 1))

                for aid in ("live_active_legacy", "live_expired_legacy"):
                    snap = upgraded.risk_engine.inspect_scope_state(aid, now_ns=now)
                    self.assertFalse(snap.live_authorized)
                    self.assertFalse(snap.live_grant_persistent)
                    self.assertEqual(snap.live_grant_mode, "none")

                # Legacy temporary grant API still enforces the 8h cap.
                with self.assertRaises(ValueError):
                    upgraded.authorize_live_execution(
                        "live_active_legacy",
                        operator="owner-admin",
                        issued_ns=now,
                        ttl_ns=MAX_LIVE_AUTH_TTL_NS + 1,
                        persistent=False,
                        now_ns=now,
                    )
                with self.assertRaises(RiskError) as missing_ttl:
                    upgraded.authorize_live_execution(
                        "live_active_legacy",
                        operator="owner-admin",
                        issued_ns=now,
                        ttl_ns=None,
                        persistent=False,
                        now_ns=now,
                    )
                self.assertEqual(missing_ttl.exception.code, "invalid_ttl_ns")

    def test_authority_persistent_live_grant_and_recovery_gates(self) -> None:
        with TemporaryDirectory() as tmp:
            root = Path(tmp).resolve()
            data = root / "data"
            lab = root / "lab"
            (data / "private-subaccounts").mkdir(mode=0o700, parents=True)
            lab.mkdir(mode=0o700, parents=True)
            db_path = data / "private-subaccounts" / "subaccounts.sqlite3"
            t0 = 1_770_000_000_000_000_000
            mono0 = 50_000_000_000_000

            with SubAccountCoordinator(db_path) as coord:
                live_id, paper_id = _setup_live_and_paper(coord, now_ns=t0)
                grant = coord.authorize_live_execution(
                    live_id,
                    operator="owner-admin",
                    issued_ns=t0,
                    persistent=True,
                    now_ns=t0,
                )
                self.assertTrue(grant.persistent)
                coord.set_entity_execution_mode(
                    live_id, "execution_enabled", now_ns=t0 + 10
                )
                coord.set_subaccount_execution_mode(
                    live_id, "alpha", "execution_enabled", now_ns=t0 + 10
                )

                # Create local quote execution grant and routes file.
                quote_grant = {
                    "schema": "equs-mini-execution-grant.v1",
                    "license": "synthetic.non-display",
                    "purpose": "execution_non_display",
                    "socket": str(lab / "quotes.sock"),
                }
                store(lab, "execution-grant.json", quote_grant, replace=True)
                quote_sha = digest(quote_grant)
                routes_live = {
                    "schema": "account-routes.v1",
                    "channel": "live",
                    "account_id": live_id,
                    "contracts": {SYM_A: 42},
                    "quote_sha256": quote_sha,
                }
                store(
                    data / "private-subaccounts",
                    "routes-live.json",
                    routes_live,
                    replace=True,
                )
                routes_paper = {
                    "schema": "account-routes.v1",
                    "channel": "paper",
                    "account_id": paper_id,
                    "contracts": {SYM_A: 42},
                    "quote_sha256": quote_sha,
                }
                store(
                    data / "private-subaccounts",
                    "routes-paper.json",
                    routes_paper,
                    replace=True,
                )

                with coord.risk_engine._immediate_tx() as db:
                    live_target_sha = digest(identity(db, "live", live_id))
                    paper_target_sha = digest(identity(db, "paper", paper_id))

                class FakeFeed:
                    def __init__(self, path: Path) -> None:
                        self.grant = path
                        self.digest = quote_sha

                    def __eq__(self, other: object) -> bool:
                        return isinstance(other, FakeFeed) and (
                            self.grant,
                            self.digest,
                        ) == (other.grant, other.digest)

                def _open_authority(
                    channel: str,
                    payload: dict[str, object],
                    *,
                    now_val: int,
                    mono_val: int,
                ) -> tuple[Authority, int]:
                    r_fd, w_fd = os.pipe()
                    os.write(w_fd, encode(payload))
                    try:
                        with (
                            patch(
                                "fertile_finance.runtime.account_authority.time.time_ns",
                                return_value=now_val,
                            ),
                            patch(
                                "fertile_finance.runtime.account_authority.time.monotonic_ns",
                                return_value=mono_val,
                            ),
                            patch(
                                "fertile_finance.runtime.account_authority.pretrade_quotes.Equity.open",
                                side_effect=lambda p: FakeFeed(p),
                            ),
                        ):
                            auth = Authority(coord, lab, data, channel, r_fd)
                            return auth, w_fd
                    except BaseException:
                        os.close(r_fd)
                        os.close(w_fd)
                        raise

                # 1. Start worker 24h after persistent Live grant was issued, then check at 72h!
                t_24h = t0 + 24 * HOUR_NS
                t_72h = t0 + 72 * HOUR_NS
                live_permit = {
                    "schema": "account-worker.v1",
                    "channel": "live",
                    "account_id": live_id,
                    "account": "U9001001",
                    "issued_ns": t_24h,
                    "target_sha256": live_target_sha,
                    "route_sha256": digest(routes_live),
                    "live_grant": {
                        "accountId": live_id,
                        "reference": "owner-admin",
                        "issuedNs": str(t0),
                        "persistent": True,
                    },
                }
                auth, w_fd = _open_authority(
                    "live",
                    live_permit,
                    now_val=t_24h,
                    mono_val=mono0 + 24 * HOUR_NS,
                )
                try:
                    with (
                        patch(
                            "fertile_finance.runtime.account_authority.time.time_ns",
                            return_value=t_72h,
                        ),
                        patch(
                            "fertile_finance.runtime.account_authority.time.monotonic_ns",
                            return_value=mono0 + 72 * HOUR_NS,
                        ),
                        patch(
                            "fertile_finance.runtime.account_authority.pretrade_quotes.Equity.open",
                            side_effect=lambda p: FakeFeed(p),
                        ),
                    ):
                        with auth.exclusive(data):
                            auth.check()

                        # Pending execution in channel decision ledger blocks exclusive().
                        from hashlib import sha256

                        dec_dir = data / "finance-state" / "decisions"
                        dec_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
                        dec_file = dec_dir / (
                            "live-" + sha256(b"U9001001").hexdigest()[:24] + ".sqlite3"
                        )
                        with _ledger(dec_file) as ldb:
                            ldb.execute(
                                """
                                INSERT INTO executions (
                                    ref, replay_offset, plan, instrument, signal_ns,
                                    target, previous, delta, price, status, filled,
                                    con_id, created_ns
                                ) VALUES ('r1', 1, 'plan', 'SYN.XNYS', '1',
                                          10, 0, 10, '100.00', 'pending', NULL,
                                          42, '1')
                                """
                            )
                            ldb.commit()
                        with self.assertRaises(Halt) as pend_err:
                            with auth.exclusive(data):
                                pass
                        self.assertEqual(str(pend_err.exception), "reconcile_required")

                        with _ledger(dec_file) as ldb:
                            ldb.execute("DELETE FROM executions")
                            ldb.commit()

                        # Dirty reconciliation blocks check().
                        with coord.risk_engine._immediate_tx() as db:
                            db.execute(
                                "UPDATE entity_accounts SET reconciliation_clean = 0 WHERE account_id = ?",
                                (live_id,),
                            )
                        with self.assertRaises(Halt) as dirty_err:
                            auth.check()
                        self.assertEqual(str(dirty_err.exception), "preflight_required")
                        with coord.risk_engine._immediate_tx() as db:
                            db.execute(
                                "UPDATE entity_accounts SET reconciliation_clean = 1 WHERE account_id = ?",
                                (live_id,),
                            )

                        # Changing ibkr_entity_bindings.subject blocks check() with binding_changed.
                        with coord.risk_engine._immediate_tx() as db:
                            db.execute(
                                "UPDATE ibkr_entity_bindings SET subject = ? WHERE account_id = ?",
                                (token("ibkr", "U8888888"), live_id),
                            )
                        with self.assertRaises(Halt) as subj_err:
                            auth.check()
                        self.assertEqual(str(subj_err.exception), "binding_changed")
                        with coord.risk_engine._immediate_tx() as db:
                            db.execute(
                                "UPDATE ibkr_entity_bindings SET subject = ? WHERE account_id = ?",
                                (token("ibkr", "U9001001"), live_id),
                            )

                        # Revoking persistent grant in DB blocks check() immediately.
                        coord.revoke_live_execution(live_id, now_ns=t_72h + 5)
                        with self.assertRaises(Halt) as rev_err:
                            auth.check()
                        self.assertEqual(
                            str(rev_err.exception), "authorization_required"
                        )
                finally:
                    os.close(auth.fd)
                    os.close(w_fd)

                # 2. Paper channel still strictly rejects any live_grant in account-worker.v1.
                bad_paper_permit = {
                    "schema": "account-worker.v1",
                    "channel": "paper",
                    "account_id": paper_id,
                    "account": "DU9001001",
                    "issued_ns": t_24h,
                    "target_sha256": paper_target_sha,
                    "route_sha256": digest(routes_paper),
                    "live_grant": {
                        "accountId": paper_id,
                        "reference": "owner-admin",
                        "issuedNs": str(t0),
                        "persistent": True,
                    },
                }
                with self.assertRaises(Halt) as paper_err:
                    _open_authority(
                        "paper",
                        bad_paper_permit,
                        now_val=t_24h,
                        mono_val=mono0 + 24 * HOUR_NS,
                    )
                self.assertEqual(str(paper_err.exception), "authorization_required")

                # 3. A temporary DB grant (persistent=0) cannot be claimed as persistent=True.
                coord.authorize_live_execution(
                    live_id,
                    operator="owner-admin",
                    issued_ns=t_24h,
                    ttl_ns=HOUR_NS,
                    persistent=False,
                    now_ns=t_24h,
                )
                spoof_permit = json.loads(json.dumps(live_permit))
                spoof_permit["live_grant"]["issuedNs"] = str(t_24h)
                with self.assertRaises(Halt) as spoof_err:
                    _open_authority(
                        "live",
                        spoof_permit,
                        now_val=t_24h,
                        mono_val=mono0 + 24 * HOUR_NS,
                    )
                self.assertEqual(str(spoof_err.exception), "authorization_required")


if __name__ == "__main__":
    unittest.main()
