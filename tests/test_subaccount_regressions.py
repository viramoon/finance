"""Synthetic coordinator boundary cases. No real broker or strategy process."""

from concurrent.futures import ThreadPoolExecutor
from decimal import Decimal, ROUND_DOWN, ROUND_UP, localcontext
import unittest
from typing import Any
from unittest.mock import patch

import test_subaccount_coordinator_and_reconcile as fixture
from fertile_finance.runtime.subaccount_coordinator import (
    BrokerDisconnectError,
    BrokerFillFact,
    BrokerOpenOrderFact,
    CoordinatorError,
    SubAccountCoordinator,
    SubAccountTargetIntent,
)

AID = "paper_agg"
A = fixture.SYM_A
B = fixture.SYM_B


class AccountCase(unittest.TestCase):
    def setUp(self):
        case = fixture.QuoteVerificationTests()
        self.addCleanup(case.doCleanups)
        case.setUp()
        self.coord, self.broker, self.now = case.coord, case.broker, case.now
        self.engine = self.coord.risk_engine
        self.path = self.engine._db_path

    def restart(self):
        self.coord.close()
        self.coord = self.enterContext(SubAccountCoordinator(self.path))
        self.engine = self.coord.risk_engine

    def quote(self, sym=A, price="10"):
        q = fixture._quote(sym, price, self.now)
        self.broker.set_quote(q)
        return q

    def send(self, qty=2, sym=A, price="10", **kwargs):
        self.now += 10
        q = self.quote(sym, price)
        intent = SubAccountTargetIntent(
            sub_account_id="sub_a",
            symbol=sym,
            target_shares=qty,
            signal_ts_ns=self.now,
            **kwargs,
        )
        return self.coord.coordinate_cycle(AID, [intent], {sym: q}, now_ns=self.now)

    def fill(self, order, name="f1", **overrides):
        args: dict[str, Any] = dict(
            broker_fill_id=name,
            symbol=order.symbol,
            side=order.side,
            filled_quantity=1,
            fill_price=order.limit_price,
            broker_fee="0.10",
            at_ms=self.now // 10**6,
            tracking_id=order.parent_tracking_id,
        )
        return BrokerFillFact(**(args | overrides))

    def settle(self, fill):
        return self.coord.handle_broker_fill(AID, fill, now_ns=self.now + 1)

    def row(self, table, columns):
        with self.engine._immediate_tx() as db:
            return tuple(db.execute(f"SELECT {columns} FROM {table}").fetchone())


class FillTests(AccountCase):
    def test_interruption_rolls_back_entire_fill(self):
        order = self.send().parent_orders[0]
        fill = self.fill(order)
        original = self.engine.settle_reservation_fill

        def interrupt(*args, **kwargs):
            original(*args, **kwargs)
            raise OSError("synthetic interruption")

        with (
            patch.object(self.engine, "settle_reservation_fill", interrupt),
            self.assertRaises(OSError),
        ):
            self.settle(fill)
        self.restart()
        self.settle(fill)
        self.assertTrue(self.settle(fill).duplicate_ignored)
        self.assertEqual(
            self.row("order_reservations", "filled_quantity,reserved_cash"), (1, "10")
        )
        self.assertEqual(self.row("virtual_sub_accounts", "fees_paid"), ("0.1",))
        self.assertEqual(self.row("coordinated_parent_orders", "filled_quantity"), (1,))
        self.assertEqual(self.row("attribution_snapshots", "count(*)"), (1,))

    def test_concurrent_callbacks(self):
        order = self.send().parent_orders[0]
        with ThreadPoolExecutor(max_workers=4) as pool:
            replies = list(
                pool.map(
                    self.settle,
                    [self.fill(order, name) for name in ("a", "b", "a", "b")],
                )
            )
        self.assertEqual(sum(r.duplicate_ignored for r in replies), 2)
        self.assertEqual(
            self.row(
                "coordinated_parent_orders", "filled_quantity,status,total_broker_fee"
            ),
            (2, "filled", "0.2"),
        )
        self.assertEqual(self.row("coordinated_fill_receipts", "count(*)"), (2,))

    def test_caller_precision_cannot_change_fees(self):
        order = self.send().parent_orders[0]
        with localcontext() as ctx:
            ctx.prec = 4
            self.settle(self.fill(order, "a", broker_fee="0.01234"))
            self.settle(self.fill(order, "b", broker_fee="0.000001"))
        self.assertEqual(
            self.row("coordinated_parent_orders", "total_broker_fee"), ("0.012341",)
        )
        self.assertEqual(self.row("virtual_sub_accounts", "fees_paid"), ("0.012341",))

    def test_split_sales_keep_subcent_attribution_in_caller_contexts(self):
        buy = self.send().parent_orders[0]
        self.settle(
            self.fill(
                buy, filled_quantity=2, broker_fee="0.000000000000000000000000000001"
            )
        )
        sell = self.send(0, price="80.06").parent_orders[0]
        # The synthetic bid is five cents below the ask.
        self.assertEqual(sell.limit_price, Decimal("80.01"))
        for n, rounding in enumerate((ROUND_DOWN, ROUND_UP)):
            with localcontext(prec=4, rounding=rounding):
                self.settle(self.fill(sell, f"exit-{n}", broker_fee="0.035"))
        expected = Decimal("139.949999999999999999999999999999")
        with localcontext(prec=4):
            report = fixture.build_attribution_breakdown(self.path, AID)["paper"]
        self.assertEqual(report.net_realized_pnl, expected)
        self.assertEqual(report.known_fees, Decimal("0.070000000000000000000000000001"))
        self.assertEqual(
            self.row("virtual_sub_accounts", "realized_pnl"), (str(expected),)
        )

    def test_late_commission_requires_reconciliation_after_restart(self):
        order = self.send().parent_orders[0]
        self.settle(self.fill(order, broker_fee=None))
        with self.assertRaisesRegex(
            CoordinatorError, "conflicting_duplicate_fill_callback"
        ):
            self.settle(self.fill(order))
        self.restart()
        self.assertFalse(self.engine.inspect_scope_state(AID).reconciliation_clean)
        self.assertEqual(
            self.row("coordinated_fill_receipts", "count(*),broker_fee"), (1, None)
        )

    def test_bad_fills_do_not_overwrite_parent(self):
        order = self.send().parent_orders[0]
        for change in [
            dict(broker_order_id="other"),
            dict(fill_price="11"),
            dict(filled_quantity=3),
        ]:
            with self.assertRaises(CoordinatorError):
                self.settle(self.fill(order, **change))
        self.assertEqual(self.row("coordinated_fill_receipts", "count(*)"), (0,))
        self.assertFalse(self.engine.inspect_scope_state(AID).reconciliation_clean)

    def test_duplicate_and_contradictory_orders_block_recovery(self):
        self.broker.fail_next_submit_disconnect = True
        order = self.send().parent_orders[0]
        self.broker.inject_external_open_order(
            BrokerOpenOrderFact(
                "other", B, "sell", 80, 40, Decimal("40"), order.parent_tracking_id
            )
        )
        self.assertEqual(self.coord.reconcile_open_orders(AID).confirmed_open_orders, 0)
        self.assertIsNone(
            self.coord.get_parent_order(order.parent_tracking_id).broker_order_id
        )
        self.assertFalse(self.engine.inspect_scope_state(AID).reconciliation_clean)


class PreflightTests(AccountCase):
    def add_second_account(self):
        self.coord.register_sub_account(
            AID,
            "sub_b",
            allocated_capital="50000",
            strategy_id="b",
            strategy_version="1",
            strategy_digest=fixture.DIGEST_B,
            now_ns=self.now,
        )
        self.coord.bind_subaccount_risk_profile(
            AID, "sub_b", fixture._child_profile("child-b", "50000")
        )
        self.coord.set_subaccount_execution_mode(
            AID, "sub_b", "execution_enabled", now_ns=self.now
        )
        self.now += 1

    def test_long_broker_identity_across_two_legs_and_retry(self):
        self.add_second_account()
        intents = [
            SubAccountTargetIntent(
                sub_account_id=sid, symbol=A, target_shares=2, signal_ts_ns=self.now
            )
            for sid in ("sub_a", "sub_b")
        ]
        (order,) = self.coord.coordinate_cycle(
            AID, intents, {A: self.quote()}, now_ns=self.now
        ).parent_orders
        fill = self.fill(order, "y" * 79, filled_quantity=4, broker_fee="0.012345")
        with localcontext(prec=4):
            self.settle(fill)
        self.restart()
        self.assertTrue(self.settle(fill).duplicate_ignored)
        with self.engine._immediate_tx() as db:
            rows = db.execute(
                "SELECT event_ref,fee FROM attribution_snapshots"
            ).fetchall()
        self.assertEqual(len(rows), 2)
        self.assertEqual(len({row[0] for row in rows}), 2)
        self.assertTrue(all(len(row[0]) <= 79 for row in rows))
        self.assertEqual(sum(Decimal(row[1]) for row in rows), Decimal("0.012345"))

    def test_total_parent_limit_and_release(self):
        self.add_second_account()
        q = self.quote(price="100")
        for n, count in [(300, 0), (250, 1)]:
            self.now += 1
            orders = [
                SubAccountTargetIntent(
                    sub_account_id=s, symbol=A, target_shares=n, signal_ts_ns=self.now
                )
                for s in ("sub_a", "sub_b")
            ]
            result = self.coord.coordinate_cycle(AID, orders, {A: q}, now_ns=self.now)
            self.assertEqual(result.submitted_broker_order_count, count)
            if not count:
                self.assertEqual(
                    result.outcomes[0].reason, "parent_max_order_notional_exceeded"
                )
                self.assertEqual(
                    self.engine.inspect_scope_state(AID).reserved_cash, Decimal(0)
                )
        self.assertEqual(self.broker.submitted_orders[0].quantity, 500)

    def test_multiplier_must_match_other_legs_and_positions(self):
        self.add_second_account()
        order = self.send(multiplier=100).parent_orders[0]
        for phase in ("open", "filled"):
            if phase == "filled":
                self.settle(self.fill(order, filled_quantity=2))
            self.now += 1
            intent = SubAccountTargetIntent(
                sub_account_id="sub_b", symbol=A, target_shares=1, signal_ts_ns=self.now
            )
            result = self.coord.coordinate_cycle(
                AID, [intent], {A: self.quote()}, now_ns=self.now
            )
            self.assertEqual(
                result.outcomes[0].reason, "instrument_multiplier_mismatch"
            )
        self.assertEqual(
            self.send(0).outcomes[0].reason, "instrument_multiplier_mismatch"
        )
        self.assertEqual(len(self.broker.submitted_orders), 1)

    def test_two_symbols_independent_and_no_future_watermark(self):
        # The deliberately stale quote must still be newer than activation.
        self.now += 101 * 10**9
        q = self.quote()
        q2 = self.quote(B)

        def signal(sym, ts, qty):
            return SubAccountTargetIntent(
                sub_account_id="sub_a", symbol=sym, target_shares=qty, signal_ts_ns=ts
            )

        ts = self.now + 1
        for delta in (10**12, -100 * 10**9):
            result = self.coord.coordinate_cycle(
                AID, [signal(A, ts + delta, 0)], {A: q}, now_ns=ts
            )
            self.assertEqual(result.outcomes[0].reason, "stale_or_invalid_signal")
        result = self.coord.coordinate_cycle(
            AID, [signal(A, ts, 0), signal(B, ts, 2)], {A: q, B: q2}, now_ns=ts
        )
        self.assertEqual(result.submitted_broker_order_count, 1)
        self.restart()
        result = self.coord.coordinate_cycle(
            AID, [signal(B, ts, 0)], {B: q2}, now_ns=ts + 1
        )
        self.assertEqual(
            result.outcomes[0].reason, "pre_switch_or_replayed_signal_timestamp"
        )

    def test_concurrent_cycles_only_reserve_one_delta(self):
        q = self.quote()
        ts = self.now + 1
        intent = SubAccountTargetIntent(
            sub_account_id="sub_a", symbol=A, target_shares=2, signal_ts_ns=ts
        )

        def submit(cid):
            return self.coord.coordinate_cycle(
                AID, [intent], {A: q}, cycle_id=cid, now_ns=ts
            )

        with ThreadPoolExecutor(max_workers=2) as pool:
            replies = list(pool.map(submit, ["x", "y"]))
        self.assertEqual(sum(r.submitted_broker_order_count for r in replies), 1)
        self.assertEqual(
            self.engine.inspect_scope_state(AID).reserved_cash, Decimal(20)
        )

    def test_close_only_fence_allows_only_exits(self):
        order = self.send().parent_orders[0]
        self.settle(self.fill(order, filled_quantity=2))
        self.coord.trigger_stop_new_orders(
            "entity",
            account_id=AID,
            operator="ops",
            reason="test",
            allow_close_only=True,
        )
        self.assertEqual(self.send(3).submitted_broker_order_count, 0)
        self.assertEqual(self.send(0).submitted_broker_order_count, 1)


class ParentOrderTests(AccountCase):
    def test_disconnect_before_confirmation_recovers_reserved(self):
        original = self.broker.submit_order

        def interrupt(order):
            original(order)
            raise OSError("interrupted before ack")

        with (
            patch.object(self.broker, "submit_order", interrupt),
            self.assertRaises(OSError),
        ):
            self.send()
        self.assertEqual(self.coord.reconcile_open_orders(AID).confirmed_open_orders, 1)
        self.assertEqual(
            self.row("coordinated_parent_orders", "status,broker_order_id"),
            ("submitted_open", "paper-ord-1"),
        )

    def test_fill_before_confirm_is_not_reset(self):
        original = self.broker.submit_order

        def early(order):
            oid = original(order)
            parent = self.coord.get_parent_order(order.tracking_id)
            self.settle(self.fill(parent, filled_quantity=2))
            return oid

        with patch.object(self.broker, "submit_order", early):
            parent = self.send().parent_orders[0]
        self.assertEqual(
            (parent.status, parent.filled_quantity, parent.broker_order_id),
            ("filled", 2, "paper-ord-1"),
        )

    def test_early_fill_and_conflicting_ack_preserve_identity_and_block(self):
        original = self.broker.submit_order

        def early(order):
            oid = original(order)
            parent = self.coord.get_parent_order(order.tracking_id)
            self.settle(self.fill(parent, filled_quantity=2, broker_order_id=oid))
            return "different-order"

        with patch.object(self.broker, "submit_order", early):
            result = self.send()
        self.assertEqual(result.submitted_broker_order_count, 1)
        self.assertEqual(result.outcomes[0].outcome, "deferred")
        self.assertEqual(result.outcomes[0].reason, "conflicting_order_ack")
        self.assertEqual(result.parent_orders[0].broker_order_id, "paper-ord-1")
        self.assertFalse(self.engine.inspect_scope_state(AID).reconciliation_clean)

    def test_disconnect_after_early_full_fill_does_not_reopen_warning(self):
        original = self.broker.submit_order

        def early(order):
            oid = original(order)
            parent = self.coord.get_parent_order(order.tracking_id)
            self.settle(self.fill(parent, filled_quantity=2, broker_order_id=oid))
            raise BrokerDisconnectError("lost acknowledgement")

        with patch.object(self.broker, "submit_order", early):
            result = self.send()
        self.assertEqual(result.submitted_broker_order_count, 1)
        self.assertEqual(result.parent_orders[0].status, "filled")
        self.assertEqual(
            self.row("subaccount_strategy_bindings", "block_reason"), (None,)
        )

    def test_disconnect_full_fill_recovered_without_open_order(self):
        self.broker.fail_next_submit_disconnect = True
        parent = self.send().parent_orders[0]
        self.broker.inject_broker_fill(
            self.fill(parent, filled_quantity=2, broker_order_id="paper-ord-1")
        )
        report = self.coord.reconcile_open_orders(AID)
        self.assertEqual((report.confirmed_open_orders, report.settled_fills), (0, 1))
        self.assertEqual(self.row("coordinated_parent_orders", "status"), ("filled",))
        self.assertEqual(
            self.row("subaccount_strategy_bindings", "block_reason"), (None,)
        )

    def test_partial_fill_before_recovery_attaches_broker_identity(self):
        self.broker.fail_next_submit_disconnect = True
        parent = self.send().parent_orders[0]
        self.broker.inject_broker_fill(self.fill(parent, broker_order_id="paper-ord-1"))
        self.assertEqual(self.coord.reconcile_open_orders(AID).confirmed_open_orders, 1)
        self.assertEqual(
            self.row("coordinated_parent_orders", "status,broker_order_id"),
            ("partially_filled", "paper-ord-1"),
        )
        self.assertEqual(
            self.row("subaccount_strategy_bindings", "block_reason"), (None,)
        )

    def test_cancel_without_cumulative_does_not_discard_late_fill(self):
        order = self.send().parent_orders[0]
        with self.assertRaisesRegex(CoordinatorError, "cancel_race_unsettled_fills"):
            self.coord.handle_order_cancelled(AID, order.parent_tracking_id)
        self.assertEqual(
            self.engine.inspect_scope_state(AID).reserved_cash, Decimal("20")
        )
        self.settle(self.fill(order))
        self.assertEqual(self.row("order_reservations", "filled_quantity"), (1,))

    def test_rejected_remainder_preserves_order_usage_even_for_legacy_rows(self):
        order = self.send().parent_orders[0]
        self.settle(self.fill(order))
        self.coord.handle_order_cancelled(
            AID,
            order.parent_tracking_id,
            broker_cumulative_filled=1,
            terminal_status="rejected",
        )
        self.assertEqual(self.row("order_reservations", "status"), ("cancelled",))
        with self.engine._immediate_tx() as db:
            for status in ("cancelled", "rejected", "not_sent"):
                db.execute("UPDATE order_reservations SET status=?", (status,))
                day = db.execute("SELECT day_key FROM order_reservations").fetchone()[0]
                for sid in (None, "sub_a"):
                    self.assertEqual(
                        self.engine._daily_usage_tx(db, AID, day, sub_account_id=sid),
                        (1, Decimal("10")),
                    )


class AttributionTests(AccountCase):
    def record(self, bucket, quote=True, fee: str | None = "0", pnl: str | None = "42"):
        self.coord.record_backtest_or_simulation_attribution(
            AID,
            venue_bucket=bucket,
            sub_account_id="sub_a",
            strategy_version_ref="strat.a@v1.0.0",
            symbol=A,
            event_ref="e",
            at_ns=self.now,
            filled_shares=1,
            fill_price="100",
            fee=fee,
            realized_pnl=pnl,
            quote_known=quote,
        )

    def test_offline_cannot_write_broker_or_signal(self):
        for bucket in ("live", "paper", "signal_hypothetical"):
            with self.assertRaisesRegex(CoordinatorError, "invalid_venue_bucket"):
                self.record(bucket)
        self.assertEqual(self.row("attribution_snapshots", "count(*)"), (0,))

    def test_missing_facts_are_all_named_and_net_is_unknown(self):
        for bits in range(8):
            self.record(
                "simulation",
                not bits & 1,
                None if bits & 2 else "0",
                None if bits & 4 else "42",
            )
            report = fixture.build_attribution_breakdown(self.path, AID)["simulation"]
            expected = {
                reason
                for bit, reason in enumerate(
                    ("missing_quote", "missing_fee", "missing_realized_pnl")
                )
                if bits & (1 << bit)
            }
            self.assertEqual(set(report.unknown_reasons), expected)
            self.assertEqual(report.net_realized_pnl, None if bits else Decimal("42"))


class BindingTests(AccountCase):
    def switch(self, name):
        self.coord.begin_strategy_switch(
            AID,
            "sub_a",
            new_strategy_id=name,
            new_strategy_version="1",
            new_strategy_digest=fixture.DIGEST_C,
            operator="ops",
            now_ns=self.now,
        )
        return self.coord.complete_strategy_switch(
            AID, "sub_a", handoff_mode="retain_legacy", operator="ops", now_ns=self.now
        )

    def test_repeated_switch_keeps_original_owner(self):
        order = self.send().parent_orders[0]
        self.settle(self.fill(order, filled_quantity=2))
        self.assertEqual(self.switch("beta").legacy_strategy_ref, "strat.a@v1.0.0")
        self.assertEqual(self.switch("gamma").legacy_strategy_ref, "strat.a@v1.0.0")

    def test_empty_handoff_has_no_owner(self):
        result = self.switch("beta")
        self.assertEqual(result.legacy_positions, {})
        self.assertIsNone(result.legacy_strategy_ref)

    def test_mixed_legacy_requires_explicit_transfer(self):
        order = self.send().parent_orders[0]
        self.settle(self.fill(order, filled_quantity=2))
        self.switch("beta")
        self.coord.set_subaccount_execution_mode(
            AID, "sub_a", "execution_enabled", now_ns=self.now
        )
        second = self.send(sym=B).parent_orders[0]
        self.settle(self.fill(second, "new", filled_quantity=2))
        with self.assertRaisesRegex(CoordinatorError, "mixed_legacy_ownership"):
            self.switch("gamma")
        transferred = self.coord.complete_strategy_switch(
            AID,
            "sub_a",
            handoff_mode="transfer_to_new_binding",
            operator="ops",
            now_ns=self.now,
        )
        self.assertIsNone(transferred.legacy_strategy_ref)
        self.assertEqual(transferred.legacy_positions, {})
        sub = self.engine.load_entity_ledger(AID).sub_accounts["sub_a"]
        self.assertEqual(
            {sym: row.quantity for sym, row in sub.positions.items()}, {A: 2, B: 2}
        )
        self.assertEqual(sub.strategy_version_ref, "gamma@v1")

    def test_long_strategy_reference_and_broker_fill_round_trip(self):
        self.coord.register_sub_account(AID, "sub_b", allocated_capital="50000")
        ref = self.coord.bind_initial_strategy(
            AID,
            "sub_b",
            strategy_id="a" * 79,
            strategy_version="1" * 32,
            strategy_digest=fixture.DIGEST_A,
        )
        self.assertEqual(len(ref), 113)
        self.assertEqual(
            self.engine.load_entity_ledger(AID)
            .sub_accounts["sub_b"]
            .strategy_version_ref,
            ref,
        )
        order = self.send().parent_orders[0]
        fill = self.fill(order, "z" * 79)
        self.settle(fill)
        self.restart()
        self.assertTrue(self.settle(fill).duplicate_ignored)
        self.assertEqual(
            self.row("coordinated_fill_receipts", "broker_fill_id"), ("z" * 79,)
        )
        self.assertLessEqual(
            self.row("attribution_snapshots", "length(event_ref)")[0], 79
        )

    def test_invalid_venue_or_interrupted_registration_has_no_side_effect(self):
        import sqlite3
        from fertile_finance.domain.subaccount_ledger import LedgerError

        def register(venue):
            self.coord.register_entity_account(
                "paper_other",
                environment="paper",
                currency="USD",
                verified_capital="10000",
                venue=venue,
            )

        with self.assertRaises(LedgerError):
            register("bad name")
        with self.engine._immediate_tx() as db:
            db.execute(
                "CREATE TEMP TRIGGER interrupt BEFORE INSERT ON entity_connection_status BEGIN SELECT RAISE(ABORT,'test'); END"
            )
        with self.assertRaises(sqlite3.IntegrityError):
            register("paper")
        with self.engine._immediate_tx() as db:
            db.execute("DROP TRIGGER interrupt")
        register("paper")
        self.assertEqual(self.row("entity_accounts", "count(*)"), (2,))


class EquityTests(AccountCase):
    def test_old_fill_does_not_replace_a_newer_quote(self):
        order = self.send().parent_orders[0]
        self.engine.update_marks(AID, {A: "10.5"}, observed_ns=self.now + 1)
        self.coord.handle_broker_fill(
            AID, self.fill(order, fill_price="9"), now_ns=self.now + 60 * 10**9
        )
        self.assertEqual(
            self.row("instrument_marks", "mark_price,observed_ns"),
            ("10.5", self.now + 1),
        )
        self.now += 60 * 10**9
        self.assertEqual(
            self.send(sym=B).outcomes[0].reason, "unknown_or_stale_position_mark"
        )

    def test_noop_marks_update_peak_and_next_order(self):
        order = self.send(300).parent_orders[0]
        self.settle(self.fill(order, filled_quantity=300, broker_fee="0"))
        self.assertEqual(
            self.send(300, price="30").outcomes[0].reason, "already_at_target"
        )
        self.assertEqual(self.row("virtual_sub_accounts", "equity_peak"), ("55992.5",))
        self.send(300, price="10")
        self.assertEqual(
            self.send(sym=B).outcomes[0].reason, "child_max_drawdown_breached"
        )
