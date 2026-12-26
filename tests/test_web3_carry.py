"""Offline paired carry execution, funding, cancel races and margin stress."""

from dataclasses import replace
from decimal import Decimal as D
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any
import unittest

from fertile_finance.core.web3_types import Web3RiskError, Web3VenueProduct
from fertile_finance.domain.cross_account_group import AccountSlotLedger
from fertile_finance.runtime.web3_backtest import HOUR_NS, Web3Backtest
from fertile_finance.runtime.web3_carry import DeltaNeutralCarryCoordinator
from fertile_finance.runtime.web3_execution_gate import Web3ExecutionGate
from fertile_finance.runtime.web3_venues import DeadMansSwitchSupervisor
from test_web3_cross_account_group_and_gate import BN, HL, NOW, enable, group_of, slot
from test_web3_venues_and_funding_backtest import OfflineTransport, offline_router


class CarryTests(unittest.TestCase):
    def start(
        self,
        *,
        mode="dual_ioc",
        clip="1",
        haircut="1",
        slippage="0",
        multiplier="1",
        long_product=BN,
        enabled=True,
    ):
        self.now = NOW
        self.long = slot("long", long_product)
        short = slot("short", HL)
        self.short = AccountSlotLedger(
            "short",
            replace(short.spec, contract_multiplier=D(multiplier)),
            short.environment,
            short.initial_cash,
            short.configured_leverage,
        )
        self.short.update_mark(D(100))
        self.group = group_of(
            self.long,
            self.short,
            archetype="funding_arb",
            max_quote_age_ns=20 * HOUR_NS,
        )
        path = Path(self.enterContext(TemporaryDirectory())) / "gate.db"
        self.gate = Web3ExecutionGate(path)
        self.addCleanup(self.gate.close)
        self.transport = OfflineTransport()
        router = offline_router(self.group, self.gate, self.transport)
        if enabled:
            enable(self.gate, self.group)
        supervisor = DeadMansSwitchSupervisor(
            router, self.transport, max_book_age_ns=20 * HOUR_NS
        )
        self.carry = DeltaNeutralCarryCoordinator(
            router,
            supervisor,
            "long",
            "short",
            clip_base_qty=D(clip),
            max_legging_loss_bps=D(100),
            max_slippage_bps=D(slippage),
            depth_haircut_ratio=D(haircut),
            max_levels=2,
            mode=mode,
        )
        self.books(D(100))
        return self.carry

    def books(self, price, *, closing=False):
        for sid in ("long", "short"):
            bid = price if (sid == "long") == closing else price - D("0.01")
            self.carry.on_book(
                sid, [(bid, D(10))], [(bid + D("0.01"), D(10))], self.now
            )

    def pending(self):
        return self.gate.pending(self.group)

    def fill(self, order, qty=None, price=None):
        self.now += 1
        self.carry.on_fill(
            order.order_id,
            f"trade_{self.now}",
            order.qty if qty is None else qty,
            order.price if price is None else price,
            self.now,
            slot_id=order.slot_id,
        )

    def neutral(self):
        self.assertEqual(self.carry.snapshot()["net_base_delta"], {"SYN": D(0)})
        self.assertFalse(self.gate.is_fenced(self.group))

    def test_asymmetric_contracts_constrain_each_clip_and_wait_for_both_terminals(self):
        carry = self.start(clip="1.5", haircut="0.5", multiplier="2", slippage="10")
        carry.on_book(
            "short",
            [(D(100), D("0.4")), (D("99.9"), D("0.2")), (D("99.8"), D(5))],
            [(D(101), D(5))],
            self.now,
        )
        carry.set_target(D("1.4"), self.now)
        buy, sell = self.pending()
        self.assertEqual((buy.qty, sell.qty), (D("0.6"), D("0.3")))
        self.assertEqual((buy.price, sell.price), (D("100.1"), D("99.9")))
        self.fill(buy, D("0.2"), D(100))
        self.fill(sell, D("0.1"), D(100))
        self.neutral()
        carry.on_timer(self.now)
        self.assertTrue(carry.busy)
        self.assertEqual(len(self.transport.sent), 2)
        for amount in ("0.4", "0.6", "0.2"):
            buy, sell = self.pending()
            self.assertEqual(buy.qty, D(amount))
            self.assertEqual(buy.qty, sell.qty * 2)
            self.fill(sell, price=D(100))
            carry.on_timer(self.now)
            self.assertEqual(self.pending(), (buy,))
            self.fill(buy, price=D(100))
            self.neutral()
        self.assertFalse(carry.busy)
        self.assertEqual(self.long.position_qty, D("1.4"))
        self.assertEqual(self.short.position_qty, D("-0.7"))
        carry.set_target(D(0), self.now)
        close_short, close_long = self.pending()
        self.assertTrue(close_short.reduce_only and close_long.reduce_only)
        self.fill(close_long)
        self.fill(close_short)
        self.neutral()
        self.assertFalse(carry.busy)
        self.assertEqual((self.long.position_qty, self.short.position_qty), (0, 0))

    def test_warning_pulls_open_maker_and_derisk_waits_for_async_cancel(self):
        carry = self.start(mode="maker_ioc", clip="0.5")
        carry.set_target(D("3.5"), self.now)
        for _ in range(6):
            (maker,) = self.pending()
            self.assertTrue(maker.post_only)
            self.fill(maker)
            (hedge,) = self.pending()
            self.assertFalse(hedge.post_only)
            self.fill(hedge, price=D(100))
            self.neutral()
        (working,) = self.pending()
        self.transport.ack = False
        carry.on_marks({"long": D(124), "short": D(124)}, self.now)
        self.assertTrue(self.group.reduce_only_warning)
        self.assertFalse(self.group.derisk_intents())
        self.assertEqual([o for _, o in self.transport.canceled], [working])
        self.books(D(130), closing=True)
        carry.on_marks({"long": D(130), "short": D(130)}, self.now)
        self.assertTrue(self.group.derisk_intents())
        self.assertEqual(self.pending(), (working,))
        carry.on_terminal(working.order_id, "canceled", self.now)
        self.assertEqual(len(self.pending()), 2)
        for order in self.pending():
            self.assertFalse(order.post_only)
            self.assertTrue(order.reduce_only)
        self.finish_derisk()
        carry.on_timer(self.now)
        self.assertFalse(carry.busy)

    def finish_derisk(self):
        closed = D(0)
        for _ in range(10):
            if not self.pending():
                break
            buy, sell = self.pending()
            self.assertEqual((buy.slot_id, sell.slot_id), ("short", "long"))
            self.assertTrue(buy.reduce_only and sell.reduce_only)
            self.assertEqual(buy.qty, sell.qty)
            self.assertLessEqual(buy.qty, self.carry.clip_base_qty)
            closed += buy.qty
            self.fill(buy)
            self.assertEqual(self.pending(), (sell,))
            self.fill(sell)
            self.neutral()
        self.assertFalse(self.carry.busy)
        ratio = self.short.margin_ratio_bps
        self.assertTrue(
            ratio is not None and ratio > self.group.profile.margin_warn_ratio_bps
        )
        return closed

    def test_derisk_preempts_passive_close_without_reopening_to_old_target(self):
        carry = self.start(mode="maker_ioc")
        carry.set_target(D(3), self.now)
        for _ in range(3):
            (maker,) = self.pending()
            self.fill(maker)
            (hedge,) = self.pending()
            self.fill(hedge, price=D(100))
        self.books(D(130), closing=True)
        carry.set_target(D("2.5"), self.now)
        (close,) = self.pending()
        self.assertTrue(close.post_only and close.reduce_only)
        carry.on_marks({"long": D(130), "short": D(130)}, self.now)
        self.assertIn(close, [o for _, o in self.transport.canceled])
        self.finish_derisk()
        self.assertLess(self.long.position_qty, D("2.5"))
        carry.on_timer(self.now)
        self.assertFalse(carry.busy)

    def test_worse_than_mark_close_completes_derisk_past_lower_threshold(self):
        carry = self.start(clip="3")
        carry.set_target(D(3), self.now)
        for leg in self.pending():
            self.fill(leg)
        self.books(D(130), closing=True)
        carry.on_book("short", [(D(130), D(5))], [(D("130.50"), D(5))], self.now)
        carry.on_marks({"long": D(130), "short": D(130)}, self.now)
        (intent,) = self.group.derisk_intents()
        for leg in self.pending():
            self.assertEqual(leg.qty, intent.reduce_base_qty)
            self.fill(leg)
        self.assertTrue(self.group.reduce_only_warning)
        self.assertFalse(self.group.derisk_intents())
        self.assertGreater(self.finish_derisk(), D(0))

    def test_one_sided_mark_drawdown_allows_only_emergency_paired_reductions(self):
        carry = self.start(clip="3")
        carry.set_target(D(3), self.now)
        for leg in self.pending():
            self.fill(leg)
        self.books(D(130), closing=True)
        carry.on_mark("short", D(130), self.now)
        with self.assertRaisesRegex(Web3RiskError, "max_drawdown_breached"):
            self.gate.preflight(self.group, self.now)
        self.assertEqual(len(self.pending()), 2)
        self.finish_derisk()
        carry.set_target(D(3), self.now)
        self.assertFalse(carry.busy)

    def test_emergency_pair_still_requires_authority_fx_and_fresh_books(self):
        for fault in ("disabled", "fenced", "depeg", "stale"):
            with self.subTest(fault=fault):
                carry = self.start(clip="3")
                carry.set_target(D(3), self.now)
                for leg in self.pending():
                    self.fill(leg)
                self.books(D(130), closing=True)
                if fault == "disabled":
                    self.gate.set_slot_execution_enabled(
                        "long", False, "tester", "disabled", self.now
                    )
                elif fault == "fenced":
                    carry.freeze("test_fence", self.now)
                elif fault == "depeg":
                    self.group.valuation.update("USDT", D("0.95"), self.now)
                else:
                    self.now += self.group.profile.max_quote_age_ns + 1
                carry.on_mark("short", D(130), self.now)
                self.assertTrue(self.group.derisk_intents())
                self.assertEqual(len(self.transport.sent), 2)
                self.assertFalse(carry.busy)

    def test_maker_partial_waits_for_cancel_then_pairs_passive_exit(self):
        carry = self.start(mode="maker_ioc")
        carry.set_target(D(1), self.now)
        (maker,) = self.pending()
        self.transport.ack = False
        self.fill(maker, D("0.4"))
        remainder, hedge = self.pending()
        self.assertEqual((remainder.qty, hedge.qty), (D("0.6"), D("0.4")))
        self.fill(hedge, price=D(100))
        self.neutral()
        carry.on_timer(self.now)
        self.assertEqual(self.pending(), (remainder,))
        self.assertEqual(len(self.transport.sent), 2)
        carry.on_terminal(maker.order_id, "canceled", self.now)
        carry.on_timer(self.now)
        (replacement,) = self.pending()
        self.assertEqual(replacement.qty, D("0.6"))
        self.fill(replacement)
        self.fill(self.pending()[0], price=D(100))
        self.neutral()
        carry.set_target(D(0), self.now)
        (close,) = self.pending()
        self.assertTrue(close.post_only and close.reduce_only)
        self.fill(close)
        (cover,) = self.pending()
        self.assertTrue(cover.reduce_only)
        self.fill(cover, price=D("100.01"))
        self.neutral()
        self.assertEqual(self.long.position_qty, D(0))
        self.assertFalse(carry.busy)

    def test_funding_clocks_and_derisk_reach_safe_buffer_without_transfers(self):
        carry = self.start(clip="0.5")
        carry.set_target(D(3), self.now)
        for _ in range(6):
            for leg in self.pending():
                self.fill(leg)
            self.neutral()
        self.assertEqual(self.long.configured_leverage, D(3))
        self.assertEqual(self.short.configured_leverage, D(3))
        # The gate already posted the fills. Drive only the simulation funding clock.
        replay = Web3Backtest(self.group)
        for sid, rate in (("long", "0.001"), ("short", "0.0002")):
            replay.modules[sid].update_context(
                self.now, mark_price=D(100), funding_rate=D(rate)
            )
        self.now += 16 * HOUR_NS
        replay.advance_to(self.now)
        self.assertEqual(len(self.long.funding_settlements), 2)
        self.assertEqual(len(self.short.funding_settlements), 16)
        self.assertEqual(
            (self.long.funding_pnl, self.short.funding_pnl), (D("-0.6"), D("0.96"))
        )
        carry.on_marks({"long": D(124), "short": D(124)}, self.now)
        carry.set_target(D("3.1"), self.now)
        self.assertTrue(self.group.reduce_only_warning)
        self.assertFalse(carry.busy)
        self.books(D(130), closing=True)
        carry.on_marks({"long": D(130), "short": D(130)}, self.now)
        (intent,) = self.group.derisk_intents()
        self.assertGreater(intent.reduce_base_qty, carry.clip_base_qty)
        self.assertEqual(self.finish_derisk(), intent.reduce_base_qty)
        for account, direction in ((self.long, 1), (self.short, -1)):
            self.assertEqual(account.entity.entity_cash, D(120))
            self.assertEqual(
                account.cash,
                D(120)
                + account.funding_pnl
                - account.trading_fees_paid
                + direction * intent.reduce_base_qty * 30,
            )

    def test_unmatched_buy_only_rolls_back_the_residual_once(self):
        carry = self.start()
        carry.set_target(D(2), self.now)
        buy, sell = self.pending()
        self.fill(buy, D("0.6"))
        self.fill(buy, D("0.4"), D(99))
        self.fill(sell, D("0.25"))
        carry.on_terminal(sell.order_id, "canceled", self.now)
        (unwind,) = self.pending()
        self.assertEqual((unwind.slot_id, unwind.side), ("long", "sell"))
        self.assertEqual((unwind.qty, unwind.price), (D("0.75"), D(99)))
        self.assertTrue(unwind.reduce_only)
        self.assertTrue(carry.snapshot()["fenced"])
        self.fill(unwind)
        self.assertEqual(self.group.net_base_delta(), {"SYN": D(0)})
        carry.set_target(D(2), self.now)
        self.assertEqual(len(self.transport.sent), 3)

    def test_rejection_before_other_fill_and_incomplete_unwind_stay_fenced(self):
        carry = self.start()
        carry.set_target(D(2), self.now)
        buy, sell = self.pending()
        carry.on_terminal(buy.order_id, "rejected", self.now)
        self.assertEqual(self.pending(), (sell,))
        self.fill(sell)
        (unwind,) = self.pending()
        self.assertEqual((unwind.slot_id, unwind.side), ("short", "buy"))
        self.assertEqual(unwind.price, D(101))
        self.fill(unwind, D("0.4"))
        carry.on_terminal(unwind.order_id, "canceled", self.now)
        self.assertTrue(carry.snapshot()["fenced"])
        self.assertEqual(carry.snapshot()["net_base_delta"], {"SYN": D("-0.6")})
        carry.on_timer(self.now)
        self.assertEqual(len(self.transport.sent), 3)

    def test_failed_close_completes_the_other_reduction_without_reopening(self):
        carry = self.start(long_product=Web3VenueProduct.BINANCE_SPOT)
        carry.set_target(D(1), self.now)
        for leg in self.pending():
            self.fill(leg)
        carry.set_target(D(0), self.now)
        buy, sell = self.pending()
        self.fill(sell)
        carry.on_terminal(buy.order_id, "rejected", self.now)
        (finish,) = self.pending()
        self.assertTrue(finish.reduce_only)
        self.assertEqual((finish.slot_id, finish.side), ("short", "buy"))
        self.fill(finish, price=D("100.01"))
        self.assertEqual((self.long.position_qty, self.short.position_qty), (0, 0))
        self.assertTrue(carry.snapshot()["fenced"])

    def test_unconfirmed_leg_timeout_preserves_reservation_without_double_hedge(self):
        carry = self.start()
        carry.set_target(D(2), self.now)
        buy, sell = self.pending()
        self.fill(buy)
        carry.on_timer(self.now + self.group.profile.max_unhedged_duration_ns + 1)
        self.assertTrue(carry.snapshot()["fenced"])
        self.assertEqual(self.pending(), (sell,))
        self.assertEqual(len(self.transport.sent), 2)

    def test_disconnect_fences_the_pair_without_assuming_the_other_leg_canceled(self):
        carry = self.start()
        carry.set_target(D(2), self.now)
        buy, sell = self.pending()
        self.fill(buy)
        carry.on_disconnect("short", self.now)
        self.assertEqual(self.pending(), (sell,))
        self.gate.clear_stop_new_orders(
            "slot", "short", "tester", "recovered", self.now
        )
        self.assertTrue(self.gate.is_fenced(self.group))
        carry.on_terminal(sell.order_id, "canceled", self.now)
        self.assertEqual(carry.snapshot()["net_base_delta"], {"SYN": D(1)})
        self.assertEqual(len(self.transport.sent), 2)

    def test_reversal_below_minimum_is_fenced_with_exact_delta(self):
        carry = self.start()
        carry.set_target(D(1), self.now)
        buy, sell = self.pending()
        self.fill(buy, D("0.01"))
        carry.on_terminal(buy.order_id, "canceled", self.now)
        carry.on_terminal(sell.order_id, "rejected", self.now)
        self.assertTrue(carry.snapshot()["fenced"])
        self.assertEqual(carry.snapshot()["net_base_delta"], {"SYN": D("0.01")})
        self.assertEqual(len(self.transport.sent), 2)

    def test_no_deferred_order_on_enable_and_reject_invalid_targets(self):
        carry = self.start(enabled=False)
        carry.set_target(D(1), self.now)
        enable(self.gate, self.group)
        carry.on_timer(self.now)
        with self.assertRaises(Web3RiskError):
            carry.set_target(D("0.001"), self.now)
        bad: Any
        for bad in (True, 1.0):
            with self.assertRaises(TypeError):
                carry.set_target(bad, self.now)
        self.assertFalse(self.transport.sent)
