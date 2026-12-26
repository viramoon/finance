"""Synthetic full-cycle spread fills and venue failures through the SQLite gate."""

from contextlib import closing
from dataclasses import replace
from decimal import Decimal as D, localcontext
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from typing import Any
import unittest
from unittest.mock import patch

from fertile_finance.core.web3_types import LeggingRecoveryPolicy as Policy
from fertile_finance.domain.cross_account_group import AccountSlotLedger
from fertile_finance.runtime.web3_execution_gate import Web3ExecutionGate
from fertile_finance.runtime.web3_spread import MakerTakerSpreadCoordinator
from fertile_finance.runtime.web3_venues import DeadMansSwitchSupervisor
from test_web3_cross_account_group_and_gate import BN, HL, NOW, enable, group_of, slot
from test_web3_venues_and_funding_backtest import OfflineTransport, offline_router


SECOND = 1_000_000_000


class SpreadTests(unittest.TestCase):
    def start(self, *, multiplier: D | int = 1, **options):
        self.path = Path(self.enterContext(TemporaryDirectory())) / "gate.db"
        gate = Web3ExecutionGate(self.path)
        self.addCleanup(gate.close)
        other = slot("hedge", BN)
        hedge = AccountSlotLedger(
            other.slot_id,
            replace(other.spec, contract_multiplier=D(multiplier)),
            other.environment,
            other.initial_cash,
            other.configured_leverage,
        )
        hedge.update_mark(D(100))
        group = group_of(
            slot("maker", HL),
            hedge,
            archetype="spread_arb",
            max_quote_age_ns=3 * SECOND,
        )
        self.channel = OfflineTransport()
        router = offline_router(group, gate, self.channel)
        watch = DeadMansSwitchSupervisor(
            router, self.channel, max_book_age_ns=3 * SECOND
        )
        enable(gate, group)
        parameters: dict[str, Any] = dict(
            max_legging_loss_bps=D(50),
            max_slippage_bps=D(20),
            depth_haircut_ratio=D("0.5"),
            max_levels=2,
        )
        s = MakerTakerSpreadCoordinator(
            router, watch, "maker", "hedge", **(parameters | options)
        )
        s.on_book("maker", [(99, 10)], [(101, 10)], NOW)
        s.on_book("hedge", [(100, 10)], [(D("100.1"), 10)], NOW)
        return s

    def begin(self, s, *, side="buy", qty=1):
        order = s.quote(side, 100, qty, NOW)
        self.assertIsNotNone(order)
        self.assertTrue(order.post_only)
        self.assertEqual(order.slot_id, "maker")
        s.on_fill(order.order_id, "passive", qty, 100, NOW + 1, slot_id="maker")
        client, hedge = self.channel.sent[-1]
        self.assertEqual(str(client), "hedge")
        self.assertFalse(hedge.post_only)
        self.assertTrue(s.busy)
        return hedge

    def assert_frozen(self, s, residual):
        self.assertEqual(s.snapshot()["net_base_delta"], {"SYN": D(residual)})
        self.assertTrue(s.snapshot()["fenced"])
        with closing(sqlite3.connect(self.path)) as db:
            self.assertEqual(
                db.execute(
                    "SELECT target_id FROM fences WHERE scope='group'"
                ).fetchall(),
                [("desk",)],
            )

    def test_exact_multiplier_full_ioc_and_fill_replay(self):
        for side, reverse, limit in (("buy", "sell", "99.5"), ("sell", "buy", "100.5")):
            with self.subTest(side=side), localcontext(prec=3):
                s = self.start(multiplier=D("0.5"))
                hedge = self.begin(s, side=side)
                self.assertEqual(
                    (hedge.side, hedge.qty, hedge.price), (reverse, D(2), D(limit))
                )
                self.assertIsNone(s.quote(side, 100, 1, NOW + 1))
                for fresh in (True, False):
                    self.assertIs(
                        s.on_fill(hedge.order_id, "take", 2, 100, NOW + 2), fresh
                    )
                self.assertFalse(s.busy)
                self.assertEqual(s.group.net_base_delta(), {"SYN": D(0)})
                self.assertFalse(s.snapshot()["fenced"])
                self.assertEqual(len(self.channel.sent), 2)

    def test_partial_maker_and_partial_hedge_retry_only_the_remainder(self):
        s = self.start(multiplier=2)
        maker = s.quote("buy", 100, 2, NOW)
        assert maker is not None
        s.on_fill(maker.order_id, "first", D("0.8"), D("99.98"), NOW + 1)
        self.assertEqual(self.channel.canceled[0][1].qty, D("1.2"))
        first = self.channel.sent[-1][1]
        self.assertEqual((first.qty, first.price), (D("0.4"), D("99.49")))
        s.on_fill(first.order_id, "second", D("0.15"), 100, NOW + 2)
        s.on_book("hedge", [(D("99.51"), 1)], [(100, 1)], NOW + 3)
        s.on_terminal(first.order_id, "canceled", NOW + SECOND // 2)
        retry = self.channel.sent[-1][1]
        self.assertEqual(
            (retry.slot_id, retry.side, retry.qty), ("hedge", "sell", D("0.25"))
        )
        self.assertEqual((retry.observed_ns, retry.price), (NOW + 3, first.price))
        self.assertFalse(retry.post_only)
        self.assertNotEqual(first.order_id, retry.order_id)
        self.assertFalse(s.on_terminal(first.order_id, "canceled", NOW + SECOND // 2))
        s.on_fill(retry.order_id, "third", retry.qty, retry.price, NOW + SECOND)
        self.assertEqual(len(self.channel.sent), 3)
        self.assertFalse(s.busy)
        self.assertEqual(s.group.net_base_delta()["SYN"], D(0))

    def test_each_fill_racing_a_maker_cancel_has_its_own_ioc(self):
        s = self.start()
        self.channel.ack = False
        maker = s.quote("buy", 100, 1, NOW)
        assert maker is not None
        s.pull_quote(NOW)
        s.pull_quote(NOW)
        self.assertTrue(s.busy)
        s.on_fill(maker.order_id, "first", D("0.4"), 100, NOW + 1)
        s.on_fill(maker.order_id, "racing", D("0.25"), 99, NOW + 2)
        self.assertEqual(len(self.channel.canceled), 1)
        s.on_terminal(maker.order_id, "canceled", NOW + 3)
        hedges = [order for _, order in self.channel.sent[1:]]
        self.assertEqual([o.qty for o in hedges], [D("0.4"), D("0.25")])
        self.assertEqual([o.price for o in hedges], [D("99.5"), D("98.51")])
        for o in reversed(hedges):
            s.on_fill(o.order_id, "done", o.qty, 100, NOW + 4)
        self.assertFalse(s.busy)
        self.assertEqual(s.group.net_base_delta()["SYN"], D(0))

    def test_proactive_pull_for_shallow_expensive_stale_or_limited_hedge(self):
        for reason in ("depth", "loss", "margin", "age", "quota"):
            with self.subTest(reason=reason):
                s = self.start()
                s.on_book(
                    "hedge",
                    [(100, 2), (D("99.9"), 2), (D("99.8"), 8)],
                    [(101, 10)],
                    NOW,
                )
                maker = s.quote("buy", 100, 3, NOW)
                assert maker is not None
                self.assertEqual(maker.qty, D(2))
                ts = NOW + 1
                if reason == "depth":
                    s.on_book("hedge", [(100, 1)], [(101, 10)], ts)
                elif reason == "loss":
                    s.on_book("hedge", [(99, 8)], [(101, 10)], ts)
                elif reason == "margin":
                    s.on_mark("hedge", 180, ts)
                elif reason == "age":
                    ts += 3 * SECOND
                    s.on_timer(ts)
                else:
                    s.on_rate_limited("hedge", ts)
                self.assertFalse(s.busy)
                self.assertEqual(s.gate.pending(s.group), ())
                self.assertTrue(self.channel.canceled or self.channel.cancelled_all)
                if reason != "depth":
                    self.assertIsNone(s.quote("buy", 100, 2, ts))
                if reason == "quota":
                    s.set_rate_limited("hedge", False, ts)
                    self.assertIsNotNone(s.quote("buy", 100, 2, ts))

    def test_slippage_breach_or_rejection_unwinds_only_uncovered_base(self):
        for reason in ("canceled", "rejected", "rate_limited", "disconnected"):
            with self.subTest(reason=reason):
                s = self.start(multiplier=2)
                hedge = self.begin(s)
                s.on_fill(hedge.order_id, "partial", D("0.2"), 100, NOW + 2)
                other = s.ticket("hedge", "sell", 101, 1, post_only=True)
                s.router.submit_order_for_slot("hedge", other, NOW + 2)
                if reason == "canceled":
                    s.on_book("hedge", [(D("99.49"), 8)], [(101, 10)], NOW + 3)
                s.on_terminal(hedge.order_id, reason, NOW + 4)
                rollback = self.channel.sent[-1][1]
                self.assertEqual(
                    (rollback.slot_id, rollback.side, rollback.qty),
                    ("maker", "sell", D("0.6")),
                )
                self.assertEqual(rollback.price, D("99.5"))
                self.assertTrue(rollback.reduce_only)
                self.assertFalse(rollback.post_only)
                self.assertEqual(s.gate.pending(s.group), (rollback,))
                self.assertEqual(
                    [str(c) for c in self.channel.cancelled_all], ["hedge"]
                )
                self.assert_frozen(s, "0.6")
                s.on_fill(
                    rollback.order_id, "rollback", rollback.qty, rollback.price, NOW + 5
                )
                self.assert_frozen(s, 0)
                self.assertIsNone(s.quote("buy", 100, 1, NOW + 6))

    def test_retry_budget_and_deadline_do_not_reset(self):
        for reason in ("exhausted", "deadline", "timer", "immediate"):
            with self.subTest(reason=reason):
                s = self.start(
                    recovery_policy=Policy.IMMEDIATE_UNWIND
                    if reason == "immediate"
                    else Policy.RETRY_THEN_UNWIND,
                    max_retries=1 if reason == "exhausted" else 3,
                    retry_window_ns=20,
                )
                hedge = self.begin(s, side="sell")
                if reason == "timer":
                    s.on_timer(NOW + 22)
                    self.assertEqual(self.channel.canceled[-1][1], hedge)
                else:
                    s.on_terminal(hedge.order_id, "canceled", NOW + 15)
                    if reason != "immediate":
                        retry = self.channel.sent[-1][1]
                        self.assertEqual(retry.slot_id, "hedge")
                        s.on_terminal(
                            retry.order_id,
                            "canceled",
                            NOW + (16 if reason == "exhausted" else 22),
                        )
                unwind = self.channel.sent[-1][1]
                self.assertEqual(
                    (unwind.slot_id, unwind.side, unwind.price),
                    ("maker", "buy", D("100.5")),
                )
                self.assert_frozen(s, -1)
                count = len(self.channel.sent)
                s.on_fill(unwind.order_id, "partial", D("0.3"), 100, NOW + 23)
                s.on_terminal(unwind.order_id, "canceled", NOW + 24)
                s.on_timer(NOW + 25)
                self.assert_frozen(s, "-0.7")
                self.assertEqual(len(self.channel.sent), count)

    def test_unknown_hedge_or_freeze_only_never_stacks_a_rollback(self):
        for reason in ("timeout", "disconnect", "freeze_only", "send_unknown"):
            with self.subTest(reason=reason):
                s = self.start(
                    recovery_policy=Policy.FREEZE_ONLY
                    if reason == "freeze_only"
                    else Policy.RETRY_THEN_UNWIND
                )
                self.channel.ack = False
                if reason == "send_unknown":
                    maker = s.quote("buy", 100, 1, NOW)
                    assert maker is not None
                    with patch.object(self.channel, "submit", side_effect=TimeoutError):
                        s.on_fill(maker.order_id, "passive", 1, 100, NOW + 1)
                    (hedge,) = s.gate.pending(s.group)
                    self.assertEqual(hedge.slot_id, "hedge")
                else:
                    hedge = self.begin(s)
                if reason == "freeze_only":
                    s.on_terminal(hedge.order_id, "canceled", NOW + 2)
                elif reason == "disconnect":
                    s.on_disconnect("hedge", NOW + 2)
                    self.assert_frozen(s, 1)
                    s.on_disconnect("maker", NOW + 2)
                s.on_timer(NOW + SECOND + 2)
                self.assert_frozen(s, 1)
                if reason != "freeze_only":
                    self.assertEqual(s.gate.pending(s.group), (hedge,))
                    self.assertTrue(s.busy)
                    s.on_terminal(hedge.order_id, "canceled", NOW + SECOND + 3)
                self.assertFalse(s.busy)
                self.assertEqual(
                    len(self.channel.sent), 1 if reason == "send_unknown" else 2
                )

    def test_unrepresentable_partial_lot_rolls_back_without_rounding_up(self):
        s = self.start(multiplier=2)
        maker = s.quote("buy", 100, 1, NOW)
        assert maker is not None
        s.on_fill(maker.order_id, "odd_lot", D("0.03"), 100, NOW + 1)
        self.assert_frozen(s, "0.03")
        (undo,) = s.gate.pending(s.group)
        self.assertEqual((undo.slot_id, undo.qty), ("maker", D("0.03")))

    def test_unconfirmed_unwind_is_never_repeated(self):
        s = self.start()
        hedge = self.begin(s)
        with patch.object(self.channel, "submit", side_effect=TimeoutError) as send:
            s.on_terminal(hedge.order_id, "rejected", NOW + 2)
            s.on_terminal(hedge.order_id, "rejected", NOW + 3)
            s.on_timer(NOW + SECOND)
            send.assert_called_once()
        self.assert_frozen(s, 1)
        (undo,) = s.gate.pending(s.group)
        self.assertTrue(undo.reduce_only)
        s.on_fill(undo.order_id, "late", 1, 100, NOW + SECOND + 1)
        self.assert_frozen(s, 0)
        self.assertFalse(s.busy)

    def test_reduce_only_pair_failure_cannot_reopen_the_closed_quantity(self):
        s = self.start()
        hedge = self.begin(s)
        s.on_fill(hedge.order_id, "take", 1, 100, NOW + 2)
        maker = s.quote("sell", 100, 1, NOW + 3, reduce_only=True)
        assert maker is not None
        s.on_fill(maker.order_id, "close", 1, 100, NOW + 4)
        close = self.channel.sent[-1][1]
        self.assertEqual(
            (close.slot_id, close.side, close.reduce_only), ("hedge", "buy", True)
        )
        s.on_terminal(close.order_id, "rejected", NOW + 5)
        self.assert_frozen(s, -1)
        self.assertEqual(len(self.channel.sent), 4)
        self.assertFalse(s.busy)

    def test_invalid_inputs_rejected_before_actuation(self):
        for bad in (True, 1.0):
            for key in (
                "max_legging_loss_bps",
                "max_slippage_bps",
                "depth_haircut_ratio",
                "max_levels",
                "retry_window_ns",
                "max_retries",
            ):
                with self.subTest(key=key, bad=bad), self.assertRaises(TypeError):
                    invalid: dict[str, Any] = {key: bad}
                    self.start(**invalid)
            s = self.start()
            for field in ("price", "qty", "now_ns"):
                request: dict[str, Any] = dict(side="buy", price=100, qty=1, now_ns=NOW)
                request[field] = bad
                with self.assertRaises(TypeError):
                    s.quote(**request)
            self.assertEqual(self.channel.sent, [])
