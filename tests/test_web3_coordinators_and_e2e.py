"""Serialized synthetic exchange events through the real ledger, gate and slot router."""

from contextlib import closing
from dataclasses import replace
from decimal import Decimal as D
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from fertile_finance.core.web3_types import Web3Environment, Web3RiskError
from fertile_finance.data_layer.f3_nautilus_loader import merge_f3_events
from fertile_finance.domain.arbitrage_state import InventorySkewOutput, Quote
from fertile_finance.runtime.web3_backtest import Web3Backtest
from fertile_finance.runtime.web3_coordinators import (
    DeltaNeutralCarryCoordinator,
    MakerTakerSpreadCoordinator,
    TwoSidedQuoter,
    nautilus_slot_strategy,
)
from fertile_finance.runtime.web3_execution_gate import Web3ExecutionGate
from fertile_finance.runtime.web3_venues import DeadMansSwitchSupervisor
from test_web3_cross_account_group_and_gate import (
    BN,
    HL,
    NOW,
    OP,
    enable,
    group_of,
    slot,
)
from test_web3_f3_loader import BOOK, GAP, PERP, event
from test_web3_venues_and_funding_backtest import OfflineTransport, offline_router

HOUR = 3_600_000_000_000
LADDER = (Quote("buy", D(99), D(1)), Quote("sell", D(100), D(1)))


def frame(kind, payload, at):
    raw = event(PERP, "depth", kind, payload, at)
    return next(merge_f3_events([replace(raw, instrument_id="SYN")]))


class CoordinatorTests(unittest.TestCase):
    def start(
        self,
        kind="market_making",
        *,
        env=Web3Environment.SIMULATE,
        armed=True,
        cap=D(1000),
        age=1_000_000_000,
        hook=None,
    ):
        self.path = Path(self.enterContext(TemporaryDirectory())) / "gate.db"
        gate = Web3ExecutionGate(self.path)
        self.addCleanup(gate.close)
        g = group_of(
            slot("left", HL, env),
            slot("right", BN, env),
            archetype=kind,
            max_quote_age_ns=age,
            max_net_inventory_usd=cap,
        )
        self.channel = OfflineTransport()
        router = offline_router(g, gate, self.channel)
        watch = DeadMansSwitchSupervisor(router, self.channel, max_book_age_ns=age * 2)
        if armed:
            enable(gate, g)
        if kind == "market_making":
            s = TwoSidedQuoter(
                router,
                watch,
                "left",
                min_reprice_ticks=3,
                min_resize_ratio=D("0.1"),
                inventory_skew_hook=hook,
            )
        elif kind == "spread_arb":
            s = MakerTakerSpreadCoordinator(
                router,
                watch,
                "left",
                "right",
                max_legging_loss_bps=D(100),
                max_slippage_bps=D(20),
                depth_haircut_ratio=D("0.5"),
                max_levels=2,
            )
        else:
            s = DeltaNeutralCarryCoordinator(
                router,
                watch,
                "left",
                "right",
                clip_base_qty=D(1),
                max_legging_loss_bps=D(100),
                max_slippage_bps=D(20),
                depth_haircut_ratio=D("0.5"),
                max_levels=2,
            )
        s.on_book("left", [(99, 10)], [(100, 10)], NOW)
        s.on_book("right", [(100, 10)], [(101, 10)], NOW)
        return s

    def test_hysteresis_retreat_inventory_hook_and_reduce_only(self):
        skew = InventorySkewOutput()
        s = self.start(cap=D(100), hook=lambda slot: skew)
        assert isinstance(s, TwoSidedQuoter)
        bid, ask = s.quote(LADDER, NOW)
        self.assertTrue(bid.post_only and ask.post_only)
        targets = (Quote("buy", D("99.01"), D("0.99")), LADDER[1])
        self.assertEqual(s.quote(targets, NOW + 1), ())
        self.assertEqual(self.channel.canceled, [])
        s.on_terminal(bid.order_id, "HYPERLIQUID_POST_ONLY_WOULD_MATCH", NOW + 2)
        self.assertEqual(len(self.channel.sent), 2)
        s.on_book("left", [(98, 10)], [(100, 10)], NOW + 3)
        self.assertEqual(self.channel.sent[-1][1].price, D(98))
        skew = InventorySkewOutput(bid_offset=D("-2"), ask_offset=D("-0.1"))
        new_bid, new_ask = s.quote(LADDER, NOW + 4)
        self.assertEqual((new_bid.price, new_ask.price), (D(97), D("99.9")))
        s.on_fill(new_bid.order_id, "maker", 1, 97, NOW + 5, D("-0.02"))
        self.assertEqual(s.slot.maker_rebates_earned, D("0.02"))
        (only,) = s.gate.pending(s.group)
        self.assertTrue(only.reduce_only and only.post_only)
        self.assertEqual((only.side, only.qty), ("sell", D(1)))
        self.assertNotIn(new_ask, s.gate.pending(s.group))
        self.assertFalse(
            s.on_fill(new_bid.order_id, "maker", 1, 97, NOW + 6, D("-0.02"))
        )

    def test_multiple_levels_cancel_ack_before_replace_and_late_fill_fence(self):
        s = self.start()
        assert isinstance(s, TwoSidedQuoter)
        self.channel.ack = False
        bid, ask, deep = s.quote((*LADDER, Quote("buy", D(98), D(1))), NOW)
        s.quote([Quote("buy", D(101), D(1))], NOW + 1)
        s.on_timer(NOW + 2)
        self.assertEqual(len(self.channel.sent), 3)
        self.assertEqual(len(self.channel.canceled), 3)
        for o in (deep, bid):
            s.on_terminal(o.order_id, "canceled", NOW + 3)
            self.assertEqual(len(self.channel.sent), 3)
        s.on_terminal(ask.order_id, "canceled", NOW + 4)
        self.assertEqual(self.channel.sent[-1][1].price, D(101))
        s.on_fill(bid.order_id, "late", 1, 99, NOW + 5)
        self.assertTrue(s.snapshot()["fenced"])
        self.assertEqual(s.snapshot()["net_base_delta"], {"SYN": D(1)})

    def test_inventory_cap_after_mark_change_pulls_live_bid(self):
        s = self.start(cap=D(200))
        assert isinstance(s, TwoSidedQuoter)
        bid, _ = s.quote(LADDER, NOW)
        s.on_fill(bid.order_id, "buy", 1, 99, NOW + 1)
        self.assertTrue(any(o.side == "buy" for o in s.gate.pending(s.group)))
        s.on_mark("left", 200, NOW + 2)
        self.assertIn("left", list(map(str, self.channel.cancelled_all)))
        (only,) = s.gate.pending(s.group)
        self.assertEqual((only.side, only.reduce_only), ("sell", True))

    def test_spread_fill_retry_and_persisted_unwind_fence(self):
        for outcome in ("full", "partial", "outside"):
            with self.subTest(outcome=outcome):
                s = self.start("spread_arb")
                assert isinstance(s, MakerTakerSpreadCoordinator)
                maker = s.quote("buy", 99, 1, NOW)
                assert maker is not None
                s.on_fill(maker.order_id, "passive", 1, 99, NOW + 1)
                client, hedge = self.channel.sent[-1]
                self.assertEqual(
                    (str(client), hedge.side, hedge.post_only), ("right", "sell", False)
                )
                if outcome == "full":
                    s.on_fill(hedge.order_id, "hedge", 1, 100, NOW + 2)
                elif outcome == "partial":
                    s.on_fill(hedge.order_id, "part", D("0.4"), 100, NOW + 2)
                    s.on_terminal(hedge.order_id, "canceled", NOW + 1_000_000)
                    retry = self.channel.sent[-1][1]
                    self.assertEqual((retry.slot_id, retry.qty), ("right", D("0.6")))
                    s.on_fill(retry.order_id, "rest", retry.qty, 100, NOW + 2_000_000)
                else:
                    s.on_book("right", [(91, 10)], [(92, 10)], NOW + 2)
                    s.on_terminal(hedge.order_id, "canceled", NOW + 3)
                    unwind = self.channel.sent[-1][1]
                    self.assertEqual(
                        (unwind.slot_id, unwind.side, unwind.reduce_only),
                        ("left", "sell", True),
                    )
                    s.on_fill(unwind.order_id, "rollback", 1, 99, NOW + 4)
                    with closing(sqlite3.connect(self.path)) as db:
                        self.assertEqual(
                            db.execute(
                                "SELECT target_id FROM fences WHERE scope='group'"
                            ).fetchall(),
                            [("desk",)],
                        )
                self.assertEqual(s.group.net_base_delta(), {"SYN": D(0)})
                self.assertEqual(s.gate.pending(s.group), ())
                self.assertIs(s.snapshot()["fenced"], outcome == "outside")

    def test_leveraged_carry_two_cycles_and_equal_base_margin_relief(self):
        s = self.start("funding_arb", age=18 * HOUR)
        assert isinstance(s, DeltaNeutralCarryCoordinator)
        s.set_target(D(3), NOW)
        for i in range(3):
            long, short = [o for _, o in self.channel.sent[-2:]]
            self.assertEqual((long.qty, short.qty), (D(1), D(1)))
            s.on_fill(long.order_id, "long", 1, 100, NOW + 2 * i + 1)
            self.assertEqual(len(self.channel.sent), 2 * (i + 1))
            s.on_fill(short.order_id, "short", 1, 100, NOW + 2 * i + 2)
            self.assertEqual(s.group.net_base_delta(), {"SYN": D(0)})
        for hour in range(1, 17):
            ts = NOW + hour * HOUR
            s.on_funding("left", f"h{hour}", ts // 1_000_000, 3, 100, D("-0.0001"), ts)
            if hour % 8 == 0:
                for expected in (D("0.3"), D(0)):
                    self.assertEqual(
                        s.on_funding(
                            "right",
                            f"b{hour}",
                            ts // 1_000_000,
                            position_qty=-3,
                            mark_price=100,
                            funding_rate=D("0.001"),
                            now_ns=ts,
                        ),
                        expected,
                    )
        self.assertEqual(
            (s.long.funding_pnl, s.short.funding_pnl), (D("0.48"), D("0.6"))
        )
        ts = NOW + 17 * HOUR
        s.on_marks({"left": 125, "right": 125}, ts)
        self.assertTrue(s.group.reduce_only_warning)
        self.assertFalse(s.busy)
        s.on_book("left", [(130, 10)], [(131, 10)], ts + 1)
        s.on_book("right", [(129, 10)], [(130, 10)], ts + 1)
        s.on_marks({"left": 130, "right": 130}, ts + 2)
        self.assertLess(
            s.short.margin_ratio_bps, s.group.profile.margin_derisk_ratio_bps
        )
        self.assertTrue(s.busy)
        for i in range(3):
            if not s.busy:
                break
            buy, sell = [o for _, o in self.channel.sent[-2:]]
            self.assertTrue(buy.reduce_only and sell.reduce_only)
            self.assertEqual((buy.slot_id, sell.slot_id), ("right", "left"))
            self.assertEqual(buy.qty, sell.qty)
            for o in (buy, sell):
                s.on_fill(o.order_id, "close", o.qty, 130, ts + 3 + i)
            self.assertEqual(s.group.net_base_delta(), {"SYN": D(0)})
        self.assertFalse(s.busy or s.group.reduce_only_warning)
        self.assertGreater(
            s.short.margin_ratio_bps, s.group.profile.margin_warn_ratio_bps
        )
        self.assertEqual(
            s.long.cash + s.short.cash,
            D(240) + D("1.08") - s.long.trading_fees_paid - s.short.trading_fees_paid,
        )

    def test_gap_and_staleness_cancel_both_slots_and_block_submissions(self):
        for failure in ("gap", "stale", "depeg", "disabled"):
            with self.subTest(failure=failure):
                s = self.start(age=100)
                assert isinstance(s, TwoSidedQuoter)
                s.quote(LADDER, NOW)
                other = s.ticket("right", "sell", 101, 1, post_only=True)
                s.router.submit_order_for_slot("right", other, NOW)
                if failure == "gap":
                    s.on_frame(frame("gap", GAP | {"reason": "continuity_unknown"}, 3))
                elif failure == "stale":
                    s.on_timer(NOW + 101)
                elif failure == "depeg":
                    s.group.valuation.update("USDT", D("0.9"), NOW + 1)
                    s.on_timer(NOW + 2)
                else:
                    s.gate.set_slot_execution_enabled("right", False, *OP)
                    s.on_timer(NOW + 1)
                self.assertCountEqual(
                    map(str, self.channel.cancelled_all), ["left", "right"]
                )
                self.assertEqual(s.gate.pending(s.group), ())
                self.assertEqual(
                    s.quote(LADDER, NOW + (102 if failure == "stale" else 4)), ()
                )
                self.assertEqual(len(self.channel.sent), 3)

    def test_disabled_all_environments_and_f3_replay(self):
        for env in Web3Environment:
            for kind in ("market_making", "spread_arb", "funding_arb"):
                with self.subTest(env=env, kind=kind):
                    s = self.start(kind, env=env, armed=False)
                    if env == Web3Environment.SIMULATE:
                        backtest = Web3Backtest(s.group)
                    else:
                        with self.assertRaisesRegex(Web3RiskError, "simulation_only"):
                            Web3Backtest(s.group)
                        backtest = None
                    for step in (1, 2, 3):
                        if step == 2:
                            s.gate.set_slot_execution_enabled("left", True, *OP)
                        if step == 3:
                            s.gate.set_group_execution_enabled("desk", True, *OP)
                        book = frame("snapshot", BOOK, step)
                        if backtest:
                            backtest.replay([book], on_frame=s.on_frame)
                        else:
                            s.on_frame(book)
                        if isinstance(s, TwoSidedQuoter):
                            s.quote(LADDER, NOW + step)
                        elif isinstance(s, MakerTakerSpreadCoordinator):
                            s.quote("buy", 99, 1, NOW + step)
                        else:
                            s.set_target(D(1), NOW + step)
                    self.assertEqual(self.channel.sent, [])
                    self.assertEqual(s.gate.pending(s.group), ())

    def test_float_rejection_and_wrong_client_fence(self):
        s = self.start()
        assert isinstance(s, TwoSidedQuoter)
        for bad in (False, 1.0):
            with self.assertRaises(TypeError):
                s.on_funding_rate("right", bad, NOW)
            with self.assertRaises(TypeError):
                s.on_mark("left", bad, NOW)
        bid, _ = s.quote(LADDER, NOW)
        with self.assertRaisesRegex(Web3RiskError, "client_binding_mismatch"):
            s.on_fill(bid.order_id, "wrong", 1, 99, NOW, slot_id="right")
        self.assertTrue(s.gate.is_fenced(s.group))
        self.assertEqual(s.group.net_base_delta(), {"SYN": D(0)})

    def test_strategy_callbacks_route_funding_rejection_and_uncertain_cancel(self):
        class Actor:
            def __init__(self, config):
                self.clock = Mock()
                self.clock.timestamp_ns.return_value = NOW + 2
                self.subscribe_order_book_at_interval = Mock()
                self.subscribe_data = Mock()

        class Update(SimpleNamespace):
            pass

        native = SimpleNamespace(
            Strategy=Actor,
            BinanceFuturesMarkPriceUpdate=Update,
            DataType=Mock(),
            OrderSide=SimpleNamespace(BUY="buy", SELL="sell"),
        )
        s = self.start()
        assert isinstance(s, TwoSidedQuoter)
        with patch(
            "fertile_finance.runtime.web3_strategy.import_module", return_value=native
        ):
            bn = nautilus_slot_strategy("right", "SYN", None, data_client_id="perp")
            bn.bind(s)
            bn.on_start()
            self.assertEqual(bn.subscribe_data.call_args.kwargs["client_id"], "perp")
            bn.on_data(
                Update(
                    instrument_id="SYN",
                    mark=Mock(as_decimal=lambda: D(101)),
                    funding_rate=D("0.001"),
                    next_funding_ns=NOW + HOUR,
                    ts_init=NOW + 1,
                )
            )
            self.assertEqual(s.funding["right"].rate, D("0.001"))
            self.assertEqual(s.group.slots["right"].mark_price, D(101))
            hl = nautilus_slot_strategy("left", "SYN", None)
            hl.bind(s)
            bid, ask = s.quote(LADDER, NOW + 2)
            hl.on_order_rejected(
                SimpleNamespace(
                    instrument_id="SYN",
                    due_post_only=True,
                    client_order_id=bid.order_id,
                    reason="Order would immediately match and take.",
                )
            )
            s.on_timer(NOW + 2)
            self.assertLess(self.channel.sent[-1][1].price, bid.price)
            hl.on_order_filled(
                SimpleNamespace(
                    instrument_id="SYN",
                    account_id=Mock(get_issuer=lambda: "left"),
                    client_order_id=ask.order_id,
                    order_side="sell",
                    trade_id="fill",
                    last_qty=Mock(as_decimal=lambda: D("0.5")),
                    last_px=Mock(as_decimal=lambda: D(100)),
                    commission=SimpleNamespace(
                        currency=SimpleNamespace(code="USDC"),
                        as_decimal=lambda: D("-0.01"),
                    ),
                )
            )
            self.assertEqual(s.slot.position_qty, D("-0.5"))
            self.channel.ack = False
            hl.on_order_cancel_rejected(SimpleNamespace())
            self.assertTrue(s.snapshot()["fenced"])
            self.assertTrue(s.gate.pending(s.group))

    def test_queued_native_updates_cannot_requote_on_expired_books(self):
        class Actor:
            def __init__(self, config):
                self.clock = Mock()
                self.clock.timestamp_ns.return_value = NOW + 101

        class Update(SimpleNamespace):
            pass

        for callback in ("on_mark_price", "on_funding_rate", "on_data"):
            with self.subTest(callback=callback):
                s = self.start(age=100)
                assert isinstance(s, TwoSidedQuoter)
                bid, _ = s.quote(LADDER, NOW)
                s.on_terminal(bid.order_id, "post_only", NOW + 1)
                # The next event would normally place a replacement bid. This
                # one sat in the native queue until both books had expired.
                sid = "right" if callback == "on_data" else "left"
                with patch(
                    "fertile_finance.runtime.web3_strategy.import_module",
                    return_value=SimpleNamespace(Strategy=Actor),
                ):
                    strategy = nautilus_slot_strategy(sid, "SYN", None)
                strategy.bind(s)
                strategy._binance_update = Update
                price = SimpleNamespace(as_decimal=lambda: D(101))
                update = Update(
                    instrument_id="SYN",
                    value=price,
                    mark=price,
                    rate=D("0.001"),
                    funding_rate=D("0.001"),
                    next_funding_ns=NOW + HOUR,
                    ts_init=NOW + 2,
                )
                getattr(strategy, callback)(update)
                self.assertEqual(len(self.channel.sent), 2)
                self.assertTrue(s.supervisor.paused)
                self.assertTrue(s.gate.is_fenced(s.group))
                self.assertFalse(s.gate.pending(s.group))
                if callback != "on_mark_price":
                    self.assertEqual(s.funding[sid].observed_ns, NOW + 2)

    def test_partial_fill_retains_resting_quantity_and_async_inventory_reduction(self):
        s = self.start(cap=D(100))
        assert isinstance(s, TwoSidedQuoter)
        bid, ask = s.quote(LADDER, NOW)
        s.on_fill(bid.order_id, "partial", D("0.4"), 99, NOW + 1)
        s.on_timer(NOW + 2)
        self.assertEqual(len(self.channel.sent), 2)
        self.assertFalse(self.channel.canceled)
        self.assertEqual(s.gate.pending(s.group)[0].qty, D("0.6"))
        self.channel.ack = False
        s.on_mark("left", 250, NOW + 3)
        s.on_terminal(bid.order_id, "canceled", NOW + 4)
        self.assertEqual(len(self.channel.sent), 2)
        s.on_terminal(ask.order_id, "canceled", NOW + 5)
        (only,) = s.gate.pending(s.group)
        self.assertEqual(
            (only.side, only.qty, only.reduce_only), ("sell", D("0.4"), True)
        )

    def test_out_of_order_observations_do_not_rewind_the_watchdog(self):
        s = self.start()
        assert isinstance(s, TwoSidedQuoter)
        s.quote(LADDER, NOW)
        s.on_book("left", [(99, 2)], [(101, 2)], NOW + 2)
        s.on_mark("left", 100, NOW + 2)
        s.on_funding_rate("right", D("0.001"), NOW + 2)
        s.on_book("left", [(80, 2)], [(81, 2)], NOW + 1)
        s.on_mark("left", 90, NOW + 1)
        s.on_funding_rate("right", D("0.002"), NOW + 1)
        self.assertEqual(s.books["left"].bids[0][0], D(99))
        self.assertEqual(s.slot.mark_price, D(100))
        self.assertEqual(s.funding["right"].rate, D("0.001"))
        self.assertFalse(s.supervisor.paused)
        self.assertEqual(len(s.gate.pending(s.group)), 2)
