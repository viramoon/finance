"""Deterministic adapters. No network or account environment is used."""

from dataclasses import replace
from decimal import Decimal as D
from importlib.util import find_spec
from pathlib import Path
import json
import secrets
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from fertile_finance.core.web3_types import Web3RiskError, Web3VenueProduct
from fertile_finance.data_layer.web3_credentials import load_web3_credentials
from fertile_finance.runtime.web3_execution_gate import Web3ExecutionGate
from fertile_finance.runtime.web3_venues import (
    DeadMansSwitchSupervisor,
    NautilusSlotRouter,
    ReplayClientId,
    register_slot_clients,
)
from test_web3_cross_account_group_and_gate import (
    BN,
    HL,
    NOW,
    OP,
    enable,
    group_of,
    order,
    slot,
)


def synthetic_credentials(account):
    kwargs = dict(
        slot_id=account.slot_id,
        venue_product=account.venue_product,
        environment=account.environment,
    )
    if account.venue_product.market_key[0] == "hyperliquid":
        kwargs.update(
            account_address="0x" + secrets.token_hex(20),
            agent_private_key="0x" + secrets.token_hex(32),
        )
    else:
        kwargs.update(api_key=secrets.token_hex(32), api_secret=secrets.token_hex(32))
    with (
        TemporaryDirectory() as root,
        patch(
            "fertile_finance.data_layer.web3_credentials._agent_address",
            return_value="0x" + secrets.token_hex(20),
        ),
    ):
        path = Path(root) / "synthetic.json"
        path.touch(mode=0o600)
        path.write_text(json.dumps(kwargs), encoding="utf-8")
        return load_web3_credentials(path)


def permissions(c):
    return {
        "enableWithdrawals": False,
        "enableReading": True,
        "permitsUniversalTransfer": False,
        "enableFutures": c.venue_product.is_perpetual,
        "enableSpotAndMarginTrading": not c.venue_product.is_perpetual,
    }


class OfflineTransport:
    def __init__(self):
        self.sent = []
        self.canceled = []
        self.cancelled_all = []
        self.heartbeats = []
        self.ack = True
        self.fail = False

    def submit(self, order, *, client_id):
        self.sent.append((client_id, order))

    def cancel(self, order, *, client_id):
        self.canceled.append((client_id, order))
        return self.ack

    def cancel_all(self, *, client_id):
        self.cancelled_all.append(client_id)
        return self.ack

    def renew(self, slot_id, endpoint, payload):
        self.heartbeats.append((slot_id, endpoint, payload))
        if self.fail:
            raise TimeoutError
        return True


def offline_router(group, gate, transport):
    return NautilusSlotRouter(
        group,
        gate,
        [synthetic_credentials(s) for s in group.slots.values()],
        transport,
        binance_probe=permissions,
    )


class VenueTests(unittest.TestCase):
    def setUp(self):
        path = Path(self.enterContext(TemporaryDirectory())) / "gate.db"
        self.gate = Web3ExecutionGate(path)
        self.addCleanup(self.gate.close)
        self.channel = OfflineTransport()
        self.bid = order("b", price=99, post_only=True)
        self.ask = order("s", "right", "sell", 101, post_only=True)

    def start(self, right=BN):
        self.group = group_of(slot("left"), slot("right", right))
        self.router = offline_router(self.group, self.gate, self.channel)
        return self.router

    def watch(self, age=100_000_000_000):
        self.start()
        self.watchdog = DeadMansSwitchSupervisor(
            self.router, self.channel, max_book_age_ns=age
        )
        for sid in self.group.slots:
            self.watchdog.on_book(sid, NOW)
        enable(self.gate, self.group)
        self.router.submit_batch((self.bid, self.ask), NOW)
        return self.watchdog

    def test_explicit_hyperliquid_routes_and_replacement_after_ack_only(self):
        r = self.start(HL)
        with self.assertRaisesRegex(Web3RiskError, "execution_disabled"):
            r.submit_batch((self.bid, self.ask), NOW)
        self.assertFalse(self.channel.sent)
        enable(self.gate, self.group)
        r.submit_batch((self.bid, self.ask), NOW)
        self.assertEqual(
            self.channel.sent,
            [(ReplayClientId("left"), self.bid), (ReplayClientId("right"), self.ask)],
        )
        with self.assertRaisesRegex(Web3RiskError, "client_binding_mismatch"):
            r.cancel_order_for_slot("left", "s", NOW)
        replacement = replace(self.bid, order_id="b2", price=D(98))
        self.channel.ack = False
        self.assertFalse(r.modify_order_for_slot("left", "b", replacement, NOW))
        self.assertEqual(len(self.channel.sent), 2)
        self.assertIn(self.bid, self.gate.pending(self.group))
        self.channel.ack = True
        self.assertTrue(r.modify_order_for_slot("left", "b", replacement, NOW))
        self.assertEqual(self.channel.sent[-1], (ReplayClientId("left"), replacement))
        self.gate.set_group_execution_enabled("desk", False, *OP)
        r.cancel_all_quotes(NOW)
        self.assertEqual(self.gate.pending(self.group), ())

    def test_same_venue_uses_separate_logical_keys_without_default(self):
        keys = {}
        engine = SimpleNamespace(default_client=None, registered_clients=[])

        def register(c, v):
            self.assertNotIn(v, keys)
            keys[v] = c.id
            engine.registered_clients.append(c.id)

        engine.register_venue_routing = register
        clients = {
            sid: SimpleNamespace(
                id=ReplayClientId(sid),
                venue="HYPERLIQUID",
                account_id=SimpleNamespace(get_issuer=lambda sid=sid: sid),
            )
            for sid in ("left", "right")
        }
        register_slot_clients(engine, clients, venue_factory=str)
        self.assertEqual(
            keys, {"SLOT_LEFT": clients["left"].id, "SLOT_RIGHT": clients["right"].id}
        )
        with self.assertRaisesRegex(
            Web3RiskError, "dedicated_execution_engine_required"
        ):
            register_slot_clients(engine, clients, venue_factory=str)

    def test_binance_startup_requires_probe_and_blocks_withdrawals(self):
        account = slot("left", BN)
        args = (
            group_of(account),
            self.gate,
            [synthetic_credentials(account)],
            self.channel,
        )
        with self.assertRaisesRegex(Web3RiskError, "binance_permissions_required"):
            NautilusSlotRouter(*args)
        with self.assertRaisesRegex(Web3RiskError, "withdrawal_permission_forbidden"):
            NautilusSlotRouter(
                *args,
                binance_probe=lambda c: dict(permissions(c), enableWithdrawals=True),
            )
        self.assertFalse(self.channel.sent)

    def test_exchange_heartbeats_timeout_and_durable_fence(self):
        watch = self.watch()
        self.assertEqual(
            self.channel.heartbeats,
            [
                (
                    "left",
                    "/exchange",
                    {"type": "scheduleCancel", "time": NOW // 1_000_000 + 60_000},
                ),
                (
                    "right",
                    "/fapi/v1/countdownCancelAll",
                    {
                        "symbol": "SYNUSDT",
                        "countdownTime": 60_000,
                        "timestamp": NOW // 1_000_000,
                    },
                ),
            ],
        )
        watch.tick(NOW + 1_000_000)
        self.assertEqual(len(self.channel.heartbeats), 2)
        self.channel.fail = True
        with self.assertRaisesRegex(Web3RiskError, "heartbeat_failed"):
            watch.tick(NOW + 10_000_000_000)
        self.assertFalse(self.gate.pending(self.group))
        self.assertTrue(self.gate.is_fenced(self.group))
        self.assertEqual(len(self.channel.cancelled_all), 2)

    def test_lost_timer_does_not_rearm_orders_after_expiry(self):
        watch = self.watch()
        with self.assertRaisesRegex(Web3RiskError, "heartbeat_timeout"):
            watch.tick(NOW + 61_000_000_000)
        self.assertEqual(len(self.channel.heartbeats), 2)
        self.assertFalse(self.gate.pending(self.group))

    def test_disconnect_during_renewal_invalidates_inflight_ack(self):
        watch = self.watch()
        now = NOW + 10_000_000_000

        def interrupt(sid, endpoint, payload):
            watch.disconnect(sid, now)
            return True

        with patch.object(self.channel, "renew", side_effect=interrupt) as renew:
            with self.assertRaisesRegex(Web3RiskError, "stop_new_orders"):
                watch.tick(now)
        renew.assert_called_once()
        self.assertFalse(watch.renewed)
        self.assertFalse(watch.books)
        self.assertTrue(watch.paused)
        self.assertTrue(self.gate.is_fenced(self.group))

    def test_gap_cancels_both_sides_before_next_event_and_needs_new_snapshots(self):
        watch = self.watch()
        t = NOW + 1_000_000
        watch.on_frame(
            SimpleNamespace(
                venue_product=HL,
                instrument_id="SYN",
                observed_ns=t,
                kind="gap",
                reason="continuity_unknown",
            )
        )
        self.assertCountEqual(
            [str(c) for c in self.channel.cancelled_all], ["left", "right"]
        )
        self.assertFalse(self.gate.pending(self.group))
        self.gate.clear_stop_new_orders("slot", "left", "operator", "checked", t + 1)
        watch.on_book("left", t + 1)
        watch.on_book("right", t + 1, snapshot=False)
        with self.assertRaisesRegex(Web3RiskError, "reconciliation_required"):
            watch.resume(t + 1, reconciled=True)
        with self.assertRaisesRegex(Web3RiskError, "stop_new_orders"):
            self.router.submit_order_for_slot(
                "left", replace(self.bid, order_id="new", observed_ns=t + 1), t + 1
            )
        watch.on_book("right", t + 2)
        watch.resume(t + 2, reconciled=True)
        self.assertTrue(watch.tick(t + 2))

    def test_stale_book_and_missing_cancel_ack_keep_unknown_reservations(self):
        watch = self.watch(10)
        self.channel.ack = False
        watch.on_book("right", NOW + 9)
        self.assertFalse(watch.tick(NOW + 11))
        self.assertTrue(self.gate.is_fenced(self.group))
        self.assertEqual(len(self.gate.pending(self.group)), 2)
        self.assertEqual(len(self.channel.cancelled_all), 2)

    def test_paused_burst_limits_cancel_retries_until_ack(self):
        watch = self.watch()
        self.channel.ack = False
        watch.disconnect("left", NOW)
        for dt in range(200):
            self.assertFalse(watch.tick(NOW + dt))
        self.assertEqual(len(self.channel.cancelled_all), 2)
        self.assertEqual(self.gate.pending(self.group), (self.bid, self.ask))
        self.gate.release(self.group, "b", NOW + 201)
        self.channel.ack = True
        self.assertFalse(watch.tick(NOW + 1_000_000_000))
        self.assertEqual(
            list(map(str, self.channel.cancelled_all)), ["left", "right", "right"]
        )
        self.assertFalse(self.gate.pending(self.group))
        self.assertTrue(self.gate.is_fenced(self.group))

    def test_stop_requires_new_books_and_next_pause_cancels_immediately(self):
        watch = self.watch()
        watch.stop(NOW + 10)
        for sid in self.group.slots:
            self.gate.clear_stop_new_orders(
                "slot", sid, "operator", "checked", NOW + 11
            )
            watch.on_book(sid, NOW + 9)
        with self.assertRaisesRegex(Web3RiskError, "reconciliation_required"):
            watch.resume(NOW + 11, reconciled=True)
        for sid in self.group.slots:
            watch.on_book(sid, NOW + 12)
        watch.resume(NOW + 12, reconciled=True)
        fresh = replace(self.bid, order_id="fresh", observed_ns=NOW + 12)
        self.router.submit_order_for_slot("left", fresh, NOW + 12)
        watch.disconnect("right", NOW + 13)
        self.assertEqual(
            list(map(str, self.channel.cancelled_all)), ["left", "right", "left"]
        )
        self.assertFalse(self.gate.pending(self.group))

    def test_unknown_send_blocks_retries_and_releases_only_unsent_legs(self):
        r = self.start()
        enable(self.gate, self.group)
        self.channel.ack = False
        with patch.object(self.channel, "submit", side_effect=TimeoutError):
            with self.assertRaisesRegex(Web3RiskError, "send_unknown"):
                r.submit_batch((self.bid, self.ask), NOW)
        self.assertEqual(self.gate.pending(self.group), (self.bid,))
        self.assertTrue(self.gate.is_fenced(self.group))

    def test_disconnect_inside_submit_stops_remaining_legs(self):
        for ack in (True, False):
            with self.subTest(ack=ack), TemporaryDirectory() as root:
                gate = Web3ExecutionGate(Path(root) / "gate.db")
                self.addCleanup(gate.close)
                group = group_of(slot("left"), slot("right", BN))
                channel = OfflineTransport()
                channel.ack = ack
                router = offline_router(group, gate, channel)
                watch = DeadMansSwitchSupervisor(router, channel, max_book_age_ns=100)
                for sid in group.slots:
                    watch.on_book(sid, NOW)
                enable(gate, group)
                send = channel.submit

                def interrupt(order, *, client_id):
                    send(order, client_id=client_id)
                    if order == self.bid:
                        watch.disconnect("left", NOW + 1)

                with patch.object(channel, "submit", side_effect=interrupt):
                    with self.assertRaisesRegex(Web3RiskError, "stop_new_orders"):
                        router.submit_batch((self.bid, self.ask), NOW)
                self.assertEqual([o for _, o in channel.sent], [self.bid])
                self.assertEqual(gate.pending(group), () if ack else (self.bid,))
                self.assertTrue(gate.is_fenced(group))

    def test_reentrant_release_without_pause_cannot_send_released_leg(self):
        router = self.start()
        enable(self.gate, self.group)
        send = self.channel.submit

        def interrupt(order, *, client_id):
            send(order, client_id=client_id)
            self.gate.release(self.group, self.ask.order_id, NOW + 1)

        with patch.object(self.channel, "submit", side_effect=interrupt):
            with self.assertRaisesRegex(Web3RiskError, "reservation_changed"):
                router.submit_batch((self.bid, self.ask), NOW)
        self.assertEqual([o for _, o in self.channel.sent], [self.bid])
        self.assertTrue(self.gate.is_fenced(self.group))

    def test_slow_renewal_cannot_dispatch_after_book_expiry(self):
        group = group_of(slot("left"))
        now = NOW
        router = NautilusSlotRouter(
            group,
            self.gate,
            [synthetic_credentials(group.slots["left"])],
            self.channel,
            clock=SimpleNamespace(timestamp_ns=lambda: now),
        )
        watch = DeadMansSwitchSupervisor(router, self.channel, max_book_age_ns=100)
        watch.on_book("left", NOW)
        enable(self.gate, group)

        def delayed_ack(*args):
            nonlocal now
            now = NOW + 101
            return True

        with patch.object(self.channel, "renew", side_effect=delayed_ack):
            with self.assertRaisesRegex(Web3RiskError, "stale_book"):
                router.submit_batch((self.bid,), NOW)
        self.assertFalse(self.channel.sent)
        self.assertFalse(self.gate.pending(group))
        self.assertEqual(self.gate.lookup_order(group, "b")[1], "not_sent")
        self.assertTrue(self.gate.is_fenced(group))

    def test_stale_second_ioc_leg_keeps_first_reservation_until_confirmation(self):
        router = self.start()
        timestamps = iter((NOW, NOW + 101))
        router.clock = SimpleNamespace(timestamp_ns=lambda: next(timestamps))
        watch = DeadMansSwitchSupervisor(router, self.channel, max_book_age_ns=100)
        for sid in self.group.slots:
            watch.on_book(sid, NOW)
        enable(self.gate, self.group)
        bid = replace(self.bid, post_only=False)
        ask = replace(self.ask, post_only=False)
        with self.assertRaisesRegex(Web3RiskError, "stale_book"):
            router.submit_batch((bid, ask), NOW, paired=True)
        self.assertEqual([o for _, o in self.channel.sent], [bid])
        self.assertEqual(self.gate.pending(self.group), (bid,))
        self.assertEqual(self.gate.lookup_order(self.group, "s")[1], "not_sent")
        self.assertTrue(self.gate.is_fenced(self.group))

    def test_futures_countdown_is_not_sent_to_spot(self):
        r = self.start(Web3VenueProduct.BINANCE_SPOT)
        w = DeadMansSwitchSupervisor(r, self.channel, max_book_age_ns=10)
        for sid in self.group.slots:
            w.on_book(sid, NOW)
        enable(self.gate, self.group)
        r.submit_order_for_slot("right", order("bid", "right", post_only=True), NOW)
        self.assertFalse(self.channel.heartbeats)
        w.stop(NOW + 1)
        self.assertFalse(self.gate.pending(self.group))

    @unittest.skipUnless(find_spec("nautilus_trader"), "requires source-built Nautilus")
    def test_native_client_ids_and_runtime_precision(self):
        from importlib import import_module

        ids = import_module("nautilus_trader.model.identifiers")
        self.assertTrue(import_module("nautilus_trader.model.objects").HIGH_PRECISION)
        g = group_of(slot("left"), slot("right"))
        r = NautilusSlotRouter(
            g,
            self.gate,
            [synthetic_credentials(s) for s in g.slots.values()],
            self.channel,
            client_id_factory=ids.ClientId,
        )
        enable(self.gate, g)
        r.submit_batch((self.bid, self.ask), NOW)
        self.assertEqual(
            [k for k, _ in self.channel.sent],
            [ids.ClientId("left"), ids.ClientId("right")],
        )

        # Exercise the actual Cython registry with two clients whose venue
        # attributes are identical, without instantiating a network adapter.
        model = import_module("nautilus_trader.model.enums")
        common = import_module("nautilus_trader.common.component")
        clock = common.TestClock()
        cache = import_module("nautilus_trader.cache.cache").Cache(database=None)
        bus = common.MessageBus(trader_id=ids.TraderId("SYN-001"), clock=clock)
        engine = import_module("nautilus_trader.execution.engine").ExecutionEngine(
            msgbus=bus, clock=clock, cache=cache
        )
        client_type = import_module("nautilus_trader.execution.client").ExecutionClient
        clients = {}
        for sid, client_id in r.client_ids.items():
            c = client_type(
                client_id=client_id,
                venue=ids.Venue("HYPERLIQUID"),
                oms_type=model.OmsType.NETTING,
                account_type=model.AccountType.MARGIN,
                base_currency=None,
                msgbus=bus,
                cache=cache,
                clock=clock,
            )
            c._set_account_id(ids.AccountId(f"{sid}-master"))
            clients[sid] = c
        register_slot_clients(engine, clients)
        self.assertIsNone(engine.default_client)
        self.assertCountEqual(engine.registered_clients, r.client_ids.values())

    def test_projected_gap_and_funding_use_the_same_event_clock(self):
        from fertile_finance.domain.cross_account_group import AccountSlotLedger
        from fertile_finance.data_layer.f3_nautilus_loader import merge_f3_events
        from fertile_finance.runtime.web3_backtest import Web3Backtest
        from test_web3_f3_loader import BOOK, GAP, HL as HYPE_FEED, PERP, CONTEXT, event

        def make_slot(sid, product, instrument_id):
            base = slot(sid, product)
            spec = replace(
                base.spec,
                instrument_id=instrument_id,
                base_asset="BTC",
                quote_asset="USD" if product == HL else "USDT",
            )
            return AccountSlotLedger(sid, spec, base.environment, D(120), D(3))

        group = group_of(
            make_slot("left", HL, "BTC-USD-PERP.HYPERLIQUID"),
            make_slot("right", BN, "BTC-USDT-PERP.BINANCE"),
            archetype="funding_arb",
        )
        router = offline_router(group, self.gate, self.channel)
        watch = DeadMansSwitchSupervisor(router, self.channel, max_book_age_ns=100)
        replay = Web3Backtest(group)
        enable(self.gate, group)
        for sid, side in (("left", "buy"), ("right", "sell")):
            replay.record_fill(sid, side, D(1), D(100), observed_ns=NOW, fee=D(0))
        replay.update_mark("right", D(100), NOW)
        hour = 3_600_000_000_000
        end = (NOW // hour + 8) * hour
        events = merge_f3_events(
            [
                event(HYPE_FEED, "book", "snapshot", BOOK, 1),
                event(
                    HYPE_FEED,
                    "perpetual_context",
                    "perpetual_context",
                    {
                        "funding_rate": "0.001",
                        "mark_price": "100",
                        "open_interest": "5",
                    },
                    2,
                ),
            ],
            [
                event(PERP, "depth", "snapshot", BOOK, 1),
                event(PERP, "depth", "gap", GAP, 4, seq=2),
            ],
            [
                event(
                    CONTEXT,
                    "funding_rate",
                    "funding_rate",
                    {"rate": "0.01", "next_funding_ts": str(end)},
                    2,
                )
            ],
        )

        def on_frame(frame):
            watch.on_frame(frame)
            if frame.kind == "funding_rate":
                router.submit_batch((self.bid, self.ask), frame.observed_ns)

        replay.replay(events, on_frame=on_frame)
        self.assertEqual(len(self.channel.cancelled_all), 2)
        self.assertTrue(self.gate.is_fenced(group))
        replay.advance_to(end)
        self.assertEqual(group.net_base_delta(), {"BTC": D(0)})
        self.assertEqual(group.equity_usd(end), D("240.2"))
        self.assertEqual(sum(a.cash for a in replay.accounts.values()), D("240.2"))

    def test_external_stop_pulls_both_quotes_and_keeps_slot_fences(self):
        watch = self.watch()
        self.gate.stop_new_orders("global", "*", *OP)
        self.assertFalse(watch.tick(NOW + 1))
        self.assertEqual(len(self.channel.cancelled_all), 2)
        self.gate.clear_stop_new_orders("global", "*", *OP)
        self.assertTrue(self.gate.is_fenced(self.group))
        self.assertFalse(self.gate.pending(self.group))
