"""Live transport subscriptions stay independent of legacy depth replay."""

import json
import unittest
from unittest.mock import AsyncMock, Mock, patch

from fertile_finance.data_layer import binance_transport as bn
from fertile_finance.data_layer import hyperliquid_transport as hl


class PublicTopTests(unittest.IsolatedAsyncioTestCase):
    async def test_binance_public_endpoints(self):
        watch = AsyncMock()
        with (
            patch.object(bn, "watch_stream", watch),
            patch.object(bn, "poll_interest", AsyncMock()),
            patch.object(bn, "rest", return_value={"symbols": []}) as rest,
        ):
            await bn.run_live(True, ("BTCUSDT",), Mock())
        self.assertEqual(
            {call.args[2].split("streams=")[1] for call in watch.await_args_list},
            {
                "btcusdt@bookTicker",
                "btcusdt@aggTrade/btcusdt@markPrice@1s",
                "btcusdt@trade/ethusdt@trade/solusdt@trade",
            },
        )
        self.assertEqual(
            {call.args[1].split("/")[-1] for call in rest.await_args_list},
            {"exchangeInfo"},
        )
        client = Mock()
        with self.assertRaises(bn.FetchFailure):
            await bn.rest(client, f"{bn.SPOT.http}/depth", {})
        client.get.assert_not_called()
        with self.assertRaises(bn.FetchFailure):
            await bn.watch_stream(
                client,
                bn.PERPETUAL,
                f"{bn.PERPETUAL.depth_stream}?streams=btcusdt@depth@100ms",
                ("BTCUSDT",),
                Mock(),
            )

    async def test_hyperliquid_native_session_discards_legacy_frames(self):
        session = hl._NautilusSession(RuntimeError)
        client = AsyncMock()
        client.is_closed = Mock(return_value=False)
        client.is_reconnecting = Mock(return_value=False)
        emit = Mock()
        for channel in ("l2Book", "bbo", "error"):
            session._on_message(json.dumps({"channel": channel}).encode())
        with (
            patch.object(session, "_client", client),
            self.assertRaisesRegex(hl.SessionLost, "subscription rejected"),
        ):
            await hl._stream_session(session, ("BTC",), emit)
        self.assertEqual(
            {
                json.loads(call.args[0])["subscription"]["type"]
                for call in client.send_text.await_args_list
            },
            {"bbo", "trades", "activeAssetCtx"},
        )
        emit.assert_called_once()
        self.assertEqual(json.loads(emit.call_args.kwargs["data"])["channel"], "bbo")

    def test_native_slot_subscribes_only_to_quotes_and_ignores_books(self):
        from decimal import Decimal
        from types import SimpleNamespace
        from fertile_finance.core.web3_types import Web3Environment, Web3VenueProduct
        from fertile_finance.runtime.web3_strategy import nautilus_slot_strategy

        class Actor:
            def __init__(self, config):
                self.clock = Mock()
                self.subscribe_quote_ticks = Mock()
                self.subscribe_order_book_at_interval = Mock()

        slot = SimpleNamespace(
            environment=Web3Environment.PAPER,
            venue_product=Web3VenueProduct.BINANCE_SPOT,
        )
        coordinator = Mock()
        coordinator.router.transport = object()
        coordinator.group.slots = {"fixture": slot}
        with patch(
            "fertile_finance.runtime.web3_strategy.import_module",
            return_value=SimpleNamespace(Strategy=Actor),
        ):
            strategy = nautilus_slot_strategy(
                "fixture", "SYM", None, data_client_id="public"
            )
        strategy.bind(coordinator)
        strategy.on_start()
        strategy.subscribe_quote_ticks.assert_called_once_with(
            "SYM", client_id="public"
        )
        strategy.subscribe_order_book_at_interval.assert_not_called()
        strategy.on_order_book(SimpleNamespace(instrument_id="SYM"))
        coordinator._book.assert_not_called()

        def exact(text):
            return SimpleNamespace(as_decimal=lambda: Decimal(text))

        strategy.on_quote_tick(
            SimpleNamespace(
                instrument_id="SYM",
                ts_event=100,
                bid_price=exact("12.05"),
                bid_size=exact("2.013"),
                ask_price=exact("12.06"),
                ask_size=exact("3.001"),
            )
        )
        coordinator._book.assert_called_once_with(
            "fixture",
            ((Decimal("12.05"), Decimal("2.013")),),
            ((Decimal("12.06"), Decimal("3.001")),),
            100,
            True,
        )
