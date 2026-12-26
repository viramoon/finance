"""Public F1-shaped synthetic streams only. No account or transport needed."""

from dataclasses import replace
from decimal import Decimal as D, localcontext
from importlib import import_module
from importlib.util import find_spec
import json
from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from fertile_finance.core.market_protocol import Event, ProtocolError, U64Text
from fertile_finance.core.web3_types import Web3VenueProduct
from fertile_finance.data_layer.f3_nautilus_loader import (
    load_f3_archive,
    merge_f3_events,
    to_nautilus,
)


BASE = 1_700_000_000_000_000_000
HL = ("hyperliquid", "perp-public")
SPOT = ("binance", "spot")
PERP = ("binance", "usdt-perp")
CONTEXT = ("binance", "usdt-perp-context")
BOOK = {
    "bids": [{"price": "99.0100", "quantity": "1.200"}],
    "asks": [{"price": "100.0200", "quantity": "2.300"}],
}
UPDATE = {
    "updates": [
        {"side": "bid", "price": "99.01", "quantity": "1.100"},
        {"side": "bid", "price": "99.0200", "quantity": "0.001"},
        {"side": "ask", "price": "100.02", "quantity": "0"},
    ]
}
TRADE = {"side": "unknown", "price": "99.0100", "quantity": "0.1200"}
HYPE = {
    "funding_rate": "-0.0000123400",
    "mark_price": "99.1234567890123456",
    "open_interest": "7.123450",
}
FUNDING = {"rate": "0.000100", "next_funding_ts": str(BASE + 100)}
GAP = {
    "from_ts": str(BASE),
    "to_ts": str(BASE + 2),
    "reason": "binance_depth_invalid_increment",
}


def event(key, channel, kind, payload, at, seq=1, epoch=1):
    return Event.from_dict(
        {
            "schema_version": "2.0"
            if key == CONTEXT or kind == "perpetual_context"
            else "1.0",
            "source": key[0],
            "product": key[1],
            "channel": channel,
            "instrument_id": "BTC-USD-PERP.HYPERLIQUID"
            if key == HL
            else "BTC-USDT.BINANCE"
            if key == SPOT
            else "BTC-USDT-PERP.BINANCE",
            "venue": key[0].upper(),
            "asset_kind": "spot" if key == SPOT else "perpetual",
            "exchange_ts": None
            if kind in ("perpetual_context", "gap", "reset")
            else str(BASE - at),
            "receive_ts": str(BASE + 500 - at),
            "first_available_ts": str(BASE + at),
            "epoch": str(epoch),
            "seq": str(seq),
            "cursor": f"{epoch}:{seq}",
            "revision": "0",
            "license": "synthetic",
            "kind": kind,
            "payload": payload,
        }
    )


class F3LoaderTests(unittest.TestCase):
    def test_numeric_availability_across_products_keeps_ties_and_decimal_scale(self):
        hype = [
            event(HL, "book", "snapshot", BOOK, 1),
            event(HL, "trades", "trade", TRADE, 3),
            event(HL, "perpetual_context", "perpetual_context", HYPE, 3),
        ]
        context = [
            event(CONTEXT, "funding_rate", "funding_rate", FUNDING, 2),
            event(CONTEXT, "open_interest", "open_interest", {"quantity": "7.600"}, 4),
        ]
        with localcontext(prec=4):
            book, rate, trade, mark, oi = merge_f3_events(hype, context)
        self.assertEqual(book.observed_ns, BASE + 1)
        self.assertEqual(book.venue_product, Web3VenueProduct.HYPERLIQUID_PERP)
        self.assertEqual(rate.next_funding_ts, BASE + 100)
        self.assertEqual(rate.funding_rate, D("0.000100"))
        self.assertIsNone(rate.mark_price)
        self.assertEqual(
            (trade.price, trade.quantity, trade.side),
            (D("99.01"), D("0.12"), "unknown"),
        )
        self.assertEqual(str(mark.mark_price), HYPE["mark_price"])
        self.assertEqual(str(mark.funding_rate), HYPE["funding_rate"])
        self.assertEqual(str(mark.open_interest), HYPE["open_interest"])
        self.assertIsNone(mark.next_funding_ts)
        self.assertEqual(str(oi.open_interest), "7.600")
        self.assertIsNone(oi.funding_rate)

    def test_absolute_deltas_deletes_snapshot_replacement_and_gap_recovery(self):
        stream = [
            event(PERP, "depth", "snapshot", BOOK, 1),
            event(PERP, "depth", "delta", UPDATE, 2, 2),
            event(PERP, "depth", "gap", GAP, 3, 3),
            event(PERP, "depth", "reset", {"reason": "disconnected"}, 4, 0, 2),
            event(PERP, "depth", "snapshot", {"bids": [], "asks": []}, 5, 1, 2),
        ]
        snapshot, delta, gap, reset, new = merge_f3_events(stream)
        self.assertEqual(snapshot.asks, ((D("100.02"), D("2.30")),))
        self.assertEqual(delta.asks, ())
        self.assertEqual(delta.bids, ((D("99.02"), D("0.001")), (D("99.01"), D("1.1"))))
        self.assertEqual(gap.event, stream[2])
        self.assertEqual(gap.reason, GAP["reason"])
        self.assertEqual(reset.reason, "disconnected")
        self.assertEqual(new.bids, ())
        with self.assertRaisesRegex(ValueError, "snapshot"):
            list(
                merge_f3_events(
                    stream[:3] + [event(PERP, "depth", "delta", UPDATE, 5, 4)]
                )
            )
        with self.assertRaisesRegex(ValueError, "snapshot"):
            list(merge_f3_events(stream[1:2]))

    def test_gap_and_recovery_share_availability_and_binance_context_can_reset(self):
        gap = event(HL, "book", "gap", GAP | {"reason": "continuity_unknown"}, 3)
        snapshot = event(HL, "book", "snapshot", BOOK, 3, 2)
        reset = event(
            CONTEXT, "funding_rate", "reset", {"reason": "disconnected"}, 4, 0, 2
        )
        rate = event(
            CONTEXT,
            "funding_rate",
            "funding_rate",
            FUNDING | {"next_funding_ts": None},
            at=5,
            seq=1,
            epoch=2,
        )
        frames = list(merge_f3_events([gap, snapshot], [reset, rate]))
        self.assertEqual(
            [frame.kind for frame in frames],
            ["gap", "snapshot", "reset", "funding_rate"],
        )
        self.assertEqual(frames[0].reason, "continuity_unknown")
        self.assertIsNone(frames[-1].next_funding_ts)

    def test_reject_bad_stream_instead_of_trading_through_missing_data(self):
        first = event(SPOT, "depth", "snapshot", BOOK, 2)
        with self.assertRaises(ProtocolError):
            list(merge_f3_events([first, event(SPOT, "depth", "delta", UPDATE, 3, 3)]))
        with self.assertRaisesRegex(ValueError, "regressed"):
            list(merge_f3_events([first, event(SPOT, "depth", "delta", UPDATE, 1, 2)]))
        with self.assertRaisesRegex(ValueError, "inconsistent"):
            list(merge_f3_events([replace(first, channel="trades")]))
        with self.assertRaises(ProtocolError):
            event(HL, "trades", "trade", TRADE | {"quantity": 1}, 2)

    @unittest.skipUnless(find_spec("nautilus_trader"), "requires source-built Nautilus")
    def test_native_l2_book_update_clear_trade_and_context(self):
        ids = import_module("nautilus_trader.model.identifiers")
        enums = import_module("nautilus_trader.model.enums")
        book_cls = import_module("nautilus_trader.model.book").OrderBook
        instrument = ids.InstrumentId.from_str("BTC-USDT.SLOT")
        book = book_cls(instrument, enums.BookType.L2_MBP)
        snapshot, delta, gap = merge_f3_events(
            [
                event(SPOT, "depth", "snapshot", BOOK, 1),
                event(SPOT, "depth", "delta", UPDATE, 2, 2),
                event(SPOT, "depth", "gap", GAP, 3, 3),
            ]
        )
        for frame in (snapshot, delta):
            (batch,) = to_nautilus(frame, instrument)
            self.assertEqual(batch.ts_init, frame.observed_ns)
            book.apply_deltas(batch)
        self.assertEqual(book.best_bid_price().as_decimal(), D("99.02"))
        self.assertIsNone(book.best_ask_price())
        book.apply_deltas(to_nautilus(gap, instrument)[0])
        self.assertIsNone(book.best_bid_price())
        trade, mark, rate = merge_f3_events(
            [
                event(HL, "trades", "trade", TRADE, 4),
                event(HL, "perpetual_context", "perpetual_context", HYPE, 5),
                event(CONTEXT, "funding_rate", "funding_rate", FUNDING, 6),
            ]
        )
        (tick,) = to_nautilus(trade)
        self.assertEqual((tick.ts_event, tick.ts_init), (BASE - 4, BASE + 4))
        self.assertEqual(tick.aggressor_side, enums.AggressorSide.NO_AGGRESSOR)
        price, funding = to_nautilus(mark)
        self.assertEqual(price.value.as_decimal(), D(HYPE["mark_price"]))
        self.assertEqual(funding.rate, mark.funding_rate)
        self.assertEqual(to_nautilus(rate)[0].next_funding_ns, BASE + 100)

    @unittest.skipUnless(
        find_spec("pyarrow") and find_spec("apsw"), "requires F3 projector environment"
    )
    def test_committed_parquet_policy_fingerprint_and_deduplication(self):
        from fertile_finance.data_layer import market_projector as projection

        original = event(SPOT, "depth", "snapshot", BOOK, 1)
        events = [
            original,
            replace(original, receive_ts=U64Text(str(BASE + 10))),
            event(SPOT, "depth", "delta", UPDATE, 2, 2),
        ]

        class Wal:
            def read_after(self, source, product, after, limit):
                return [
                    projection.WalRecord(i, item)
                    for i, item in enumerate(events[after : after + limit], after + 1)
                ]

        # Only the writer's sidecar publisher depends on the Nautilus bar
        # catalog. The WAL projection, SQLite index and Parquet reads are real.
        with (
            TemporaryDirectory() as temp,
            patch.object(projection.ProductProjection, "publish_watermark"),
        ):
            root = Path(temp)
            access = root.joinpath("finance-state", "market-wal", *SPOT, "access.json")
            access.parent.mkdir(parents=True)
            policy = dict(
                source=SPOT[0],
                product=SPOT[1],
                record_local=True,
                derive_non_display=True,
                license="synthetic",
                display_live=False,
                backup_personal_drive=False,
            )
            access.write_text(json.dumps(policy))
            with projection.open_projection(root, *SPOT) as writer:
                self.assertEqual(writer.project_batch(Wal(), 2), 2)
                self.assertEqual(writer.project_batch(Wal(), 2), 1)
            first, second = load_f3_archive(root, [SPOT])
            self.assertEqual(first.event, original)
            self.assertEqual(second.event, events[2])
            for bad in ({"derive_non_display": False}, {"license": "changed"}):
                access.write_text(json.dumps(policy | bad))
                with self.assertRaises(PermissionError):
                    list(load_f3_archive(root, [SPOT]))
            access.write_text(json.dumps(policy))
            with projection.open_projection(root, *SPOT) as writer:
                writer.db.execute("UPDATE seen SET fingerprint = zeroblob(32)")
            with self.assertRaises(projection.ProjectionError):
                list(load_f3_archive(root, [SPOT]))
