"""Synthetic L2, mark and funding observations on a single UTC replay clock."""

from dataclasses import replace
from decimal import Decimal as D, localcontext
from importlib import import_module
from importlib.util import find_spec
from typing import Any
import unittest

from fertile_finance.core.market_protocol import Event
from fertile_finance.core.web3_types import (
    Web3Environment,
    Web3RiskError,
    Web3VenueProduct,
)
from fertile_finance.data_layer.f3_nautilus_loader import merge_f3_events, to_nautilus
from fertile_finance.domain.cross_account_group import AccountSlotLedger
from fertile_finance.runtime.web3_backtest import (
    HOUR_NS,
    CryptoFundingSimulationModule,
    Web3Backtest,
)
from test_web3_cross_account_group_and_gate import BN, HL, group_of, slot


DAY = 20_000 * 24 * HOUR_NS
OPEN = DAY + 1_000_000_000
CLOSE = DAY + 8 * HOUR_NS + 1
INSTRUMENTS = {HL: "BTC-USD-PERP.HYPERLIQUID", BN: "BTC-USDT-PERP.BINANCE"}


def account(alias, product=HL, multiplier=1):
    spec = replace(
        slot(alias, product).spec,
        instrument_id=INSTRUMENTS[product],
        base_asset="BTC",
        quote_asset="USD" if product == HL else "USDT",
        contract_multiplier=D(multiplier),
    )
    return AccountSlotLedger(alias, spec, Web3Environment.SIMULATE, D(120), D(3))


def event(product, kind, ts, payload, seq=1, exchange=None):
    hype = product == HL
    context = kind in ("perpetual_context", "funding_rate")
    channel = kind if context else ("book" if hype else "depth")
    return Event.from_dict(
        dict(
            schema_version="2.0" if context else "1.0",
            channel=channel,
            source=product.market_key[0],
            product="perp-public"
            if hype
            else ("usdt-perp-context" if context else "usdt-perp"),
            instrument_id=INSTRUMENTS[product],
            asset_kind="perpetual",
            venue=product.market_key[0].upper(),
            exchange_ts=None
            if hype and context
            else str(exchange if exchange is not None else ts),
            receive_ts=str(ts),
            first_available_ts=str(ts),
            epoch="1",
            seq=str(seq),
            cursor=f"event_{seq}",
            revision="0",
            license="synthetic",
            kind=kind,
            payload=payload,
        )
    )


def book(product, ts, bid, ask, seq=1):
    return event(
        product,
        "snapshot",
        ts,
        {
            "bids": [{"price": str(bid), "quantity": "2.00"}],
            "asks": [{"price": str(ask), "quantity": "2.00"}],
        },
        seq,
    )


def context(ts=OPEN, mark="100.00", rate="0.001", seq=1):
    return event(
        HL,
        "perpetual_context",
        ts,
        {
            "open_interest": "10",
            "mark_price": mark,
            "funding_rate": rate,
        },
        seq,
    )


def funding(ts=OPEN, rate="0.01", due=None, seq=1, exchange=None):
    return event(
        BN,
        "funding_rate",
        ts,
        {
            "rate": rate,
            "next_funding_ts": None if due is None else str(due),
        },
        seq,
        exchange,
    )


class FundingTests(unittest.TestCase):
    def test_f3_carry_reconciles_spread_fees_rebate_and_eight_hour_funding(self):
        left, right = account("long"), account("short", BN)
        group = group_of(left, right, archetype="funding_arb")
        replay = Web3Backtest(group)
        streams = (
            [
                book(HL, OPEN, "100.00", "101.00"),
                context(),
                book(HL, CLOSE, "103.00", "104.00", 2),
            ],
            [
                book(BN, OPEN, "110.00", "111.00"),
                book(BN, CLOSE, "104.00", "105.00", 2),
            ],
            [funding()],
        )
        initial = group.equity_usd(OPEN)

        def trade(frame):
            if frame.kind != "snapshot":
                return
            hype, opening = frame.venue_product == HL, frame.observed_ns == OPEN
            side = "buy" if hype == opening else "sell"
            price, qty = (frame.bids if hype or opening else frame.asks)[0]
            replay.record_fill(
                "long" if hype else "short",
                side,
                qty,
                price,
                observed_ns=frame.observed_ns,
                maker=hype and opening,
            )

        # Binance's split funding stream has no mark. Supply it independently.
        replay.update_mark("short", D(110), OPEN)
        replay.replay(merge_f3_events(*streams), on_frame=trade)
        replay.advance_to(CLOSE)
        self.assertEqual(
            (len(left.funding_settlements), len(right.funding_settlements)), (8, 1)
        )
        self.assertEqual(group.net_base_delta(), {"BTC": D(0)})
        self.assertEqual((left.funding_pnl, right.funding_pnl), (D("-1.6"), D("2.2")))
        spread = left.realized_pnl + right.realized_pnl
        fees = left.trading_fees_paid + right.trading_fees_paid
        self.assertEqual(
            (spread, fees, left.maker_rebates_earned), (D(16), D("0.636"), D("0.2"))
        )
        change = (
            spread
            - fees
            + left.maker_rebates_earned
            + left.funding_pnl
            + right.funding_pnl
        )
        self.assertEqual(change, D("16.164"))
        self.assertEqual(group.equity_usd(CLOSE) - initial, change)
        for sid, ledger in group.slots.items():
            self.assertEqual(replay.accounts[sid].cash, ledger.cash)
        self.assertEqual(
            sum(a.cash for a in replay.accounts.values()) - initial, change
        )

    def test_no_future_context_and_no_late_fill_attribution(self):
        ledger = account("long", multiplier=2)
        replay = Web3Backtest(group_of(ledger))
        replay.replay(merge_f3_events([context()]))
        replay.record_fill("long", "buy", D(1), D(100), observed_ns=OPEN)
        two = DAY + 2 * HOUR_NS
        replay.replay(merge_f3_events([context(two, "102.15", "-0.003", 2)]))
        replay.record_fill("long", "sell", D("0.50"), D(102), observed_ns=two)
        replay.replay(
            merge_f3_events([context(two + HOUR_NS + 1, "999.99", "0.91", 3)])
        )
        self.assertEqual(
            [
                (p.position_qty, p.mark_price, p.cashflow)
                for p in ledger.funding_settlements.values()
            ],
            [
                (D(1), D(100), D("-0.2")),
                (D(1), D("102.15"), D("0.61290")),
                (D("0.5"), D("102.15"), D("0.30645")),
            ],
        )
        with self.assertRaisesRegex(Web3RiskError, "backtest_clock_regressed"):
            replay.advance_to(two)

    def test_binance_explicit_four_hours_stale_announcement_and_utc_fallback(self):
        ledger = account("short", BN)
        replay = Web3Backtest(group_of(ledger))
        four = DAY + 4 * HOUR_NS
        eight = DAY + 8 * HOUR_NS
        replay.update_mark("short", D(100), OPEN)
        replay.record_fill("short", "sell", D(1), D(100), observed_ns=OPEN)
        replay.replay(
            merge_f3_events(
                [
                    funding(due=four),
                    funding(four, "-0.02", eight, 2),
                    funding(four + 1, "0.9", four, 3, exchange=four),
                ]
            )
        )
        replay.advance_to(DAY + 24 * HOUR_NS)
        self.assertEqual(
            [(p.at_ms, p.cashflow) for p in ledger.funding_settlements.values()],
            [
                ((DAY + i * HOUR_NS) // 1_000_000, D(1 if i == 4 else -2))
                for i in (4, 8, 16, 24)
            ],
        )

    def test_isolated_same_market_and_no_spot_funding(self):
        a, b = account("first"), account("second")
        spot = slot("cash", Web3VenueProduct.BINANCE_SPOT)
        replay = Web3Backtest(group_of(a, b, spot))
        replay.replay(merge_f3_events([context()]))
        for sid, side in (("first", "buy"), ("second", "sell"), ("cash", "buy")):
            replay.record_fill(sid, side, D(1), D(100), observed_ns=OPEN)
        replay.advance_to(DAY + 8 * HOUR_NS)
        self.assertEqual((a.funding_pnl, b.funding_pnl), (D("-0.8"), D("0.8")))
        self.assertEqual(len({acc.venue for acc in replay.accounts.values()}), 3)
        self.assertFalse(spot.funding_settlements)
        self.assertEqual(replay.accounts["cash"].cash, spot.cash)

    def test_missing_mark_fails_closed_even_when_fill_price_is_available(self):
        ledger = account("short", BN)
        replay = Web3Backtest(group_of(ledger))
        replay.replay(merge_f3_events([funding()]))
        replay.record_fill("short", "sell", D(1), D(100), observed_ns=OPEN)
        with self.assertRaisesRegex(Web3RiskError, "missing_funding_context"):
            replay.update_mark("short", D(99), CLOSE)
        self.assertFalse(ledger.funding_settlements)

    def test_failed_peer_settlement_rolls_back_the_entire_fill_batch(self):
        left, right = account("left"), account("right", BN)
        replay = Web3Backtest(group_of(left, right))
        replay.replay(merge_f3_events([context()]))
        replay.record_fill("right", "sell", D(1), D(100), observed_ns=OPEN)
        due = DAY + 8 * HOUR_NS
        before = [a.cash for a in replay.accounts.values()]
        with self.assertRaisesRegex(Web3RiskError, "missing_funding_context"):
            replay.record_fill("left", "buy", D(1), D(100), observed_ns=due)
        self.assertEqual((left.position_qty, right.position_qty), (0, -1))
        self.assertEqual([a.cash for a in replay.accounts.values()], before)
        self.assertEqual([m.now_ns for m in replay.modules.values()], [OPEN, OPEN])
        replay.modules["right"].update_context(
            due, mark_price=D(100), funding_rate=D("0.01")
        )
        # An invalid fill must also roll back a successfully staged settlement.
        with self.assertRaisesRegex(Web3RiskError, "invalid_side"):
            replay.record_fill("left", "invalid", D(1), D(100), observed_ns=due)
        self.assertFalse(right.funding_settlements)
        self.assertEqual(right.funding_pnl, 0)
        replay.record_fill("left", "buy", D(1), D(100), observed_ns=due)
        replay.advance_to(due)
        self.assertEqual((left.position_qty, right.position_qty), (1, -1))
        self.assertEqual((left.funding_pnl, right.funding_pnl), (0, 1))
        self.assertEqual(len(right.funding_settlements), 1)
        self.assertEqual(replay.accounts["right"].cash, right.cash)

    def test_mark_batch_is_order_independent_and_never_looks_ahead(self):
        due = DAY + 8 * HOUR_NS
        for first, second in (("left", "right"), ("right", "left")):
            for late in (0, 1):
                with self.subTest(first=first, late=late):
                    left, right = account("left", BN), account("right", BN)
                    replay = Web3Backtest(group_of(left, right))
                    for sid in (first, second):
                        replay.update_mark(sid, D(100), OPEN)
                    replay.replay(merge_f3_events([funding()]))
                    replay.record_fill("left", "buy", D(1), D(100), observed_ns=OPEN)
                    replay.record_fill("right", "sell", D(1), D(100), observed_ns=OPEN)
                    replay.update_mark(first, D(200), due)
                    replay.update_mark(second, D(200), due + late)
                    replay.advance_to(due + late)
                    replay.advance_to(due + late)
                    for sid, sign in (("left", -1), ("right", 1)):
                        ledger = replay.group.slots[sid]
                        expected = 1 if late and sid == second else 2
                        self.assertEqual(ledger.funding_pnl, sign * expected)
                        self.assertEqual(len(ledger.funding_settlements), 1)
                        self.assertEqual(replay.accounts[sid].cash, ledger.cash)
                    if not late:
                        self.assertEqual(left.funding_pnl + right.funding_pnl, 0)

    def test_visible_same_time_rate_and_mark_are_both_used(self):
        ledger = account("long", BN)
        replay = Web3Backtest(group_of(ledger))
        replay.update_mark("long", D(100), OPEN)
        replay.replay(merge_f3_events([funding()]))
        replay.record_fill("long", "buy", D(1), D(100), observed_ns=OPEN)
        due = DAY + 8 * HOUR_NS
        replay.update_mark("long", D(200), due)
        replay.replay(merge_f3_events([funding(due, "0.02", due, 2)]))
        self.assertEqual(ledger.funding_pnl, -4)

    def test_adjustment_failure_retriable_without_rounding_or_duplicate_posting(self):
        ledger = account("long")
        module = CryptoFundingSimulationModule(ledger)
        module.update_context(
            OPEN, mark_price=D("100.123456789"), funding_rate=D("-0.00123")
        )
        module.record_fill("buy", D("1.11"), D(100), observed_ns=OPEN)
        due = DAY + HOUR_NS
        before = ledger.cash

        def reject(_):
            raise ValueError("unavailable")

        module.adjust_account = reject
        with self.assertRaisesRegex(ValueError, "unavailable"):
            module.process(due)
        self.assertFalse(ledger.funding_settlements)
        self.assertEqual(ledger.cash, before)
        posted = []
        module.adjust_account = posted.append
        with localcontext(prec=4):
            module.process(due)
            module.process(due)
        self.assertEqual(posted, [D("1.11") * D("100.123456789") * D("0.00123")])
        self.assertEqual(ledger.cash, before + posted[0])
        self.assertEqual(module.account.cash, ledger.cash)

    def test_funding_channel_gap_invalidates_prior_context(self):
        ledger = account("long")
        replay = Web3Backtest(group_of(ledger))
        replay.replay(merge_f3_events([context()]))
        replay.record_fill("long", "buy", D(1), D(100), observed_ns=OPEN)
        gap = event(
            HL,
            "gap",
            OPEN + 1,
            {
                "reason": "continuity_unknown",
                "from_ts": str(OPEN),
                "to_ts": str(OPEN + 1),
            },
            seq=2,
        )
        replay.replay(merge_f3_events([replace(gap, channel="perpetual_context")]))
        with self.assertRaisesRegex(Web3RiskError, "missing_funding_context"):
            replay.advance_to(DAY + HOUR_NS)
        self.assertFalse(ledger.funding_settlements)

    def test_float_bool_and_non_simulation_rejected(self):
        model = CryptoFundingSimulationModule(account("long"))
        invalid_inputs: tuple[Any, ...] = (True, 1.0)
        for bad in invalid_inputs:
            with self.assertRaises(TypeError):
                model.process(bad)
            with self.assertRaises(TypeError):
                model.update_context(OPEN, funding_rate=bad)
            with self.assertRaises(TypeError):
                model.update_context(OPEN, mark_price=bad)
            with self.assertRaises(TypeError):
                model.record_fill("buy", bad, D(100), observed_ns=OPEN)
        self.assertIsNone(model.now_ns)
        with self.assertRaisesRegex(Web3RiskError, "simulation_only"):
            Web3Backtest(group_of(slot("demo", HL, Web3Environment.PAPER)))

    @unittest.skipUnless(
        find_spec("nautilus_trader"), "requires the compiled Nautilus wheel"
    )
    def test_engine_l2_fills_drive_isolated_accounts_and_native_funding_timers(self):
        native = import_module("nautilus_trader.backtest.engine")
        config = import_module("nautilus_trader.config")
        strategy = import_module("nautilus_trader.trading.strategy")
        enums = import_module("nautilus_trader.model.enums")
        ids = import_module("nautilus_trader.model.identifiers")
        objects = import_module("nautilus_trader.model.objects")
        engine = native.BacktestEngine(
            native.BacktestEngineConfig(
                logging=config.LoggingConfig(bypass_logging=True), run_analysis=False
            )
        )
        self.addCleanup(engine.dispose)
        left, right = account("long"), account("short")
        replay = Web3Backtest(group_of(left, right))
        instruments = replay.add_venues(engine)

        class EnterOnBook(strategy.Strategy):
            def on_start(self):
                for instrument in instruments.values():
                    self.subscribe_order_book_deltas(instrument.id)

            def on_order_book_deltas(self, deltas):
                sid = deltas.instrument_id.venue.value
                order = self.order_factory.market(
                    instrument_id=deltas.instrument_id,
                    order_side=enums.OrderSide.BUY
                    if sid == "long"
                    else enums.OrderSide.SELL,
                    quantity=objects.Quantity.from_str("1.00"),
                )
                self.submit_order(order, client_id=ids.ClientId(sid))

        engine.add_strategy(EnterOnBook())
        for frame in merge_f3_events(
            [book(HL, OPEN, "100.00", "101.00"), context(OPEN + 1)]
        ):
            for instrument in instruments.values():
                for datum in to_nautilus(frame, instrument.id):
                    engine.add_data([datum])
        engine.run(end=DAY + HOUR_NS + 1)
        self.assertEqual((left.position_qty, right.position_qty), (D(1), D(-1)))
        self.assertEqual((left.funding_pnl, right.funding_pnl), (D("-0.1"), D("0.1")))
        for sid, instrument in instruments.items():
            native_account = engine.cache.account_for_venue(instrument.id.venue)
            self.assertEqual(
                native_account.balance_total().as_decimal(),
                replay.group.slots[sid].cash,
            )
