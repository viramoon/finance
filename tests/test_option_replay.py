"""No account, network or vendor fixture. Time is integer Unix nanoseconds."""

from dataclasses import replace
from datetime import date, datetime, UTC
from decimal import Decimal as D, localcontext
from itertools import permutations
import unittest

from fertile_finance.core.option_contract import OptionContract
from fertile_finance.core.option_timeline import QuoteSpan, QuoteTimeline
from fertile_finance.core.research_dataset import OptionQuoteRecord
from fertile_finance.domain.option_replay import (
    Assumptions,
    Cost,
    IOC,
    ReplaySession,
    WriteOff,
    replay,
)

MS = 1_000_000
T = int(datetime(2026, 6, 9, 13, 30, tzinfo=UTC).timestamp()) * 10**9
NEXT = T + 86400 * 10**9
A = ReplaySession(date(2026, 6, 9), T, T + 1000 * MS)
B = ReplaySession(date(2026, 6, 10), NEXT, NEXT + 1000 * MS)
C = OptionContract("SYN", B.day, 100000, "C")
SPEC = Assumptions(
    C,
    B.closes,
    "standard_us_etf",
    100,
    D("0.01"),
    D("10000"),
    Cost(D("0.65"), D("1")),
    250 * MS,
    1000 * MS,
    24,
    D("2.40"),
)
SELL = IOC("exit", 1, T, "sell", 24, D("2.50"))
BUY = IOC("entry", 0, T, "buy", 24, D("2.55"))


def q(ms=0, size=30, *, start=T, contract=C, **fields):
    ts = start + ms * MS
    return replace(
        OptionQuoteRecord(
            contract.contract_id,
            contract.root,
            contract.underlying,
            str(contract.expiry),
            contract.strike,
            contract.right,
            D(100),
            D("2.50"),
            D("2.55"),
            D(size) if size is not None else None,
            D(30),
            ts,
            ts,
            ts,
            ts,
            quote_kind="nbbo",
            bid_condition=50,
            ask_condition=1,
            bid_exchange=1,
            ask_exchange=2,
            sealed=True,
            correction=False,
            conflict=False,
        ),
        **fields,
    )


def segment(*quotes, session=A, start=None, end=None):
    return QuoteSpan(
        start or session.opens,
        end or session.closes + 1,
        str(session.day),
        tuple(quotes),
        "0" * 64,
        "valid",
        "a" * 64,
    )


def book(*quotes, spans=(), contract=C, clock="public"):
    return QuoteTimeline(
        contract.contract_id, spans or (segment(*quotes),), clock=clock
    )


def simulate(*quotes, orders=(SELL,), spec=SPEC, **options):
    return replay(spec, book(*quotes), (A,), orders, **options)


class ReplayTest(unittest.TestCase):
    def test_arrival_not_decision_and_one_price_budget(self):
        retry = IOC("retry", 2, T + 300 * MS, "sell", 6, D("2.50"), retry_of="exit")
        out = simulate(q(), q(250, 18), q(300, 18), orders=(retry, SELL))
        first, second = out.outcomes()
        self.assertEqual(
            (first.ns, first.simulated, first.cancelled, first.fee),
            (T + 250 * MS, 18, 6, D("11.70")),
        )
        self.assertEqual(first.reason, "partial")
        self.assertEqual(
            (second.reason, second.simulated, second.capacity), ("consumed", 0, 0)
        )
        self.assertEqual((out.final.quantity, out.final.open_premium), (6, D(1440)))
        self.assertEqual(out.final.cash, D("14488.30"))
        self.assertEqual(out.final.marked_equity, D("16003.30"))
        self.assertEqual(out.final.zero_recovery, out.final.cash)
        self.assertIsNone(out.final.liquidation_equity)
        self.assertIsNone(out.max_drawdown)
        self.assertEqual(out.unsettled_days, (A.day,))
        self.assertTrue(all(e.broker_confirmed is None for e in out.journal))
        reverse = simulate(q(0, 18), q(250, 30))
        self.assertEqual(reverse.outcomes()[0].simulated, 24)
        self.assertEqual(reverse.final.quantity, 0)
        self.assertIsNone(reverse.max_drawdown)
        instant = simulate(q(), q(250, 18), spec=replace(SPEC, latency_ns=0))
        self.assertEqual(instant.outcomes()[0].simulated, 24)
        more = simulate(q(0, 18), q(400, 24), orders=(SELL, retry))
        self.assertEqual([e.simulated for e in more.outcomes()], [18, 6])

    def test_competing_orders_priorities_and_cannot_reuse_same_price(self):
        first = replace(SELL, quantity=10)
        other = replace(SELL, order_id="other", priority=2, quantity=14)
        for seq in permutations((first, other)):
            result = simulate(q(0, 18), orders=seq)
            self.assertEqual([e.simulated for e in result.outcomes()], [10, 8])
        with self.assertRaises(ValueError):
            simulate(q(), orders=(first, replace(other, priority=1)))
        after = replace(other, quantity=6, decision_ns=T + 300 * MS)
        r = simulate(
            q(0, 18), q(300, 18, bid_px=D("2.51")), q(400, 18), orders=(SELL, after)
        )
        self.assertEqual(r.outcomes()[-1].reason, "consumed")

    def test_rejection_table_and_clock(self):
        for reason, changes in (
            ("zero_size", dict(bid_size=D(0))),
            ("unknown_size", dict(bid_size=None)),
            ("locked", dict(bid_px=D("2.55"))),
            ("crossed", dict(bid_px=D("2.57"))),
            ("withdrawn", dict(ask_px=D(0))),
            ("nonfirm_condition", dict(ask_condition=40)),
            ("unsealed", dict(sealed=False)),
            ("limit", dict(bid_px=D("2.49"))),
        ):
            out = simulate(q(), replace(q(100), **changes))
            self.assertEqual(out.outcomes()[0].reason, reason)
            self.assertEqual((out.final.cash, out.final.quantity), (SPEC.cash, 24))
        self.assertEqual(
            simulate(q(100, 18), q(100, 30)).outcomes()[0].reason, "ambiguous_order"
        )
        self.assertEqual(simulate(q(251)).outcomes()[0].reason, "unknown_prior")
        stale = simulate(q(), spec=replace(SPEC, max_age_ns=249 * MS))
        self.assertEqual(stale.outcomes()[0].reason, "stale")
        self.assertIsNone(stale.final.marked_equity)
        quotes = (q(), q(200, 18, recorded_ts_ns=T + 300 * MS))
        for clock, expected in (("public", 18), ("recorded", 24)):
            out = replay(SPEC, book(*quotes, clock=clock), [A], [SELL])
            self.assertEqual(out.outcomes()[0].simulated, expected)

    def test_missing_interval_or_overnight_retains_paid_risk(self):
        gap = segment(q(), end=T + 200 * MS)
        second = segment(q(0, 24, start=NEXT), session=B)
        new_exit = replace(
            SELL, order_id="again", priority=2, decision_ns=NEXT, retry_of="exit"
        )
        out = replay(SPEC, book(spans=(gap, second)), [A, B], [SELL, new_exit])
        first, last = out.outcomes()
        self.assertEqual(first.reason, "coverage_gap")
        self.assertEqual(out.unsettled_days, (A.day,))
        self.assertEqual(last.account.quantity, 0)
        self.assertEqual(out.round_trip_days, ())
        self.assertIsNone(out.max_drawdown)
        market = book(spans=(segment(q(0, 18)), second))
        held = replay(SPEC, market, [A, B], [SELL])
        self.assertEqual(held.unsettled_days, (A.day, B.day))
        self.assertEqual(held.final.quantity, 6)
        self.assertEqual(
            [e.reason for e in held.journal if e.kind == "expiry"],
            ["settlement_pending"],
        )
        off = replay(
            SPEC, market, [A, B], [SELL], write_off=WriteOff(B.closes, "f" * 64)
        )
        self.assertEqual(off.final.cash, held.final.cash)
        self.assertEqual(off.final.quantity, 0)
        self.assertEqual(off.round_trip_days, ())
        with self.assertRaises(ValueError):
            replay(SPEC, market, [A, B], [SELL], write_off=WriteOff(A.closes, "f" * 64))

    def test_expiry_write_off_cannot_complete_partial_round_trip(self):
        spec = replace(SPEC, initial_quantity=0, initial_unit_price=D(0), latency_ns=0)
        plan = (
            replace(BUY, decision_ns=NEXT),
            replace(SELL, decision_ns=NEXT + 500 * MS),
        )
        quotes = book(spans=(segment(q(0, 18, start=NEXT), session=B),))
        run = replay(spec, quotes, [B], plan, write_off=WriteOff(B.closes, "f" * 64))
        self.assertEqual([x.simulated for x in run.outcomes()], [24, 18])
        self.assertEqual(run.outcomes()[-1].account.quantity, 6)
        self.assertEqual(run.final.quantity, 0)
        self.assertEqual(run.round_trip_days, ())
        self.assertEqual(run.unsettled_days, ())
        self.assertEqual([x.kind for x in run.journal].count("write_off"), 1)
        full = book(spans=(segment(q(0, 24, start=NEXT), session=B),))
        self.assertEqual(replay(spec, full, [B], plan).round_trip_days, (B.day,))

    def test_buy_ask_sell_bid_fees_exact_intraday_drawdown(self):
        spec = replace(SPEC, initial_quantity=0, initial_unit_price=D(0), latency_ns=0)
        buy = replace(BUY, quantity=1)
        sell = replace(SELL, quantity=1, decision_ns=T + 500 * MS)
        with localcontext(prec=3):
            run = simulate(
                q(), q(100, bid_px=D("2.00")), q(500), orders=(buy, sell), spec=spec
            )
        opened, closed = run.outcomes()
        self.assertEqual((opened.price, closed.price), (D("2.55"), D("2.50")))
        self.assertEqual((opened.fee, closed.fee), (D(1), D(1)))
        self.assertEqual(run.final.cash, D(9993))
        self.assertEqual(run.max_drawdown, D(57))
        self.assertEqual(run.round_trip_days, (A.day,))
        self.assertEqual(
            simulate(q(), orders=(BUY,), spec=replace(spec, cash=D(100)))
            .outcomes()[0]
            .reason,
            "insufficient_cash",
        )
        self.assertEqual(
            simulate(q(), spec=spec).outcomes()[0].reason, "short_forbidden"
        )
        self.assertEqual(
            simulate(q(ask_size=D(7)), orders=(BUY,), spec=spec)
            .outcomes()[0]
            .simulated,
            7,
        )

    def test_cancellation_retry_limits_and_checkpoint_reconstruction(self):
        cancel = replace(SELL, cancel_ns=T + 100 * MS)
        retry = replace(
            SELL,
            order_id="again",
            priority=2,
            retry_of="exit",
            decision_ns=T + 200 * MS,
        )
        plan = (retry, cancel)
        full = simulate(q(), orders=plan)
        self.assertEqual([e.kind for e in full.outcomes()], ["cancel", "arrival"])
        self.assertEqual(full.outcomes()[0].cancelled, 24)
        for ms in (0, 99, 100, 150, 449, 450, 1000):
            checkpoint = simulate(q(), orders=plan, through_ns=T + ms * MS).checkpoint
            self.assertEqual(simulate(q(), orders=plan, resume=checkpoint), full)
        with self.assertRaises(ValueError):
            simulate(
                q(),
                orders=plan,
                resume=replace(full.checkpoint, journal_sha256="b" * 64),
            )
        with self.assertRaises(ValueError):
            simulate(q(0, 18), orders=plan, resume=full.checkpoint)
        with self.assertRaises(ValueError):
            simulate(
                q(),
                orders=plan,
                resume=full.checkpoint,
                spec=replace(SPEC, max_age_ns=10),
            )
        with self.assertRaises(ValueError):
            simulate(q(), orders=(SELL, retry))
        after = replace(SELL, decision_ns=T + 800 * MS)
        self.assertEqual(
            simulate(q(), orders=(after,)).outcomes()[0].reason, "session_end"
        )

    def test_unsupported_scenarios_fail_closed(self):
        for change in (
            dict(legs=2),
            dict(product="index"),
            dict(account_type="margin"),
            dict(multiplier=10),
            dict(contract=replace(C, root="SYN1")),
            dict(initial_quantity=-1),
            dict(cash=0.1),
        ):
            with self.assertRaises(ValueError):
                replace(SPEC, **change)
        with self.assertRaises(ValueError):
            simulate(q(multiplier=D(10)))
        with self.assertRaises(ValueError):
            simulate(q(), orders=(replace(SELL, limit=D("2.501")),))

    def test_independent_exhaustive_depth_and_restart(self):
        for size in (1, 2, 4, 18, 30):
            for requested in (1, 3, 10, 12):
                orders = tuple(
                    replace(SELL, order_id=f"leg-{n}", priority=n, quantity=requested)
                    for n in range(2)
                )
                result = simulate(q(0, size), orders=orders)
                filled = min(size, 2 * requested)
                self.assertEqual(
                    sum(event.simulated for event in result.outcomes()), filled
                )
                self.assertEqual(result.final.quantity + filled, 24)
                fees = sum(
                    (
                        max(D(1), e.simulated * D("0.65"))
                        for e in result.outcomes()
                        if e.simulated
                    ),
                    D(0),
                )
                self.assertEqual(result.final.cash + fees, SPEC.cash + D(250) * filled)
                for e in result.outcomes():
                    self.assertEqual(e.simulated + e.cancelled, requested)

    def test_no_previous_session_quote_even_with_overly_permissive_age(self):
        # A caller accidentally supplies a continuous span over an overnight break.
        replayed = replay(
            replace(SPEC, max_age_ns=NEXT - T + 1000 * MS),
            book(spans=(segment(q(), end=B.closes + 1),)),
            (A, B),
            [replace(SELL, decision_ns=NEXT)],
        )
        self.assertEqual(replayed.outcomes()[0].reason, "previous_session")
        self.assertEqual(replayed.final.quantity, 24)
