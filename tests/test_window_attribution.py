"""Completely invented calendars, ETF fills, single-leg quotes and cash amounts."""

from dataclasses import replace
from datetime import date, timedelta
from decimal import Decimal as D, localcontext
import unittest

from fertile_finance.domain.attribution_ledger import (
    Day,
    Entry,
    Equity,
    Option,
    Sizing,
    Study,
    run,
)
from fertile_finance.domain.option_replay import Cost, ReplaySession
from fertile_finance.domain.window_attribution import attribute
from test_option_replay import T, MS, C, SPEC, q, segment, book

DAY_NS = 86400 * 10**9
START = date(2026, 6, 8)
FREE = Cost(D(0), D(0))


def session(day):
    opening = T + (day - START).days * DAY_NS - DAY_NS
    return ReplaySession(day, opening, opening + 1000 * MS)


def weekdays(n):
    day = START
    values = []
    while len(values) < n:
        if day.weekday() < 5:
            values.append(session(day))
        day += timedelta(days=1)
    return tuple(values)


def base(s, i):
    return Entry(
        f"etf-{i}",
        s.opens,
        s.opens + 100 * MS,
        Sizing(1),
        Equity("SYN", D(100), D(99), D(100), FREE, "3" * 64),
    )


def option(
    s,
    *,
    key="extra",
    strike=100000,
    ask="1.00",
    bid="1.05",
    entry_size=30,
    exit_size=30,
    fees=FREE,
    qty=Sizing(1),
    contract=None,
):
    c = contract or replace(C, expiry=s.day, strike_millis=strike)
    terms = replace(
        SPEC,
        contract=c,
        expiry_ns=session(c.expiry).closes,
        initial_quantity=0,
        initial_unit_price=D(0),
        fees=fees,
        latency_ns=10 * MS,
    )
    a, b = D(ask), D(bid)
    quotes = segment(
        q(
            200,
            start=s.opens,
            contract=c,
            bid_px=a - D("0.01"),
            ask_px=a,
            ask_size=D(entry_size),
        ),
        q(650, exit_size, start=s.opens, contract=c, bid_px=b, ask_px=b + D("0.01")),
        session=s,
    )
    leg = Option(terms, book(spans=(quotes,), contract=c), a, D("0.01"))
    return Entry(key, s.opens + 300 * MS, s.opens + 700 * MS, qty, leg)


def five():
    calendar = weekdays(5)
    days = tuple(
        Day(s.day, (base(s, i), option(s)) if i == 2 else (base(s, i),))
        for i, s in enumerate(calendar)
    )
    return Study("1" * 64, calendar, days, D(1000))


def report(study, remove=("extra",), length=3):
    return attribute(
        study,
        first=study.calendar[0].day,
        stop=study.calendar[-1].day + timedelta(days=1),
        months=1,
        sessions=length,
        remove=remove,
    )


class WindowAttributionTest(unittest.TestCase):
    def test_overlap_counts_and_deletion_keeps_other_leg(self):
        exp = report(five())
        self.assertEqual(exp.purpose, "post_hoc_only")
        original = exp.baseline
        (removed,) = exp.removals
        self.assertEqual((original.continuous.net, removed.continuous.net), (0, -5))
        self.assertNotEqual(
            original.continuous.run_sha256, removed.continuous.run_sha256
        )
        self.assertEqual(original.continuous.closes[-1].peak, D(1002))
        self.assertEqual(removed.continuous.maximum_drawdown, D(5))
        self.assertEqual(removed.continuous.closes[2].status, "settled")
        self.assertEqual(
            removed.continuous.settled, tuple(f"etf-{n}" for n in range(5))
        )
        self.assertEqual(len(removed.continuous.round_trip_days), 5)
        for out, pnl, wins, visits, uses in (
            (original, 2, 3, 3, 12),
            (removed, -3, 0, 0, 9),
        ):
            family = out.family("trading_sessions")
            self.assertTrue(family.shared_observations)
            self.assertEqual(list(family.date_counts.values()), [1, 2, 3, 2, 1])
            self.assertEqual(family.common_days, (START + timedelta(days=2),))
            self.assertEqual(family.distinct_dates, 5)
            self.assertEqual(family.entry_counts["extra"], visits)
            self.assertEqual(family.entry_counts["etf-2"], 3)
            self.assertEqual(family.settled_uses, uses)
            self.assertEqual(family.unresolved_uses, 0)
            self.assertEqual((family.profitable, family.evaluable), (wins, 3))
            self.assertEqual(len(family.distinct_settled), 6 if visits else 5)
            self.assertEqual([w.path.net for w in family.windows], [pnl] * 3)
            self.assertTrue(all(w.path.capital == 1000 for w in family.windows))
            self.assertEqual(out.family("quarter").evaluable, 0)
            self.assertEqual(out.family("rolling_months").windows, ())

    def test_cash_recursion_minimum_fee_and_stop(self):
        a, b = weekdays(2)
        reinvest = option(
            b,
            key="reinvest",
            qty=Sizing(99, D(1)),
            bid="1.10",
            fees=Cost(D("0.20"), D("1.00")),
        )
        study = Study(
            "5" * 64,
            (a, b),
            (Day(a.day, (option(a),)), Day(b.day, (reinvest,))),
            D(199),
        )
        with localcontext(prec=3):
            exp = report(study, length=1)
        before = exp.baseline.continuous
        after = exp.removals[0].continuous
        self.assertEqual([e.bought for e in before.trades], [1, 2])
        self.assertEqual([e.bought for e in after.trades], [1])
        self.assertEqual([e.fees for e in after.trades], [D(2)])
        self.assertEqual((before.net, after.net), (D(23), D(8)))
        self.assertNotEqual(after.net, D(23) - 5)
        self.assertEqual(before.closes[-1].cash, 222)
        self.assertEqual(after.closes[-1].cash, 207)
        self.assertEqual(
            [w.path.net for w in exp.baseline.family("trading_sessions").windows],
            [5, 8],
        )
        halted = report(replace(five(), stop_drawdown=D(4)))
        # Repricing the open option on the bid briefly costs one dollar.
        # The trigger is reached during the third day even though the round trip wins.
        self.assertEqual(
            halted.baseline.continuous.stopped_on, START + timedelta(days=2)
        )
        self.assertEqual(halted.baseline.continuous.maximum_drawdown, 4)
        self.assertEqual(halted.baseline.continuous.net, 2)
        self.assertEqual(
            halted.removals[0].continuous.stopped_on, START + timedelta(days=3)
        )
        self.assertEqual(halted.removals[0].continuous.closes[-1].status, "halted")
        self.assertEqual(halted.removals[0].continuous.net, -4)

    def test_independent_omissions_and_fees_when_entry_rejected(self):
        exp = report(five(), remove=("etf-2", "extra"))
        self.assertEqual([x.continuous.net for x in exp.removals], [1, -5])
        self.assertEqual([len(x.continuous.trades) for x in exp.removals], [5, 5])
        small = replace(five(), cash=D(99))
        out = run(small)
        self.assertEqual(out.net, D(0))
        self.assertEqual(out.settled, ())
        self.assertTrue(
            all(x.issue == "insufficient_cash" and x.fees == 0 for x in out.trades)
        )
        self.assertEqual(out.round_trip_days, ())

    def test_missing_session_partial_exit_and_unsupported_overlaps(self):
        study = five()
        for days in (
            study.days[:2] + study.days[3:],
            (*study.days[:2], Day(study.days[2].day, gap="archive"), *study.days[3:]),
        ):
            incomplete = report(replace(study, days=days), remove=())
            self.assertIsNone(incomplete.baseline.continuous.net)
            self.assertEqual(
                incomplete.baseline.continuous.closes[-1].status, "blocked"
            )
            self.assertEqual(
                incomplete.baseline.family("trading_sessions").evaluable, 0
            )
        s = study.calendar[2]
        partial = option(s, qty=Sizing(4), exit_size=2)
        pending = replace(study.days[2], entries=(base(s, 2), partial))
        exp = report(replace(study, days=(*study.days[:2], pending, *study.days[3:])))
        path = exp.baseline.continuous
        self.assertEqual(path.unresolved, ("extra",))
        self.assertEqual(path.closes[2].remaining, 2)
        self.assertIsNone(path.net)
        self.assertIsNone(path.maximum_drawdown)
        self.assertEqual(exp.baseline.family("trading_sessions").unresolved_uses, 3)
        self.assertEqual(exp.removals[0].family("trading_sessions").unresolved_uses, 0)
        self.assertEqual(exp.removals[0].family("trading_sessions").evaluable, 3)
        with self.assertRaises(ValueError):
            Day(s.day, (partial, partial))
        with self.assertRaises(ValueError):
            run(study, omit="typo")
        with self.assertRaises(ValueError):
            replace(study, days=(*study.days, study.days[0]))
        with self.assertRaises(ValueError):
            Day(s.day)

    def test_month_end_quarter_and_weekday_windows_differ(self):
        dates = (
            date(2024, 1, 2),
            date(2024, 1, 31),
            date(2024, 2, 28),
            date(2024, 2, 29),
            date(2024, 3, 28),
            date(2024, 4, 1),
            date(2024, 4, 15),
        )
        study = Study(
            "1" * 64,
            tuple(session(d) for d in dates),
            tuple(Day(d, no_trade="flat") for d in dates),
            D(1000),
        )
        assessment = attribute(
            study, first=date(2024, 1, 1), stop=date(2024, 4, 16), months=1, sessions=2
        ).baseline
        quarter = assessment.family("quarter")
        self.assertEqual(quarter.evaluable, 1)
        self.assertFalse(quarter.shared_observations)
        self.assertEqual(quarter.windows[0].stop, date(2024, 4, 1))
        self.assertTrue(quarter.windows[1].partial)
        month = assessment.family("rolling_months").windows[1]
        self.assertEqual(month.stop, date(2024, 2, 29))
        self.assertEqual([c.day for c in month.path.closes], list(dates[1:3]))
        self.assertEqual(assessment.family("trading_sessions").evaluable, 6)

    def test_96_sessions_are_not_36_independent_profits(self):
        slots = weekdays(96)
        days = tuple(
            Day(
                s.day, (base(s, i), option(s, bid="1.62")) if i == 40 else (base(s, i),)
            )
            for i, s in enumerate(slots)
        )
        exp = report(Study("a" * 64, slots, days, D(1000)), length=61)
        self.assertEqual(exp.baseline.continuous.net, -34)
        family = exp.baseline.family("trading_sessions")
        self.assertEqual((family.profitable, len(family.common_days)), (36, 26))
        self.assertEqual(family.entry_counts["extra"], 36)
        self.assertEqual(exp.removals[0].family("trading_sessions").profitable, 0)
