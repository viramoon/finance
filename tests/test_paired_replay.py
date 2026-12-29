"""Artificial market inputs and sessions only. All amounts are exact dollars."""

from dataclasses import replace
from decimal import Decimal as D, localcontext
import unittest

from fertile_finance.core.object_ref import ObjectRef
from fertile_finance.domain.attribution_ledger import Day, Option, Sizing, Study
from fertile_finance.domain.option_replay import Cost
from fertile_finance.domain.paired_replay import (
    Decision,
    Listing,
    Point,
    Source,
    Strategy,
    Tape,
    change_execution,
    change_input,
    simulate,
)
from fertile_finance.domain.replay_difference import compare
from test_window_attribution import MS, base, option, weekdays


def source(vendor="A", kind="dataset_options", *, clock="public"):
    ref = ObjectRef(
        kind,
        "synthetic/" + vendor.lower(),
        1,
        "sha256:" + ("1" if vendor == "A" else "2") * 64,
    )
    return Source(
        vendor.lower(),
        ref,
        clock,
        "quotation" if kind == "dataset_options" else "bar_close",
        "unadjusted",
        "usd_per_share",
    )


def point(s, field, value, instrument="SYN", *, vendor="A", clock="public"):
    ns = s.opens + 200 * MS
    return Point(
        source(
            vendor,
            "dataset_bars" if field == "close" else "dataset_options",
            clock=clock,
        ),
        field,
        instrument,
        D(value),
        ns,
        ns,
        ns,
    )


def tape(s, *, vendor="B", bid="1.08", **kwargs):
    leg = option(s, bid=bid, **kwargs).leg
    assert isinstance(leg, Option)
    return Tape(leg.terms, leg.quotes, source(vendor), source(vendor))


def choice(s, key="extra", size=Sizing(5), limit="ask", **kwargs):
    chain = []
    for strike in (100000, 101000):
        t = tape(
            s,
            vendor="A",
            strike=strike,
            bid="1.10" if strike == 100000 else "1.20",
            **kwargs,
        )
        c = t.terms.contract
        chain.append(
            Listing(
                c,
                True,
                s.opens,
                point(s, "spread", "0.01", c.contract_id),
                point(s, limit, "1.00", c.contract_id),
                t,
            )
        )
    return Decision(
        s,
        key,
        s.opens + 300 * MS,
        s.opens + 700 * MS,
        size,
        point(s, "close", "101"),
        point(s, "close", "100.49"),
        D(100),
        D("0.05"),
        D("0.01"),
        s.day,
        "C",
        tuple(chain),
    )


def strategy(*decisions, calendar=None, cash="1000", etf=False):
    sessions = calendar or tuple(d.session for d in decisions)
    days = tuple(
        Day(s.day, (base(s, i),)) if etf else Day(s.day, no_trade="no_etf")
        for i, s in enumerate(sessions)
    )
    return Strategy(
        "a" * 64,
        Study("b" * 64, sessions, days, D(cash)),
        decisions,
        source("A", "dataset_bars") if etf else None,
    )


S, T, U = weekdays(3)


class PairedReplayTest(unittest.TestCase):
    def test_signal_rejects_supplier_adjustment_even_with_as_traded_selection(self):
        d = choice(S)
        for basis in ("split_adjusted", "total_return", "unknown"):
            point = replace(d.signal, source=replace(d.signal.source, adjustment=basis))
            with (
                self.subTest(basis=basis),
                self.assertRaisesRegex(ValueError, "signal"),
            ):
                replace(d, signal=point)
        for basis in (
            "unadjusted",
            "point_in_time_split",
            "point_in_time_total_return",
        ):
            point = replace(d.signal, source=replace(d.signal.source, adjustment=basis))
            valid = replace(d, signal=point)
            self.assertEqual(valid.selection, d.selection)
            self.assertEqual(valid.signal.source.adjustment, basis)

    def test_strike_switch_and_locked_plan_are_distinct(self):
        d = choice(S)
        a = simulate(strategy(d, etf=True))
        b = change_input(
            a, "selection", {"extra": point(S, "close", "100.51", vendor="B")}
        )
        diff = compare(a, b)
        assert diff.first and diff.breakdown
        self.assertEqual(diff.first.stage, "selection")
        self.assertTrue(str(diff.first.left).endswith(":100000:C"))
        self.assertTrue(str(diff.first.right).endswith(":101000:C"))
        self.assertEqual(diff.breakdown.incomparable, D(50))
        self.assertEqual(diff.breakdown.equity, D(0))
        self.assertEqual(diff.breakdown.quantity, D(0))
        self.assertEqual((a.path.net, b.path.net), (49, 99))
        self.assertNotEqual(a.identity, b.identity)
        self.assertEqual(
            simulate(strategy(replace(d, chain=d.chain[::-1]), etf=True)).identity,
            a.identity,
        )
        with self.assertRaises(ValueError):
            change_execution(a, {"extra": tape(S, strike=101000)})
        with self.assertRaises(ValueError):
            change_execution(b, {"extra": tape(S, strike=101000)})
        c = change_execution(a, {"extra": tape(S)})
        self.assertEqual(a.choices, c.choices)
        self.assertEqual(c.path.trades[1].entry_px, D("1"))
        self.assertEqual(c.path.trades[1].requested, 5)
        self.assertEqual(c.mode, "locked_plan")
        with self.assertRaises(ValueError):
            compare(b, c)

    def test_symmetric_net_decomposition_on_partial_entry(self):
        a = simulate(strategy(choice(S)))
        b = change_execution(a, {"extra": tape(S, entry_size=2)})
        self.assertEqual((a.path.net, b.path.net), (50, 16))
        for left, right, sign in ((a, b, 1), (b, a, -1)):
            diff = compare(left, right)
            x = diff.breakdown
            assert x is not None and diff.first is not None
            self.assertEqual((diff.first.stage, diff.first.day), ("arrival", S.day))
            self.assertIn("fill", [c.stage for c in diff.changes])
            self.assertEqual(
                (x.quantity, x.unit, x.total), (-27 * sign, -7 * sign, -34 * sign)
            )
            self.assertEqual(x.items[0].bucket, "matched")
            self.assertEqual(diff.common, (S.day,))
            self.assertEqual(diff.known_days, (S.day,))
            self.assertFalse(diff.uncertain)

    def test_minimum_fees_rounding_and_context_independence(self):
        costs = Cost(D("0.10"), D(1))
        a = simulate(strategy(choice(S, fees=costs)))
        b = change_execution(a, {"extra": tape(S, fees=costs, entry_size=3)})
        self.assertEqual((a.path.net, b.path.net), (48, 22))
        with localcontext() as context:
            context.prec = 3
            x, y = compare(a, b).breakdown, compare(b, a).breakdown
        assert x and y
        self.assertEqual((x.quantity, x.unit, x.total), (-y.quantity, -y.unit, D(-26)))
        self.assertEqual(x.quantity + x.unit, D(-26))
        self.assertEqual(x.items[0].quantity, D("-16.93333333"))

    def test_single_signal_or_screen_replacement_and_one_sided_pnl(self):
        d = choice(S)
        a = simulate(strategy(d, etf=True))
        key = "extra/" + d.chain[0].contract.contract_id
        for role, changes, stage in (
            ("signal", {"extra": point(S, "close", "99.4", vendor="B")}, "decision"),
            (
                "screen",
                {key: replace(d.chain[0].screen, source=source("B"), value=D("0.06"))},
                "screen",
            ),
        ):
            b = change_input(a, role, changes)
            diff = compare(a, b)
            reverse = compare(b, a)
            assert diff.first and diff.breakdown and reverse.breakdown
            self.assertEqual(diff.first.stage, stage)
            self.assertEqual(b.path.net, -1)
            self.assertEqual(
                (diff.breakdown.left_only, reverse.breakdown.right_only), (-50, 50)
            )
            self.assertEqual(diff.breakdown.total, -50)
            self.assertFalse(b.choices[0].eligible)

    def test_midpoint_is_reference_and_arrival_is_separate(self):
        d = choice(S, limit="mid")
        a = simulate(strategy(d))
        key = "extra/" + d.chain[0].contract.contract_id
        ref = replace(d.chain[0].limit, source=source("B"), value=D("0.99"))
        b = change_input(a, "limit", {key: ref})
        diff = compare(a, b)
        assert diff.first and diff.breakdown
        self.assertEqual(diff.first.stage, "limit")
        self.assertEqual(b.path.trades[0].issue, "limit")
        self.assertEqual(b.path.trades[0].bought, 0)
        self.assertEqual(diff.breakdown.left_only, -50)
        alternative = tape(S, bid="1.10")
        later = replace(
            alternative, terms=replace(alternative.terms, latency_ns=20 * MS)
        )
        shift = compare(a, change_execution(a, {"extra": later}))
        assert shift.first and shift.breakdown
        self.assertEqual(shift.first.stage, "arrival")
        self.assertEqual(shift.breakdown.total, 0)

    def test_unknown_exit_does_not_have_zero_net_or_a_complete_comparison(self):
        a = simulate(strategy(choice(S, "one"), choice(T, "two"), choice(U, "three")))
        b = change_execution(a, {"two": tape(T, exit_size=2)})
        diff = compare(a, b)
        self.assertIsNone(diff.breakdown)
        self.assertEqual(diff.common, (S.day, T.day))
        self.assertEqual(diff.known_days, (S.day,))
        self.assertEqual([x.status for x in diff.uncertain], ["unresolved", "blocked"])
        self.assertEqual([c.key for c in diff.settled_pairs], ["one"])
        self.assertEqual(b.path.trades[-1].remaining, 3)
        self.assertIsNone(b.path.net)
        self.assertEqual(diff.uncertain[0].reason, "partial")

    def test_cash_paths_resize_future_orders_only_when_requested(self):
        size = Sizing(10, D(1))
        a = simulate(
            strategy(choice(S, "one", size), choice(T, "two", size), cash="199")
        )
        change = {"one": tape(S, bid="0.99")}
        b = change_execution(a, change)
        c = change_execution(a, change, lock_quantities=False)
        self.assertEqual([x.path.trades[1].requested for x in (a, b, c)], [2, 2, 1])
        self.assertEqual(b.path.trades[1].issue, "insufficient_cash")
        self.assertEqual((a.path.net, b.path.net, c.path.net), (30, -1, 9))
        x, y = compare(a, b).breakdown, compare(a, c).breakdown
        assert x and y
        self.assertEqual(
            (x.left_only, x.total, y.quantity, y.unit, y.total),
            (-20, -31, -10, -11, -21),
        )
        self.assertNotEqual(b.identity, c.identity)

    def test_missing_and_late_differ_from_no_trade(self):
        d = choice(S)
        a = simulate(strategy(d, calendar=(S, T)))
        later = replace(d.selection, public_ns=d.entry_ns + 1)
        b = change_input(a, "selection", {d.key: later})
        diff = compare(a, b)
        self.assertEqual(diff.missing_right, (S.day,))
        self.assertFalse(diff.common)
        self.assertIsNone(diff.breakdown)
        self.assertEqual(diff.uncertain[0].reason, "unavailable_selection")
        self.assertIsNone(diff.first)
        single = replace(d, chain=d.chain[:1])
        c = simulate(strategy(single))
        x = change_input(c, "selection", {d.key: point(S, "close", "100.51")})
        self.assertEqual(compare(c, x).uncertain[0].reason, "missing_listing")
        base_spec = strategy(d, calendar=(S, T))
        a = simulate(
            replace(
                base_spec, base=replace(base_spec.base, days=base_spec.base.days[:1])
            )
        )
        diff = compare(a, change_execution(a, {d.key: tape(S, bid="1.10")}))
        self.assertEqual(diff.missing_left, diff.missing_right)
        self.assertEqual(diff.missing_left, (T.day,))
        self.assertEqual(diff.known_days, (S.day,))
        self.assertIsNone(diff.breakdown)

    def test_reject_mixed_time_units_adjustments_and_unbound_replacements(self):
        d = choice(S)
        a = simulate(strategy(d))
        with self.assertRaises(ValueError):
            replace(d.selection, source=replace(d.selection.source, unit="contracts"))
        for ref in (
            replace(
                d.selection,
                source=replace(d.selection.source, adjustment="total_return"),
            ),
            replace(d.selection, event_ns=d.selection.event_ns - 1),
            replace(d.selection, source=replace(d.selection.source, clock="recorded")),
            replace(d.selection, instrument="OTHER"),
        ):
            with self.assertRaises(ValueError):
                change_input(a, "selection", {d.key: ref})
        for role, changes in (
            ("all", {d.key: d.signal}),
            ("signal", {}),
            ("signal", {"other": d.signal}),
        ):
            with self.assertRaises(ValueError):
                change_input(a, role, changes)
        with self.assertRaises(ValueError):
            replace(d.chain[0].tape, valuation=source("B"))
        with self.assertRaises(ValueError):
            replace(a.strategy, decisions=(d, d))

    def test_calendar_and_multiple_missing_days_are_not_compressed_by_a_prior_gap(self):
        d = choice(T)
        spec = strategy(d, calendar=(S, T, U))
        a = simulate(replace(spec, base=replace(spec.base, days=(spec.base.days[1],))))
        diff = compare(a, change_input(a, "signal", {d.key: d.signal}))
        self.assertEqual(diff.calendar, (S.day, T.day, U.day))
        self.assertEqual(diff.missing_left, (S.day, U.day))
        self.assertEqual(diff.missing_right, diff.missing_left)
        self.assertEqual(diff.blocked_days, (T.day, U.day))
        self.assertFalse(diff.common)
        self.assertIsNone(diff.breakdown)

    def test_unlocking_exit_does_not_imply_zero_size_for_later_same_day_order(self):
        first = choice(S, "one", exit_size=2)
        second = replace(
            choice(S, "two"),
            selection=point(S, "close", "100.51"),
            entry_ns=S.opens + 750 * MS,
            exit_ns=S.opens + 890 * MS,
        )
        a = simulate(strategy(first, second, calendar=(S,)))
        self.assertEqual(a.path.blocked_on, S.day)
        locked = change_execution(a, {"one": tape(S)})
        self.assertEqual(locked.choices[1].reason, "no_original_quantity")
        self.assertEqual(locked.path.blocked_on, S.day)
        self.assertEqual(locked.path.closes[0].reason, "unknown_original_plan")
        self.assertEqual(locked.path.settled, ("one",))
        self.assertIsNone(locked.path.net)
        self.assertIsNone(compare(a, locked).breakdown)
        unlocked = change_execution(a, {"one": tape(S)}, lock_quantities=False)
        self.assertEqual([t.requested for t in unlocked.path.trades], [5, 5])

    def test_unlocking_an_exit_cannot_create_orders_beyond_the_known_plan(self):
        a = simulate(strategy(choice(S, "one", exit_size=2), choice(T, "two")))
        b = change_execution(a, {"one": tape(S)})
        self.assertEqual(b.path.closes[-1].reason, "unknown_original_plan")
        self.assertIsNone(b.path.net)
        self.assertIsNone(compare(a, b).breakdown)
        c = change_execution(a, {"one": tape(S)}, lock_quantities=False)
        self.assertEqual(c.path.net, 90)
        self.assertIsNone(compare(a, c).breakdown)

    def test_etf_sizes_are_preserved_or_resized_and_accounted_for_separately(self):
        d = choice(S, "one", size=Sizing(10, D(1)))
        spec = strategy(d, calendar=(S, T), etf=True, cash="199")
        day_two = Day(T.day, (replace(base(T, 1), sizing=Sizing(10, D(1))),))
        spec = replace(spec, base=replace(spec.base, days=(spec.base.days[0], day_two)))
        a = simulate(spec)
        b = change_execution(a, {"one": tape(S, bid="0.99")})
        c = change_execution(a, {"one": tape(S, bid="0.99")}, lock_quantities=False)
        self.assertEqual([x.path.trades[-1].requested for x in (a, b, c)], [2, 2, 1])
        x, y = compare(a, b).breakdown, compare(a, c).breakdown
        assert x and y
        self.assertEqual((x.equity, y.equity), (2, 1))
        self.assertEqual((x.total, y.total), (-9, -10))

    def test_locked_zero_size_does_not_create_an_earlier_difference(self):
        first = choice(S, "one", Sizing(10, D("0.01")))
        second = choice(T, "two", Sizing(10, D(1)))
        a = simulate(strategy(first, second, cash="299"))
        self.assertEqual(a.path.trades[0].requested, 0)
        self.assertEqual(a.path.trades[0].issue, "insufficient_budget")

        same = change_execution(a, {"one": first.chain[0].tape})
        self.assertEqual(compare(a, same).changes, ())
        self.assertEqual(a.path.closes, same.path.closes)
        self.assertEqual(a.path.trades, same.path.trades)
        b = change_execution(a, {"two": tape(T, bid="1.09")})
        for result in (compare(a, b), compare(b, a)):
            assert result.first is not None
            self.assertEqual((result.first.day, result.first.key), (T.day, "two"))
            self.assertEqual(result.known_days, (S.day, T.day))

    def test_locked_zero_etf_and_option_stay_zero_after_the_account_improves(self):
        size = Sizing(10, D("0.8"))
        spec = strategy(
            choice(S, "one", size=Sizing(1)),
            choice(T, "two", size=size),
            etf=True,
            cash="104",
        )
        day_two = Day(T.day, (replace(base(T, 1), sizing=size),))
        spec = replace(spec, base=replace(spec.base, days=(spec.base.days[0], day_two)))
        a = simulate(spec)
        change = {"one": tape(S, bid="1.30")}
        b = change_execution(a, change)
        c = change_execution(a, change, lock_quantities=False)
        for v in (a, b):
            self.assertEqual(
                [
                    (x.key, x.requested, x.issue)
                    for x in v.path.trades
                    if x.day == T.day
                ],
                [
                    ("etf-1", 0, "insufficient_budget"),
                    ("two", 0, "insufficient_budget"),
                ],
            )
            self.assertEqual(v.path.closes[-1].status, "rejected")
            self.assertFalse(
                any(x.arrivals or x.fees for x in v.path.trades if x.day == T.day)
            )
        self.assertEqual([x.requested for x in c.path.trades if x.day == T.day], [1, 1])
        self.assertEqual((a.path.net, b.path.net, c.path.net), (9, 29, 38))
        locked, resized = compare(a, b).breakdown, compare(a, c).breakdown
        assert locked is not None and resized is not None
        self.assertEqual((locked.total, locked.equity, locked.right_only), (20, 0, 0))
        self.assertEqual(
            (resized.total, resized.equity, resized.right_only), (29, -1, 10)
        )
