"""Book-granularity preflight, MBO to MBP-5 reconstruction and dual-source comparison.

All inputs are synthetic. Sizes and prices are Decimals; no float enters.
"""

from decimal import Decimal as D
import unittest

from fertile_finance.core.book_granularity import Capability, Requirement
from fertile_finance.domain.granularity_preflight import (
    Node,
    Segment,
    check,
    collect,
    preflight,
)
from fertile_finance.domain.order_book_reconstruction import (
    BookInputError,
    LevelUpdate,
    Observation,
    OrderEvent,
    imbalance,
    mbo_to_mbp,
    replay_mbo,
    replay_mbp,
    validate_levels,
)
from fertile_finance.domain.signal_consistency import Policy, Source, as_of, compare

FIVE = Requirement(book="mbp", levels=5, cadence="event", venue="XNAS")
CANCELS = Requirement(
    book="mbo", cadence="event", venue="XNAS", order_ids=True, cancels=True
)
DAY = (0, 1_000)


def capability(book, levels=0, **overrides):
    values = {
        "source": "synthetic-a",
        "product": f"synthetic-{book}",
        "version": "v1",
        "book": book,
        "levels": levels,
        "venue": "XNAS",
        "order_ids": book == "mbo",
        "cancels": book == "mbo",
        "usages": frozenset({"display", "non_display"}),
        "coverage": (DAY,),
    }
    values.update(overrides)
    return Capability(**values)


def book(bids, asks, best_bid=D(100), best_ask=D(101)):
    bid_rows = tuple((best_bid - index, D(size)) for index, size in enumerate(bids))
    ask_rows = tuple((best_ask + index, D(size)) for index, size in enumerate(asks))
    return bid_rows, ask_rows


def update(sequence, visible, bids, asks, levels=5, kind="event"):
    bid_rows, ask_rows = book(bids, asks)
    return LevelUpdate(sequence, visible, visible, bid_rows, ask_rows, levels, kind)


def order(sequence, action, side=None, order_id=None, price=None, size=None):
    return OrderEvent(
        sequence,
        sequence * 10,
        sequence * 10 + 1,
        action,
        side,
        order_id,
        None if price is None else D(price),
        None if size is None else D(size),
    )


def mbo_session():
    """Six prices per side, two orders at some prices, then cancels and modifies."""
    events = [order(1, "clear")]
    sequence = 1
    order_id = 0
    for side, start, step in (("bid", 100, -1), ("ask", 101, 1)):
        for level in range(6):
            for size in ("10", "5") if level % 2 == 0 else ("7",):
                sequence += 1
                order_id += 1
                events.append(
                    order(sequence, "add", side, order_id, start + step * level, size)
                )
    changes = [
        # The second order at the best bid leaves.
        ("cancel", "bid", 2, None, "5"),
        # Price 102 empties; the sixth ask price enters the top five.
        ("modify", "ask", 12, "101", "9"),
        # A partial cancel keeps the price alive.
        ("cancel", "bid", 1, None, "4"),
        # A new sixth bid price stays outside the top five.
        ("add", "bid", 99, "95", "30"),
        # The re-priced order leaves the best ask.
        ("cancel", "ask", 12, None, "9"),
        # Reported only; the book changes by cancels.
        ("trade", None, None, None, None),
    ]
    for action, side, oid, price, size in changes:
        sequence += 1
        events.append(order(sequence, action, side, oid, price, size))
    return events


def halves(instrument):
    """The first and second half of the synthetic day as separate segments."""
    middle = DAY[1] // 2
    return [Segment(instrument, DAY[0], middle), Segment(instrument, middle, DAY[1])]


def observations(values, start=1, visible=10, step=10):
    return [
        Observation(
            start + index, visible + step * index, visible + step * index, value
        )
        for index, value in enumerate(values)
    ]


def source(name, **overrides):
    values = {
        "name": name,
        "version": "v1",
        "start_ns": 0,
        "end_ns": 1_000,
        "session": "regular",
        "unit": "shares",
        "basis": "raw",
        "volume_scope": "venue",
    }
    values.update(overrides)
    return Source(**values)


def codes(entry):
    return [finding["code"] for finding in entry["findings"]]


class Reconstruction(unittest.TestCase):
    def test_full_mbo_and_event_mbp5_give_the_same_imbalance(self):
        events = mbo_session()
        direct = replay_mbo(events)
        rebuilt = replay_mbp(mbo_to_mbp(events))
        by_sequence = {item.sequence: item.value for item in direct}
        self.assertEqual(len(rebuilt), len(direct))
        for item in rebuilt:
            self.assertEqual(item.value, by_sequence[item.sequence], item.sequence)
        self.assertGreaterEqual(sum(item.value is not None for item in rebuilt), 8)
        last = mbo_to_mbp(events)[-1]
        self.assertEqual(
            [price for price, _ in last.asks], [D(101), D(103), D(104), D(105), D(106)]
        )
        self.assertEqual(last.bids[0], (D(100), D(6)))
        self.assertEqual(last.asks[0], (D(101), D(15)))

    def test_imbalance_is_exact_and_half_even_at_twelve_places(self):
        self.assertEqual(imbalance(*book([30] * 5, [20] * 5)), D("0.2"))
        self.assertEqual(imbalance(*book([10] * 5, [20] * 5)), D("-0.333333333333"))
        self.assertIsNone(imbalance((), ()))

    def test_inputs_that_cannot_stand_in_for_five_levels_are_named(self):
        with self.assertRaises(BookInputError) as l1:
            replay_mbp([update(1, 10, [30], [20], levels=1)])
        self.assertEqual(l1.exception.code, "top_of_book_only")
        with self.assertRaises(BookInputError) as bar:
            replay_mbp(
                [
                    {
                        "open": D(1),
                        "high": D(2),
                        "low": D(1),
                        "close": D(2),
                        "volume": D(9),
                    }
                ]
            )
        self.assertEqual(bar.exception.code, "not_book_event")
        with self.assertRaises(BookInputError) as snapshot:
            replay_mbp([update(1, 10, [30] * 5, [20] * 5, kind="snapshot")])
        self.assertEqual(snapshot.exception.code, "snapshot_not_event")
        thin = book([30] * 4, [20] * 5)
        with self.assertRaises(BookInputError) as short:
            validate_levels(*thin)
        self.assertEqual(short.exception.code, "insufficient_levels")
        self.assertIsNone(replay_mbp([update(1, 10, [30] * 4, [20] * 5)])[0].value)
        bids, asks = book([30] * 5, [20] * 5)
        repeated = (bids[0], (bids[0][0], D(5)), bids[1], bids[2], bids[3])
        with self.assertRaises(BookInputError) as duplicate:
            validate_levels(repeated, asks)
        self.assertEqual(duplicate.exception.code, "duplicate_price")
        record = LevelUpdate(1, 10, 10, repeated, asks, 5)
        self.assertIsNone(replay_mbp([record])[0].value)

    def test_order_level_inputs_need_identity(self):
        with self.assertRaises(BookInputError) as missing:
            OrderEvent(1, 10, 11, "cancel", "bid", None, None, D(1))
        self.assertEqual(missing.exception.code, "missing_order_id")

    def test_gap_invalidates_until_snapshot_and_warmup(self):
        events = mbo_session()[:8]
        resumed = [
            order(20, "add", "bid", 50, "100", "1"),  # after a gap: ignored
            order(21, "clear"),
            *(order(22 + i, "add", "bid", 60 + i, str(100 - i), "3") for i in range(5)),
            *(order(27 + i, "add", "ask", 70 + i, str(101 + i), "2") for i in range(5)),
        ]
        values = replay_mbo(events + resumed, warmup=10)
        by_sequence = {item.sequence: item.value for item in values}
        self.assertTrue(all(by_sequence[s] is None for s in range(20, 31)))
        self.assertEqual(by_sequence[31], D("0.2"))
        stream = [update(1, 10, [30] * 5, [20] * 5), update(3, 30, [30] * 5, [20] * 5)]
        stream.append(update(4, 40, [10] * 5, [20] * 5))
        gap = replay_mbp(stream, warmup=1)
        self.assertEqual(
            [item.value for item in gap], [None, None, D("-0.333333333333")]
        )


class Preflight(unittest.TestCase):
    def nodes(self, requirement=FIVE):
        return {
            "imbalance5": Node("imbalance5", "v1", requirement, ("book",)),
            "book": Node("book", "v1", Requirement(fields=frozenset({"size"}))),
        }

    def run_preflight(self, bindings, requirement=FIVE, segments=None, **kwargs):
        segments = segments or halves("SYN")
        return preflight(
            "imbalance5", self.nodes(requirement), {}, bindings, segments, **kwargs
        )

    def test_rejected_sources_name_the_reason(self):
        cases = {
            "insufficient_granularity": capability("l1"),
            "book_kind_mismatch": capability("mbo"),
            "insufficient_depth": capability("mbp", 4),
            "duplicate_price_rows": capability("mbp", 10, distinct_levels=False),
            "snapshot_not_event": capability("mbp", 5, cadence="snapshot"),
            "venue_mismatch": capability("mbp", 5, venue=None),
            "non_display_not_licensed": capability(
                "mbp", 5, usages=frozenset({"display"})
            ),
            "not_configured": capability("mbp", 5, configured=False),
        }
        bar_need = Requirement(book="bar")
        for code, source_capability in cases.items():
            need = bar_need if code == "book_kind_mismatch" else FIVE
            findings, _ = check(need, source_capability, "historical")
            self.assertIn(code, [item[0] for item in findings], code)
        findings, _ = check(FIVE, capability("bar"), "historical")
        self.assertEqual(findings[0][0], "insufficient_granularity")

    def test_cancel_factor_rejects_input_without_identity_or_cancels(self):
        findings, _ = check(CANCELS, capability("mbp", 10), "historical")
        found = [item[0] for item in findings]
        for code in (
            "insufficient_granularity",
            "missing_order_ids",
            "missing_cancel_events",
        ):
            self.assertIn(code, found)
        findings, _ = check(CANCELS, capability("mbo", cancels=False), "historical")
        self.assertEqual([item[0] for item in findings], ["missing_cancel_events"])
        self.assertEqual(check(CANCELS, capability("mbo"), "historical")[0], [])

    def test_historical_mbo_with_live_l1_passes_only_historically(self):
        report, _ = self.run_preflight(
            {
                ("signal", "historical"): capability("mbo", fields=frozenset({"size"})),
                ("signal", "live"): capability("l1", fields=frozenset({"size"})),
            }
        )
        signal = report["purposes"]["signal"]
        self.assertTrue(report["historical_backtestable"])
        self.assertFalse(report["live_applicable"])
        self.assertFalse(report["blocked"])
        self.assertIn("mbo -> mbp-5", signal["historical"]["steps"][0])
        self.assertEqual(codes(signal["live"]), ["insufficient_granularity"])
        reverse, _ = self.run_preflight(
            {
                ("signal", "historical"): capability("l1", fields=frozenset({"size"})),
                ("signal", "live"): capability("mbp", 5, fields=frozenset({"size"})),
            }
        )
        self.assertFalse(reverse["historical_backtestable"])
        self.assertTrue(reverse["live_applicable"])
        self.assertTrue(reverse["blocked"])
        self.assertEqual(
            codes(reverse["purposes"]["signal"]["historical"]),
            ["insufficient_granularity"],
        )

    def test_signal_cannot_borrow_depth_from_the_fill_source(self):
        fill_need = Requirement(book="mbp", levels=10, cadence="event", venue="XNAS")
        deep = capability(
            "mbp", 10, source="synthetic-fill", fields=frozenset({"size"})
        )
        report, _ = preflight(
            "imbalance5",
            self.nodes(),
            {"fill": fill_need},
            {
                ("signal", "historical"): capability("l1", fields=frozenset({"size"})),
                ("fill", "historical"): deep,
            },
            halves("SYN")[:1],
        )
        purposes = report["purposes"]
        self.assertTrue(purposes["fill"]["historical"]["passed"])
        self.assertEqual(
            codes(purposes["signal"]["historical"]), ["insufficient_granularity"]
        )
        self.assertEqual(purposes["signal"]["historical"]["source"], "synthetic-a")
        self.assertEqual(codes(purposes["signal"]["live"]), ["unbound"])
        self.assertFalse(report["historical_backtestable"])

    def test_basis_volume_scope_and_latency_are_checked(self):
        need = Requirement(
            book="bar", basis="split_adjusted", volume_scope="consolidated"
        )
        raw = capability("bar", basis="raw", volume_scope="unknown")
        found = [item[0] for item in check(need, raw, "historical")[0]]
        self.assertEqual(found, ["basis_conflict", "volume_scope_unknown"])
        unknown = [item[0] for item in check(need, capability("bar"), "historical")[0]]
        self.assertEqual(unknown, ["basis_unknown", "volume_scope_unknown"])
        fast = Requirement(book="mbp", levels=5, cadence="event", max_latency_ns=1_000)
        self.assertEqual(check(fast, capability("mbp", 5), "historical")[0], [])
        live = [item[0] for item in check(fast, capability("mbp", 5), "live")[0]]
        self.assertEqual(live, ["latency_unknown"])
        slow = capability("mbp", 5, latency_ns=5_000)
        self.assertEqual(check(fast, slow, "live")[0][0][0], "latency_exceeded")

    def test_exclusion_keeps_the_denominator_and_strict_blocks(self):
        partial = capability("mbp", 5, fields=frozenset({"size"}), coverage=((0, 500),))
        segments = [
            *halves("SYN"),
            *halves("ALT")[:1],
        ]
        rejected, _ = self.run_preflight(
            {("signal", "historical"): partial}, segments=segments
        )
        side = rejected["purposes"]["signal"]["historical"]
        self.assertFalse(side["passed"])
        self.assertTrue(rejected["blocked"])
        self.assertEqual(side["gaps"][0]["code"], "no_coverage")
        excluding = Requirement(
            book="mbp", levels=5, cadence="event", venue="XNAS", missing="exclude"
        )
        allowed, _ = self.run_preflight(
            {("signal", "historical"): partial},
            requirement=excluding,
            segments=segments,
        )
        side = allowed["purposes"]["signal"]["historical"]
        self.assertTrue(side["passed"])
        self.assertEqual((side["denominator"], side["usable"]), (3, 2))
        self.assertEqual(
            [row["status"] for row in side["segments"]].count("excluded"), 1
        )
        advisory, _ = self.run_preflight(
            {("signal", "historical"): partial}, segments=segments, strict=False
        )
        self.assertFalse(advisory["historical_backtestable"])
        self.assertFalse(advisory["blocked"])

    def test_dag_rollup_conflicts_cycles_and_proxies(self):
        nodes = {
            "top": Node("top", "v1", Requirement(book="l1"), ("depth", "bars")),
            "depth": Node("depth", "v1", FIVE, ("bars",)),
            "bars": Node(
                "bars", "v1", Requirement(book="bar", fields=frozenset({"close"}))
            ),
        }
        merged = collect("top", nodes)
        self.assertEqual(
            (merged.label(), merged.cadence, merged.venue), ("mbp-5", "event", "XNAS")
        )
        self.assertEqual(merged.fields, frozenset({"close"}))
        with self.assertRaises(ValueError):
            FIVE.merge(Requirement(book="l1", venue="ARCX"))
        cyclic = {**nodes, "bars": Node("bars", "v1", None, ("top",))}
        with self.assertRaisesRegex(ValueError, "cycle"):
            collect("top", cyclic)
        proxy = {
            **nodes,
            "proxy": Node("proxy", "v1", Requirement(book="l1"), (), "depth"),
        }
        with self.assertRaisesRegex(ValueError, "own version"):
            collect("proxy", proxy)
        proxy["proxy"] = Node(
            "proxy", "v1-l1-proxy", Requirement(book="l1"), (), "depth"
        )
        self.assertEqual(collect("proxy", proxy).label(), "l1")

    def test_repeated_runs_are_identical(self):
        bindings = {
            ("signal", "historical"): capability("mbo", fields=frozenset({"size"})),
            ("signal", "live"): capability("l1", fields=frozenset({"size"})),
        }
        segments = list(reversed(halves("SYN")))
        first = self.run_preflight(bindings, segments=segments)
        second = self.run_preflight(bindings, segments=list(reversed(segments)))
        self.assertEqual(first, second)
        self.assertRegex(first[1], "^[0-9a-f]{64}$")


class DualSource(unittest.TestCase):
    POLICY = Policy(min_common=2, tolerance=D("0.05"))

    def streams(self):
        """Bids 150 vs asks 100, then bids fall to 50; A sees it before 100 ns, B after."""
        start = update(1, 10, [30] * 5, [20] * 5)
        a = replay_mbp([start, update(2, 99, [10] * 5, [20] * 5)])
        b = replay_mbp([start, update(2, 101, [10] * 5, [20] * 5)])
        return a, b

    def test_late_arrival_flips_the_signal_and_is_reported_first(self):
        a, b = self.streams()
        self.assertEqual([item.value for item in a], [D("0.2"), D("-0.333333333333")])
        report, _ = compare(source("A"), a, source("B"), b, [50, 100, 150], self.POLICY)
        rows = {row["decision_ns"]: row for row in report["rows"]}
        self.assertEqual((rows[100]["a_signal"], rows[100]["b_signal"]), (-1, 1))
        self.assertEqual(report["first_divergence"]["decision_ns"], 100)
        self.assertEqual(report["counts"]["flips"], 1)
        self.assertEqual(report["counts"]["agree"], 2)
        self.assertEqual(report["status"], "diverged")
        self.assertEqual(report["max_deviation"], "0.533333333333")
        alone, _ = compare(source("A"), a, source("B"), b, [100], Policy(1, D("0.05")))
        self.assertEqual(alone["rows"][0], rows[100])

    def test_late_correction_does_not_rewrite_an_earlier_decision(self):
        original = Observation(sequence=5, ts_event=80, visible_ns=90, value=D("0.2"))
        corrected = Observation(
            sequence=5, ts_event=80, visible_ns=200, value=D("-0.1")
        )
        self.assertEqual(as_of([original, corrected], 100), original)
        self.assertEqual(as_of([original, corrected], 250), corrected)
        self.assertIsNone(as_of([original], 89))

    def test_missing_samples_are_counted_per_side_and_never_as_agreement(self):
        a = observations([D("0.1"), None, D("0.2"), None, D("0.3")])
        b = observations([D("0.1"), D("0.2"), None, None, D("0.3")])
        report, _ = compare(
            source("A"), a, source("B"), b, [10, 20, 30, 40, 50], self.POLICY
        )
        counts = report["counts"]
        self.assertEqual(
            (
                counts["common"],
                counts["agree"],
                counts["missing_a"],
                counts["missing_b"],
            ),
            (2, 2, 1, 1),
        )
        self.assertEqual(counts["both_missing"], 1)
        self.assertEqual(report["status"], "verified")
        strict, _ = compare(
            source("A"), a, source("B"), b, [10, 20, 30, 40, 50], Policy(3, D(0))
        )
        self.assertEqual(
            (strict["status"], strict["reasons"]),
            ("unverified", ["insufficient_common_sample"]),
        )
        both_gone, _ = compare(
            source("A"),
            observations([None] * 3),
            source("B"),
            observations([None] * 3),
            [10, 20, 30],
            self.POLICY,
        )
        self.assertEqual(both_gone["counts"]["both_missing"], 3)
        self.assertEqual(both_gone["counts"]["agree"], 0)
        self.assertEqual(both_gone["status"], "unverified")

    def test_gap_on_one_side_is_missing_on_that_side(self):
        rows = [update(1, 10, [30] * 5, [20] * 5), update(2, 20, [30] * 5, [20] * 5)]
        gapped = replay_mbp([*rows, update(4, 40, [30] * 5, [20] * 5)], warmup=1)
        clean = replay_mbp([*rows, update(3, 40, [30] * 5, [20] * 5)], warmup=1)
        self.assertEqual([item.value for item in gapped], [None, D("0.2"), None])
        report, _ = compare(
            source("A"), gapped, source("B"), clean, [25, 45], Policy(1, D(0))
        )
        self.assertEqual(
            (report["counts"]["missing_a"], report["counts"]["common"]), (1, 1)
        )

    def test_preconditions_and_overlap_are_checked_before_comparing(self):
        a, b = self.streams()
        split, _ = compare(
            source("A"), a, source("B", basis="split_adjusted"), b, [50], self.POLICY
        )
        self.assertEqual(
            (split["status"], split["reasons"]), ("unverified", ["basis_conflict"])
        )
        self.assertEqual(split["rows"], [])
        scope, _ = compare(
            source("A", volume_scope="unknown"), a, source("B"), b, [50], self.POLICY
        )
        self.assertEqual(scope["reasons"], ["volume_scope_unknown"])
        apart, _ = compare(
            source("A", end_ns=100),
            a,
            source("B", start_ns=100, end_ns=200),
            b,
            [50, 150],
            self.POLICY,
        )
        self.assertEqual(
            (apart["status"], apart["reasons"], apart["overlap"]),
            ("unverified", ["no_overlap"], None),
        )
        outside, _ = compare(
            source("A", end_ns=120), a, source("B"), b, [50, 100, 150], self.POLICY
        )
        self.assertEqual(outside["counts"]["outside_overlap"], 1)

    def test_repeated_comparison_is_identical(self):
        a, b = self.streams()
        first = compare(source("A"), a, source("B"), b, [150, 50, 100], self.POLICY)
        second = compare(
            source("A"), a, source("B"), b, [50, 100, 150, 100], self.POLICY
        )
        self.assertEqual(first, second)


if __name__ == "__main__":
    unittest.main()
