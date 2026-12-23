"""Synthetic tradable marks, with an independent rational return oracle."""

from dataclasses import replace
from decimal import Context, Decimal, Inexact, ROUND_HALF_EVEN, localcontext
from fractions import Fraction
from math import comb, gcd
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest import TestCase

from fertile_finance.core.study_evidence import sample_request
from fertile_finance.domain.event_returns import ReturnMean, UnresolvedMean
from fertile_finance.domain.event_windows import Pair, Window, observation
from fertile_finance.domain.macro_events import evaluate_surprise
from fertile_finance.runtime.research.event_inputs import (
    _synthetic_rows,
    synthetic_plan,
)
from fertile_finance.runtime.research.storage import Local


COST = "100.0000000000000001"
HIGH = "999999999999999999.9999999999999999"
LOW = "0.0000000000000001"
# Entry, exit on a rise, exit on a fall. Rows 1-3 differ from break-even
# by +1E-36, -1E-36 and zero in money, before dividing by the entry.
BOUNDARIES = (
    ("99.9999999999999999", "100.9999999999999999", "98.9999999999999999"),
    ("9900.0000000000000001", "9999.0000000000000002", "9801"),
    ("10000", "10100.0000000000000001", "9899.9999999999999999"),
    (
        "990000000000000099.9999999999999999",
        "999900000000000101.0098999999999999",
        "980100000000000098.9900999999999999",
    ),
    (
        "989999999999999900.0000000000000001",
        "999899999999999899.0099000000000001",
        "980099999999999900.9901000000000001",
    ),
)


MEAN_COST = "7.0000000000000001"
# A, B. The two *rounded* returns sum to zero in all three examples.
CANCELLATIONS = (
    (
        ("97.2434412272374133", "103.5706307716630117"),
        ("96.6796101291487950", "90.5244579704550274"),
    ),
    (
        ("101.0099621411426317", "106.2703844161924375"),
        ("102.8983077467636174", "97.6836013640194638"),
    ),
    (
        ("104.0000000000000000", "110.2399999998717277"),
        ("99.9927520751953125", "94.1331768037121970"),
    ),
)


def rounded(value: Fraction) -> Decimal:
    with localcontext(Context(prec=34, rounding=ROUND_HALF_EVEN)):
        return Decimal(value.numerator) / Decimal(value.denominator)


def expected(entry, exit_mark, direction, cost=COST):
    return (
        direction * (Fraction(exit_mark) / Fraction(entry) - 1) - Fraction(cost) / 10000
    )


class EventReturns(TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.dev = Local(Path(temp.name) / "dev")
        self.vault = Local(Path(temp.name) / "vault")

    def sample(self, template, category, direction=1):
        # On the first day, seed 1 gives a rise forecast, cut or positive
        # surprise. Seed 3 gives a fall forecast, hike or negative surprise.
        r = replace(
            sample_request(template, 4102444800),
            category=category,
            cost_bps=COST,
            seed=1 if direction == 1 else 3,
        )
        return synthetic_plan(r, self.dev, self.vault), next(_synthetic_rows(r))

    def check_pair(self, plan, row, actual, baseline):
        with localcontext(prec=2) as caller:
            caller.traps[Inexact] = True
            pair = observation(plan, row, int(row["through_ns"]))
        self.assertIsInstance(pair, Pair)
        assert isinstance(pair, Pair)
        self.assertEqual(pair.hit, actual > 0)
        self.assertEqual(pair.baseline, baseline > 0)
        self.assertEqual(pair.net, rounded(actual))

    def test_paired_directions_and_standalone_long_return(self):
        for template, category in (
            ("intraday-direction-v1", "intraday"),
            ("news-window-v1", "news"),
            ("decision-window-v1", "macro"),
            ("event-surprise-v1", "macro"),
            ("event-surprise-v1", "earnings"),
        ):
            for signal in (1, -1):
                p, row = self.sample(template, category, signal)
                x = row["observation"]
                if "marks" in x:
                    # A same-time tick and a tick just short of a full window
                    # must not replace the two selected marks for either side.
                    entry, end = x["marks"]
                    x["marks"] = [
                        {"ts_ns": row["decision_ns"], "price": "1"},
                        entry,
                        {"ts_ns": str(int(end["ts_ns"]) - 1), "price": "2"},
                        end,
                    ]
                for a, up, down in BOUNDARIES:
                    for b in (up, down):
                        if "marks" in x:
                            x["marks"][1]["price"] = a
                            x["marks"][-1]["price"] = b
                        else:
                            x.update(entry=a, exit=b)
                        for benchmark in (1, -1):
                            with self.subTest(
                                template=template,
                                category=category,
                                signal=signal,
                                benchmark=benchmark,
                                a=a,
                                b=b,
                            ):
                                row["benchmark"] = benchmark
                                self.check_pair(
                                    p,
                                    row,
                                    expected(a, b, signal),
                                    expected(a, b, benchmark),
                                )
                        if template == "event-surprise-v1":
                            report = evaluate_surprise(
                                x["events"],
                                x["marks"],
                                cutoff_ns=row["through_ns"],
                                visibility=p.scope.visibility,
                                latency_ns=p.scope.latency_ns,
                                window_ns=p.scope.window_ns,
                                cost_bps=COST,
                            )
                            self.assertEqual(report["entry_ns"], x["marks"][1]["ts_ns"])
                            self.assertEqual(report["exit_ns"], row["through_ns"])
                            self.assertRegex(
                                report["return_net"], r"^-?[0-9]+(?:\.[0-9]+)?$"
                            )
                            self.assertEqual(
                                Decimal(report["return_net"]),
                                rounded(expected(a, b, 1)),
                            )

    def test_one_tick_either_side_flat_and_full_input_range(self):
        p, row = self.sample("intraday-direction-v1", "intraday")
        for a, b, fee in (
            ("100", "100.0099999999999999", "1"),
            ("100", "100.01", "1"),
            ("100", "100.0100000000000001", "1"),
            # Exact halfway cases with even and odd last retained digits.
            ("34359738368", "51539607553", "0"),
            ("34359738368", "51539607555", "0"),
            (HIGH, HIGH, "0"),
            (HIGH, LOW, "999.9999999999999999"),
            (LOW, HIGH, "1000"),
            ("9999.9999999999999999", "10000", LOW),
        ):
            for side in (1, -1):
                row["observation"].update(entry=a, exit=b, prediction=side)
                row["benchmark"] = -side
                self.check_pair(
                    replace(p, cost_bps=fee),
                    row,
                    expected(a, b, side, fee),
                    expected(a, b, -side, fee),
                )

    def test_long_call_and_put_and_directional_underlying(self):
        p, row = self.sample("expiry-pricing-v1", "expiry")
        x = row["observation"]
        for right, sign in (("call", 1), ("put", -1)):
            spot_at_boundary, up, down = BOUNDARIES[0]
            for spot, strike, ask, settlement in (
                (
                    "1000",
                    "1000",
                    spot_at_boundary,
                    "1100.9999999999999999" if sign == 1 else "899.0000000000000001",
                ),
                (
                    "20000",
                    "20000",
                    "9900.0000000000000001",
                    "29999.0000000000000002" if sign == 1 else "10000.9999999999999998",
                ),
                (
                    "20000",
                    "20000",
                    "10000",
                    "30100.0000000000000001" if sign == 1 else "9899.9999999999999999",
                ),
                ("100", "100", HIGH, "100"),
                (spot_at_boundary, "100", "0.23", up if sign == 1 else down),
            ):
                x.update(
                    right=right,
                    spot=spot,
                    strike=strike,
                    ask=ask,
                    tick=LOW,
                    settlement=settlement,
                )
                payoff = max(0, sign * (Fraction(settlement) - Fraction(strike)))
                for benchmark in (1, -1):
                    with self.subTest(right=right, ask=ask, benchmark=benchmark):
                        row["benchmark"] = benchmark
                        self.check_pair(
                            p,
                            row,
                            expected(ask, payoff, 1),
                            expected(spot, settlement, benchmark),
                        )

    def test_mean_preserves_small_return_between_opposite_large_returns(self):
        large = rounded(expected(LOW, HIGH, 1, "0"))
        tiny = rounded(expected(BOUNDARIES[3][0], BOUNDARIES[3][1], 1))
        for values in ((large, tiny, large.copy_negate()), (large,) * 8):
            w = Window(2)
            for i, value in enumerate(values):
                w.add(i, i + 1, Pair(value > 0, False, "opening", value))
            mean = sum(map(Fraction, values), Fraction()) / len(values)
            self.assertEqual(Decimal(w.result()["mean_net_return"]), rounded(mean))

    def test_mean_uses_unrounded_trade_ratios_in_both_directions(self):
        p, row = self.sample("intraday-direction-v1", "intraday")
        p = replace(p, cost_bps=MEAN_COST)
        for (a, b), expected_sign in zip(CANCELLATIONS, (1, -1, 0), strict=True):
            for side in (1, -1):
                for prices in ((b, a, a, b), (a, b, b, a)):
                    w = Window(3)
                    raw = []
                    for i, (entry, exit_mark) in enumerate(prices):
                        if side == -1:
                            # Mirror the price move, retaining the same fee.
                            exit_mark = str(2 * Decimal(entry) - Decimal(exit_mark))
                        row["observation"].update(
                            entry=entry, exit=exit_mark, prediction=side
                        )
                        row["benchmark"] = -side
                        pair = observation(p, row, int(row["through_ns"]))
                        w.add(i, i + 1, pair)
                        raw.append(expected(entry, exit_mark, side, MEAN_COST))
                    self.assertEqual(sum(Fraction(rounded(r)) for r in raw), 0)
                    mean = sum(raw, Fraction()) / len(raw)
                    self.assertEqual((mean > 0) - (mean < 0), expected_sign)
                    stats = w.result()
                    self.assertEqual(Decimal(stats["mean_net_return"]), rounded(mean))
                    self.assertEqual(stats["hit_rate"], "0.5")
                    self.assertEqual(stats["baseline_rate"], "0.5")

    def test_fallback_resolves_nonzero_cancellation_and_exact_halfway(self):
        # Alternating binomial coefficients cancel the first five orders
        # of the expansion of 1/(a+i). All marks differ by one legal tick.
        p, row = self.sample("intraday-direction-v1", "intraday")
        p = replace(p, cost_bps="0")
        for side in (1, -1):
            w = Window(2)
            raw = []
            for i in range(6):
                entry = f"900000000000000000.{i:016d}"
                exit_mark = f"900000000000000000.{i + 1:016d}"
                signal = side * (-1) ** i
                row["observation"].update(
                    entry=entry, exit=exit_mark, prediction=signal
                )
                pair = observation(p, row, int(row["through_ns"]))
                for _ in range(comb(5, i)):
                    w.add(len(raw), len(raw) + 1, pair)
                    raw.append(expected(entry, exit_mark, signal, "0"))
            mean = sum(raw, Fraction()) / len(raw)
            self.assertTrue(0 < side * mean < Fraction(1, ReturnMean.SCALE))
            self.assertEqual(Decimal(w.result()["mean_net_return"]), rounded(mean))

            # The thirds straddle each midpoint in the fast enclosure.
            for offset in (1, 3):
                numerator = side * (2**34 + offset)
                aggregate = ReturnMean()
                for amount, entry in ((1, 3), (-1, 3), (3 * numerator, 2**35)):
                    aggregate.add(Decimal(amount), Decimal(entry))
                self.assertEqual(
                    aggregate.result(), rounded(Fraction(numerator, 2**35))
                )

    def test_residual_budget_fails_closed_only_for_ambiguous_rounding(self):
        aggregate = ReturnMean()
        self.assertIsNone(aggregate.result())
        for i in range(ReturnMean.MAX_DENOMINATORS + 1):
            for side in (-1, 1):
                aggregate.add(Decimal(side), Decimal(10 * i + 3))
        with self.assertRaisesRegex(UnresolvedMean, "exact residual budget"):
            aggregate.result()
        aggregate.add(Decimal(1), Decimal(3))
        self.assertEqual(aggregate.result(), rounded(Fraction(1, 3 * aggregate.count)))

    def test_unrepresentable_mean_is_never_published_as_zero(self):
        # Pairwise coprime entry ticks. Choose the profit ticks so that
        # sum(profit / entry) has numerator exactly one after cancellation.
        entries = []
        product = 1
        ticks = 3 * 10**33
        while len(entries) < 30:
            ticks += 1
            if gcd(ticks, product) == 1:
                entries.append(ticks)
                product *= ticks
        profits = [pow(product // a, -1, a) for a in entries]
        whole = sum((Fraction(b, a) for a, b in zip(entries, profits)), Fraction()) // 1
        aggregate = ReturnMean()
        value = Fraction()
        for i, (a, b) in enumerate(zip(entries, profits, strict=True)):
            amount = b - a if i < whole else b
            value += Fraction(amount, a)
            aggregate.add(Decimal(f"{amount}E-16"), Decimal(f"{a}E-16"))
        self.assertEqual(value, Fraction(1, product))
        self.assertTrue(0 < value / len(entries) < Fraction(1, 10**999))
        with self.assertRaisesRegex(UnresolvedMean, "exponent range"):
            aggregate.result()

    def test_million_rows_stream_without_accumulating_denominators(self):
        aggregate = ReturnMean()
        one = Decimal(1)
        loss = Decimal(-1)
        for i in range(499_999):
            entry = Decimal(10 * i + 3)
            aggregate.add(one, entry)
            aggregate.add(loss, entry)
        aggregate.add(one, Decimal(3))
        aggregate.add(one, Decimal(3))
        self.assertEqual(aggregate.count, 1_000_000)
        self.assertIsNone(aggregate.residuals)
        self.assertEqual(aggregate.result(), rounded(Fraction(2, 3_000_000)))
