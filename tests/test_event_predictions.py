"""Synthetic integer ticks and a rational oracle independent of the rolling sum."""

from dataclasses import replace
from decimal import Decimal, Inexact, ROUND_DOWN, Rounded, localcontext
from fractions import Fraction
from random import Random
from unittest import TestCase

from test_event_returns import rounded

from fertile_finance.core.study_evidence import sample_request
from fertile_finance.domain.event_windows import Pair, Window, post_pair


UNIT = 10**16
MAXIMUM = 10**34 - 1
PEAK = 10**34 - 19
DRAW = sample_request("drawdown-audit-v1", 4102444800).scope
WIDTH = sample_request("prediction-audit-v1", 4102444800).scope


def ticks(value: int) -> str:
    whole, remainder = divmod(value, UNIT)
    return f"{whole}.{remainder:016d}"


def pair(scope, **values) -> Pair:
    post = dict(origin="original", posted_ns="1", revised_ns="1", **values)
    result = post_pair(scope, post, 1, 1, 2, 2 + int(scope.window_ns))
    assert isinstance(result, Pair)
    return result


def probability(model: int, baseline: int, label: int) -> Pair:
    return pair(
        DRAW,
        spot="1",
        peak="1",
        probability=ticks(model),
        reference=ticks(baseline),
        outcome=label,
    )


class PredictionEdges(TestCase):
    def setUp(self):
        # Direct callers must get the same decimal34 text as isolated workers.
        caller = self.enterContext(
            localcontext(prec=3, rounding=ROUND_DOWN, capitals=0, Emin=-3, Emax=3)
        )
        caller.traps[Inexact] = caller.traps[Rounded] = True
        caller.clear_flags()
        self.addCleanup(self.check_context, caller, repr(caller))

    def check_context(self, caller, before):
        self.assertEqual(repr(caller), before)

    def test_equal_width_closed_edges_and_odd_half_ticks_on_both_sides(self):
        for low, high in ((4, MAXIMUM), (3, MAXIMUM), (1, 2), (1, MAXIMUM)):
            radius = (high - low) // 2
            for center in (2, high, high // 2):
                prices = {1, MAXIMUM, low, high, low - 1, high + 1}
                for sign in (-1, 1):
                    prices.update(center + sign * (radius + d) for d in (-1, 0, 1))
                for price in sorted(prices):
                    if not 0 < price <= MAXIMUM:
                        continue
                    with self.subTest(bounds=(low, high), center=center, price=price):
                        result = pair(
                            WIDTH,
                            low=ticks(low),
                            high=ticks(high),
                            center=ticks(center),
                            center_ns="2",
                            close=ticks(price),
                        )
                        self.assertEqual(result.hit, low <= price <= high)
                        self.assertEqual(
                            result.baseline,
                            abs(price - center) <= Fraction(high - low, 2),
                        )

    def test_drawdown_at_and_around_both_cutoffs_for_both_baselines(self):
        for peak in (100, UNIT, MAXIMUM, PEAK):
            spots = {1, peak}
            for percent in (90, 95):
                floor = peak * percent // 100
                spots.update((floor - 1, floor, floor + 1))
            for spot in sorted(spots):
                loss = 1 - Fraction(spot, peak)
                group = (
                    "deep"
                    if loss >= Fraction(1, 10)
                    else "medium"
                    if loss >= Fraction(1, 20)
                    else "shallow"
                )
                for scope, fields in (
                    (DRAW, dict(probability="0.5", reference="0")),
                    (
                        replace(DRAW, baseline="matched-direction-v1"),
                        dict(prediction=1),
                    ),
                ):
                    with self.subTest(peak=peak, spot=spot, baseline=scope.baseline):
                        result = pair(
                            scope,
                            peak=ticks(peak),
                            spot=ticks(spot),
                            outcome=1,
                            **fields,
                        )
                        self.assertEqual(result.group, group)

    def compare(self, series, lag):
        window = Window(lag)
        model = reference = total = hits = ref_hits = 0
        n = len(series)
        count = max(0, n - lag + 1)
        for i, (p, q, y) in enumerate(series):
            sample = probability(p, q, y)
            a, b = (p - UNIT * y) ** 2, (q - UNIT * y) ** 2
            assert sample.brier is not None
            self.assertEqual(Fraction(sample.brier[0]), Fraction(a, UNIT**2))
            self.assertEqual(Fraction(sample.brier[1]), Fraction(b, UNIT**2))
            model += a
            reference += b
            hits += (2 * p >= UNIT) == y
            ref_hits += (2 * q >= UNIT) == y
            # Count complete windows containing i, without a sliding accumulator.
            total += (b - a) * min(i + 1, n - i, lag, count)
            window.add(i, i + 1, sample)
        result = window.result()
        for name, numerator, denominator in (
            ("brier", model, n * UNIT**2),
            ("baseline_brier", reference, n * UNIT**2),
            ("hit_rate", hits, n),
            ("baseline_rate", ref_hits, n),
            ("score", total, lag * count * UNIT**2),
        ):
            if denominator:
                expected = rounded(Fraction(numerator, denominator))
                self.assertEqual(Decimal(result[name]), expected, name)
                self.assertNotIn("e", result[name])
            else:
                self.assertIsNone(result[name], name)

    def test_cancellation_sign_zero_probability_threshold_and_cross_window_weights(
        self,
    ):
        half = UNIT // 2
        side = [(UNIT // 10, 9 * UNIT // 10, 0)] * 24
        opposite = [(b, a, y) for a, b, y in side]
        cases = [
            ([(0, UNIT, 0)] * 52 + [(0, 1, 0)] + [(UNIT, 0, 0)] * 52, 2),
            (side + [(half, half + d, 0) for d in (1, -1)] + opposite, 8),
            (side + [(half, half, 0)] * 2 + opposite, 8),
            ([(half + d, half - d, y) for d in (-1, 0, 1) for y in (0, 1)], 3),
        ]
        random = Random(214)
        for lag in (2, 7, 252):
            series = [
                (random.randrange(UNIT + 1), random.randrange(UNIT + 1), i % 2)
                for i in range(lag + 9)
            ]
            for size in (lag - 1, lag, lag + 9):
                cases.append((series[:size], lag))
            mirror = [(b, a, y) for a, b, y in reversed(series)]
            cases.append((series + [(1, 0, 0)] + mirror, lag))
        for index, (series, lag) in enumerate(cases):
            with self.subTest(case=index, lag=lag):
                self.compare(series, lag)
                self.compare([(b, a, y) for a, b, y in series], lag)
                self.compare(series[::-1], lag)

    def test_million_observations_keep_last_tick_beyond_rounding_midpoint(self):
        n, lag = 1_000_000, 252
        window = Window(lag)
        # Symmetric halves cancel. Two 50-tick probabilities give an exact
        # midpoint for the model mean. One more tick at the edge breaks it.
        for length, p, q in (
            (n // 2, UNIT, 0),
            (2, 50, UNIT),
            (n // 2 - 3, 0, UNIT),
            (1, 1, UNIT),
        ):
            sample = probability(p, q, 0)
            for _ in range(length):
                window.add(window.n, window.n + 1, sample)
        result = window.result()
        self.assertEqual(result["evaluated"], n)
        self.assertEqual(len(window.roll), lag)
        midpoint = Fraction(1, 2) + Fraction(2 * 50**2, n * UNIT**2)
        self.assertEqual(rounded(midpoint), Decimal("0.5"))
        mean = rounded(midpoint + Fraction(1, n * UNIT**2))
        self.assertGreater(mean, rounded(midpoint))
        self.assertEqual(Decimal(result["brier"]), mean)
        self.assertEqual(Decimal(result["baseline_brier"]), Decimal("0.5"))
        score = Fraction(-(2 * 50**2 * lag + 1), lag * (n - lag + 1) * UNIT**2)
        self.assertEqual(Decimal(result["score"]), rounded(score))
