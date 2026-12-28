"""Independent rolling checks on synthetic data only."""

from datetime import date, timedelta
from decimal import Decimal, localcontext
from statistics import stdev, mean
import unittest

from fertile_finance.core.research_decimal import RESEARCH_CONTEXT
from fertile_finance.domain.volume_anchor_panel import _distance, build_panel


def bars(n=320):
    output = []
    for i in range(n):
        p = 100 + (i * 11) % 37 + (i % 3)
        output.append(
            dict(
                date=(date(2020, 1, 1) + timedelta(i)).isoformat(),
                open=str(p),
                high=str(p + 2),
                low=str(p - 2),
                close=str(p),
                volume=str(100 + i % 19),
            )
        )
    return output


def reference(rows, window):
    # Symmetric highs and lows make typical price exactly close.
    closes = [Decimal(x["close"]) for x in rows]
    sizes = [int(x["volume"]) for x in rows]
    daily = [
        max(Decimal(4), abs(now - before) + 2)
        for now, before in zip(closes[1:], closes)
    ]
    last = len(rows) - 1
    values = []
    for t in range(max(window, last - 251), last + 1):
        history = closes[t - window : t]
        bottom = min(history)
        step = (max(history) - bottom) / 16
        histogram = [0] * 16
        for p, v in zip(history, sizes[t - window : t], strict=True):
            histogram[min(15, int((p - bottom) // step))] += v
        center = bottom + step * (Decimal("0.5") + histogram.index(max(histogram)))
        values.append((center - closes[t]) / mean(daily[t - 14 : t]))
    z = (values[-1] - mean(values)) / stdev(values)
    return min(Decimal(3), max(Decimal(-3), z))


class VolumeAnchorTests(unittest.TestCase):
    def test_two_anchors_match_independent_reference_after_rolling_eviction(self):
        rows = bars()
        with localcontext(RESEARCH_CONTEXT):
            values = [reference(rows, w) for w in (30, 40)]
        factor = build_panel(rows)[-1]["factors"]
        self.assertEqual(
            list(factor),
            [
                "vol-poc-reversion-30-40",
                "regime-sma200-vol-state",
                "vol-poc-30",
                "vol-poc-40",
            ],
        )
        for name, expected in zip(
            ("vol-poc-30", "vol-poc-40", "vol-poc-reversion-30-40"),
            [*values, mean(values)],
            strict=True,
        ):
            self.assertAlmostEqual(Decimal(factor[name]), expected, places=15)
            self.assertRegex(factor[name], r"^-?[0-9]+(?:\.[0-9]{1,16})?$")

    def test_immutable_prefix_and_no_current_volume_in_anchor(self):
        rows = bars()
        short = build_panel(rows[:210])
        self.assertEqual(len(short), 11)
        self.assertEqual(short[0]["date"], rows[199]["date"])
        self.assertEqual(short, build_panel(rows)[:11])
        rows[209]["volume"] = "9999999"
        self.assertEqual(short, build_panel(rows[:210]))
        with localcontext() as ctx:
            ctx.prec = 3
            self.assertEqual(short, build_panel(rows[:210]))

    def test_state_equal_above_below(self):
        rows = bars(200)
        base = sum(Decimal(r["close"]) for r in rows[:-1]) / 199
        # Use an exact integer mean without flattening the 30-/40-day histories.
        target = int(base)
        adjust = target * 199 - sum(int(r["close"]) for r in rows[:-1])
        for i in range(-adjust):
            for key in ("open", "high", "low", "close"):
                rows[i][key] = str(int(rows[i][key]) - 1)
        for side in (-1, 0, 1):
            for key in ("open", "high", "low", "close"):
                rows[-1][key] = str(target + side)
            self.assertEqual(
                build_panel(rows)[0]["factors"]["regime-sma200-vol-state"], str(side)
            )

    def test_bin_edges_lower_priced_tie_and_invalid_windows(self):
        d = Decimal
        # Three times the typical price, with a tie of bins 0 and 15.
        points = [(d(300), d(9)), (d(303), d(5)), (d(348), d(9))]
        self.assertEqual(_distance(points, d(100), d(14)), d("0.5"))
        self.assertIsNone(_distance(points, d(100), d(0)))
        self.assertIsNone(_distance(points[:1], d(100), d(14)))
        self.assertIsNone(_distance([(p, d(0)) for p, _ in points], d(100), d(14)))

    def test_bad_rows_fail_without_dropping_dates(self):
        with self.assertRaises(ValueError):
            build_panel(bars(199))
        for key, val in (
            ("volume", None),
            ("volume", "-1"),
            ("date", "2020-01-01"),
            ("low", "200"),
        ):
            rows = bars(201)
            rows[-1][key] = val
            with self.subTest(key=key), self.assertRaises(ValueError):
                build_panel(rows)
        bad = bars()
        for row in bad[220:]:
            row["volume"] = "0"
        with self.assertRaises(ValueError):
            build_panel(bad)
