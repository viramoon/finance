"""Decimal regressions on synthetic daily returns and equal-weight portfolios."""

from dataclasses import replace
from datetime import date
from decimal import Decimal, Inexact, ROUND_DOWN, Rounded, localcontext
import unittest

from fertile_finance.domain.factor_evaluation import evaluate_factor
from fertile_finance.domain.research_factors import (
    FactorObservation,
    PointInTimeFactor,
    UniverseMembership,
)
from fertile_finance.domain.research_windows import coverage_windows
from test_factor_evaluation import inputs, synthetic_sessions, windows


class ResearchPrecisionTests(unittest.TestCase):
    def test_equal_daily_paths_produce_no_tracking_error(self):
        rows = synthetic_sessions(11)
        definition, _, _ = inputs(rows)
        ts = rows[0].decision_ts
        for count in (6, 7):
            with self.subTest(count=count):
                ids = [f"SYN{i}" for i in range(count)]
                factor = PointInTimeFactor(
                    definition,
                    [
                        FactorObservation(key, ts, ts, Decimal(i))
                        for i, key in enumerate(ids)
                    ],
                    [UniverseMembership(key, "stock", ts, ts, True) for key in ids],
                )
                sessions = [
                    replace(row, closes=dict.fromkeys(ids, Decimal(100 + i)))
                    for i, row in enumerate(rows)
                ]
                report = evaluate_factor(
                    factor,
                    sessions,
                    windows(sessions),
                    cost_bps=Decimal(0),
                    quantiles=2,
                )
                for result in report.windows:
                    self.assertEqual(result.gross_information.mean, 0)
                    self.assertEqual(result.gross_information.sample_std, 0)
                    self.assertIsNone(result.gross_information.ratio)
                    self.assertEqual(result.net_information, result.gross_information)
                    self.assertEqual(result.benchmark.total_turnover, 1)
                    self.assertEqual(result.quantiles[-1].total_turnover, 1)

    def test_daily_windows_isolate_precision_traps_and_flags(self):
        nav = {
            date(2026, 11, n): Decimal(value)
            for n, value in enumerate(("100.00", "100.01", "100.03"), 18)
        }
        expected = coverage_windows(nav)
        self.assertEqual(expected[-1]["metrics"]["return_pct"], "0.0300")
        self.assertEqual(expected[-1]["metrics"]["sharpe"], "33.6794")
        with localcontext(prec=3, rounding=ROUND_DOWN) as caller:
            caller.clear_flags()
            caller.traps[Inexact] = caller.traps[Rounded] = True
            before = repr(caller)
            self.assertEqual(coverage_windows(nav), expected)
            self.assertEqual(repr(caller), before)
