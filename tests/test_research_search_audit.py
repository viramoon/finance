"""Counterexamples to unqualified conclusions from a validation leaderboard."""

from dataclasses import replace
from decimal import Decimal, localcontext
from importlib import import_module
from importlib.util import find_spec
import time
import unittest
from unittest.mock import patch

from fertile_finance.core.research_plan import decode, digest, encode
from fertile_finance.data_layer.research_snapshot import panel
from fertile_finance.domain import daily_ridge
from fertile_finance.domain.research_search_audit import _ppm, audit_validation
from fertile_finance.domain.research_search_statistics import (
    cscv,
    excess_diagnostics,
    holm,
)
from fertile_finance.runtime.research.benchmark import synthetic_audit
from fertile_finance.runtime.research.publish import prepare


class DevelopmentAuditTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.fixture = prepare(
            expires_at=int(time.time()) + 3600, seed=42, validation=32, lookbacks=(2, 5)
        )

    def test_block_sums_without_variation_have_no_empirical_significance(self):
        for draws in (99, 199):
            sample = excess_diagnostics(
                [[Decimal("0.03"), Decimal("-0.01")] * 8],
                block=2,
                draws=draws,
                seed=42,
            )
            self.assertEqual(sample["draws"], draws)
            self.assertEqual(sample["status"], "degenerate_resampling")
            self.assertIsNone(sample["p_one_sided"])
            self.assertIsNone(sample["block_interval"])

    def test_reordering_blocks_preserves_a_high_precision_point_mass(self):
        values = [
            Decimal("0.03"),
            Decimal("-0.01000000000000000000000000000000001"),
        ] * 8
        result = excess_diagnostics([values], block=2, draws=199, seed=42)
        self.assertEqual(result["status"], "degenerate_resampling")
        self.assertIsNone(result["p_one_sided"])

    def test_last_reported_decimal_can_decide_every_split(self):
        better = Decimal("0.5" + "0" * 32 + "1")
        result = cscv({2: [Decimal("0.5")] * 4, 3: [better] * 4}, [7] * 4)
        self.assertEqual(result["selection_ties"], 0)
        self.assertEqual(result["splits"], 6)
        self.assertEqual(result["pbo"], "0")

    def run_audit(self, **changes):
        settings = {
            "plan": self.fixture.plan,
            "study": self.fixture.study,
            "folds": 4,
            "embargo": 1,
            "delay": 1,
            "stress_cost_bps": "15",
            "draws": 99,
            "block": 3,
            "seed": 9,
            **changes,
        }
        return audit_validation(**settings)

    def test_reference_half_even_winsorization_and_corrupt_fit(self):
        for current, expected in (
            ("1.0000005", 0),
            ("0.9999995", 0),
            ("1.0000015", 2),
            ("0.9999985", -2),
            ("1.0000015000000001", 2),
            ("1.0000014999999999", 1),
            ("3", 1_000_000),
        ):
            self.assertEqual(_ppm(Decimal(current), Decimal(1)), expected)
            self.assertEqual(daily_ridge._ppm(Decimal(current), Decimal(1)), expected)
        with patch.object(daily_ridge, "fit", return_value=(Decimal(1), Decimal(-1))):
            with self.assertRaisesRegex(ValueError, "Independent ridge"):
                self.run_audit()

    def test_single_fold_no_gap_matches_original_development(self):
        fixture = self.fixture
        report = self.run_audit(folds=1, embargo=0)
        for candidate in report["folds"][0]["candidates"]:
            result = daily_ridge.evaluate_trial(
                fixture.plan,
                *panel(fixture.plan, fixture.study),
                candidate["lag"],
                None,
            )
            self.assertEqual(result["weights"], candidate["weights"])
            self.assertEqual(result["validation"], candidate["base"])
        self.assertEqual(report["rank_ic_cscv"]["status"], "need_even_equal_folds")

    def test_embargo_and_counterfactuals_replay_the_portfolios(self):
        report = self.run_audit()
        self.assertFalse(report["uses_holdout"])
        self.assertEqual(report["window_evaluations"], 28)
        self.assertEqual(report["verified_fits"], 8)
        self.assertEqual(report["rank_ic_cscv"]["splits"], 6)
        rows, training, stop = panel(self.fixture.plan, self.fixture.study)
        self.assertEqual(len(rows), stop)
        for i, fold in enumerate(report["folds"]):
            first = training + 8 * i
            self.assertEqual(fold["fit_through"], rows[first - 2].day)
            self.assertEqual(fold["first_decision"], rows[first].day)
            self.assertEqual(fold["last_decision"], rows[first + 7].day)
            for c in fold["candidates"]:
                base, stress, delayed = c["base"], c["cost_stress"], c["delayed_signal"]
                self.assertEqual(base["gross_return"], stress["gross_return"])
                self.assertLess(
                    Decimal(stress["net_return"]), Decimal(base["net_return"])
                )
                self.assertNotEqual(delayed["rank_ic_1"], base["rank_ic_1"])
                self.assertEqual(
                    base["benchmark_net_return"],
                    fold["random_control"]["benchmark_net_return"],
                )
        for test in report["net_excess_tests"]:
            self.assertEqual(test["periods"], 28)
            self.assertTrue(
                0 < Decimal(test["p_one_sided"]) <= Decimal(test["holm"]) <= 1
            )
        self.assertEqual(
            report["deflated_sharpe"]["status"], "independent_trial_count_unknown"
        )

    def test_no_future_or_holdout_dependence(self):
        original = self.run_audit()
        changed = decode(self.fixture.study)
        changed[-1][1][0][1] = "500"
        study = encode(changed)
        modified = replace(self.fixture.plan, study=digest(study))
        late = self.run_audit(plan=modified, study=study)
        self.assertEqual(original["folds"][:-1], late["folds"][:-1])
        self.assertNotEqual(original["folds"][-1], late["folds"][-1])
        with self.assertRaisesRegex(ValueError, "digest mismatch"):
            self.run_audit(study=self.fixture.holdout)
        with self.assertRaisesRegex(ValueError, "digest mismatch"):
            self.run_audit(study=self.fixture.study + self.fixture.holdout)
        with self.assertRaisesRegex(ValueError, "Expired|expired"):
            self.run_audit(plan=replace(self.fixture.plan, expires_at=1))
        with self.assertRaisesRegex(ValueError, "not available"):
            changed[10][1][0][3] = changed[11][0]
            study = encode(changed)
            self.run_audit(plan=replace(modified, study=digest(study)), study=study)

    def test_no_fold_future_knowledge_or_undefined_inference(self):
        for changes in (
            {"delay": 3, "embargo": 1},
            {"folds": 12},
            {"folds": -1},
            {"embargo": 60},
            {"stress_cost_bps": "5"},
            {"draws": True},
            {"seed": -1},
            {"block": 0},
        ):
            with self.subTest(changes=changes), self.assertRaises(ValueError):
                self.run_audit(**changes)
        data = decode(self.fixture.study)
        for _, marks in data:
            for row in marks:
                row[1] = "100"
        study = encode(data)
        report = self.run_audit(
            plan=replace(self.fixture.plan, study=digest(study)), study=study
        )
        self.assertEqual(report["rank_ic_cscv"]["status"], "incomplete_ic")
        self.assertTrue(all(r["holm"] is None for r in report["net_excess_tests"]))

    def test_synthetic_audit_digest_stable_across_plan_expiry_and_precision(self):
        result = synthetic_audit(42)
        now = time.time()
        with patch.object(time, "time", return_value=now + 1234), localcontext() as ctx:
            ctx.prec = 5
            self.assertEqual(synthetic_audit(42), result)
        self.assertEqual(result.pop("data_seed"), 42)
        check = result.pop("audit_sha256")
        self.assertEqual(digest(encode(result)), check)


class StatisticalDiagnosticsTest(unittest.TestCase):
    def test_holm_preserves_missing_family_members(self):
        p = [Decimal(v) for v in ["0.04", "0.02", "0.01", "0.55"]]
        self.assertEqual(
            holm(dict(enumerate(p))),
            {
                0: Decimal("0.08"),
                1: Decimal("0.06"),
                2: Decimal("0.04"),
                3: Decimal("0.55"),
            },
        )
        self.assertEqual(
            holm({1: None, 2: Decimal("0.4")}), {1: None, 2: Decimal("0.8")}
        )
        self.assertEqual(holm({1: None}), {1: None})
        with self.assertRaises(ValueError):
            holm({1: Decimal("NaN")})

    @unittest.skipUnless(find_spec("statsmodels"), "Optional reference implementation")
    def test_holm_matches_statsmodels(self):
        raw = [
            Decimal(v)
            for v in ("0.01", "0.02", "0.015", "0.45", "0.001", "0.002", "0.45")
        ]
        reference = import_module("statsmodels.stats.multitest").multipletests(
            list(map(float, raw)), method="holm"
        )[1]
        adjusted = holm(dict(enumerate(raw)))
        for i, value in enumerate(reference):
            self.assertAlmostEqual(float(str(adjusted[i])), value, places=14)

    def test_circular_bootstrap_and_extreme_day(self):
        settings = {"block": 2, "draws": 199, "seed": 9}
        small = excess_diagnostics([[Decimal(1), Decimal(2)]], **settings)
        self.assertEqual(small["status"], "insufficient_blocks")
        same = excess_diagnostics([[Decimal(1)] * 16], **settings)
        self.assertIsNone(same["p_one_sided"])
        folds = [[Decimal("0.01")] * 15 + [Decimal("-0.2")]]
        result = excess_diagnostics(folds, **settings)
        self.assertLess(Decimal(result["mean_excess"]), 0)
        self.assertEqual(result["mean_without_largest_absolute_day"], "0.01")
        self.assertEqual(result, excess_diagnostics(folds, **settings))
        # A circular sampler sees the same single outlier probability in any slot.
        self.assertTrue(
            Decimal(result["block_interval"][0])
            < 0
            < Decimal(result["block_interval"][1])
        )

    def test_complementary_winner_and_rank_ties(self):
        one, zero, neg = Decimal(1), Decimal(0), Decimal(-1)
        periods = [5] * 4
        stable = cscv({2: [one] * 4, 3: [neg] * 4}, periods)
        self.assertEqual(stable["pbo"], "0")
        shifted = cscv({2: [one, one, neg, neg], 3: [neg, neg, one, one]}, periods)
        self.assertEqual(shifted["splits"], 6)
        self.assertEqual(shifted["below_median"], 2)
        self.assertEqual(shifted["at_median"], 4)
        self.assertEqual(shifted["selection_ties"], 4)
        self.assertEqual(shifted["pbo"], "1")
        self.assertIsNone(cscv({2: [zero] * 4, 3: [zero] * 4}, periods)["pbo"])
        self.assertIsNone(cscv({2: [zero] * 4, 3: [one] * 4}, [4, 5, 6, 7])["pbo"])
