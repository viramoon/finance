"""Synthetic search, independent covariance check and incomplete-round recovery."""

from decimal import Decimal, localcontext
from itertools import permutations
from pathlib import Path
import subprocess
import sys
import unittest

from fertile_finance.core.research_decimal import RESEARCH_CONTEXT
from fertile_finance.core.research_plan import decode, digest, encode
from fertile_finance.domain.research_search import (
    METHODS,
    _conditional,
    freeze_round,
    propose,
    selection_diagnostics,
)
from fertile_finance.runtime.research.benchmark import benchmark


class SearchTest(unittest.TestCase):
    def freeze(self, scores, **changes):
        settings = {
            "lookbacks": (2, 5, 6, 7, 8, 14, 23),
            "method": "bayes",
            "context": digest(b"input"),
            "seed": 33,
            "budget": 5,
            "batch_size": 2,
            **changes,
        }
        return freeze_round(scores=scores, **settings)

    def test_complete_prefix_only_and_conflicting_history(self):
        for method in METHODS:
            first = self.freeze({}, method=method)
            a, b = first.candidates
            one = self.freeze([(a, None), (a, None)], method=method)
            self.assertEqual(first, one)
            accepted = [(a, None), (b, "-0.108")]
            second = self.freeze(accepted, method=method)
            self.assertEqual(second.number, 2)
            self.assertEqual(second.accepted, tuple(sorted(accepted)))
            self.assertNotEqual(first.key, second.key)
            self.assertEqual(
                second,
                self.freeze([(b, "-0.1080"), (a, None), (b, "-0.108")], method=method),
            )
            second.check_proposals([second.key, second.key])
            with self.assertRaisesRegex(ValueError, "Conflicting round"):
                second.check_proposals([second.key, first.key])
            with self.assertRaisesRegex(ValueError, "Conflicting candidate"):
                self.freeze([*accepted, (a, "0")], method=method)
            c, d = second.candidates
            with self.assertRaisesRegex(ValueError, "future round"):
                self.freeze({b: "-0.108", d: "1"}, method=method)
            for variant in permutations([*accepted, (d, "0.3")]):
                self.assertEqual(second, self.freeze(variant, method=method))
            all_four = dict(accepted)
            all_four.update({c: "0.2", d: "0.3"})
            third = self.freeze(all_four, method=method)
            self.assertEqual(len(third.candidates), 1)
            all_four[third.candidates[0]] = "0E-20"
            done = self.freeze(all_four, method=method)
            self.assertEqual(done.candidates, ())
            self.assertEqual(len(done.accepted), 5)

    def test_upstream_identity_and_frozen_results_in_key(self):
        a, b = self.freeze({}).candidates
        values = {a: "0.3", b: "0.1"}
        evidence = {a: digest(b"r1"), b: digest(b"r2")}
        actual = self.freeze(values, evidence=evidence)
        for settings in ({"context": digest(b"other")}, {"budget": 6}):
            self.assertNotEqual(
                actual.key, self.freeze(values, evidence=evidence, **settings).key
            )
        self.assertNotEqual(
            actual.key,
            self.freeze(values, evidence={**evidence, a: digest(b"other")}).key,
        )
        self.assertNotEqual(
            actual.key, self.freeze({**values, b: "0.11"}, evidence=evidence).key
        )
        partial = self.freeze({a: "0.3"}, evidence={a: digest(b"r1")})
        self.assertEqual(partial.key, self.freeze({}).key)
        with self.assertRaises(ValueError):
            self.freeze(values, evidence={a: digest(b"r1")})
        with self.assertRaises(ValueError):
            self.freeze(values, evidence={**evidence, b: "unknown"})

    def test_invalid_numbers_and_forbidden_candidates(self):
        for overrides in (
            {"seed": True},
            {"seed": -1},
            {"budget": 8},
            {"budget": False},
            {"batch_size": 0},
            {"method": "exec"},
            {"context": "not-a-digest"},
            {"lookbacks": ()},
            {"lookbacks": (2, 2, 5, 6, 7)},
            {"lookbacks": (2, 3, 4, 5, 253)},
            {"lookbacks": (8, 7, 6, 5, 2)},
        ):
            with self.subTest(overrides=overrides), self.assertRaises(ValueError):
                self.freeze({}, **overrides)
        lag = self.freeze({}).candidates[0]
        for score in (False, 0, "NaN", "0_1", "1.01", "-2", "1e10000", "0." + "9" * 35):
            with self.subTest(score=score), self.assertRaises(ValueError):
                self.freeze({lag: score})
        with self.assertRaises(ValueError):
            self.freeze({10: "0"})
        with self.assertRaisesRegex(ValueError, "budget"):
            self.freeze(dict.fromkeys((2, 5, 6, 7, 8, 14), "1"))

    def test_sobol_reference_and_unique_coverage(self):
        def sample(n, method, budget):
            return propose(
                tuple(range(2, n + 2)),
                method=method,
                seed=0,
                budget=budget,
                batch_size=budget,
                scores={},
            )

        # 1-D unscrambled Gray-code prefix, scaled to eight consecutive lags.
        self.assertEqual(sample(8, "sobol", 8), (2, 6, 8, 4, 5, 9, 7, 3))
        self.assertEqual(sample(13, "grid", 4), (2, 6, 10, 14))
        for method in METHODS:
            for n in (1, 3, 17, 31, 128, 251):
                self.assertEqual(sorted(sample(n, method, n)), list(range(2, n + 2)))

    def test_bayesian_posterior_matches_dense_conditioning(self):
        with localcontext(RESEARCH_CONTEXT):
            # Solve K*w=k using dense elimination, independently of GP sparsity.
            knots = [4, 8, 12, 18]
            values = dict(
                zip(knots, map(Decimal, ("-0.2", "0.1", "0.4", "0.05")), strict=True)
            )
            kernel = {d: (-Decimal(d) / 7).exp() for d in range(24)}
            for lag in (2, 6, 11, 13, 22):
                k = [kernel[abs(x - lag)] for x in knots]
                table = [
                    [kernel[abs(x - y)] for x in knots] + [target]
                    for y, target in zip(knots, k, strict=True)
                ]
                for i, row in enumerate(table):
                    row[:] = [value / row[i] for value in row]
                    for j, other in enumerate(table):
                        if i != j:
                            other[:] = [
                                v - other[i] * w
                                for v, w in zip(other, row, strict=True)
                            ]
                mu, var = _conditional(lag, knots, values, kernel)
                weights = [r[-1] for r in table]
                expected = sum(
                    w * values[x] for w, x in zip(weights, knots, strict=True)
                )
                uncertainty = 1 - sum(w * v for w, v in zip(weights, k, strict=True))
                self.assertLess(abs(mu - expected), Decimal("1E-30"))
                self.assertLess(abs(var - uncertainty), Decimal("1E-30"))

    def test_ties_unobserved_neighbor_and_undefined_are_distinct(self):
        report = selection_diagnostics(
            (2, 4, 8, 10, 12), {2: None, 4: "0.2", 12: "0.20"}
        )
        self.assertEqual(report["best_lag"], 4)
        self.assertEqual(report["tied"], 2)
        self.assertFalse(report["boundary"])
        self.assertEqual(
            report["neighbors"],
            [
                {"lag": 2, "evaluated": True, "gap": None},
                {"lag": 8, "evaluated": False, "gap": None},
            ],
        )
        self.assertIsNone(selection_diagnostics((2, 3), {2: None, 3: None})["best_lag"])
        self.assertTrue(
            selection_diagnostics((2, 3), {2: "-0.4", 3: "-0.5"})["boundary"]
        )

    def test_paired_benchmark_replay_and_counterexamples(self):
        kwargs = {"budget": 5, "batch_size": 2, "seeds": (0, 3, 42)}
        report = benchmark(**kwargs)
        with localcontext() as ctx:
            ctx.prec = 4
            self.assertEqual(report, benchmark(**kwargs))
        self.assertEqual(digest(encode(report["trials"])), report["trials_sha256"])
        for row in report["trials"]:
            self.assertEqual(row["search_evaluations"], 5)
            self.assertEqual(len(dict(row["observations"])), 5)
            self.assertEqual([len(r["candidates"]) for r in row["rounds"]], [2, 2, 1])
            if row["case"] == "undefined":
                self.assertIsNone(row["transfer"])
                self.assertEqual(row["transfer_evaluations"], 0)
            else:
                self.assertEqual(row["transfer_evaluations"], 1)
                self.assertEqual(
                    row["oracle_evaluations"], 2 * len(report["lookbacks"])
                )
        cases = report["summaries"]
        self.assertEqual(cases["flat"]["grid"]["ties"], 3)
        self.assertEqual(cases["undefined"]["grid"]["selection_failure_rate"], "1")
        self.assertEqual(Decimal(cases["smooth_right"]["grid"]["mean_gap"]), 0)
        self.assertEqual(Decimal(cases["smooth_left"]["grid"]["mean_gap"]), 0)
        self.assertGreater(Decimal(cases["isolated"]["grid"]["mean_gap"]), 0)
        shift = cases["regime_shift"]["grid"]
        self.assertGreater(
            Decimal(shift["mean_transfer_gap"]), Decimal(shift["mean_gap"])
        )
        with self.assertRaises(ValueError):
            benchmark(seeds=(1, 1))

    def test_cli_is_independent_of_hash_seed_and_external_packages(self):
        expected = benchmark(seeds=(5, 9), budget=3)
        data = subprocess.check_output(
            [
                sys.executable,
                "-B",
                "-S",
                "-m",
                "fertile_finance.runtime.research.benchmark",
                "--seeds",
                "5",
                "9",
                "--budget",
                "3",
            ],
            env={
                "PYTHONPATH": str(Path(__file__).resolve().parents[1] / "python"),
                "PYTHONHASHSEED": "7",
            },
        )
        report = decode(data.rstrip())
        self.assertEqual(report["trials_sha256"], expected["trials_sha256"])
        self.assertNotIn("trials", report)
