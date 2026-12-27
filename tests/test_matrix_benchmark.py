"""Dimensionless, fixed-seed tests. A missing hardware backend is not simulated."""

from dataclasses import replace
from decimal import Decimal as D
from importlib.util import find_spec
import unittest
from unittest.mock import patch

from fertile_finance.domain.factor_dag import DagNode
from fertile_finance.domain.matrix_factor_mining import (
    _evaluate_instance_vectorized,
    _quantize_wire,
)
from fertile_finance.domain.matrix_factor_correlation import _compute_tile_gemm
from fertile_finance.domain.matrix_operators import Operators, MaskPreparation, combine
from fertile_finance.runtime.research import matrix_benchmark as bench
from test_matrix_factor_mining_and_corr import _build_synthetic_bars_panel
from fertile_finance.domain.matrix_factor_mining import (
    FactorMiningCandidateSpec,
    MatrixFactorMiningConfig,
    run_batch_factor_mining,
)

NUMPY = find_spec("numpy") is not None
TORCH = find_spec("torch") is not None
ROWS = ((D(2), D(1), None, D(3), D(5), D(4)), (D(1), D(2), D(0), D(6), None, D(4)))


def corr(rows, log, *, method="pearson", rule="pairwise_complete", reuse=None):
    return _compute_tile_gemm(
        rows,
        rows,
        actual_backend="numpy",
        is_diagonal_block=True,
        method=method,
        missing_pair_rule=rule,
        min_valid_pairs=2,
        bar_slices=((0, 2), (2, 4), (4, 6)),
        operators=log,
        reuse=reuse,
    )


class MatrixBenchmarkTest(unittest.TestCase):
    def test_intersection_reports_the_cpu_executor_even_without_numpy(self):
        log = Operators(timed=True)
        _, counts, _ = corr(ROWS, log, rule="cross_section_intersection")
        self.assertEqual(counts[0][1], 2)
        self.assertEqual(log.executed, {("stdlib_float64", "pearson")})
        self.assertEqual(log.fallbacks, {"cross_section_intersection"})
        self.assertEqual(log.backend("numpy"), "stdlib_float64")
        self.assertIsNone(log.sync_ns)
        self.assertIsNone(log.peak_device_bytes)
        self.assertFalse(log.cuda_ns)
        self.assertGreater(log.ns["corr_intersection"], 0)

    @unittest.skipUnless(NUMPY, "NumPy optional")
    def test_differing_pairwise_rank_masks_reuse_and_invalidation(self):
        log = Operators(timed=True)
        corr(ROWS, log, method="spearman")
        self.assertIn("different_spearman_masks", log.fallbacks)
        self.assertIn(("stdlib_float64", "pairwise_rank"), log.executed)
        reuse = MaskPreparation()
        base = corr(ROWS, log, reuse=reuse)
        self.assertEqual(corr(ROWS, log, reuse=reuse), base)
        self.assertEqual(log.prepare_hits, 1)
        changed = (ROWS[0], (None, *ROWS[1][1:]))
        self.assertNotEqual(corr(changed, log, reuse=reuse), base)
        self.assertEqual(log.prepare_hits, 1)
        reuse.clear()
        corr(changed, log, reuse=reuse)
        self.assertEqual(log.prepare_hits, 1)
        with self.assertRaises(ValueError):
            corr(list(ROWS), log, reuse=reuse)

    def test_production_receipt_does_not_infer_execution_from_device(self):
        data, ref, _ = _build_synthetic_bars_panel(
            asset_ids=("AAA", "BBB", "CCC", "DDD", "EEE"), num_bars=18
        )
        instance = bench._instance("1" * 64)
        definition = replace(
            instance.definition,
            inputs=(
                replace(instance.definition.inputs[0], ref=ref, column="close_px"),
            ),
            envelope=replace(
                instance.definition.envelope,
                dependencies=(ref,),
                review_state="approved",
                quality_status="verified",
            ),
        )
        candidate = FactorMiningCandidateSpec("ranks", definition)
        result = run_batch_factor_mining(
            data,
            (candidate,),
            config=MatrixFactorMiningConfig(requested_backend="decimal_exact"),
        )
        receipt = result.aggregate_receipt
        self.assertIn(("decimal_exact", "rolling_mean"), receipt.operator_routes)
        self.assertIn(
            ["decimal_exact", "cs_rank"], receipt.to_dict()["operator_routes"]
        )
        self.assertEqual(
            combine(result.shard_receipts)["operator_routes"], receipt.operator_routes
        )

    @unittest.skipUnless(TORCH, "real CPU torch required")
    def test_native_rolling_rank_ties_masks_and_unsupported_whole_dag(self):
        ids: tuple[str, ...] = ("s1", "s2", "s3")
        values: dict[str, dict[str, tuple[D | None, ...]]] = {
            "value": dict(zip(ids, (*ROWS, ROWS[0]), strict=True))
        }
        definition = bench._instance("1" * 64).definition
        for op in ("rolling_mean", "rolling_sum", "ts_rank", "lag"):
            for policy in ("propagate_null", "skip_missing_min_obs"):
                params = {"periods": 1} if op == "lag" else {"window": 3}
                first = DagNode("avg", op, ("value",), params)
                instance = replace(
                    definition,
                    nodes=(first, definition.nodes[-1]),
                    missing_policy=policy,
                    min_valid_obs=2 if policy == "skip_missing_min_obs" else 1,
                ).instantiate()
                log = Operators(timed=True)
                scores, _ = _evaluate_instance_vectorized(
                    instance,
                    values,
                    asset_ids=ids,
                    t_len=6,
                    actual_backend="torch_cpu",
                    compute_dtype="float64",
                    block_shape=(2, 2),
                    operators=log,
                )
                reference = instance.evaluate_panel(
                    values, timestamps_ns=(1, 2, 3, 4, 5, 6)
                )
                self.assertEqual(
                    scores,
                    {
                        k: tuple(_quantize_wire(v) for v in column)
                        for k, column in reference.items()
                    },
                )
                if op == "lag":
                    self.assertIn("unsupported_tensor_dag", log.fallbacks)
                    self.assertNotIn(("torch_cpu", "lag"), log.executed)
                else:
                    self.assertEqual(
                        log.executed, {("torch_cpu", op), ("torch_cpu", "cs_rank")}
                    )
                self.assertIsNone(log.peak_device_bytes)

    @unittest.skipUnless(NUMPY, "NumPy optional")
    def test_batched_results_are_repeatable_and_costs_include_retries(self):
        shape = bench.Shape("unit", 24, 5, 3, 3)
        seen = False
        original = bench._execute

        def fail_first(*args):
            nonlocal seen
            if not seen:
                seen = True
                raise MemoryError("private source detail")
            return original(*args)

        with patch.object(bench, "_execute", side_effect=fail_first):
            failed, one, two, three, four, hosted = list(
                bench.measure(shape, backends=("numpy", "hosted"), retries=1)
            )
        self.assertEqual(failed["status"], "failed")
        self.assertNotIn("private source detail", str(failed))
        self.assertEqual(one["previous_attempt_id"], failed["attempt_id"])
        self.assertEqual(
            one["group_ns_with_retries"], failed["duration_ns"] + one["duration_ns"]
        )
        self.assertEqual(two["mask_reuses"], 2)
        self.assertEqual(one["mask_reuses"], 0)
        self.assertEqual(
            [x["reuse"] for x in (one, two, three, four)], [False, True, True, False]
        )
        self.assertEqual(len({x["output_sha256"] for x in (one, two, three, four)}), 1)
        self.assertEqual(one["effective_trials"], 3)
        self.assertEqual(hosted["status"], "unmeasured")
        self.assertIsNone(hosted["duration_ns"])
        self.assertIsNone(one["cost_usd"])
        self.assertIsNone(one["cuda_events_ns"])
        self.assertTrue(four["repeated_verified"])
        self.assertGreater(one["decimal_rank_checks"], 0)

    @unittest.skipUnless(NUMPY, "NumPy optional")
    def test_preloaded_fp32_gram_has_separate_timing_and_reference(self):
        rows = list(bench.gram_control((32, 8, 4), repeats=1, backends=("numpy",)))
        self.assertEqual(len(rows), 2)
        self.assertTrue(rows[0]["warmup"])
        self.assertEqual(rows[1]["status"], "succeeded")
        self.assertEqual(rows[1]["output_sha256"], rows[0]["output_sha256"])
        self.assertEqual(rows[1]["matmul_flops"], 2 * 32 * 8 * 4 * 4)
        self.assertIn("standardize", rows[1]["stages_ns"])

    def test_no_backend_is_an_unmeasured_attempt(self):
        with patch.object(bench, "import_module", side_effect=ImportError):
            results = list(bench.measure(bench.LADDER[0]))
        self.assertEqual(len(results), 4)
        self.assertTrue(all(x["status"] == "unmeasured" for x in results))
        self.assertTrue(all(x["duration_ns"] is None for x in results))
        self.assertEqual(results[-1]["reason"], "no_verified_hosted_receipt")

    @unittest.skipUnless(NUMPY, "NumPy optional")
    def test_isolated_tile_charges_warmup_and_alternates_only_preparation(self):
        rows = list(bench.masked_control(bench.Shape("unit", 24, 5, 4, 1), repeats=2))
        self.assertEqual(len(rows), 6)
        self.assertEqual(
            [x["reuse"] for x in rows], [True, False, False, True, True, False]
        )
        self.assertEqual([x["mask_reuses"] for x in rows], [0, 0, 0, 1, 1, 0])
        self.assertEqual(len({x["output_sha256"] for x in rows}), 1)
        self.assertEqual(len({x["valid_pairs"] for x in rows}), 1)
        self.assertTrue(all(x["stages_ns"]["pearson_gemm"] > 0 for x in rows))
        self.assertTrue(
            all(x["duration_ns"] > x["stages_ns"]["decimal_and_masks"] for x in rows)
        )
