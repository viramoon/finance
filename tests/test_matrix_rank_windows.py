"""Synthetic, dimensionless checks for window counts, ties and seeded sampling."""

from dataclasses import replace
from decimal import Decimal, localcontext
from hashlib import sha256
from importlib.util import find_spec
import random
import unittest

from fertile_finance.core.research_decimal import RESEARCH_CONTEXT
from fertile_finance.domain.factor_dag import DagNode, FactorInputBinding
from fertile_finance.domain.matrix_factor_mining import (
    FactorMiningCandidateSpec,
    MatrixFactorMiningConfig,
    SpotcheckToleranceError,
    _eval_node_numpy,
    _spotcheck_candidate_panel,
    run_batch_factor_mining,
)
from test_matrix_factor_mining_and_corr import (
    _build_synthetic_bars_panel,
    _make_factor_def,
)


def rank_case():
    panel, ref, _ = _build_synthetic_bars_panel(
        asset_ids=("A", "B", "C", "D", "E"), num_bars=10
    )
    definition = _make_factor_def(
        factor_id="synthetic/rank",
        dataset_ref=ref,
        inputs=(FactorInputBinding("value", "dataset_column", ref, "value"),),
        nodes=(DagNode("rank", "cs_rank", ("value",)),),
        output_node="rank",
    )
    return panel, ref, definition


class MatrixRankWindows(unittest.TestCase):
    def test_window_coverage_uses_scored_cells_but_snapshot_covers_full_panel(self):
        panel, ref, definition = rank_case()
        values = {
            asset: tuple(
                None if i < 2 or (i < 4 and j == 0) else Decimal(j)
                for i in range(panel.num_bars)
            )
            for j, asset in enumerate(panel.asset_ids)
        }
        panel = replace(
            panel,
            columns_by_source={(ref, "value"): values},
            first_available_ts_by_source=None,
        )
        spec = FactorMiningCandidateSpec("ranks", definition)
        config = MatrixFactorMiningConfig(
            requested_backend="decimal_exact", decision_axis="cross_section"
        )
        (full,) = run_batch_factor_mining(panel, (spec,), config).evaluations
        self.assertEqual(full.observation_snapshot.observation_count, 38)
        self.assertEqual(full.coverage_ratio, Decimal("0.76"))
        times = panel.timestamps_ns
        for lo, hi, scored, total, ratio in (
            (0, 1, 0, 10, "0"),
            (0, 3, 8, 20, "0.4"),
            (2, 3, 8, 10, "0.8"),
            (4, 9, 30, 30, "1"),
        ):
            with self.subTest(window=(lo, hi)):
                cfg = replace(config, evaluation_window=(times[lo], times[hi]))
                (item,) = run_batch_factor_mining(panel, (spec,), cfg).evaluations
                self.assertEqual(item.scored_observations, scored)
                self.assertEqual(item.eligible_observations, total)
                self.assertEqual(item.coverage_ratio, Decimal(ratio))
                self.assertEqual(item.to_dict()["coverage_ratio"], ratio)
                self.assertEqual(item.observation_snapshot, full.observation_snapshot)
        short = replace(config, evaluation_window=(times[1], times[1]))
        (failure,) = run_batch_factor_mining(panel, (spec,), short).failures
        self.assertEqual(failure.failure_code, "empty_valid_observations")

    def test_decimal_rank_ties_and_missing_cells_ignore_ambient_precision(self):
        panel, _, definition = rank_case()
        instance = definition.instantiate()
        rows = (
            (1, -2, 1, 3, None),
            (None, None, None, None, None),
            (None, None, -9, None, None),
            (0, 0, 0, 0, 0),
            (4, 2, 1, 3, None),
        )
        inputs = {
            key: tuple(Decimal(v) if v is not None else None for v in values)
            for key, values in zip(panel.asset_ids, zip(*rows), strict=True)
        }
        with localcontext(prec=3):
            result = instance.evaluate_panel({"value": inputs}, timestamps_ns=range(5))
        half = Decimal("0.5")
        self.assertEqual(
            tuple(zip(*result.values())),
            (
                (half, 0, half, 1, None),
                (None,) * 5,
                (None, None, half, None, None),
                (half,) * 5,
                (
                    1,
                    RESEARCH_CONTEXT.divide(Decimal(1), Decimal(3)),
                    0,
                    RESEARCH_CONTEXT.divide(Decimal(2), Decimal(3)),
                    None,
                ),
            ),
        )

    @unittest.skipUnless(find_spec("numpy"), "NumPy optional")
    def test_numpy_rank_matches_pairwise_definition_across_blocks(self):
        import numpy as np

        rng = random.Random(173)
        rows = [[rng.randrange(-5, 5) for _ in range(37)] for _ in range(15)]
        for dtype in (np.float32, np.float64):
            values = np.array(rows, dtype=dtype)
            values[0] = 1
            values[1] = np.nan
            values[2, :-1] = np.inf
            values[3, ::2] = -np.inf
            values[4, ::3] = np.nan
            expected = np.full_like(values, np.nan)
            for i, row in enumerate(values):
                valid = row[np.isfinite(row)]
                for j, v in enumerate(row):
                    if np.isfinite(v):
                        lower = int((valid < v).sum())
                        equal = int((valid == v).sum())
                        expected[i, j] = (
                            (lower + (equal - 1) / 2) / (len(valid) - 1)
                            if len(valid) > 1
                            else 0.5
                        )
            for block in (1, 4, 128):
                result = _eval_node_numpy(
                    np,
                    node=DagNode("rank", "cs_rank", ("value",)),
                    resolved_params={},
                    tensors={"value": values},
                    t_len=len(values),
                    n_assets=values.shape[1],
                    block_shape=(block, 3),
                    missing_policy="propagate_null",
                    min_valid_obs=1,
                    np_dtype=dtype,
                )
                self.assertEqual(result.dtype, dtype)
                np.testing.assert_array_equal(result, expected)

    def test_seeded_spotcheck_keeps_row_major_coordinates_after_warmup(self):
        panel, _, definition = rank_case()
        instance = replace(definition, declared_warmup_bars=2).instantiate()
        inputs = {"value": panel.close_prices}
        reference = instance.evaluate_panel(inputs, timestamps_ns=panel.timestamps_ns)
        cells = [(t, a) for t in range(2, panel.num_bars) for a in panel.asset_ids]
        seed = int.from_bytes(sha256(b"42:ranks").digest()[:8], "big")
        for fraction, count in (("0.25", 10), ("1", 40)):
            chosen = (
                random.Random(seed).sample(cells, count)
                if count < len(cells)
                else cells
            )

            def check(candidate):
                return _spotcheck_candidate_panel(
                    candidate_id="ranks",
                    instance=instance,
                    inputs_by_alias=inputs,
                    timestamps_ns=panel.timestamps_ns,
                    asset_ids=panel.asset_ids,
                    candidate_panel=candidate,
                    seed=42,
                    spotcheck_fraction=Decimal(fraction),
                    min_spotcheck_cells=1,
                )

            self.assertEqual(check(reference), (0, count))
            first_t, first_asset = chosen[0]
            missing = {asset: (None,) * panel.num_bars for asset in panel.asset_ids}
            with self.assertRaisesRegex(
                SpotcheckToleranceError, f"t={first_t}, asset={first_asset!r}"
            ):
                check(missing)
            for t, asset in cells:
                changed = dict(reference)
                col = list(reference[asset])
                col[t] = None
                changed[asset] = tuple(col)
                if (t, asset) in chosen:
                    with self.assertRaises(SpotcheckToleranceError):
                        check(changed)
                else:
                    self.assertEqual(check(changed), (0, count))
