"""Comprehensive unit and fault-injection tests for matrix factor DAG mining and sharded 2D factor correlation."""

from dataclasses import replace
from decimal import Decimal
import json
from pathlib import Path
import tempfile
import unittest

from fertile_finance.core.object_ref import (
    Envelope,
    LicensePolicy,
    ObjectRef,
    format_sha256_digest,
)
from fertile_finance.core.research_dataset import (
    CorporateActionRevision,
    EquityBarRecord,
    PitUniverseMembershipEntry,
    PrecisionViolationError,
)
from fertile_finance.core.research_plan import decode
from fertile_finance.domain.factor_corr_matrix import IncrementalAppendError
from fertile_finance.domain.factor_dag import (
    DagNode,
    FactorDefinitionVersion,
    FactorInputBinding,
    ParameterSpec,
    UniverseScope,
)
from fertile_finance.domain.matrix_factor_correlation import (
    CorrelationSpotcheckError,
    CorrelationTileStore,
    FactorPanelSeriesInput,
    MatrixCorrelationConfig,
    MatrixCorrelationKernelError,
    append_factors_to_correlation_matrix,
    compute_sharded_factor_correlation_matrix,
    plan_correlation_shards,
    probe_correlation_backends,
    query_correlation_submatrix,
    screen_redundant_factors,
)
from fertile_finance.domain.matrix_factor_mining import (
    FactorMiningCandidateSpec,
    MatrixFactorMiningConfig,
    MatrixFactorMiningError,
    MatrixPanelInput,
    SpotcheckToleranceError,
    probe_available_matrix_backends,
    run_batch_factor_mining,
)


DAY_NS = 86_400_000_000_000
BASE_NS = 1_704_067_200_000_000_000  # 2024-01-01T00:00:00Z


def _digest(tag: str) -> str:
    return format_sha256_digest(tag.encode("utf-8"))


def _test_license() -> LicensePolicy:
    return LicensePolicy(
        license_id="synthetic-research-v1",
        cross_device=True,
        hosted_colab=True,
        display_allowed=True,
        derive_allowed=True,
        expires_at_ns=BASE_NS + 365 * DAY_NS,
    )


def _build_synthetic_bars_panel(
    *,
    asset_ids: tuple[str, ...],
    num_bars: int = 24,
) -> tuple[MatrixPanelInput, ObjectRef, ObjectRef]:
    dataset_ref = ObjectRef(
        kind="dataset_bars",
        id="us/synthetic_equities_1d",
        version=1,
        digest=_digest("dataset-bars-v1"),
    )
    universe_ref = ObjectRef(
        kind="dataset_bars",
        id="us/synthetic_universe_1d",
        version=1,
        digest=_digest("universe-bars-v1"),
    )
    cutoff_ns = BASE_NS + (num_bars + 1) * DAY_NS
    memberships = tuple(
        PitUniverseMembershipEntry(
            instrument_id=aid,
            listing_root=aid,
            effective_ts_ns=BASE_NS - 10 * DAY_NS,
            first_available_ts_ns=BASE_NS - 10 * DAY_NS,
            recorded_ts_ns=BASE_NS - 10 * DAY_NS,
            is_member=True,
        )
        for aid in asset_ids
    )
    bars: list[EquityBarRecord] = []
    for a_idx, aid in enumerate(asset_ids):
        base_px = Decimal(50 + 15 * a_idx)
        for t in range(num_bars):
            ts_ns = BASE_NS + t * DAY_NS
            # Deterministic non-collinear multi-frequency price trajectory in exact Decimal
            wave = Decimal(((t * (a_idx + 2) * 7 + a_idx * 3) % 19) - 9) / Decimal(10)
            trend = Decimal(t * (a_idx + 1)) / Decimal(5)
            close_px = base_px + trend + wave
            open_px = close_px - Decimal("0.25")
            high_px = close_px + Decimal("0.60")
            low_px = close_px - Decimal("0.55")
            vol_qty = Decimal(10_000 + 500 * a_idx + 130 * ((t + a_idx) % 7))
            amt_notional = close_px * vol_qty
            bars.append(
                EquityBarRecord(
                    instrument_id=aid,
                    listing_root=aid,
                    frequency="1d",
                    timezone="America/New_York",
                    calendar="XNYS",
                    adjustment_basis="point_in_time_total_return",
                    corporate_action_revision="rev0",
                    exchange_ts_ns=ts_ns,
                    first_available_ts_ns=ts_ns + 3_600_000_000_000,
                    recorded_ts_ns=ts_ns + 3_600_000_000_000,
                    gap_status="bar",
                    open_px=open_px,
                    high_px=high_px,
                    low_px=low_px,
                    close_px=close_px,
                    volume_qty=vol_qty,
                    amount_notional=amt_notional,
                )
            )
    panel = MatrixPanelInput.from_equity_bars(
        dataset_ref=dataset_ref,
        universe_ref=universe_ref,
        bars=bars,
        memberships=memberships,
        revisions=tuple(
            CorporateActionRevision(
                "rev0",
                aid,
                "split",
                "2024-01-01",
                Decimal(1),
                Decimal(1),
                BASE_NS,
                BASE_NS,
            )
            for aid in asset_ids
        ),
        decision_cutoff_ns=cutoff_ns,
        holdout_boundary_ns=cutoff_ns + 30 * DAY_NS,
    )
    return (panel, dataset_ref, universe_ref)


def _make_factor_def(
    *,
    factor_id: str,
    dataset_ref: ObjectRef,
    inputs: tuple[FactorInputBinding, ...],
    nodes: tuple[DagNode, ...],
    output_node: str,
    param_specs: tuple[ParameterSpec, ...] = (),
    missing_policy: str = "propagate_null",
    min_valid_obs: int = 1,
    review_state: str = "approved",
) -> FactorDefinitionVersion:
    ref = ObjectRef(
        kind="factor_definition",
        id=factor_id,
        version="1.0.0",
        digest=_digest(f"def:{factor_id}"),
    )
    deps = tuple({inp.ref for inp in inputs} | {dataset_ref})
    env = Envelope(
        ref=ref,
        source="synthetic_author",
        created_at_ns=BASE_NS + 25 * DAY_NS,
        as_of_ns=BASE_NS + 25 * DAY_NS,
        license=_test_license(),
        visibility_partition="dev",
        quality_status="verified",
        review_state=review_state,
        dependencies=deps,
        topics=("momentum",),
    )
    return FactorDefinitionVersion(
        envelope=env,
        inputs=inputs,
        nodes=nodes,
        output_node=output_node,
        unit="score",
        frequency="1d",
        universe_scope=UniverseScope(
            universe_id="us_synth",
            asset_classes=("equity",),
            calendar="XNYS",
            min_listing_age_bars=1,
        ),
        missing_policy=missing_policy,
        min_valid_obs=min_valid_obs,
        param_specs=param_specs,
    )


class BatchMatrixFactorMiningTests(unittest.TestCase):
    def test_joint_vwap_rows_and_exact_threshold(self):
        from fertile_finance.domain.factor_dag import _eval_dag_node
        from fertile_finance.domain.matrix_factor_mining import _eval_node_numpy
        from decimal import localcontext

        try:
            import numpy as np
        except ImportError:
            np = None
        for minimum, vol, expected in (
            (1, [None, 9, 1], 1),
            (2, [None, 9, 1], None),
            (2, [1, 9, 1], 1),
        ):
            from typing import Any

            args: dict[str, Any] = dict(
                node=DagNode("vwap", "vwap_ratio", ("p", "a", "v"), {"window": 3}),
                resolved_params={"window": 3},
                t_len=3,
                missing_policy="skip_missing_min_obs",
                min_valid_obs=minimum,
            )
            data = {"p": [100] * 3, "a": [100, None, 100], "v": vol}
            result = _eval_dag_node(
                **args,
                tensors={
                    k: {"A": [None if x is None else Decimal(x) for x in col]}
                    for k, col in data.items()
                },
                asset_ids=("A",),
            )
            self.assertEqual(result["A"][-1], expected)
            if np is not None:
                value = _eval_node_numpy(
                    np,
                    **args,
                    tensors={
                        k: np.array(col, dtype=float)[:, None]
                        for k, col in data.items()
                    },
                    n_assets=1,
                    block_shape=(3, 1),
                    np_dtype=np.float64,
                )[-1, 0]
                self.assertEqual(None if np.isnan(value) else value, expected)
        for prec in (6, 28, 34):
            with localcontext(prec=prec):
                result = _eval_dag_node(
                    node=DagNode("ratio", "safe_div", ("a", "b")),
                    resolved_params={"eps": Decimal(1)},
                    tensors={
                        "a": {"A": [Decimal(1)] * 2},
                        "b": {
                            "A": [
                                Decimal("1.00000000000000000000000000001"),
                                Decimal(1),
                            ]
                        },
                    },
                    asset_ids=("A",),
                    t_len=2,
                    missing_policy="propagate_null",
                    min_valid_obs=1,
                )
                self.assertIsNotNone(result["A"][0])
                self.assertIsNone(result["A"][1])

    def test_equal_time_is_one_period_and_insolvency_stops_compounding(self):
        from fertile_finance.domain.matrix_factor_mining import (
            _evaluate_time_series_events,
        )

        boundary, _ = _evaluate_time_series_events(
            panel_values={"A": (Decimal(1), None)},
            close_prices={
                "A": (Decimal("99.9999999999999999"), Decimal("100.9999999999999999"))
            },
            asset_ids=("A",),
            start_bar=0,
            t_len=2,
            horizon=1,
            cost_bps=Decimal("100.0000000000000001"),
        )
        self.assertEqual(boundary.directional_hit_rate, Decimal(1))
        for prices, signal, expected in (
            ({"A": (100, 110), "B": (100, 110)}, 1, "0.1"),
            ({"A": (100, 110), "B": (100, 90)}, 1, "0"),
            ({"A": (100, 600, 3600)}, -1, "-5"),
        ):
            n = len(prices["A"])
            metrics, _ = _evaluate_time_series_events(
                panel_values={a: (Decimal(signal),) * n for a in prices},
                close_prices={a: tuple(map(Decimal, v)) for a, v in prices.items()},
                asset_ids=tuple(prices),
                start_bar=0,
                t_len=n,
                horizon=1,
                cost_bps=Decimal(0),
            )
            self.assertEqual(metrics.evaluated_periods, 1)
            self.assertEqual(metrics.cumulative_net_return, Decimal(expected))

    def test_sharded_batch_dag_mining_parity_exact_cost_and_candidate_state(
        self,
    ) -> None:
        assets = ("AAPL", "AMZN", "GOOG", "META", "MSFT", "NVDA")
        panel, dataset_ref, _ = _build_synthetic_bars_panel(
            asset_ids=assets, num_bars=24
        )

        # Candidate 1: momentum + rolling mean + cs_zscore + clip
        def_mom = _make_factor_def(
            factor_id="alpha/cs_mom",
            dataset_ref=dataset_ref,
            inputs=(
                FactorInputBinding(
                    alias="close_px",
                    source_kind="dataset_column",
                    ref=dataset_ref,
                    column="close_px",
                ),
            ),
            nodes=(
                DagNode("ret", "pct_change", ("close_px",), {"periods": "$lag_p"}),
                DagNode("smooth", "rolling_mean", ("ret",), {"window": 3}),
                DagNode("z", "cs_zscore", ("smooth",)),
                DagNode(
                    "clipped",
                    "clip",
                    ("z",),
                    {"low": Decimal("-2.5"), "high": Decimal("2.5")},
                ),
            ),
            output_node="clipped",
            param_specs=(
                ParameterSpec("lag_p", "int", default=2, min_value=1, max_value=15),
            ),
            review_state="approved",  # Must STILL output candidate / independent_recomputed!
        )

        invalid = _make_factor_def(
            factor_id="alpha/bad",
            dataset_ref=dataset_ref,
            inputs=def_mom.inputs,
            nodes=(
                DagNode(
                    "bad",
                    "rolling_std",
                    ("close_px",),
                    {"window": 2, "ddof": Decimal("0.5")},
                ),
            ),
            output_node="bad",
        )
        isolated = run_batch_factor_mining(
            panel,
            (
                FactorMiningCandidateSpec("x" * 59, def_mom),
                FactorMiningCandidateSpec("bad", invalid),
            ),
        )
        self.assertEqual([f.candidate_id for f in isolated.failures], ["bad"])
        self.assertEqual(isolated.evaluations[0].candidate_id, "x" * 59)

        # Candidate 2: vwap_ratio + ema + decay_linear + winsorize + neutralize + cs_rank
        def_vwap_neut = _make_factor_def(
            factor_id="alpha/vwap_neutral",
            dataset_ref=dataset_ref,
            inputs=(
                FactorInputBinding(
                    alias="close_px",
                    source_kind="dataset_column",
                    ref=dataset_ref,
                    column="close_px",
                ),
                FactorInputBinding(
                    alias="amount_notional",
                    source_kind="dataset_column",
                    ref=dataset_ref,
                    column="amount_notional",
                ),
                FactorInputBinding(
                    alias="volume_qty",
                    source_kind="dataset_column",
                    ref=dataset_ref,
                    column="volume_qty",
                ),
            ),
            nodes=(
                DagNode(
                    "vr",
                    "vwap_ratio",
                    ("close_px", "amount_notional", "volume_qty"),
                    {"window": 3},
                ),
                DagNode("vr_ema", "ema", ("vr",), {"span": 3}),
                DagNode("vol_chg", "pct_change", ("volume_qty",), {"periods": 2}),
                DagNode("vol_dec", "decay_linear", ("vol_chg",), {"window": 3}),
                DagNode(
                    "vr_win",
                    "winsorize",
                    ("vr_ema",),
                    {"lower_q": Decimal("0.10"), "upper_q": Decimal("0.90")},
                ),
                DagNode("neut", "neutralize", ("vr_win", "vol_dec")),
                DagNode("rk", "cs_rank", ("neut",)),
            ),
            output_node="rk",
        )

        # Candidate 3: ts_rank + rolling_std + where_regime + arithmetic ops
        def_regime = _make_factor_def(
            factor_id="alpha/regime_blend",
            dataset_ref=dataset_ref,
            inputs=(
                FactorInputBinding(
                    alias="close_px",
                    source_kind="dataset_column",
                    ref=dataset_ref,
                    column="close_px",
                ),
                FactorInputBinding(
                    alias="high_px",
                    source_kind="dataset_column",
                    ref=dataset_ref,
                    column="high_px",
                ),
            ),
            nodes=(
                DagNode("d_px", "delta", ("close_px",), {"periods": 2}),
                DagNode("vol_std", "rolling_std", ("d_px",), {"window": 4}),
                DagNode("ts_rk", "ts_rank", ("close_px",), {"window": 4}),
                DagNode("spread", "sub", ("high_px", "close_px")),
                DagNode(
                    "ratio",
                    "safe_div",
                    ("d_px", "spread"),
                    {"eps": Decimal("0.0001")},
                ),
                DagNode(
                    "picked",
                    "where_regime",
                    ("vol_std", "ts_rk", "ratio"),
                    {"threshold": Decimal("0.5")},
                ),
            ),
            output_node="picked",
        )

        candidates = (
            FactorMiningCandidateSpec(
                candidate_id="cand/mom_lag2",
                definition=def_mom,
                parameter_values={"lag_p": 2},
            ),
            FactorMiningCandidateSpec(
                candidate_id="cand/mom_lag4",
                definition=def_mom,
                parameter_values={"lag_p": 4},
            ),
            FactorMiningCandidateSpec(
                candidate_id="cand/vwap_neutral",
                definition=def_vwap_neut,
            ),
            FactorMiningCandidateSpec(
                candidate_id="cand/regime_blend",
                definition=def_regime,
            ),
        )

        # Reject floating-point cost_bps strictly:
        with self.assertRaises(PrecisionViolationError):
            MatrixFactorMiningConfig(cost_bps=5.0)  # type: ignore[arg-type]

        cfg_dec_1 = MatrixFactorMiningConfig(
            requested_backend="decimal_exact",
            block_shape=(8, 3),
            candidate_batch_size=2,
            num_shards=1,
            cost_bps=Decimal("15"),
            quantile_count=3,
            min_cross_section=5,
            sub_window_count=2,
        )
        cfg_dec_3 = replace(cfg_dec_1, num_shards=2, candidate_batch_size=1)

        from fertile_finance.domain.matrix_factor_mining import (
            plan_factor_mining_shards,
            execute_factor_mining_shard,
            merge_factor_mining_shards,
            MatrixFactorMiningError,
        )

        plans = plan_factor_mining_shards(
            candidates, candidate_batch_size=1, num_shards=2
        )
        shards = [execute_factor_mining_shard(panel, p, cfg_dec_3) for p in plans]
        for invalid, ids in (
            (shards[:1], None),
            (shards, ["dup", "dup"]),
            ([shards[0], replace(shards[1], panel_digest="mismatch")], None),
        ):
            with self.assertRaises(MatrixFactorMiningError):
                merge_factor_mining_shards(panel, invalid, ordered_candidate_ids=ids)
        rep_1 = run_batch_factor_mining(panel, candidates, cfg_dec_1)
        rep_3 = run_batch_factor_mining(panel, candidates, cfg_dec_3)

        self.assertEqual(len(rep_1.failures), 0)
        self.assertEqual(len(rep_1.evaluations), 4)
        self.assertEqual(
            [e.panel_ref for e in rep_1.evaluations],
            [e.panel_ref for e in rep_3.evaluations],
        )

        for ev in rep_1.evaluations:
            self.assertEqual(ev.review_state, "candidate")
            self.assertEqual(ev.verification_state, "independent_recomputed")
            self.assertFalse(ev.trading_enabled)
            self.assertEqual(ev.observation_snapshot.envelope.review_state, "candidate")
            self.assertEqual(ev.candidate_definition.envelope.review_state, "candidate")
            self.assertEqual(ev.evaluation_mode, "cross_sectional_panel")
            self.assertEqual(ev.ic_applicability, "applicable")
            self.assertIsNotNone(ev.cross_sectional_ic)
            self.assertIsNotNone(ev.cross_sectional_rank_ic)
            self.assertGreater(ev.coverage_ratio, Decimal("0.5"))
            self.assertIsNotNone(ev.portfolio_metrics)
            assert ev.portfolio_metrics is not None
            top_q = ev.portfolio_metrics.quantiles[-1]
            assert (
                top_q.cumulative_gross_return is not None
                and top_q.cumulative_net_return is not None
            )
            self.assertLess(top_q.cumulative_net_return, top_q.cumulative_gross_return)
            self.assertEqual(len(ev.stability_metrics.sub_windows), 2)
            self.assertGreaterEqual(len(ev.stability_metrics.regimes), 1)

        # Canonical JSON round-trip check (forbids floats!):
        decoded_report = decode(rep_1.encode_canonical())
        self.assertEqual(decoded_report["review_state"], "candidate")
        self.assertEqual(decoded_report["verification_state"], "independent_recomputed")

        # Also test auto / numpy vectorized backend when numpy is installed!
        avail = probe_available_matrix_backends()
        cfg_auto = MatrixFactorMiningConfig(
            requested_backend="auto",
            compute_dtype="float64",
            block_shape=(7, 2),
            candidate_batch_size=2,
            num_shards=2,
            cost_bps=Decimal("15"),
            quantile_count=3,
            min_cross_section=5,
            abs_tol=Decimal("0.00001"),
        )
        rep_auto = run_batch_factor_mining(panel, candidates, cfg_auto)
        self.assertEqual(len(rep_auto.failures), 0)
        self.assertEqual(len(rep_auto.evaluations), 4)
        self.assertTrue(rep_auto.aggregate_receipt.spotcheck_passed)
        self.assertGreater(rep_auto.aggregate_receipt.peak_memory_bytes, 0)
        self.assertGreater(rep_auto.aggregate_receipt.runtime_ns, 0)
        self.assertGreater(rep_auto.aggregate_receipt.spotcheck_cells, 0)
        self.assertLessEqual(
            rep_auto.aggregate_receipt.max_abs_diff, Decimal("0.00001")
        )
        if avail["numpy"] and not avail["torch_cpu"]:
            self.assertEqual(rep_auto.aggregate_receipt.actual_backend, "numpy")

        # Verify panel cell parity between auto/vectorized and decimal_exact:
        for ev_ref, ev_vec in zip(rep_1.evaluations, rep_auto.evaluations, strict=True):
            for aid in assets:
                for v_r, v_v in zip(
                    ev_ref.panel_values[aid], ev_vec.panel_values[aid], strict=True
                ):
                    if v_r is None:
                        self.assertIsNone(v_v)
                    else:
                        self.assertIsNotNone(v_v)
                        assert v_v is not None
                        self.assertLessEqual(abs(v_r - v_v), Decimal("0.000001"))

    def test_single_asset_and_small_cross_section_strictly_refuse_cross_sectional_ic(
        self,
    ) -> None:
        # 1. Single-asset panel (N == 1): cross_sectional_ic MUST be None!
        panel_1, ds_1, _ = _build_synthetic_bars_panel(asset_ids=("SPY",), num_bars=22)
        def_ts = _make_factor_def(
            factor_id="alpha/spy_ts_mom",
            dataset_ref=ds_1,
            inputs=(
                FactorInputBinding(
                    alias="close_px",
                    source_kind="dataset_column",
                    ref=ds_1,
                    column="close_px",
                ),
            ),
            nodes=(
                DagNode("ret", "pct_change", ("close_px",), {"periods": 3}),
                DagNode("ma", "rolling_mean", ("ret",), {"window": 2}),
            ),
            output_node="ma",
        )
        cfg = MatrixFactorMiningConfig(
            requested_backend="auto",
            min_cross_section=5,
            cost_bps=Decimal("10"),
        )
        rep_single = run_batch_factor_mining(
            panel_1,
            (FactorMiningCandidateSpec("cand/spy_mom", def_ts),),
            cfg,
        )
        self.assertEqual(len(rep_single.failures), 0)
        self.assertEqual(len(rep_single.evaluations), 1)
        ev1 = rep_single.evaluations[0]
        self.assertEqual(ev1.evaluation_mode, "single_asset_time_series")
        self.assertEqual(ev1.ic_applicability, "not_applicable_single_asset")
        self.assertIsNone(ev1.cross_sectional_ic)
        self.assertIsNone(ev1.cross_sectional_rank_ic)
        self.assertIsNone(ev1.cross_sectional_icir)
        self.assertIsNone(ev1.cross_sectional_rank_icir)
        self.assertEqual(ev1.valid_ic_sessions, 0)
        self.assertIsNone(ev1.portfolio_metrics)
        self.assertIsNotNone(ev1.time_series_metrics)
        assert ev1.time_series_metrics is not None
        self.assertGreater(ev1.time_series_metrics.active_signals, 0)
        self.assertIsNotNone(ev1.time_series_metrics.directional_hit_rate)
        self.assertIsNotNone(ev1.time_series_metrics.mean_net_return)
        self.assertIsNotNone(ev1.time_series_metrics.mean_gross_return)
        assert (
            ev1.time_series_metrics.mean_net_return is not None
            and ev1.time_series_metrics.mean_gross_return is not None
        )
        self.assertLess(
            ev1.time_series_metrics.mean_net_return,
            ev1.time_series_metrics.mean_gross_return,
        )
        self.assertEqual(ev1.stability_metrics.metric_kind, "time_series_net_return")

        # Contract invariant guard: fabricating non-null cross_sectional_ic on single-asset raises!
        with self.assertRaises(MatrixFactorMiningError):
            replace(ev1, cross_sectional_ic=Decimal("0.12"))

        # 2. Small cross-section (N = 3 < min_cross_section = 5): also refuses cross-sectional IC!
        panel_3, ds_3, _ = _build_synthetic_bars_panel(
            asset_ids=("AAPL", "MSFT", "NVDA"), num_bars=20
        )
        def_3 = _make_factor_def(
            factor_id="alpha/small_cs",
            dataset_ref=ds_3,
            inputs=(
                FactorInputBinding(
                    alias="close_px",
                    source_kind="dataset_column",
                    ref=ds_3,
                    column="close_px",
                ),
            ),
            nodes=(DagNode("ret", "pct_change", ("close_px",), {"periods": 2}),),
            output_node="ret",
        )
        rep_small = run_batch_factor_mining(
            panel_3,
            (FactorMiningCandidateSpec("cand/small_cs", def_3),),
            cfg,
        )
        ev3 = rep_small.evaluations[0]
        self.assertEqual(ev3.evaluation_mode, "small_cross_section_time_series")
        self.assertEqual(ev3.ic_applicability, "insufficient_cross_section")
        self.assertIsNone(ev3.cross_sectional_ic)
        self.assertIsNone(ev3.cross_sectional_rank_ic)
        self.assertIsNotNone(ev3.time_series_metrics)

    def test_degenerate_and_faulty_candidates_isolated_without_crashing_siblings(
        self,
    ) -> None:
        assets = ("AAPL", "AMZN", "GOOG", "META", "MSFT")
        panel, dataset_ref, _ = _build_synthetic_bars_panel(
            asset_ids=assets, num_bars=16
        )

        valid_def = _make_factor_def(
            factor_id="alpha/valid_sibling",
            dataset_ref=dataset_ref,
            inputs=(
                FactorInputBinding(
                    alias="close_px",
                    source_kind="dataset_column",
                    ref=dataset_ref,
                    column="close_px",
                ),
            ),
            nodes=(
                DagNode("ret", "pct_change", ("close_px",), {"periods": "$p"}),
                DagNode("rk", "cs_rank", ("ret",)),
            ),
            output_node="rk",
            param_specs=(
                ParameterSpec("p", "int", default=2, min_value=1, max_value=10),
            ),
        )

        # 1. Insufficient warmup (window=16 -> warmup=15 >= 16 - 1)
        warmup_def = _make_factor_def(
            factor_id="alpha/too_long_warmup",
            dataset_ref=dataset_ref,
            inputs=(
                FactorInputBinding(
                    alias="close_px",
                    source_kind="dataset_column",
                    ref=dataset_ref,
                    column="close_px",
                ),
            ),
            nodes=(DagNode("ma", "rolling_mean", ("close_px",), {"window": 16}),),
            output_node="ma",
        )

        # 2. Degenerate zero-variance cross-section (close_px - close_px == 0 everywhere)
        zero_var_def = _make_factor_def(
            factor_id="alpha/zero_var",
            dataset_ref=dataset_ref,
            inputs=(
                FactorInputBinding(
                    alias="close_px",
                    source_kind="dataset_column",
                    ref=dataset_ref,
                    column="close_px",
                ),
            ),
            nodes=(DagNode("flat", "sub", ("close_px", "close_px")),),
            output_node="flat",
        )

        # 3. Missing upstream column
        missing_col_def = _make_factor_def(
            factor_id="alpha/missing_col",
            dataset_ref=dataset_ref,
            inputs=(
                FactorInputBinding(
                    alias="unprovided",
                    source_kind="dataset_column",
                    ref=dataset_ref,
                    column="vwap_unprovided",
                ),
            ),
            nodes=(DagNode("lg", "lag", ("unprovided",), {"periods": 1}),),
            output_node="lg",
        )

        # 4. PIT lookahead violation via raw dict with negative lag periods = -1
        lookahead_raw = valid_def.to_dict()
        lookahead_raw["nodes"] = [
            {
                "node_id": "future_leak",
                "op": "lag",
                "args": ["close_px"],
                "params": {"periods": {"type": "int", "value": -1}},
            }
        ]
        lookahead_raw["output_node"] = "future_leak"

        batch = (
            FactorMiningCandidateSpec("cand/fail_warmup", warmup_def),
            FactorMiningCandidateSpec(
                "cand/ok_1", valid_def, parameter_values={"p": 2}
            ),
            FactorMiningCandidateSpec("cand/fail_zero_var", zero_var_def),
            FactorMiningCandidateSpec("cand/fail_missing_col", missing_col_def),
            FactorMiningCandidateSpec("cand/fail_lookahead", lookahead_raw),
            FactorMiningCandidateSpec(
                "cand/fail_param_bounds", valid_def, parameter_values={"p": 99}
            ),
            FactorMiningCandidateSpec(
                "cand/ok_2", valid_def, parameter_values={"p": 3}
            ),
        )

        report = run_batch_factor_mining(
            panel,
            batch,
            MatrixFactorMiningConfig(
                requested_backend="auto",
                candidate_batch_size=2,
                num_shards=2,
            ),
        )
        self.assertEqual(
            [e.candidate_id for e in report.evaluations],
            ["cand/ok_1", "cand/ok_2"],
        )
        fail_map = {f.candidate_id: f.failure_code for f in report.failures}
        self.assertEqual(
            fail_map,
            {
                "cand/fail_warmup": "insufficient_warmup",
                "cand/fail_zero_var": "degenerate_zero_variance",
                "cand/fail_missing_col": "missing_upstream_column",
                "cand/fail_lookahead": "pit_lookahead_violation",
                "cand/fail_param_bounds": "invalid_candidate_contract",
            },
        )


class ShardedMatrixCorrelationTests(unittest.TestCase):
    def _build_factor_series_fixture(
        self, count: int = 11
    ) -> tuple[
        tuple[FactorPanelSeriesInput, ...],
        tuple[int, ...],
        dict[str, tuple[Decimal, ...]],
        ObjectRef,
        ObjectRef,
    ]:
        assets = ("AAPL", "AMZN", "GOOG", "MSFT", "NVDA")
        t_len = 16
        timestamps = tuple(BASE_NS + t * DAY_NS for t in range(t_len))
        universe_ref = ObjectRef(
            kind="dataset_bars",
            id="us/corr_universe_1d",
            version=1,
            digest=_digest("corr-univ"),
        )
        dataset_ref = ObjectRef(
            kind="dataset_bars",
            id="us/corr_bars_1d",
            version=1,
            digest=_digest("corr-ds"),
        )
        closes: dict[str, tuple[Decimal, ...]] = {
            aid: tuple(
                Decimal(100 + 10 * a_i)
                + Decimal(((t * (a_i + 3) * 5) % 17) - 8) / Decimal(4)
                + Decimal(t) / Decimal(3)
                for t in range(t_len)
            )
            for a_i, aid in enumerate(assets)
        }

        inputs: list[FactorPanelSeriesInput] = []
        for f_idx in range(count):
            f_ref = ObjectRef(
                kind="factor_panel",
                id=f"alpha/factor_{f_idx:02d}",
                version=1,
                digest=_digest(f"factor-panel-{f_idx}"),
            )
            by_asset: dict[str, list[Decimal | None]] = {}
            for a_i, aid in enumerate(assets):
                series: list[Decimal | None] = []
                for t in range(t_len):
                    if f_idx == 6 and (t * len(assets) + a_i) >= 5:
                        # Sparse factor with only 5 valid observations (< min_valid_pairs=12)
                        series.append(None)
                    elif f_idx == 4:
                        # Strongly positively correlated with factor_00 (+ tiny deterministic perturbation)
                        base0 = Decimal((t * 3 + a_i * 5) % 23) + Decimal(t) / Decimal(
                            2
                        )
                        noise = Decimal((t + a_i) % 3) / Decimal(50)
                        series.append(base0 + noise)
                    elif f_idx == 7:
                        # Strongly negatively correlated with factor_01
                        base1 = Decimal(((t * 7 + a_i * 11 + 3) % 29) - 14) / Decimal(3)
                        series.append(-base1 + Decimal(t % 2) / Decimal(100))
                    else:
                        # Independent factor with occasional missing observations and ties
                        if (t + f_idx + a_i) % 19 == 0:
                            series.append(None)
                        elif f_idx == 0:
                            series.append(
                                Decimal((t * 3 + a_i * 5) % 23)
                                + Decimal(t) / Decimal(2)
                            )
                        elif f_idx == 1:
                            series.append(
                                Decimal(((t * 7 + a_i * 11 + 3) % 29) - 14) / Decimal(3)
                            )
                        else:
                            raw_v = (
                                (
                                    (t + 1) * (f_idx + 2) * 13
                                    + (a_i + 1) * (f_idx + 5) * 7
                                )
                                % 37
                            ) - 18
                            series.append(Decimal(raw_v) / Decimal(4))
                by_asset[aid] = series
            inputs.append(
                FactorPanelSeriesInput(factor_ref=f_ref, values_by_asset=by_asset)
            )
        return (tuple(inputs), timestamps, closes, universe_ref, dataset_ref)

    def test_multi_shard_pearson_and_spearman_parity_and_spotcheck(self) -> None:
        inputs, timestamps, closes, univ_ref, ds_ref = (
            self._build_factor_series_fixture(count=9)
        )
        avail = probe_correlation_backends()
        fast_backend = "numpy" if avail["numpy"] else "stdlib_float64"

        for method in ("pearson", "spearman"):
            for target in ("factor_value", "factor_return"):
                min_pairs = 12 if target == "factor_value" else 6
                cfg_ref = MatrixCorrelationConfig(
                    matrix_id=f"corr/{method}_{target}",
                    matrix_version=1,
                    universe_ref=univ_ref,
                    dataset_snapshot_refs=(ds_ref,),
                    window_start_ns=timestamps[0],
                    window_end_ns=timestamps[-1],
                    frequency="1d",
                    target=target,
                    method=method,
                    missing_pair_rule="pairwise_complete",
                    min_valid_pairs=min_pairs,
                    block_size=4,
                    num_shards=1,
                    requested_backend="decimal_exact",
                    max_allowed_abs_diff=Decimal("0.00001"),
                )
                cfg_sharded_fast = replace(
                    cfg_ref,
                    num_shards=3,
                    requested_backend=fast_backend,
                )
                cfg_sharded_exact_3 = replace(cfg_ref, num_shards=3)

                b_ref = compute_sharded_factor_correlation_matrix(
                    inputs,
                    timestamps_ns=timestamps,
                    config=cfg_ref,
                    close_prices=closes,
                )
                b_exact_3 = compute_sharded_factor_correlation_matrix(
                    inputs,
                    timestamps_ns=timestamps,
                    config=cfg_sharded_exact_3,
                    close_prices=closes,
                )
                # 1-shard vs 3-shard exact computation produces byte-identical ObjectRef digest!
                self.assertEqual(b_ref.matrix_ref, b_exact_3.matrix_ref)
                self.assertEqual(
                    b_ref.matrix.encode_canonical(),
                    b_exact_3.matrix.encode_canonical(),
                )

                b_fast = compute_sharded_factor_correlation_matrix(
                    inputs,
                    timestamps_ns=timestamps,
                    config=cfg_sharded_fast,
                    close_prices=closes,
                )
                self.assertEqual(b_fast.aggregate_receipt.actual_backend, fast_backend)
                self.assertTrue(b_fast.aggregate_receipt.spotcheck_passed)
                self.assertLessEqual(
                    b_fast.aggregate_receipt.max_abs_diff, Decimal("0.00001")
                )
                self.assertEqual(len(b_fast.matrix.tiles), 6)  # 3x3 upper triangle

                all_refs = tuple(x.factor_ref for x in inputs)
                sub_ref = query_correlation_submatrix(
                    b_ref.matrix, b_ref.tile_store, all_refs
                )
                sub_fast = query_correlation_submatrix(
                    b_fast.matrix, b_fast.tile_store, all_refs
                )

                for i in range(9):
                    # Sparse factor index 6 has < min_valid_pairs -> diagonal MUST be None!
                    if i == 6:
                        self.assertIsNone(sub_fast.values[i][i])
                    else:
                        self.assertEqual(sub_fast.values[i][i], Decimal("1"))
                    for j in range(9):
                        # Symmetry check:
                        self.assertEqual(sub_fast.values[i][j], sub_fast.values[j][i])
                        self.assertEqual(
                            sub_fast.pair_counts[i][j],
                            sub_fast.pair_counts[j][i],
                        )
                        v_r = sub_ref.values[i][j]
                        v_f = sub_fast.values[i][j]
                        if v_r is None:
                            self.assertIsNone(v_f)
                        else:
                            self.assertIsNotNone(v_f)
                            assert v_f is not None
                            self.assertGreaterEqual(v_f, Decimal("-1"))
                            self.assertLessEqual(v_f, Decimal("1"))
                            self.assertLessEqual(abs(v_r - v_f), Decimal("0.000001"))

    def test_spotcheck_rejects_corrupted_tile_beyond_tolerance(self) -> None:
        inputs, timestamps, _, univ_ref, ds_ref = self._build_factor_series_fixture(
            count=4
        )
        cfg = MatrixCorrelationConfig(
            matrix_id="corr/spotcheck_guard",
            matrix_version=1,
            universe_ref=univ_ref,
            dataset_snapshot_refs=(ds_ref,),
            window_start_ns=timestamps[0],
            window_end_ns=timestamps[-1],
            method="pearson",
            min_valid_pairs=10,
            block_size=2,
            num_shards=2,
            requested_backend="stdlib_float64",
            max_allowed_abs_diff=Decimal("0.00001"),
        )
        from fertile_finance.domain.factor_corr_matrix import (
            encode_correlation_tile_payload,
        )
        from fertile_finance.domain.matrix_factor_correlation import (
            ComputedTileArtifact,
            CorrelationShardResult,
            execute_correlation_shard,
            merge_correlation_shards,
        )

        shards = plan_correlation_shards(4, block_size=2, num_shards=2)
        results = [
            execute_correlation_shard(sp, inputs, timestamps_ns=timestamps, config=cfg)
            for sp in shards
        ]
        # Tamper with off-diagonal tile (0, 1) value by +0.05 (recomputing tile sha256 so digest passes,
        # forcing merger's seeded CPU Decimal spot-check to catch the numerical corruption!).
        corrupted_results: list[CorrelationShardResult] = []
        for res in results:
            new_tiles: list[ComputedTileArtifact] = []
            for art in res.tiles:
                if art.descriptor.coords == (0, 1):
                    parsed = json.loads(art.payload_bytes.decode("ascii"))
                    bad_vals = parsed["values"]
                    bad_vals[0][0] = "0.85"
                    bad_bytes, bad_sha, bad_min = encode_correlation_tile_payload(
                        bad_vals,
                        parsed["pair_counts"],
                        is_diagonal_block=False,
                        min_valid_pairs=10,
                    )
                    bad_desc = replace(
                        art.descriptor, sha256=bad_sha, min_pairs=bad_min
                    )
                    new_tiles.append(
                        ComputedTileArtifact(bad_desc, bad_bytes, art.spotcheck_cells)
                    )
                else:
                    new_tiles.append(art)
            corrupted_results.append(replace(res, tiles=tuple(new_tiles)))

        with self.assertRaises(CorrelationSpotcheckError):
            merge_correlation_shards(
                inputs,
                corrupted_results,
                timestamps_ns=timestamps,
                config=cfg,
            )

    def test_incremental_factor_append_reuses_existing_tiles_and_partial_read_and_pruning(
        self,
    ) -> None:
        inputs_all, timestamps, _, univ_ref, ds_ref = self._build_factor_series_fixture(
            count=11
        )
        # Base F = 8 factors with block_size = 3:
        # Blocks 0 (0..2) and 1 (3..5) are FULL (3 tiles: (0,0), (0,1), (1,1));
        # Block 2 (6..7) is a PARTIAL tail block of length 2.
        base_inputs = inputs_all[:8]
        added_inputs = inputs_all[
            8:
        ]  # K = 3 new factors -> F_new = 11 (4 blocks -> 10 tiles)

        base_cfg = MatrixCorrelationConfig(
            matrix_id="corr/incremental_spearman",
            matrix_version=1,
            universe_ref=univ_ref,
            dataset_snapshot_refs=(ds_ref,),
            window_start_ns=timestamps[0],
            window_end_ns=timestamps[-1],
            method="spearman",
            missing_pair_rule="pairwise_complete",
            min_valid_pairs=12,
            block_size=3,
            num_shards=2,
            requested_backend="auto",
        )
        base_bundle = compute_sharded_factor_correlation_matrix(
            base_inputs,
            timestamps_ns=timestamps,
            config=base_cfg,
        )
        self.assertEqual(len(base_bundle.matrix.tiles), 6)

        mutated = replace(
            base_inputs[0],
            values_by_asset={
                a: tuple(reversed(v)) for a, v in base_inputs[0].values_by_asset.items()
            },
        )
        with self.assertRaises(IncrementalAppendError):
            append_factors_to_correlation_matrix(
                base_bundle.matrix,
                base_bundle.tile_store,
                existing_factor_inputs=(mutated, *base_inputs[1:]),
                appended_factor_inputs=added_inputs,
                new_version=2,
                timestamps_ns=timestamps,
            )
        appended_bundle = append_factors_to_correlation_matrix(
            base_bundle.matrix,
            base_bundle.tile_store,
            existing_factor_inputs=base_inputs,
            appended_factor_inputs=added_inputs,
            new_version=2,
            timestamps_ns=timestamps,
            num_shards=2,
            requested_backend="auto",
        )
        # Complete old tiles (0,0), (0,1), (1,1) MUST be reused by SHA-256 without recomputation!
        self.assertEqual(
            appended_bundle.reused_tile_coords,
            ((0, 0), (0, 1), (1, 1)),
        )
        self.assertEqual(
            appended_bundle.computed_tile_coords,
            ((0, 2), (0, 3), (1, 2), (1, 3), (2, 2), (2, 3), (3, 3)),
        )
        for reused_c in ((0, 0), (0, 1), (1, 1)):
            self.assertEqual(
                appended_bundle.matrix.tiles[reused_c].sha256,
                base_bundle.matrix.tiles[reused_c].sha256,
            )

        # Verify full 11x11 matrix matches fresh 11-factor build cell-for-cell:
        fresh_11 = compute_sharded_factor_correlation_matrix(
            inputs_all,
            timestamps_ns=timestamps,
            config=replace(base_cfg, matrix_version=2),
        )
        all_refs = tuple(x.factor_ref for x in inputs_all)
        sub_inc = query_correlation_submatrix(
            appended_bundle.matrix, appended_bundle.tile_store, all_refs
        )
        sub_fresh = query_correlation_submatrix(
            fresh_11.matrix, fresh_11.tile_store, all_refs
        )
        self.assertEqual(sub_inc.values, sub_fresh.values)
        self.assertEqual(sub_inc.pair_counts, sub_fresh.pair_counts)

        # Listwise-complete incremental append is forbidden:
        listwise_base = compute_sharded_factor_correlation_matrix(
            base_inputs,
            timestamps_ns=timestamps,
            config=replace(base_cfg, missing_pair_rule="listwise_complete"),
        )
        with self.assertRaises(IncrementalAppendError):
            append_factors_to_correlation_matrix(
                listwise_base.matrix,
                listwise_base.tile_store,
                existing_factor_inputs=base_inputs,
                appended_factor_inputs=added_inputs,
                new_version=2,
                timestamps_ns=timestamps,
            )

        # Directory persistence + Block-Slice Partial Read (proving non-intersecting tiles are NEVER read!):
        with tempfile.TemporaryDirectory() as tmpdir:
            tmp_path = Path(tmpdir)
            appended_bundle.tile_store.write_to_directory(
                tmp_path, appended_bundle.matrix
            )
            loaded_mat, lazy_store = CorrelationTileStore.from_directory(tmp_path)
            self.assertEqual(len(lazy_store.read_history), 0)

            # Delete an UNTOUCHED tile file (1, 2) to prove partial slice query for blocks {0, 3} never touches it!
            (tmp_path / "tile_0001_0002.json").unlink()

            subset_refs = (
                all_refs[1],
                all_refs[9],
                all_refs[10],
            )  # blocks 0 and 3 only
            partial = query_correlation_submatrix(loaded_mat, lazy_store, subset_refs)
            self.assertEqual(
                partial.touched_tile_coords,
                ((0, 0), (0, 3), (3, 3)),
            )
            self.assertEqual(
                set(lazy_store.read_history),
                {(0, 0), (0, 3), (3, 3)},
            )
            self.assertEqual(len(partial.values), 3)

            # Corrupting a TOUCHED tile file (0, 3) fails closed on SHA-256 verification:
            (tmp_path / "tile_0000_0003.json").write_bytes(b'{"tampered":true}')
            with self.assertRaises(MatrixCorrelationKernelError):
                query_correlation_submatrix(loaded_mat, lazy_store, subset_refs)

        # Priority Redundancy Screening (|corr| > 0.75):
        # factor_00 and factor_04 have corr > 0.95; give factor_04 HIGHER priority than factor_00!
        # factor_01 and factor_07 have corr < -0.95 (|corr| > 0.95); give factor_01 higher priority than factor_07!
        priorities: dict[ObjectRef, Decimal] = {
            ref: Decimal(100 - idx) for idx, ref in enumerate(all_refs)
        }
        priorities[all_refs[4]] = Decimal("250")  # Beats factor_00 (100)!
        priorities[all_refs[1]] = Decimal("240")  # Beats factor_07 (93)!

        appended_bundle.tile_store.reset_read_history()
        screen = screen_redundant_factors(
            appended_bundle.matrix,
            appended_bundle.tile_store,
            max_corr_threshold=Decimal("0.75"),
            priority_scores=priorities,
            insufficient_pairs_policy="prune_unverified",
        )
        # factor_04 retained & factor_00 pruned; factor_01 retained & factor_07 pruned;
        # sparse factor_06 pruned due to insufficient_self_observations under prune_unverified!
        self.assertIn(all_refs[4], screen.retained_refs)
        self.assertIn(all_refs[0], screen.pruned_refs)
        self.assertIn(all_refs[1], screen.retained_refs)
        self.assertIn(all_refs[7], screen.pruned_refs)
        self.assertIn(all_refs[6], screen.pruned_refs)

        decisions_by_pruned = {d.pruned_ref: d for d in screen.prune_decisions}
        d0 = decisions_by_pruned[all_refs[0]]
        self.assertEqual(d0.reason, "exceeds_max_corr_threshold")
        self.assertEqual(d0.dominant_retained_ref, all_refs[4])
        assert d0.trigger_correlation is not None
        self.assertGreater(d0.trigger_correlation, Decimal("0.75"))

        d7 = decisions_by_pruned[all_refs[7]]
        self.assertEqual(d7.reason, "exceeds_max_corr_threshold")
        self.assertEqual(d7.dominant_retained_ref, all_refs[1])
        assert d7.trigger_correlation is not None
        self.assertLess(d7.trigger_correlation, Decimal("-0.75"))

        # Verify all remaining off-diagonal pairs in retained_submatrix satisfy |corr| <= 0.75:
        m_ret = len(screen.retained_refs)
        for r in range(m_ret):
            self.assertEqual(screen.retained_submatrix[r][r], Decimal("1"))
            for c in range(r + 1, m_ret):
                cell = screen.retained_submatrix[r][c]
                assert cell is not None
                self.assertLessEqual(abs(cell), Decimal("0.75"))

        decoded_screen = decode(screen.encode_canonical())
        self.assertEqual(decoded_screen["max_corr_threshold"], "0.75")

    def test_cross_section_intersection_missing_rule_and_reference_tracker(
        self,
    ) -> None:
        from fertile_finance.domain.factor_corr_matrix import (
            CorrelationReferenceTracker,
        )

        inputs, timestamps, _, univ_ref, ds_ref = self._build_factor_series_fixture(
            count=5
        )
        avail = probe_correlation_backends()
        fast_backend = "numpy" if avail["numpy"] else "stdlib_float64"

        cfg_dec = MatrixCorrelationConfig(
            matrix_id="corr/cs_intersection",
            matrix_version=1,
            universe_ref=univ_ref,
            dataset_snapshot_refs=(ds_ref,),
            window_start_ns=timestamps[0],
            window_end_ns=timestamps[-1],
            method="spearman",
            missing_pair_rule="cross_section_intersection",
            min_valid_pairs=10,
            block_size=2,
            num_shards=2,
            requested_backend="decimal_exact",
        )
        cfg_fast = replace(cfg_dec, requested_backend=fast_backend)
        b_dec = compute_sharded_factor_correlation_matrix(
            inputs, timestamps_ns=timestamps, config=cfg_dec
        )
        b_fast = compute_sharded_factor_correlation_matrix(
            inputs, timestamps_ns=timestamps, config=cfg_fast
        )
        refs = tuple(x.factor_ref for x in inputs)
        s_dec = query_correlation_submatrix(b_dec.matrix, b_dec.tile_store, refs)
        s_fast = query_correlation_submatrix(b_fast.matrix, b_fast.tile_store, refs)
        self.assertEqual(s_dec.pair_counts, s_fast.pair_counts)
        for i in range(5):
            for j in range(5):
                vr, vf = s_dec.values[i][j], s_fast.values[i][j]
                if vr is None:
                    self.assertIsNone(vf)
                else:
                    assert vf is not None
                    self.assertLessEqual(abs(vr - vf), Decimal("0.000001"))

        tracker = CorrelationReferenceTracker()
        study_ref = ObjectRef(
            kind="study_run",
            id="studies/combo_opt_run_01",
            version=1,
            digest=_digest("study-run-01"),
        )
        rec = tracker.record_consumption(
            b_fast.matrix,
            study_ref=study_ref,
            query_factor_refs=(refs[0], refs[4]),
            recorded_at_ns=timestamps[-1] + DAY_NS,
        )
        self.assertEqual(rec.consumed_tiles, ((0, 0), (0, 2), (2, 2)))
        self.assertEqual(tracker.studies_for_matrix(b_fast.matrix_ref), (study_ref,))


class OperatorCoverageAndFaultInjectionTests(unittest.TestCase):
    def test_remaining_dag_operators_with_missing_values_and_pit_visibility_isolation(
        self,
    ) -> None:
        from unittest.mock import patch

        assets = ("AAPL", "AMZN", "GOOG", "META", "MSFT")
        base_panel, dataset_ref, universe_ref = _build_synthetic_bars_panel(
            asset_ids=assets, num_bars=20
        )

        # Inject sparse None values into an extra upstream factor panel + 1 future-visible column
        up_good_ref = ObjectRef(
            kind="factor_panel",
            id="alpha/upstream_sparse",
            version=1,
            digest=_digest("up-sparse"),
        )
        up_leak_ref = ObjectRef(
            kind="factor_panel",
            id="alpha/upstream_future_leak",
            version=1,
            digest=_digest("up-leak"),
        )
        sparse_series: dict[str, tuple[Decimal | None, ...]] = {}
        vis_good: dict[str, tuple[int | None, ...]] = {}
        vis_leak: dict[str, tuple[int | None, ...]] = {}
        for a_i, aid in enumerate(assets):
            vals: list[Decimal | None] = []
            vg: list[int | None] = []
            vl: list[int | None] = []
            for t in range(20):
                if (t + a_i) % 5 == 0:
                    vals.append(None)
                else:
                    vals.append(Decimal(((t * 3 + a_i * 7) % 13) + 1) / Decimal(10))
                vg.append(base_panel.timestamps_ns[t])
                # Bar 10 leaks 2 days beyond decision_cutoff_ns!
                vl.append(
                    base_panel.decision_cutoff_ns + 2 * DAY_NS
                    if (t == 10 and a_i == 0)
                    else base_panel.timestamps_ns[t]
                )
            sparse_series[aid] = tuple(vals)
            vis_good[aid] = tuple(vg)
            vis_leak[aid] = tuple(vl)

        cols = dict(base_panel.columns_by_source)
        cols[(up_good_ref, None)] = sparse_series
        cols[(up_leak_ref, None)] = sparse_series
        vis = dict(base_panel.first_available_ts_by_source or {})
        vis[(up_good_ref, None)] = vis_good
        vis[(up_leak_ref, None)] = vis_leak

        panel = MatrixPanelInput(
            universe_ref=universe_ref,
            dataset_refs=(dataset_ref,),
            timestamps_ns=base_panel.timestamps_ns,
            decision_cutoff_ns=base_panel.decision_cutoff_ns,
            asset_ids=assets,
            columns_by_source=cols,
            close_prices=base_panel.close_prices,
            first_available_ts_by_source=vis,
        )

        # Exercises rolling_sum, 2-arg vwap_ratio, add, mul, abs, log1p, sign under skip_missing_min_obs:
        def_ops = _make_factor_def(
            factor_id="alpha/all_remaining_ops",
            dataset_ref=dataset_ref,
            inputs=(
                FactorInputBinding(
                    alias="close_px",
                    source_kind="dataset_column",
                    ref=dataset_ref,
                    column="close_px",
                ),
                FactorInputBinding(
                    alias="open_px",
                    source_kind="dataset_column",
                    ref=dataset_ref,
                    column="open_px",
                ),
                FactorInputBinding(
                    alias="up_sig",
                    source_kind="upstream_factor",
                    ref=up_good_ref,
                ),
            ),
            nodes=(
                DagNode("rsum", "rolling_sum", ("up_sig",), {"window": 4}),
                DagNode("l1p", "log1p", ("rsum",)),
                DagNode("vr2", "vwap_ratio", ("close_px", "open_px"), {"window": 3}),
                DagNode("prod", "mul", ("l1p", "vr2")),
                DagNode("mag", "abs", ("prod",)),
                DagNode("sgn", "sign", ("rsum",)),
                DagNode("comb", "add", ("mag", "sgn")),
            ),
            output_node="comb",
            missing_policy="skip_missing_min_obs",
            min_valid_obs=2,
        )

        def_pit_leak = _make_factor_def(
            factor_id="alpha/pit_vis_leak",
            dataset_ref=dataset_ref,
            inputs=(
                FactorInputBinding(
                    alias="leaked",
                    source_kind="upstream_factor",
                    ref=up_leak_ref,
                ),
            ),
            nodes=(DagNode("lg", "lag", ("leaked",), {"periods": 1}),),
            output_node="lg",
        )

        specs = (
            FactorMiningCandidateSpec("cand/ops_skip_missing", def_ops),
            FactorMiningCandidateSpec("cand/pit_vis_leak", def_pit_leak),
        )
        rep_dec = run_batch_factor_mining(
            panel,
            specs,
            MatrixFactorMiningConfig(requested_backend="decimal_exact"),
        )
        rep_auto = run_batch_factor_mining(
            panel,
            specs,
            MatrixFactorMiningConfig(requested_backend="auto"),
        )
        self.assertEqual(
            [e.candidate_id for e in rep_auto.evaluations], ["cand/ops_skip_missing"]
        )
        self.assertEqual(len(rep_auto.failures), 1)
        self.assertEqual(rep_auto.failures[0].failure_code, "pit_lookahead_violation")

        for aid in assets:
            for vr, va in zip(
                rep_dec.evaluations[0].panel_values[aid],
                rep_auto.evaluations[0].panel_values[aid],
                strict=True,
            ):
                if vr is None:
                    self.assertIsNone(va)
                else:
                    assert va is not None
                    self.assertLessEqual(abs(vr - va), Decimal("0.000001"))

        # Fault-inject a corrupted vectorized evaluation when numpy is active (or mock vectorized path)
        # to verify spotcheck_tolerance_exceeded isolation and fail_batch_on_spotcheck_breach=True!
        bad_panel = {aid: tuple(Decimal("999.99") for _ in range(20)) for aid in assets}
        with (
            patch(
                "fertile_finance.domain.matrix_factor_mining.resolve_matrix_backend",
                return_value=("numpy", "float64"),
            ),
            patch(
                "fertile_finance.domain.matrix_factor_mining._evaluate_instance_vectorized",
                return_value=(bad_panel, 1024),
            ),
        ):
            isolated_rep = run_batch_factor_mining(
                panel,
                (FactorMiningCandidateSpec("cand/ops_skip_missing", def_ops),),
                MatrixFactorMiningConfig(
                    requested_backend="auto",
                    fail_batch_on_spotcheck_breach=False,
                ),
            )
            self.assertEqual(len(isolated_rep.evaluations), 0)
            self.assertEqual(
                isolated_rep.failures[0].failure_code,
                "spotcheck_tolerance_exceeded",
            )
            with self.assertRaises(SpotcheckToleranceError):
                run_batch_factor_mining(
                    panel,
                    (FactorMiningCandidateSpec("cand/ops_skip_missing", def_ops),),
                    MatrixFactorMiningConfig(
                        requested_backend="auto",
                        fail_batch_on_spotcheck_breach=True,
                    ),
                )


if __name__ == "__main__":
    unittest.main()
