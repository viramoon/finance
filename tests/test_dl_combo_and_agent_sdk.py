"""Comprehensive tests for Task 3 (deterministic DL safetensors training/resume/factor emission), Task 4 (constrained multi-factor combination & isolated Holdout audit), and unified ResearchAgentSDK + CLI."""

from datetime import UTC, datetime
from decimal import Decimal
import json
import os
from pathlib import Path
import pickle
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest

from fertile_finance.core.object_ref import (
    CatalogIndex,
    LicensePolicy,
    ObjectRef,
    format_sha256_digest,
)
from fertile_finance.core.research_dataset import (
    EquityBarRecord,
    PitLookaheadError,
    PrecisionViolationError,
)
from fertile_finance.core.research_plan import encode
from fertile_finance.data_layer.research_drive_snapshot import (
    DriveResearchSnapshotPublisher,
    LocalDirectoryTransport,
)
from fertile_finance.domain.matrix_deep_learning import (
    DeepLearningFeatureSeries,
    DeepLearningPanelInput,
    DeepLearningTrainingSpec,
    SafetensorTensor,
    _DeclarativeSmallNet,
    deserialize_safetensors,
    load_safetensors_file,
    save_safetensors_file,
    serialize_safetensors,
    train_and_emit_deep_learning_factor,
)
from fertile_finance.domain.matrix_factor_combination import (
    COMBINATION_OBJECTIVES,
    CombinationConstraints,
    CombinationCostModel,
    EvaluatorHoldoutAuthorization,
    FactorCombinationPanelInput,
    FactorCombinationSearchSpec,
    HoldoutAccessDeniedError,
    evaluate_frozen_selection_on_holdout,
    project_weights_to_box_sum,
    read_holdout_reveal_history,
    run_factor_combination_search,
)
from fertile_finance.domain.matrix_factor_correlation import (
    FactorPanelSeriesInput,
    MatrixCorrelationConfig,
    compute_sharded_factor_correlation_matrix,
)
from fertile_finance.domain.model_artifact import (
    LabelLeakageError,
    LabelSpec,
    ModelArtifact,
    PreprocessingStep,
    TimeWindow,
    UnsafeModelFormatError,
)
from fertile_finance.runtime.research.agent_sdk import ResearchAgentSDK


DAY_NS = 86_400_000_000_000
BASE_TS_NS = 1_704_067_200_000_000_000  # 2024-01-01T00:00:00Z


def _make_ref(kind: str, slug: str, version: int | str = 1) -> ObjectRef:
    return ObjectRef(
        kind=kind,
        id=slug,
        version=version,
        digest=format_sha256_digest(encode([kind, slug, str(version)])),
    )


def _build_synthetic_dl_panel(
    *,
    num_bars: int = 36,
    assets: tuple[str, ...] = ("AAPL", "MSFT", "NVDA", "GOOG", "AMZN"),
) -> tuple[DeepLearningPanelInput, tuple[int, ...]]:
    """Build a deterministic PIT panel where forward 2-bar returns follow a true learnable nonlinear signal."""
    timestamps = tuple(BASE_TS_NS + i * DAY_NS for i in range(num_bars))
    as_of_ns = timestamps[-1]
    universe_ref = _make_ref("library_source", "synthetic/us_eq_5", "1.0.0")
    dataset_ref = _make_ref("dataset_bars", "synthetic/bars_1d_dev", "1.0.0")
    f1_ref = _make_ref("factor_panel", "synthetic/f_mom", 1)
    f2_ref = _make_ref("factor_panel", "synthetic/f_rev", 1)
    f3_ref = _make_ref("factor_panel", "synthetic/f_vol", 1)

    f1_vals: dict[str, list[Decimal | None]] = {a: [] for a in assets}
    f2_vals: dict[str, list[Decimal | None]] = {a: [] for a in assets}
    f3_vals: dict[str, list[Decimal | None]] = {a: [] for a in assets}
    f1_vis: dict[str, list[int | None]] = {a: [] for a in assets}
    labels: dict[str, list[Decimal | None]] = {a: [] for a in assets}
    closes: dict[str, list[Decimal | None]] = {a: [] for a in assets}

    for a_idx, aid in enumerate(assets):
        px = Decimal("100") + Decimal(a_idx * 10)
        for t_idx, ts in enumerate(timestamps):
            # Deterministic smooth periodic features in Decimal:
            phase = ((t_idx * 3 + a_idx * 5) % 11) - 5
            lag_phase = (((t_idx - 1) * 3 + a_idx * 5) % 11) - 5
            v1 = Decimal(phase) / Decimal("5")
            v2 = Decimal(-lag_phase) / Decimal("5")
            v3 = Decimal(((t_idx + a_idx * 2) % 7) - 3) / Decimal("6")
            f1_vals[aid].append(v1)
            f2_vals[aid].append(v2)
            f3_vals[aid].append(v3)
            f1_vis[aid].append(ts)

            # True target signal combines current & lagged nonlinear interactions:
            true_ret = (
                Decimal("0.04") * v1
                + Decimal("0.025") * v2
                - Decimal("0.015") * (v3 * v3)
            )
            labels[aid].append(true_ret if t_idx + 2 < num_bars else None)
            px = max(Decimal("10"), px * (Decimal("1") + true_ret / Decimal("4")))
            closes[aid].append(px.quantize(Decimal("0.0001")))

    panel = DeepLearningPanelInput(
        universe_ref=universe_ref,
        dataset_refs=(dataset_ref,),
        features=(
            DeepLearningFeatureSeries(
                feature_ref=f1_ref,
                values_by_asset=f1_vals,
                first_available_ts_by_asset=f1_vis,
            ),
            DeepLearningFeatureSeries(feature_ref=f2_ref, values_by_asset=f2_vals),
            DeepLearningFeatureSeries(feature_ref=f3_ref, values_by_asset=f3_vals),
        ),
        timestamps_ns=timestamps,
        as_of_ns=as_of_ns,
        asset_ids=assets,
        close_prices=closes,
        explicit_labels_by_asset=labels,
    )
    return (panel, timestamps)


class TestMatrixDeepLearningAndSafetensors(unittest.TestCase):
    """Task 3 tests: closed neural loops, analytical gradients, safetensors resume, pickle ban & leakage guards."""

    def test_analytical_gradients_match_finite_difference_across_all_architectures(
        self,
    ) -> None:
        seqs = [
            [
                [((b * 5 + s * 3 + f * 2) % 9 - 4) / 8.0 for f in range(3)]
                for s in range(3)
            ]
            for b in range(2)
        ]
        targets = [0.035, -0.022]
        eps = 1e-6

        for arch in ("mlp_tabular_v1", "tcn_sequence_v1", "gru_sequence_v1"):
            with self.subTest(architecture=arch):
                net = _DeclarativeSmallNet(
                    architecture_id=arch,
                    input_dim=3,
                    hidden_dims=(4, 3),
                    sequence_length=3,
                    kernel_size=2,
                    seed=77,
                    tensor_dtype="F64",
                )
                _, grads = net.forward_and_grad_batch_stdlib(
                    seqs, targets, huber_delta=0.05
                )
                for p_name in sorted(net.params):
                    vec = net.params[p_name]
                    for idx in range(min(4, len(vec))):
                        orig = vec[idx]
                        vec[idx] = orig + eps
                        loss_pos, _ = net.forward_and_grad_batch_stdlib(
                            seqs, targets, huber_delta=0.05
                        )
                        vec[idx] = orig - eps
                        loss_neg, _ = net.forward_and_grad_batch_stdlib(
                            seqs, targets, huber_delta=0.05
                        )
                        vec[idx] = orig
                        num_grad = (loss_pos - loss_neg) / (2.0 * eps)
                        self.assertAlmostEqual(
                            grads[p_name][idx],
                            num_grad,
                            places=5,
                            msg=f"Gradient mismatch on {arch} {p_name}[{idx}]",
                        )

    def test_real_loss_decreasing_training_and_pit_factor_across_mlp_tcn_gru(
        self,
    ) -> None:
        panel, ts = _build_synthetic_dl_panel(num_bars=36)
        label_spec = LabelSpec(
            target_id="fwd_ret_2d",
            horizon_bars=2,
            entry_latency_bars=0,
            purge_bars=2,
            embargo_bars=1,
            bar_duration_ns=DAY_NS,
        )
        train_w = TimeWindow(start_ns=ts[0], end_ns=ts[20], bar_count=21)
        val_w = TimeWindow(start_ns=ts[24], end_ns=ts[33], bar_count=10)

        for alias, expected_canonical in (
            ("mlp-v1", "mlp_tabular_v1"),
            ("tcn-v1", "tcn_sequence_v1"),
            ("gru-v1", "gru_sequence_v1"),
        ):
            with self.subTest(architecture=alias):
                spec = DeepLearningTrainingSpec(
                    model_id=f"models/test_{alias.replace('-', '_')}",
                    emitted_factor_id=f"factors/test_{alias.replace('-', '_')}",
                    architecture_id=alias,
                    label_spec=label_spec,
                    train_window=train_w,
                    val_window=val_w,
                    epochs=16,
                    batch_size=16,
                    learning_rate=Decimal("0.02"),
                    weight_decay=Decimal("0.0005"),
                    hidden_dim=12,
                    num_layers=2,
                    sequence_length=3,
                    requested_backend="stdlib_neural",
                )
                res = train_and_emit_deep_learning_factor(panel, spec)
                self.assertFalse(res.preempted)
                self.assertEqual(res.architecture_id, expected_canonical)
                self.assertEqual(res.architecture_alias, alias)
                self.assertEqual(res.review_state, "candidate")
                self.assertFalse(res.trading_enabled)

                # Assert genuine loss-decreasing neural training!
                first_train_loss = res.epoch_history[0].train_loss
                final_train_loss = res.epoch_history[-1].train_loss
                self.assertLess(final_train_loss, first_train_loss)

                # Spot-check passed and ModelArtifact round-trips cleanly:
                assert res.spotcheck_receipt is not None
                self.assertTrue(res.spotcheck_receipt.passed)
                assert res.model_artifact is not None
                decoded_art = ModelArtifact.decode_canonical(
                    res.model_artifact.encode_canonical()
                )
                self.assertEqual(decoded_art.weights_sha256, res.weights_sha256)
                assert res.emitted_factor_envelope is not None
                self.assertEqual(res.emitted_factor_envelope.ref.kind, "factor_panel")
                self.assertEqual(res.emitted_factor_envelope.review_state, "candidate")
                assert res.model_card_markdown is not None
                self.assertIn("trading_enabled = false", res.model_card_markdown)

                # Verify candidate PointInTimeFactor registration & causal snapshot query:
                assert res.pit_factor is not None
                decision_dt = datetime.fromtimestamp(ts[28] / 1_000_000_000, tz=UTC)
                # Day 28 precedes model selection on day 33. The frozen scores cannot exist yet.
                self.assertTrue(
                    all(
                        r.value is None
                        for r in res.pit_factor.snapshot(decision_dt).rows
                    )
                )
                assert res.factor_panel_rows is not None
                self.assertTrue(
                    all(
                        row["first_available_ts_ns"] >= val_w.end_ns
                        for row in res.factor_panel_rows
                    )
                )
                pit_snap = res.pit_factor.snapshot(
                    datetime.fromtimestamp(panel.as_of_ns / 1_000_000_000, tz=UTC)
                )
                self.assertEqual(len(pit_snap.rows), len(panel.asset_ids))
                self.assertTrue(all(r.value is not None for r in pit_snap.rows))

                if alias != "mlp-v1":
                    # Sequence models require sequence_length=3 -> bar 0 has insufficient warmup!
                    early_dt = datetime.fromtimestamp(ts[0] / 1_000_000_000, tz=UTC)
                    early_snap = res.pit_factor.snapshot(early_dt)
                    self.assertTrue(
                        all(
                            r.value is None
                            and r.missing_reason == "insufficient_warmup"
                            for r in early_snap.rows
                        )
                    )

    def test_preemption_and_safetensors_checkpoint_resume_bit_identity(self) -> None:
        panel, ts = _build_synthetic_dl_panel(num_bars=32)
        label_spec = LabelSpec(
            target_id="fwd_ret_2d",
            horizon_bars=2,
            entry_latency_bars=0,
            purge_bars=2,
            embargo_bars=1,
            bar_duration_ns=DAY_NS,
        )
        train_w = TimeWindow(start_ns=ts[0], end_ns=ts[18], bar_count=19)
        val_w = TimeWindow(start_ns=ts[22], end_ns=ts[29], bar_count=8)

        with TemporaryDirectory() as tmpdir:
            ckpt_full = Path(tmpdir) / "full"
            ckpt_part = Path(tmpdir) / "preempted"

            full_spec = DeepLearningTrainingSpec(
                model_id="models/gru_bit_exact",
                emitted_factor_id="factors/gru_bit_exact",
                architecture_id="gru-v1",
                label_spec=label_spec,
                train_window=train_w,
                val_window=val_w,
                epochs=8,
                batch_size=12,
                learning_rate=Decimal("0.015"),
                hidden_dim=10,
                sequence_length=3,
                compute_dtype="float32",
                requested_backend="stdlib_neural",
                checkpoint_dir=ckpt_full,
            )
            uninterrupted = train_and_emit_deep_learning_factor(panel, full_spec)
            self.assertEqual(uninterrupted.completed_epochs, 8)

            # Simulate mid-training preemption after epoch 3:
            preempt_spec = DeepLearningTrainingSpec(
                model_id="models/gru_bit_exact",
                emitted_factor_id="factors/gru_bit_exact",
                architecture_id="gru-v1",
                label_spec=label_spec,
                train_window=train_w,
                val_window=val_w,
                epochs=8,
                batch_size=12,
                learning_rate=Decimal("0.015"),
                hidden_dim=10,
                sequence_length=3,
                compute_dtype="float32",
                requested_backend="stdlib_neural",
                checkpoint_dir=ckpt_part,
                stop_after_epoch=3,
            )
            preempted = train_and_emit_deep_learning_factor(panel, preempt_spec)
            self.assertTrue(preempted.preempted)
            self.assertEqual(preempted.completed_epochs, 3)
            self.assertIsNotNone(preempted.latest_checkpoint_path)
            assert preempted.latest_checkpoint_path is not None
            self.assertTrue(
                preempted.latest_checkpoint_path.name.endswith(".safetensors")
            )

            # Resume from epoch_0003.safetensors to epoch 8 and verify 100% bit-identity!
            resume_spec = DeepLearningTrainingSpec(
                model_id="models/gru_bit_exact",
                emitted_factor_id="factors/gru_bit_exact",
                architecture_id="gru-v1",
                label_spec=label_spec,
                train_window=train_w,
                val_window=val_w,
                epochs=8,
                batch_size=12,
                learning_rate=Decimal("0.015"),
                hidden_dim=10,
                sequence_length=3,
                compute_dtype="float32",
                requested_backend="stdlib_neural",
                checkpoint_dir=ckpt_part,
                resume_from_checkpoint=preempted.latest_checkpoint_path,
            )
            from dataclasses import replace
            from fertile_finance.domain.matrix_deep_learning import (
                MatrixDeepLearningError,
            )

            for other, changed in (
                (panel, replace(resume_spec, seed=99)),
                (panel, replace(resume_spec, batch_size=11)),
                (replace(panel, features=panel.features[::-1]), resume_spec),
                (
                    replace(
                        panel,
                        dataset_refs=(replace(panel.dataset_refs[0], version=123),),
                    ),
                    resume_spec,
                ),
            ):
                with self.assertRaisesRegex(MatrixDeepLearningError, "Checkpoint"):
                    train_and_emit_deep_learning_factor(other, changed)
            resumed = train_and_emit_deep_learning_factor(panel, resume_spec)
            self.assertFalse(resumed.preempted)
            self.assertEqual(resumed.completed_epochs, 8)
            self.assertEqual(resumed.weights_sha256, uninterrupted.weights_sha256)
            self.assertEqual(resumed.weights_bytes, uninterrupted.weights_bytes)
            self.assertEqual(resumed.epoch_history, uninterrupted.epoch_history)
            assert (
                resumed.emitted_factor_envelope is not None
                and uninterrupted.emitted_factor_envelope is not None
            )
            self.assertEqual(
                resumed.emitted_factor_envelope.ref,
                uninterrupted.emitted_factor_envelope.ref,
            )

    def test_safetensors_rejects_pickle_zip_and_unsafe_paths(self) -> None:
        raw_st = serialize_safetensors(
            {"w_layer": SafetensorTensor("F64", (2, 2), (0.1, -0.2, 0.3, 0.4))},
            {"arch": "mlp_v1"},
        )
        tensors, meta = deserialize_safetensors(raw_st)
        self.assertEqual(meta["arch"], "mlp_v1")
        self.assertEqual(tensors["w_layer"].shape, (2, 2))

        # 1. Reject binary Python pickle protocol payloads:
        pkl_bytes = pickle.dumps({"weights": [1.0, 2.0]}, protocol=4)
        with self.assertRaises(UnsafeModelFormatError):
            deserialize_safetensors(pkl_bytes)

        # 2. Reject ASCII protocol-0 pickle stream:
        with self.assertRaises(UnsafeModelFormatError):
            deserialize_safetensors(b"cos\nsystem\n(S'id'\ntR.")

        # 3. Reject PyTorch .pt / ZIP archive magic:
        with self.assertRaises(UnsafeModelFormatError):
            deserialize_safetensors(b"PK\x03\x04\x14\x00\x00\x00fake_torch_zip")

        # 4. Reject .pkl / .pt / .ckpt file extensions and callable markers:
        with TemporaryDirectory() as tmpdir:
            bad_pkl_path = Path(tmpdir) / "evil.pkl"
            bad_pkl_path.write_bytes(pkl_bytes)
            with self.assertRaises(UnsafeModelFormatError):
                load_safetensors_file(bad_pkl_path)
            with self.assertRaises(UnsafeModelFormatError):
                save_safetensors_file(
                    Path(tmpdir) / "bad.pt",
                    {"w": SafetensorTensor("F64", (1,), (1.0,))},
                )
            with self.assertRaises(UnsafeModelFormatError):
                serialize_safetensors(
                    {"w": SafetensorTensor("F64", (1,), (1.0,))},
                    {"hook": "pkg.mod:Callable"},
                )

    def test_cross_window_purge_embargo_and_train_only_scaler_leakage_rejection(
        self,
    ) -> None:
        panel, ts = _build_synthetic_dl_panel(num_bars=30)

        # 1. purge_bars < horizon_bars + entry_latency_bars is rejected:
        with self.assertRaises(LabelLeakageError):
            LabelSpec(
                target_id="fwd_ret_3d",
                horizon_bars=3,
                entry_latency_bars=1,
                purge_bars=3,
                embargo_bars=1,
                bar_duration_ns=DAY_NS,
            )

        valid_ls = LabelSpec(
            target_id="fwd_ret_2d",
            horizon_bars=2,
            entry_latency_bars=0,
            purge_bars=2,
            embargo_bars=2,
            bar_duration_ns=DAY_NS,
        )
        # 2. Validation window starting before train.end + (purge + embargo) * bar_duration_ns is rejected:
        with self.assertRaises(LabelLeakageError):
            DeepLearningTrainingSpec(
                model_id="models/leak_test",
                emitted_factor_id="factors/leak_test",
                architecture_id="mlp-v1",
                label_spec=valid_ls,
                train_window=TimeWindow(start_ns=ts[0], end_ns=ts[15], bar_count=16),
                val_window=TimeWindow(start_ns=ts[17], end_ns=ts[25], bar_count=9),
            )

        # 3. Non-train_only preprocessing fit_scope is rejected:
        with self.assertRaises(LabelLeakageError):
            PreprocessingStep(
                step_id="bad_scaler",
                op="ts_standardize_train",
                fit_scope="full_panel",
            )

        # 4. Feature visible timestamp exceeding bar timestamp is rejected (PIT lookahead):
        f_ref = _make_ref("factor_panel", "synthetic/lookahead_feat", 1)
        with self.assertRaises(PitLookaheadError):
            DeepLearningPanelInput(
                universe_ref=panel.universe_ref,
                dataset_refs=panel.dataset_refs,
                features=(
                    DeepLearningFeatureSeries(
                        feature_ref=f_ref,
                        values_by_asset={
                            aid: [Decimal("1")] * len(ts) for aid in panel.asset_ids
                        },
                        first_available_ts_by_asset={
                            aid: [t + DAY_NS for t in ts] for aid in panel.asset_ids
                        },
                    ),
                ),
                timestamps_ns=ts,
                as_of_ns=ts[-1],
                asset_ids=panel.asset_ids,
                close_prices=panel.close_prices,
            )

        # 5. Extreme outlier in validation window does NOT alter train-only fitted scaler stats:
        panel_outlier, _ = _build_synthetic_dl_panel(num_bars=30)
        mutated_vals = {
            aid: [
                (Decimal("999999") if t_i >= 22 else v)
                for t_i, v in enumerate(panel_outlier.features[0].values_by_asset[aid])
            ]
            for aid in panel_outlier.asset_ids
        }
        panel_shocked = DeepLearningPanelInput(
            universe_ref=panel.universe_ref,
            dataset_refs=panel.dataset_refs,
            features=(
                DeepLearningFeatureSeries(
                    feature_ref=panel.features[0].feature_ref,
                    values_by_asset=mutated_vals,
                ),
                panel.features[1],
                panel.features[2],
            ),
            timestamps_ns=ts,
            as_of_ns=ts[-1],
            asset_ids=panel.asset_ids,
            close_prices=panel.close_prices,
            explicit_labels_by_asset=panel.explicit_labels_by_asset,
        )
        clean_spec = DeepLearningTrainingSpec(
            model_id="models/scaler_check",
            emitted_factor_id="factors/scaler_check",
            architecture_id="mlp-v1",
            label_spec=valid_ls,
            train_window=TimeWindow(start_ns=ts[0], end_ns=ts[16], bar_count=17),
            val_window=TimeWindow(start_ns=ts[21], end_ns=ts[27], bar_count=7),
            epochs=2,
            requested_backend="stdlib_neural",
        )
        r_base = train_and_emit_deep_learning_factor(panel, clean_spec)
        r_shocked = train_and_emit_deep_learning_factor(panel_shocked, clean_spec)
        self.assertEqual(
            r_base.fitted_preprocessing_stats, r_shocked.fitted_preprocessing_stats
        )


class TestMatrixFactorCombinationAndHoldoutAudit(unittest.TestCase):
    """Task 4 tests: constrained multi-factor search, Decimal economics, Holm/CSCV audit, and Holdout isolation."""

    def _build_combination_fixtures(
        self,
    ) -> tuple[
        FactorCombinationPanelInput, FactorCombinationPanelInput, tuple[int, ...]
    ]:
        total_bars = 44
        dev_bars = 34
        all_ts = tuple(BASE_TS_NS + i * DAY_NS for i in range(total_bars))
        dev_ts = all_ts[:dev_bars]
        holdout_ts = all_ts[dev_bars:]
        assets = ("AAPL", "MSFT", "NVDA", "GOOG")

        u_ref = _make_ref("library_source", "synthetic/u_combo", "1.0.0")
        ds_dev_ref = _make_ref("dataset_bars", "synthetic/bars_combo_dev", 1)
        ds_hold_ref = _make_ref("dataset_bars", "synthetic/bars_combo_holdout", 1)
        f_a = _make_ref("factor_panel", "synthetic/alpha_trend", 1)
        f_b = _make_ref("factor_panel", "synthetic/alpha_trend_clone", 1)
        f_c = _make_ref("factor_panel", "synthetic/alpha_value", 1)

        fa_all: dict[str, list[Decimal]] = {a: [] for a in assets}
        fb_all: dict[str, list[Decimal]] = {a: [] for a in assets}
        fc_all: dict[str, list[Decimal]] = {a: [] for a in assets}
        closes_all: dict[str, list[Decimal]] = {a: [] for a in assets}

        for a_idx, aid in enumerate(assets):
            px = Decimal("100") + Decimal(a_idx * 5)
            closes_all[aid].append(px)
            for t_i in range(total_bars):
                s_a = Decimal(((t_i * 2 + a_idx * 3) % 9) - 4) / Decimal("4")
                # f_b is nearly collinear with f_a (|corr| > 0.95) to trigger max_pairwise_corr!
                s_b = s_a + Decimal("0.01") * Decimal((t_i + a_idx) % 2)
                s_c = Decimal((((t_i * 5 + a_idx * 7) % 11) - 5)) / Decimal("5")
                fa_all[aid].append(s_a)
                fb_all[aid].append(s_b)
                fc_all[aid].append(s_c)
                if t_i < total_bars - 1:
                    ret = (
                        Decimal("0.012") * s_a
                        + Decimal("0.010") * s_c
                        + Decimal("0.001")
                    )
                    px = max(
                        Decimal("10"),
                        (px * (Decimal("1") + ret)).quantize(Decimal("0.0001")),
                    )
                    closes_all[aid].append(px)

        f_inputs_dev = (
            FactorPanelSeriesInput(f_a, {a: fa_all[a][:dev_bars] for a in assets}),
            FactorPanelSeriesInput(f_b, {a: fb_all[a][:dev_bars] for a in assets}),
            FactorPanelSeriesInput(f_c, {a: fc_all[a][:dev_bars] for a in assets}),
        )
        corr_bundle = compute_sharded_factor_correlation_matrix(
            f_inputs_dev,
            timestamps_ns=dev_ts,
            config=MatrixCorrelationConfig(
                matrix_id="corr/combo_3f",
                matrix_version=1,
                universe_ref=u_ref,
                dataset_snapshot_refs=(ds_dev_ref,),
                window_start_ns=dev_ts[0],
                window_end_ns=dev_ts[-1],
                method="pearson",
                min_valid_pairs=10,
                block_size=2,
                num_shards=2,
                requested_backend="stdlib_float64",
            ),
        )
        dev_panel = FactorCombinationPanelInput(
            universe_ref=u_ref,
            dataset_refs=(ds_dev_ref,),
            factor_inputs=f_inputs_dev,
            timestamps_ns=dev_ts,
            as_of_ns=dev_ts[-1],
            asset_ids=assets,
            close_prices={a: closes_all[a][:dev_bars] for a in assets},
            corr_matrix=corr_bundle.matrix,
            corr_tile_store=corr_bundle.tile_store,
            visibility_partition="dev",
            holdout_boundary_ns=dev_ts[-1] + 1,
        )
        holdout_panel = FactorCombinationPanelInput(
            universe_ref=u_ref,
            dataset_refs=(ds_hold_ref,),
            factor_inputs=(
                FactorPanelSeriesInput(f_a, {a: fa_all[a][dev_bars:] for a in assets}),
                FactorPanelSeriesInput(f_b, {a: fb_all[a][dev_bars:] for a in assets}),
                FactorPanelSeriesInput(f_c, {a: fc_all[a][dev_bars:] for a in assets}),
            ),
            timestamps_ns=holdout_ts,
            as_of_ns=holdout_ts[-1],
            asset_ids=assets,
            close_prices={a: closes_all[a][dev_bars:] for a in assets},
            visibility_partition="holdout",
        )
        return (dev_panel, holdout_panel, dev_ts)

    def test_exhausted_capital_stops_before_second_loss(self):
        from dataclasses import replace
        from fertile_finance.domain.matrix_factor_combination import (
            CombinationStrategyParams,
            _evaluate_exact_decimal_portfolio,
        )

        panel, *_ = self._build_combination_fixtures()
        scores = {
            a: (Decimal(-4 if a == "AAPL" else 0),) * panel.num_bars
            for a in panel.asset_ids
        }
        for price, stopped in (
            ("600", True),
            ("300", True),
            ("299.9999", False),
            ("190", False),
        ):
            paths = {a: (Decimal(100),) * panel.num_bars for a in panel.asset_ids}
            paths["AAPL"] = (Decimal(100), Decimal(price), Decimal(price)) + paths[
                "AAPL"
            ][3:]
            metrics = _evaluate_exact_decimal_portfolio(
                replace(panel, close_prices=paths),
                scores,
                bar_indices=(0, 1, 2),
                strategy_params=CombinationStrategyParams(),
                cost_model=CombinationCostModel(commission_bps="0", slippage_bps="0"),
                long_only_assets=False,
            )
            self.assertEqual(metrics.liquidated, stopped)
            self.assertLess(metrics.net_return, 0)
            if stopped:
                self.assertEqual(metrics.evaluated_periods, 1)
                self.assertEqual(metrics.net_return, (1 - Decimal(price) / 100) / 2)

    def test_sobol_grid_bayes_constrained_combination_and_audit(self) -> None:
        dev_panel, holdout_panel, dev_ts = self._build_combination_fixtures()
        train_w = TimeWindow(start_ns=dev_ts[0], end_ns=dev_ts[15], bar_count=16)
        val_w = TimeWindow(start_ns=dev_ts[18], end_ns=dev_ts[33], bar_count=16)

        # Verify exact simplex/box projection first:
        proj = project_weights_to_box_sum(
            (Decimal("0.90"), Decimal("0.05"), Decimal("0.05")),
            low=Decimal("0"),
            high=Decimal("0.65"),
            target_sum=Decimal("1"),
        )
        self.assertEqual(sum(proj, Decimal("0")), Decimal("1"))
        self.assertTrue(all(Decimal("0") <= w <= Decimal("0.65") for w in proj))

        # Float precision violation check:
        with self.assertRaises(PrecisionViolationError):
            CombinationCostModel(commission_bps=1.5)  # type: ignore[arg-type]

        spec = FactorCombinationSearchSpec(
            combination_id="combos/multi_3f",
            emitted_factor_id="factors/multi_3f_opt",
            train_window=train_w,
            val_window=val_w,
            bar_duration_ns=DAY_NS,
            label_horizon_bars=1,
            purge_bars=1,
            embargo_bars=1,
            objective="net_sharpe",
            search_method="sobol",
            seed=29,
            max_trials=12,
            batch_size=4,
            explicit_weight_candidates=(
                # 1. Violates long_only and min_weight:
                (Decimal("-0.20"), Decimal("0.60"), Decimal("0.60")),
                # 2. Violates max_weight (0.90 > 0.75):
                (Decimal("0.90"), Decimal("0.00"), Decimal("0.10")),
                # 3. Violates max_pairwise_corr (both collinear f_a and f_b active!):
                (Decimal("0.45"), Decimal("0.45"), Decimal("0.10")),
                # 4. Feasible clean orthogonal pair (f_a + f_c, f_b=0!):
                (Decimal("0.55"), Decimal("0.00"), Decimal("0.45")),
            ),
            constraints=CombinationConstraints(
                long_only=True,
                sum_weights=Decimal("1"),
                min_weight=Decimal("0"),
                max_weight=Decimal("0.75"),
                max_turnover=Decimal("2.50"),
                max_pairwise_corr=Decimal("0.75"),
            ),
            cost_model=CombinationCostModel(
                commission_bps=Decimal("2"),
                slippage_bps=Decimal("3"),
            ),
        )
        manifest = run_factor_combination_search(dev_panel, spec)
        self.assertFalse(manifest.uses_holdout)
        self.assertFalse(manifest.trading_enabled)
        self.assertEqual(len(manifest.trials), 12)
        self.assertGreaterEqual(len(manifest.search_round_keys), 3)

        # Full trial set preserves infeasible trials with exact violation names!
        violation_names = {
            v.constraint_name
            for t in manifest.trials
            if not t.constraints_satisfied
            for v in t.constraint_violations
        }
        self.assertIn("long_only", violation_names)
        self.assertIn("max_weight", violation_names)
        self.assertIn("max_pairwise_corr", violation_names)

        # Feasible winner selected with baseline & multiple-testing Holm/CSCV audit:
        self.assertIsNotNone(manifest.selected_trial)
        assert manifest.selected_trial is not None
        self.assertTrue(manifest.selected_trial.constraints_satisfied)
        self.assertEqual(
            manifest.selected_trial.weights[1],
            Decimal("0"),
            "Redundant collinear factor f_b must carry 0 weight in feasible selection",
        )
        self.assertEqual(
            manifest.selection_rationale["status"], "feasible_candidate_selected"
        )
        self.assertEqual(
            len(manifest.multiple_testing_audit["holm_step_down"]), len(manifest.trials)
        )
        self.assertEqual(
            manifest.multiple_testing_audit["cscv"]["status"], "exploratory"
        )
        self.assertIsNotNone(manifest.multiple_testing_audit["cscv"]["pbo"])
        self.assertTrue(manifest.optimality_scope["bounded_to_search_space"])

        # Test all 5 objectives and additional search methods (`grid`, `bayes`, `coordinate_descent`):
        for method, obj in zip(
            ("grid", "random", "bayes", "coordinate_descent", "sobol"),
            COMBINATION_OBJECTIVES,
            strict=True,
        ):
            sub_spec = FactorCombinationSearchSpec(
                combination_id=f"combos/m_{method}_{obj}",
                emitted_factor_id=f"factors/m_{method}_{obj}",
                train_window=train_w,
                val_window=val_w,
                bar_duration_ns=DAY_NS,
                objective=obj,
                search_method=method,
                max_trials=6,
                batch_size=3,
                explicit_weight_candidates=(
                    (Decimal("0.55"), Decimal("0.00"), Decimal("0.45")),
                ),
                constraints=CombinationConstraints(
                    long_only=True,
                    sum_weights=Decimal("1"),
                    min_weight=Decimal("0"),
                    max_weight=Decimal("0.75"),
                    max_turnover=Decimal("2.50"),
                    max_pairwise_corr=Decimal("0.75"),
                ),
            )
            sub_m = run_factor_combination_search(dev_panel, sub_spec)
            self.assertIsNotNone(sub_m.selected_trial)

        # Isolated Evaluator Holdout Reveal Audit:
        with TemporaryDirectory() as tmpdir:
            ledger_path = Path(tmpdir) / "holdout_reveals.jsonl"
            reveal_ns = holdout_panel.timestamps_ns[-1] + DAY_NS

            # Worker / auto-policy authorization (sole_evaluator=False) MUST be denied!
            worker_auth = EvaluatorHoldoutAuthorization(
                evaluator_id="colab_worker_01",
                grant_id="derived_policy_01",
                role="worker",
                sole_evaluator=False,
                purpose="research",
                expires_at_ns=reveal_ns + DAY_NS,
            )
            with self.assertRaises(HoldoutAccessDeniedError):
                evaluate_frozen_selection_on_holdout(
                    manifest,
                    holdout_panel,
                    authorization=worker_auth,
                    reveal_ledger_path=ledger_path,
                    revealed_at_ns=reveal_ns,
                )
            self.assertFalse(ledger_path.exists())

            # Authorized sole_evaluator succeeds and records append-only hash-chained reveal log:
            eval_auth = EvaluatorHoldoutAuthorization(
                evaluator_id="isolated_evaluator_node",
                grant_id="manual_holdout_grant_v2",
                role="sole_evaluator",
                sole_evaluator=True,
                purpose="holdout",
                expires_at_ns=reveal_ns + 10 * DAY_NS,
            )
            from dataclasses import replace
            from fertile_finance.domain.matrix_factor_combination import (
                FactorCombinationError,
            )

            with self.assertRaises(FactorCombinationError):
                evaluate_frozen_selection_on_holdout(
                    manifest,
                    replace(
                        holdout_panel, factor_inputs=holdout_panel.factor_inputs[::-1]
                    ),
                    authorization=eval_auth,
                    reveal_ledger_path=ledger_path,
                    revealed_at_ns=reveal_ns,
                )
            self.assertFalse(ledger_path.exists())
            rec1 = evaluate_frozen_selection_on_holdout(
                manifest,
                holdout_panel,
                authorization=eval_auth,
                reveal_ledger_path=ledger_path,
                revealed_at_ns=reveal_ns,
            )
            self.assertEqual(rec1.reveal_sequence, 1)
            self.assertEqual(rec1.prior_reveals_for_manifest, 0)
            self.assertEqual(rec1.frozen_weights, manifest.selected_trial.weights)

            rec2 = evaluate_frozen_selection_on_holdout(
                manifest,
                holdout_panel,
                authorization=eval_auth,
                reveal_ledger_path=ledger_path,
                revealed_at_ns=reveal_ns + 60_000_000_000,
            )
            self.assertEqual(rec2.reveal_sequence, 2)
            self.assertEqual(rec2.prior_reveals_for_manifest, 1)
            self.assertEqual(rec2.prev_reveal_sha256, rec1.reveal_sha256)

            history = read_holdout_reveal_history(ledger_path)
            self.assertEqual(len(history), 2)


class TestResearchAgentSDKAndFourTaskTwoStudyReuse(unittest.TestCase):
    """End-to-end tests for unified ResearchAgentSDK, CLI, zero-mutation read-only commands, and 2-Study reuse."""

    def _seed_workspace_dev_and_holdout(
        self, workspace_root: Path, holdout_root: Path, *, dev_bars: int = 24
    ) -> tuple[ObjectRef, int]:
        dev_transport = LocalDirectoryTransport(
            workspace_root / "dev_snapshots", create=True
        )
        holdout_transport = LocalDirectoryTransport(holdout_root, create=True)
        publisher = DriveResearchSnapshotPublisher(
            dev_transport=dev_transport,
            holdout_transport=holdout_transport,
            state_dir=workspace_root / "private_state" / "seed_watermarks",
            prefer_parquet=True,
        )
        lic = LicensePolicy(
            license_id="synthetic-research-v1",
            cross_device=True,
            hosted_colab=True,
            display_allowed=True,
            derive_allowed=True,
            expires_at_ns=4_102_444_800_000_000_000,
        )

        total_bars = dev_bars + 6
        dev_cutoff_ns = BASE_TS_NS + (dev_bars - 1) * DAY_NS
        records: list[EquityBarRecord] = []
        assets = ("AAPL", "MSFT", "NVDA", "GOOG")
        for a_idx, sym in enumerate(assets):
            px = Decimal("100") + Decimal(a_idx * 12)
            for t_i in range(total_bars):
                ts = BASE_TS_NS + t_i * DAY_NS
                drift = Decimal(((t_i * 3 + a_idx * 2) % 7) - 3) / Decimal("100")
                px = max(
                    Decimal("15"),
                    (px * (Decimal("1") + drift)).quantize(Decimal("0.01")),
                )
                records.append(
                    EquityBarRecord(
                        instrument_id=f"{sym}.XNAS",
                        listing_root=sym,
                        timezone="America/New_York",
                        calendar="XNYS",
                        frequency="1d",
                        adjustment_basis="point_in_time_split",
                        corporate_action_revision="r0",
                        gap_status="bar",
                        exchange_ts_ns=ts,
                        first_available_ts_ns=ts,
                        recorded_ts_ns=ts,
                        open_px=px - Decimal("0.25"),
                        high_px=px + Decimal("0.50"),
                        low_px=px - Decimal("0.50"),
                        close_px=px,
                        volume_qty=Decimal(10000 + t_i * 100 + a_idx * 50),
                        amount_notional=px * Decimal(10000),
                    )
                )

        pub = publisher.publish_dataset(
            kind="dataset_bars",
            object_id="synthetic/equities_1d",
            version="1.0.0",
            source="synthetic",
            license_policy=lic,
            dev_cutoff_ns=dev_cutoff_ns,
            rows=records,
            created_at_ns=BASE_TS_NS + total_bars * DAY_NS,
            topics=("equities",),
        )
        assert pub.dev_manifest is not None and pub.holdout_manifest is not None
        self.assertEqual(pub.dev_rows_published, dev_bars * 4)
        self.assertEqual(pub.holdout_rows_published, 6 * 4)
        return (pub.dev_manifest.envelope.ref, dev_cutoff_ns)

    def test_infeasible_bounds_and_signal_coverage_do_not_publish(self):
        from fertile_finance.core.study_v4 import StudyV4Error

        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._seed_workspace_dev_and_holdout(root, root / "holdout")
            sdk = ResearchAgentSDK(root)
            now = 1_735_689_600
            mine = sdk.template(
                "factor_mining", research_id="study-a", request_id="req-a"
            )["data"]["plan"]
            mine["objective"]["primary_metric"] = "ic_ir"
            sdk.submit(mine, now_ts=now)
            run = sdk.execute_plan("req-a", now_ts=now)
            self.assertTrue(run["ok"], run)
            trials = sdk.results("req-a")["data"]["trials"]
            selected = [v for v in trials if v["selected"]]
            self.assertEqual(len(selected), 1)
            self.assertEqual(
                Decimal(selected[0]["primary_value"]),
                max(
                    Decimal(v["primary_value"])
                    for v in trials
                    if v["primary_value"] is not None
                ),
            )
            follow = sdk.reuse(
                "req-a",
                next_task_type="factor_combination_search",
                research_id="study-b",
                request_id="req-b",
            )["data"]["plan"]
            follow["constraints"].update(max_single_weight="0.20", max_turnover="0.01")
            self.assertFalse(sdk.validate(follow, now_ts=now)["ok"])
            with self.assertRaises(StudyV4Error):
                sdk.submit(follow, now_ts=now)
            self.assertFalse(sdk.track("req-b")["ok"])
            follow["constraints"].update(
                max_single_weight="0.70", max_turnover="1.50", min_coverage_ratio="1"
            )
            sdk.submit(follow, now_ts=now)
            self.assertEqual(
                sdk.execute_plan("req-b", now_ts=now)["status"], "execution_failed"
            )
            self.assertFalse(sdk.results("req-b")["ok"])
            self.assertFalse(sdk.track("req-b")["data"]["plan"]["emitted_refs"])

    def test_lifecycle_identity_and_concurrent_control(self):
        from unittest.mock import patch
        from fertile_finance.runtime.research.agent_sdk import ResearchAgentSDKError

        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._seed_workspace_dev_and_holdout(root, root / "isolated_synthetic")
            sdk = ResearchAgentSDK(root)
            other = ResearchAgentSDK(root)
            now = 1_735_689_600

            def plan(name):
                return sdk.template(
                    "factor_mining", research_id="study-1-pipeline", request_id=name
                )["data"]["plan"]

            p = plan("req-a")
            other_p = plan("req-a-extra")
            for raw in (other_p, p):
                sdk.submit(raw, mode="draft", now_ts=now)
            self.assertFalse(sdk.pause("req-a")["ok"])
            published = sdk.submit(draft_id="req-a", now_ts=now)["data"]
            self.assertEqual(published["request_id"], "req-a")
            original = sdk._dispatch_v4_kernel

            def interleaved(**kwargs):
                self.assertTrue(other.cancel("req-a")["ok"])
                other.submit(plan("req-other"), mode="draft", now_ts=now)
                return original(**kwargs)

            with patch.object(sdk, "_dispatch_v4_kernel", side_effect=interleaved):
                self.assertFalse(sdk.execute_plan("req-a", now_ts=now)["ok"])
            self.assertTrue(sdk.track("req-other")["ok"])
            self.assertEqual(sdk.submit(p, now_ts=now)["status"], "cancelled")
            first = sdk.submit(draft_id="req-a-extra", now_ts=now)["data"]["digest"]
            second = sdk.submit(dict(other_p, version=2), now_ts=now)["data"]["digest"]
            with self.assertRaisesRegex(ResearchAgentSDKError, "Ambiguous"):
                sdk.cancel("req-a-extra")
            for token in (first, second):
                result = sdk.execute_plan(token, now_ts=now)
                self.assertTrue(result["ok"], result)
                self.assertTrue(sdk.results(token)["ok"])
            self.assertEqual(
                sdk.submit(other_p, now_ts=now)["status"], "verified_complete"
            )
            self.assertTrue(sdk.results(first)["ok"])

    def test_lifecycle_wall_limit_and_settlement(self):
        from unittest.mock import patch
        from test_research_v4_policy_and_vram import _sample_policy, NOW_TS
        from fertile_finance.runtime.research.policy_grant import PolicyGrantLedger
        from contextlib import closing

        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            self._seed_workspace_dev_and_holdout(root, root / "isolated_synthetic")
            policy = _sample_policy(max_concurrent_sessions=1)
            path = root / "policy.json"
            path.write_text(json.dumps(policy.to_dict()))
            sdk = ResearchAgentSDK(root, policy_grant_path=path)

            def usage():
                with closing(PolicyGrantLedger(sdk._policy_ledger_path)) as ledger:
                    return ledger.rolling_usage(policy.policy_id, now_ts=NOW_TS)

            for i, elapsed in enumerate((None, 90, 30)):
                p = sdk.template(
                    "factor_mining",
                    request_id=f"req-wall-{i}",
                    research_id=f"study-wall-{i}",
                )["data"]["plan"]
                p["budget"]["max_wall_seconds"] = 30
                pub = sdk.submit(p, now_ts=NOW_TS)
                self.assertTrue(pub["ok"], pub)
                self.assertEqual(usage()[2], 1)
                if elapsed is None:
                    self.assertTrue(sdk.cancel(p["request_id"])["ok"])
                    with closing(PolicyGrantLedger(sdk._policy_ledger_path)) as ledger:
                        ledger.settle_charge(
                            pub["data"]["derived_grant_id"],
                            actual_gpu_seconds=0,
                            actual_compute_units="0",
                            now_ts=NOW_TS,
                        )
                    self.assertEqual(usage(), (0, Decimal(0), 0))
                    continue
                with patch("fertile_finance.runtime.research.agent_sdk.time") as clock:
                    clock.monotonic.side_effect = (0, elapsed)
                    result = sdk.execute_plan(p["request_id"], now_ts=NOW_TS)
                self.assertEqual(result["ok"], elapsed <= 30, result)
                row = sdk.track(p["request_id"])["data"]["plan"]
                self.assertEqual(row["wall_seconds"], elapsed)
                self.assertEqual(usage()[2], 0)
                if elapsed > 30:
                    self.assertEqual(row["lifecycle_stage"], "failed")
                    self.assertGreater(usage()[1], Decimal("0.0008"))
                    if row["max_attempts"] > 1:
                        spent = usage()[1]
                        with patch(
                            "fertile_finance.runtime.research.agent_sdk.time"
                        ) as clock:
                            clock.monotonic.side_effect = (0, 30)
                            self.assertTrue(
                                sdk.execute_plan(p["request_id"], now_ts=NOW_TS)["ok"]
                            )
                        self.assertGreater(usage()[1], spent)
                        self.assertEqual(usage()[2], 0)

    def test_read_only_zero_mutation_holdout_denial_and_cli_roundtrip(self) -> None:
        with TemporaryDirectory() as tmpdir:
            ws = Path(tmpdir) / "workspace"
            holdout = Path(tmpdir) / "isolated_holdout"
            bars_ref, cutoff_ns = self._seed_workspace_dev_and_holdout(ws, holdout)

            # Initialize controller once to index initial dev snapshot, then open strict read_only SDK:
            ResearchAgentSDK(ws)
            ro_sdk = ResearchAgentSDK(ws, read_only_mode=True)
            fp_before = ro_sdk._state_fingerprint()

            cat_p1 = ro_sdk.catalog(limit=1)
            self.assertTrue(cat_p1["ok"])
            self.assertEqual(cat_p1["trading_authority"], "none")
            self.assertEqual(cat_p1["pagination"]["total"], 1)

            cov = ro_sdk.coverage()
            self.assertTrue(cov["ok"])
            self.assertEqual(
                cov["data"]["datasets"][0]["dev_cutoff_ns"], str(cutoff_ns)
            )

            resolved = ro_sdk.resolve("dataset_bars", "synthetic/equities_1d", "1.0.0")
            self.assertTrue(resolved["ok"])
            self.assertEqual(resolved["data"]["ref"]["digest"], bars_ref.digest)

            # Reject mutable 'latest' alias:
            bad_latest = ro_sdk.resolve(
                "dataset_bars", "synthetic/equities_1d", "latest"
            )
            self.assertFalse(bad_latest["ok"])
            self.assertEqual(bad_latest["status"], "mutable_version_forbidden")

            # Conditional column + symbol + PIT sampling strictly on dev:
            smp = ro_sdk.sample(
                bars_ref,
                as_of_ns=cutoff_ns,
                columns=("instrument_id", "exchange_ts_ns", "close_px"),
                symbols=("AAPL",),
                limit=5,
            )
            self.assertTrue(smp["ok"])
            self.assertEqual(smp["pagination"]["returned"], 5)
            self.assertEqual(smp["pagination"]["next_cursor"], "offset:5")

            # Strictly refuse Holdout partition or Holdout object IDs or future PIT window!
            denied_part = ro_sdk.sample(
                bars_ref, as_of_ns=cutoff_ns, visibility_partition="holdout"
            )
            self.assertFalse(denied_part["ok"])
            self.assertEqual(denied_part["status"], "holdout_forbidden")

            denied_id = ro_sdk.sample(
                "dataset_bars",
                "synthetic/equities_1d_holdout",
                "1.0.0",
                as_of_ns=cutoff_ns,
            )
            self.assertFalse(denied_id["ok"])
            self.assertEqual(denied_id["status"], "holdout_forbidden")

            denied_future = ro_sdk.sample(
                bars_ref,
                as_of_ns=cutoff_ns,
                start_ns=cutoff_ns + DAY_NS,
            )
            self.assertFalse(denied_future["ok"])
            self.assertEqual(denied_future["status"], "pit_lookahead_forbidden")

            cap = ro_sdk.capacity(now_ts=1_735_689_600)
            self.assertTrue(cap["ok"])
            self.assertEqual(len(cap["data"]["candidate_gpu_tiers"]), 4)

            tmpl = ro_sdk.template("factor_mining")
            self.assertTrue(tmpl["ok"])
            est = ro_sdk.estimate(tmpl["data"]["plan"])
            self.assertTrue(est["ok"])
            val = ro_sdk.validate(tmpl["data"]["plan"], now_ts=1_735_689_600)
            self.assertTrue(val["ok"])

            # Assert read_only_mode refuses queue mutation and left 0 bytes changed:
            blocked_sub = ro_sdk.submit(tmpl["data"]["plan"], mode="draft")
            self.assertFalse(blocked_sub["ok"])
            self.assertEqual(blocked_sub["status"], "read_only_mode_enforced")
            self.assertEqual(ro_sdk._state_fingerprint(), fp_before)

            # Verify CLI invocation under pure-stdlib `python3 -B -S`:
            repo_python_dir = str(Path(__file__).resolve().parents[1] / "python")
            env = {"PATH": os.environ.get("PATH", ""), "PYTHONPATH": repo_python_dir}
            proc = subprocess.run(
                [
                    sys.executable,
                    "-B",
                    "-S",
                    "-m",
                    "fertile_finance.runtime.research.agent_sdk",
                    "--workspace",
                    str(ws),
                    "--role",
                    "read_only",
                    "resolve",
                    "--kind",
                    "dataset_bars",
                    "--id",
                    "synthetic/equities_1d",
                    "--version",
                    "1.0.0",
                ],
                env=env,
                capture_output=True,
                text=True,
                check=True,
            )
            cli_json = json.loads(proc.stdout)
            self.assertTrue(cli_json["ok"])
            self.assertEqual(cli_json["data"]["ref"]["digest"], bars_ref.digest)

    def test_cli_published_and_resumed_are_local_queue_receipts(self) -> None:
        for venue in ("local_worker", "hosted_colab"):
            with self.subTest(venue=venue), TemporaryDirectory() as temp:
                base = Path(temp)
                ws = base / "workspace"
                self._seed_workspace_dev_and_holdout(ws, base / "isolated_holdout")
                inbox = base / "research-in" / "plans"
                inbox.mkdir(parents=True)

                def cli(*args: str, role: str = "controller", code: int = 0) -> dict:
                    # Match the seed process so a Parquet fixture can be read back.
                    run = subprocess.run(
                        [
                            sys.executable,
                            "-B",
                            *(["-S"] if sys.flags.no_site else []),
                            "-m",
                            "fertile_finance.runtime.research.agent_sdk",
                            "--workspace",
                            str(ws),
                            "--role",
                            role,
                            *args,
                        ],
                        cwd=base,
                        env={
                            "PYTHONPATH": str(
                                Path(__file__).resolve().parents[1] / "python"
                            )
                        },
                        capture_output=True,
                        text=True,
                    )
                    self.assertEqual(run.returncode, code, run.stderr or run.stdout)
                    response = json.loads(run.stdout)
                    self.assertEqual(response["trading_authority"], "none")
                    self.assertEqual(response["ok"], code == 0)
                    if response["status"] == "published":
                        self.assertIn("已登记到本地队列", run.stdout)
                    return response

                options = [] if venue == "local_worker" else ["--venue", venue]
                plan = cli(
                    "template",
                    "--task-type",
                    "factor_mining",
                    *options,
                    role="read_only",
                )["data"]["plan"]
                self.assertEqual(plan["schema"], "research.v4")
                self.assertEqual(plan["execution_venue"], venue)
                plan_path = base / "request.json"
                plan_path.write_bytes(encode(plan))
                receipt = cli(
                    "submit", "--mode", "publish", "--plan-file", str(plan_path)
                )
                digest = receipt["data"]["digest"]
                queue = ws / "queue/plans_queue.v1.json"
                catalog = ws / "catalog/object_catalog.v1.json"
                item = json.loads(queue.read_bytes())["plans"][digest]
                self.assertEqual(item["canonical_plan"], plan)
                (draft,) = (ws / "inbox/drafts").glob("*.json")
                self.assertEqual(json.loads(draft.read_bytes()), plan)
                ref = ObjectRef.from_dict(receipt["data"]["plan_object_ref"])
                self.assertEqual(ref.kind, "study_plan")
                self.assertEqual(item["plan_object_ref"], ref.to_dict())
                index = CatalogIndex.from_manifest_dict(
                    json.loads(catalog.read_bytes())
                )
                self.assertIsNotNone(index.get(ref))
                self.assertIsNone(item["result_manifest"])
                self.assertEqual(cli("pause", "--plan", digest)["status"], "paused")
                resumed = cli("resume", "--plan", digest)
                for response in (receipt, resumed):
                    self.assertEqual(response["status"], "published")
                    note = " ".join(response["next_actions"])
                    self.assertIn("已登记到本地队列", note)
                    self.assertIn("track", note)
                    self.assertEqual("execute_plan" in note, venue == "local_worker")
                before = queue.read_bytes(), catalog.read_bytes()
                if venue == "hosted_colab":
                    for key in (digest, plan["request_id"]):
                        refused = cli("execute", "--plan", key, code=1)
                        self.assertEqual(refused["status"], "blocked_execution_venue")
                    self.assertFalse((ws / "ephemeral").exists())
                    self.assertFalse((ws / "objects").exists())
                    self.assertFalse(
                        (ws / "private_state/derived_grants.sqlite").exists()
                    )
                single = cli("track", "--plan", digest, role="read_only")
                page = cli("track", role="read_only")
                for response in (single, page):
                    self.assertIn(
                        "已登记到本地队列", " ".join(response["next_actions"])
                    )
                tracked = single["data"]["plan"]
                self.assertEqual(page["data"]["plans"], [tracked])
                self.assertEqual(tracked["lifecycle_stage"], "published")
                self.assertEqual(tracked["attempts_used"], 0)
                self.assertEqual(tracked["completed_shards"], 0)
                self.assertEqual(tracked["emitted_refs"], [])
                self.assertEqual((queue.read_bytes(), catalog.read_bytes()), before)
                self.assertEqual(list(inbox.iterdir()), [])

    def test_end_to_end_four_task_chain_and_two_study_object_ref_reuse(self) -> None:
        """Study 1 mines DAG factors -> computes chunked corr matrix -> trains DL safetensors factor -> appends corr -> Study 2 resolves & reuses Study 1 ObjectRefs in factor_combination_search."""
        with TemporaryDirectory() as tmpdir:
            ws = Path(tmpdir) / "workspace"
            holdout = Path(tmpdir) / "isolated_holdout"
            # Include the five-bar warm-up in the 85% coverage denominator.
            self._seed_workspace_dev_and_holdout(ws, holdout, dev_bars=72)

            inbox_agent = ResearchAgentSDK(ws, agent_role="drive_inbox_only")
            controller = ResearchAgentSDK(ws, agent_role="controller")
            now_ts = 1_735_689_600

            # --- STUDY 1 STEP 1: Task 1 (`factor_mining`) ---
            t1_plan = controller.template(
                "factor_mining",
                research_id="study-1-pipeline",
                request_id="req-s1-mining",
            )["data"]["plan"]
            # Drive-only agent stages draft to inbox; publisher promotion is denied to drive_inbox_only:
            draft_res = inbox_agent.submit(t1_plan, mode="draft", now_ts=now_ts)
            self.assertTrue(draft_res["ok"])
            self.assertEqual(draft_res["status"], "draft_staged")
            denied_pub = inbox_agent.submit(
                draft_id="req-s1-mining", mode="publish", now_ts=now_ts
            )
            self.assertFalse(denied_pub["ok"])

            # Trusted controller validates, registers, publishes, tests pause/resume, and executes:
            pub_t1 = controller.submit(
                draft_id="req-s1-mining", mode="publish", now_ts=now_ts
            )
            self.assertTrue(pub_t1["ok"])
            self.assertTrue(controller.pause("req-s1-mining")["ok"])
            self.assertFalse(
                controller.execute_plan("req-s1-mining", now_ts=now_ts)["ok"]
            )
            self.assertTrue(controller.resume("req-s1-mining")["ok"])

            exe_t1 = controller.execute_plan("req-s1-mining", now_ts=now_ts)
            self.assertTrue(exe_t1["ok"])
            self.assertTrue(exe_t1["data"]["ephemeral_cleaned_verified"])
            mined_panel_refs = [
                ObjectRef.from_dict(r)
                for r in exe_t1["data"]["emitted_refs"]
                if r["kind"] == "factor_panel"
            ]
            self.assertGreaterEqual(len(mined_panel_refs), 2)
            from dataclasses import replace
            from fertile_finance.core.object_ref import VersionConflictError
            from copy import deepcopy

            f = mined_panel_refs[0]
            bad = replace(f, digest="sha256:" + "b" * 64)
            for extras in ((f, bad), (bad, f)):
                with self.assertRaises(VersionConflictError):
                    controller.reuse(
                        "req-s1-mining",
                        next_task_type="factor_correlation",
                        additional_factor_refs=extras,
                    )
            unknown = deepcopy(t1_plan)
            unknown["search_space"]["param_grid"]["dag_template"] = ["not_a_template"]
            self.assertFalse(controller.validate(unknown, now_ts=now_ts)["ok"])

            # --- STUDY 1 STEP 2a: Task 2 (`factor_correlation`) over mined DAG factors ---
            t2a_plan = controller.reuse(
                "req-s1-mining",
                next_task_type="factor_correlation",
                research_id="study-1-pipeline",
                request_id="req-s1-corr-base",
            )["data"]["plan"]
            t2a_plan["search_space"]["param_grid"]["min_valid_pairs"] = ["4"]
            self.assertTrue(
                controller.submit(t2a_plan, mode="publish", now_ts=now_ts)["ok"]
            )
            exe_t2a = controller.execute_plan("req-s1-corr-base", now_ts=now_ts)
            self.assertTrue(exe_t2a["ok"])
            self.assertTrue(exe_t2a["data"]["ephemeral_cleaned_verified"])

            # --- STUDY 1 STEP 3: Task 3 (`deep_learning_factor`) training `tcn_sequence_v1` (`safetensors`) ---
            t3_plan = controller.reuse(
                "req-s1-mining",
                next_task_type="deep_learning_factor",
                research_id="study-1-pipeline",
                request_id="req-s1-dl-tcn",
            )["data"]["plan"]
            self.assertFalse(
                controller.validate(dict(t3_plan, dataset_refs=[]), now_ts=now_ts)["ok"]
            )
            for arch in ("ridge_linear_v1", "elastic_net_v1"):
                plan = deepcopy(t3_plan)
                plan["search_space"]["architecture_id"] = arch
                self.assertFalse(controller.validate(plan, now_ts=now_ts)["ok"])
            t3_plan["search_space"]["param_grid"] = {
                "epochs": ["10"],
                "hidden_dim": ["12"],
                "learning_rate": ["0.015"],
                "sequence_length": ["3"],
                "weight_decay": ["0.001"],
            }
            self.assertTrue(
                controller.submit(t3_plan, mode="publish", now_ts=now_ts)["ok"]
            )
            exe_t3 = controller.execute_plan("req-s1-dl-tcn", now_ts=now_ts)
            self.assertTrue(exe_t3["ok"])
            self.assertTrue(exe_t3["data"]["ephemeral_cleaned_verified"])
            dl_emitted = {
                r["kind"]: ObjectRef.from_dict(r)
                for r in exe_t3["data"]["emitted_refs"]
            }
            self.assertIn("model_artifact", dl_emitted)
            self.assertIn("factor_panel", dl_emitted)

            # --- STUDY 1 STEP 2b: Incremental `factor_correlation` append adding DL factor onto base corr matrix ---
            t2b_reuse = controller.reuse(
                ("req-s1-mining", "req-s1-corr-base", "req-s1-dl-tcn"),
                next_task_type="factor_correlation",
                research_id="study-1-pipeline",
                request_id="req-s1-corr-full",
            )
            self.assertTrue(t2b_reuse["ok"])
            t2b_plan = t2b_reuse["data"]["plan"]
            t2b_plan["version"] = 2
            self.assertEqual(len(t2b_plan["corr_matrix_refs"]), 1)
            self.assertEqual(len(t2b_plan["factor_refs"]), 1)
            self.assertTrue(
                controller.submit(t2b_plan, mode="publish", now_ts=now_ts)["ok"]
            )
            exe_t2b = controller.execute_plan("req-s1-corr-full", now_ts=now_ts)
            self.assertTrue(exe_t2b["ok"])

            # Verify ephemeral root contains zero leftover run directories!
            ephem_root = ws / "ephemeral"
            if ephem_root.exists():
                self.assertEqual(list(ephem_root.iterdir()), [])

            # --- STUDY 2: Resolve & Reuse Study 1's ObjectRefs in `factor_combination_search`! ---
            resolved_dl = controller.resolve(
                "factor_panel",
                dl_emitted["factor_panel"].id,
                dl_emitted["factor_panel"].version,
            )
            self.assertTrue(resolved_dl["ok"])
            self.assertEqual(
                resolved_dl["data"]["ref"]["digest"],
                dl_emitted["factor_panel"].digest,
            )

            study2_reuse = controller.reuse(
                "study-1-pipeline",
                next_task_type="factor_combination_search",
                research_id="study-2-combo",
                request_id="req-s2-combo-opt",
            )
            self.assertTrue(study2_reuse["ok"])
            study2_plan = study2_reuse["data"]["plan"]
            # Study 2 directly references Study 1's mined DAG factors + DL candidate factor + full corr matrix + model_artifact!
            self.assertGreaterEqual(len(study2_plan["factor_refs"]), 3)
            self.assertEqual(len(study2_plan["corr_matrix_refs"]), 1)
            self.assertEqual(len(study2_plan["model_refs"]), 1)
            self.assertIn(
                dl_emitted["factor_panel"].to_dict(), study2_plan["factor_refs"]
            )

            self.assertEqual(study2_plan["constraints"]["max_single_weight"], "0.20")
            self.assertEqual(study2_plan["constraints"]["max_turnover"], "0.45")
            # Give this synthetic long/short test a feasible, explicitly submitted budget.
            study2_plan["constraints"].update(
                max_single_weight="0.70", max_turnover="1.50"
            )
            blocked = dict(
                study2_plan,
                constraints=dict(study2_plan["constraints"], max_single_weight="0.01"),
            )
            self.assertFalse(controller.validate(blocked, now_ts=now_ts)["ok"])
            self.assertTrue(controller.validate(study2_plan, now_ts=now_ts)["ok"])
            self.assertTrue(
                controller.submit(study2_plan, mode="publish", now_ts=now_ts)["ok"]
            )
            exe_s2 = controller.execute_plan("req-s2-combo-opt", now_ts=now_ts)
            self.assertTrue(exe_s2["ok"])
            self.assertEqual(exe_s2["status"], "verified_complete")

            # Inspect Study 2 verified results, trials, Markdown report & full cross-study lineage:
            s2_results = controller.results("req-s2-combo-opt")
            self.assertTrue(s2_results["ok"])
            self.assertGreaterEqual(len(s2_results["data"]["trials"]), 4)
            self.assertIn("Optimality Scope", s2_results["data"]["report_markdown"])

            lin = controller.lineage(
                dl_emitted["factor_panel"].canonical_uri, direction="both"
            )
            self.assertTrue(lin["ok"])
            consumer_kinds = {c["kind"] for c in lin["data"]["consumers"]}
            self.assertIn("factor_corr_matrix", consumer_kinds)
            self.assertIn("factor_panel", consumer_kinds)

            # Verify rebuilt CatalogIndex has zero dangling refs, zero cycles, and zero holdout leaks!
            rebuilt = CatalogIndex.from_manifest_dict(
                json.loads((ws / "catalog" / "object_catalog.v1.json").read_text())
            )
            self.assertEqual(rebuilt.detect_dangling_refs(), ())
            self.assertEqual(rebuilt.detect_cycles(), ())
            self.assertEqual(rebuilt.detect_holdout_leaks(), ())


if __name__ == "__main__":
    unittest.main()
