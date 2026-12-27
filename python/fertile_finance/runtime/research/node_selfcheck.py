"""24h research node self-check suite emitting a verified `gpu-capability-manifest.v1` JSON.

Executes all seven required readiness checks before a 24h research node advertises
online capacity on `research-out`:
1. Drive read & scoped writeback verification (asserting zero Holdout access).
2. Snapshot SHA-256 & exact `Decimal` partition verification (`pull_research_partitions`).
3. GPU tensor operation (real CUDA execution or explicitly tagged `simulated_verification` fallback).
4. Neural network forward + backpropagation + parameter update step (`loss_after < loss_before`).
5. Factor DAG kernel evaluation (`matrix_factor_mining.run_batch_factor_mining`).
6. Constrained search & portfolio weight optimization step (`research_search.freeze_round` + exact `Decimal`).
7. Small-sample CPU exact-`Decimal` parity cross-check (`max_abs_error <= 0.000001`).
"""

import argparse
from collections.abc import Mapping
from dataclasses import dataclass, replace
from decimal import Decimal, ROUND_HALF_EVEN
import importlib
import math
import os
from pathlib import Path
import secrets
from tempfile import TemporaryDirectory
import time
from typing import Any

from ...core.object_ref import (
    Envelope,
    LicensePolicy,
    ObjectRef,
    format_sha256_digest,
)
from ...core.research_dataset import (
    EquityBarRecord,
    HoldoutContaminationError,
    PrecisionViolationError,
)
from ...core.research_plan import digest, encode
from ...data_layer.research_drive_snapshot import (
    CredentialBoundaryViolationError,
    DriveResearchSnapshotPublisher,
    LocalDirectoryTransport,
    RemoteSnapshotIntegrityError,
    ResearchSnapshotTransport,
    pull_research_partitions,
)
from ...domain.factor_dag import (
    DagNode,
    FactorDefinitionVersion,
    FactorInputBinding,
    UniverseScope,
)
from ...domain.matrix_factor_mining import (
    FactorMiningCandidateSpec,
    MatrixFactorMiningConfig,
    MatrixPanelInput,
    run_batch_factor_mining,
)
from ...domain.research_search import freeze_round
from .gpu_capabilities import (
    GpuCapabilityManifest,
    SimulatedHardwareSpec,
    probe_gpu_capabilities,
)

SELFCHECK_REPORT_SCHEMA = "research-node-selfcheck-report.v1"


def _fmt_dec(value: Decimal, *, places: str = "0.00000001") -> str:
    if isinstance(value, float) or type(value) is bool:
        raise PrecisionViolationError("Expected exact Decimal")
    q = value.quantize(Decimal(places), rounding=ROUND_HALF_EVEN)
    if q == Decimal("0"):
        return "0"
    text = format(q, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".") or "0"
    return text


def _stage_synthetic_dev_bars_snapshot(
    dev_transport: ResearchSnapshotTransport,
    *,
    staging_root: Path,
    now_ns: int,
) -> ObjectRef:
    """Publish a small deterministic synthetic `dev` equity bars snapshot into an isolated fixture."""
    holdout_dummy = LocalDirectoryTransport(staging_root / "isolated_holdout_sink")
    publisher = DriveResearchSnapshotPublisher(
        dev_transport=dev_transport,
        holdout_transport=holdout_dummy,
        state_dir=staging_root / "pub_state",
        prefer_parquet=False,
        max_rows_per_partition=32,
    )
    base_day_ns = 1_704_067_200_000_000_000
    day_step_ns = 86_400_000_000_000
    dev_cutoff_ns = base_day_ns + 10 * day_step_ns
    created_ns = max(now_ns, dev_cutoff_ns + day_step_ns)

    symbols = ("AAA", "BBB", "CCC", "DDD", "EEE", "FFF")
    rows: list[EquityBarRecord] = []
    for bar_idx in range(8):
        ts_ns = base_day_ns + bar_idx * day_step_ns
        for sym_idx, root_sym in enumerate(symbols):
            px_base = Decimal(100 + sym_idx * 10 + bar_idx * (sym_idx + 1))
            vol = Decimal(1000 + bar_idx * 50 + sym_idx * 25)
            rows.append(
                EquityBarRecord(
                    instrument_id=f"{root_sym}.XNAS",
                    listing_root=root_sym,
                    frequency="1d",
                    timezone="America/New_York",
                    calendar="XNYS",
                    adjustment_basis="point_in_time_split",
                    corporate_action_revision="rev-1",
                    exchange_ts_ns=ts_ns,
                    first_available_ts_ns=ts_ns + 60_000_000_000,
                    recorded_ts_ns=ts_ns + 60_000_000_000,
                    gap_status="bar",
                    open_px=px_base,
                    high_px=px_base + Decimal("1.50"),
                    low_px=px_base - Decimal("0.75"),
                    close_px=px_base + Decimal("0.50"),
                    volume_qty=vol,
                    amount_notional=(px_base + Decimal("0.50")) * vol,
                )
            )

    lic = LicensePolicy(
        license_id="synthetic-selfcheck-v1",
        cross_device=True,
        hosted_colab=True,
        display_allowed=True,
        derive_allowed=True,
        expires_at_ns=4_102_444_800_000_000_000,
    )
    report = publisher.publish_dataset(
        kind="dataset_bars",
        object_id="synthetic/selfcheck_equities_1d",
        version="1.0.0",
        source="synthetic",
        license_policy=lic,
        dev_cutoff_ns=dev_cutoff_ns,
        rows=rows,
        export_target="research_node_cross_device",
        created_at_ns=created_ns,
        quality_status="synthetic",
        review_state="research_only",
    )
    assert report.dev_manifest is not None
    return report.dev_manifest.envelope.ref


def _check_drive_read_and_writeback(
    node_id: str,
    dev_read_transport: ResearchSnapshotTransport,
    scoped_output_transport: ResearchSnapshotTransport,
    *,
    now_ts: int,
) -> dict[str, Any]:
    read_ident = dev_read_transport.target_identity().lower()
    out_ident = scoped_output_transport.target_identity().lower()
    for ident in (read_ident, out_ident):
        if "holdout" in ident:
            raise HoldoutContaminationError(
                f"24h research node self-check detected forbidden Holdout transport: {ident!r}"
            )
        if (
            "history-drive" in ident
            or "drive.mount" in ident
            or "/content/drive" in ident
        ):
            raise CredentialBoundaryViolationError(
                f"24h research node transport violates credential isolation: {ident!r}"
            )
    if read_ident == out_ident:
        raise CredentialBoundaryViolationError(
            "dev_read_transport and scoped_output_transport must be distinct targets"
        )

    listed_dev = dev_read_transport.list_files("")
    nonce = secrets.token_hex(8)
    probe_relpath = f"nodes/{node_id}/selfcheck-writeback-{nonce}.json"
    probe_payload = encode(
        {
            "checked_at": now_ts,
            "dev_visible_file_count": len(listed_dev),
            "node_id": node_id,
            "nonce": nonce,
            "schema": "node-writeback-probe.v1",
        }
    )
    expected_sha = format_sha256_digest(probe_payload)
    scoped_output_transport.put_bytes(probe_relpath, probe_payload, immutable=True)
    remote_sha, remote_size = scoped_output_transport.stat_sha256_and_size(
        probe_relpath
    )
    readback = scoped_output_transport.get_bytes(
        probe_relpath, max_bytes=len(probe_payload) + 1
    )
    if (
        remote_size != len(probe_payload)
        or remote_sha != expected_sha
        or readback != probe_payload
    ):
        raise RemoteSnapshotIntegrityError(
            "Scoped output writeback SHA-256 verification failed"
        )
    return {
        "dev_files_observed": len(listed_dev),
        "passed": True,
        "writeback_relpath": probe_relpath,
        "writeback_sha256": remote_sha,
    }


def _check_snapshot_sha256(
    dev_read_transport: ResearchSnapshotTransport,
    pinned_dataset_ref: ObjectRef,
    *,
    now_ns: int,
) -> dict[str, Any]:
    pull_res = pull_research_partitions(
        dev_read_transport,
        pinned_dataset_ref,
        execution_venue="research_node_cross_device",
        at_ns=now_ns,
    )
    if not pull_res.pulled_partition_ids or not pull_res.rows:
        raise RemoteSnapshotIntegrityError(
            "Snapshot self-check pulled 0 partitions or 0 rows"
        )
    sample_row = pull_res.rows[0]
    for price_col in ("close_px", "open_px", "volume_qty"):
        if price_col in sample_row and sample_row[price_col] is not None:
            if not isinstance(sample_row[price_col], Decimal):
                raise PrecisionViolationError(
                    f"Decoded column {price_col!r} is not exact Decimal"
                )
    return {
        "bytes_transferred": pull_res.bytes_transferred,
        "manifest_digest": pull_res.manifest_digest,
        "object_ref": pull_res.object_ref.to_dict(),
        "passed": True,
        "pulled_partitions": list(pull_res.pulled_partition_ids),
        "row_count": len(pull_res.rows),
    }


def _check_gpu_tensor_and_backprop(
    *,
    simulated_spec: SimulatedHardwareSpec | None,
) -> tuple[dict[str, Any], dict[str, Any], bool, tuple[Decimal, ...]]:
    """Run GPU tensor matmul + 2-layer neural backprop step (real CUDA or tagged simulated fallback)."""
    real_cuda_verified = False
    tensor_values_dec: list[Decimal] = []

    # Fixed 2x2 matrix input for CPU parity cross-check:
    # A = [[1.5, -0.5], [2.0, 1.25]], B = [[0.75, 1.0], [-1.5, 2.0]]
    # A @ B = [[1.875, 0.5], [-0.375, 4.5]]
    if simulated_spec is None:
        try:
            torch = importlib.import_module("torch")
            if hasattr(torch, "cuda") and torch.cuda.is_available():
                a_t = torch.tensor(
                    [[1.5, -0.5], [2.0, 1.25]],
                    dtype=torch.float64,
                    device="cuda",
                )
                b_t = torch.tensor(
                    [[0.75, 1.0], [-1.5, 2.0]],
                    dtype=torch.float64,
                    device="cuda",
                )
                c_t = torch.matmul(a_t, b_t)
                flat = [float(v) for v in c_t.reshape(-1).detach().cpu().tolist()]
                tensor_values_dec = [Decimal(f"{v:.8f}") for v in flat]

                # Backprop step on CUDA
                torch.manual_seed(7)
                x_t = torch.tensor(
                    [[1.0, -0.5, 0.25], [0.5, 1.0, -0.75], [-0.5, 0.25, 1.0]],
                    dtype=torch.float64,
                    device="cuda",
                )
                y_t = torch.tensor(
                    [[0.8], [-0.4], [0.6]],
                    dtype=torch.float64,
                    device="cuda",
                )
                w1 = torch.tensor(
                    [[0.3, -0.2], [0.1, 0.4], [-0.25, 0.15]],
                    dtype=torch.float64,
                    device="cuda",
                    requires_grad=True,
                )
                w2 = torch.tensor(
                    [[0.5], [-0.35]],
                    dtype=torch.float64,
                    device="cuda",
                    requires_grad=True,
                )
                pred_0 = torch.tanh(x_t @ w1) @ w2
                loss_0 = torch.mean((pred_0 - y_t) ** 2)
                loss_before_val = Decimal(f"{float(loss_0.item()):.8f}")
                loss_0.backward()
                grad_norm_val = Decimal(
                    f"{float(torch.norm(w1.grad).item() + torch.norm(w2.grad).item()):.8f}"
                )
                with torch.no_grad():
                    w1 -= 0.15 * w1.grad
                    w2 -= 0.15 * w2.grad
                    pred_1 = torch.tanh(x_t @ w1) @ w2
                    loss_1 = torch.mean((pred_1 - y_t) ** 2)
                loss_after_val = Decimal(f"{float(loss_1.item()):.8f}")
                if loss_after_val >= loss_before_val or grad_norm_val <= Decimal("0"):
                    raise RuntimeError(
                        "CUDA backprop self-check failed to decrease loss"
                    )
                real_cuda_verified = True
                return (
                    {
                        "backend": "torch_cuda",
                        "hardware_verified": True,
                        "output_flat": [_fmt_dec(d) for d in tensor_values_dec],
                        "passed": True,
                    },
                    {
                        "backend": "torch_cuda_autograd",
                        "grad_l1_norm": _fmt_dec(grad_norm_val),
                        "loss_after": _fmt_dec(loss_after_val),
                        "loss_before": _fmt_dec(loss_before_val),
                        "passed": True,
                    },
                    True,
                    tuple(tensor_values_dec),
                )
        except ImportError:
            real_cuda_verified = False

    # Deterministic pure-Python float64 fallback explicitly tagged `simulated_verification`!
    a_row0 = (1.5, -0.5)
    a_row1 = (2.0, 1.25)
    a_mat = (a_row0, a_row1)
    b_row0 = (0.75, 1.0)
    b_row1 = (-1.5, 2.0)
    b_mat = (b_row0, b_row1)
    c_flat: list[Decimal] = []
    for i in range(2):
        for j in range(2):
            cell_f = a_mat[i][0] * b_mat[0][j] + a_mat[i][1] * b_mat[1][j]
            c_flat.append(Decimal(f"{cell_f:.8f}"))

    # Analytical 2-layer neural network (3 -> 2 -> 1, tanh hidden) forward + backprop + GD step:
    x_samples = tuple(
        (
            0.25 * float(4 - 2 * row_i),
            0.25 * float(row_i * 3 - 2),
            0.25 * float(1 + row_i),
        )
        for row_i in range(3)
    )
    y_targets = tuple(0.4 * float(2 - (row_i % 2) * 3 + row_i) for row_i in range(3))
    w1_f = [[0.1 * float(3 - in_i * 2), 0.15 * float(in_i - 1)] for in_i in range(3)]
    w2_f = [0.5, -0.35]

    def _forward_and_mse(
        weights1: list[list[float]], weights2: list[float]
    ) -> tuple[float, list[list[float]], list[float]]:
        hiddens: list[list[float]] = []
        preds: list[float] = []
        sq_err = 0.0
        for row_x, target_y in zip(x_samples, y_targets, strict=True):
            h = [
                math.tanh(
                    row_x[0] * weights1[0][h_i]
                    + row_x[1] * weights1[1][h_i]
                    + row_x[2] * weights1[2][h_i]
                )
                for h_i in range(2)
            ]
            pred = h[0] * weights2[0] + h[1] * weights2[1]
            hiddens.append(h)
            preds.append(pred)
            sq_err += (pred - target_y) ** 2
        return sq_err / len(x_samples), hiddens, preds

    loss_before_f, h_cache, pred_cache = _forward_and_mse(w1_f, w2_f)
    n_s = float(len(x_samples))
    grad_w2 = [0.0, 0.0]
    grad_w1 = [[0.0, 0.0], [0.0, 0.0], [0.0, 0.0]]

    for s_idx, (row_x, target_y) in enumerate(zip(x_samples, y_targets, strict=True)):
        d_pred = (2.0 / n_s) * (pred_cache[s_idx] - target_y)
        for h_i in range(2):
            grad_w2[h_i] += d_pred * h_cache[s_idx][h_i]
            d_h = d_pred * w2_f[h_i] * (1.0 - h_cache[s_idx][h_i] ** 2)
            for in_i in range(3):
                grad_w1[in_i][h_i] += d_h * row_x[in_i]

    grad_l1_f = sum(abs(g) for g in grad_w2) + sum(
        abs(g) for row_g in grad_w1 for g in row_g
    )
    lr = 0.15
    w2_updated = [w2_f[h_i] - lr * grad_w2[h_i] for h_i in range(2)]
    w1_updated = [
        [w1_f[in_i][h_i] - lr * grad_w1[in_i][h_i] for h_i in range(2)]
        for in_i in range(3)
    ]
    loss_after_f, _, _ = _forward_and_mse(w1_updated, w2_updated)

    loss_before_dec = Decimal(f"{loss_before_f:.8f}")
    loss_after_dec = Decimal(f"{loss_after_f:.8f}")
    grad_l1_dec = Decimal(f"{grad_l1_f:.8f}")
    if loss_after_dec >= loss_before_dec or grad_l1_dec <= Decimal("0"):
        raise RuntimeError(
            f"Analytical backprop self-check failed: loss_before={loss_before_dec}, loss_after={loss_after_dec}"
        )

    return (
        {
            "backend": "simulated_stdlib_matrix",
            "hardware_verified": False,
            "output_flat": [_fmt_dec(d) for d in c_flat],
            "passed": True,
        },
        {
            "backend": "simulated_analytical_backprop",
            "grad_l1_norm": _fmt_dec(grad_l1_dec),
            "loss_after": _fmt_dec(loss_after_dec),
            "loss_before": _fmt_dec(loss_before_dec),
            "passed": True,
        },
        real_cuda_verified,
        tuple(c_flat),
    )


def _check_factor_kernel() -> tuple[dict[str, Any], tuple[Decimal, ...]]:
    """Execute 1 real `matrix_factor_mining` Factor DAG kernel over a synthetic PIT panel."""
    base_ts = 1_704_067_200_000_000_000
    step_ns = 86_400_000_000_000
    timestamps = tuple(base_ts + idx * step_ns for idx in range(10))
    cutoff_ns = timestamps[-1] + step_ns
    assets = ("AAA", "BBB", "CCC", "DDD", "EEE", "FFF")

    universe_ref = ObjectRef(
        kind="library_source",
        id="synthetic/selfcheck_univ",
        version="1.0.0",
        digest=format_sha256_digest(b"selfcheck-universe-v1"),
    )
    bars_ref = ObjectRef(
        kind="dataset_bars",
        id="synthetic/selfcheck_bars",
        version="1.0.0",
        digest=format_sha256_digest(b"selfcheck-bars-v1"),
    )

    close_by_asset: dict[str, tuple[Decimal | None, ...]] = {}
    for a_idx, sym in enumerate(assets):
        series: list[Decimal | None] = []
        for t_idx in range(len(timestamps)):
            # Monotonic cross-sectional momentum drift so pct_change + cs_rank produces clean non-degenerate IC.
            val = Decimal(100 + a_idx * 5) + Decimal((a_idx + 1) * t_idx) * Decimal(
                "0.75"
            )
            series.append(val)
        close_by_asset[sym] = tuple(series)

    panel = MatrixPanelInput(
        universe_ref=universe_ref,
        dataset_refs=(bars_ref,),
        timestamps_ns=timestamps,
        decision_cutoff_ns=cutoff_ns,
        asset_ids=assets,
        columns_by_source={(bars_ref, "close_px"): close_by_asset},
        close_prices=close_by_asset,
    )

    lic = LicensePolicy(
        license_id="synthetic-selfcheck-v1",
        cross_device=True,
        hosted_colab=True,
        display_allowed=True,
        derive_allowed=True,
        expires_at_ns=4_102_444_800_000_000_000,
    )
    fac_env = Envelope(
        ref=ObjectRef(
            kind="factor_definition",
            id="synthetic/selfcheck_cs_mom2",
            version=1,
            digest=format_sha256_digest(b"selfcheck-factor-def-v1"),
        ),
        source="synthetic",
        created_at_ns=cutoff_ns,
        as_of_ns=cutoff_ns,
        license=lic,
        visibility_partition="dev",
        quality_status="synthetic",
        review_state="research_only",
        dependencies=(bars_ref,),
    )
    fac_def = FactorDefinitionVersion(
        envelope=fac_env,
        inputs=(
            FactorInputBinding(
                alias="px_close",
                source_kind="dataset_column",
                ref=bars_ref,
                column="close_px",
            ),
        ),
        nodes=(
            DagNode(
                node_id="ret2",
                op="pct_change",
                args=("px_close",),
                params={"periods": 2},
            ),
            DagNode(
                node_id="out_rank",
                op="cs_rank",
                args=("ret2",),
            ),
        ),
        output_node="out_rank",
        unit="rank_0_1",
        frequency="1d",
        universe_scope=UniverseScope(
            universe_id="selfcheck_univ",
            asset_classes=("us_equity",),
            calendar="XNYS",
        ),
    )

    report = run_batch_factor_mining(
        panel,
        (
            FactorMiningCandidateSpec(
                candidate_id="synthetic/selfcheck_cs_mom2",
                definition=fac_def,
            ),
        ),
        MatrixFactorMiningConfig(
            requested_backend="decimal_exact",
            compute_dtype="decimal_exact",
            num_shards=1,
            min_cross_section=5,
            quantile_count=3,
            as_of_ns=cutoff_ns,
            created_at_ns=cutoff_ns,
            license_policy=lic,
        ),
    )
    if len(report.evaluations) != 1 or report.failures:
        raise RuntimeError(
            f"Factor kernel self-check failed: evals={len(report.evaluations)}, failures={len(report.failures)}"
        )
    ev = report.evaluations[0]
    rank_ic = (
        ev.cross_sectional_rank_ic
        if ev.cross_sectional_rank_ic is not None
        else Decimal("0")
    )
    last_bar_ranks = (ev.coverage_ratio, rank_ic)
    return (
        {
            "actual_backend": report.aggregate_receipt.actual_backend,
            "operator_routes": [
                list(route) for route in report.aggregate_receipt.operator_routes
            ],
            "fallback_reasons": list(report.aggregate_receipt.fallback_reasons),
            "candidate_id": ev.candidate_id,
            "coverage_ratio": _fmt_dec(ev.coverage_ratio),
            "mean_rank_ic": _fmt_dec(rank_ic),
            "passed": True,
        },
        last_bar_ranks,
    )


def _check_optimization_step() -> dict[str, Any]:
    """Execute 1 search round (`freeze_round`) + constrained exact-`Decimal` simplex weight optimization."""
    ctx_digest = digest(b"node-selfcheck-opt-context-v1")
    round_1 = freeze_round(
        (5, 10, 20, 40),
        context=ctx_digest,
        method="sobol",
        seed=42,
        budget=4,
        batch_size=2,
        scores={},
    )
    if len(round_1.candidates) != 2:
        raise RuntimeError(
            "research_search.freeze_round failed to emit 2 Sobol candidates"
        )

    # Constrained 3-factor long-only combination step (`sum == 1`, `0 <= w_i <= 0.50`):
    expected_alphas = (Decimal("0.08"), Decimal("0.05"), Decimal("0.01"))
    turnover_cost = Decimal("0.005")
    baseline_weights = (
        Decimal("0.33333333"),
        Decimal("0.33333333"),
        Decimal("0.33333334"),
    )
    candidate_grid = (
        (Decimal("0.50"), Decimal("0.35"), Decimal("0.15")),
        (Decimal("0.50"), Decimal("0.50"), Decimal("0")),
        (Decimal("0.40"), Decimal("0.40"), Decimal("0.20")),
    )

    def _net_objective(weights: tuple[Decimal, Decimal, Decimal]) -> Decimal:
        gross = sum(
            (w * a for w, a in zip(weights, expected_alphas, strict=True)),
            Decimal("0"),
        )
        l1_shift = sum(
            (abs(w - bw) for w, bw in zip(weights, baseline_weights, strict=True)),
            Decimal("0"),
        )
        return gross - turnover_cost * l1_shift

    baseline_score = _net_objective(baseline_weights)
    best_weights = baseline_weights
    best_score = baseline_score
    for cand in candidate_grid:
        if sum(cand, Decimal("0")) == Decimal("1") and all(
            Decimal("0") <= w <= Decimal("0.50") for w in cand
        ):
            sc = _net_objective(cand)
            if sc > best_score:
                best_score = sc
                best_weights = cand

    if best_score <= baseline_score:
        raise RuntimeError(
            "Optimization step failed to improve over equal-weight baseline"
        )

    return {
        "baseline_net_score": _fmt_dec(baseline_score),
        "best_net_score": _fmt_dec(best_score),
        "best_weights": [_fmt_dec(w) for w in best_weights],
        "passed": True,
        "sobol_candidates": list(round_1.candidates),
    }


def _check_cpu_parity(tensor_flat_observed: tuple[Decimal, ...]) -> dict[str, Any]:
    """Compare accelerator/float tensor output against exact `Decimal` CPU reference."""
    a00, a01 = Decimal("1.5"), Decimal("-0.5")
    a10, a11 = Decimal("2.0"), Decimal("1.25")
    b00, b01 = Decimal("0.75"), Decimal("1.0")
    b10, b11 = Decimal("-1.5"), Decimal("2.0")
    cpu_exact_ref = (
        a00 * b00 + a01 * b10,
        a00 * b01 + a01 * b11,
        a10 * b00 + a11 * b10,
        a10 * b01 + a11 * b11,
    )
    if len(tensor_flat_observed) != len(cpu_exact_ref):
        raise RuntimeError("Tensor output dimension mismatch in CPU parity check")
    max_err = max(
        abs(obs - ref)
        for obs, ref in zip(tensor_flat_observed, cpu_exact_ref, strict=True)
    )
    tol = Decimal("0.000001")
    if max_err > tol:
        raise RuntimeError(
            f"CPU parity check exceeded tolerance: max_abs_error={max_err} > {tol}"
        )
    return {
        "cpu_exact_reference": [_fmt_dec(v) for v in cpu_exact_ref],
        "max_abs_error": _fmt_dec(max_err),
        "passed": True,
        "tolerance": _fmt_dec(tol),
    }


@dataclass(frozen=True)
class NodeSelfCheckSuiteResult:
    """Complete output of the 24h research node self-check suite."""

    schema: str
    node_id: str
    checked_at: int
    all_passed: bool
    checks: Mapping[str, Mapping[str, Any]]
    capability_manifest: GpuCapabilityManifest

    def to_dict(self) -> dict[str, Any]:
        return {
            "all_passed": self.all_passed,
            "capability_manifest": self.capability_manifest.to_dict(),
            "checked_at": self.checked_at,
            "checks": {k: dict(v) for k, v in sorted(self.checks.items())},
            "node_id": self.node_id,
            "schema": self.schema,
        }


def run_node_selfcheck(
    state_root: Path,
    *,
    node_id: str = "local-research-node",
    dev_read_transport: ResearchSnapshotTransport | None = None,
    scoped_output_transport: ResearchSnapshotTransport | None = None,
    pinned_dataset_ref: ObjectRef | None = None,
    grant_path: Path | None = None,
    ledger_db_path: Path | None = None,
    min_disk_mb: int = 1_024,
    gpu_required: bool = False,
    simulated_spec: SimulatedHardwareSpec | None = None,
    publish_manifest_to_output: bool = True,
    now_ts: int | None = None,
) -> NodeSelfCheckSuiteResult:
    """Execute the 7-part 24h research node self-check suite and emit verified `gpu-capability-manifest.v1`."""
    now = int(time.time()) if now_ts is None else now_ts
    now_ns = now * 1_000_000_000
    state_root.mkdir(parents=True, mode=0o700, exist_ok=True)

    with TemporaryDirectory(dir=state_root) as tmp_dir_str:
        tmp_dir = Path(tmp_dir_str)
        eff_dev_transport = (
            dev_read_transport
            if dev_read_transport is not None
            else LocalDirectoryTransport(tmp_dir / "ephemeral_dev_in")
        )
        eff_out_transport = (
            scoped_output_transport
            if scoped_output_transport is not None
            else LocalDirectoryTransport(tmp_dir / "ephemeral_research_out")
        )
        eff_dataset_ref = (
            pinned_dataset_ref
            if pinned_dataset_ref is not None
            else _stage_synthetic_dev_bars_snapshot(
                eff_dev_transport,
                staging_root=tmp_dir,
                now_ns=now_ns,
            )
        )

        checks: dict[str, dict[str, Any]] = {}
        all_passed = True
        real_cuda_ok = False
        tensor_flat: tuple[Decimal, ...] = ()

        # 1. Drive read + scoped writeback
        try:
            checks["drive_read_and_scoped_writeback"] = _check_drive_read_and_writeback(
                node_id,
                eff_dev_transport,
                eff_out_transport,
                now_ts=now,
            )
        except (HoldoutContaminationError, CredentialBoundaryViolationError):
            raise
        except Exception as exc:
            all_passed = False
            checks["drive_read_and_scoped_writeback"] = {
                "error": str(exc),
                "passed": False,
            }

        # 2. Snapshot SHA-256 verification
        try:
            checks["snapshot_sha256_check"] = _check_snapshot_sha256(
                eff_dev_transport,
                eff_dataset_ref,
                now_ns=max(now_ns, 1_706_000_000_000_000_000),
            )
        except Exception as exc:
            all_passed = False
            checks["snapshot_sha256_check"] = {
                "error": str(exc),
                "passed": False,
            }

        # 3 & 4. GPU tensor op + backprop step
        try:
            tensor_res, backprop_res, real_cuda_ok, tensor_flat = (
                _check_gpu_tensor_and_backprop(simulated_spec=simulated_spec)
            )
            checks["gpu_tensor_op"] = tensor_res
            checks["backprop_step"] = backprop_res
        except Exception as exc:
            all_passed = False
            checks["gpu_tensor_op"] = {"error": str(exc), "passed": False}
            checks["backprop_step"] = {"error": str(exc), "passed": False}

        # 5. Factor DAG kernel
        try:
            fac_res, _ = _check_factor_kernel()
            checks["factor_kernel"] = fac_res
        except Exception as exc:
            all_passed = False
            checks["factor_kernel"] = {"error": str(exc), "passed": False}

        # 6. Optimization step
        try:
            checks["optimization_step"] = _check_optimization_step()
        except Exception as exc:
            all_passed = False
            checks["optimization_step"] = {"error": str(exc), "passed": False}

        # 7. Small CPU parity cross-check
        try:
            if not tensor_flat:
                raise RuntimeError("Skipped CPU parity check due to failed tensor op")
            checks["cpu_parity_crosscheck"] = _check_cpu_parity(tensor_flat)
        except Exception as exc:
            all_passed = False
            checks["cpu_parity_crosscheck"] = {"error": str(exc), "passed": False}

        base_manifest = probe_gpu_capabilities(
            state_root,
            node_id=node_id,
            grant_path=grant_path,
            ledger_db_path=ledger_db_path,
            min_disk_mb=min_disk_mb,
            gpu_required=gpu_required,
            simulated_spec=simulated_spec,
            now_ts=now,
        )

        # Enforce hard verification_mode & failure status propagation on capability manifest.
        ver_mode = (
            "hardware_verified"
            if (
                real_cuda_ok
                and not base_manifest.simulated
                and base_manifest.gpu_present
            )
            else "simulated_verification"
        )
        final_status = base_manifest.status
        final_reason = base_manifest.status_reason
        if not all_passed:
            final_status = "error"
            final_reason = "selfcheck_failed"

        verified_manifest = GpuCapabilityManifest.from_json_bytes(
            replace(
                base_manifest,
                status=final_status,
                status_reason=final_reason,
                verification_mode=ver_mode,
            ).to_json_bytes()
        )

        # Persist private local capability manifest (`0o600`).
        local_manifest_path = state_root / f"{node_id}-capability-manifest.v1.json"
        fd = os.open(
            local_manifest_path,
            os.O_CREAT | os.O_TRUNC | os.O_WRONLY | os.O_NOFOLLOW,
            0o600,
        )
        try:
            os.write(fd, verified_manifest.to_json_bytes())
            os.fsync(fd)
        finally:
            os.close(fd)

        suite_result = NodeSelfCheckSuiteResult(
            schema=SELFCHECK_REPORT_SCHEMA,
            node_id=node_id,
            checked_at=now,
            all_passed=all_passed,
            checks=checks,
            capability_manifest=verified_manifest,
        )

        if publish_manifest_to_output and scoped_output_transport is not None:
            manifest_rel = f"nodes/{node_id}/gpu-capability-manifest.v1.json"
            manifest_bytes = verified_manifest.to_json_bytes()
            scoped_output_transport.put_bytes(
                manifest_rel, manifest_bytes, immutable=False
            )
            if (
                scoped_output_transport.get_bytes(
                    manifest_rel, max_bytes=len(manifest_bytes) + 1
                )
                != manifest_bytes
            ):
                raise RemoteSnapshotIntegrityError(
                    "Capability manifest read-back verification failed"
                )

            report_rel = f"nodes/{node_id}/selfcheck-report.v1.json"
            report_bytes = encode(suite_result.to_dict())
            scoped_output_transport.put_bytes(report_rel, report_bytes, immutable=False)

        return suite_result


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--node-id", default="local-research-node")
    parser.add_argument("--grant", type=Path, default=None)
    parser.add_argument("--gpu-required", action="store_true")
    parser.add_argument("--emit-manifest-only", action="store_true")
    args = parser.parse_args(argv)

    result = run_node_selfcheck(
        args.root.resolve(),
        node_id=args.node_id,
        grant_path=args.grant,
        gpu_required=args.gpu_required,
    )
    out_bytes = (
        result.capability_manifest.to_json_bytes()
        if args.emit_manifest_only
        else encode(result.to_dict())
    )
    print(out_bytes.decode("ascii"))
    return 0 if result.all_passed else 1


if __name__ == "__main__":
    raise SystemExit(main())
