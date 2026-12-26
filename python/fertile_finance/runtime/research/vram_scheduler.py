"""Deterministic peak VRAM estimator, cost-ordered multi-tier GPU selector, and fallback FSM.

Maps `research.v4` matrix/deep-learning plans to cost-ordered candidate GPU tiers
(`T4`, `L4`, `A100`, `H100`) respecting `gpu_policy.preferred_tiers`, policy tier
allowlists, and exact `Decimal` Compute Unit (CU) budgets while preventing small
tasks from wasting `A100`/`H100`.

Handles:
1. Preferred tier stockout -> next cost-ordered candidate tier.
2. Smaller-VRAM tier or runtime CUDA OOM -> iterative `block_shape` / `batch_size` halving.
3. Controlled `cpu_fallback` ONLY when `compute == "prefer_gpu"` and `cpu_fallback == True`.
4. Structured receipts (`estimated_vram_mb`, `allocated_tier`, `peak_vram_mb`,
   `wall_seconds`, `degradation_reason`, `compute_units_charged`).
"""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal, ROUND_CEILING, ROUND_HALF_UP
from typing import Any

from ...core.research_dataset import PrecisionViolationError
from ...core.research_plan import check_int
from ...core.study_v4 import (
    COMPUTE_DTYPES,
    GPU_TIERS,
    StudyRequestV4,
    check_decimal_str,
)

MIB = 1024 * 1024

DTYPE_BYTES: dict[str, int] = {
    "float32": 4,
    "float64": 8,
    "decimal_exact": 16,
}


class GpuAllocationError(RuntimeError):
    """No compliant GPU tier or permitted CPU fallback could satisfy the study."""


@dataclass(frozen=True)
class GpuTierSpec:
    tier: str
    total_vram_mb: int
    usable_vram_mb: int
    cu_per_hour: Decimal
    compute_capability: str

    def cu_cost_for_seconds(self, wall_seconds: int) -> Decimal:
        check_int(wall_seconds, low=0, high=86_400 * 30)
        raw = (self.cu_per_hour * Decimal(wall_seconds)) / Decimal(3600)
        return raw.quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP)


# Strictly cost-ordered from lowest CU burn rate to highest: T4 < L4 < A100 < H100.
GPU_TIER_CATALOG: tuple[GpuTierSpec, ...] = (
    GpuTierSpec(
        tier="T4",
        total_vram_mb=15_360,
        usable_vram_mb=14_336,
        cu_per_hour=Decimal("1.96"),
        compute_capability="sm_75",
    ),
    GpuTierSpec(
        tier="L4",
        total_vram_mb=23_040,
        usable_vram_mb=21_504,
        cu_per_hour=Decimal("4.82"),
        compute_capability="sm_89",
    ),
    GpuTierSpec(
        tier="A100",
        total_vram_mb=40_960,
        usable_vram_mb=38_912,
        cu_per_hour=Decimal("13.08"),
        compute_capability="sm_80",
    ),
    GpuTierSpec(
        tier="H100",
        total_vram_mb=81_920,
        usable_vram_mb=77_824,
        cu_per_hour=Decimal("26.16"),
        compute_capability="sm_90",
    ),
)
GPU_TIER_BY_NAME: dict[str, GpuTierSpec] = {
    spec.tier: spec for spec in GPU_TIER_CATALOG
}
CPU_CU_PER_HOUR = Decimal("0.10")

# Small-task threshold: tasks needing <= 4096 MiB must never spill onto non-preferred A100/H100.
SMALL_TASK_MAX_VRAM_MB = 4_096
HIGH_END_TIERS: frozenset[str] = frozenset({"A100", "H100"})


def _to_exact_decimal(value: object, *, field_name: str) -> Decimal:
    if isinstance(value, float) or type(value) is bool:
        raise PrecisionViolationError(f"{field_name} cannot be a float or bool")
    if isinstance(value, Decimal):
        return value
    _, dec = check_decimal_str(value, field_name=field_name)
    return dec


def _ceil_mib(num_bytes: Decimal | int) -> int:
    dec_bytes = Decimal(num_bytes) if isinstance(num_bytes, int) else num_bytes
    if dec_bytes <= Decimal(0):
        return 0
    return int((dec_bytes / Decimal(MIB)).to_integral_value(rounding=ROUND_CEILING))


@dataclass(frozen=True)
class VramEstimate:
    """Deterministic peak VRAM breakdown in MiB."""

    tensor_shape: tuple[int, int, int]
    block_shape: tuple[int, int]
    compute_dtype: str
    batch_size: int
    active_panel_mb: int
    workspace_mb: int
    model_state_mb: int
    activation_mb: int
    cuda_context_reserve_mb: int
    safety_headroom_mb: int
    estimated_vram_mb: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "activation_mb": self.activation_mb,
            "active_panel_mb": self.active_panel_mb,
            "batch_size": self.batch_size,
            "block_shape": list(self.block_shape),
            "compute_dtype": self.compute_dtype,
            "cuda_context_reserve_mb": self.cuda_context_reserve_mb,
            "estimated_vram_mb": self.estimated_vram_mb,
            "model_state_mb": self.model_state_mb,
            "safety_headroom_mb": self.safety_headroom_mb,
            "tensor_shape": list(self.tensor_shape),
            "workspace_mb": self.workspace_mb,
        }


def estimate_peak_vram(
    *,
    tensor_shape: Sequence[int],
    block_shape: Sequence[int],
    compute_dtype: str,
    operator_workspace_factor: Decimal | str = "2.5",
    model_params: int = 0,
    batch_size: int = 1,
    optimizer_states: int = 0,
    cuda_context_reserve_mb: int = 512,
    safety_headroom_ratio: Decimal | str = "0.15",
) -> VramEstimate:
    """Deterministically estimate peak GPU VRAM (MiB) from tensor/block/model geometry."""
    if len(tensor_shape) != 3:
        raise ValueError("tensor_shape must be (T, N, F)")
    if len(block_shape) != 2:
        raise ValueError("block_shape must be (rows, cols)")
    t_dim, n_dim, f_dim = tensor_shape[0], tensor_shape[1], tensor_shape[2]
    b_rows, b_cols = block_shape[0], block_shape[1]
    check_int(t_dim, low=1, high=1_000_000)
    check_int(n_dim, low=1, high=100_000)
    check_int(f_dim, low=1, high=100_000)
    check_int(b_rows, low=1, high=65_536)
    check_int(b_cols, low=1, high=65_536)
    if compute_dtype not in COMPUTE_DTYPES:
        raise ValueError(f"Unsupported compute_dtype {compute_dtype!r}")
    ws_factor = _to_exact_decimal(
        operator_workspace_factor, field_name="operator_workspace_factor"
    )
    headroom_ratio = _to_exact_decimal(
        safety_headroom_ratio, field_name="safety_headroom_ratio"
    )
    if ws_factor < Decimal(0) or ws_factor > Decimal(32):
        raise ValueError("operator_workspace_factor must be in [0, 32]")
    if headroom_ratio < Decimal(0) or headroom_ratio > Decimal(2):
        raise ValueError("safety_headroom_ratio must be in [0, 2]")
    check_int(model_params, low=0, high=10**11)
    check_int(batch_size, low=1, high=1_048_576)
    check_int(optimizer_states, low=0, high=8)
    check_int(cuda_context_reserve_mb, low=0, high=16_384)

    elem_bytes = DTYPE_BYTES[compute_dtype]
    eff_t = min(t_dim, b_rows)
    eff_n = min(n_dim, b_cols)
    active_panel_bytes = (eff_t * eff_n * f_dim + b_rows * b_cols) * elem_bytes
    workspace_bytes = (Decimal(active_panel_bytes) * ws_factor).to_integral_value(
        rounding=ROUND_CEILING
    )

    if model_params > 0:
        # Parameters + gradients (when training) + optimizer moment buffers.
        state_multiplier = 1 + (1 + optimizer_states if optimizer_states > 0 else 0)
        model_state_bytes = model_params * elem_bytes * state_multiplier
        activation_bytes = batch_size * eff_t * f_dim * elem_bytes * 4
    else:
        model_state_bytes = 0
        activation_bytes = 0

    raw_bytes = (
        Decimal(active_panel_bytes)
        + workspace_bytes
        + Decimal(model_state_bytes)
        + Decimal(activation_bytes)
    )
    headroom_bytes = (raw_bytes * headroom_ratio).to_integral_value(
        rounding=ROUND_CEILING
    )

    panel_mb = _ceil_mib(active_panel_bytes)
    ws_mb = _ceil_mib(workspace_bytes)
    model_mb = _ceil_mib(model_state_bytes)
    act_mb = _ceil_mib(activation_bytes)
    headroom_mb = _ceil_mib(headroom_bytes)
    total_compute_mb = _ceil_mib(raw_bytes + headroom_bytes)
    estimated_mb = cuda_context_reserve_mb + total_compute_mb

    return VramEstimate(
        tensor_shape=(t_dim, n_dim, f_dim),
        block_shape=(b_rows, b_cols),
        compute_dtype=compute_dtype,
        batch_size=batch_size,
        active_panel_mb=panel_mb,
        workspace_mb=ws_mb,
        model_state_mb=model_mb,
        activation_mb=act_mb,
        cuda_context_reserve_mb=cuda_context_reserve_mb,
        safety_headroom_mb=headroom_mb,
        estimated_vram_mb=estimated_mb,
    )


@dataclass(frozen=True)
class TierAllocationPlan:
    """Selected device/tier, downsized block/batch geometry, and transition history."""

    allocated_tier: str
    estimated_vram_mb: int
    effective_block_shape: tuple[int, int]
    effective_batch_size: int
    projected_compute_units: str
    degradation_reason: str
    transitions: tuple[str, ...]

    def finalize_receipt(
        self,
        *,
        peak_vram_mb: int,
        wall_seconds: int,
    ) -> "VramExecutionReceipt":
        check_int(peak_vram_mb, low=0, high=1_048_576)
        check_int(wall_seconds, low=1, high=86_400 * 30)
        if self.allocated_tier == "CPU":
            if peak_vram_mb != 0:
                raise ValueError("CPU execution receipt must report peak_vram_mb=0")
            cu = ((CPU_CU_PER_HOUR * Decimal(wall_seconds)) / Decimal(3600)).quantize(
                Decimal("0.0001"), rounding=ROUND_HALF_UP
            )
        else:
            spec = GPU_TIER_BY_NAME[self.allocated_tier]
            cu = spec.cu_cost_for_seconds(wall_seconds)
        cu_text = format(cu.normalize(), "f")
        if "." in cu_text:
            cu_text = cu_text.rstrip("0").rstrip(".") or "0"
        return VramExecutionReceipt(
            estimated_vram_mb=self.estimated_vram_mb,
            allocated_tier=self.allocated_tier,
            peak_vram_mb=peak_vram_mb,
            wall_seconds=wall_seconds,
            degradation_reason=self.degradation_reason,
            effective_block_shape=self.effective_block_shape,
            effective_batch_size=self.effective_batch_size,
            compute_units_charged=cu_text,
            transitions=self.transitions,
        )


@dataclass(frozen=True)
class VramExecutionReceipt:
    """Structured execution receipt emitted upon study completion or fallback."""

    estimated_vram_mb: int
    allocated_tier: str
    peak_vram_mb: int
    wall_seconds: int
    degradation_reason: str
    effective_block_shape: tuple[int, int]
    effective_batch_size: int
    compute_units_charged: str
    transitions: tuple[str, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "allocated_tier": self.allocated_tier,
            "compute_units_charged": self.compute_units_charged,
            "degradation_reason": self.degradation_reason,
            "effective_batch_size": self.effective_batch_size,
            "effective_block_shape": list(self.effective_block_shape),
            "estimated_vram_mb": self.estimated_vram_mb,
            "peak_vram_mb": self.peak_vram_mb,
            "transitions": list(self.transitions),
            "wall_seconds": self.wall_seconds,
        }


def _halve_geometry(
    block_shape: tuple[int, int],
    min_block_shape: tuple[int, int],
    batch_size: int,
    *,
    symmetric: bool,
) -> tuple[tuple[int, int], int] | None:
    rows, cols = block_shape
    min_r, min_c = min_block_shape
    if symmetric:
        next_side = max(min_r, rows // 2)
        next_block = (next_side, next_side)
    else:
        next_block = (max(min_r, rows // 2), max(min_c, cols // 2))
    next_batch = max(1, batch_size // 2)
    if next_block == block_shape and next_batch == batch_size:
        return None
    return next_block, next_batch


class VramScheduler:
    """Cost-ordered multi-tier GPU selector and OOM / stockout fallback state machine."""

    def __init__(
        self,
        *,
        allowed_gpu_tiers: Sequence[str] = GPU_TIERS,
        operator_workspace_factor: Decimal | str = "2.5",
        cuda_context_reserve_mb: int = 512,
    ) -> None:
        for t in allowed_gpu_tiers:
            if t not in GPU_TIER_BY_NAME:
                raise ValueError(f"Unknown GPU tier {t!r}")
        self.allowed_gpu_tiers: tuple[str, ...] = tuple(allowed_gpu_tiers)
        self.operator_workspace_factor = _to_exact_decimal(
            operator_workspace_factor, field_name="operator_workspace_factor"
        )
        self.cuda_context_reserve_mb = cuda_context_reserve_mb

    def _estimate_for_request(
        self,
        request: StudyRequestV4,
        *,
        block_shape: tuple[int, int],
        batch_size: int,
        model_params: int,
        optimizer_states: int,
    ) -> VramEstimate:
        est = estimate_peak_vram(
            tensor_shape=request.matrix_mode.tensor_shape,
            block_shape=block_shape,
            compute_dtype=request.matrix_mode.compute_dtype,
            operator_workspace_factor=self.operator_workspace_factor,
            model_params=model_params,
            batch_size=batch_size,
            optimizer_states=optimizer_states,
            cuda_context_reserve_mb=self.cuda_context_reserve_mb,
        )
        # Respect explicit conservative floor declared by the plan when operating at full block shape.
        if (
            block_shape == request.matrix_mode.block_shape
            and batch_size == request.search_space.batch_size
            and request.gpu_policy.estimated_vram_mb > est.estimated_vram_mb
        ):
            return VramEstimate(
                tensor_shape=est.tensor_shape,
                block_shape=est.block_shape,
                compute_dtype=est.compute_dtype,
                batch_size=est.batch_size,
                active_panel_mb=est.active_panel_mb,
                workspace_mb=est.workspace_mb,
                model_state_mb=est.model_state_mb,
                activation_mb=est.activation_mb,
                cuda_context_reserve_mb=est.cuda_context_reserve_mb,
                safety_headroom_mb=est.safety_headroom_mb,
                estimated_vram_mb=request.gpu_policy.estimated_vram_mb,
            )
        return est

    def candidate_tiers_for(
        self,
        request: StudyRequestV4,
        *,
        base_vram_mb: int,
    ) -> tuple[GpuTierSpec, ...]:
        """Return cost-ordered candidate GPU tiers respecting preferences, CU budget, and waste guards."""
        preferred = set(request.gpu_policy.preferred_tiers)
        allowed = set(self.allowed_gpu_tiers)
        max_cu = request.budget.max_cu_decimal
        wall = request.budget.max_wall_seconds

        # 1. Preferred tiers permitted by policy, strictly sorted by CU/hour cost (T4 -> L4 -> A100 -> H100).
        pref_specs = [
            spec
            for spec in GPU_TIER_CATALOG
            if spec.tier in preferred
            and spec.tier in allowed
            and spec.cu_cost_for_seconds(wall) <= max_cu
        ]
        # Prevent small tasks (<= 4 GiB) from wasting A100/H100 whenever a cheaper preferred tier fits!
        if base_vram_mb <= SMALL_TASK_MAX_VRAM_MB and any(
            s.tier not in HIGH_END_TIERS and s.usable_vram_mb >= base_vram_mb
            for s in pref_specs
        ):
            pref_specs = [s for s in pref_specs if s.tier not in HIGH_END_TIERS]

        # 2. Non-preferred allowed tiers (e.g. smaller tier for chunk-downsize fallback, or next tier if not small-task waste).
        extra_specs = [
            spec
            for spec in GPU_TIER_CATALOG
            if spec.tier not in preferred
            and spec.tier in allowed
            and spec.cu_cost_for_seconds(wall) <= max_cu
            and not (
                base_vram_mb <= SMALL_TASK_MAX_VRAM_MB and spec.tier in HIGH_END_TIERS
            )
        ]
        return (*pref_specs, *extra_specs)

    def schedule(
        self,
        request: StudyRequestV4,
        *,
        tier_stock: Mapping[str, bool] | None = None,
        model_params: int = 0,
        optimizer_states: int = 0,
    ) -> TierAllocationPlan:
        """Select optimal tier or execute deterministic stockout / downsize / CPU fallback transitions."""
        stock = (
            {spec.tier: True for spec in GPU_TIER_CATALOG}
            if tier_stock is None
            else dict(tier_stock)
        )
        init_block = request.matrix_mode.block_shape
        init_batch = request.search_space.batch_size

        if request.compute in ("cpu", "data_local"):
            cpu_cu = (
                (CPU_CU_PER_HOUR * Decimal(request.budget.max_wall_seconds))
                / Decimal(3600)
            ).quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP)
            return TierAllocationPlan(
                allocated_tier="CPU",
                estimated_vram_mb=0,
                effective_block_shape=init_block,
                effective_batch_size=init_batch,
                projected_compute_units=str(cpu_cu),
                degradation_reason="none",
                transitions=("selected_cpu_direct",),
            )

        base_est = self._estimate_for_request(
            request,
            block_shape=init_block,
            batch_size=init_batch,
            model_params=model_params,
            optimizer_states=optimizer_states,
        )
        candidates = self.candidate_tiers_for(
            request, base_vram_mb=base_est.estimated_vram_mb
        )
        transitions: list[str] = []
        had_stockout = False

        # Pass 1: Find lowest-cost in-stock candidate tier fitting full geometry without downsizing.
        first_fitting_tier: str | None = None
        for spec in candidates:
            if spec.usable_vram_mb >= base_est.estimated_vram_mb:
                if first_fitting_tier is None:
                    first_fitting_tier = spec.tier
                if stock.get(spec.tier, False):
                    degradation = (
                        "preferred_tier_stockout"
                        if (had_stockout or spec.tier != first_fitting_tier)
                        else "none"
                    )
                    transitions.append(f"allocated:{spec.tier}")
                    return TierAllocationPlan(
                        allocated_tier=spec.tier,
                        estimated_vram_mb=base_est.estimated_vram_mb,
                        effective_block_shape=init_block,
                        effective_batch_size=init_batch,
                        projected_compute_units=str(
                            spec.cu_cost_for_seconds(request.budget.max_wall_seconds)
                        ),
                        degradation_reason=degradation,
                        transitions=tuple(transitions),
                    )
                had_stockout = True
                transitions.append(f"stockout:{spec.tier}")

        # Pass 2: Dynamic block_shape / batch_size halving on smaller in-stock GPU tier when permitted.
        if request.gpu_policy.allow_chunk_downsize:
            symmetric = request.matrix_mode.layout == "symmetric_tiles"
            for spec in candidates:
                if not stock.get(spec.tier, False):
                    continue
                cur_block = init_block
                cur_batch = init_batch
                while True:
                    halved = _halve_geometry(
                        cur_block,
                        request.gpu_policy.min_block_shape,
                        cur_batch,
                        symmetric=symmetric,
                    )
                    if halved is None:
                        break
                    cur_block, cur_batch = halved
                    down_est = estimate_peak_vram(
                        tensor_shape=request.matrix_mode.tensor_shape,
                        block_shape=cur_block,
                        compute_dtype=request.matrix_mode.compute_dtype,
                        operator_workspace_factor=self.operator_workspace_factor,
                        model_params=model_params,
                        batch_size=cur_batch,
                        optimizer_states=optimizer_states,
                        cuda_context_reserve_mb=self.cuda_context_reserve_mb,
                    )
                    if down_est.estimated_vram_mb <= spec.usable_vram_mb:
                        transitions.append(
                            f"downsized:{spec.tier}:block={cur_block}:batch={cur_batch}"
                        )
                        return TierAllocationPlan(
                            allocated_tier=spec.tier,
                            estimated_vram_mb=down_est.estimated_vram_mb,
                            effective_block_shape=cur_block,
                            effective_batch_size=cur_batch,
                            projected_compute_units=str(
                                spec.cu_cost_for_seconds(
                                    request.budget.max_wall_seconds
                                )
                            ),
                            degradation_reason="chunk_downsized_for_vram",
                            transitions=tuple(transitions),
                        )

        # Pass 3: Controlled CPU fallback ONLY if explicitly permitted.
        if request.compute == "prefer_gpu" and request.cpu_fallback is True:
            transitions.append("fallback:CPU")
            cpu_cu = (
                (CPU_CU_PER_HOUR * Decimal(request.budget.max_wall_seconds))
                / Decimal(3600)
            ).quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP)
            return TierAllocationPlan(
                allocated_tier="CPU",
                estimated_vram_mb=base_est.estimated_vram_mb,
                effective_block_shape=init_block,
                effective_batch_size=init_batch,
                projected_compute_units=str(cpu_cu),
                degradation_reason="cpu_fallback",
                transitions=tuple(transitions),
            )

        raise GpuAllocationError(
            f"No eligible GPU tier available for {request.request_id} "
            f"(estimated_vram_mb={base_est.estimated_vram_mb}, compute={request.compute}, "
            f"cpu_fallback={request.cpu_fallback}, transitions={transitions})"
        )

    def handle_runtime_oom(
        self,
        request: StudyRequestV4,
        current_plan: TierAllocationPlan,
        *,
        model_params: int = 0,
        optimizer_states: int = 0,
    ) -> TierAllocationPlan:
        """Handle runtime CUDA OOM by halving chunk/batch size or falling back to CPU when allowed."""
        if current_plan.allocated_tier == "CPU":
            raise GpuAllocationError("Runtime OOM reported on CPU fallback; aborting")

        transitions = list(current_plan.transitions)
        transitions.append(
            f"oom:{current_plan.allocated_tier}:block={current_plan.effective_block_shape}:batch={current_plan.effective_batch_size}"
        )

        if request.gpu_policy.allow_chunk_downsize:
            symmetric = request.matrix_mode.layout == "symmetric_tiles"
            halved = _halve_geometry(
                current_plan.effective_block_shape,
                request.gpu_policy.min_block_shape,
                current_plan.effective_batch_size,
                symmetric=symmetric,
            )
            if halved is not None:
                next_block, next_batch = halved
                down_est = estimate_peak_vram(
                    tensor_shape=request.matrix_mode.tensor_shape,
                    block_shape=next_block,
                    compute_dtype=request.matrix_mode.compute_dtype,
                    operator_workspace_factor=self.operator_workspace_factor,
                    model_params=model_params,
                    batch_size=next_batch,
                    optimizer_states=optimizer_states,
                    cuda_context_reserve_mb=self.cuda_context_reserve_mb,
                )
                spec = GPU_TIER_BY_NAME[current_plan.allocated_tier]
                transitions.append(
                    f"oom_downsized:{spec.tier}:block={next_block}:batch={next_batch}"
                )
                return TierAllocationPlan(
                    allocated_tier=spec.tier,
                    estimated_vram_mb=down_est.estimated_vram_mb,
                    effective_block_shape=next_block,
                    effective_batch_size=next_batch,
                    projected_compute_units=current_plan.projected_compute_units,
                    degradation_reason="oom_chunk_downsized",
                    transitions=tuple(transitions),
                )

        if request.compute == "prefer_gpu" and request.cpu_fallback is True:
            transitions.append("oom_fallback:CPU")
            cpu_cu = (
                (CPU_CU_PER_HOUR * Decimal(request.budget.max_wall_seconds))
                / Decimal(3600)
            ).quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP)
            return TierAllocationPlan(
                allocated_tier="CPU",
                estimated_vram_mb=current_plan.estimated_vram_mb,
                effective_block_shape=current_plan.effective_block_shape,
                effective_batch_size=current_plan.effective_batch_size,
                projected_compute_units=str(cpu_cu),
                degradation_reason="oom_cpu_fallback",
                transitions=tuple(transitions),
            )

        raise GpuAllocationError(
            f"Unrecoverable OOM for {request.request_id} at min_block_shape={request.gpu_policy.min_block_shape} "
            f"with cpu_fallback={request.cpu_fallback}"
        )
