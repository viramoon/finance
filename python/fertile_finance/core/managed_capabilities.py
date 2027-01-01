"""One table of controller-approved managed programs and one admission check.

The SDK preflight, the production dispatcher and the remote runner all read
this module, so a plan refused in one place is refused for the same reason in
the others. Admission never charges, writes a result or widens a permission.
"""

from dataclasses import dataclass
from decimal import Decimal

from .study_v4 import COMPUTE_MODES, TASK_TYPES

HOSTED = "hosted_colab"


@dataclass(frozen=True)
class Capability:
    """What one approved program may compute. Fields are review facts, not code."""

    program: str
    purpose: str
    tasks: tuple[str, ...]
    input_kinds: tuple[str, ...]
    compute: tuple[str, ...]
    arithmetic: str
    reference: str
    max_shards: int


PROGRAMS: dict[str, Capability] = {
    c.program: c
    for c in (
        Capability(
            program="approved-column.v1",
            purpose="column_sum",
            tasks=TASK_TYPES,
            input_kinds=("dataset_bars", "dataset_options", "factor_panel"),
            compute=("cpu", "prefer_gpu", "gpu_only"),
            arithmetic="int64 fixed point 1e-6",
            reference="controller recomputes the full sum",
            max_shards=32,
        ),
        Capability(
            program="approved-neural.v1",
            purpose="neural_training",
            tasks=("deep_learning_factor",),
            input_kinds=("dataset_bars",),
            compute=("cpu", "prefer_gpu", "gpu_only"),
            arithmetic="float32 training, Decimal evaluation",
            reference="seeded CPU replay within declared tolerance",
            max_shards=8,
        ),
        Capability(
            program="approved-matrix.v1",
            purpose="matrix_compute",
            tasks=(
                "factor_mining",
                "factor_correlation",
                "factor_combination_search",
            ),
            input_kinds=("dataset_bars", "factor_panel"),
            compute=("cpu", "prefer_gpu", "gpu_only"),
            arithmetic="int64 fixed point, Decimal correlation on controller",
            reference="controller recomputes a deterministic sample exactly",
            max_shards=8,
        ),
    )
}

# Families that need a reviewed program before any managed session may start.
GAPS: tuple[str, ...] = (
    "bounded_tensor_expression",
    "gbdt",
    "cross_asset_attention",
    "ranking_loss",
    "volatility_surface",
    "state_space_model",
)


@dataclass(frozen=True)
class Declaration:
    """The parts of a reviewed plan and its approval that admission inspects."""

    program: str
    task_type: str
    venue: str
    compute: str
    input_kinds: tuple[str, ...]
    shards: int
    worker_sha256: str
    approved_worker_sha256: str


@dataclass(frozen=True)
class Authority:
    """Grant state at admission time. `gpu_available=None` means not yet probed."""

    granted: bool
    revoked: bool
    expires_at: int
    budget_cu: Decimal
    estimate_cu: Decimal
    gpu_available: bool | None = None


def admit(
    declaration: Declaration,
    *,
    authority: Authority | None = None,
    now: int | None = None,
) -> tuple[str, ...]:
    """Return every refusal reason in a fixed order. An empty tuple admits.

    `authority=None` checks only the reviewed declaration, as the SDK does before
    a grant exists. A `gpu_only` plan without a GPU is refused: there is no CPU
    fallback for it.
    """
    reasons: list[str] = []
    cap = PROGRAMS.get(declaration.program)
    if declaration.task_type not in TASK_TYPES:
        reasons.append("unknown_task")
    if cap is None:
        reasons.append("program_not_approved")
    elif declaration.task_type not in cap.tasks:
        reasons.append("task_not_covered")
    if declaration.worker_sha256 != declaration.approved_worker_sha256:
        reasons.append("worker_digest_mismatch")
    if declaration.venue != HOSTED:
        reasons.append("venue_not_hosted")
    if declaration.compute not in COMPUTE_MODES or (
        cap is not None and declaration.compute not in cap.compute
    ):
        reasons.append("compute_mode_unsupported")
    if not declaration.input_kinds or (
        cap is not None
        and any(kind not in cap.input_kinds for kind in declaration.input_kinds)
    ):
        reasons.append("input_kind_unsupported")
    if declaration.shards < 1 or (
        cap is not None and declaration.shards > cap.max_shards
    ):
        reasons.append("over_request")
    if authority is not None:
        if not authority.granted:
            reasons.append("grant_missing")
        if authority.revoked:
            reasons.append("grant_revoked")
        if now is None or now >= authority.expires_at:
            reasons.append("grant_expired")
        if authority.estimate_cu > authority.budget_cu:
            reasons.append("budget_exceeded")
        if declaration.compute == "gpu_only" and authority.gpu_available is False:
            reasons.append("gpu_required_unavailable")
    return tuple(reasons)
