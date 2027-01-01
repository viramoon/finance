"""Multi-session parallel Colab GPU dispatcher over short Drive leases.

Coordinates on-demand ephemeral Colab GPU sessions and 24h local research nodes
over shared `research-in` / `research-out` transports without double-billing,
Holdout leakage, or production credential exposure:

1. Role Isolation & Production Health Guard: asserts zero access to IBKR/ThetaData
   secrets, trading databases/WAL, or order gateways; checks a pluggable
   `ProductionHealthSignal` to pause new Colab allocations during market ingest
   backlogs or trading alerts without interrupting active teardown/reaping.
2. Policy Auto-Grant & License Routing: evaluates `research.v4` plans via
   `PolicyGrantLedger` (preserving manual `study-grant.v2` fallback) and verifies
   `hosted_colab == True` AND `cross_device == True` on every referenced `Envelope`.
   Plans referencing `hosted_colab == False` assets are blocked from Colab and
   routed as `"route_to_local_node_only"` for online 24h research nodes.
3. Read-Verify-Write Short Lease BEFORE `colab new`: splits `research.v4` plans
   into deterministic parallel shards (`1..max_parallel_shards`), reads active
   remote leases, writes & read-back-verifies short claim leases, and applies a
   deterministic tie-break favoring online 24h research nodes before calling
   `colab new` (zero double-billing), while seamlessly taking over expired leases
   when a 24h node drops offline and idempotently deduplicating extreme race outputs.
4. Multi-Session Quota Ledger, VRAM Fallback & Preemption Resume: bounds concurrent
   sessions via WAL-mode `colab_sessions.sqlite`, handles GPU tier stockout / runtime
   OOM chunk downsizing / controlled `cpu_fallback` via `VramScheduler`, pulls only
   scoped `dev` partitions directly from Drive (`pull_research_partitions`), and
   resumes uncommitted shards from persisted checkpoints upon preemption.
"""

from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor, as_completed
from contextlib import closing
from dataclasses import asdict, dataclass
from decimal import Decimal, ROUND_HALF_EVEN
import os
from pathlib import Path
import re
import secrets
import sqlite3
import threading
import time
from typing import Any, Protocol, runtime_checkable

from ...core.object_ref import (
    storage_object_id,
    Envelope,
    ObjectRef,
    VersionConflictError,
    check_prefixed_sha256,
    format_sha256_digest,
)
from ...core.research_dataset import (
    DATASET_KINDS,
    DatasetLicenseError,
    HoldoutContaminationError,
    PitLookaheadError,
    PrecisionViolationError,
)
from ...core.research_plan import check_digest, check_int, digest, encode
from ...core.study_v4 import (
    GPU_TIERS,
    MissingStudyInputError,
    StudyRequestV4,
    StudyV4Error,
    check_decimal_str,
    decode_strict_json,
    parse_utc_nanos_str,
)
from ...data_layer.research_drive_snapshot import (
    SNAPSHOT_ALLOWED_KINDS,
    CredentialBoundaryViolationError,
    PublishedSnapshotManifest,
    RemoteSnapshotIntegrityError,
    ResearchSnapshotTransport,
    ScopedPullResult,
    SnapshotObjectNotFoundError,
    ensure_sanitized_publisher_config,
)
from .dispatch_views import DispatchProjection
from .execution_trace import SessionTrace
from . import matrix_compute as matrix
from . import neural_shard as neural
from .storage import Local
from .shard_compute import ColumnProgram, Computation, SCALE, bind, remote
from .colab_bootstrap import (
    HostProbeReport,
    LockedWheelManifest,
    PipInstallerFn,
    ScopedDevPullContext,
    SmokeRunnerFn,
    run_two_stage_bootstrap,
    run_session_bootstrap,
)
from .colab_reaper import (
    ColabCliTransport,
    ColabPreemptedError,
    ColabRuntimeOomError,
    ColabSessionLedger,
    ColabTierStockoutError,
    OrphanSessionReaper,
    teardown_colab_session,
)
from .policy_grant import (
    MANUAL_GRANT_SCHEMA,
    PolicyGrantError,
    PolicyGrantLedger,
    PolicyGrantV1,
    ensure_no_self_authorization,
    verify_manual_study_grant_v2,
)
from .vram_scheduler import (
    GPU_TIER_CATALOG,
    GpuAllocationError,
    TierAllocationPlan,
    VramScheduler,
)

SHARD_LEASE_SCHEMA = "research-shard-lease.v1"
SHARD_CHECKPOINT_SCHEMA = "research-shard-checkpoint.v1"
SHARD_RECEIPT_SCHEMA = "research-shard-receipt.v1"
ROUTE_RECORD_SCHEMA = "research-v4-route.v1"

CLAIMANT_KINDS: tuple[str, ...] = (
    "research_node_24h",
    "colab_dispatcher",
)

_FORBIDDEN_ROLE_ENV_SUBSTRINGS: tuple[str, ...] = (
    "ib_allowed_account",
    "ib_account",
    "ib_password",
    "ibkr_secret",
    "thetadata",
    "catalog_key",
    "history_drive",
    "history_backup",
    "crypt_password",
    "order_gateway",
    "live_execution",
    "trading_db",
    "trading_wal",
)

_CLAIMANT_ID_RE = re.compile(r"[a-z0-9][a-z0-9_-]{2,63}")
_SHARD_ID_RE = re.compile(r"shard-[0-9]{2,4}")


class ColabDispatcherError(RuntimeError):
    """Base failure in multi-session Colab GPU dispatching or lease arbitration."""


class ShardDivergenceConflictError(ColabDispatcherError):
    """Duplicate shard receipts diverged beyond declared Decimal verification tolerance."""


def _format_dec(val: Decimal, *, places: str = "0.000001") -> str:
    if isinstance(val, float) or type(val) is bool:
        raise PrecisionViolationError("Expected exact Decimal, never float/bool")
    q = val.quantize(Decimal(places), rounding=ROUND_HALF_EVEN)
    if q == Decimal("0"):
        return "0"
    text = format(q, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".") or "0"
    return text


def assert_dispatcher_role_isolation(
    dispatcher_config: Mapping[str, Any] | None = None,
    *,
    injected_env: Mapping[str, str] | None = None,
) -> None:
    """Verify the dispatcher operates with zero IBKR/ThetaData secrets, trading WALs, or gateways."""
    ensure_sanitized_publisher_config(dispatcher_config)
    if dispatcher_config is not None:
        for k, v in dispatcher_config.items():
            combined = f"{k}={v}".lower()
            for token in _FORBIDDEN_ROLE_ENV_SUBSTRINGS:
                if token in combined:
                    raise CredentialBoundaryViolationError(
                        f"Colab dispatcher role isolation violated by config entry matching {token!r}"
                    )
    if injected_env is not None:
        for k, v in injected_env.items():
            key_low = str(k).lower()
            val_low = str(v).lower()
            for token in _FORBIDDEN_ROLE_ENV_SUBSTRINGS:
                if token in key_low or token in val_low:
                    raise CredentialBoundaryViolationError(
                        f"Colab dispatcher role isolation violated by env var {k!r} ({token!r})"
                    )


@dataclass(frozen=True)
class ProductionHealthSnapshot:
    """Point-in-time production health & ingest backlog signal."""

    healthy: bool
    ingest_backlog_tripped: bool = False
    trading_health_alert: bool = False
    reason: str = "ok"
    observed_at: int = 0

    @property
    def should_pause_new_allocations(self) -> bool:
        return (
            not self.healthy or self.ingest_backlog_tripped or self.trading_health_alert
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "healthy": self.healthy,
            "ingest_backlog_tripped": self.ingest_backlog_tripped,
            "observed_at": self.observed_at,
            "reason": self.reason,
            "should_pause_new_allocations": self.should_pause_new_allocations,
            "trading_health_alert": self.trading_health_alert,
        }


@runtime_checkable
class ProductionHealthSignal(Protocol):
    """Pluggable read-only production health guard (never touches trading DBs directly)."""

    def check_health(self, *, now_ts: int) -> ProductionHealthSnapshot: ...


class StaticProductionHealthSignal:
    """Controllable in-memory `ProductionHealthSignal` for deterministic tests and overrides."""

    def __init__(
        self,
        *,
        healthy: bool = True,
        ingest_backlog_tripped: bool = False,
        trading_health_alert: bool = False,
        reason: str = "ok",
    ) -> None:
        self._healthy = healthy
        self._ingest_backlog_tripped = ingest_backlog_tripped
        self._trading_health_alert = trading_health_alert
        self._reason = reason

    def set_state(
        self,
        *,
        healthy: bool,
        ingest_backlog_tripped: bool = False,
        trading_health_alert: bool = False,
        reason: str = "ok",
    ) -> None:
        self._healthy = healthy
        self._ingest_backlog_tripped = ingest_backlog_tripped
        self._trading_health_alert = trading_health_alert
        self._reason = reason

    def check_health(self, *, now_ts: int) -> ProductionHealthSnapshot:
        return ProductionHealthSnapshot(
            healthy=self._healthy,
            ingest_backlog_tripped=self._ingest_backlog_tripped,
            trading_health_alert=self._trading_health_alert,
            reason=self._reason,
            observed_at=now_ts,
        )


class JsonFileProductionHealthSignal:
    """Read-only JSON status file consumer pausing new Colab sessions on stale or tripped health."""

    def __init__(
        self,
        status_file: Path,
        *,
        max_staleness_seconds: int = 300,
        max_ingest_backlog_count: int = 50,
    ) -> None:
        self._status_file = status_file
        self._max_staleness_seconds = max_staleness_seconds
        self._max_ingest_backlog_count = max_ingest_backlog_count

    def check_health(self, *, now_ts: int) -> ProductionHealthSnapshot:
        if not self._status_file.is_file():
            return ProductionHealthSnapshot(
                healthy=False,
                ingest_backlog_tripped=False,
                trading_health_alert=True,
                reason="missing_production_health_file",
                observed_at=now_ts,
            )
        try:
            raw = decode_strict_json(self._status_file.read_bytes(), max_bytes=65_536)
        except Exception:
            return ProductionHealthSnapshot(
                healthy=False,
                ingest_backlog_tripped=False,
                trading_health_alert=True,
                reason="corrupt_production_health_file",
                observed_at=now_ts,
            )
        obs = int(raw.get("observed_at", 0))
        if obs <= 0 or now_ts - obs > self._max_staleness_seconds:
            return ProductionHealthSnapshot(
                healthy=False,
                ingest_backlog_tripped=False,
                trading_health_alert=True,
                reason="stale_production_health_signal",
                observed_at=obs,
            )
        backlog_count = int(raw.get("ingest_backlog_count", 0))
        backlog_tripped = (
            bool(raw.get("ingest_backlog_tripped", False))
            or backlog_count > self._max_ingest_backlog_count
        )
        trading_alert = bool(raw.get("trading_health_alert", False))
        healthy = (
            bool(raw.get("healthy", True)) and not backlog_tripped and not trading_alert
        )
        reason = str(
            raw.get(
                "reason",
                "ingest_backlog_high"
                if backlog_tripped
                else ("trading_alert" if trading_alert else "ok"),
            )
        )
        return ProductionHealthSnapshot(
            healthy=healthy,
            ingest_backlog_tripped=backlog_tripped,
            trading_health_alert=trading_alert,
            reason=reason,
            observed_at=obs,
        )


@dataclass(frozen=True)
class MatrixShardSpec:
    """Deterministic parallel execution shard of a `StudyRequestV4` matrix/trial plan."""

    plan_digest: str
    shard_id: str
    shard_index: int
    total_shards: int
    experiment_id: str
    task_type: str
    trial_indices: tuple[int, ...]
    block_coords: tuple[tuple[int, int], ...]
    total_steps: int
    required_refs: tuple[ObjectRef, ...]

    def to_dict(self) -> dict[str, Any]:
        return {
            "block_coords": [[r, c] for r, c in self.block_coords],
            "experiment_id": self.experiment_id,
            "plan_digest": self.plan_digest,
            "required_refs": [r.to_dict() for r in self.required_refs],
            "shard_id": self.shard_id,
            "shard_index": self.shard_index,
            "task_type": self.task_type,
            "total_shards": self.total_shards,
            "total_steps": self.total_steps,
            "trial_indices": list(self.trial_indices),
        }


def split_v4_plan_into_shards(
    request: StudyRequestV4,
    *,
    max_shards_override: int | None = None,
) -> tuple[MatrixShardSpec, ...]:
    """Deterministically split a `research.v4` plan into `1..max_parallel_shards` disjoint shards."""
    t_dim, n_dim, f_dim = request.matrix_mode.tensor_shape
    b_rows, b_cols = request.matrix_mode.block_shape

    tiles: list[tuple[int, int]] = []
    if request.matrix_mode.layout == "symmetric_tiles":
        num_blocks = max(1, (f_dim + b_rows - 1) // b_rows)
        for i in range(num_blocks):
            for j in range(i, num_blocks):
                tiles.append((i, j))
    else:
        row_blocks = max(1, (t_dim + b_rows - 1) // b_rows)
        col_dim = n_dim if request.matrix_mode.layout != "asset_major" else f_dim
        col_blocks = max(1, (col_dim + b_cols - 1) // b_cols)
        for r_idx in range(row_blocks):
            for c_idx in range(col_blocks):
                tiles.append((r_idx, c_idx))

    all_trials = list(range(request.search_space.trials))
    requested_max = request.matrix_mode.max_parallel_shards
    if max_shards_override is not None:
        check_int(max_shards_override, low=1, high=32)
        requested_max = min(requested_max, max_shards_override)

    # Partition primarily by trials when multiple trials exist, else by matrix tiles.
    work_cardinality = max(len(all_trials), len(tiles), 1)
    shard_count = max(1, min(requested_max, work_cardinality))

    pullable_refs = tuple(
        ref
        for ref in (
            *request.dataset_refs,
            *request.factor_refs,
            *request.corr_matrix_refs,
        )
        if ref.kind in SNAPSHOT_ALLOWED_KINDS
    )

    shards: list[MatrixShardSpec] = []
    for idx in range(shard_count):
        shard_id = f"shard-{idx:02d}"
        if len(all_trials) >= shard_count:
            shard_trials = tuple(all_trials[idx::shard_count])
            shard_tiles = tuple(tiles)
        else:
            shard_trials = tuple(all_trials)
            shard_tiles = tuple(tiles[idx::shard_count]) or (tiles[0],)

        total_steps = max(2, len(shard_trials) + min(4, len(shard_tiles)))
        exp_id = digest(
            encode(
                [
                    "v4-shard-experiment.v1",
                    request.key,
                    shard_id,
                    request.task_type,
                    list(shard_trials),
                    [[r, c] for r, c in shard_tiles],
                    request.matrix_mode.compute_dtype,
                ]
            )
        )
        shards.append(
            MatrixShardSpec(
                plan_digest=request.key,
                shard_id=shard_id,
                shard_index=idx,
                total_shards=shard_count,
                experiment_id=exp_id,
                task_type=request.task_type,
                trial_indices=shard_trials,
                block_coords=shard_tiles,
                total_steps=total_steps,
                required_refs=pullable_refs,
            )
        )
    return tuple(shards)


@dataclass(frozen=True)
class ShardLeaseRecord:
    """Short-lived shard claim record on `research-out` arbitrating 24h nodes vs Colab."""

    schema: str
    plan_digest: str
    experiment_id: str
    shard_id: str
    claimant_kind: str
    claimant_id: str
    lease_id: str
    claimed_at: int
    expires_at: int
    failover_from: str | None = None

    def __post_init__(self) -> None:
        if self.schema != SHARD_LEASE_SCHEMA:
            raise ColabDispatcherError(f"Expected lease schema {SHARD_LEASE_SCHEMA!r}")
        check_digest(self.plan_digest)
        check_digest(self.experiment_id)
        if not _SHARD_ID_RE.fullmatch(self.shard_id):
            raise ColabDispatcherError(f"Invalid shard_id {self.shard_id!r}")
        if self.claimant_kind not in CLAIMANT_KINDS:
            raise ColabDispatcherError(f"Invalid claimant_kind {self.claimant_kind!r}")
        if not _CLAIMANT_ID_RE.fullmatch(self.claimant_id):
            raise ColabDispatcherError(f"Invalid claimant_id {self.claimant_id!r}")
        if not re.fullmatch(r"[0-9a-f]{16,64}", self.lease_id):
            raise ColabDispatcherError(f"Invalid lease_id {self.lease_id!r}")
        check_int(self.claimed_at, low=1, high=2**40)
        check_int(self.expires_at, low=self.claimed_at + 1, high=2**40)

    def tie_break_key(self) -> tuple[int, int, str, str]:
        """Deterministic arbitration order: online 24h research node ALWAYS beats paid Colab!"""
        kind_rank = 0 if self.claimant_kind == "research_node_24h" else 1
        return (kind_rank, self.claimed_at, self.claimant_id, self.lease_id)

    def storage_relpath(self) -> str:
        return (
            f"leases/{self.plan_digest}/{self.shard_id}/"
            f"claim-{self.claimant_kind}-{self.claimant_id}-{self.lease_id}.json"
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "claimant_id": self.claimant_id,
            "claimant_kind": self.claimant_kind,
            "claimed_at": self.claimed_at,
            "experiment_id": self.experiment_id,
            "expires_at": self.expires_at,
            "failover_from": self.failover_from,
            "lease_id": self.lease_id,
            "plan_digest": self.plan_digest,
            "schema": self.schema,
            "shard_id": self.shard_id,
        }

    def to_bytes(self) -> bytes:
        return encode(self.to_dict())

    @classmethod
    def from_bytes(cls, raw: bytes) -> "ShardLeaseRecord":
        m = decode_strict_json(raw, max_bytes=16_384)
        return cls(
            schema=str(m["schema"]),
            plan_digest=str(m["plan_digest"]),
            experiment_id=str(m["experiment_id"]),
            shard_id=str(m["shard_id"]),
            claimant_kind=str(m["claimant_kind"]),
            claimant_id=str(m["claimant_id"]),
            lease_id=str(m["lease_id"]),
            claimed_at=int(m["claimed_at"]),
            expires_at=int(m["expires_at"]),
            failover_from=(
                None if m.get("failover_from") is None else str(m["failover_from"])
            ),
        )


@dataclass(frozen=True)
class LeaseArbitrationOutcome:
    """Result of Read-Verify-Write short lease arbitration BEFORE calling `colab new`."""

    acquired: bool
    status: str
    winning_lease: ShardLeaseRecord | None
    monitor_expires_at: int | None = None
    failover_from_claimant: str | None = None


@dataclass(frozen=True)
class ShardCheckpointRecord:
    """Persisted shard/epoch checkpoint allowing preemption resume without recomputing steps."""

    schema: str
    plan_digest: str
    experiment_id: str
    shard_id: str
    completed_steps: int
    total_steps: int
    partial_metric_sum: str
    partial_observation_count: int
    saved_at: int
    state_digest: str

    def __post_init__(self) -> None:
        if self.schema != SHARD_CHECKPOINT_SCHEMA:
            raise ColabDispatcherError(f"Expected {SHARD_CHECKPOINT_SCHEMA!r}")
        check_digest(self.plan_digest)
        check_digest(self.experiment_id)
        check_int(self.completed_steps, low=1, high=self.total_steps)
        check_decimal_str(
            self.partial_metric_sum, field_name="partial_metric_sum", signed=True
        )
        check_int(self.partial_observation_count, low=0, high=10**9)
        check_prefixed_sha256(self.state_digest, field_name="state_digest")

    def storage_relpath(self) -> str:
        return (
            f"checkpoints/{self.plan_digest}/{self.shard_id}/"
            f"ckpt-{self.completed_steps:04d}.json"
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "completed_steps": self.completed_steps,
            "experiment_id": self.experiment_id,
            "partial_metric_sum": self.partial_metric_sum,
            "partial_observation_count": self.partial_observation_count,
            "plan_digest": self.plan_digest,
            "saved_at": self.saved_at,
            "schema": self.schema,
            "shard_id": self.shard_id,
            "state_digest": self.state_digest,
            "total_steps": self.total_steps,
        }

    def to_bytes(self) -> bytes:
        return encode(self.to_dict())

    @classmethod
    def from_bytes(cls, raw: bytes) -> "ShardCheckpointRecord":
        m = decode_strict_json(raw, max_bytes=32_768)
        rec = cls(
            schema=str(m["schema"]),
            plan_digest=str(m["plan_digest"]),
            experiment_id=str(m["experiment_id"]),
            shard_id=str(m["shard_id"]),
            completed_steps=int(m["completed_steps"]),
            total_steps=int(m["total_steps"]),
            partial_metric_sum=str(m["partial_metric_sum"]),
            partial_observation_count=int(m["partial_observation_count"]),
            saved_at=int(m["saved_at"]),
            state_digest=str(m["state_digest"]),
        )
        expected_digest = format_sha256_digest(
            encode(
                [
                    rec.plan_digest,
                    rec.experiment_id,
                    rec.shard_id,
                    rec.completed_steps,
                    rec.partial_metric_sum,
                    rec.partial_observation_count,
                ]
            )
        )
        if rec.state_digest != expected_digest:
            raise RemoteSnapshotIntegrityError(
                f"Corrupt shard checkpoint state_digest for {rec.shard_id}"
            )
        return rec


@dataclass(frozen=True)
class ShardExecutionReceipt:
    """Verified per-shard completion receipt persisted on `research-out`."""

    schema: str
    plan_digest: str
    experiment_id: str
    shard_id: str
    shard_index: int
    total_shards: int
    claimant_kind: str
    claimant_id: str
    session_name: str
    resumed_from_step: int
    completed_steps: int
    pulled_partition_ids: tuple[str, ...]
    bytes_pulled: int
    primary_metric_value: str | None
    rank_ic: str | None
    net_return: str | None
    turnover: str | None
    max_abs_error: str
    max_rel_error: str
    output_digest: str
    vram_receipt: dict[str, Any]
    bootstrap_receipt: dict[str, Any] | None
    pull_context_audit: dict[str, Any] | None
    completed_at: int
    computation: Computation | neural.Training | matrix.MatrixComputation | None = None
    purpose: str = "legacy"

    def __post_init__(self) -> None:
        if self.schema != SHARD_RECEIPT_SCHEMA:
            raise ColabDispatcherError(f"Expected {SHARD_RECEIPT_SCHEMA!r}")
        check_digest(self.plan_digest)
        check_digest(self.experiment_id)
        if self.claimant_kind not in CLAIMANT_KINDS:
            raise ColabDispatcherError(f"Invalid claimant_kind {self.claimant_kind!r}")
        if self.purpose == "legacy":
            check_decimal_str(
                self.primary_metric_value,
                field_name="primary_metric_value",
                signed=True,
            )
            if self.rank_ic is not None:
                check_decimal_str(self.rank_ic, field_name="rank_ic", signed=True)
            check_decimal_str(self.net_return, field_name="net_return", signed=True)
            check_decimal_str(self.turnover, field_name="turnover", signed=False)
        elif self.purpose not in (
            "validation",
            "column_sum",
            neural.PURPOSE,
            matrix.PURPOSE,
        ) or any(
            x is not None
            for x in (
                self.primary_metric_value,
                self.rank_ic,
                self.net_return,
                self.turnover,
            )
        ):
            raise ColabDispatcherError(
                "computation and validation receipts cannot carry strategy scores"
            )
        if (
            (self.purpose == "column_sum") != isinstance(self.computation, Computation)
            or (self.purpose == neural.PURPOSE)
            != isinstance(self.computation, neural.Training)
            or (self.purpose == matrix.PURPOSE)
            != isinstance(self.computation, matrix.MatrixComputation)
        ):
            raise ColabDispatcherError("missing or unexpected computation")
        if self.computation and (
            self.computation.attempt
            != digest(encode([self.plan_digest, self.shard_id, self.session_name]))
            or self.computation.experiment != self.experiment_id
            or self.output_digest != "sha256:" + self.computation.output_sha256
            or (self.computation.engine == "remote_gpu")
            != (self.vram_receipt["allocated_tier"] != "CPU")
            or (
                self.computation.engine == "local_cpu"
                and (
                    self.purpose != neural.PURPOSE
                    or self.vram_receipt.get("simulated") is not True
                )
            )
        ):
            raise ColabDispatcherError("wrong computation binding")
        check_decimal_str(self.max_abs_error, field_name="max_abs_error", signed=False)
        check_decimal_str(self.max_rel_error, field_name="max_rel_error", signed=False)
        check_prefixed_sha256(self.output_digest, field_name="output_digest")

    def tie_break_key(self) -> tuple[int, int, str]:
        kind_rank = 0 if self.claimant_kind == "research_node_24h" else 1
        return (kind_rank, self.completed_at, self.receipt_digest)

    @property
    def receipt_digest(self) -> str:
        return digest(self.to_bytes())

    def storage_relpath(self) -> str:
        short_out = self.output_digest.removeprefix("sha256:")[:16]
        return (
            f"shards/{self.plan_digest}/{self.shard_id}/"
            f"receipt-{self.claimant_kind}-{self.claimant_id}-{short_out}.json"
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "purpose": self.purpose,
            "computation": asdict(self.computation) if self.computation else None,
            "bootstrap_receipt": self.bootstrap_receipt,
            "bytes_pulled": self.bytes_pulled,
            "claimant_id": self.claimant_id,
            "claimant_kind": self.claimant_kind,
            "completed_at": self.completed_at,
            "completed_steps": self.completed_steps,
            "experiment_id": self.experiment_id,
            "max_abs_error": self.max_abs_error,
            "max_rel_error": self.max_rel_error,
            "net_return": self.net_return,
            "output_digest": self.output_digest,
            "plan_digest": self.plan_digest,
            "primary_metric_value": self.primary_metric_value,
            "pull_context_audit": self.pull_context_audit,
            "pulled_partition_ids": list(self.pulled_partition_ids),
            "rank_ic": self.rank_ic,
            "resumed_from_step": self.resumed_from_step,
            "schema": self.schema,
            "session_name": self.session_name,
            "shard_id": self.shard_id,
            "shard_index": self.shard_index,
            "total_shards": self.total_shards,
            "turnover": self.turnover,
            "vram_receipt": self.vram_receipt,
        }

    def to_bytes(self) -> bytes:
        return encode(self.to_dict())

    @classmethod
    def from_bytes(cls, raw: bytes) -> "ShardExecutionReceipt":
        m = decode_strict_json(raw, max_bytes=65_536)
        return cls(
            schema=str(m["schema"]),
            plan_digest=str(m["plan_digest"]),
            experiment_id=str(m["experiment_id"]),
            shard_id=str(m["shard_id"]),
            shard_index=int(m["shard_index"]),
            total_shards=int(m["total_shards"]),
            claimant_kind=str(m["claimant_kind"]),
            claimant_id=str(m["claimant_id"]),
            session_name=str(m["session_name"]),
            resumed_from_step=int(m["resumed_from_step"]),
            completed_steps=int(m["completed_steps"]),
            pulled_partition_ids=tuple(str(x) for x in m["pulled_partition_ids"]),
            bytes_pulled=int(m["bytes_pulled"]),
            primary_metric_value=None
            if m["primary_metric_value"] is None
            else str(m["primary_metric_value"]),
            rank_ic=None if m["rank_ic"] is None else str(m["rank_ic"]),
            net_return=None if m["net_return"] is None else str(m["net_return"]),
            turnover=None if m["turnover"] is None else str(m["turnover"]),
            max_abs_error=str(m["max_abs_error"]),
            max_rel_error=str(m["max_rel_error"]),
            output_digest=str(m["output_digest"]),
            vram_receipt=dict(m["vram_receipt"]),
            bootstrap_receipt=(
                None
                if m.get("bootstrap_receipt") is None
                else dict(m["bootstrap_receipt"])
            ),
            pull_context_audit=(
                None
                if m.get("pull_context_audit") is None
                else dict(m["pull_context_audit"])
            ),
            completed_at=int(m["completed_at"]),
            purpose=m.get("purpose", "legacy"),
            computation=(
                neural.Training
                if m.get("purpose") == neural.PURPOSE
                else matrix.MatrixComputation
                if m.get("purpose") == matrix.PURPOSE
                else Computation
            )(**m["computation"])
            if m.get("computation") is not None
            else None,
        )


def _put_and_verify_readback(
    transport: ResearchSnapshotTransport,
    relpath: str,
    payload: bytes,
    *,
    immutable: bool = True,
) -> None:
    """Write an exchange artifact and perform immediate SHA-256 + byte read-back verification."""
    expected_sha = format_sha256_digest(payload)
    transport.put_bytes(relpath, payload, immutable=immutable)
    remote_sha, remote_size = transport.stat_sha256_and_size(relpath)
    readback = transport.get_bytes(relpath, max_bytes=len(payload) + 1)
    if remote_size != len(payload) or remote_sha != expected_sha or readback != payload:
        raise RemoteSnapshotIntegrityError(
            f"Read-back verification failed for {relpath!r}"
        )


class ShardLeaseArbitrator:
    """Unified Drive short-lease arbitrator shared between 24h research nodes and Colab dispatcher."""

    def __init__(
        self, research_out: ResearchSnapshotTransport, *, scope: str = ""
    ) -> None:
        self.research_out = research_out
        self.scope = scope
        self._lease_scope = (
            scope if scope.startswith(("validation/", "simulation/")) else ""
        )
        self._local_lock = threading.RLock()

    def list_committed_shard_receipts(
        self, plan_digest: str, shard_id: str | None = None
    ) -> tuple[ShardExecutionReceipt, ...]:
        prefix = (
            f"shards/{plan_digest}/{shard_id}"
            if shard_id is not None
            else f"shards/{plan_digest}"
        )
        files = self.research_out.list_files(self.scope + prefix)
        out: list[ShardExecutionReceipt] = []
        for rel in sorted(files):
            if not rel.endswith(".json"):
                continue
            raw = self.research_out.get_bytes(rel, max_bytes=65_536)
            rec = ShardExecutionReceipt.from_bytes(raw)
            if rec.plan_digest != plan_digest or (
                shard_id is not None and rec.shard_id != shard_id
            ):
                raise RemoteSnapshotIntegrityError("Shard receipt identity mismatch")
            if self.scope and (
                rec.vram_receipt.get("simulated")
                is not self.scope.startswith("simulation/")
                or rec.purpose
                != (
                    "validation"
                    if self.scope.endswith("validation/v1/")
                    else neural.PURPOSE
                    if isinstance(rec.computation, neural.Training)
                    else matrix.PURPOSE
                    if isinstance(rec.computation, matrix.MatrixComputation)
                    else "column_sum"
                )
                or rel != self.scope + rec.storage_relpath()
                or raw != rec.to_bytes()
                or (
                    rec.computation
                    and not self.scope.endswith(
                        f"computations/{rec.computation.program}/"
                    )
                )
            ):
                raise RemoteSnapshotIntegrityError("Shard evidence in wrong scope")
            out.append(rec)
        return tuple(out)

    def _read_shard_leases(
        self, plan_digest: str, shard_id: str
    ) -> tuple[ShardLeaseRecord, ...]:
        prefix = f"leases/{plan_digest}/{shard_id}"
        files = self.research_out.list_files(prefix)
        if self._lease_scope:
            files = (*files, *self.research_out.list_files(self._lease_scope + prefix))
        leases: list[ShardLeaseRecord] = []
        for rel in sorted(files):
            if not rel.endswith(".json"):
                continue
            raw = self.research_out.get_bytes(rel, max_bytes=16_384)
            lease = ShardLeaseRecord.from_bytes(raw)
            if lease.plan_digest != plan_digest or lease.shard_id != shard_id:
                raise RemoteSnapshotIntegrityError(
                    f"Lease identity mismatch in {rel!r}"
                )
            leases.append(lease)
        return tuple(leases)

    def try_claim_shard(
        self,
        shard: MatrixShardSpec,
        *,
        claimant_kind: str,
        claimant_id: str,
        lease_ttl_seconds: int = 180,
        plan_expires_at: int,
        now_ts: int,
        held_lease_id: str | None = None,
    ) -> LeaseArbitrationOutcome:
        """Read-Verify-Write short lease arbitration executed BEFORE `colab new` starts billing."""
        check_int(lease_ttl_seconds, low=15, high=3_600)
        if now_ts >= plan_expires_at:
            return LeaseArbitrationOutcome(
                acquired=False,
                status="plan_expired",
                winning_lease=None,
            )

        with self._local_lock:
            existing_receipts = self.list_committed_shard_receipts(
                shard.plan_digest, shard.shard_id
            )
            if any(r.experiment_id == shard.experiment_id for r in existing_receipts):
                return LeaseArbitrationOutcome(
                    acquired=False,
                    status="already_committed",
                    winning_lease=None,
                )

            # 1. Read active remote shard leases BEFORE writing or calling `colab new`.
            all_leases = self._read_shard_leases(shard.plan_digest, shard.shard_id)
            active_leases = [rec for rec in all_leases if now_ts < rec.expires_at]
            expired_leases = [rec for rec in all_leases if now_ts >= rec.expires_at]

            if active_leases:
                winner = min(active_leases, key=lambda rec: rec.tie_break_key())
                # A dispatcher ID survives redeliveries and restarts. It does not
                # authorize a second allocation while the first lease is live.
                if (
                    (
                        claimant_kind == "research_node_24h"
                        or winner.lease_id == held_lease_id
                    )
                    and winner.claimant_kind == claimant_kind
                    and winner.claimant_id == claimant_id
                ):
                    return LeaseArbitrationOutcome(
                        acquired=True,
                        status="reused_own_lease",
                        winning_lease=winner,
                        monitor_expires_at=winner.expires_at,
                        failover_from_claimant=winner.failover_from,
                    )
                status_tag = (
                    "claimed_by_24h_node"
                    if winner.claimant_kind == "research_node_24h"
                    else "claimed_by_peer"
                )
                return LeaseArbitrationOutcome(
                    acquired=False,
                    status=status_tag,
                    winning_lease=winner,
                    monitor_expires_at=winner.expires_at,
                )

            failover_from: str | None = None
            if expired_leases:
                latest_expired = max(expired_leases, key=lambda rec: rec.expires_at)
                failover_from = (
                    f"{latest_expired.claimant_kind}:{latest_expired.claimant_id}"
                )

            # 2. Write short claim lease with immediate read-back SHA-256 & byte verification.
            expires_at = min(plan_expires_at, now_ts + lease_ttl_seconds)
            candidate = ShardLeaseRecord(
                schema=SHARD_LEASE_SCHEMA,
                plan_digest=shard.plan_digest,
                experiment_id=shard.experiment_id,
                shard_id=shard.shard_id,
                claimant_kind=claimant_kind,
                claimant_id=claimant_id,
                lease_id=secrets.token_hex(12),
                claimed_at=now_ts,
                expires_at=expires_at,
                failover_from=failover_from,
            )
            _put_and_verify_readback(
                self.research_out,
                self._lease_scope + candidate.storage_relpath(),
                candidate.to_bytes(),
                immutable=True,
            )

            # 3. Re-list active leases and resolve deterministic tie-break BEFORE `colab new`!
            rechecked = [
                rec
                for rec in self._read_shard_leases(shard.plan_digest, shard.shard_id)
                if now_ts < rec.expires_at
            ]
            if not rechecked:
                raise RemoteSnapshotIntegrityError(
                    f"Written lease disappeared during read-back arbitration for {shard.shard_id}"
                )
            winner = min(rechecked, key=lambda rec: rec.tie_break_key())
            if winner.lease_id != candidate.lease_id:
                status_tag = (
                    "lost_tie_break_to_24h_node"
                    if winner.claimant_kind == "research_node_24h"
                    else "lost_tie_break_to_peer"
                )
                return LeaseArbitrationOutcome(
                    acquired=False,
                    status=status_tag,
                    winning_lease=winner,
                    monitor_expires_at=winner.expires_at,
                )

            return LeaseArbitrationOutcome(
                acquired=True,
                status="acquired_failover" if failover_from else "acquired",
                winning_lease=candidate,
                monitor_expires_at=candidate.expires_at,
                failover_from_claimant=failover_from,
            )

    def load_latest_checkpoint(
        self, plan_digest: str, experiment_id: str, shard_id: str
    ) -> ShardCheckpointRecord | None:
        prefix = self.scope + f"checkpoints/{plan_digest}/{shard_id}"
        files = self.research_out.list_files(prefix)
        valid: list[ShardCheckpointRecord] = []
        for rel in sorted(files):
            if not rel.endswith(".json"):
                continue
            raw = self.research_out.get_bytes(rel, max_bytes=32_768)
            ckpt = ShardCheckpointRecord.from_bytes(raw)
            if ckpt.experiment_id == experiment_id:
                valid.append(ckpt)
        if not valid:
            return None
        return max(valid, key=lambda c: c.completed_steps)

    def save_checkpoint(self, checkpoint: ShardCheckpointRecord) -> None:
        _put_and_verify_readback(
            self.research_out,
            self.scope + checkpoint.storage_relpath(),
            checkpoint.to_bytes(),
            immutable=True,
        )

    def commit_shard_receipt(self, receipt: ShardExecutionReceipt) -> None:
        _put_and_verify_readback(
            self.research_out,
            self.scope + receipt.storage_relpath(),
            receipt.to_bytes(),
            immutable=True,
        )


def _within_verification_tolerance(
    val_a_str: str | None,
    val_b_str: str | None,
    *,
    mode: str,
    abs_tol: Decimal,
    rel_tol: Decimal,
) -> bool:
    if val_a_str is None or val_b_str is None:
        return val_a_str is None and val_b_str is None
    dec_a = Decimal(val_a_str)
    dec_b = Decimal(val_b_str)
    diff = abs(dec_a - dec_b)
    if mode == "exact_decimal":
        return diff == Decimal("0")
    scale = max(abs(dec_a), abs(dec_b), Decimal("1e-12"))
    rel_diff = diff / scale
    return diff <= abs_tol or rel_diff <= rel_tol


@dataclass(frozen=True)
class DispatchReport:
    """Session checks and verified statistics cannot masquerade as strategy results."""

    plan_digest: str
    purpose: str
    completed_shards: int
    allocated_tier: str
    degradation_reason: str
    compute_units_charged: str
    wall_seconds: int
    program: str | None
    observations: int
    rejected: int
    total_units: int | None
    engines: tuple[str, ...]
    outputs: tuple[str, ...]
    scale: int = SCALE
    training: dict | None = None
    matrix: dict | None = None

    def validate_against(self, request: StudyRequestV4) -> None:
        if self.plan_digest != request.key or not self.completed_shards:
            raise ColabDispatcherError("wrong report plan")
        if Decimal(self.compute_units_charged) > request.budget.max_cu_decimal:
            raise ColabDispatcherError("compute estimate exceeded budget")
        if self.purpose == neural.PURPOSE:
            if (
                not self.program
                or not self.training
                or self.observations < 8
                or self.total_units is not None
                or self.rejected
                or self.completed_shards != request.matrix_mode.max_parallel_shards
            ):
                raise ColabDispatcherError("incomplete neural training")
            check_digest(self.training["model_sha256"])
        elif self.training is not None:
            raise ColabDispatcherError("unexpected neural training")
        elif self.purpose == matrix.PURPOSE:
            if (
                not self.program
                or not self.matrix
                or self.observations < 1
                or self.total_units is not None
                or self.rejected
                or self.matrix.get("task") != request.task_type
                or not self.matrix.get("items")
            ):
                raise ColabDispatcherError("incomplete matrix computation")
        elif self.matrix is not None:
            raise ColabDispatcherError("unexpected matrix computation")
        elif self.purpose == "column_sum":
            if not self.program or self.observations < 1 or self.total_units is None:
                raise ColabDispatcherError("missing computation")
        elif self.observations or self.total_units is not None:
            raise ColabDispatcherError("unexpected validation observations")

    def to_dict(self):
        body = asdict(self)
        if self.training is None:
            del body["training"]
        if self.matrix is None:
            del body["matrix"]
        return {"schema": "dispatch-report.v1", **body}


def deduplicate_and_merge_shard_receipts(
    request: StudyRequestV4,
    shards: Sequence[MatrixShardSpec],
    receipts: Sequence[ShardExecutionReceipt],
) -> tuple[
    dict[str, ShardExecutionReceipt],
    int,
    DispatchReport | None,
]:
    """Idempotently deduplicate duplicate race shard outputs and merge when all shards complete.

    Never double-counts acceptance and never unlocks or double-reveals Holdout.
    """
    expected_by_id = {s.shard_id: s for s in shards}
    grouped: dict[tuple[str, str], list[ShardExecutionReceipt]] = {}
    for rec in receipts:
        if rec.plan_digest != request.key:
            raise ColabDispatcherError("Shard receipt plan_digest mismatch")
        spec = expected_by_id.get(rec.shard_id)
        if spec is None or rec.experiment_id != spec.experiment_id:
            continue
        if (rec.shard_index, rec.total_shards, rec.completed_steps) != (
            spec.shard_index,
            spec.total_shards,
            spec.total_steps,
        ):
            raise ColabDispatcherError("incomplete or mismatched shard")
        grouped.setdefault((rec.experiment_id, rec.shard_id), []).append(rec)

    ver_policy = request.matrix_mode.verification_policy
    abs_tol = Decimal(ver_policy.abs_tol)
    rel_tol = Decimal(ver_policy.rel_tol)

    canonical_winners: dict[str, ShardExecutionReceipt] = {}
    dedup_count = 0

    for (_, shard_id), group in sorted(grouped.items()):
        ordered = sorted(group, key=lambda r: r.tie_break_key())
        winner = ordered[0]
        for dup in ordered[1:]:
            if dup.vram_receipt.get("simulated") != winner.vram_receipt.get(
                "simulated"
            ):
                raise ShardDivergenceConflictError(
                    "mixed simulation and observed evidence"
                )
            if dup.purpose != winner.purpose:
                raise ShardDivergenceConflictError("mixed computation purposes")
            if winner.computation:
                if (
                    not dup.computation
                    or winner.computation.value_digest != dup.computation.value_digest
                ):
                    raise ShardDivergenceConflictError(
                        "conflicting computation results"
                    )
            elif ver_policy.mode == "exact_decimal":
                if dup.output_digest != winner.output_digest:
                    raise ShardDivergenceConflictError(
                        f"Exact-decimal duplicate race receipts diverged on {shard_id}: "
                        f"{winner.output_digest} vs {dup.output_digest}"
                    )
            for field_name in (
                "primary_metric_value",
                "rank_ic",
                "net_return",
                "turnover",
            ):
                if not _within_verification_tolerance(
                    getattr(winner, field_name),
                    getattr(dup, field_name),
                    mode=ver_policy.mode,
                    abs_tol=abs_tol,
                    rel_tol=rel_tol,
                ):
                    raise ShardDivergenceConflictError(
                        f"Duplicate race receipts for {shard_id} exceeded tolerance on {field_name}: "
                        f"{getattr(winner, field_name)} vs {getattr(dup, field_name)}"
                    )
            dedup_count += 1
        canonical_winners[shard_id] = winner

    if len(canonical_winners) < len(shards):
        return canonical_winners, dedup_count, None

    ordered_winners = [canonical_winners[s.shard_id] for s in shards]
    if len({r.purpose for r in ordered_winners}) != 1:
        raise ShardDivergenceConflictError("mixed computation purposes")
    if len({r.vram_receipt.get("simulated") for r in ordered_winners}) != 1:
        raise ShardDivergenceConflictError("mixed simulation and observed evidence")
    values = [r.computation for r in ordered_winners if r.computation is not None]
    if len({r.program for r in values}) > 1:
        raise ShardDivergenceConflictError("mixed programs")
    training = [v for v in values if isinstance(v, neural.Training)]
    columns = [v for v in values if isinstance(v, Computation)]
    matrices = [v for v in values if isinstance(v, matrix.MatrixComputation)]
    try:
        merged = matrix.merge(request.task_type, matrices) if matrices else None
    except ValueError as exc:
        raise ShardDivergenceConflictError(str(exc)) from None
    usage = [r.vram_receipt for r in ordered_winners]
    tiers = [str(r["allocated_tier"]) for r in usage]
    report = DispatchReport(
        request.key,
        neural.PURPOSE
        if training
        else matrix.PURPOSE
        if matrices
        else "column_sum"
        if columns
        else "validation",
        len(ordered_winners),
        next((t for t in tiers if t in GPU_TIERS), "CPU"),
        next(
            (
                str(r["degradation_reason"])
                for r in usage
                if r["degradation_reason"] != "none"
            ),
            "none",
        ),
        _format_dec(
            sum((Decimal(str(r["compute_units_charged"])) for r in usage), Decimal(0)),
            places="0.0001",
        ),
        max(int(r["wall_seconds"]) for r in usage),
        values[0].program if values else None,
        training[0].observations
        if training
        else matrices[0].observations
        if matrices
        else sum(r.observations for r in columns),
        sum(r.rejected for r in columns),
        sum(r.total_units for r in columns) if columns else None,
        tuple(r.engine for r in values),
        tuple(r.output_digest for r in ordered_winners),
        training=neural.selection(request, training) if training else None,
        matrix=merged,
    )
    report.validate_against(request)
    return canonical_winners, dedup_count, report


@dataclass(frozen=True)
class ShardStepContext:
    """Context passed to shard kernel on each checkpointable step."""

    request: StudyRequestV4
    shard: MatrixShardSpec
    step_index: int
    total_steps: int
    tier_plan: TierAllocationPlan
    pulled_results: Mapping[tuple[str, str, str], ScopedPullResult]
    session_name: str


ShardStepKernelFn = Callable[[ShardStepContext], tuple[Decimal, int]]


def _default_shard_step_kernel(ctx: ShardStepContext) -> tuple[Decimal, int]:
    """Validation diagnostic only. No fallback scores or synthetic observations."""
    total = Decimal(0)
    count = 0
    for result in ctx.pulled_results.values():
        for i, row in enumerate(result.rows):
            if (
                i % ctx.total_steps != ctx.step_index
                or row.get("gap_status", "bar") != "bar"
            ):
                continue
            cell = row.get("close_px")
            if isinstance(cell, Decimal) and cell.is_finite():
                total += cell
                count += 1
    return total, count


@dataclass(frozen=True)
class DispatchPlanOutcome:
    """Structured outcome of evaluating and dispatching a `StudyRequestV4` plan."""

    plan_digest: str
    status: str
    route: str
    restriction_reason: str | None
    total_shards: int
    completed_shards: int
    colab_sessions_allocated: int
    skipped_for_24h_node_shards: tuple[str, ...]
    failover_taken_over_shards: tuple[str, ...]
    deduplicated_race_receipts: int
    shard_receipts: Mapping[str, ShardExecutionReceipt]
    result_manifest: DispatchReport | None


class ParallelColabDispatcher:
    """Multi-session parallel Colab GPU dispatcher sharing short Drive leases with 24h nodes."""

    def __init__(
        self,
        *,
        state_root: Path,
        research_in: ResearchSnapshotTransport,
        research_out: ResearchSnapshotTransport,
        dev_data_transport: ResearchSnapshotTransport,
        dev_root_folder_id: str,
        colab_cli: ColabCliTransport,
        colab_account_email: str,
        wheel_manifest: LockedWheelManifest,
        wheel_cache_transport: ResearchSnapshotTransport | None = None,
        wheel_root_folder_id: str | None = None,
        session_ledger: ColabSessionLedger | None = None,
        policy_grant: PolicyGrantV1 | None = None,
        policy_ledger: PolicyGrantLedger | None = None,
        manual_grants_by_request: Mapping[str, Mapping[str, Any]] | None = None,
        health_signal: ProductionHealthSignal | None = None,
        vram_scheduler: VramScheduler | None = None,
        reaper: OrphanSessionReaper | None = None,
        projection_root: Path | None = None,
        dispatcher_id: str = "prod-colab-dispatcher",
        lease_ttl_seconds: int = 180,
        required_packages: Sequence[str] = ("torch", "numpy", "pyarrow"),
        simulated_host_probe: HostProbeReport
        | Mapping[str, Any]
        | Callable[[str, str], HostProbeReport | Mapping[str, Any]]
        | None = None,
        pip_installer: PipInstallerFn | None = None,
        custom_smoke_runner: SmokeRunnerFn | None = None,
        shard_step_kernel: ShardStepKernelFn | None = None,
        program: ColumnProgram
        | neural.NeuralProgram
        | matrix.MatrixProgram
        | None = None,
        validation_only: bool = False,
        dispatcher_config: Mapping[str, Any] | None = None,
        injected_env: Mapping[str, str] | None = None,
    ) -> None:
        assert_dispatcher_role_isolation(dispatcher_config, injected_env=injected_env)
        if "holdout" in dev_root_folder_id.lower():
            raise HoldoutContaminationError(
                f"Colab dispatcher dev_root_folder_id cannot point to Holdout: {dev_root_folder_id!r}"
            )
        if not _CLAIMANT_ID_RE.fullmatch(dispatcher_id):
            raise ColabDispatcherError(f"Invalid dispatcher_id {dispatcher_id!r}")

        self.projection_root = projection_root
        self.state_root = state_root
        self.state_root.mkdir(parents=True, mode=0o700, exist_ok=True)
        self.scratch_root = self.state_root / "scratch"
        self.scratch_root.mkdir(parents=True, mode=0o700, exist_ok=True)

        self.research_in = research_in
        self.research_out = research_out
        self.dev_data_transport = dev_data_transport
        self.dev_root_folder_id = dev_root_folder_id
        self.colab_cli = colab_cli
        self.account_digest = digest(
            colab_account_email.strip().lower().encode("utf-8")
        )
        self.wheel_manifest = wheel_manifest
        self.wheel_cache_transport = wheel_cache_transport
        self.wheel_root_folder_id = wheel_root_folder_id

        max_sess = (
            policy_grant.max_concurrent_sessions if policy_grant is not None else 4
        )
        max_cu = (
            policy_grant.max_daily_compute_units if policy_grant is not None else "30.0"
        )
        self.session_ledger = (
            session_ledger
            if session_ledger is not None
            else ColabSessionLedger(
                self.state_root / "colab_sessions.sqlite",
                max_concurrent_sessions=max_sess,
                cu_budget_limit=max_cu,
            )
        )
        self.policy_grant = policy_grant
        self.policy_ledger = policy_ledger
        self.manual_grants_by_request: dict[str, dict[str, Any]] = (
            {k: dict(v) for k, v in manual_grants_by_request.items()}
            if manual_grants_by_request is not None
            else {}
        )
        self.health_signal: ProductionHealthSignal = (
            StaticProductionHealthSignal(healthy=True)
            if health_signal is None
            else health_signal
        )
        allowed_tiers = (
            policy_grant.allowed_gpu_tiers
            if (policy_grant is not None and policy_grant.allowed_gpu_tiers)
            else GPU_TIERS
        )
        self.vram_scheduler = (
            vram_scheduler
            if vram_scheduler is not None
            else VramScheduler(allowed_gpu_tiers=allowed_tiers)
        )
        self.reaper = (
            reaper
            if reaper is not None
            else OrphanSessionReaper(
                cli=self.colab_cli,
                ledger=self.session_ledger,
                status_json_path=self.state_root / "research_dispatcher.json",
                available_tiers=allowed_tiers,
            )
        )
        if program and (validation_only or shard_step_kernel is not None):
            raise ColabDispatcherError("cannot combine a program with smoke checks")
        self.program = program
        self.simulation = simulated_host_probe is not None
        self.validation_only = program is None and (validation_only or self.simulation)
        self.scope = ("simulation/" if self.simulation else "") + (
            "validation/v1/" if program is None else f"computations/{program.key}/"
        )
        self.arbitrator = ShardLeaseArbitrator(self.research_out, scope=self.scope)
        self.dispatcher_id = dispatcher_id
        self.lease_ttl_seconds = lease_ttl_seconds
        self.required_packages = tuple(required_packages)
        self.simulated_host_probe = simulated_host_probe
        self.pip_installer = pip_installer
        self.custom_smoke_runner = custom_smoke_runner
        self.shard_step_kernel: ShardStepKernelFn = (
            _default_shard_step_kernel
            if shard_step_kernel is None
            else shard_step_kernel
        )

    def _resolve_envelopes(
        self,
        request: StudyRequestV4,
        catalog_envelopes: Mapping[tuple[str, str, str], Envelope] | None,
    ) -> dict[tuple[str, str, str], Envelope]:
        resolved: dict[tuple[str, str, str], Envelope] = (
            dict(catalog_envelopes) if catalog_envelopes is not None else {}
        )
        for ref in request.all_input_refs():
            if ref.identity_slot in resolved:
                continue
            if ref.kind in SNAPSHOT_ALLOWED_KINDS:
                safe_id = storage_object_id(ref.id)
                rel = f"datasets/{ref.kind}/{safe_id}/{ref.version_key}/research-dataset-manifest.v1.json"
                if not self.dev_data_transport.exists(rel) and safe_id.startswith(
                    "ID-"
                ):
                    legacy = ref.id.replace("/", "__")
                    rel = f"datasets/{ref.kind}/{legacy}/{ref.version_key}/research-dataset-manifest.v1.json"
                if self.dev_data_transport.exists(rel):
                    m = PublishedSnapshotManifest.decode_and_verify(
                        self.dev_data_transport.get_bytes(
                            rel, max_bytes=16 * 1024 * 1024
                        )
                    )
                    if m.envelope.ref == ref:
                        resolved[ref.identity_slot] = m.envelope
        return resolved

    def _check_licenses_and_route(
        self,
        request: StudyRequestV4,
        envelopes: Mapping[tuple[str, str, str], Envelope],
        *,
        now_ts: int,
    ) -> tuple[bool, str | None]:
        """Inspect every referenced Envelope for Holdout, cross_device, and hosted_colab rights.

        Returns `(colab_eligible, restriction_reason)`. Raises immediately on Holdout,
        missing input, version conflict, or lookahead.
        """
        cutoff_ns = parse_utc_nanos_str(request.as_of_ns, field_name="as_of_ns")
        for ref in request.all_input_refs():
            env = envelopes.get(ref.identity_slot)
            if env is None:
                raise MissingStudyInputError(
                    f"Missing required input {ref.canonical_uri} in catalog"
                )
            if env.ref.digest != ref.digest:
                raise VersionConflictError(
                    f"Digest conflict for {ref.identity_slot}: plan={ref.digest} vs catalog={env.ref.digest}"
                )
            if env.visibility_partition != "dev":
                raise HoldoutContaminationError(
                    f"Holdout input {ref.canonical_uri} is strictly forbidden"
                )
            if env.as_of_ns > cutoff_ns:
                raise PitLookaheadError(
                    f"Input {ref.canonical_uri} as_of_ns exceeds plan as_of_ns"
                )
            if (
                not env.license.is_active(cutoff_ns)
                or not env.license.is_active(now_ts * 10**9)
                or not env.license.derive_allowed
            ):
                raise DatasetLicenseError(
                    f"Inactive or non-derivable license on {ref.canonical_uri}"
                )
            if not env.license.hosted_colab or not env.license.cross_device:
                reason = (
                    f"hosted_colab_false:{ref.kind}:{ref.id}@{ref.version_key}"
                    if not env.license.hosted_colab
                    else f"cross_device_false:{ref.kind}:{ref.id}@{ref.version_key}"
                )
                return False, reason

        if request.compute == "data_local":
            return False, "compute_mode_requires_data_local_node"
        return True, None

    def _authorize_plan(
        self,
        request: StudyRequestV4,
        envelopes: Mapping[tuple[str, str, str], Envelope],
        *,
        now_ts: int,
    ) -> tuple[bool, str | None, tuple[str, ...]]:
        """Evaluate PolicyGrantLedger auto-grant with fallback to per-request manual study-grant.v2."""
        needs_gpu = request.compute in ("prefer_gpu", "gpu_only")
        purpose = "gpu" if needs_gpu else "research"

        if self.policy_grant is not None and self.policy_ledger is not None:
            # A previous process may have stopped or reaped a session before
            # its policy charge could settle. Never release an unconfirmed VM.
            for name in self.policy_ledger.pending_colab_sessions(
                self.policy_grant.policy_id
            ):
                prior = self.session_ledger.get_session(name)
                if (
                    prior is not None
                    and prior.stopped_at is not None
                    and prior.actual_cu is not None
                ):
                    self.policy_ledger.settle_colab_session(
                        name,
                        gpu_seconds=None,
                        compute_units=prior.actual_cu,
                        now_ts=prior.stopped_at,
                    )
            eval_res = self.policy_ledger.evaluate_and_derive(
                self.policy_grant,
                request,
                purpose=purpose,
                catalog_envelopes=envelopes,
                colab_per_session=True,
                now_ts=now_ts,
            )
            if eval_res.approved:
                return True, eval_res.derivation_id, ()
            # Fallback to manual grant if present.
            if request.key not in self.manual_grants_by_request:
                return False, None, eval_res.missing_items

        manual = self.manual_grants_by_request.get(request.key)
        if manual is not None:
            if manual.get("schema") != MANUAL_GRANT_SCHEMA:
                return False, None, ("invalid_manual_grant_schema",)
            try:
                verify_manual_study_grant_v2(
                    manual,
                    request,
                    purpose=purpose,
                    input_destination=self.research_in.target_identity(),
                    output_destination=self.research_out.target_identity(),
                    now_ts=float(now_ts),
                )
                if needs_gpu:
                    verify_manual_study_grant_v2(
                        manual,
                        request,
                        purpose="research",
                        input_destination=self.research_in.target_identity(),
                        output_destination=self.research_out.target_identity(),
                        now_ts=float(now_ts),
                    )
            except PermissionError as exc:
                return False, None, (f"manual_grant_denied:{exc}",)
            return True, None, ()

        return False, None, ("missing_policy_or_manual_grant",)

    def _probe_for_session(
        self, session_name: str, allocated_tier: str
    ) -> HostProbeReport | Mapping[str, Any] | None:
        if callable(self.simulated_host_probe):
            return self.simulated_host_probe(session_name, allocated_tier)
        return self.simulated_host_probe

    def _is_policy_revoked_threadsafe(self) -> bool:
        if self.policy_grant is None or self.policy_ledger is None:
            return False
        if self.policy_grant.revoked:
            return True
        db_uri = self.policy_ledger.db_path.as_uri() + "?mode=ro"
        with closing(sqlite3.connect(db_uri, uri=True, timeout=5.0)) as conn:
            row = conn.execute(
                "SELECT revoked FROM policies WHERE policy_id=?",
                (self.policy_grant.policy_id,),
            ).fetchone()
            return bool(row and row[0] == 1)

    def _pull_input(self, context, ref, **kwargs):
        return context.pull_dev_partitions(self.dev_data_transport, ref, **kwargs)

    def _check_computation(
        self, receipt: ShardExecutionReceipt, *, record: bool = False
    ) -> None:
        """Only this controller can attest to a verified download and normal teardown."""
        name, proof = self._release_proof(
            self, receipt, self.session_ledger.get_session(receipt.session_name)
        )
        local = Local(self.session_ledger.db_path.parent, create=False)
        if record:
            # Unlike best-effort performance telemetry, absence blocks reuse.
            local.put(name, proof)
        elif local.get(name, 4096) != proof:
            raise ColabDispatcherError("missing or mismatched local computation proof")

    @staticmethod
    def _release_proof(runtime, receipt, session) -> tuple[str, bytes]:
        """Derive the expected proof for a controller or a read-only local snapshot."""
        calc = receipt.computation
        if (
            not calc
            or not runtime.program
            or calc.program != runtime.program.key
            or receipt.claimant_kind != "colab_dispatcher"
            or receipt.vram_receipt.get("simulated") is not runtime.simulation
            or session is None
            or session.plan_digest != receipt.plan_digest
            or session.account_digest != runtime.account_digest
            or session.shard_id != receipt.shard_id
            or session.allocated_tier != receipt.vram_receipt["allocated_tier"]
            or session.lifecycle_state != "stopped"
            or session.stop_reason != "normal_completion"
            or session.stopped_at is None
        ):
            raise ColabDispatcherError("missing matching released computation session")
        if isinstance(calc, neural.Training):
            neural.check_models(runtime, calc)
        proof = encode(
            dict(
                schema="verified-neural.v1"
                if isinstance(calc, neural.Training)
                else "verified-matrix.v1"
                if isinstance(calc, matrix.MatrixComputation)
                else "verified-column.v1",
                account=runtime.account_digest,
                attempt=calc.attempt,
                receipt=receipt.receipt_digest,
                program=calc.program,
                inputs=calc.input_sha256,
                output=calc.output_sha256,
                engine=calc.engine,
                simulated=runtime.simulation,
            )
        )
        return f"verified-{calc.attempt}.json", proof

    def _execute_single_shard(
        self,
        request: StudyRequestV4,
        shard: MatrixShardSpec,
        *,
        tier_stock_shared: dict[str, bool],
        tier_lock: threading.RLock,
        allocated_counter: list[int],
        lease: ShardLeaseRecord,
        derivation_id: str | None,
        clock: Callable[[], int],
        projection: DispatchProjection,
    ) -> ShardExecutionReceipt | LeaseArbitrationOutcome:
        """Allocate Colab session, bootstrap, pull `dev` partitions, checkpoint, and teardown in `finally`."""
        if self.program is not None:
            # No remote receipt was visible at claim time. Local evidence of a
            # completed calculation requires reconciliation, not another VM.
            local = Local(self.session_ledger.db_path.parent, create=False)
            for prior in self.session_ledger.list_sessions(states=("stopped",)):
                if prior.plan_digest != request.key or prior.shard_id != shard.shard_id:
                    continue
                attempt = digest(
                    encode([request.key, shard.shard_id, prior.session_name])
                )
                raw = local.get(f"verified-{attempt}.json", 4096)
                if raw is None:
                    continue
                proof = decode_strict_json(raw)
                if (
                    proof["program"] == self.program.key
                    and proof["simulated"] is self.simulation
                ):
                    raise ColabDispatcherError("missing remote computation receipt")
        with tier_lock:
            local_stock = dict(tier_stock_shared)
        tier_plan = self.vram_scheduler.schedule(request, tier_stock=local_stock)

        max_attempts = min(
            request.budget.max_attempts, max(2, len(GPU_TIER_CATALOG) + 3)
        )
        attempt_no = sum(
            rec.plan_digest == request.key
            and rec.shard_id == shard.shard_id
            and rec.stop_reason != "allocation_denied"
            for rec in self.session_ledger.list_sessions()
        )
        last_err: Exception | None = None

        while attempt_no < max_attempts:
            attempt_no += 1
            self.colab_cli.verify_version_and_account(self.account_digest)
            pre_sessions, _ = self.colab_cli.checked_sessions()
            # A queue or retry may outlive our lease. Only this exact claim
            # (never another worker with the same dispatcher ID) is reusable.
            decision = self.arbitrator.try_claim_shard(
                shard,
                claimant_kind="colab_dispatcher",
                claimant_id=self.dispatcher_id,
                lease_ttl_seconds=self.lease_ttl_seconds,
                plan_expires_at=request.expires_at,
                now_ts=clock(),
                held_lease_id=lease.lease_id,
            )
            if not decision.acquired:
                projection.claimed(decision.winning_lease)
                return decision
            assert decision.winning_lease is not None
            lease = decision.winning_lease
            now_ts = clock()
            if now_ts >= lease.expires_at or (
                self.policy_grant is not None and now_ts >= self.policy_grant.expires_at
            ):
                raise ColabDispatcherError("expired allocation authorization")
            # Re-check production health guard before every new `colab new`!
            health = self.health_signal.check_health(now_ts=now_ts)
            if health.should_pause_new_allocations:
                raise ColabDispatcherError(
                    f"Paused new Colab allocation due to production health guard: {health.reason}"
                )
            if self._is_policy_revoked_threadsafe():
                assert self.policy_grant is not None
                raise PolicyGrantError(
                    f"Policy {self.policy_grant.policy_id} revoked before session start",
                    missing_items=("policy_revoked",),
                )

            session_name = f"research-{secrets.token_hex(8)}"
            session_scratch = self.scratch_root / session_name

            lease_exp = min(
                request.expires_at,
                now_ts + max(self.lease_ttl_seconds, request.budget.max_wall_seconds),
            )
            self.session_ledger.reserve_session(
                session_name=session_name,
                account_digest=self.account_digest,
                plan_digest=request.key,
                shard_id=shard.shard_id,
                allocated_tier=tier_plan.allocated_tier,
                estimated_vram_mb=tier_plan.estimated_vram_mb,
                reserved_cu=tier_plan.projected_compute_units,
                plan_cu_limit=request.budget.max_cu_decimal,
                max_attempts=max_attempts,
                lease_expires_at=lease_exp,
                pre_existing_endpoints=tuple(pre_sessions.keys()),
                now_ts=now_ts,
            )

            if derivation_id is not None:
                assert self.policy_ledger is not None and self.policy_grant is not None
                try:
                    # Use a worker-local connection. Policy and budget checks
                    # serialize all sibling reservations before creating a VM.
                    with closing(
                        PolicyGrantLedger(self.policy_ledger.db_path)
                    ) as ledger:
                        ledger.reserve_colab_session(
                            self.policy_grant,
                            request,
                            derivation_id,
                            session_name=session_name,
                            shard_id=shard.shard_id,
                            gpu_seconds=request.budget.max_wall_seconds
                            if tier_plan.allocated_tier in GPU_TIERS
                            else 0,
                            compute_units=tier_plan.projected_compute_units,
                            now_ts=now_ts,
                        )
                except Exception:
                    self.session_ledger.mark_terminal(
                        session_name,
                        lifecycle_state="failed",
                        actual_cu="0",
                        stop_reason="allocation_denied",
                        now_ts=clock(),
                    )
                    raise

            pull_ctx = ScopedDevPullContext(
                context_id=f"ctx-{session_name}",
                root_folder_id=self.dev_root_folder_id,
                ephemeral_pull_token=f"scoped-ro-dev-{secrets.token_hex(16)}",
                issued_at=now_ts,
                expires_at=min(now_ts + 3_600, max(now_ts + 60, request.expires_at)),
                allowed_object_refs=request.all_input_refs(),
                visibility_partition="dev",
                read_only=True,
            )
            trace = SessionTrace(
                current="node_start",
                purpose=(
                    "validation"
                    if self.validation_only
                    else neural.PURPOSE
                    if isinstance(self.program, neural.NeuralProgram)
                    else matrix.PURPOSE
                    if isinstance(self.program, matrix.MatrixProgram)
                    else "column_sum"
                ),
                simulated=self.simulation,
            )
            terminal_state = "stopped"
            stop_reason = "normal_completion"
            attempt_plan = tier_plan
            launched = False
            wall_sec = 0
            settled_cu = "0"

            def charge_failed_session() -> None:
                nonlocal wall_sec, settled_cu
                if launched and not wall_sec:
                    wall_sec = max(
                        1,
                        (time.time_ns() // 1_000_000 - trace.started_ms + 999) // 1000,
                    )
                    settled_cu = attempt_plan.finalize_receipt(
                        peak_vram_mb=0,
                        wall_seconds=wall_sec,
                    ).compute_units_charged

            teardown_done = False
            accepted: ShardExecutionReceipt | None = None

            def _destroy_immediately_on_init_fail() -> None:
                nonlocal teardown_done, terminal_state, stop_reason
                if not teardown_done:
                    terminal_state = "aborted_init"
                    stop_reason = "bootstrap_init_failed"
                    charge_failed_session()
                    trace.begin("release")
                    teardown_colab_session(
                        cli=self.colab_cli,
                        ledger=self.session_ledger,
                        session_name=session_name,
                        terminal_state="aborted_init",
                        actual_cu=settled_cu,
                        stop_reason=stop_reason,
                        scratch_dir=session_scratch,
                        wipe_callbacks=(pull_ctx.wipe,),
                        now_ts=clock(),
                    )
                    teardown_done = True

            try:
                session_scratch.mkdir(parents=True, mode=0o700, exist_ok=True)
                # Materialize temporary pull context metadata into scratch to prove wipe-on-finally.
                ctx_scratch_file = session_scratch / ".fertile_pull_ctx.json"
                ctx_scratch_file.write_bytes(encode(pull_ctx.to_redacted_dict()))
                os.chmod(ctx_scratch_file, 0o600)

                srv_session = self.colab_cli.create_session(
                    session_name,
                    device=tier_plan.allocated_tier,
                    pre_existing_endpoints=tuple(pre_sessions.keys()),
                    timeout=min(120, request.budget.max_wall_seconds),
                )
                launched = True
                with tier_lock:
                    allocated_counter[0] += 1
                self.session_ledger.bind_endpoint_and_state(
                    session_name,
                    endpoint=srv_session.endpoint,
                    lifecycle_state="bootstrapping",
                    now_ts=clock(),
                )

                probe = self._probe_for_session(session_name, tier_plan.allocated_tier)
                packages = self.required_packages
                if (
                    isinstance(self.program, neural.NeuralProgram)
                    and not self.simulation
                ):
                    if tier_plan.allocated_tier != "CPU":
                        packages = (*packages, "torch")
                    probe = neural.probe_session(
                        self.program,
                        self.colab_cli,
                        session_name,
                        session_scratch,
                        tier_plan.allocated_tier,
                        min(request.budget.max_wall_seconds, 120),
                        packages,
                        self.wheel_manifest,
                    )
                bootstrap_options: dict[str, Any] = dict(
                    expected_tier=tier_plan.allocated_tier,
                    required_packages=packages,
                    wheel_manifest=self.wheel_manifest,
                    wheel_cache_transport=self.wheel_cache_transport,
                    wheel_root_folder_id=self.wheel_root_folder_id,
                    required_vram_mb=tier_plan.estimated_vram_mb
                    if tier_plan.allocated_tier != "CPU"
                    else 0,
                    staging_parent_dir=session_scratch,
                    on_init_failure_destroy=_destroy_immediately_on_init_fail,
                )
                if not self.simulation and not isinstance(
                    self.program, neural.NeuralProgram
                ):
                    bootstrap_rec = run_session_bootstrap(
                        cli=self.colab_cli,
                        session=session_name,
                        endpoint=srv_session.endpoint,
                        timeout=min(300, request.budget.max_wall_seconds),
                        **bootstrap_options,
                    )
                else:
                    # Neural computations already use their own pinned remote probe.
                    if probe is None:
                        raise ColabDispatcherError("missing session probe")
                    bootstrap_rec = run_two_stage_bootstrap(
                        simulated_probe=probe,
                        pip_installer=self.pip_installer,
                        custom_smoke_runner=self.custom_smoke_runner,
                        **bootstrap_options,
                    )

                self.session_ledger.bind_endpoint_and_state(
                    session_name,
                    endpoint=srv_session.endpoint,
                    lifecycle_state="running",
                    now_ts=clock(),
                )

                projection.executing(
                    shard.shard_id,
                    tier_plan.allocated_tier,
                    min(lease.expires_at, lease_exp),
                )
                trace.environment = bootstrap_rec.environment_digest
                trace.wheels = bootstrap_rec.wheel_manifest_digest
                trace.begin("drive_sync")
                # Pull ONLY scoped `dev` partitions directly from Drive (zero Holdout, zero mount!).
                train_start_ns = parse_utc_nanos_str(
                    request.windows.train.start_ns, field_name="train.start_ns"
                )
                val_end_ns = parse_utc_nanos_str(
                    request.windows.validation.end_ns, field_name="validation.end_ns"
                )
                cutoff_ns = parse_utc_nanos_str(request.as_of_ns, field_name="as_of_ns")

                pulled_by_slot: dict[tuple[str, str, str], ScopedPullResult] = {}
                pulled_part_ids: list[str] = []
                bytes_pulled = 0
                for ref in shard.required_refs:
                    pull_res = self._pull_input(
                        pull_ctx,
                        ref,
                        columns=neural.COLUMNS
                        if isinstance(self.program, neural.NeuralProgram)
                        else None,
                        symbols=(self.program.instrument,)
                        if isinstance(self.program, neural.NeuralProgram)
                        else None,
                        at_ns=cutoff_ns,
                        start_ns=train_start_ns if ref.kind in DATASET_KINDS else None,
                        end_ns=val_end_ns if ref.kind in DATASET_KINDS else None,
                        now_ts=clock(),
                    )
                    pulled_by_slot[ref.identity_slot] = pull_res
                    pulled_part_ids.extend(pull_res.pulled_partition_ids)
                    bytes_pulled += pull_res.bytes_transferred
                    trace.downloaded = bytes_pulled

                pull_audit = pull_ctx.to_redacted_dict()

                trace.inputs = digest(encode(sorted(set(pulled_part_ids))))
                trace.begin("cloud_verify")
                # Load latest persisted shard checkpoint if resuming after preemption!
                prior_ckpt = self.arbitrator.load_latest_checkpoint(
                    request.key, shard.experiment_id, shard.shard_id
                )
                start_step = 0 if prior_ckpt is None else prior_ckpt.completed_steps
                metric_sum = (
                    Decimal("0")
                    if prior_ckpt is None
                    else Decimal(prior_ckpt.partial_metric_sum)
                )
                obs_total = (
                    0 if prior_ckpt is None else prior_ckpt.partial_observation_count
                )

                trace.resumed_step = start_step
                trace.begin("compute")
                calculation = None
                if self.program is not None:
                    if prior_ckpt is not None:
                        raise ColabDispatcherError("unexpected validation checkpoint")
                    pulled = pulled_by_slot[self.program.ref.identity_slot]
                    args: dict[str, Any] = dict(
                        cli=self.colab_cli,
                        session=session_name,
                        scratch=session_scratch,
                        timeout=request.budget.max_wall_seconds,
                        gpu=tier_plan.allocated_tier != "CPU",
                    )
                    trace.program = self.program.key
                    models = []
                    if self._is_policy_revoked_threadsafe():
                        raise ColabDispatcherError("policy revoked before compute")
                    if isinstance(self.program, neural.NeuralProgram):
                        neural_work = neural.bind(self.program, pulled, shard)
                        trace.inputs = neural_work.key
                        if projection.capture:
                            args["record_training"] = projection.record_training
                        calculation, models = neural.execute(neural_work, **args)
                    elif isinstance(self.program, matrix.MatrixProgram):
                        matrix_work = matrix.bind(
                            self.program,
                            pulled_by_slot,
                            experiment=shard.experiment_id,
                            index=shard.shard_index,
                            shards=shard.total_shards,
                        )
                        trace.inputs = matrix_work.key
                        calculation = matrix.remote(matrix_work, **args)
                    else:
                        work = bind(
                            self.program,
                            pulled,
                            experiment=shard.experiment_id,
                            index=shard.shard_index,
                            shards=shard.total_shards,
                        )
                        trace.inputs = work.key
                        calculation = remote(work, **args)
                    trace.engine = calculation.engine
                    if self._is_policy_revoked_threadsafe():
                        raise ColabDispatcherError("policy revoked after compute")
                    for model in models:
                        check = getattr(self.colab_cli, "confirm_neural_output", None)
                        if check is not None:
                            check()
                        body = encode(model)
                        _put_and_verify_readback(
                            self.research_out,
                            neural.model_path(self.scope, digest(body)),
                            body,
                        )
                else:
                    # Execute remote verification script via Colab CLI (`exec`) with zero secrets/Holdout.
                    worker_script = session_scratch / f"run_{shard.shard_id}.py"
                    worker_script.write_text(
                        "import pathlib, json\n"
                        f"out = {{'shard_id': {shard.shard_id!r}, 'tier': {tier_plan.allocated_tier!r}, "
                        f"'start_step': {start_step}, 'total_steps': {shard.total_steps}}}\n"
                        f"pathlib.Path({f'out_{shard.shard_id}.json'!r}).write_text(json.dumps(out), encoding='ascii')\n",
                        encoding="utf-8",
                    )
                    self.colab_cli.exec_script(
                        session_name,
                        worker_script,
                        timeout_seconds=min(300, request.budget.max_wall_seconds),
                    )

                    for step_idx in range(start_step, shard.total_steps):
                        if self._is_policy_revoked_threadsafe():
                            terminal_state = "failed"
                            stop_reason = "policy_revoked_mid_run"
                            raise PolicyGrantError(
                                "Policy revoked during shard execution",
                                missing_items=("policy_revoked",),
                            )
                        self.shard_step_kernel(
                            ShardStepContext(
                                request=request,
                                shard=shard,
                                step_index=step_idx,
                                total_steps=shard.total_steps,
                                tier_plan=tier_plan,
                                pulled_results=pulled_by_slot,
                                session_name=session_name,
                            )
                        )
                        # Only checkpoint validation progress. Never save a score or count.
                        metric_sum = Decimal(0)
                        obs_total = 0

                        completed_now = step_idx + 1
                        state_sha = format_sha256_digest(
                            encode(
                                [
                                    request.key,
                                    shard.experiment_id,
                                    shard.shard_id,
                                    completed_now,
                                    _format_dec(metric_sum),
                                    obs_total,
                                ]
                            )
                        )
                        self.arbitrator.save_checkpoint(
                            ShardCheckpointRecord(
                                schema=SHARD_CHECKPOINT_SCHEMA,
                                plan_digest=request.key,
                                experiment_id=shard.experiment_id,
                                shard_id=shard.shard_id,
                                completed_steps=completed_now,
                                total_steps=shard.total_steps,
                                partial_metric_sum=_format_dec(metric_sum),
                                partial_observation_count=obs_total,
                                saved_at=clock(),
                                state_digest=state_sha,
                            )
                        )

                trace.begin("result")
                wall_sec = max(
                    1, (time.time_ns() // 1_000_000 - trace.started_ms + 999) // 1000
                )
                peak_vram = (
                    (calculation.peak_cuda_bytes + 2**20 - 1) // 2**20
                    if calculation
                    else 0
                    if tier_plan.allocated_tier == "CPU"
                    else tier_plan.estimated_vram_mb
                )
                vram_rec = tier_plan.finalize_receipt(
                    peak_vram_mb=peak_vram, wall_seconds=wall_sec
                )
                settled_cu = vram_rec.compute_units_charged
                if wall_sec > request.budget.max_wall_seconds:
                    raise ColabDispatcherError("compute exceeded wall budget")
                out_digest = (
                    "sha256:" + calculation.output_sha256
                    if calculation
                    else format_sha256_digest(
                        encode(["validation.v1", shard.experiment_id, shard.shard_id])
                    )
                )
                receipt = ShardExecutionReceipt(
                    schema=SHARD_RECEIPT_SCHEMA,
                    plan_digest=request.key,
                    experiment_id=shard.experiment_id,
                    shard_id=shard.shard_id,
                    shard_index=shard.shard_index,
                    total_shards=shard.total_shards,
                    claimant_kind="colab_dispatcher",
                    claimant_id=self.dispatcher_id,
                    session_name=session_name,
                    resumed_from_step=start_step,
                    completed_steps=shard.total_steps,
                    pulled_partition_ids=tuple(sorted(set(pulled_part_ids))),
                    bytes_pulled=bytes_pulled,
                    primary_metric_value=None,
                    rank_ic=None,
                    net_return=None,
                    turnover=None,
                    max_abs_error="0",
                    max_rel_error="0",
                    output_digest=out_digest,
                    purpose=trace.purpose,
                    computation=calculation,
                    vram_receipt={
                        **vram_rec.to_dict(),
                        "simulated": self.simulation,
                        "peak_basis": "observed" if calculation else "estimate",
                        "cu_basis": "estimate",
                    },
                    bootstrap_receipt=bootstrap_rec.to_dict(),
                    pull_context_audit=pull_audit,
                    completed_at=clock(),
                )
                trace.begin("return")
                self.arbitrator.commit_shard_receipt(receipt)
                trace.output = receipt.output_digest
                accepted = receipt
                return receipt

            except ColabTierStockoutError as exc:
                terminal_state = "failed"
                stop_reason = f"tier_stockout:{tier_plan.allocated_tier}"
                last_err = exc
                with tier_lock:
                    tier_stock_shared[tier_plan.allocated_tier] = False
                    next_stock = dict(tier_stock_shared)
                tier_plan = self.vram_scheduler.schedule(request, tier_stock=next_stock)
                continue

            except ColabRuntimeOomError as exc:
                terminal_state = "failed"
                stop_reason = f"runtime_oom:{tier_plan.allocated_tier}"
                last_err = exc
                tier_plan = self.vram_scheduler.handle_runtime_oom(request, tier_plan)
                continue

            except ColabPreemptedError as exc:
                terminal_state = "failed"
                stop_reason = "runtime_preempted"
                last_err = exc
                continue

            except Exception:
                if terminal_state == "stopped":
                    terminal_state = "failed"
                    stop_reason = "abnormal_exit"
                raise

            finally:
                if not teardown_done:
                    charge_failed_session()
                    trace.begin("release")
                    teardown_colab_session(
                        cli=self.colab_cli,
                        ledger=self.session_ledger,
                        session_name=session_name,
                        terminal_state=terminal_state,
                        actual_cu=settled_cu,
                        stop_reason=stop_reason,
                        scratch_dir=session_scratch,
                        wipe_callbacks=(pull_ctx.wipe,),
                        now_ts=clock(),
                    )
                if derivation_id is not None:
                    assert self.policy_ledger is not None
                    with closing(
                        PolicyGrantLedger(self.policy_ledger.db_path)
                    ) as ledger:
                        ledger.settle_colab_session(
                            session_name,
                            gpu_seconds=wall_sec
                            if attempt_plan.allocated_tier in GPU_TIERS
                            else 0,
                            compute_units=settled_cu,
                            now_ts=clock(),
                        )
                trace.save_session(
                    self.session_ledger.db_path,
                    request.key,
                    shard.shard_id,
                    session_name,
                )
                if accepted and accepted.computation:
                    self._check_computation(accepted, record=True)

        raise GpuAllocationError(
            f"Exhausted {max_attempts} Colab retry attempts for {shard.shard_id}: {last_err}"
        )

    @staticmethod
    def _hosted_request(
        raw_or_compiled: StudyRequestV4 | Mapping[str, Any] | str | bytes,
        now: int,
    ) -> StudyRequestV4:
        if isinstance(raw_or_compiled, StudyRequestV4):
            request = raw_or_compiled
        elif isinstance(raw_or_compiled, Mapping):
            ensure_no_self_authorization(raw_or_compiled)
            request = StudyRequestV4.from_dict(raw_or_compiled)
        else:
            parsed = decode_strict_json(raw_or_compiled)
            ensure_no_self_authorization(parsed)
            request = StudyRequestV4.from_dict(parsed)

        if request.expires_at <= now:
            raise StudyV4Error("Cannot dispatch expired research.v4 plan")
        if request.execution_venue != "hosted_colab":
            raise StudyV4Error("Colab dispatch requires execution_venue=hosted_colab")
        return request

    def dispatch_plan(
        self,
        raw_or_compiled: StudyRequestV4 | Mapping[str, Any] | str | bytes,
        *,
        catalog_envelopes: Mapping[tuple[str, str, str], Envelope] | None = None,
        initial_tier_stock: Mapping[str, bool] | None = None,
        now_ts: int | None = None,
    ) -> DispatchPlanOutcome:
        """Evaluate, arbitrate short leases, dispatch parallel Colab sessions, and merge shards."""
        started = int(time.time())
        now = started if now_ts is None else now_ts

        def clock() -> int:
            return now + max(0, int(time.time()) - started)

        request = self._hosted_request(raw_or_compiled, now)

        projection = DispatchProjection(
            self.projection_root, request, self.session_ledger, self.reaper, clock
        )
        try:
            outcome = self._dispatch_plan(
                request, catalog_envelopes, initial_tier_stock, now, clock, projection
            )
        except BaseException:
            projection.finish(None)
            raise
        projection.finish(outcome)
        return outcome

    def _dispatch_plan(
        self,
        request: StudyRequestV4,
        catalog_envelopes: Mapping[tuple[str, str, str], Envelope] | None,
        initial_tier_stock: Mapping[str, bool] | None,
        now: int,
        clock: Callable[[], int],
        projection: DispatchProjection,
    ) -> DispatchPlanOutcome:
        # 1. Production Health Guard (pauses new Colab allocations without killing active teardown!).
        health = self.health_signal.check_health(now_ts=now)
        if health.should_pause_new_allocations:
            self.reaper.reap_once(
                now_ts=now,
                health_paused_reason=health.reason,
                research_out_transport=self.research_out,
            )
            shards = split_v4_plan_into_shards(request)
            return DispatchPlanOutcome(
                plan_digest=request.key,
                status="paused_production_health_guard",
                route="paused",
                restriction_reason=health.reason,
                total_shards=len(shards),
                completed_shards=0,
                colab_sessions_allocated=0,
                skipped_for_24h_node_shards=(),
                failover_taken_over_shards=(),
                deduplicated_race_receipts=0,
                shard_receipts={},
                result_manifest=None,
            )

        # 2. Envelope License Check & Colab vs Local 24h Node Routing BEFORE Policy Derivation / Colab New.
        envelopes = self._resolve_envelopes(request, catalog_envelopes)
        colab_eligible, restriction_reason = self._check_licenses_and_route(
            request, envelopes, now_ts=now
        )
        max_shards_cap = (
            self.policy_grant.max_parallel_shards
            if self.policy_grant is not None
            else None
        )
        shards = split_v4_plan_into_shards(request, max_shards_override=max_shards_cap)

        if not colab_eligible:
            route_doc = {
                "colab_dispatch_blocked": True,
                "plan_digest": request.key,
                "restriction_reason": restriction_reason,
                "route": "route_to_local_node_only",
                "routed_at": now,
                "schema": ROUTE_RECORD_SCHEMA,
            }
            _put_and_verify_readback(
                self.research_out,
                f"routes/{request.key}.json",
                encode(route_doc),
                immutable=False,
            )
            return DispatchPlanOutcome(
                plan_digest=request.key,
                status="route_to_local_node_only",
                route="route_to_local_node_only",
                restriction_reason=restriction_reason,
                total_shards=len(shards),
                completed_shards=0,
                colab_sessions_allocated=0,
                skipped_for_24h_node_shards=(),
                failover_taken_over_shards=(),
                deduplicated_race_receipts=0,
                shard_receipts={},
                result_manifest=None,
            )

        # Bind the controller-approved program before reserving any budget.
        refused = (
            matrix.admission(self.program, request, len(shards))
            if isinstance(self.program, matrix.MatrixProgram)
            else ()
        )
        if not self.validation_only and (
            self.program is None
            or self.program.plan_digest != request.key
            or self.program.ref not in shards[0].required_refs
            or refused
        ):
            return DispatchPlanOutcome(
                plan_digest=request.key,
                status="program_required",
                route="blocked",
                restriction_reason=",".join(refused) or "missing_or_mismatched_program",
                total_shards=len(shards),
                completed_shards=0,
                colab_sessions_allocated=0,
                skipped_for_24h_node_shards=(),
                failover_taken_over_shards=(),
                deduplicated_race_receipts=0,
                shard_receipts={},
                result_manifest=None,
            )
        if isinstance(self.program, neural.NeuralProgram):
            if len(shards) != request.matrix_mode.max_parallel_shards or (
                request.execution_venue == "local_worker" and not self.simulation
            ):
                raise ColabDispatcherError("unsupported neural route or shard limit")
            from ...data_layer.research_drive_snapshot import _resolve_pinned_manifest

            manifest = _resolve_pinned_manifest(
                self.dev_data_transport, self.program.ref
            )
            self.program.verify_manifest(manifest)
            if manifest.envelope != envelopes[self.program.ref.identity_slot]:
                raise ColabDispatcherError("inconsistent neural input provenance")
        # 3. PolicyGrantLedger Auto-Grant (or manual study-grant.v2 fallback).
        approved, derivation_id, missing_items = self._authorize_plan(
            request, envelopes, now_ts=now
        )
        if not approved:
            return DispatchPlanOutcome(
                plan_digest=request.key,
                status="blocked_policy",
                route="blocked_policy",
                restriction_reason=",".join(missing_items),
                total_shards=len(shards),
                completed_shards=0,
                colab_sessions_allocated=0,
                skipped_for_24h_node_shards=(),
                failover_taken_over_shards=(),
                deduplicated_race_receipts=0,
                shard_receipts={},
                result_manifest=None,
            )

        projection.queued(len(shards), envelopes)

        # 4. Read-Verify-Write Short Lease Arbitration BEFORE calling `colab new`!
        claimed_shards: list[tuple[MatrixShardSpec, ShardLeaseRecord]] = []
        skipped_for_24h: list[str] = []
        failover_shards: list[str] = []

        for shard in shards:
            decision = self.arbitrator.try_claim_shard(
                shard,
                claimant_kind="colab_dispatcher",
                claimant_id=self.dispatcher_id,
                lease_ttl_seconds=self.lease_ttl_seconds,
                plan_expires_at=request.expires_at,
                now_ts=now,
            )
            projection.claimed(decision.winning_lease)
            if decision.acquired:
                assert decision.winning_lease is not None
                claimed_shards.append((shard, decision.winning_lease))
                if decision.failover_from_claimant:
                    failover_shards.append(shard.shard_id)
            elif decision.status in (
                "claimed_by_24h_node",
                "lost_tie_break_to_24h_node",
            ):
                skipped_for_24h.append(shard.shard_id)

        # 5. Multi-Session Parallel Colab GPU Execution bounded by `max_concurrent_sessions`.
        tier_stock_shared = (
            {spec.tier: True for spec in GPU_TIER_CATALOG}
            if initial_tier_stock is None
            else dict(initial_tier_stock)
        )
        tier_lock = threading.RLock()
        allocated_counter = [0]

        if claimed_shards:
            max_workers = max(
                1,
                min(
                    len(claimed_shards),
                    self.session_ledger.max_concurrent_sessions,
                ),
            )

            def execute(shard, lease):
                try:
                    result = self._execute_single_shard(
                        request,
                        shard,
                        tier_stock_shared=tier_stock_shared,
                        tier_lock=tier_lock,
                        allocated_counter=allocated_counter,
                        clock=clock,
                        lease=lease,
                        derivation_id=derivation_id,
                        projection=projection,
                    )
                except BaseException:
                    projection.settled(shard.shard_id, failed=True)
                    raise
                projection.settled(
                    shard.shard_id, completed=isinstance(result, ShardExecutionReceipt)
                )
                if isinstance(result, LeaseArbitrationOutcome) and result.status in (
                    "claimed_by_24h_node",
                    "lost_tie_break_to_24h_node",
                ):
                    with tier_lock:
                        skipped_for_24h.append(shard.shard_id)

            if max_workers == 1:
                for shard, lease in claimed_shards:
                    execute(shard, lease)
            else:
                with ThreadPoolExecutor(max_workers=max_workers) as pool:
                    futures = [
                        pool.submit(execute, shard, lease)
                        for shard, lease in claimed_shards
                    ]
                    for fut in as_completed(futures):
                        fut.result()

        # 6. Idempotent Deduplication & Deterministic Merge across all arrived shard receipts.
        all_receipts = self.arbitrator.list_committed_shard_receipts(request.key)
        if self.program:
            expected = {(s.experiment_id, s.shard_id) for s in shards}
            for rec in all_receipts:
                if (rec.experiment_id, rec.shard_id) in expected:
                    self._check_computation(rec)
        winners, dedup_count, final_manifest = deduplicate_and_merge_shard_receipts(
            request, shards, all_receipts
        )

        if final_manifest is not None:
            if final_manifest.program != (self.program.key if self.program else None):
                raise ColabDispatcherError("report not bound to approved program")
            _put_and_verify_readback(
                self.research_out,
                f"{self.scope}reports/{request.key}.json",
                encode({**final_manifest.to_dict(), "simulated": self.simulation}),
                immutable=final_manifest.purpose == neural.PURPOSE,
            )
            # Sessions are charged once at teardown. Merge is read-only for accounting.
            # Legacy simulated lease checks report their lifecycle only.
            final_status = (
                ("verified_complete" if self.simulation else "validation_complete")
                if self.validation_only
                else (
                    "simulation_complete" if self.simulation else "computation_verified"
                )
            )
        elif skipped_for_24h:
            final_status = "monitoring_24h_node_leases"
        else:
            final_status = "in_progress"

        self.reaper.reap_once(
            now_ts=clock(),
            research_out_transport=self.research_out,
        )

        return DispatchPlanOutcome(
            plan_digest=request.key,
            status=final_status,
            route="validation_only"
            if self.validation_only
            else "simulation"
            if self.simulation
            else "hosted_colab",
            restriction_reason=None,
            total_shards=len(shards),
            completed_shards=len(winners),
            colab_sessions_allocated=allocated_counter[0],
            skipped_for_24h_node_shards=tuple(sorted(skipped_for_24h)),
            failover_taken_over_shards=tuple(sorted(failover_shards)),
            deduplicated_race_receipts=dedup_count,
            shard_receipts=winners,
            result_manifest=final_manifest,
        )

    def poll_research_in_queue(
        self,
        *,
        catalog_envelopes: Mapping[tuple[str, str, str], Envelope] | None = None,
        initial_tier_stock: Mapping[str, bool] | None = None,
        now_ts: int | None = None,
    ) -> tuple[DispatchPlanOutcome, ...]:
        """Discover queued `plans/*.json` in `research-in` and dispatch eligible `research.v4` plans."""
        now = int(time.time()) if now_ts is None else now_ts
        plan_files = [
            p
            for p in sorted(self.research_in.list_files("plans"))
            if p.endswith(".json")
        ]
        outcomes: list[DispatchPlanOutcome] = []
        for rel in plan_files:
            try:
                raw_bytes = self.research_in.get_bytes(rel, max_bytes=65_536)
            except (SnapshotObjectNotFoundError, RemoteSnapshotIntegrityError):
                continue
            try:
                request = self._hosted_request(raw_bytes, now)
            except (ValueError, TypeError, RecursionError, PolicyGrantError):
                # Isolate a bad queue entry, never suppress a dispatch failure.
                continue
            outcomes.append(
                self.dispatch_plan(
                    request,
                    catalog_envelopes=catalog_envelopes,
                    initial_tier_stock=initial_tier_stock,
                    now_ts=now,
                )
            )
        return tuple(outcomes)
