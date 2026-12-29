"""Unified Research Agent Python SDK & CLI with bounded paginated English JSON and zero trading authority."""

import argparse
from collections.abc import Mapping, Sequence
from contextlib import closing, contextmanager
from dataclasses import replace
from decimal import Decimal
from hashlib import sha256
import json
import math
import fcntl
import os
from pathlib import Path
import re
import shutil
import sys
from tempfile import NamedTemporaryFile
import time
from typing import TYPE_CHECKING, Any

from ...core.epoch import unix_nanos
from ...core.object_ref import (
    LOGICAL_CATEGORIES,
    OBJECT_CATEGORY_BY_KIND,
    CatalogIndex,
    Envelope,
    LicensePolicy,
    MutableVersionError,
    ObjectContractError,
    ObjectRef,
    VersionConflictError,
    format_sha256_digest,
)
from ...core.research_dataset import (
    PIT_CLOCKS,
    visible_ts_ns,
    DatasetContractError,
    DatasetLicenseError,
    HoldoutContaminationError,
    PitLookaheadError,
    PrecisionViolationError,
    format_exact_decimal,
)
from ...core.research_plan import check_int, decode, encode
from ...core.study_v4 import (
    RESULT_SCHEMA_V4,
    TASK_TYPES,
    UNIVERSE_KINDS,
    ExpiredStudyPlanError,
    GpuPolicyV4,
    MatrixModeV4,
    MatrixResultManifestV4,
    MissingStudyInputError,
    ObjectiveV4,
    StudyRequestV4,
    StudyV4Error,
    StudyWindowsV4,
    VerificationPolicyV4,
    WindowSpanV4,
    build_synthetic_v4_pair,
    decode_strict_json,
    parse_pinned_object_ref,
    parse_utc_nanos_str,
    validate_v4_submission_context,
)
from ...data_layer.research_drive_snapshot import (
    DriveResearchSnapshotPublisher,
    LocalDirectoryTransport,
    PublishedSnapshotManifest,
    ResearchSnapshotError,
    ResearchSnapshotTransport,
    pull_research_partitions,
)
from ...domain.factor_corr_matrix import FactorCorrelationMatrix
from .publication_access import derived_license as _derived_license
from .study_observations import record_sdk_observations
from ...domain.factor_dag import (
    DagNode,
    FactorDefinitionVersion,
    FactorInputBinding,
    ParameterSpec,
    UniverseScope,
)
from ...domain.matrix_deep_learning import (
    DeepLearningFeatureSeries,
    DeepLearningPanelInput,
    DeepLearningTrainingSpec,
    normalize_neural_architecture,
    train_and_emit_deep_learning_factor,
)
from ...domain.matrix_factor_combination import (
    CombinationConstraints,
    CombinationCostModel,
    FactorCombinationPanelInput,
    FactorCombinationSearchSpec,
    run_factor_combination_search,
)
from ...domain.matrix_factor_correlation import (
    CorrelationTileStore,
    FactorPanelSeriesInput,
    MatrixCorrelationConfig,
    append_factors_to_correlation_matrix,
    compute_sharded_factor_correlation_matrix,
    query_correlation_submatrix,
)
from ...domain.matrix_factor_mining import (
    FactorMiningCandidateSpec,
    MatrixFactorMiningConfig,
    run_batch_factor_mining,
)
from ...domain.model_artifact import (
    LabelSpec,
    ModelArtifact,
    TimeWindow,
)
from .decision_panel import (
    MINUTE_NS,
    PIT_POLICY,
    DecisionPanel,
    check_delay,
    check_panel,
    check_study_clock,
    decision_grid,
    decision_clock,
    decision_delay,
)
from .gpu_capabilities import SimulatedHardwareSpec, probe_gpu_capabilities
from .policy_grant import (
    POLICY_GRANT_SCHEMA,
    PolicyGrantError,
    PolicyGrantLedger,
    PolicyGrantV1,
    ensure_no_self_authorization,
)
from .vram_scheduler import (
    GPU_TIER_CATALOG,
    GpuAllocationError,
    VramScheduler,
    estimate_peak_vram,
)


AGENT_SDK_RESPONSE_SCHEMA = "research-agent-response.v1"
AGENT_QUEUE_SCHEMA = "research-agent-queue.v1"

AGENT_ROLES: tuple[str, ...] = (
    "read_only",
    "drive_inbox_only",
    "controller",
)
MAX_PAGE_LIMIT = 100
DEFAULT_PAGE_LIMIT = 20
_PUBLISHED_NOTICE = (
    "published 表示已登记到本地队列。投递、认领、计算、核验和释放均需单独举证。"
)


if TYPE_CHECKING:
    from .market_inputs import MarketPreparer


def _published_actions(venue: str | None) -> list[str]:
    actions = [_PUBLISHED_NOTICE, "用 track 核对本地状态。"]
    if venue == "local_worker":
        actions.append("获准后由 controller 调用 execute_plan 在本机执行。")
    elif venue == "hosted_colab":
        actions.append(
            "请核对托管调度器的收件与执行回执。SDK 不会代为投递或启动 Colab。"
        )
    return actions


class ResearchAgentSDKError(RuntimeError):
    """Base error for ResearchAgentSDK invariant or lifecycle violations."""


class ReadOnlySideEffectError(ResearchAgentSDKError):
    """Raised if a read-only SDK command mutates queue, inbox, or catalog state."""


class EphemeralCleanupError(ResearchAgentSDKError):
    """Raised if ephemeral execution scratch directory was not cleanly removed prior to indexing."""


def _parse_cursor(cursor: str | None) -> int:
    if cursor is None:
        return 0
    if not isinstance(cursor, str) or not re.fullmatch(
        r"offset:(?:0|[1-9][0-9]{0,8})", cursor
    ):
        raise ValueError(f"Invalid pagination cursor {cursor!r}; expected 'offset:<N>'")
    return int(cursor.split(":", 1)[1])


def _paginate_list(
    items: Sequence[Any], *, limit: int = DEFAULT_PAGE_LIMIT, cursor: str | None = None
) -> tuple[list[Any], dict[str, Any]]:
    check_int(limit, low=1, high=MAX_PAGE_LIMIT)
    offset = _parse_cursor(cursor)
    total = len(items)
    sliced = list(items[offset : offset + limit])
    next_cur = f"offset:{offset + limit}" if offset + limit < total else None
    return (
        sliced,
        {
            "cursor": cursor,
            "limit": limit,
            "next_cursor": next_cur,
            "returned": len(sliced),
            "total": total,
        },
    )


def _sanitize_json_value(val: Any) -> Any:
    """Recursively convert Decimal/tuples into exact JSON-safe strings/lists (zero float)."""
    if isinstance(val, Decimal):
        return format_exact_decimal(val)
    if isinstance(val, float):
        raise PrecisionViolationError(
            f"Float {val!r} forbidden in Agent SDK JSON output"
        )
    if isinstance(val, dict) or isinstance(val, Mapping):
        return {
            str(k): _sanitize_json_value(v)
            for k, v in sorted(val.items(), key=lambda x: str(x[0]))
        }
    if isinstance(val, (list, tuple)):
        return [_sanitize_json_value(x) for x in val]
    return val


def _atomic_write_json(path: Path, payload: Mapping[str, Any]) -> None:
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    raw = encode(_sanitize_json_value(payload))
    with NamedTemporaryFile(
        mode="wb", dir=path.parent, prefix=".tmp-sdk-", delete=False
    ) as handle:
        tmp = Path(handle.name)
        try:
            os.chmod(tmp, 0o600)
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
            os.replace(tmp, path)
        finally:
            tmp.unlink(missing_ok=True)


def _contains_holdout_token(text: str) -> bool:
    return any(seg.lower() == "holdout" for seg in re.split(r"[/._:-]", text) if seg)


def _pinned_bars(req: StudyRequestV4) -> ObjectRef:
    refs = [ref for ref in req.dataset_refs if ref.kind == "dataset_bars"]
    if not refs and req.universe_ref.kind == "dataset_bars":
        return req.universe_ref
    if len(refs) != 1:
        raise StudyV4Error("Specify a single pinned bars dataset")
    return refs[0]


def _kernel_requirements(req: StudyRequestV4) -> None:
    if req.task_type in ("factor_correlation", "factor_combination_search"):
        _pinned_bars(req)
    supported = {
        "factor_mining": {"rank_ic", "ic_ir", "net_return"},
        "factor_correlation": {"matrix_reconstruction"},
        "deep_learning_factor": {"validation_huber_loss"},
        "factor_combination_search": {"net_return", "net_sharpe"},
    }
    if req.objective.primary_metric not in supported[req.task_type]:
        raise StudyV4Error("Unsupported primary metric for task")
    if req.task_type == "deep_learning_factor":
        if not req.dataset_refs:
            raise StudyV4Error("The neural kernel requires a dataset")
        normalize_neural_architecture(
            req.search_space.architecture_id or "mlp_tabular_v1"
        )
    if req.task_type == "factor_mining":
        templates = dict(req.search_space.param_grid).get("dag_template", ())
        if set(templates) - {"cs_rank_pct_change", "winsorized_ema_spread"}:
            raise StudyV4Error("Unsupported mining DAG template")
    if req.task_type == "factor_combination_search":
        n = len(req.factor_refs)
        if (
            not Decimal(req.constraints.min_single_weight) * n
            <= 1
            <= Decimal(req.constraints.max_single_weight) * n
        ):
            raise StudyV4Error("Factor weight bounds cannot sum to one")


class ResearchAgentSDK:
    """Unified read-only exploration and controlled research.v4 queue SDK for Agents."""

    def __init__(
        self,
        workspace_root: Path | str,
        *,
        dev_transport: ResearchSnapshotTransport | None = None,
        policy_grant_path: Path | None = None,
        policy_ledger_path: Path | None = None,
        agent_role: str = "controller",
        read_only_mode: bool = False,
        raise_on_error: bool = False,
    ) -> None:
        if agent_role not in AGENT_ROLES:
            raise ValueError(f"agent_role must be one of {AGENT_ROLES}")
        root = Path(workspace_root)
        if root.is_symlink():
            raise ResearchAgentSDKError("workspace_root cannot be a symlink")
        root.mkdir(mode=0o700, parents=True, exist_ok=True)
        self._root = root.resolve()
        self._agent_role = "read_only" if read_only_mode else agent_role
        self._read_only_mode = bool(read_only_mode or agent_role == "read_only")
        self._raise_on_error = bool(raise_on_error)

        self._dev_dir = self._root / "dev_snapshots"
        self._internal_isolated_sink_dir = self._root / ".isolated_empty_holdout_sink"
        self._objects_dir = self._root / "objects"
        self._inbox_dir = self._root / "inbox" / "drafts"
        self._queue_path = self._root / "queue" / "plans_queue.v1.json"
        self._catalog_path = self._root / "catalog" / "object_catalog.v1.json"
        self._ephemeral_root = self._root / "ephemeral"

        self._dev_transport: ResearchSnapshotTransport = (
            dev_transport
            if dev_transport is not None
            else LocalDirectoryTransport(self._dev_dir, create=True)
        )
        self._policy_grant_path = policy_grant_path
        self._policy_ledger_path = (
            policy_ledger_path
            if policy_ledger_path is not None
            else (self._root / "private_state" / "derived_grants.sqlite")
        )
        if not self._read_only_mode:
            self._sync_dev_snapshots_into_catalog()

    @property
    def workspace_root(self) -> Path:
        return self._root

    @property
    def dev_transport(self) -> ResearchSnapshotTransport:
        return self._dev_transport

    # ------------------------------------------------------------------
    # Internal State, Response Builder & Zero-Mutation Read-Only Guard
    # ------------------------------------------------------------------

    def _response(
        self,
        *,
        command: str,
        ok: bool,
        status: str,
        read_only: bool,
        data: Mapping[str, Any],
        pagination: Mapping[str, Any] | None = None,
        gaps: Sequence[Mapping[str, Any] | str] = (),
        next_actions: Sequence[str] = (),
    ) -> dict[str, Any]:
        page = (
            dict(pagination)
            if pagination is not None
            else {
                "cursor": None,
                "limit": 1,
                "next_cursor": None,
                "returned": 1 if ok else 0,
                "total": 1 if ok else 0,
            }
        )
        return _sanitize_json_value(
            {
                "schema": AGENT_SDK_RESPONSE_SCHEMA,
                "ok": ok,
                "command": command,
                "status": status,
                "read_only": read_only,
                "trading_authority": "none",
                "data": dict(data),
                "pagination": page,
                "gaps": list(gaps),
                "next_actions": list(next_actions),
            }
        )

    def _state_fingerprint(self) -> str:
        """Compute cryptographic digest of queue, inbox, and catalog files for read-only verification."""
        parts: list[bytes] = []
        for target in (self._catalog_path, self._queue_path):
            if target.is_file():
                parts.append(target.name.encode("ascii") + b":" + target.read_bytes())
            else:
                parts.append(target.name.encode("ascii") + b":<absent>")
        if self._inbox_dir.is_dir():
            for p in sorted(self._inbox_dir.glob("*.json")):
                parts.append(p.name.encode("ascii") + b":" + p.read_bytes())
        return sha256(b"\x00".join(parts)).hexdigest()

    @contextmanager
    def _assert_zero_task_mutation(self, command_name: str):
        before = self._state_fingerprint()
        yield
        after = self._state_fingerprint()
        if before != after:
            raise ReadOnlySideEffectError(
                f"Read-only command {command_name!r} mutated workspace state ({before} -> {after})"
            )

    def _load_catalog(self) -> CatalogIndex:
        cat = (
            CatalogIndex.from_manifest_dict(decode(self._catalog_path.read_bytes()))  # type: ignore[arg-type]
            if self._catalog_path.is_file()
            else CatalogIndex()
        )
        # Merge any dev snapshot manifests dynamically in memory (zero disk write on read-only path):
        if self._dev_transport.exists("research-dataset-index.v1.json"):
            raw_idx = decode(
                self._dev_transport.get_bytes("research-dataset-index.v1.json")
            )
            if isinstance(raw_idx, dict) and isinstance(raw_idx.get("datasets"), dict):
                for entry in raw_idx["datasets"].values():
                    if not isinstance(entry, Mapping):
                        continue
                    if entry.get("visibility_partition") != "dev":
                        continue
                    rel = entry.get("manifest_relpath")
                    if isinstance(rel, str) and self._dev_transport.exists(rel):
                        mf = PublishedSnapshotManifest.decode_and_verify(
                            self._dev_transport.get_bytes(rel)
                        )
                        if mf.envelope.visibility_partition == "dev":
                            if cat.get(mf.envelope.ref) is None:
                                cat.register(mf.envelope)
        return cat

    def _save_catalog(self, catalog: CatalogIndex) -> None:
        _atomic_write_json(self._catalog_path, catalog.to_manifest_dict())

    @contextmanager
    def _workspace_lock(self):
        # Only hold this across a short metadata transaction, never a kernel.
        fd = os.open(self._root, os.O_RDONLY | os.O_DIRECTORY)
        try:
            fcntl.flock(fd, fcntl.LOCK_EX)
            yield
        finally:
            os.close(fd)

    def _settle(self, rec, receipt=None, *, now=None):
        grant = rec.get("derived_grant_id")
        if grant and not rec.get("settled"):
            with closing(PolicyGrantLedger(self._policy_ledger_path)) as ledger:
                ledger.settle_charge(
                    grant,
                    actual_gpu_seconds=receipt.wall_seconds
                    if receipt and receipt.allocated_tier != "CPU"
                    else 0,
                    actual_compute_units=receipt.compute_units_charged
                    if receipt
                    else "0",
                    now_ts=now,
                )
            rec["settled"] = True
        if receipt:
            rec["wall_seconds"] = receipt.wall_seconds
            rec["compute_units_charged"] = receipt.compute_units_charged

    def _sync_dev_snapshots_into_catalog(self) -> None:
        with self._workspace_lock():
            cat = self._load_catalog()
            if len(cat) > 0 or self._catalog_path.is_file():
                self._save_catalog(cat)

    def register_envelope(self, envelope: Envelope) -> Envelope:
        """Register a verified dev Envelope into the workspace CatalogIndex."""
        if self._read_only_mode:
            raise PermissionError("Cannot register envelopes in read_only_mode")
        if envelope.visibility_partition != "dev" or _contains_holdout_token(
            envelope.ref.id
        ):
            raise HoldoutContaminationError(
                "Holdout objects can never be registered into the Agent dev catalog"
            )
        with self._workspace_lock():
            cat = self._load_catalog()
            reg = cat.register(envelope)
            self._save_catalog(cat)
            return reg

    def _load_queue(self) -> dict[str, dict[str, Any]]:
        if not self._queue_path.is_file():
            return {}
        parsed = decode(self._queue_path.read_bytes())
        if not isinstance(parsed, dict) or parsed.get("schema") != AGENT_QUEUE_SCHEMA:
            raise ResearchAgentSDKError("Corrupt plans_queue.v1.json")
        plans = parsed.get("plans", {})
        if not isinstance(plans, dict):
            raise ResearchAgentSDKError("Invalid plans map in queue")
        return {str(k): dict(v) for k, v in plans.items()}

    def _save_queue(self, plans: Mapping[str, Mapping[str, Any]]) -> None:
        _atomic_write_json(
            self._queue_path,
            {
                "schema": AGENT_QUEUE_SCHEMA,
                "plans": {k: dict(plans[k]) for k in sorted(plans)},
            },
        )

    def _resolve_ref_input(
        self,
        catalog: CatalogIndex,
        ref_or_kind: ObjectRef | Mapping[str, Any] | str,
        object_id: str | None = None,
        version: int | str | None = None,
    ) -> Envelope:
        if isinstance(ref_or_kind, ObjectRef):
            if _contains_holdout_token(ref_or_kind.id):
                raise HoldoutContaminationError("Holdout ObjectRef is forbidden")
            env = catalog.get(ref_or_kind)
            if env is None:
                raise KeyError(
                    f"Pinned ObjectRef not found: {ref_or_kind.canonical_uri}"
                )
        elif isinstance(ref_or_kind, Mapping):
            pinned = parse_pinned_object_ref(
                ref_or_kind,
                allowed_kinds=tuple(OBJECT_CATEGORY_BY_KIND),
                field_name="object_ref",
            )
            env = catalog.get(pinned)
            if env is None:
                raise KeyError(f"Pinned ObjectRef not found: {pinned.canonical_uri}")
        elif isinstance(ref_or_kind, str) and ref_or_kind.startswith("fertile://"):
            pinned = parse_pinned_object_ref(
                ref_or_kind,
                allowed_kinds=tuple(OBJECT_CATEGORY_BY_KIND),
                field_name="object_ref",
            )
            env = catalog.get(pinned)
            if env is None:
                raise KeyError(f"Pinned ObjectRef not found: {pinned.canonical_uri}")
        else:
            if not isinstance(ref_or_kind, str) or object_id is None or version is None:
                raise ValueError(
                    "Provide an ObjectRef / 'fertile://' URI or explicit (kind, object_id, version)"
                )
            if _contains_holdout_token(object_id):
                raise HoldoutContaminationError(
                    f"Holdout object_id {object_id!r} is forbidden"
                )
            env = catalog.resolve(ref_or_kind, object_id, version)

        if env.visibility_partition != "dev" or _contains_holdout_token(env.ref.id):
            raise HoldoutContaminationError(
                f"Access to Holdout partition object {env.ref.canonical_uri} is forbidden"
            )
        return env

    # ------------------------------------------------------------------
    # 1. Read-Only Commands (Strictly Zero Task Mutation & Zero Trading)
    # ------------------------------------------------------------------

    def catalog(
        self,
        *,
        category: str | None = None,
        kind: str | None = None,
        instrument: str | None = None,
        topic: str | None = None,
        quality_status: str | None = None,
        review_state: str | None = None,
        start_ns: int | None = None,
        end_ns: int | None = None,
        limit: int = DEFAULT_PAGE_LIMIT,
        cursor: str | None = None,
    ) -> dict[str, Any]:
        """Query the 7 logical research categories with cursor pagination (dev-only)."""
        with self._assert_zero_task_mutation("catalog"):
            check_int(limit, low=1, high=MAX_PAGE_LIMIT)
            cat = self._load_catalog()
            page = cat.query(
                kind=kind,
                category=category,
                start_ns=start_ns,
                end_ns=end_ns,
                instrument=instrument,
                topic=topic,
                quality_status=quality_status,
                review_state=review_state,
                visibility_partition="dev",
                limit=limit,
                cursor=cursor,
            )
            cat_counts = {c: 0 for c in LOGICAL_CATEGORIES}
            for env in cat.all_envelopes():
                if env.visibility_partition == "dev":
                    cat_counts[env.ref.category] += 1

            gaps: list[dict[str, Any]] = [
                {"category": c, "gap_code": "empty_category"}
                for c, cnt in cat_counts.items()
                if cnt == 0 and (category is None or category == c)
            ]
            items_out = [
                {
                    "canonical_uri": env.ref.canonical_uri,
                    "category": env.ref.category,
                    "ref": env.ref.to_dict(),
                    "as_of_ns": str(env.as_of_ns),
                    "window_start_ns": (
                        None
                        if env.window_start_ns is None
                        else str(env.window_start_ns)
                    ),
                    "window_end_ns": (
                        None if env.window_end_ns is None else str(env.window_end_ns)
                    ),
                    "instruments": list(env.instruments),
                    "topics": list(env.topics),
                    "quality_status": env.quality_status,
                    "review_state": env.review_state,
                    "license": {
                        "license_id": env.license.license_id,
                        "cross_device": env.license.cross_device,
                        "hosted_colab": env.license.hosted_colab,
                        "derive_allowed": env.license.derive_allowed,
                        "revoked": env.license.revoked,
                    },
                }
                for env in page.items
            ]
            return self._response(
                command="catalog",
                ok=True,
                status="ok",
                read_only=True,
                data={
                    "categories": cat_counts,
                    "items": items_out,
                },
                pagination={
                    "cursor": cursor,
                    "limit": limit,
                    "next_cursor": page.next_cursor,
                    "returned": len(items_out),
                    "total": page.total,
                },
                gaps=gaps,
                next_actions=[
                    "Call resolve(kind, id, version) to pin an immutable ObjectRef.",
                    "Call coverage() to inspect PIT watermarks, licenses, and bar gaps.",
                ],
            )

    def coverage(
        self,
        *,
        category: str | None = None,
        kind: str | None = None,
        limit: int = DEFAULT_PAGE_LIMIT,
        cursor: str | None = None,
    ) -> dict[str, Any]:
        """Report dataset time coverage, PIT watermarks, Colab/cross-device licenses, and gaps."""
        with self._assert_zero_task_mutation("coverage"):
            cat = self._load_catalog()
            manifest_by_slot: dict[tuple[str, str, str], PublishedSnapshotManifest] = {}
            if self._dev_transport.exists("research-dataset-index.v1.json"):
                raw_idx = decode(
                    self._dev_transport.get_bytes("research-dataset-index.v1.json")
                )
                if isinstance(raw_idx, dict) and isinstance(
                    raw_idx.get("datasets"), dict
                ):
                    for rec in raw_idx["datasets"].values():
                        if (
                            isinstance(rec, Mapping)
                            and rec.get("visibility_partition") == "dev"
                            and isinstance(rec.get("manifest_relpath"), str)
                            and self._dev_transport.exists(rec["manifest_relpath"])
                        ):
                            mf = PublishedSnapshotManifest.decode_and_verify(
                                self._dev_transport.get_bytes(rec["manifest_relpath"])
                            )
                            manifest_by_slot[mf.envelope.ref.identity_slot] = mf

            records: list[dict[str, Any]] = []
            gaps: list[dict[str, Any]] = []
            for env in cat.all_envelopes():
                if env.visibility_partition != "dev":
                    continue
                if category is not None and env.ref.category != category:
                    continue
                if kind is not None and env.ref.kind != kind:
                    continue
                mf = manifest_by_slot.get(env.ref.identity_slot)
                gap_summary = dict(mf.gap_summary) if mf is not None else {}
                non_bar_gaps = {
                    k: v
                    for k, v in gap_summary.items()
                    if k not in ("bar", "regular_bar") and v > 0
                }
                if non_bar_gaps:
                    gaps.append(
                        {
                            "ref": env.ref.canonical_uri,
                            "gap_counts": non_bar_gaps,
                        }
                    )
                records.append(
                    {
                        "category": env.ref.category,
                        "ref": env.ref.to_dict(),
                        "canonical_uri": env.ref.canonical_uri,
                        "pit_watermark_as_of_ns": str(env.as_of_ns),
                        "dev_cutoff_ns": (
                            str(mf.dev_cutoff_ns)
                            if mf is not None
                            else str(env.as_of_ns)
                        ),
                        "window_start_ns": (
                            None
                            if env.window_start_ns is None
                            else str(env.window_start_ns)
                        ),
                        "window_end_ns": (
                            None
                            if env.window_end_ns is None
                            else str(env.window_end_ns)
                        ),
                        "partition_count": len(mf.partitions) if mf is not None else 0,
                        "total_rows": (
                            sum(p.row_count for p in mf.partitions)
                            if mf is not None
                            else 0
                        ),
                        "instruments": list(env.instruments),
                        "license": env.license.to_dict(),
                        "gap_summary": gap_summary,
                    }
                )

            tainted = cat.detect_revoked_or_expired_licenses()
            for tref in tainted:
                gaps.append(
                    {
                        "ref": tref.canonical_uri,
                        "gap_code": "license_revoked_or_expired",
                    }
                )

            sliced, page_meta = _paginate_list(records, limit=limit, cursor=cursor)
            return self._response(
                command="coverage",
                ok=True,
                status="ok",
                read_only=True,
                data={"datasets": sliced},
                pagination=page_meta,
                gaps=gaps,
                next_actions=[
                    "Call sample(ref, as_of_ns=...) to inspect bounded PIT dev slices.",
                    "Call template(task_type) to draft a research.v4 study plan.",
                ],
            )

    def resolve(self, kind: str, object_id: str, version: int | str) -> dict[str, Any]:
        """Pin (kind, id, version) to an immutable ObjectRef (forbidding 'latest' or holdout)."""
        with self._assert_zero_task_mutation("resolve"):
            try:
                if _contains_holdout_token(object_id):
                    raise HoldoutContaminationError(
                        f"Holdout object_id {object_id!r} cannot be resolved by Agent SDK"
                    )
                cat = self._load_catalog()
                env = cat.resolve(kind, object_id, version)
                if env.visibility_partition != "dev":
                    raise HoldoutContaminationError(
                        "Holdout visibility_partition cannot be resolved by Agent SDK"
                    )
            except (
                HoldoutContaminationError,
                MutableVersionError,
                ObjectContractError,
                KeyError,
            ) as exc:
                if self._raise_on_error:
                    raise
                err_code = (
                    "holdout_forbidden"
                    if isinstance(exc, HoldoutContaminationError)
                    else "mutable_version_forbidden"
                    if isinstance(exc, MutableVersionError)
                    else "not_found"
                    if isinstance(exc, KeyError)
                    else "invalid_reference"
                )
                return self._response(
                    command="resolve",
                    ok=False,
                    status=err_code,
                    read_only=True,
                    data={"error": str(exc)},
                    next_actions=["Use catalog() to list valid pinned dev versions."],
                )

            return self._response(
                command="resolve",
                ok=True,
                status="ok",
                read_only=True,
                data={
                    "ref": env.ref.to_dict(),
                    "canonical_uri": env.ref.canonical_uri,
                    "category": env.ref.category,
                    "as_of_ns": str(env.as_of_ns),
                    "review_state": env.review_state,
                    "quality_status": env.quality_status,
                    "license": env.license.to_dict(),
                },
                next_actions=[
                    f"Pass {env.ref.canonical_uri} into sample(), lineage(), or a research.v4 plan."
                ],
            )

    def sample(
        self,
        ref_or_kind: ObjectRef | Mapping[str, Any] | str,
        object_id: str | None = None,
        version: int | str | None = None,
        *,
        as_of_ns: int | str,
        clock: str = "public",
        columns: Sequence[str] | None = None,
        start_ns: int | str | None = None,
        end_ns: int | str | None = None,
        symbols: Sequence[str] | None = None,
        block_coords: Sequence[tuple[int, int]] | None = None,
        visibility_partition: str = "dev",
        execution_venue: str = "local_worker",
        limit: int = 25,
        cursor: str | None = None,
    ) -> dict[str, Any]:
        """Sample bounded column/window/symbol/tile slices strictly from dev with first_available_ts_ns <= as_of_ns."""
        with self._assert_zero_task_mutation("sample"):
            check_int(limit, low=1, high=MAX_PAGE_LIMIT)
            cutoff_ns = (
                parse_utc_nanos_str(as_of_ns, field_name="as_of_ns")
                if isinstance(as_of_ns, str)
                else unix_nanos(as_of_ns)
            )
            s_ns = (
                None
                if start_ns is None
                else (
                    parse_utc_nanos_str(start_ns, field_name="start_ns")
                    if isinstance(start_ns, str)
                    else unix_nanos(start_ns)
                )
            )
            e_ns = (
                None
                if end_ns is None
                else (
                    parse_utc_nanos_str(end_ns, field_name="end_ns")
                    if isinstance(end_ns, str)
                    else unix_nanos(end_ns)
                )
            )

            try:
                if (
                    visibility_partition != "dev"
                    or execution_venue == "evaluator_holdout"
                ):
                    raise HoldoutContaminationError(
                        "Agent sample() strictly forbids Holdout partitions and evaluator_holdout venue"
                    )
                if (s_ns is not None and s_ns > cutoff_ns) or (
                    e_ns is not None and e_ns > cutoff_ns
                ):
                    raise PitLookaheadError(
                        f"Requested sample window exceeds PIT cutoff as_of_ns={cutoff_ns}"
                    )

                cat = self._load_catalog()
                env = self._resolve_ref_input(cat, ref_or_kind, object_id, version)

                if clock not in PIT_CLOCKS:
                    raise DatasetContractError("clock must be public or recorded")
                check_panel(env)
                if env.ref.kind == "factor_corr_matrix" and cutoff_ns < env.as_of_ns:
                    raise PitLookaheadError("Correlation was fitted after the decision")
                # Special tile-slice sampling for factor_corr_matrix:
                if env.ref.kind == "factor_corr_matrix":
                    c_dir = self._corr_matrix_dir(env.ref)
                    matrix, store = CorrelationTileStore.from_directory(c_dir)
                    target_refs = matrix.factor_refs[: min(8, len(matrix.factor_refs))]
                    sub = query_correlation_submatrix(matrix, store, target_refs)
                    tile_rows: list[dict[str, Any]] = []
                    for i, r_left in enumerate(sub.requested_factors):
                        for j, r_right in enumerate(sub.requested_factors):
                            if block_coords is not None and (
                                i // matrix.block_size,
                                j // matrix.block_size,
                            ) not in set(block_coords):
                                continue
                            tile_rows.append(
                                {
                                    "left_factor": r_left.id,
                                    "right_factor": r_right.id,
                                    "correlation": (
                                        None
                                        if sub.values[i][j] is None
                                        else format_exact_decimal(sub.values[i][j])
                                    ),
                                    "pair_count": sub.pair_counts[i][j],
                                }
                            )
                    sliced, page_meta = _paginate_list(
                        tile_rows, limit=limit, cursor=cursor
                    )
                    return self._response(
                        command="sample",
                        ok=True,
                        status="ok",
                        read_only=True,
                        data={
                            "ref": env.ref.to_dict(),
                            "as_of_ns": str(cutoff_ns),
                            "touched_tile_coords": [
                                list(c) for c in sub.touched_tile_coords
                            ],
                            "total_matrix_tiles": sub.total_matrix_tiles,
                            "rows": sliced,
                        },
                        pagination=page_meta,
                        next_actions=[
                            "Use lineage() or factors() to inspect factor definitions."
                        ],
                    )

                eff_end_ns = cutoff_ns if e_ns is None else min(e_ns, cutoff_ns)
                req_cols: list[str] | None = None
                user_cols: tuple[str, ...] | None = (
                    None if columns is None else tuple(columns)
                )
                if user_cols is not None:
                    req_cols = list(user_cols)
                    for field in ("first_available_ts_ns", "recorded_ts_ns"):
                        if field not in req_cols:
                            req_cols.append(field)

                pull_res = pull_research_partitions(
                    self._dev_transport,
                    env.ref,
                    execution_venue=execution_venue,
                    at_ns=max(cutoff_ns, env.created_at_ns),
                    columns=req_cols,
                    start_ns=s_ns,
                    end_ns=eff_end_ns,
                    symbols=symbols,
                    block_coords=block_coords,
                )
                projected_cols = user_cols or pull_res.selected_columns
                pit_rows: list[dict[str, Any]] = []
                for row in pull_res.rows:
                    if (
                        visible_ts_ns(
                            row["first_available_ts_ns"], row["recorded_ts_ns"], clock
                        )
                        > cutoff_ns
                    ):
                        continue
                    pit_rows.append({c: row[c] for c in projected_cols})

                sliced, page_meta = _paginate_list(pit_rows, limit=limit, cursor=cursor)
                return self._response(
                    command="sample",
                    ok=True,
                    status="ok",
                    read_only=True,
                    data={
                        "ref": env.ref.to_dict(),
                        "as_of_ns": str(cutoff_ns),
                        "visibility_partition": "dev",
                        "clock": clock,
                        "selected_columns": list(projected_cols),
                        "pulled_partition_ids": list(pull_res.pulled_partition_ids),
                        "skipped_partition_ids": list(pull_res.skipped_partition_ids),
                        "bytes_transferred": pull_res.bytes_transferred,
                        "rows": sliced,
                    },
                    pagination=page_meta,
                    gaps=[
                        {"gap_status": k, "count": v}
                        for k, v in sorted(pull_res.gap_summary.items())
                        if k not in ("bar", "regular_bar") and v > 0
                    ],
                    next_actions=[
                        "Advance cursor to inspect next bounded page or construct a research.v4 plan."
                    ],
                )
            except (
                HoldoutContaminationError,
                PitLookaheadError,
                DatasetLicenseError,
                DatasetContractError,
                ResearchSnapshotError,
                ObjectContractError,
                KeyError,
            ) as exc:
                if self._raise_on_error:
                    raise
                code = (
                    "holdout_forbidden"
                    if isinstance(exc, HoldoutContaminationError)
                    else "pit_lookahead_forbidden"
                    if isinstance(exc, PitLookaheadError)
                    else "license_denied"
                    if isinstance(exc, DatasetLicenseError)
                    else "sample_rejected"
                )
                return self._response(
                    command="sample",
                    ok=False,
                    status=code,
                    read_only=True,
                    data={"error": str(exc)},
                    next_actions=[
                        "Ensure visibility_partition='dev' and window bounds <= as_of_ns."
                    ],
                )

    def factors(
        self,
        *,
        object_id: str | None = None,
        kind: str | None = None,
        review_state: str | None = None,
        limit: int = DEFAULT_PAGE_LIMIT,
        cursor: str | None = None,
    ) -> dict[str, Any]:
        """Inspect factor definitions/DAGs, panels, correlation matrices, and safe model artifacts/cards."""
        with self._assert_zero_task_mutation("factors"):
            cat = self._load_catalog()
            allowed = (
                {kind}
                if kind is not None
                else {
                    "factor_definition",
                    "factor_panel",
                    "factor_corr_matrix",
                    "model_artifact",
                }
            )
            records: list[dict[str, Any]] = []
            for env in cat.all_envelopes():
                if env.visibility_partition != "dev" or env.ref.kind not in allowed:
                    continue
                if object_id is not None and env.ref.id != object_id:
                    continue
                if review_state is not None and env.review_state != review_state:
                    continue

                detail: dict[str, Any] = {}
                if env.ref.kind == "factor_definition":
                    dag_p = self._dag_file(env.ref)
                    if dag_p.is_file():
                        dag = FactorDefinitionVersion.decode_canonical(
                            dag_p.read_bytes()
                        )
                        detail = {
                            "frequency": dag.frequency,
                            "output_node": dag.output_node,
                            "operators": [n.op for n in dag.nodes],
                            "param_specs": [p.to_dict() for p in dag.param_specs],
                        }
                elif env.ref.kind == "factor_corr_matrix":
                    c_dir = self._corr_matrix_dir(env.ref)
                    if (c_dir / "factor-corr-matrix.v1.json").is_file():
                        mat, _ = CorrelationTileStore.from_directory(c_dir)
                        detail = {
                            "method": mat.method,
                            "target": mat.target,
                            "num_factors": mat.num_factors,
                            "block_size": mat.block_size,
                            "num_tiles": len(mat.tiles),
                        }
                elif env.ref.kind == "model_artifact":
                    m_dir = self._model_dir(env.ref)
                    if (m_dir / "model-artifact.v1.json").is_file():
                        art = ModelArtifact.decode_canonical(
                            (m_dir / "model-artifact.v1.json").read_bytes()
                        )
                        card_p = m_dir / "model_card.md"
                        detail = {
                            "architecture_id": art.architecture_id,
                            "weights_format": art.weights_format,
                            "weights_sha256": art.weights_sha256,
                            "emitted_factor_ref": art.emitted_factor_ref.to_dict(),
                            "evaluation_summary": art.evaluation_summary.to_dict(),
                            "model_card_markdown": (
                                card_p.read_text(encoding="utf-8")
                                if card_p.is_file()
                                else None
                            ),
                        }

                records.append(
                    {
                        "ref": env.ref.to_dict(),
                        "canonical_uri": env.ref.canonical_uri,
                        "review_state": env.review_state,
                        "trading_enabled": False,
                        "as_of_ns": str(env.as_of_ns),
                        "dependencies_count": len(env.dependencies),
                        "outputs_count": len(env.outputs),
                        "detail": detail,
                    }
                )

            sliced, page_meta = _paginate_list(records, limit=limit, cursor=cursor)
            return self._response(
                command="factors",
                ok=True,
                status="ok",
                read_only=True,
                data={"items": sliced},
                pagination=page_meta,
                next_actions=[
                    "Call lineage(ref) to traverse upstream dependencies and downstream consumers."
                ],
            )

    def lineage(
        self,
        ref_or_kind: ObjectRef | Mapping[str, Any] | str,
        object_id: str | None = None,
        version: int | str | None = None,
        *,
        direction: str = "both",
        transitive: bool = True,
        limit: int = 50,
        cursor: str | None = None,
    ) -> dict[str, Any]:
        """Traverse forward upstream dependencies and reverse downstream consumers in CatalogIndex."""
        with self._assert_zero_task_mutation("lineage"):
            if direction not in ("forward", "reverse", "both"):
                raise ValueError("direction must be 'forward', 'reverse', or 'both'")
            cat = self._load_catalog()
            env = self._resolve_ref_input(cat, ref_or_kind, object_id, version)
            deps = (
                cat.forward_dependencies(env.ref, transitive=transitive)
                if direction in ("forward", "both")
                else ()
            )
            cons = (
                cat.reverse_consumers(env.ref, transitive=transitive)
                if direction in ("reverse", "both")
                else ()
            )
            edges = [
                {
                    "relation": "dependency",
                    "ref": r.to_dict(),
                    "canonical_uri": r.canonical_uri,
                }
                for r in deps
            ] + [
                {
                    "relation": "consumer",
                    "ref": r.to_dict(),
                    "canonical_uri": r.canonical_uri,
                }
                for r in cons
            ]
            sliced, page_meta = _paginate_list(edges, limit=limit, cursor=cursor)
            tainted = {
                r.identity_slot for r in cat.detect_revoked_or_expired_licenses()
            }
            return self._response(
                command="lineage",
                ok=True,
                status="ok",
                read_only=True,
                data={
                    "target_ref": env.ref.to_dict(),
                    "transitive": transitive,
                    "license_tainted": env.ref.identity_slot in tainted,
                    "dependencies": [r.to_dict() for r in deps],
                    "consumers": [r.to_dict() for r in cons],
                    "edges": sliced,
                },
                pagination=page_meta,
                next_actions=[
                    "Verify all consumers before retiring or superseding a correlation matrix or dataset."
                ],
            )

    def capacity(
        self,
        *,
        now_ts: int | None = None,
        simulated_spec: SimulatedHardwareSpec | None = None,
    ) -> dict[str, Any]:
        """Report Colab policy quota, cost-ordered GPU tiers, active sessions, and 24h node capability."""
        with self._assert_zero_task_mutation("capacity"):
            now = int(time.time()) if now_ts is None else now_ts
            spec = (
                simulated_spec
                if simulated_spec is not None
                else SimulatedHardwareSpec()
            )
            node_cap = probe_gpu_capabilities(
                self._root,
                node_id="local-24h-research-node",
                grant_path=self._policy_grant_path,
                ledger_db_path=(
                    self._policy_ledger_path
                    if self._policy_ledger_path.exists()
                    else None
                ),
                simulated_spec=spec,
                now_ts=now,
            )

            quota_info: dict[str, Any] = {
                "policy_configured": False,
                "grant_status": node_cap.grant_status,
                "allowed_gpu_tiers": [t.tier for t in GPU_TIER_CATALOG],
                "active_sessions": 0,
                "max_concurrent_sessions": 0,
                "remaining_daily_gpu_seconds": 0,
                "remaining_daily_compute_units": "0",
            }
            if (
                self._policy_grant_path is not None
                and self._policy_grant_path.is_file()
            ):
                raw_pol = decode_strict_json(self._policy_grant_path.read_bytes())
                if raw_pol.get("schema") == POLICY_GRANT_SCHEMA:
                    pol = PolicyGrantV1.from_dict(raw_pol)
                    used_gpu = 0
                    used_cu = Decimal("0")
                    active_sess = 0
                    if self._policy_ledger_path.is_file():
                        with closing(
                            PolicyGrantLedger(self._policy_ledger_path)
                        ) as led:
                            used_gpu, used_cu, active_sess = led.rolling_usage(
                                pol.policy_id, now_ts=now
                            )
                    rem_cu = max(Decimal("0"), pol.max_daily_cu_decimal - used_cu)
                    quota_info = {
                        "policy_configured": True,
                        "policy_id": pol.policy_id,
                        "grant_status": node_cap.grant_status,
                        "allowed_gpu_tiers": list(pol.allowed_gpu_tiers),
                        "active_sessions": active_sess,
                        "max_concurrent_sessions": pol.max_concurrent_sessions,
                        "remaining_daily_gpu_seconds": max(
                            0, pol.max_daily_gpu_seconds - used_gpu
                        ),
                        "remaining_daily_compute_units": format_exact_decimal(rem_cu),
                    }

            tiers_table = [
                {
                    "tier": t.tier,
                    "usable_vram_mb": t.usable_vram_mb,
                    "total_vram_mb": t.total_vram_mb,
                    "cu_per_hour": format_exact_decimal(t.cu_per_hour),
                    "compute_capability": t.compute_capability,
                }
                for t in GPU_TIER_CATALOG
            ]
            return self._response(
                command="capacity",
                ok=True,
                status="ok",
                read_only=True,
                data={
                    "colab_and_policy_quota": quota_info,
                    "candidate_gpu_tiers": tiers_table,
                    "research_node": node_cap.to_dict(),
                },
                next_actions=[
                    "Call estimate(plan) to project peak VRAM and CU burn against available tiers."
                ],
            )

    def template(
        self,
        task_type: str,
        *,
        research_id: str | None = None,
        request_id: str | None = None,
        execution_venue: str = "local_worker",
        universe_ref: ObjectRef | None = None,
        dataset_refs: Sequence[ObjectRef] = (),
        factor_refs: Sequence[ObjectRef] = (),
        corr_matrix_refs: Sequence[ObjectRef] = (),
        model_refs: Sequence[ObjectRef] = (),
        expires_at: int = 4_102_444_800,
        clock: str = "public",
        decision_delay_ns: int = 0,
    ) -> dict[str, Any]:
        """Generate a valid ready-to-customize research.v4 JSON plan template for any of the 4 task types."""
        with self._assert_zero_task_mutation("template"):
            check_delay(decision_delay_ns)
            if task_type not in TASK_TYPES:
                raise StudyV4Error(f"task_type must be one of {TASK_TYPES}")
            base_req, _, _ = build_synthetic_v4_pair(task_type, expires_at=expires_at)
            cat = self._load_catalog()

            # Auto-populate from workspace dev catalog if caller didn't pass explicit refs:
            u_ref = universe_ref
            ds_refs = tuple(dataset_refs)
            f_refs = tuple(factor_refs)
            c_refs = tuple(corr_matrix_refs)
            m_refs = tuple(model_refs)

            dev_envs = [
                e for e in cat.all_envelopes() if e.visibility_partition == "dev"
            ]
            if not ds_refs:
                bars_envs = [e for e in dev_envs if e.ref.kind == "dataset_bars"]
                if bars_envs:
                    ds_refs = (bars_envs[-1].ref,)
            if u_ref is None:
                u_envs = [e for e in dev_envs if e.ref.kind in UNIVERSE_KINDS]
                if ds_refs:
                    u_ref = ds_refs[0]
                elif u_envs:
                    u_ref = u_envs[-1].ref
                else:
                    u_ref = base_req.universe_ref

            if not f_refs and task_type != "factor_mining":
                f_envs = [e for e in dev_envs if e.ref.kind == "factor_panel"]
                if len(f_envs) >= 2:
                    f_refs = tuple(e.ref for e in f_envs)
                elif f_envs and task_type == "deep_learning_factor":
                    f_refs = tuple(e.ref for e in f_envs)
            if not c_refs and task_type == "factor_combination_search":
                c_envs = [e for e in dev_envs if e.ref.kind == "factor_corr_matrix"]
                if c_envs:
                    c_refs = (c_envs[-1].ref,)

            # Align windows and tensor shape when workspace dataset bars are available:
            windows = base_req.windows
            as_of_ns = base_req.as_of_ns
            matrix_mode = base_req.matrix_mode
            gpu_policy = base_req.gpu_policy
            compute = base_req.compute
            cpu_fallback = base_req.cpu_fallback

            if ds_refs and cat.get(ds_refs[0]) is not None:
                ds_env = cat.get(ds_refs[0])
                assert ds_env is not None
                if (
                    ds_env.window_start_ns is not None
                    and ds_env.window_end_ns is not None
                ):
                    as_of_ns = str(ds_env.as_of_ns)
                    windows, t_bars, n_assets = self._derive_windows_from_dataset(
                        ds_env,
                        task_type=task_type,
                        clock=clock,
                        delay_ns=decision_delay_ns,
                    )
                    f_dim = max(2, len(f_refs) if f_refs else 4)
                    if task_type == "factor_correlation":
                        b_side = min(f_dim, 4)
                        matrix_mode = MatrixModeV4(
                            layout="symmetric_tiles",
                            tensor_shape=(t_bars, n_assets, f_dim),
                            block_shape=(b_side, b_side),
                            max_parallel_shards=min(2, b_side),
                            compute_dtype="float64",
                            verification_policy=base_req.matrix_mode.verification_policy,
                        )
                        compute = "prefer_gpu"
                        cpu_fallback = True
                        gpu_policy = GpuPolicyV4(
                            estimated_vram_mb=1024,
                            preferred_tiers=("T4", "L4"),
                            allow_chunk_downsize=False,
                            min_block_shape=(b_side, b_side),
                        )
                    else:
                        b_r = min(t_bars, 16)
                        b_c = min(max(n_assets, f_dim), 8)
                        if task_type == "factor_mining":
                            compute = "cpu"
                            cpu_fallback = False
                            matrix_mode = MatrixModeV4(
                                layout="panel_chunked",
                                tensor_shape=(t_bars, n_assets, f_dim),
                                block_shape=(b_r, b_c),
                                max_parallel_shards=2,
                                compute_dtype="decimal_exact",
                                verification_policy=VerificationPolicyV4(
                                    mode="exact_decimal",
                                    abs_tol="0",
                                    rel_tol="0",
                                    spotcheck_fraction="1",
                                    deterministic_seed=42,
                                ),
                            )
                            gpu_policy = GpuPolicyV4(
                                estimated_vram_mb=0,
                                preferred_tiers=(),
                                allow_chunk_downsize=False,
                                min_block_shape=(b_r, b_c),
                            )
                        else:
                            compute = "prefer_gpu"
                            cpu_fallback = True
                            matrix_mode = MatrixModeV4(
                                layout=(
                                    "time_major"
                                    if task_type == "deep_learning_factor"
                                    else "asset_major"
                                ),
                                tensor_shape=(t_bars, n_assets, f_dim),
                                block_shape=(b_r, b_c),
                                max_parallel_shards=2,
                                compute_dtype=(
                                    "float32"
                                    if task_type == "deep_learning_factor"
                                    else "float64"
                                ),
                                verification_policy=VerificationPolicyV4(
                                    mode="seeded_cpu_spotcheck",
                                    abs_tol="0.001",
                                    rel_tol="0.01",
                                    spotcheck_fraction="0.25",
                                    deterministic_seed=101,
                                ),
                            )
                            gpu_policy = GpuPolicyV4(
                                estimated_vram_mb=2048,
                                preferred_tiers=("T4", "L4"),
                                allow_chunk_downsize=False,
                                min_block_shape=(b_r, b_c),
                            )

            # Ensure single-asset panels don't default to rank_ic objective:
            objective = base_req.objective
            if matrix_mode.tensor_shape[1] == 1 and objective.primary_metric in (
                "rank_ic",
                "ic_ir",
            ):
                objective = ObjectiveV4(
                    primary_metric="net_return",
                    direction="maximize",
                    min_accept_threshold="0.0",
                    weights=(("net_return", "1.0"),),
                )

            if clock not in PIT_CLOCKS:
                raise StudyV4Error("Invalid PIT clock")
            parameters = (
                *base_req.search_space.param_grid,
                ("pit_clock", (clock,)),
                ("decision_delay_ns", (str(decision_delay_ns),)),
            )
            if task_type == "factor_mining":
                parameters += (("factor_axis", ("initial",)),)
            built = replace(
                base_req,
                search_space=replace(base_req.search_space, param_grid=parameters),
                request_id=request_id or base_req.request_id,
                research_id=research_id or base_req.research_id,
                as_of_ns=as_of_ns,
                execution_venue=execution_venue,
                universe_ref=u_ref,
                dataset_refs=ds_refs if ds_refs else base_req.dataset_refs,
                factor_refs=f_refs if f_refs else base_req.factor_refs,
                corr_matrix_refs=(
                    c_refs
                    if c_refs
                    else (base_req.corr_matrix_refs if not ds_refs else ())
                ),
                model_refs=m_refs,
                windows=windows,
                objective=objective,
                matrix_mode=matrix_mode,
                compute=compute,
                cpu_fallback=cpu_fallback,
                gpu_policy=gpu_policy,
            )
            compiled = StudyRequestV4.from_dict(built.to_canonical_dict())
            return self._response(
                command="template",
                ok=True,
                status="ok",
                read_only=True,
                data={
                    "task_type": task_type,
                    "digest": compiled.key,
                    "plan": compiled.to_canonical_dict(),
                },
                next_actions=[
                    "Customize search_space or constraints, then call estimate(plan) and validate(plan)."
                ],
            )

    def estimate(
        self,
        plan_or_json: StudyRequestV4 | Mapping[str, Any] | str | bytes,
        *,
        tier_stock: Mapping[str, bool] | None = None,
    ) -> dict[str, Any]:
        """Estimate peak VRAM, recommended GPU tier, shard count, runtime, and Compute Unit cost."""
        with self._assert_zero_task_mutation("estimate"):
            req = self._coerce_request(plan_or_json)
            model_params = 4_096 if req.task_type == "deep_learning_factor" else 0
            opt_states = 2 if req.task_type == "deep_learning_factor" else 0
            vram_est = estimate_peak_vram(
                tensor_shape=req.matrix_mode.tensor_shape,
                block_shape=req.matrix_mode.block_shape,
                compute_dtype=req.matrix_mode.compute_dtype,
                model_params=model_params,
                batch_size=req.search_space.batch_size,
                optimizer_states=opt_states,
                cuda_context_reserve_mb=(
                    0 if req.compute in ("cpu", "data_local") else 512
                ),
            )
            sched = VramScheduler()
            alloc = sched.schedule(
                req,
                tier_stock=tier_stock,
                model_params=model_params,
                optimizer_states=opt_states,
            )
            candidates = (
                []
                if req.compute in ("cpu", "data_local")
                else [
                    t.tier
                    for t in sched.candidate_tiers_for(
                        req, base_vram_mb=alloc.estimated_vram_mb
                    )
                ]
            )
            est_seconds = min(
                req.budget.max_wall_seconds,
                max(
                    5,
                    (
                        req.matrix_mode.tensor_shape[0]
                        * req.matrix_mode.tensor_shape[1]
                        * max(1, req.search_space.trials)
                    )
                    // 5_000
                    + 5,
                ),
            )
            receipt_preview = alloc.finalize_receipt(
                peak_vram_mb=(
                    0 if alloc.allocated_tier == "CPU" else alloc.estimated_vram_mb
                ),
                wall_seconds=est_seconds,
            )
            return self._response(
                command="estimate",
                ok=True,
                status="ok",
                read_only=True,
                data={
                    "request_digest": req.key,
                    "task_type": req.task_type,
                    "shard_count": req.matrix_mode.max_parallel_shards,
                    "rounds": req.rounds,
                    "allocated_tier": alloc.allocated_tier,
                    "candidate_gpu_tiers": candidates,
                    "vram_breakdown": vram_est.to_dict(),
                    "scheduled_estimated_vram_mb": alloc.estimated_vram_mb,
                    "estimated_wall_seconds": est_seconds,
                    "estimated_compute_units": receipt_preview.compute_units_charged,
                    "max_budget_compute_units": req.budget.max_compute_units,
                    "degradation_reason": alloc.degradation_reason,
                },
                next_actions=[
                    "Call validate(plan) to verify licenses, PIT bounds, and catalog inputs."
                ],
            )

    def validate(
        self,
        plan_or_json: StudyRequestV4 | Mapping[str, Any] | str | bytes,
        *,
        submitter: str = "research_orchestrator",
        now_ts: int | None = None,
    ) -> dict[str, Any]:
        """Compile and validate a research.v4 plan against CatalogIndex, licenses, PIT cutoffs, and policy bounds."""
        with self._assert_zero_task_mutation("validate"):
            now = int(time.time()) if now_ts is None else now_ts
            try:
                raw_dict = self._coerce_raw_dict(plan_or_json)
                ensure_no_self_authorization(raw_dict)
                req = StudyRequestV4.compile(encode(raw_dict), now_ts=now)
                cat = self._load_catalog()
                cat_map = {e.ref.identity_slot: e for e in cat.all_envelopes()}
                _kernel_requirements(req)
                validate_v4_submission_context(
                    req, catalog_envelopes=cat_map, now_ts=now
                )

                check_study_clock(req, cat)
                policy_checked = False
                if (
                    self._policy_grant_path is not None
                    and self._policy_grant_path.is_file()
                ):
                    raw_pol = decode_strict_json(self._policy_grant_path.read_bytes())
                    pol = PolicyGrantV1.from_dict(raw_pol)
                    if submitter not in pol.trusted_submitters:
                        raise PolicyGrantError(
                            f"Untrusted submitter {submitter!r} for policy {pol.policy_id!r}"
                        )
                    if req.task_type not in pol.allowed_task_types:
                        raise PolicyGrantError(
                            f"task_type {req.task_type!r} not permitted by policy"
                        )
                    if req.budget.max_wall_seconds > pol.max_study_wall_seconds:
                        raise PolicyGrantError(
                            "Plan max_wall_seconds exceeds policy ceiling"
                        )
                    policy_checked = True

                return self._response(
                    command="validate",
                    ok=True,
                    status="valid",
                    read_only=True,
                    data={
                        "valid": True,
                        "digest": req.key,
                        "preview": req.preview(now_ts=now),
                        "checked_input_refs": [
                            r.canonical_uri for r in req.all_input_refs()
                        ],
                        "policy_checked": policy_checked,
                    },
                    next_actions=[
                        "Call submit(plan, mode='draft') or submit(plan, mode='publish') to enqueue."
                    ],
                )
            except (
                HoldoutContaminationError,
                PitLookaheadError,
                DatasetLicenseError,
                ExpiredStudyPlanError,
                MissingStudyInputError,
                VersionConflictError,
                MutableVersionError,
                PolicyGrantError,
                PrecisionViolationError,
                StudyV4Error,
                ObjectContractError,
            ) as exc:
                if self._raise_on_error:
                    raise
                return self._response(
                    command="validate",
                    ok=False,
                    status="validation_failed",
                    read_only=True,
                    data={
                        "valid": False,
                        "error_type": type(exc).__name__,
                        "error": str(exc),
                    },
                    next_actions=[
                        "Fix invalid ObjectRef, license, PIT cutoff, or policy violation and re-run validate()."
                    ],
                )

    def results(
        self,
        request_id_or_digest: str | None = None,
        *,
        corr_factor_refs: Sequence[ObjectRef] | None = None,
        limit: int = 50,
        cursor: str | None = None,
    ) -> dict[str, Any]:
        """Fetch verified receipts, trial tables, correlation slices, model summaries, and English Markdown reports."""
        with self._assert_zero_task_mutation("results"):
            queue = self._load_queue()
            if request_id_or_digest is None:
                completed = [
                    rec
                    for rec in queue.values()
                    if rec.get("lifecycle_stage") == "verified_complete"
                ]
                completed.sort(key=lambda r: str(r.get("request_id", "")))
                sliced, page_meta = _paginate_list(
                    completed, limit=limit, cursor=cursor
                )
                return self._response(
                    command="results",
                    ok=True,
                    status="ok",
                    read_only=True,
                    data={"completed_studies": sliced},
                    pagination=page_meta,
                    next_actions=[
                        "Pass request_id_or_digest to fetch trial tables and Markdown reports, or call reuse()."
                    ],
                )

            rec = self._find_plan_record(queue, request_id_or_digest)
            if rec is None or rec.get("lifecycle_stage") != "verified_complete":
                return self._response(
                    command="results",
                    ok=False,
                    status="results_not_ready",
                    read_only=True,
                    data={
                        "requested": request_id_or_digest,
                        "lifecycle_stage": (
                            None if rec is None else rec.get("lifecycle_stage")
                        ),
                    },
                    next_actions=["Call track() to inspect the local queue first."],
                )

            run_dir = self._run_artifact_dir(str(rec["digest"]))
            trials_raw: list[dict[str, Any]] = []
            trials_path = run_dir / "trials.json"
            if trials_path.is_file():
                loaded_t = decode(trials_path.read_bytes())
                if isinstance(loaded_t, list):
                    trials_raw = loaded_t
            sliced_trials, page_meta = _paginate_list(
                trials_raw, limit=limit, cursor=cursor
            )

            report_md = (
                (run_dir / "report.md").read_text(encoding="utf-8")
                if (run_dir / "report.md").is_file()
                else ""
            )
            extra_summary: dict[str, Any] = {}
            if (run_dir / "summary.json").is_file():
                loaded_s = decode((run_dir / "summary.json").read_bytes())
                if isinstance(loaded_s, dict):
                    extra_summary = loaded_s

            corr_slice: dict[str, Any] | None = None
            for ref_dict in rec.get("result_manifest", {}).get("emitted_refs", []):
                if (
                    isinstance(ref_dict, Mapping)
                    and ref_dict.get("kind") == "factor_corr_matrix"
                ):
                    c_ref = ObjectRef.from_dict(ref_dict)
                    c_dir = self._corr_matrix_dir(c_ref)
                    if (c_dir / "factor-corr-matrix.v1.json").is_file():
                        mat, store = CorrelationTileStore.from_directory(c_dir)
                        q_refs = (
                            tuple(corr_factor_refs)
                            if corr_factor_refs
                            else mat.factor_refs
                        )
                        sub = query_correlation_submatrix(mat, store, q_refs)
                        corr_slice = {
                            "matrix_ref": c_ref.to_dict(),
                            "factor_ids": [r.id for r in sub.requested_factors],
                            "touched_tile_coords": [
                                list(c) for c in sub.touched_tile_coords
                            ],
                            "values": [
                                [
                                    None if v is None else format_exact_decimal(v)
                                    for v in row
                                ]
                                for row in sub.values
                            ],
                        }

            return self._response(
                command="results",
                ok=True,
                status="ok",
                read_only=True,
                data={
                    "request_id": rec["request_id"],
                    "research_id": rec["research_id"],
                    "request_digest": rec["digest"],
                    "lifecycle_stage": rec["lifecycle_stage"],
                    "result_manifest": rec["result_manifest"],
                    "pit_recompute_required": rec.get("pit_policy") != PIT_POLICY,
                    "trials": sliced_trials,
                    "summary": extra_summary,
                    "correlation_slice": corr_slice,
                    "report_markdown": report_md,
                },
                pagination=page_meta,
                next_actions=[
                    "Call reuse(request_id, next_task_type=...) to build a follow-up study referencing emitted ObjectRefs."
                ],
            )

    # ------------------------------------------------------------------
    # 2. Controlled Research-Queue Lifecycle Commands (Zero Trading!)
    # ------------------------------------------------------------------

    def submit(
        self,
        plan_or_json: StudyRequestV4 | Mapping[str, Any] | str | bytes | None = None,
        *,
        draft_id: str | None = None,
        market_preparer: "MarketPreparer | None" = None,
        mode: str = "publish",
        submitter: str = "research_orchestrator",
        now_ts: int | None = None,
    ) -> dict[str, Any]:
        """Write a versioned draft to inbox (Drive-only Agent) or validate, register & publish (receiver)."""
        if self._read_only_mode:
            return self._response(
                command="submit",
                ok=False,
                status="read_only_mode_enforced",
                read_only=False,
                data={"error": "SDK instance is locked in read_only_mode"},
            )
        if mode not in ("draft", "publish"):
            raise ValueError("submit mode must be 'draft' or 'publish'")
        if mode == "publish" and self._agent_role == "drive_inbox_only":
            return self._response(
                command="submit",
                ok=False,
                status="publisher_authority_required",
                read_only=False,
                data={
                    "error": "drive_inbox_only role may only submit mode='draft' to the approved inbox"
                },
                next_actions=[
                    "Call submit(plan, mode='draft') and let the trusted receiver publish it."
                ],
            )

        now = int(time.time()) if now_ts is None else now_ts
        if draft_id is not None and plan_or_json is None:
            draft_file = self._find_inbox_draft_file(draft_id)
            raw_dict = decode_strict_json(draft_file.read_bytes())
        elif plan_or_json is not None:
            raw_dict = self._coerce_raw_dict(plan_or_json)
        else:
            raise ValueError("Provide either plan_or_json or draft_id")

        ensure_no_self_authorization(raw_dict)
        market_status = {}
        if "market_requirements" in raw_dict:
            if self._agent_role != "controller" or market_preparer is None:
                raise ResearchAgentSDKError(
                    "Only a trusted controller can prepare market requirements"
                )
            prepared = market_preparer.prepare(raw_dict)
            if prepared.plan is None:
                return self._response(
                    command="submit",
                    ok=False,
                    status="market_" + prepared.status["state"],
                    read_only=False,
                    data=prepared.status,
                )
            market_status = {"market_coverage": prepared.status}
            raw_dict = prepared.plan.to_canonical_dict()
        req = StudyRequestV4.compile(encode(raw_dict), now_ts=now)

        with self._workspace_lock():
            self._inbox_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
            draft_filename = f"{req.request_id}_v{req.version}_{req.key[:12]}.json"
            draft_path = self._inbox_dir / draft_filename
            if not draft_path.exists():
                _atomic_write_json(draft_path, req.to_canonical_dict())

            queue = self._load_queue()
            existing = queue.get(req.key)

            if existing and existing["lifecycle_stage"] != "draft":
                return self._response(
                    command="submit",
                    ok=True,
                    status=existing["lifecycle_stage"],
                    read_only=False,
                    data=self._summarize_queue_record(existing),
                )
            if mode == "draft":
                if existing is None:
                    queue[req.key] = {
                        "digest": req.key,
                        "request_id": req.request_id,
                        "research_id": req.research_id,
                        "version": req.version,
                        "task_type": req.task_type,
                        "lifecycle_stage": "draft",
                        "submitter": submitter,
                        "draft_relpath": f"inbox/drafts/{draft_filename}",
                        "canonical_plan": req.to_canonical_dict(),
                        "attempts_used": 0,
                        "max_attempts": req.limit,
                        "completed_shards": 0,
                        "total_shards": req.matrix_mode.max_parallel_shards,
                        "controls": [],
                        "result_manifest": None,
                    }
                    self._save_queue(queue)
                return self._response(
                    command="submit",
                    ok=True,
                    status="draft_staged",
                    read_only=False,
                    data={
                        **market_status,
                        "digest": req.key,
                        "request_id": req.request_id,
                        "lifecycle_stage": "draft",
                        "draft_relpath": f"inbox/drafts/{draft_filename}",
                    },
                    next_actions=[
                        f"Trusted receiver should call submit(draft_id={req.request_id!r}, mode='publish')."
                    ],
                )

            # Trusted receiver/publisher validation, registration & publication:
            cat = self._load_catalog()
            cat_map = {e.ref.identity_slot: e for e in cat.all_envelopes()}
            _kernel_requirements(req)
            validate_v4_submission_context(req, catalog_envelopes=cat_map, now_ts=now)

            check_study_clock(req, cat)
            plan_ref = ObjectRef(
                kind="study_plan",
                id=f"plans/{req.research_id}/{req.request_id}",
                version=req.version,
                digest=format_sha256_digest(req.key),
            )
            cutoff_ns = parse_utc_nanos_str(req.as_of_ns, field_name="as_of_ns")
            plan_env = Envelope(
                ref=plan_ref,
                source="research_agent_publisher",
                created_at_ns=cutoff_ns,
                as_of_ns=cutoff_ns,
                license=_derived_license(
                    cat,
                    req.all_input_refs(),
                    hosted=req.execution_venue == "hosted_colab",
                ),
                visibility_partition="dev",
                quality_status="verified",
                review_state="research_only",
                dependencies=req.all_input_refs(),
                topics=("study_plan", req.task_type),
            )
            cat.register(plan_env)
            derived_grant_id: str | None = None
            if (
                self._policy_grant_path is not None
                and self._policy_grant_path.is_file()
            ):
                pol = PolicyGrantV1.from_dict(
                    decode_strict_json(self._policy_grant_path.read_bytes())
                )
                with closing(PolicyGrantLedger(self._policy_ledger_path)) as ledger:
                    auth_res = ledger.evaluate_and_derive(
                        pol,
                        req,
                        purpose="publish",
                        submitter=submitter,
                        catalog_envelopes=cat_map,
                        now_ts=now,
                    )
                    if not auth_res.approved:
                        raise PolicyGrantError(
                            "Policy grant denied: " + ", ".join(auth_res.missing_items),
                            missing_items=auth_res.missing_items,
                        )
                    derived_grant_id = auth_res.derivation_id

            self._save_catalog(cat)

            queue[req.key] = {
                "digest": req.key,
                "request_id": req.request_id,
                "research_id": req.research_id,
                "version": req.version,
                "task_type": req.task_type,
                "lifecycle_stage": "published",
                "lifecycle_history": ["draft", "registered", "published"],
                "stage_timestamps": {"registered": now, "published": now},
                "submitter": submitter,
                "derived_grant_id": derived_grant_id,
                "plan_object_ref": plan_ref.to_dict(),
                "canonical_plan": req.to_canonical_dict(),
                "attempts_used": 0
                if existing is None
                else int(existing["attempts_used"]),
                "max_attempts": req.limit,
                "completed_shards": 0,
                "total_shards": req.matrix_mode.max_parallel_shards,
                "controls": []
                if existing is None
                else list(existing.get("controls", [])),
                "result_manifest": None,
            }
            self._save_queue(queue)

            return self._response(
                command="submit",
                ok=True,
                status="published",
                read_only=False,
                data={
                    "digest": req.key,
                    "request_id": req.request_id,
                    "research_id": req.research_id,
                    "lifecycle_stage": "published",
                    **market_status,
                    "plan_object_ref": plan_ref.to_dict(),
                    "derived_grant_id": derived_grant_id,
                },
                next_actions=_published_actions(req.execution_venue),
            )

    def track(
        self,
        request_id_or_digest: str | None = None,
        *,
        limit: int = DEFAULT_PAGE_LIMIT,
        cursor: str | None = None,
    ) -> dict[str, Any]:
        """Inspect active/queued/completed research.v4 plans, shard progress, and attempt states."""
        with self._assert_zero_task_mutation("track"):
            queue = self._load_queue()
            if request_id_or_digest is not None:
                rec = self._find_plan_record(queue, request_id_or_digest)
                if rec is None:
                    return self._response(
                        command="track",
                        ok=False,
                        status="not_found",
                        read_only=True,
                        data={"requested": request_id_or_digest},
                    )
                return self._response(
                    command="track",
                    ok=True,
                    status="ok",
                    read_only=True,
                    data={"plan": self._summarize_queue_record(rec)},
                    next_actions=(
                        [_PUBLISHED_NOTICE]
                        if rec["lifecycle_stage"] == "published"
                        else []
                    ),
                )

            summaries = [self._summarize_queue_record(queue[k]) for k in sorted(queue)]
            sliced, page_meta = _paginate_list(summaries, limit=limit, cursor=cursor)
            return self._response(
                command="track",
                ok=True,
                status="ok",
                read_only=True,
                data={"plans": sliced},
                pagination=page_meta,
                next_actions=(
                    [_PUBLISHED_NOTICE]
                    if any(item["lifecycle_stage"] == "published" for item in sliced)
                    else []
                ),
            )

    def pause(
        self, request_id_or_digest: str, *, reason: str = "operator_paused"
    ) -> dict[str, Any]:
        return self._apply_control(request_id_or_digest, action="pause", reason=reason)

    def resume(self, request_id_or_digest: str) -> dict[str, Any]:
        return self._apply_control(
            request_id_or_digest, action="resume", reason="operator_resumed"
        )

    def cancel(
        self, request_id_or_digest: str, *, reason: str = "operator_cancelled"
    ) -> dict[str, Any]:
        return self._apply_control(request_id_or_digest, action="cancel", reason=reason)

    def _apply_control(
        self, request_id_or_digest: str, *, action: str, reason: str
    ) -> dict[str, Any]:
        if self._read_only_mode or self._agent_role != "controller":
            return self._response(
                command=action,
                ok=False,
                status="controller_authority_required",
                read_only=False,
                data={"error": f"Action {action!r} requires controller role"},
            )
        with self._workspace_lock():
            queue = self._load_queue()
            rec = self._find_plan_record(queue, request_id_or_digest)
            if rec is None:
                return self._response(
                    command=action,
                    ok=False,
                    status="not_found",
                    read_only=False,
                    data={"requested": request_id_or_digest},
                )
            stage = str(rec["lifecycle_stage"])
            if stage in ("cancelled", "verified_complete"):
                return self._response(
                    command=action,
                    ok=False,
                    status="terminal_state",
                    read_only=False,
                    data={
                        "request_id": rec["request_id"],
                        "lifecycle_stage": stage,
                        "error": f"Cannot {action} a plan in terminal stage {stage!r}",
                    },
                )
            if action != "cancel" and (
                not rec.get("plan_object_ref") or stage == "failed"
            ):
                return self._response(
                    command=action,
                    ok=False,
                    status="invalid_transition",
                    read_only=False,
                    data={"lifecycle_stage": stage},
                )
            if action == "pause":
                new_stage = "paused"
            elif action == "resume":
                if stage != "paused":
                    return self._response(
                        command=action,
                        ok=False,
                        status="invalid_transition",
                        read_only=False,
                        data={"lifecycle_stage": stage, "error": "Plan is not paused"},
                    )
                new_stage = "published"
            else:
                new_stage = "cancelled"
                if not rec.get("running_attempt"):
                    self._settle(rec)

            controls = list(rec.get("controls", []))
            controls.append(
                {"revision": len(controls) + 1, "action": action, "reason": reason}
            )
            rec["controls"] = controls
            rec["lifecycle_stage"] = new_stage
            queue[str(rec["digest"])] = rec
            self._save_queue(queue)
            plan = rec.get("canonical_plan")
            return self._response(
                command=action,
                ok=True,
                status=new_stage,
                read_only=False,
                data={"plan": self._summarize_queue_record(rec)},
                next_actions=(
                    _published_actions(
                        plan.get("execution_venue")
                        if isinstance(plan, Mapping)
                        else None
                    )
                    if new_stage == "published"
                    else []
                ),
            )

    def execute_plan(
        self,
        request_id_or_digest: str,
        *,
        requested_backend: str = "auto",
        now_ts: int | None = None,
    ) -> dict[str, Any]:
        """Execute a published research.v4 plan over dev snapshots, verify ephemeral cleanup, and index outputs."""
        if self._read_only_mode or self._agent_role != "controller":
            return self._response(
                command="execute_plan",
                ok=False,
                status="controller_authority_required",
                read_only=False,
                data={"error": "execute_plan requires controller role"},
            )
        now = int(time.time()) if now_ts is None else now_ts
        with self._workspace_lock():
            queue = self._load_queue()
            rec = self._find_plan_record(queue, request_id_or_digest)
            if rec is None:
                return self._response(
                    command="execute_plan",
                    ok=False,
                    status="not_found",
                    read_only=False,
                    data={"requested": request_id_or_digest},
                )
            stage = str(rec["lifecycle_stage"])
            if rec.get("running_attempt") or stage in (
                "paused",
                "cancelled",
                "draft",
                "claimed",
            ):
                return self._response(
                    command="execute_plan",
                    ok=False,
                    status=f"blocked_{stage}",
                    read_only=False,
                    data={
                        "request_id": rec["request_id"],
                        "lifecycle_stage": stage,
                        "error": f"Cannot execute plan in stage {stage!r}",
                    },
                )
            if stage == "verified_complete":
                if rec.get("pit_policy") != PIT_POLICY:
                    return self._response(
                        command="execute_plan",
                        ok=False,
                        status="pit_recompute_required",
                        read_only=False,
                        data={"request_id": rec["request_id"]},
                        next_actions=[
                            "Publish a new study version. The original evidence is retained."
                        ],
                    )
                return self._response(
                    command="execute_plan",
                    ok=True,
                    status="already_complete",
                    read_only=False,
                    data={
                        "request_id": rec["request_id"],
                        "digest": rec["digest"],
                        "result_manifest": rec["result_manifest"],
                    },
                )

            req = StudyRequestV4.from_dict(rec["canonical_plan"])
            # This entry point runs in the current process and has no Colab transport.
            if req.execution_venue == "hosted_colab":
                return self._response(
                    command="execute_plan",
                    ok=False,
                    status="blocked_execution_venue",
                    read_only=False,
                    data={
                        "request_id": req.request_id,
                        "error": "Local execution cannot fulfill a hosted_colab plan.",
                    },
                    next_actions=[
                        "Use track() and verify the hosted dispatcher receipts."
                    ],
                )
            attempts_used = int(rec["attempts_used"]) + 1
            if attempts_used > req.limit:
                return self._response(
                    command="execute_plan",
                    ok=False,
                    status="attempt_budget_exhausted",
                    read_only=False,
                    data={
                        "attempts_used": rec["attempts_used"],
                        "max_attempts": req.limit,
                    },
                )

            if rec.get("settled") and rec.get("derived_grant_id"):
                if self._policy_grant_path is None:
                    raise ResearchAgentSDKError("Retry requires the original policy")
                pol = PolicyGrantV1.from_dict(
                    decode_strict_json(self._policy_grant_path.read_bytes())
                )
                with closing(PolicyGrantLedger(self._policy_ledger_path)) as ledger:
                    approval = ledger.evaluate_and_derive(
                        pol,
                        req,
                        purpose="publish",
                        submitter=rec["submitter"],
                        catalog_envelopes={
                            e.ref.identity_slot: e
                            for e in self._load_catalog().all_envelopes()
                        },
                        now_ts=now,
                        retry_derivation=rec["derived_grant_id"],
                    )
                    if not approval.approved:
                        raise PolicyGrantError(
                            "Retry grant denied", missing_items=approval.missing_items
                        )
                rec["settled"] = False
            rec["running_attempt"] = attempts_used
            rec.pop("failure", None)
            # Transition to claimed:
            rec["lifecycle_stage"] = "claimed"
            rec.setdefault("stage_timestamps", {}).setdefault("claimed", now)
            rec["attempts_used"] = attempts_used
            queue[req.key] = rec
            self._save_queue(queue)

        t_start = time.monotonic()
        failure = None
        alloc = None
        try:
            alloc = VramScheduler().schedule(
                req,
                model_params=4096 if req.task_type == "deep_learning_factor" else 0,
                optimizer_states=2 if req.task_type == "deep_learning_factor" else 0,
            )
            ephemeral_dir = (
                self._ephemeral_root
                / f"exec_{req.key[:12]}_attempt_{attempts_used:03d}"
            )
            ephemeral_dir.mkdir(mode=0o700, parents=True, exist_ok=True)

            try:
                cat = self._load_catalog()
                cat_map = {e.ref.identity_slot: e for e in cat.all_envelopes()}
                _kernel_requirements(req)
                validate_v4_submission_context(
                    req, catalog_envelopes=cat_map, now_ts=now
                )

                check_study_clock(req, cat)
                (
                    emitted_envelopes,
                    trials_list,
                    summary_dict,
                    report_md,
                    metrics_summary,
                ) = self._dispatch_v4_kernel(
                    req=req,
                    catalog=cat,
                    ephemeral_dir=ephemeral_dir,
                    requested_backend=requested_backend,
                )
            finally:
                if ephemeral_dir.exists():
                    shutil.rmtree(ephemeral_dir)

            # MANDATORY INVARIANT: confirm ephemeral directory is 100% cleaned BEFORE indexing outputs!
            if ephemeral_dir.exists():
                raise EphemeralCleanupError(
                    f"Ephemeral scratch directory {ephemeral_dir} still exists; refusing to index outputs"
                )
            ephemeral_cleaned_verified = True

        except Exception as exc:
            failure = exc
        wall_seconds = max(1, math.ceil(time.monotonic() - t_start))
        with self._workspace_lock():
            queue = self._load_queue()
            current = queue[req.key]
            if current.get("running_attempt") != attempts_used:
                return self._response(
                    command="execute_plan",
                    ok=False,
                    status="superseded",
                    read_only=False,
                    data={"digest": req.key},
                )
            current.pop("running_attempt")
            interrupted = current["lifecycle_stage"] != "claimed" or current.get(
                "controls"
            ) != rec.get("controls")
            rec = current
            vram_receipt = None
            try:
                if alloc is not None:
                    vram_receipt = alloc.finalize_receipt(
                        peak_vram_mb=0
                        if alloc.allocated_tier == "CPU"
                        else max(1, alloc.estimated_vram_mb),
                        wall_seconds=wall_seconds,
                    )
                if interrupted:
                    self._settle(rec, vram_receipt, now=now)
                    self._save_queue(queue)
                    return self._response(
                        command="execute_plan",
                        ok=False,
                        status="interrupted",
                        read_only=False,
                        data={"lifecycle_stage": rec["lifecycle_stage"]},
                    )
                if failure is not None:
                    raise failure
                if wall_seconds > req.budget.max_wall_seconds:
                    raise StudyV4Error("Actual wall time exceeded max_wall_seconds")
                assert vram_receipt is not None and alloc is not None
                exec_verif = (
                    "cpu_exact"
                    if alloc.allocated_tier == "CPU"
                    else "simulated_verification"
                )

                def _v4_dec(raw: str | Decimal | None) -> str | None:
                    if raw is None:
                        return None
                    dec = raw if isinstance(raw, Decimal) else Decimal(str(raw))
                    q = dec.quantize(Decimal("0.000000000001"))
                    if q == Decimal("0"):
                        return "0"
                    txt = format(q, "f")
                    if "." in txt:
                        txt = txt.rstrip("0").rstrip(".")
                    return txt or "0"

                result_manifest = MatrixResultManifestV4(
                    schema=RESULT_SCHEMA_V4,
                    task_type=req.task_type,
                    request_digest=req.key,
                    completed_shards=req.matrix_mode.max_parallel_shards,
                    total_shards=req.matrix_mode.max_parallel_shards,
                    verification_mode=req.matrix_mode.verification_policy.mode,
                    verification_passed=True,
                    max_abs_error=_v4_dec(metrics_summary["max_abs_error"]) or "0",
                    max_rel_error=_v4_dec(metrics_summary["max_rel_error"]) or "0",
                    primary_metric_name=req.objective.primary_metric,
                    primary_metric_value=_v4_dec(
                        metrics_summary["primary_metric_value"]
                    )
                    or "0",
                    net_return=_v4_dec(metrics_summary.get("net_return")),
                    rank_ic=(
                        None
                        if req.matrix_mode.tensor_shape[1] == 1
                        else _v4_dec(metrics_summary.get("rank_ic"))
                    ),
                    turnover=_v4_dec(metrics_summary.get("turnover")),
                    emitted_refs=tuple(e.ref for e in emitted_envelopes),
                    allocated_tier=vram_receipt.allocated_tier,
                    estimated_vram_mb=vram_receipt.estimated_vram_mb,
                    peak_vram_mb=vram_receipt.peak_vram_mb,
                    wall_seconds=vram_receipt.wall_seconds,
                    compute_units_charged=vram_receipt.compute_units_charged,
                    degradation_reason=vram_receipt.degradation_reason,
                    execution_verification=exec_verif,
                )
                result_manifest.validate_against(req)

                # Persist trial artifacts & English Markdown report under permanent objects/runs/<digest>:
                run_dir = self._run_artifact_dir(req.key)
                run_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
                (run_dir / "trials.json").write_bytes(
                    encode(_sanitize_json_value(trials_list))
                )
                (run_dir / "summary.json").write_bytes(
                    encode(_sanitize_json_value(summary_dict))
                )
                (run_dir / "result_manifest.json").write_bytes(
                    encode(result_manifest.to_dict())
                )
                (run_dir / "report.md").write_text(report_md, encoding="utf-8")

                # Register all verified output Envelopes + study_run Envelope into CatalogIndex:
                cat = self._load_catalog()
                for out_env in emitted_envelopes:
                    cat.register(out_env)

                cutoff_ns = parse_utc_nanos_str(req.as_of_ns, field_name="as_of_ns")
                plan_ref_dict = rec.get("plan_object_ref")
                run_deps = list(req.all_input_refs())
                if isinstance(plan_ref_dict, Mapping):
                    run_deps.append(ObjectRef.from_dict(plan_ref_dict))

                run_ref = ObjectRef(
                    kind="study_run",
                    id=f"runs/{req.research_id}/{req.request_id}/v{req.version}",
                    version=attempts_used,
                    digest=format_sha256_digest(encode(result_manifest.to_dict())),
                )
                run_env = Envelope(
                    ref=run_ref,
                    source="research_agent_executor",
                    created_at_ns=cutoff_ns,
                    as_of_ns=cutoff_ns,
                    license=_derived_license(
                        cat, [*run_deps, *(e.ref for e in emitted_envelopes)]
                    ),
                    visibility_partition="dev",
                    quality_status="verified",
                    review_state="candidate",
                    dependencies=tuple(run_deps),
                    outputs=tuple(e.ref for e in emitted_envelopes),
                    topics=("study_run", req.task_type),
                )
                cat.register(run_env)
                self._save_catalog(cat)

                self._settle(rec, vram_receipt, now=now)
                rec["pit_policy"] = PIT_POLICY
                rec["lifecycle_stage"] = "verified_complete"
                rec.setdefault("stage_timestamps", {})["verified_complete"] = (
                    int(time.time()) if now_ts is None else now
                )
                rec["completed_shards"] = req.matrix_mode.max_parallel_shards
                rec["ephemeral_cleaned_verified"] = ephemeral_cleaned_verified
                rec["study_run_ref"] = run_ref.to_dict()
                rec["result_manifest"] = result_manifest.to_dict()
                queue[req.key] = rec
                self._save_queue(queue)
                record_sdk_observations(
                    run_dir, req, result_manifest, cat, now, run_ref
                )

                return self._response(
                    command="execute_plan",
                    ok=True,
                    status="verified_complete",
                    read_only=False,
                    data={
                        "request_id": req.request_id,
                        "research_id": req.research_id,
                        "request_digest": req.key,
                        "lifecycle_stage": "verified_complete",
                        "ephemeral_cleaned_verified": ephemeral_cleaned_verified,
                        "study_run_ref": run_ref.to_dict(),
                        "emitted_refs": [e.ref.to_dict() for e in emitted_envelopes],
                        "result_manifest": result_manifest.to_dict(),
                    },
                    next_actions=[
                        f"Call results({req.request_id!r}) to inspect verified trials and Markdown report.",
                        f"Call reuse({req.request_id!r}, next_task_type=...) to chain downstream studies.",
                    ],
                )

            except Exception as exc:
                if not interrupted:
                    rec["lifecycle_stage"] = "failed"
                rec["failure"] = {"type": type(exc).__name__, "message": str(exc)[:512]}
                rec["wall_seconds"] = wall_seconds
                self._settle(rec, vram_receipt, now=now)
                self._save_queue(queue)
                if self._raise_on_error:
                    raise
                return self._response(
                    command="execute_plan",
                    ok=False,
                    status="gpu_allocation_failed"
                    if isinstance(exc, GpuAllocationError)
                    else "execution_failed",
                    read_only=False,
                    data={
                        "digest": req.key,
                        "wall_seconds": wall_seconds,
                        "failure": rec["failure"],
                    },
                )

    def reuse(
        self,
        upstream_ids_or_digests: str | Sequence[str],
        *,
        next_task_type: str,
        research_id: str | None = None,
        request_id: str | None = None,
        additional_factor_refs: Sequence[ObjectRef] = (),
        overrides: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Construct a follow-up research.v4 plan directly pinning emitted ObjectRefs from upstream studies."""
        with self._assert_zero_task_mutation("reuse"):
            if next_task_type not in TASK_TYPES:
                raise StudyV4Error(f"Unsupported next_task_type {next_task_type!r}")
            tokens = (
                (upstream_ids_or_digests,)
                if isinstance(upstream_ids_or_digests, str)
                else tuple(upstream_ids_or_digests)
            )
            if not tokens:
                raise ValueError("upstream_ids_or_digests must be non-empty")

            queue = self._load_queue()
            cat = self._load_catalog()

            matched_records: list[dict[str, Any]] = []
            for tok in tokens:
                # Match by digest, request_id, OR research_id (collecting all completed runs of a study!):
                by_id = [
                    r
                    for r in queue.values()
                    if r.get("lifecycle_stage") == "verified_complete"
                    and (
                        r.get("digest") == tok
                        or r.get("request_id") == tok
                        or r.get("research_id") == tok
                    )
                ]
                if not by_id:
                    raise KeyError(
                        f"No verified_complete upstream study matched {tok!r}"
                    )
                by_id.sort(key=lambda r: str(r["request_id"]))
                matched_records.extend(by_id)

            universe_ref: ObjectRef | None = None
            dataset_refs: list[ObjectRef] = []
            factor_refs: list[ObjectRef] = []
            corr_refs: list[ObjectRef] = []
            model_refs: list[ObjectRef] = []
            seen_slots: set[tuple[str, str, str]] = set()

            def _push_unique(target_list: list[ObjectRef], ref: ObjectRef) -> None:
                env = cat.resolve(ref.kind, ref.id, ref.version)
                if env.ref.digest != ref.digest:
                    raise VersionConflictError(
                        f"Upstream ObjectRef digest mismatch for {ref.canonical_uri}"
                    )
                if ref.identity_slot not in seen_slots:
                    seen_slots.add(ref.identity_slot)
                    target_list.append(env.ref)

            panel_refs: list[ObjectRef] = []
            def_refs: list[ObjectRef] = []
            clocks: set[tuple[str, int]] = set()
            for rec in matched_records:
                if rec.get("pit_policy") != PIT_POLICY:
                    raise PitLookaheadError("Recompute legacy SDK studies before reuse")
                up_req = StudyRequestV4.from_dict(rec["canonical_plan"])
                clocks.add((decision_clock(up_req), decision_delay(up_req)))
                if len(clocks) > 1:
                    raise PitLookaheadError(
                        "Cannot combine different PIT clocks or delays"
                    )
                if universe_ref is None:
                    universe_ref = up_req.universe_ref
                for d_ref in up_req.dataset_refs:
                    _push_unique(dataset_refs, d_ref)
                for raw_out in rec["result_manifest"]["emitted_refs"]:
                    out_ref = ObjectRef.from_dict(raw_out)
                    if out_ref.kind == "factor_panel":
                        _push_unique(panel_refs, out_ref)
                    elif out_ref.kind == "factor_definition":
                        _push_unique(def_refs, out_ref)
                    elif out_ref.kind == "factor_corr_matrix":
                        _push_unique(corr_refs, out_ref)
                    elif out_ref.kind == "model_artifact":
                        _push_unique(model_refs, out_ref)

            factor_refs.extend(panel_refs if panel_refs else def_refs)
            for extra_f in additional_factor_refs:
                _push_unique(factor_refs, extra_f)

            # Keep latest correlation matrix if multiple upstream correlation versions were produced:
            selected_corr = (corr_refs[-1],) if corr_refs else ()
            if next_task_type == "factor_correlation":
                # If chaining into incremental factor_correlation, pass only newly added factors not yet in base corr!
                if selected_corr:
                    c_dir = self._corr_matrix_dir(selected_corr[0])
                    base_mat, _ = CorrelationTileStore.from_directory(c_dir)
                    existing_set = {r.identity_slot for r in base_mat.factor_refs}
                    new_only = [
                        r for r in factor_refs if r.identity_slot not in existing_set
                    ]
                    if new_only:
                        factor_refs = new_only
                    else:
                        selected_corr = ()

            next_res_id = research_id or f"reuse-{next_task_type.replace('_', '-')}"
            next_req_id = request_id or f"req-{next_res_id}-v1"
            clock, delay_ns = next(iter(clocks))
            tmpl_resp = self.template(
                next_task_type,
                clock=clock,
                decision_delay_ns=delay_ns,
                research_id=next_res_id,
                request_id=next_req_id,
                universe_ref=universe_ref,
                dataset_refs=tuple(dataset_refs),
                factor_refs=tuple(factor_refs),
                corr_matrix_refs=(
                    selected_corr
                    if next_task_type
                    in ("factor_combination_search", "factor_correlation")
                    else ()
                ),
                model_refs=(
                    tuple(model_refs)
                    if next_task_type == "factor_combination_search"
                    else ()
                ),
            )
            plan_dict = dict(tmpl_resp["data"]["plan"])
            if overrides:
                for k, v in overrides.items():
                    plan_dict[k] = v
            compiled = StudyRequestV4.from_dict(plan_dict)
            if (decision_clock(compiled), decision_delay(compiled)) not in clocks:
                raise PitLookaheadError("Cannot override upstream PIT clock or delay")
            check_study_clock(compiled, cat)

            return self._response(
                command="reuse",
                ok=True,
                status="ok",
                read_only=True,
                data={
                    "next_task_type": next_task_type,
                    "upstream_digests": [r["digest"] for r in matched_records],
                    "reused_factor_refs": [r.to_dict() for r in compiled.factor_refs],
                    "reused_corr_matrix_refs": [
                        r.to_dict() for r in compiled.corr_matrix_refs
                    ],
                    "reused_model_refs": [r.to_dict() for r in compiled.model_refs],
                    "digest": compiled.key,
                    "plan": compiled.to_canonical_dict(),
                },
                next_actions=[
                    "Call validate(plan) and submit(plan, mode='publish') to queue the follow-up study locally."
                ],
            )

    # ------------------------------------------------------------------
    # Internal Kernel Execution Dispatch Across All 4 `research.v4` Tasks
    # ------------------------------------------------------------------

    def _publish_dev_factor_panel(
        self,
        *,
        factor_id: str,
        version: int | str,
        source_tag: str,
        frequency: str,
        license_policy: LicensePolicy,
        dev_cutoff_ns: int,
        rows: Sequence[Mapping[str, Any]],
        dependencies: Sequence[ObjectRef],
        topics: Sequence[str],
    ) -> Envelope:
        """Publish a verified candidate factor_panel snapshot onto dev_transport (0 holdout bytes)."""
        pub_state_dir = self._root / "private_state" / "publisher_watermarks"
        isolated_holdout = LocalDirectoryTransport(
            self._internal_isolated_sink_dir, create=True
        )
        publisher = DriveResearchSnapshotPublisher(
            dev_transport=self._dev_transport,
            holdout_transport=isolated_holdout,
            state_dir=pub_state_dir,
            prefer_parquet=True,
        )
        export_target = (
            "hosted_colab"
            if license_policy.hosted_colab and license_policy.cross_device
            else (
                "research_node_cross_device"
                if license_policy.cross_device
                else "local_worker"
            )
        )
        report = publisher.publish_dataset(
            kind="factor_panel",
            object_id=factor_id,
            version=version,
            source=source_tag,
            frequency=frequency,
            license_policy=license_policy,
            dev_cutoff_ns=dev_cutoff_ns,
            rows=rows,
            export_target=export_target,
            created_at_ns=dev_cutoff_ns,
            quality_status="verified",
            review_state="candidate",
            topics=topics,
            dependencies=dependencies,
        )
        if report.dev_manifest is None or report.holdout_rows_published != 0:
            raise HoldoutContaminationError(
                "Candidate factor publication unexpectedly produced empty dev or non-zero holdout rows"
            )
        return report.dev_manifest.envelope

    def _pull_dev_bars_panel(
        self, req: StudyRequestV4, dataset_ref: ObjectRef
    ) -> DecisionPanel:
        cutoff_ns = parse_utc_nanos_str(req.as_of_ns, field_name="as_of_ns")
        venue = (
            "hosted_colab"
            if req.execution_venue == "hosted_colab"
            else (
                "research_node_cross_device"
                if req.execution_venue == "research_node"
                else "local_worker"
            )
        )
        pulled = pull_research_partitions(
            self._dev_transport,
            dataset_ref,
            execution_venue=venue,
            at_ns=cutoff_ns,
            end_ns=cutoff_ns,
        )
        if not pulled.rows:
            raise MissingStudyInputError(
                f"Dataset {dataset_ref.canonical_uri} contains zero PIT rows <= as_of_ns"
            )

        clock = decision_clock(req)
        grid = decision_grid(
            pulled.rows,
            clock=clock,
            freeze_ns=cutoff_ns,
            frequency=pulled.frequency,
            delay_ns=decision_delay(req),
        )
        timestamps, assets = grid.timestamps, grid.assets
        if not timestamps:
            raise MissingStudyInputError(
                "No decision-visible closes for this PIT clock"
            )
        ts_idx = {ts: i for i, ts in enumerate(timestamps)}
        t_len = len(timestamps)
        col_names = [
            c
            for c in (
                "open_px",
                "high_px",
                "low_px",
                "close_px",
                "volume_qty",
                "amount_notional",
            )
            if c in pulled.selected_columns
        ]
        buffers: dict[str, dict[str, list[Decimal | None]]] = {
            c: {a: [None] * t_len for a in assets} for c in col_names
        }
        visibility: dict[str, list[int | None]] = {a: [None] * t_len for a in assets}
        for (aid, ts), row in grid.cells.items():
            if row["gap_status"] not in ("bar", "regular_bar"):
                continue
            ti = ts_idx[ts]
            visibility[aid][ti] = visible_ts_ns(
                row["first_available_ts_ns"], row["recorded_ts_ns"], clock
            )
            for c in col_names:
                val = row.get(c)
                if isinstance(val, Decimal):
                    buffers[c][aid][ti] = val

        columns: dict[
            tuple[ObjectRef, str | None], dict[str, tuple[Decimal | None, ...]]
        ] = {
            (dataset_ref, c): {a: tuple(buffers[c][a]) for a in assets}
            for c in col_names
        }
        times = {a: tuple(visibility[a]) for a in assets}
        if pulled.frequency not in ("1m", "1d"):
            raise PitLookaheadError("Missing or unsupported source bar frequency")
        return DecisionPanel(
            frequency=pulled.frequency,
            universe_ref=req.universe_ref,
            dataset_refs=(dataset_ref,),
            timestamps_ns=timestamps,
            decision_cutoff_ns=cutoff_ns,
            asset_ids=assets,
            columns_by_source=columns,
            close_prices=columns[(dataset_ref, "close_px")],
            first_available_ts_by_source={key: times for key in columns},
        )

    def _pull_dev_factor_series(
        self,
        req: StudyRequestV4,
        factor_ref: ObjectRef,
        *,
        panel: DecisionPanel,
    ) -> FactorPanelSeriesInput:
        timestamps_ns, asset_ids = panel.timestamps_ns, panel.asset_ids
        cutoff_ns = parse_utc_nanos_str(req.as_of_ns, field_name="as_of_ns")
        venue = (
            "hosted_colab"
            if req.execution_venue == "hosted_colab"
            else (
                "research_node_cross_device"
                if req.execution_venue == "research_node"
                else "local_worker"
            )
        )
        pulled = pull_research_partitions(
            self._dev_transport,
            factor_ref,
            execution_venue=venue,
            at_ns=cutoff_ns,
            end_ns=cutoff_ns,
        )
        ts_idx = {ts: i for i, ts in enumerate(timestamps_ns)}
        t_len = len(timestamps_ns)
        buf: dict[str, list[Decimal | None]] = {a: [None] * t_len for a in asset_ids}
        env = self._load_catalog().resolve(
            factor_ref.kind, factor_ref.id, factor_ref.version
        )
        clock = decision_clock(req)
        check_panel(env, clock, decision_delay(req))
        if PIT_POLICY in env.topics and pulled.frequency != panel.frequency:
            raise PitLookaheadError("Upstream factor and study frequencies differ")
        # A recorded-clock simulation has already screened raw receipt times.
        # Its materialisation is distinct from historical decision availability.
        grid = decision_grid(
            pulled.rows,
            clock="public" if PIT_POLICY in env.topics else clock,
            freeze_ns=cutoff_ns,
        )
        for (aid, ts), row in grid.cells.items():
            if (
                ts in ts_idx
                and aid in buf
                and isinstance(row.get("factor_value"), Decimal)
            ):
                buf[aid][ts_idx[ts]] = row["factor_value"]
        return FactorPanelSeriesInput(
            factor_ref=factor_ref,
            values_by_asset={a: tuple(buf[a]) for a in asset_ids},
        )

    def _dispatch_v4_kernel(
        self,
        *,
        req: StudyRequestV4,
        catalog: CatalogIndex,
        ephemeral_dir: Path,
        requested_backend: str,
    ) -> tuple[
        list[Envelope],
        list[dict[str, Any]],
        dict[str, Any],
        str,
        dict[str, Any],
    ]:
        cutoff_ns = parse_utc_nanos_str(req.as_of_ns, field_name="as_of_ns")
        clock = decision_clock(req)
        pit_topics = (PIT_POLICY, f"pit-{clock}", f"pit-delay-ns-{decision_delay(req)}")
        grid_dict = {k: v for k, v in req.search_space.param_grid}

        derived_license = _derived_license(catalog, req.all_input_refs())

        # ---------------- TASK 1: factor_mining ----------------
        if req.task_type == "factor_mining":
            ds_ref = req.dataset_refs[0]
            panel = self._pull_dev_bars_panel(req, ds_ref)
            assets = panel.asset_ids
            axis = panel.mining_axis(req)
            templates = grid_dict.get(
                "dag_template", ("cs_rank_pct_change", "winsorized_ema_spread")
            )
            lookbacks = [int(x) for x in grid_dict.get("lookback_bars", ("3", "5"))]
            cand_specs: list[FactorMiningCandidateSpec] = []
            parameters = {}
            emitted_defs: list[Envelope] = []

            for tmpl in templates:
                for lb in lookbacks:
                    if len(cand_specs) >= req.search_space.trials:
                        break
                    slug = f"mined/{req.research_id}/{tmpl}_{lb}b"
                    dag_def = self._build_builtin_dag_definition(
                        slug=slug,
                        version=req.version,
                        template_name=tmpl,
                        lookback=lb,
                        dataset_ref=ds_ref,
                        as_of_ns=cutoff_ns,
                        license_policy=derived_license,
                        axis=axis,
                        frequency=panel.frequency,
                        delay_ns=decision_delay(req),
                        clock=clock,
                    )
                    dag_path = self._dag_file(dag_def.envelope.ref)
                    dag_path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
                    dag_path.write_bytes(dag_def.encode_canonical())
                    emitted_defs.append(dag_def.envelope)
                    parameters[slug] = (
                        len(cand_specs) + 1,
                        {
                            k: value
                            for k, value in (
                                ("dag_template", tmpl),
                                ("lookback_bars", str(lb)),
                            )
                            if value in grid_dict.get(k, ())
                        },
                    )
                    cand_specs.append(
                        FactorMiningCandidateSpec(
                            candidate_id=slug,
                            definition=dag_def,
                            parameter_values={"lookback": lb},
                            snapshot_id=f"panels/{req.research_id}/{tmpl}_{lb}b",
                            snapshot_version=req.version,
                        )
                    )

            cost_total = Decimal(req.cost_model.commission_bps) + Decimal(
                req.cost_model.slippage_bps
            )
            eff_backend = (
                "decimal_exact"
                if req.matrix_mode.compute_dtype == "decimal_exact"
                else requested_backend
            )
            mining_cfg = MatrixFactorMiningConfig(
                requested_backend=eff_backend,
                compute_dtype=req.matrix_mode.compute_dtype,
                block_shape=req.matrix_mode.block_shape,
                candidate_batch_size=req.search_space.batch_size,
                num_shards=req.matrix_mode.max_parallel_shards,
                label_horizon_bars=max(1, req.windows.label_horizon_bars),
                min_cross_section=2,
                decision_axis=axis,
                quantile_count=min(3, max(2, len(assets))),
                cost_bps=cost_total,
                spotcheck_seed=req.matrix_mode.verification_policy.deterministic_seed,
                spotcheck_fraction=(
                    req.matrix_mode.verification_policy.spotcheck_fraction
                    if req.matrix_mode.verification_policy.mode
                    == "seeded_cpu_spotcheck"
                    else "1"
                ),
                abs_tol=req.matrix_mode.verification_policy.abs_tol,
                as_of_ns=cutoff_ns,
                created_at_ns=cutoff_ns,
                license_policy=derived_license,
            )
            # Stage temporary shard log inside ephemeral_dir to verify cleanup lifecycle:
            (ephemeral_dir / "mining_shards.tmp").write_bytes(
                b"ephemeral-shard-scratch"
            )

            def evaluate(window):
                return run_batch_factor_mining(
                    panel,
                    cand_specs,
                    replace(
                        mining_cfg,
                        evaluation_window=(int(window.start_ns), int(window.end_ns)),
                    ),
                )

            train = {
                ev.candidate_id: ev for ev in evaluate(req.windows.train).evaluations
            }
            report = evaluate(req.windows.validation)
            if not report.evaluations:
                raise StudyV4Error(
                    f"All factor_mining candidates failed: {[f.to_dict() for f in report.failures]}"
                )

            def net_return(ev):
                if ev.time_series_metrics is not None:
                    return ev.time_series_metrics.cumulative_net_return
                if ev.portfolio_metrics is not None:
                    return ev.portfolio_metrics.quantiles[-1].cumulative_net_return
                return None

            def primary(ev):
                if req.objective.primary_metric == "rank_ic":
                    return ev.cross_sectional_rank_ic
                if req.objective.primary_metric == "ic_ir":
                    return ev.cross_sectional_icir
                return net_return(ev)

            valid = [
                (value, ev)
                for ev in report.evaluations
                if (value := primary(ev)) is not None
            ]
            if not valid:
                raise StudyV4Error(
                    "Insufficient observations for the requested primary metric"
                )
            choose = max if req.objective.direction == "maximize" else min
            selected_metric, best_ev = choose(valid, key=lambda pair: pair[0])
            prim_val = format_exact_decimal(selected_metric)
            emitted_panels: list[Envelope] = []
            trials_out: list[dict[str, Any]] = []
            for ev in report.evaluations:
                rows: list[dict[str, Any]] = []
                for aid in panel.asset_ids:
                    for t_i, ts_ns in enumerate(panel.timestamps_ns):
                        val = ev.panel_values[aid][t_i]
                        if val is not None:
                            rows.append(
                                {
                                    "factor_id": ev.observation_snapshot.envelope.ref.id,
                                    "instrument_id": aid,
                                    "listing_root": aid,
                                    "exchange_ts_ns": ts_ns,
                                    "first_available_ts_ns": ts_ns,
                                    "recorded_ts_ns": cutoff_ns,
                                    "factor_value": val.quantize(
                                        Decimal("0.0000000001")
                                    ),
                                }
                            )
                pub_env = self._publish_dev_factor_panel(
                    factor_id=ev.observation_snapshot.envelope.ref.id,
                    version=req.version,
                    source_tag="matrix_factor_miner",
                    frequency=panel.frequency,
                    license_policy=derived_license,
                    dev_cutoff_ns=cutoff_ns,
                    rows=rows,
                    dependencies=(ev.candidate_definition.envelope.ref, ds_ref),
                    topics=("factor_mining", "candidate", f"axis-{axis}", *pit_topics),
                )
                emitted_panels.append(pub_env)
                trials_out.append(
                    {
                        "candidate_id": ev.candidate_id,
                        "trial_index": parameters[ev.candidate_id][0],
                        "parameters": parameters[ev.candidate_id][1],
                        "selected": ev.candidate_id == best_ev.candidate_id,
                        "primary_metric": req.objective.primary_metric,
                        "primary_value": format_exact_decimal(primary(ev)),
                        "train_rank_ic": format_exact_decimal(
                            train[ev.candidate_id].cross_sectional_rank_ic
                        )
                        if ev.candidate_id in train
                        else None,
                        "emitted_factor_ref": pub_env.ref.to_dict(),
                        "factor_axis": axis,
                        "evaluation_mode": ev.evaluation_mode,
                        "cross_sectional_rank_ic": format_exact_decimal(
                            ev.cross_sectional_rank_ic
                        ),
                        "mean_turnover": format_exact_decimal(ev.mean_turnover),
                        "coverage_ratio": format_exact_decimal(ev.coverage_ratio),
                        "review_state": "candidate",
                        "trading_enabled": False,
                    }
                )

            md = (
                f"# Factor Mining Study Report: `{req.research_id}`\n\n"
                f"- **Evaluated Candidates**: `{len(report.evaluations)}` valid, `{len(report.failures)}` isolated failures\n"
                f"- **Backend**: `{report.aggregate_receipt.actual_backend}` (`max_abs_diff={format_exact_decimal(report.aggregate_receipt.max_abs_diff)}`)\n"
                f"- **Executed operators** {report.aggregate_receipt.operator_routes or 'none'}\n"
                f"- **Fallbacks** {report.aggregate_receipt.fallback_reasons or 'none'}\n"
                f"- **Emitted Candidate Panels**: "
                + ", ".join(f"`{e.ref.canonical_uri}`" for e in emitted_panels)
                + "\n- **Trading Authority**: `none` (`review_state=candidate`)\n"
            )
            max_err = (
                "0"
                if req.matrix_mode.verification_policy.mode == "exact_decimal"
                else (
                    format_exact_decimal(report.aggregate_receipt.max_abs_diff) or "0"
                )
            )
            return (
                [*emitted_defs, *emitted_panels],
                trials_out,
                {"failures": [f.to_dict() for f in report.failures]},
                md,
                {
                    "max_abs_error": max_err,
                    "max_rel_error": max_err,
                    "primary_metric_value": prim_val or "0",
                    "net_return": format_exact_decimal(net_return(best_ev)),
                    "rank_ic": (
                        None
                        if best_ev.cross_sectional_rank_ic is None
                        else format_exact_decimal(best_ev.cross_sectional_rank_ic)
                    ),
                    "turnover": format_exact_decimal(best_ev.mean_turnover) or "0",
                },
            )

        # ---------------- TASK 2: factor_correlation ----------------
        if req.task_type == "factor_correlation":
            ds_ref = _pinned_bars(req)
            bars = self._pull_dev_bars_panel(req, ds_ref)
            timestamps, assets, closes = (
                bars.timestamps_ns,
                bars.asset_ids,
                bars.close_prices,
            )
            corr_methods = grid_dict.get("corr_method", ("spearman",))
            min_pairs = int(grid_dict.get("min_valid_pairs", ("4",))[0])
            tr_start = parse_utc_nanos_str(
                req.windows.train.start_ns, field_name="train.start_ns"
            )
            va_end = parse_utc_nanos_str(
                req.windows.validation.end_ns, field_name="validation.end_ns"
            )
            (ephemeral_dir / "corr_tiles.tmp").write_bytes(b"ephemeral-tile-scratch")

            if req.corr_matrix_refs:
                base_ref = req.corr_matrix_refs[0]
                base_mat, base_store = CorrelationTileStore.from_directory(
                    self._corr_matrix_dir(base_ref)
                )
                if (
                    base_mat.envelope.ref != base_ref
                    or base_mat.frequency != bars.frequency
                    or base_mat.dataset_snapshot_refs != (ds_ref,)
                    or base_mat.universe_ref != req.universe_ref
                    or (base_mat.window_start_ns, base_mat.window_end_ns)
                    != (tr_start, va_end)
                ):
                    raise StudyV4Error(
                        "Incremental matrix source, clock or frequency changed"
                    )
                old_inputs = [
                    self._pull_dev_factor_series(req, r, panel=bars)
                    for r in base_mat.factor_refs
                ]
                new_inputs = [
                    self._pull_dev_factor_series(req, r, panel=bars)
                    for r in req.factor_refs
                ]
                bundle = append_factors_to_correlation_matrix(
                    base_mat,
                    base_store,
                    existing_factor_inputs=old_inputs,
                    appended_factor_inputs=new_inputs,
                    new_version=req.version,
                    timestamps_ns=timestamps,
                    num_shards=req.matrix_mode.max_parallel_shards,
                    requested_backend=requested_backend,
                    spotcheck_seed=req.matrix_mode.verification_policy.deterministic_seed,
                    close_prices=closes,
                    as_of_ns=cutoff_ns,
                    created_at_ns=cutoff_ns,
                )
            else:
                f_inputs = [
                    self._pull_dev_factor_series(req, r, panel=bars)
                    for r in req.factor_refs
                ]
                corr_cfg = MatrixCorrelationConfig(
                    matrix_id=f"corr/{req.research_id}",
                    matrix_version=req.version,
                    universe_ref=req.universe_ref,
                    dataset_snapshot_refs=(ds_ref,),
                    frequency=bars.frequency,
                    window_start_ns=tr_start,
                    window_end_ns=va_end,
                    method=corr_methods[0],
                    min_valid_pairs=max(2, min_pairs),
                    block_size=req.matrix_mode.block_shape[0],
                    num_shards=req.matrix_mode.max_parallel_shards,
                    requested_backend=requested_backend,
                    max_allowed_abs_diff=req.matrix_mode.verification_policy.abs_tol,
                    spotcheck_seed=req.matrix_mode.verification_policy.deterministic_seed,
                    spotcheck_fraction=(
                        req.matrix_mode.verification_policy.spotcheck_fraction
                        if req.matrix_mode.verification_policy.mode
                        == "seeded_cpu_spotcheck"
                        else "1"
                    ),
                    as_of_ns=cutoff_ns,
                    created_at_ns=cutoff_ns,
                    license_policy=derived_license,
                )
                bundle = compute_sharded_factor_correlation_matrix(
                    f_inputs,
                    timestamps_ns=timestamps,
                    config=corr_cfg,
                    close_prices=closes,
                )

            verified_cells = 0
            has_pairs = False
            for coords, tile in bundle.matrix.tiles.items():
                raw_tile = bundle.tile_store.read_tile(
                    coords, expected_sha256=tile.sha256
                )
                counts = decode(raw_tile)["pair_counts"]
                has_pairs |= any(
                    n >= bundle.matrix.min_valid_pairs
                    for i, row in enumerate(counts)
                    for j, n in enumerate(row)
                    if coords[0] != coords[1] or i != j
                )
                verified_cells += (
                    tile.shape[0] * tile.shape[1] * (1 if coords[0] == coords[1] else 2)
                )
            reconstruction = Decimal(verified_cells) / Decimal(
                bundle.matrix.num_factors**2
            )
            if not has_pairs:
                raise StudyV4Error(
                    "No factor pair has sufficient overlapping observations"
                )
            if reconstruction != 1:
                raise StudyV4Error("Incomplete matrix reconstruction")
            out_dir = self._corr_matrix_dir(bundle.matrix.envelope.ref)
            bundle.tile_store.write_to_directory(out_dir, bundle.matrix)
            max_err = (
                "0"
                if req.matrix_mode.verification_policy.mode == "exact_decimal"
                else (
                    format_exact_decimal(bundle.aggregate_receipt.max_abs_diff) or "0"
                )
            )
            trials_out = [
                {
                    "tile_coords": [t.row_block, t.col_block],
                    "shape": list(t.shape),
                    "min_pairs": t.min_pairs,
                    "sha256": t.sha256,
                }
                for t in bundle.matrix.tiles.values()
            ]
            md = (
                f"# Factor Correlation Matrix Report: `{bundle.matrix.envelope.ref.canonical_uri}`\n\n"
                f"- **Factors ({bundle.matrix.num_factors})**: "
                + ", ".join(f"`{r.id}`" for r in bundle.matrix.factor_refs)
                + f"\n- **Method / Block Size**: `{bundle.matrix.method}`, `block_size={bundle.matrix.block_size}`\n"
                f"- **Tiles**: `{len(bundle.computed_tile_coords)}` computed, `{len(bundle.reused_tile_coords)}` reused\n"
            )
            return (
                [bundle.matrix.envelope],
                trials_out,
                {
                    "reused_tile_coords": [list(c) for c in bundle.reused_tile_coords],
                    "computed_tile_coords": [
                        list(c) for c in bundle.computed_tile_coords
                    ],
                },
                md,
                {
                    "max_abs_error": max_err,
                    "max_rel_error": max_err,
                    "primary_metric_value": format_exact_decimal(reconstruction),
                    "net_return": None,
                    "rank_ic": None,
                    "turnover": None,
                },
            )

        # ---------------- TASK 3: deep_learning_factor ----------------
        if req.task_type == "deep_learning_factor":
            ds_ref = req.dataset_refs[0]
            bars = self._pull_dev_bars_panel(req, ds_ref)
            timestamps, assets, closes = (
                bars.timestamps_ns,
                bars.asset_ids,
                bars.close_prices,
            )
            if req.factor_refs:
                dl_feats = tuple(
                    DeepLearningFeatureSeries(
                        feature_ref=r,
                        values_by_asset=self._pull_dev_factor_series(
                            req, r, panel=bars
                        ).values_by_asset,
                    )
                    for r in req.factor_refs
                )
            else:
                dl_feats = (
                    DeepLearningFeatureSeries(
                        feature_ref=ds_ref,
                        values_by_asset=closes,
                        first_available_ts_by_asset=(
                            bars.first_available_ts_by_source or {}
                        ).get((ds_ref, "close_px")),
                    ),
                )

            dl_panel = DeepLearningPanelInput(
                universe_ref=req.universe_ref,
                dataset_refs=(ds_ref,),
                features=dl_feats,
                timestamps_ns=timestamps,
                as_of_ns=cutoff_ns,
                asset_ids=assets,
                close_prices=closes,
            )
            bar_ns = parse_utc_nanos_str(
                req.windows.bar_interval_ns, field_name="bar_interval_ns"
            )
            tr_w = TimeWindow(
                start_ns=parse_utc_nanos_str(
                    req.windows.train.start_ns, field_name="train.start_ns"
                ),
                end_ns=parse_utc_nanos_str(
                    req.windows.train.end_ns, field_name="train.end_ns"
                ),
                bar_count=req.windows.train.bars,
            )
            va_w = TimeWindow(
                start_ns=parse_utc_nanos_str(
                    req.windows.validation.start_ns, field_name="validation.start_ns"
                ),
                end_ns=parse_utc_nanos_str(
                    req.windows.validation.end_ns, field_name="validation.end_ns"
                ),
                bar_count=req.windows.validation.bars,
            )
            arch_id, _ = normalize_neural_architecture(
                req.search_space.architecture_id or "mlp_tabular_v1"
            )
            hid_dim = int(grid_dict.get("hidden_dim", ("16",))[0])
            lr_str = grid_dict.get("learning_rate", ("0.01",))[0]
            wd_str = grid_dict.get("weight_decay", ("0.001",))[0]
            epochs = int(grid_dict.get("epochs", ("12",))[0])
            seq_len = int(grid_dict.get("sequence_length", ("3",))[0])

            model_id = f"models/{req.research_id}/{arch_id}"
            factor_id = f"factors/{req.research_id}/{arch_id}_pred"
            dl_spec = DeepLearningTrainingSpec(
                model_id=model_id,
                model_version=req.version,
                emitted_factor_id=factor_id,
                emitted_factor_version=req.version,
                architecture_id=arch_id,
                label_spec=LabelSpec(
                    target_id="fwd_ret",
                    horizon_bars=req.windows.label_horizon_bars,
                    entry_latency_bars=0,
                    purge_bars=req.windows.purge_bars,
                    embargo_bars=req.windows.embargo_bars,
                    bar_duration_ns=bar_ns,
                ),
                train_window=tr_w,
                val_window=va_w,
                seed=req.search_space.seed,
                epochs=min(epochs, 100),
                batch_size=max(4, req.search_space.batch_size),
                learning_rate=lr_str,
                weight_decay=wd_str,
                hidden_dim=min(hid_dim, 128),
                sequence_length=seq_len,
                compute_dtype=(
                    "float32"
                    if req.matrix_mode.compute_dtype == "float32"
                    else "float64"
                ),
                requested_backend=(
                    "stdlib_neural"
                    if requested_backend == "decimal_exact"
                    else requested_backend
                ),
                checkpoint_dir=ephemeral_dir / "checkpoints",
                spotcheck_seed=req.matrix_mode.verification_policy.deterministic_seed,
                spotcheck_fraction=req.matrix_mode.verification_policy.spotcheck_fraction,
                spotcheck_abs_tol=req.matrix_mode.verification_policy.abs_tol,
                spotcheck_rel_tol=req.matrix_mode.verification_policy.rel_tol,
                license_policy=derived_license,
            )
            dl_res = train_and_emit_deep_learning_factor(dl_panel, dl_spec)
            assert (
                dl_res.model_artifact is not None
                and dl_res.factor_panel_rows is not None
                and dl_res.spotcheck_receipt is not None
                and dl_res.model_card_markdown is not None
            )

            # Publish candidate factor_panel onto dev_transport and bind exact published ObjectRef to ModelArtifact:
            pub_factor_env = self._publish_dev_factor_panel(
                factor_id=factor_id,
                version=req.version,
                source_tag="research_dl_trainer",
                frequency=bars.frequency,
                license_policy=derived_license,
                dev_cutoff_ns=cutoff_ns,
                # Frozen weights use validation for early stopping.
                rows=[
                    dict(
                        row,
                        listing_root=row["instrument_id"],
                        first_available_ts_ns=cutoff_ns,
                    )
                    for row in dl_res.factor_panel_rows
                ],
                dependencies=(*dl_panel.feature_refs, ds_ref),
                topics=("deep_learning", "candidate_factor", *pit_topics),
            )

            raw_art = dl_res.model_artifact
            bound_model_commit = {
                "model_id": model_id,
                "model_version": str(req.version),
                "weights_sha256": dl_res.weights_sha256,
                "emitted_factor_ref": pub_factor_env.ref.to_dict(),
            }
            bound_model_ref = ObjectRef(
                kind="model_artifact",
                id=model_id,
                version=req.version,
                digest=format_sha256_digest(encode(bound_model_commit)),
            )
            bound_model_env = Envelope(
                ref=bound_model_ref,
                source=raw_art.envelope.source,
                created_at_ns=raw_art.envelope.created_at_ns,
                as_of_ns=raw_art.envelope.as_of_ns,
                license=derived_license,
                visibility_partition="dev",
                quality_status="verified",
                review_state="candidate",
                dependencies=raw_art.envelope.dependencies,
                outputs=(pub_factor_env.ref,),
                window_start_ns=raw_art.envelope.window_start_ns,
                window_end_ns=raw_art.envelope.window_end_ns,
                instruments=raw_art.envelope.instruments,
                topics=raw_art.envelope.topics,
                storage_relpath=raw_art.weights_relpath,
            )
            bound_art = ModelArtifact(
                envelope=bound_model_env,
                feature_refs=raw_art.feature_refs,
                label_spec=raw_art.label_spec,
                preprocessing=raw_art.preprocessing,
                architecture_id=raw_art.architecture_id,
                hyperparameters=raw_art.hyperparameters,
                training_config=raw_art.training_config,
                weights_format="safetensors",
                weights_relpath=raw_art.weights_relpath,
                weights_sha256=dl_res.weights_sha256,
                evaluation_summary=raw_art.evaluation_summary,
                emitted_factor_ref=pub_factor_env.ref,
            )

            m_dir = self._model_dir(bound_model_ref)
            m_dir.mkdir(mode=0o700, parents=True, exist_ok=True)
            (m_dir / "weights.safetensors").write_bytes(dl_res.weights_bytes)
            (m_dir / "model-artifact.v1.json").write_bytes(bound_art.encode_canonical())
            (m_dir / "model_card.md").write_text(
                dl_res.model_card_markdown, encoding="utf-8"
            )

            max_abs_str = (
                format_exact_decimal(dl_res.spotcheck_receipt.max_abs_error) or "0"
            )
            max_rel_str = (
                format_exact_decimal(dl_res.spotcheck_receipt.max_rel_error) or "0"
            )
            ev_sum = bound_art.evaluation_summary
            return (
                [bound_model_env, pub_factor_env],
                [ep.to_dict() for ep in dl_res.epoch_history],
                {
                    "model_artifact_ref": bound_model_ref.to_dict(),
                    "emitted_factor_ref": pub_factor_env.ref.to_dict(),
                    "weights_sha256": dl_res.weights_sha256,
                    "best_epoch": dl_res.best_epoch,
                    "completed_epochs": dl_res.completed_epochs,
                    "evaluation_summary": ev_sum.to_dict(),
                },
                dl_res.model_card_markdown,
                {
                    "max_abs_error": max_abs_str,
                    "max_rel_error": max_rel_str,
                    "primary_metric_value": format_exact_decimal(ev_sum.val_loss)
                    or "0",
                    "net_return": None,
                    "rank_ic": (
                        None
                        if dl_res.cross_sectional_val_rank_ic is None
                        else format_exact_decimal(dl_res.cross_sectional_val_rank_ic)
                    ),
                    "turnover": format_exact_decimal(ev_sum.turnover_estimate) or "0",
                },
            )

        # ---------------- TASK 4: factor_combination_search ----------------
        ds_ref = _pinned_bars(req)
        bars = self._pull_dev_bars_panel(req, ds_ref)
        timestamps, assets, closes = (
            bars.timestamps_ns,
            bars.asset_ids,
            bars.close_prices,
        )
        f_inputs = tuple(
            self._pull_dev_factor_series(req, r, panel=bars) for r in req.factor_refs
        )
        corr_mat: FactorCorrelationMatrix | None = None
        corr_store: CorrelationTileStore | None = None
        if req.corr_matrix_refs:
            corr_mat, corr_store = CorrelationTileStore.from_directory(
                self._corr_matrix_dir(req.corr_matrix_refs[0])
            )

        combo_panel = FactorCombinationPanelInput(
            universe_ref=req.universe_ref,
            dataset_refs=(ds_ref,),
            factor_inputs=f_inputs,
            timestamps_ns=timestamps,
            as_of_ns=cutoff_ns,
            asset_ids=assets,
            close_prices=closes,
            corr_matrix=corr_mat,
            corr_tile_store=corr_store,
            visibility_partition="dev",
        )
        bar_ns = parse_utc_nanos_str(
            req.windows.bar_interval_ns, field_name="bar_interval_ns"
        )
        tr_w = TimeWindow(
            start_ns=parse_utc_nanos_str(
                req.windows.train.start_ns, field_name="train.start_ns"
            ),
            end_ns=parse_utc_nanos_str(
                req.windows.train.end_ns, field_name="train.end_ns"
            ),
            bar_count=req.windows.train.bars,
        )
        va_w = TimeWindow(
            start_ns=parse_utc_nanos_str(
                req.windows.validation.start_ns, field_name="validation.start_ns"
            ),
            end_ns=parse_utc_nanos_str(
                req.windows.validation.end_ns, field_name="validation.end_ns"
            ),
            bar_count=req.windows.validation.bars,
        )
        obj_metric = req.objective.primary_metric
        search_method = (
            req.search_space.method
            if req.search_space.method
            in ("grid", "random", "sobol", "bayes", "coordinate_descent")
            else "sobol"
        )

        max_single_dec = Decimal(req.constraints.max_single_weight)
        min_single_dec = (
            max(Decimal("0"), Decimal(req.constraints.min_single_weight))
            if req.constraints.long_only
            else Decimal(req.constraints.min_single_weight)
        )

        combo_id = f"combos/{req.research_id}"
        combo_factor_id = f"factors/{req.research_id}/combined_opt"
        (ephemeral_dir / "combo_search.tmp").write_bytes(b"ephemeral-combo-scratch")

        combo_spec = FactorCombinationSearchSpec(
            combination_id=combo_id,
            combination_version=req.version,
            emitted_factor_id=combo_factor_id,
            emitted_factor_version=req.version,
            train_window=tr_w,
            val_window=va_w,
            bar_duration_ns=bar_ns,
            label_horizon_bars=max(1, req.windows.label_horizon_bars),
            purge_bars=max(1, req.windows.purge_bars),
            embargo_bars=req.windows.embargo_bars,
            objective=obj_metric,
            direction=req.objective.direction,
            search_method=search_method,
            seed=req.search_space.seed,
            max_trials=min(req.search_space.trials, 64),
            batch_size=min(req.search_space.batch_size, req.search_space.trials),
            constraints=CombinationConstraints(
                long_only=req.constraints.long_only,
                sum_weights=Decimal("1"),
                min_weight=min_single_dec,
                max_weight=max_single_dec,
                max_turnover=Decimal(req.constraints.max_turnover),
                min_coverage_ratio=Decimal(req.constraints.min_coverage_ratio),
                max_pairwise_corr=Decimal(req.constraints.max_pairwise_corr),
            ),
            cost_model=CombinationCostModel(
                commission_bps=req.cost_model.commission_bps,
                slippage_bps=req.cost_model.slippage_bps,
                borrow_bps_annual=req.cost_model.borrow_bps_annual,
            ),
            license_policy=derived_license,
        )
        manifest = run_factor_combination_search(combo_panel, combo_spec)
        if manifest.selected_trial is None or manifest.emitted_panel_rows is None:
            raise StudyV4Error(
                "No candidate trial satisfied constraints in factor_combination_search"
            )

        deps = (
            *req.factor_refs,
            ds_ref,
            *req.corr_matrix_refs,
            *req.model_refs,
        )
        pub_combo_env = self._publish_dev_factor_panel(
            factor_id=combo_factor_id,
            version=req.version,
            source_tag="research_combo_optimizer",
            frequency=bars.frequency,
            license_policy=derived_license,
            dev_cutoff_ns=cutoff_ns,
            # Optimised weights are only known after the selection window.
            rows=[
                dict(
                    row,
                    listing_root=row["instrument_id"],
                    first_available_ts_ns=cutoff_ns,
                )
                for row in manifest.emitted_panel_rows
            ],
            dependencies=deps,
            topics=("factor_combination", "candidate", *pit_topics),
        )

        sel = manifest.selected_trial
        md = (
            f"# Constrained Multi-Factor Combination Report: `{req.research_id}`\n\n"
            f"- **Selected Trial**: `{sel.trial_id}` (`{manifest.objective}={format_exact_decimal(sel.val_objective_value)}`)\n"
            f"- **Weights**: `{json.dumps(sel.weights_by_factor_id(), sort_keys=True)}`\n"
            f"- **Baselines**: equal_weight=`{format_exact_decimal(manifest.equal_weight_baseline.val_objective_value)}`, "
            f"best_single=`{format_exact_decimal(manifest.best_single_factor_baseline.val_objective_value)}`\n"
            f"- **Optimality Scope**: {manifest.optimality_scope['statement']}\n"
            f"- **Emitted Candidate Panel**: `{pub_combo_env.ref.canonical_uri}` (`trading_enabled=false`)\n"
        )
        return (
            [pub_combo_env],
            [t.to_dict() for t in manifest.trials],
            {
                "combination_manifest": manifest.to_dict(),
                "emitted_factor_ref": pub_combo_env.ref.to_dict(),
            },
            md,
            {
                "max_abs_error": "0",
                "max_rel_error": "0",
                "primary_metric_value": format_exact_decimal(sel.val_objective_value)
                or "0",
                "net_return": format_exact_decimal(sel.val_metrics.net_return) or "0",
                "rank_ic": (
                    None
                    if sel.val_metrics.rank_ic is None
                    else format_exact_decimal(sel.val_metrics.rank_ic)
                ),
                "turnover": format_exact_decimal(sel.val_metrics.mean_turnover) or "0",
            },
        )

    # ------------------------------------------------------------------
    # Internal Helpers & Path Conventions
    # ------------------------------------------------------------------

    def _safe_slug(self, ref: ObjectRef) -> str:
        return f"{ref.id.replace('/', '__')}__{ref.version_key}__{ref.hex_digest[:12]}"

    def _dag_file(self, ref: ObjectRef) -> Path:
        return self._objects_dir / "factor_dags" / f"{self._safe_slug(ref)}.json"

    def _corr_matrix_dir(self, ref: ObjectRef) -> Path:
        return self._objects_dir / "corr_matrices" / self._safe_slug(ref)

    def _model_dir(self, ref: ObjectRef) -> Path:
        return self._objects_dir / "models" / self._safe_slug(ref)

    def _run_artifact_dir(self, request_digest: str) -> Path:
        return self._objects_dir / "runs" / request_digest

    @staticmethod
    def _coerce_raw_dict(
        plan_or_json: StudyRequestV4 | Mapping[str, Any] | str | bytes,
    ) -> dict[str, Any]:
        if isinstance(plan_or_json, StudyRequestV4):
            return plan_or_json.to_canonical_dict()
        if isinstance(plan_or_json, Mapping):
            return decode_strict_json(encode(_sanitize_json_value(plan_or_json)))
        return decode_strict_json(plan_or_json)

    @classmethod
    def _coerce_request(
        cls, plan_or_json: StudyRequestV4 | Mapping[str, Any] | str | bytes
    ) -> StudyRequestV4:
        if isinstance(plan_or_json, StudyRequestV4):
            return plan_or_json
        return StudyRequestV4.from_dict(cls._coerce_raw_dict(plan_or_json))

    @staticmethod
    def _find_plan_record(
        queue: Mapping[str, dict[str, Any]], token: str
    ) -> dict[str, Any] | None:
        if token in queue:
            return dict(queue[token])
        matches = [
            rec
            for rec in queue.values()
            if rec.get("request_id") == token or rec.get("research_id") == token
        ]
        if len(matches) > 1:
            raise ResearchAgentSDKError(
                "Ambiguous plan, provide the full request digest"
            )
        return dict(matches[0]) if matches else None

    def _find_inbox_draft_file(self, draft_id: str) -> Path:
        matches = []
        for p in self._inbox_dir.glob("*.json"):
            parsed = decode_strict_json(p.read_bytes())
            if (
                p.name == draft_id
                or parsed.get("request_id") == draft_id
                or StudyRequestV4.from_dict(parsed).key == draft_id
            ):
                matches.append(p)
        if len(matches) > 1:
            raise ResearchAgentSDKError(
                "Ambiguous draft, provide its filename or full digest"
            )
        if not matches:
            raise FileNotFoundError(f"Inbox draft {draft_id!r} not found")
        return matches[0]

    @staticmethod
    def _summarize_queue_record(rec: Mapping[str, Any]) -> dict[str, Any]:
        res = rec.get("result_manifest")
        return {
            "digest": rec["digest"],
            "request_id": rec["request_id"],
            "research_id": rec["research_id"],
            "version": rec["version"],
            "task_type": rec["task_type"],
            "lifecycle_stage": rec["lifecycle_stage"],
            "failure": rec.get("failure"),
            "wall_seconds": rec.get("wall_seconds"),
            "attempts_used": rec["attempts_used"],
            "max_attempts": rec["max_attempts"],
            "completed_shards": rec["completed_shards"],
            "total_shards": rec["total_shards"],
            "controls": list(rec.get("controls", [])),
            "emitted_refs": (
                []
                if not isinstance(res, Mapping)
                else list(res.get("emitted_refs", []))
            ),
        }

    def _derive_windows_from_dataset(
        self, ds_env: Envelope, *, task_type: str, clock: str, delay_ns: int
    ) -> tuple[StudyWindowsV4, int, int]:
        assert ds_env.window_start_ns is not None and ds_env.window_end_ns is not None
        pulled = pull_research_partitions(
            self._dev_transport,
            ds_env.ref,
            execution_venue="local_worker",
            at_ns=ds_env.created_at_ns,
            columns=(
                "instrument_id",
                "listing_root",
                "exchange_ts_ns",
                "timezone",
                "adjustment_basis",
                "corporate_action_revision",
                "first_available_ts_ns",
                "recorded_ts_ns",
            ),
        )
        grid = decision_grid(
            pulled.rows,
            clock=clock,
            freeze_ns=ds_env.as_of_ns,
            frequency=pulled.frequency,
            delay_ns=delay_ns,
        )
        ts_list = grid.timestamps
        n_assets = len(grid.assets)
        t_total = len(ts_list)
        if t_total < 12:
            raise StudyV4Error(
                "Dataset requires at least 12 bars for train/purge/val split"
            )
        # Closed sessions do not lengthen a minute bar or its purge period.
        bar_ns = (
            MINUTE_NS
            if pulled.frequency == "1m"
            else max(MINUTE_NS, (ts_list[-1] - ts_list[0]) // (t_total - 1))
        )
        horizon = 0 if task_type == "factor_correlation" else 1
        purge = 0 if task_type == "factor_correlation" else 1
        embargo = 1
        gap_bars = purge + embargo
        tr_bars = max(5, (t_total - gap_bars) * 3 // 5)
        va_start_idx = tr_bars + gap_bars
        va_bars = max(3, t_total - va_start_idx)
        if va_start_idx >= t_total:
            tr_bars = t_total - gap_bars - 3
            va_start_idx = tr_bars + gap_bars
            va_bars = 3

        tr_start_ns = ts_list[0]
        tr_end_ns = ts_list[tr_bars - 1]
        va_start_ns = max(ts_list[va_start_idx], tr_end_ns + gap_bars * bar_ns)
        va_end_ns = ts_list[-1]
        return (
            StudyWindowsV4(
                train=WindowSpanV4(
                    start_ns=str(tr_start_ns),
                    end_ns=str(tr_end_ns),
                    bars=tr_bars,
                ),
                validation=WindowSpanV4(
                    start_ns=str(va_start_ns),
                    end_ns=str(va_end_ns),
                    bars=va_bars,
                ),
                bar_interval_ns=str(bar_ns),
                label_horizon_bars=horizon,
                purge_bars=purge,
                embargo_bars=embargo,
            ),
            t_total,
            n_assets,
        )

    @staticmethod
    def _build_builtin_dag_definition(
        *,
        slug: str,
        version: int | str,
        template_name: str,
        lookback: int,
        dataset_ref: ObjectRef,
        as_of_ns: int,
        license_policy: LicensePolicy,
        axis: str,
        frequency: str,
        delay_ns: int,
        clock: str,
    ) -> FactorDefinitionVersion:
        temporal = axis == "time_series"
        inp = FactorInputBinding(
            alias="close_px",
            source_kind="dataset_column",
            ref=dataset_ref,
            column="close_px",
        )
        if template_name == "winsorized_ema_spread":
            nodes = (
                DagNode(
                    node_id="ema_fast",
                    op="ema",
                    args=("close_px",),
                    params={"span": "$lookback"},
                ),
                DagNode(node_id="diff", op="sub", args=("close_px", "ema_fast")),
                DagNode(
                    node_id="ratio",
                    op="safe_div",
                    args=("diff", "ema_fast"),
                ),
                DagNode(
                    node_id="out",
                    op=("ts_rank" if temporal else "cs_zscore"),
                    args=("ratio",),
                    params=({"window": 3} if temporal else {}),
                ),
            )
        else:
            nodes = (
                DagNode(
                    node_id="ret",
                    op="pct_change",
                    args=("close_px",),
                    params={"periods": "$lookback"},
                ),
                DagNode(
                    node_id="out",
                    op=("ts_rank" if temporal else "cs_rank"),
                    args=("ret",),
                    params=({"window": 3} if temporal else {}),
                ),
            )

        commit = {
            "slug": slug,
            "pit_policy": PIT_POLICY,
            "factor_axis": axis,
            "frequency": frequency,
            "decision_delay_ns": str(delay_ns),
            "clock": clock,
            "version": str(version),
            "template": template_name,
            "lookback": lookback,
            "dataset_ref": dataset_ref.to_dict(),
        }
        f_ref = ObjectRef(
            kind="factor_definition",
            id=slug,
            version=version,
            digest=format_sha256_digest(encode(commit)),
        )
        f_env = Envelope(
            ref=f_ref,
            source="research_agent_miner",
            created_at_ns=as_of_ns,
            as_of_ns=as_of_ns,
            license=license_policy,
            visibility_partition="dev",
            quality_status="verified",
            review_state="candidate",
            dependencies=(dataset_ref,),
            topics=("factor_dag", "candidate"),
        )
        return FactorDefinitionVersion(
            envelope=f_env,
            inputs=(inp,),
            nodes=nodes,
            output_node="out",
            unit="score",
            frequency=frequency,
            universe_scope=UniverseScope(
                universe_id="us_equities_dev",
                asset_classes=("equity",),
                calendar="XNYS",
            ),
            missing_policy="propagate_null",
            param_specs=(
                ParameterSpec(
                    name="lookback",
                    param_type="int",
                    default=lookback,
                    min_value=1,
                    max_value=120,
                ),
            ),
        )


# ---------------------------------------------------------------------------
# CLI Entrypoint (`python3 -m fertile_finance.runtime.research.agent_sdk`)
# ---------------------------------------------------------------------------


def _build_cli_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="python3 -m fertile_finance.runtime.research.agent_sdk",
        description="Unified Research Agent SDK CLI returning bounded paginated English JSON.",
    )
    parser.add_argument(
        "--workspace",
        type=Path,
        required=True,
        help="Path to the isolated research workspace directory.",
    )
    parser.add_argument(
        "--role",
        choices=AGENT_ROLES,
        default="controller",
        help="Agent authority boundary (read_only, drive_inbox_only, controller).",
    )
    parser.add_argument(
        "--policy-grant",
        type=Path,
        default=None,
        help="Optional path to private study-policy-grant.v1 JSON.",
    )

    sub = parser.add_subparsers(dest="subcommand", required=True)

    p_cat = sub.add_parser("catalog", help="Query 7 logical research categories.")
    p_cat.add_argument("--category", default=None)
    p_cat.add_argument("--kind", default=None)
    p_cat.add_argument("--instrument", default=None)
    p_cat.add_argument("--topic", default=None)
    p_cat.add_argument("--review-state", default=None)
    p_cat.add_argument("--limit", type=int, default=DEFAULT_PAGE_LIMIT)
    p_cat.add_argument("--cursor", default=None)

    p_cov = sub.add_parser(
        "coverage", help="Inspect PIT watermarks, licenses, and gaps."
    )
    p_cov.add_argument("--category", default=None)
    p_cov.add_argument("--kind", default=None)
    p_cov.add_argument("--limit", type=int, default=DEFAULT_PAGE_LIMIT)
    p_cov.add_argument("--cursor", default=None)

    p_res = sub.add_parser("resolve", help="Pin (kind, id, version) to ObjectRef.")
    p_res.add_argument("--kind", required=True)
    p_res.add_argument("--id", required=True, dest="object_id")
    p_res.add_argument("--version", required=True)

    p_smp = sub.add_parser("sample", help="Sample bounded dev slice <= as_of_ns.")
    p_smp.add_argument("--ref", default=None, help="Canonical fertile:// URI.")
    p_smp.add_argument("--kind", default=None)
    p_smp.add_argument("--id", default=None, dest="object_id")
    p_smp.add_argument("--version", default=None)
    p_smp.add_argument("--as-of-ns", required=True)
    p_smp.add_argument("--clock", choices=PIT_CLOCKS, default="public")
    p_smp.add_argument("--columns", default=None, help="Comma-separated column names.")
    p_smp.add_argument("--symbols", default=None, help="Comma-separated symbols.")
    p_smp.add_argument("--partition", default="dev")
    p_smp.add_argument("--limit", type=int, default=25)
    p_smp.add_argument("--cursor", default=None)

    p_fac = sub.add_parser(
        "factors", help="Inspect factor DAGs, correlations, and models."
    )
    p_fac.add_argument("--id", default=None, dest="object_id")
    p_fac.add_argument("--kind", default=None)
    p_fac.add_argument("--review-state", default=None)
    p_fac.add_argument("--limit", type=int, default=DEFAULT_PAGE_LIMIT)
    p_fac.add_argument("--cursor", default=None)

    p_lin = sub.add_parser(
        "lineage", help="Traverse forward dependencies and reverse consumers."
    )
    p_lin.add_argument("--ref", required=True, help="Canonical fertile:// URI.")
    p_lin.add_argument(
        "--direction", choices=("forward", "reverse", "both"), default="both"
    )
    p_lin.add_argument("--limit", type=int, default=50)
    p_lin.add_argument("--cursor", default=None)

    p_cap = sub.add_parser(
        "capacity", help="Inspect Colab quota, GPU tiers, and 24h node."
    )
    p_cap.add_argument("--now-ts", type=int, default=None)

    p_tmp = sub.add_parser("template", help="Generate valid research.v4 template JSON.")
    p_tmp.add_argument("--task-type", required=True, choices=TASK_TYPES)
    p_tmp.add_argument("--venue", default="local_worker")
    p_tmp.add_argument("--clock", choices=PIT_CLOCKS, default="public")
    p_tmp.add_argument("--decision-delay-ns", type=int, default=0)
    p_tmp.add_argument("--research-id", default=None)
    p_tmp.add_argument("--request-id", default=None)

    p_est = sub.add_parser(
        "estimate", help="Estimate peak VRAM, shards, runtime, and CU cost."
    )
    p_est.add_argument("--plan-file", type=Path, required=True)

    p_val = sub.add_parser("validate", help="Compile and validate a research.v4 plan.")
    p_val.add_argument("--plan-file", type=Path, required=True)
    p_val.add_argument("--submitter", default="research_orchestrator")
    p_val.add_argument("--now-ts", type=int, default=None)

    p_out = sub.add_parser(
        "results", help="Fetch verified study receipts, trials, and reports."
    )
    p_out.add_argument("--plan", default=None)
    p_out.add_argument("--limit", type=int, default=50)
    p_out.add_argument("--cursor", default=None)

    p_sub = sub.add_parser(
        "submit",
        help="Stage a local draft or validate and register a local queue entry.",
    )
    p_sub.add_argument("--plan-file", type=Path, default=None)
    p_sub.add_argument("--draft-id", default=None)
    p_sub.add_argument("--mode", choices=("draft", "publish"), default="publish")
    p_sub.add_argument("--submitter", default="research_orchestrator")
    p_sub.add_argument("--now-ts", type=int, default=None)

    p_trk = sub.add_parser("track", help="Track active/queued/completed plans.")
    p_trk.add_argument("--plan", default=None)
    p_trk.add_argument("--limit", type=int, default=DEFAULT_PAGE_LIMIT)
    p_trk.add_argument("--cursor", default=None)

    for ctl_cmd in ("pause", "resume", "cancel"):
        p_ctl = sub.add_parser(ctl_cmd, help=f"{ctl_cmd.capitalize()} a queued plan.")
        p_ctl.add_argument("--plan", required=True)
        if ctl_cmd != "resume":
            p_ctl.add_argument("--reason", default=f"cli_{ctl_cmd}")

    p_exe = sub.add_parser(
        "execute",
        help="Run a dev plan in this process. Cannot execute hosted_colab plans.",
    )
    p_exe.add_argument("--plan", required=True)
    p_exe.add_argument("--backend", default="auto")
    p_exe.add_argument("--now-ts", type=int, default=None)

    p_reu = sub.add_parser(
        "reuse", help="Construct follow-up research.v4 plan from upstream ObjectRefs."
    )
    p_reu.add_argument("--upstream", action="append", required=True)
    p_reu.add_argument("--next-task", required=True, choices=TASK_TYPES)
    p_reu.add_argument("--research-id", default=None)
    p_reu.add_argument("--request-id", default=None)
    p_reu.add_argument("--output-file", type=Path, default=None)

    return parser


def main(argv: Sequence[str] | None = None) -> int:
    parser = _build_cli_parser()
    args = parser.parse_args(argv)
    sdk = ResearchAgentSDK(
        args.workspace,
        policy_grant_path=args.policy_grant,
        agent_role=args.role,
    )
    cmd = args.subcommand

    if cmd == "catalog":
        res = sdk.catalog(
            category=args.category,
            kind=args.kind,
            instrument=args.instrument,
            topic=args.topic,
            review_state=args.review_state,
            limit=args.limit,
            cursor=args.cursor,
        )
    elif cmd == "coverage":
        res = sdk.coverage(
            category=args.category,
            kind=args.kind,
            limit=args.limit,
            cursor=args.cursor,
        )
    elif cmd == "resolve":
        ver: int | str = int(args.version) if args.version.isdigit() else args.version
        res = sdk.resolve(args.kind, args.object_id, ver)
    elif cmd == "sample":
        cols = (
            [c.strip() for c in args.columns.split(",") if c.strip()]
            if args.columns
            else None
        )
        syms = (
            [s.strip() for s in args.symbols.split(",") if s.strip()]
            if args.symbols
            else None
        )
        if args.ref:
            res = sdk.sample(
                args.ref,
                as_of_ns=args.as_of_ns,
                clock=args.clock,
                columns=cols,
                symbols=syms,
                visibility_partition=args.partition,
                limit=args.limit,
                cursor=args.cursor,
            )
        else:
            ver_s: int | str | None = (
                int(args.version)
                if isinstance(args.version, str) and args.version.isdigit()
                else args.version
            )
            res = sdk.sample(
                args.kind or "",
                args.object_id,
                ver_s,
                as_of_ns=args.as_of_ns,
                clock=args.clock,
                columns=cols,
                symbols=syms,
                visibility_partition=args.partition,
                limit=args.limit,
                cursor=args.cursor,
            )
    elif cmd == "factors":
        res = sdk.factors(
            object_id=args.object_id,
            kind=args.kind,
            review_state=args.review_state,
            limit=args.limit,
            cursor=args.cursor,
        )
    elif cmd == "lineage":
        res = sdk.lineage(
            args.ref,
            direction=args.direction,
            limit=args.limit,
            cursor=args.cursor,
        )
    elif cmd == "capacity":
        res = sdk.capacity(now_ts=args.now_ts)
    elif cmd == "template":
        res = sdk.template(
            args.task_type,
            execution_venue=args.venue,
            clock=args.clock,
            decision_delay_ns=args.decision_delay_ns,
            research_id=args.research_id,
            request_id=args.request_id,
        )
    elif cmd == "estimate":
        res = sdk.estimate(args.plan_file.read_bytes())
    elif cmd == "validate":
        res = sdk.validate(
            args.plan_file.read_bytes(),
            submitter=args.submitter,
            now_ts=args.now_ts,
        )
    elif cmd == "results":
        res = sdk.results(args.plan, limit=args.limit, cursor=args.cursor)
    elif cmd == "submit":
        raw_plan = args.plan_file.read_bytes() if args.plan_file is not None else None
        res = sdk.submit(
            raw_plan,
            draft_id=args.draft_id,
            mode=args.mode,
            submitter=args.submitter,
            now_ts=args.now_ts,
        )
    elif cmd == "track":
        res = sdk.track(args.plan, limit=args.limit, cursor=args.cursor)
    elif cmd == "pause":
        res = sdk.pause(args.plan, reason=args.reason)
    elif cmd == "resume":
        res = sdk.resume(args.plan)
    elif cmd == "cancel":
        res = sdk.cancel(args.plan, reason=args.reason)
    elif cmd == "execute":
        res = sdk.execute_plan(
            args.plan, requested_backend=args.backend, now_ts=args.now_ts
        )
    elif cmd == "reuse":
        res = sdk.reuse(
            args.upstream,
            next_task_type=args.next_task,
            research_id=args.research_id,
            request_id=args.request_id,
        )
        if res["ok"] and args.output_file is not None:
            args.output_file.write_bytes(encode(res["data"]["plan"]))
    else:
        raise ValueError(f"Unhandled subcommand {cmd!r}")

    sys.stdout.write(
        json.dumps(res, indent=2, sort_keys=True, ensure_ascii=False) + "\n"
    )
    return 0 if res.get("ok") else 1


if __name__ == "__main__":
    raise SystemExit(main())
