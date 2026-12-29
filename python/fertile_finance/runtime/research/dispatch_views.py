"""Small, private projections of the controller's existing observations.

These writers never touch the transport, allocate sessions, advance a lease,
or feed data back to admission. An unavailable display cannot change the
outcome of a dispatch. No session, claimant, log or remote ID is published.
"""

from collections import Counter
from collections.abc import Mapping
from contextlib import contextmanager
from datetime import datetime
from decimal import Decimal
import fcntl
from functools import wraps
import logging
import os
from pathlib import Path
import re
import stat
from threading import RLock
from typing import Any

from ...core.read_projection import display_text, publish_bytes
from ...core.research_plan import check_int, decode, digest, encode
from .study_observations import observations, MAX_OBSERVATION_BYTES
from ...core.study_v4 import GPU_TIERS, StudyRequestV4, check_decimal_str
from .colab_reaper import (
    DISPATCHER_STATUS_SCHEMA,
    ColabSessionLedger,
    OrphanSessionReaper,
    format_rfc3339_utc,
)

_LOG = logging.getLogger(__name__)
_PLAN = "study-dispatch.v1"
_CAPACITY = "dispatcher.v1.json"
_WITHHOLD = frozenset(
    {
        "revoked",
        "cancelled",
        "withdrawn",
        "program_withdrawn",
        "not_enabled",
        "blocked_policy",
        "hosted_license_required",
        "hosted_evidence_required",
    }
)
_HELD = _WITHHOLD | {
    "program_required",
    "approval_required",
    "expired",
    "authority_unavailable",
    "budget_exhausted",
    "paused",
    "paused_production_health_guard",
    "route_to_local_node_only",
    "monitoring_24h_node_leases",
    "program_mismatch",
    "program_input_required",
    "missing_metadata",
    "metadata_mismatch",
    "release_required",
    "claimed_or_final",
    "resources",
    "failed",
    "unverified",
}


def _optional(operation):
    @wraps(operation)
    def attempt(*args, **kwargs):
        try:
            return operation(*args, **kwargs)
        except Exception:
            _LOG.warning("Research display projection unavailable")
            return None

    return attempt


@contextmanager
def _private(path: Path):
    if (
        not path.is_absolute()
        or ".." in path.parts
        or any(part.is_symlink() for part in (path, *path.parents))
    ):
        raise ValueError("Unsafe projection directory")
    path.parent.mkdir(mode=0o700, parents=True, exist_ok=True)
    path.mkdir(mode=0o700, exist_ok=True)
    fd = os.open(path, os.O_NOFOLLOW | os.O_DIRECTORY)
    try:
        metadata = os.fstat(fd)
        if metadata.st_uid != os.geteuid() or metadata.st_mode & 0o077:
            raise ValueError("Expected a private projection directory")
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        os.close(fd)


def _read(path: Path, limit: int = 256 * 1024) -> dict[str, Any]:
    try:
        fd = os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
    except FileNotFoundError:
        return {}
    with os.fdopen(fd, "rb") as handle:
        meta = os.fstat(handle.fileno())
        if (
            meta.st_uid != os.geteuid()
            or meta.st_mode & 0o077
            or meta.st_nlink != 1
            or not stat.S_ISREG(meta.st_mode)
            or meta.st_size > limit
        ):
            raise ValueError("Invalid publication")
        value = decode(handle.read(limit + 1))
        if not isinstance(value, dict):
            raise ValueError("Invalid publication")
        return value


def _stamp(ts: int):
    check_int(ts, low=1, high=1 << 40)
    return format_rfc3339_utc(ts)


def _node(node, now):
    if not isinstance(node, Mapping):
        return None
    try:
        key = display_text(node["node_id"], 64)
        if not re.fullmatch("[a-z0-9][a-z0-9_-]{0,63}", key):
            return None
        verified = datetime.fromisoformat(node["verified_at"])
        expires = datetime.fromisoformat(node["expires_at"])
        if (
            not verified.tzinfo
            or not expires.tzinfo
            or not (
                verified <= datetime.fromisoformat(_stamp(now)) < expires
                and (expires - verified).days == 0
                and (expires - verified).seconds <= 300
            )
        ):
            return None
        mode = node["verification_mode"]
        if mode not in ("hardware_verified", "simulated_verification"):
            return None
        state = node["state"]
        if state not in ("waiting_grant", "ready_idle", "running", "degraded", "error"):
            return None
        model = node["gpu_model"]
        if model is not None:
            display_text(model, 96)
        cuda = node["cuda_version"]
        if cuda is not None and not re.fullmatch(
            r"[0-9]{1,3}(?:\.[0-9]{1,3}){1,3}", cuda
        ):
            return None
        check_int(node["vram_mb"], low=0, high=1_048_576)
        if mode == "hardware_verified" and (not node["vram_mb"] or model is None):
            return None
        upper = (model or "").upper()
        tier = next(
            (t for t in GPU_TIERS if re.search(rf"\b{t}\b", upper)),
            "OTHER_GPU" if model else "NONE",
        )
        return dict(
            node_id=key,
            verified_at=node["verified_at"],
            expires_at=node["expires_at"],
            verification_mode=mode,
            state=state,
            gpu_model=model,
            cuda_version=cuda,
            vram_mb=node["vram_mb"],
            gpu_tier=tier,
        )
    except (KeyError, TypeError, ValueError):
        return None


def _nodes(raw, now):
    nodes = {}
    for item in raw:
        node = _node(item, now)
        if node:
            nodes[node["node_id"]] = node
    return list(nodes.values())[:1024]


def _capacity(root, status, *, accepting, now, bindings=None):
    if type(accepting) is not bool or status["schema"] != DISPATCHER_STATUS_SCHEMA:
        raise ValueError("Missing dispatcher evidence")
    sessions = status["active_colab_sessions"]
    maximum = status["max_colab_sessions"]
    check_int(maximum, low=1, high=1024)
    check_int(sessions, low=0, high=maximum)
    check_int(status["reaped_orphans"], low=0, high=10**9)
    cu, _ = check_decimal_str(
        status["remaining_daily_cu"], field_name="remaining_daily_cu"
    )
    low = status["low_cu_alert"]
    if type(low) is not bool or any(
        t not in GPU_TIERS for t in status["available_tiers"]
    ):
        raise ValueError("Invalid capacity observation")
    state = {
        "idle": "waiting",
        "healthy": "running",
        "paused_health_guard": "attention",
        "degraded_low_cu": "attention",
    }[status["status"]]
    observed = _stamp(now)
    last = status["last_orphan_reap_at"]
    if last is not None and (
        not re.fullmatch(
            r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}Z", last
        )
        or last > observed
    ):
        raise ValueError("Invalid recovery time")
    dispatcher = dict(
        status=state if accepting else "disabled",
        active_colab_sessions=sessions,
        max_colab_sessions=maximum,
        available_tiers=list(status["available_tiers"]),
        remaining_daily_cu=cu,
        low_cu_alert=low,
        last_orphan_reap_at=last,
        reaped_orphans=status["reaped_orphans"],
    )
    nodes = _nodes(status["online_research_nodes"], now)
    if bindings and accepting:
        if bindings.get(None):
            dispatcher["active_plans"] = bindings[None]
        for node in nodes:
            if node["node_id"] in bindings:
                node["active_plans"] = bindings[node["node_id"]]
    return publish_bytes(
        root / "capacity" / _CAPACITY,
        encode(dict(observed_at=observed, dispatcher=dispatcher, nodes=nodes)),
        limit=1024 * 1024,
    )


@_optional
def publish_dispatcher_capacity(
    projection_root: Path | None,
    dispatcher_status: Mapping[str, Any],
    *,
    accepting: bool,
    now_ts: int,
) -> Path | None:
    """Project an actual reaper report, including operator pauses and no-work polls."""
    if projection_root is None:
        return None
    # The reaper stamps every observation, including no-work passes.
    # A replayed old status must never receive a fresh observation time.
    checked = dispatcher_status.get("last_orphan_reap_at")
    if not isinstance(checked, str) or not _stamp(now_ts - 300) < checked <= _stamp(
        now_ts
    ):
        raise ValueError("Stale recovery report")
    with _private(projection_root / "capacity"):
        # A periodic pass has no proof that an older session still owns its
        # lease, so old bindings never carry forward across a reaper report.
        return _capacity(
            projection_root, dispatcher_status, accepting=accepting, now=now_ts
        )


def _snapshot(
    root: Path,
    request: object,
    *,
    now: int,
    status: str,
    total: int | None = None,
    completed: int | None = None,
    failed: int | None = None,
    claimed_at: int | None = None,
    attempts: int = 0,
    bindings: list | None = None,
    dispatch_digest: str | None = None,
    observation_digest: str | None = None,
) -> Path | None:
    check_int(now, low=1, high=1 << 40)
    if status not in _HELD | {
        "queued",
        "running",
        "in_progress",
        "computation_verified",
        "validation_complete",
        "simulation_complete",
        "verified_complete",
    }:
        return None
    if not isinstance(request, StudyRequestV4):
        raise ValueError("Invalid study")
    canonical = request.canonical_json
    key = request.key
    path = root / "plan-views" / f"{key}.json"
    with _private(path.parent):
        old = _read(path)
        if old and (
            old.get("schema") != _PLAN
            or old.get("plan_digest") != key
            or old.get("canonical") != canonical
        ):
            raise ValueError("Conflicting plan identity")
        if old and old["observed_at"] > now:
            return None
        if old and old["status"] in {
            "computation_verified",
            "validation_complete",
            "simulation_complete",
            "verified_complete",
        }:
            if status in _WITHHOLD and not old.get("withheld"):
                # Keep the immutable terminal counts, never issue another score.
                return publish_bytes(path, encode({**old, "withheld": True}))
            return None
        if (
            old
            and total is None
            and any(b["binding"]["lease_expires_at"] > now for b in old["bindings"])
        ):
            return None
        if total is None:
            completed = failed = None
        else:
            if completed is None or failed is None:
                raise ValueError("Missing shard counts")
            check_int(total, low=1, high=request.matrix_mode.max_parallel_shards)
            check_int(completed, low=0, high=total)
            check_int(failed, low=0, high=total - completed)
        published_at = old.get("published_at", now)
        if claimed_at is None:
            claimed_at = old.get("claimed_at")
        elif claimed_at < published_at:
            # Earlier external leases are not local lifecycle events.
            claimed_at = old.get("claimed_at")
        else:
            claimed_at = old.get("claimed_at") or claimed_at
        doc = dict(
            schema=_PLAN,
            plan_digest=key,
            canonical=canonical,
            status=status,
            published_at=published_at,
            claimed_at=claimed_at,
            observed_at=now,
            completed_shards=completed,
            total_shards=total,
            failed_shards=failed,
            attempts=attempts,
            bindings=bindings or [],
            withheld=status in _WITHHOLD,
            dispatch_digest=dispatch_digest,
            observation_digest=observation_digest,
        )
        return publish_bytes(path, encode(doc), limit=256 * 1024)


@_optional
def publish_held_plan(
    projection_root: Path | None, plan: StudyRequestV4, *, reason: str, now_ts: int
) -> Path | None:
    """Project only recognised policy outcomes, without copying a private diagnostic."""
    if projection_root is None or not isinstance(reason, str) or reason not in _HELD:
        return None
    return _snapshot(projection_root, plan, status=reason, now=now_ts)


class DispatchProjection:
    """Track actual local worker transitions without simulating a research result."""

    def __init__(
        self,
        root: Path | None,
        request: StudyRequestV4,
        ledger: ColabSessionLedger,
        reaper: OrphanSessionReaper,
        clock,
    ):
        self.root = root
        self.request = request
        self.ledger = ledger
        self.reaper = reaper
        self.clock = clock
        self.lock = RLock()
        self.total = None
        self.claimed_at = None
        self.completed: set[str] = set()
        self.failed: set[str] = set()
        self.nodes: dict[str, tuple[str, int]] = {}
        self.running: dict[str, tuple[str, int]] = {}

        self.dispatch_digest: str | None = None
        self.observation_digest: str | None = None
        self.capture = False
        self.histories: dict[str, list[dict]] = {}

    @_optional
    def queued(self, total, envelopes):
        if self.root is not None:
            self.total = total
            self._publish("queued")
            now = self.clock() * 10**9
            self.capture = self.request.task_type == "deep_learning_factor" and all(
                entry.ref == ref
                and entry.visibility_partition == "dev"
                and entry.quality_status in ("verified", "synthetic")
                and entry.review_state != "revoked"
                and entry.license.allows_target("display", at_ns=now)
                for ref in self.request.all_input_refs()
                for entry in (envelopes[ref.identity_slot],)
            )

    @_optional
    def record_training(self, model_digest, history):
        with self.lock:
            if self.capture:
                self.histories[model_digest] = history

    @_optional
    def _training_evidence(self, outcome):
        report = outcome.result_manifest
        if self.root is None or not self.capture or not report or not report.training:
            return
        if outcome.status not in ("simulation_complete", "computation_verified"):
            return
        report.validate_against(self.request)
        selection = report.training
        key = selection["model_sha256"]
        if key not in self.histories:
            return  # Pre-upgrade or reused work carries no local history.
        history = self.histories[key]
        if history[-1]["validation_loss"] != selection["validation_huber_loss"]:
            raise ValueError("Training evidence does not match verified selection")
        grid = dict(self.request.search_space.param_grid)
        trials = [
            dict(
                trial_index=c["trial"] + 1,
                score=c["validation_huber_loss"],
                parameters={"hidden_dim": grid["hidden_dim"][c["trial"]]},
            )
            for c in selection["candidates"]
        ]
        source = digest(
            encode(
                {
                    **report.to_dict(),
                    "simulated": outcome.status == "simulation_complete",
                }
            )
        )
        doc = observations(self.request, source, trials=trials, loss_curve=history)
        if doc["top_trials"][0]["trial_index"] != selection["trial"] + 1:
            raise ValueError("Verified selection mismatch")
        raw = encode({**doc, "model_digest": key})
        publish_bytes(
            self.root / "trial-evidence" / f"{self.request.key}.json",
            raw,
            immutable=True,
            limit=MAX_OBSERVATION_BYTES,
        )
        self.dispatch_digest = source
        self.observation_digest = digest(raw)

    @_optional
    def claimed(self, lease):
        if self.root is None or lease is None:
            return
        with self.lock:
            if lease.claimant_kind == "research_node_24h":
                self.nodes[lease.shard_id] = (lease.claimant_id, lease.expires_at)
            else:
                self.claimed_at = self.claimed_at or lease.claimed_at

    @_optional
    def executing(self, shard_id, tier, expires):
        if self.root is not None:
            with self.lock:
                self.running[shard_id] = (tier, expires)
                self._publish("running")

    @_optional
    def settled(self, shard_id, *, completed=False, failed=False):
        if self.root is not None:
            with self.lock:
                self.running.pop(shard_id, None)
                if completed:
                    self.completed.add(shard_id)
                if failed:
                    self.failed.add(shard_id)
                self._publish("running" if self.running else "in_progress")

    @_optional
    def finish(self, outcome):
        if self.root is not None:
            with self.lock:
                self.running.clear()
                if outcome is not None:
                    self._training_evidence(outcome)
                    self.total = outcome.total_shards
                    self.completed = set(outcome.shard_receipts)
                    self.failed.difference_update(self.completed)
                    self.nodes = {
                        k: v for k, v in self.nodes.items() if k not in self.completed
                    }
                self._publish(outcome.status if outcome is not None else "failed")

    def _publish(self, status):
        assert self.root is not None
        now = self.clock()
        owned = self.ledger.list_sessions()
        attempts = sum(rec.plan_digest == self.request.key for rec in owned)
        live = {
            rec.shard_id
            for rec in owned
            if rec.plan_digest == self.request.key
            and rec.lifecycle_state == "running"
            and rec.lease_expires_at > now
        }
        with _private(self.root / "capacity"):
            # Read only sanitised host-local reports. No network is needed.
            cache = _read(self.root / "capacity" / _CAPACITY, 1024 * 1024)
            nodes = _nodes(cache.get("nodes", []), now)
            grouped: Counter[tuple[str | None, str, int]] = Counter(
                (None, tier, exp)
                for shard, (tier, exp) in self.running.items()
                if exp > now and shard in live
            )
            for node in nodes:
                if (
                    node["state"] == "running"
                    and node["verification_mode"] == "hardware_verified"
                ):
                    for owner, exp in self.nodes.values():
                        if (
                            owner == node["node_id"]
                            and exp > now
                            and node["gpu_tier"] in GPU_TIERS
                        ):
                            grouped[owner, node["gpu_tier"], exp] += 1
            by_owner: dict[Any, list[dict]] = {}
            for (owner, tier, exp), count in grouped.items():
                by_owner.setdefault(owner, []).append(
                    dict(
                        plan_digest=self.request.key,
                        active_venue_tier=tier,
                        lease_expires_at=exp,
                        shard_count=count,
                    )
                )
            bindings = [
                {"owner": owner, "binding": item}
                for owner, group in by_owner.items()
                for item in group
            ]
            if status == "running" and not bindings:
                status = "in_progress"
            path = _snapshot(
                self.root,
                self.request,
                now=now,
                status=status,
                total=self.total,
                completed=len(self.completed),
                failed=len(self.failed),
                attempts=attempts,
                claimed_at=self.claimed_at,
                dispatch_digest=self.dispatch_digest,
                observation_digest=self.observation_digest,
                bindings=bindings,
            )
            if (
                path is None
                or self.total is None
                or (
                    status in _HELD
                    and status not in ("monitoring_24h_node_leases", "failed")
                )
            ):
                return
            sessions, cu = self.ledger.active_count_and_remaining_cu(now_ts=now)
            reaped, last = self.ledger.cumulative_reaped_orphans()
            low = cu <= Decimal(self.reaper.low_cu_threshold)
            _capacity(
                self.root,
                dict(
                    schema=DISPATCHER_STATUS_SCHEMA,
                    active_colab_sessions=sessions,
                    max_colab_sessions=self.ledger.max_concurrent_sessions,
                    available_tiers=self.reaper.available_tiers,
                    remaining_daily_cu=format(cu, "f"),
                    low_cu_alert=low,
                    online_research_nodes=nodes,
                    reaped_orphans=reaped,
                    last_orphan_reap_at=_stamp(last) if last is not None else None,
                    status="degraded_low_cu"
                    if low
                    else "healthy"
                    if sessions
                    else "idle",
                ),
                accepting=True,
                now=now,
                bindings=by_owner,
            )
