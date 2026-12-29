"""Multi-session Colab SQLite WAL ledger, `finally` teardown, and orphan session reaper.

Replaces single-session `active.json` with a concurrent WAL-mode SQLite ledger
(`colab_sessions.sqlite`), guarantees ephemeral credential wiping and `colab stop`
verification across `colab sessions` and `colab usage` (`Active assignments`) in
`finally` blocks, periodically reaps leaked/orphaned `research-*` instances after
controller crashes or delayed allocations, emits low Compute Unit (CU) alerts, and
writes the machine-readable `research_dispatcher` status JSON.
"""

from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from decimal import Decimal, ROUND_HALF_UP
import json
import os
from pathlib import Path
import re
import shutil
import sqlite3
import stat
import threading
import time
from typing import Any, Protocol, runtime_checkable

from ...core.source_events import observe
from ...core.research_dataset import HoldoutContaminationError, PrecisionViolationError
from ...core.research_plan import check_digest, check_int, decode, digest, encode
from ...core.study_v4 import GPU_TIERS, check_decimal_str
from ...data_layer.research_drive_snapshot import (
    CredentialBoundaryViolationError,
    ResearchSnapshotTransport,
)
from .storage import cli_env, command

DISPATCHER_STATUS_SCHEMA = "research-dispatcher-status.v1"

SESSION_LIFECYCLE_STATES: tuple[str, ...] = (
    "allocating",
    "bootstrapping",
    "running",
    "tearing_down",
    "stopped",
    "aborted_init",
    "reaped",
    "failed",
)
ACTIVE_SESSION_STATES: frozenset[str] = frozenset(
    {
        "allocating",
        "bootstrapping",
        "running",
        "tearing_down",
    }
)
TERMINAL_SESSION_STATES: frozenset[str] = frozenset(
    {
        "stopped",
        "aborted_init",
        "reaped",
        "failed",
    }
)

_RESEARCH_SESSION_NAME_RE = re.compile(r"research-[0-9a-f]{8,32}")
_SESSION_LINE_RE = re.compile(
    r"\[([^\]]+)\] ([a-zA-Z0-9_.-]+) \| Hardware: (\w+) \| Shape: .+ \| Variant: \w+"
)
_EMAIL_RE = re.compile(r"^Email:\s+(\S+@\S+)$", re.MULTILINE)
_ACTIVE_ASSIGNMENTS_RE = re.compile(r"^Active assignments:\s*(\d+)$", re.MULTILINE)
_CU_BALANCE_RE = re.compile(
    r"^(?:Compute units balance|Remaining compute units):\s*([0-9]+(?:\.[0-9]+)?)$",
    re.MULTILINE,
)


class ColabCliError(RuntimeError):
    """Base error for Colab CLI communication, quota, or session state verification."""


class ColabTierStockoutError(ColabCliError):
    """Requested GPU tier is currently out of stock or unavailable on Colab."""


class ColabRuntimeOomError(ColabCliError):
    """Remote Colab execution failed due to GPU CUDA out-of-memory."""


class ColabPreemptedError(ColabCliError):
    """Colab runtime was preempted or disconnected mid-shard execution."""


class ColabAssignmentMismatchError(ColabCliError):
    """`colab sessions` listing disagrees with `colab usage` `Active assignments`."""


class ColabQuotaExceededError(ColabCliError):
    """Concurrent session limit or Compute Unit budget ceiling reached in `colab_sessions.sqlite`."""


def format_rfc3339_utc(ts_seconds: int) -> str:
    return datetime.fromtimestamp(ts_seconds, tz=UTC).strftime("%Y-%m-%dT%H:%M:%SZ")


def _format_decimal_clean(value: Decimal) -> str:
    if isinstance(value, float) or type(value) is bool:
        raise PrecisionViolationError("Decimal formatter rejects float/bool")
    q = value.quantize(Decimal("0.0001"), rounding=ROUND_HALF_UP)
    text = format(q, "f")
    if "." in text:
        text = text.rstrip("0").rstrip(".") or "0"
    return text


def _check_safe_sqlite_files(path: Path, *, optional: bool = False) -> bool:
    present = False
    for suffix in ("", "-wal", "-shm", "-journal"):
        candidate = path.with_name(path.name + suffix)
        try:
            meta = candidate.lstat()
        except FileNotFoundError:
            if not suffix and not optional:
                raise
            continue
        if suffix and not present:
            raise ColabCliError("Colab session ledger sidecar exists without base DB")
        if (
            not stat.S_ISREG(meta.st_mode)
            or meta.st_nlink != 1
            or meta.st_uid != os.getuid()
            or (meta.st_mode & 0o077) != 0
        ):
            raise ColabCliError(
                "Unsafe colab_sessions.sqlite file permissions or ownership"
            )
        present = True
    return present


def _open_sessions_db(path: Path) -> sqlite3.Connection:
    parent = path.parent
    parent.mkdir(parents=True, mode=0o700, exist_ok=True)
    p_meta = parent.lstat()
    if not stat.S_ISDIR(p_meta.st_mode) or p_meta.st_uid != os.getuid():
        raise ColabCliError("Unsafe colab_sessions.sqlite parent directory")
    try:
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
    except FileExistsError:
        pass
    else:
        os.close(fd)
    _check_safe_sqlite_files(path)
    conn = sqlite3.connect(
        path.as_uri() + "?mode=rw",
        uri=True,
        timeout=15.0,
        check_same_thread=False,
    )
    conn.execute("PRAGMA trusted_schema=OFF")
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=FULL")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


@dataclass(frozen=True)
class ColabServerSession:
    """Single active assignment reported by `colab sessions`."""

    endpoint: str
    session_name: str
    hardware: str

    def to_dict(self) -> dict[str, str]:
        return {
            "endpoint": self.endpoint,
            "hardware": self.hardware,
            "session_name": self.session_name,
        }


@dataclass(frozen=True)
class ColabUsageReport:
    """Parsed `colab usage` assignment count and optional Compute Unit balance."""

    active_assignments: int
    remaining_compute_units: str | None = None

    def __post_init__(self) -> None:
        check_int(self.active_assignments, low=0, high=10_000)
        if self.remaining_compute_units is not None:
            check_decimal_str(
                self.remaining_compute_units,
                field_name="remaining_compute_units",
            )


def parse_colab_sessions_output(raw_text: str) -> dict[str, ColabServerSession]:
    """Parse `google-colab-cli 0.8.1` `colab sessions` output into `endpoint -> ColabServerSession`."""
    empty_marker = False
    sessions: dict[str, ColabServerSession] = {}
    for line in raw_text.strip().splitlines():
        if not line.strip() or line.startswith(
            (
                "[colab] Notice: ",
                "[colab] A new version of Colab CLI is available:",
                "[colab] You can run 'colab update",
                "[colab] Run '",
                "[colab] To silence this check,",
            )
        ):
            continue
        if re.fullmatch(r"\[colab\] Pruned [0-9]+ stale local session\(s\)\.", line):
            continue
        if line == "[colab] No active sessions found on server.":
            empty_marker = True
            continue
        match = _SESSION_LINE_RE.fullmatch(line)
        if not match or match.group(2) in sessions:
            raise ColabCliError("Unrecognized or duplicate Colab session listing row")
        endpoint = match.group(2)
        sessions[endpoint] = ColabServerSession(
            endpoint=endpoint,
            session_name=match.group(1),
            hardware=match.group(3),
        )
    if bool(sessions) == empty_marker:
        raise ColabCliError("Inconsistent empty Colab session response")
    return sessions


def parse_colab_usage_output(raw_text: str) -> ColabUsageReport:
    """Parse `colab usage` output for `Active assignments` and optional CU balance."""
    m_count = _ACTIVE_ASSIGNMENTS_RE.search(raw_text)
    if m_count is None:
        raise ColabCliError("Missing 'Active assignments' in colab usage output")
    active = int(m_count.group(1))
    m_cu = _CU_BALANCE_RE.search(raw_text)
    rem_cu: str | None = None
    if m_cu is not None:
        cu_str, _ = check_decimal_str(m_cu.group(1), field_name="colab_usage_cu")
        rem_cu = cu_str
    return ColabUsageReport(
        active_assignments=active,
        remaining_compute_units=rem_cu,
    )


@runtime_checkable
class ColabCliTransport(Protocol):
    """Pluggable `google-colab-cli 0.8.1` driver interface supporting parallel sessions."""

    def verify_version_and_account(
        self, expected_account_digest: str, *, deadline: float = float("inf")
    ) -> None: ...

    def list_sessions(
        self, *, deadline: float = float("inf")
    ) -> dict[str, ColabServerSession]: ...

    def usage(self, *, deadline: float = float("inf")) -> ColabUsageReport: ...

    def checked_sessions(
        self, *, deadline: float = float("inf")
    ) -> tuple[dict[str, ColabServerSession], ColabUsageReport]: ...

    def create_session(
        self,
        session_name: str,
        *,
        device: str,
        pre_existing_endpoints: Sequence[str],
        deadline: float = float("inf"),
        timeout: int = 120,
    ) -> ColabServerSession: ...

    def upload_file(
        self,
        session_name: str,
        local_path: Path,
        remote_path: str,
        *,
        deadline: float = float("inf"),
        timeout: int = 120,
    ) -> None: ...

    def exec_script(
        self,
        session_name: str,
        script_path: Path,
        *,
        timeout_seconds: int = 300,
        deadline: float = float("inf"),
    ) -> bytes: ...

    def download_file(
        self,
        session_name: str,
        remote_path: str,
        local_path: Path,
        *,
        deadline: float = float("inf"),
        timeout: int = 120,
    ) -> None: ...

    def stop_session(
        self,
        target_name_or_endpoint: str,
        *,
        deadline: float = float("inf"),
        timeout: int = 45,
    ) -> None: ...


class SubprocessColabCli:
    """Real `google-colab-cli 0.8.1` subprocess driver with Holdout & Drive-mount guards."""

    def __init__(
        self,
        config_root: Path,
        *,
        runner: Callable[..., bytes] = command,
    ) -> None:
        self._config_root = config_root
        self._config_root.mkdir(parents=True, mode=0o700, exist_ok=True)
        self._config_path = self._config_root / "sessions.json"
        self._runner = runner
        self._config_lock = threading.RLock()

    @observe("colab")
    def _invoke(
        self,
        *args: str,
        deadline: float = float("inf"),
        timeout: int = 45,
        serialize_config: bool = False,
    ) -> bytes:
        if self._config_path.is_symlink():
            raise ColabCliError("Refusing symlinked Colab sessions.json store")
        effective_timeout = min(float(timeout), deadline - time.monotonic())
        argv = ["colab", "--config", str(self._config_path), *args]
        if serialize_config:
            with self._config_lock:
                return self._runner(argv, effective_timeout, env=cli_env())
        return self._runner(argv, effective_timeout, env=cli_env())

    def verify_version_and_account(
        self, expected_account_digest: str, *, deadline: float = float("inf")
    ) -> None:
        check_digest(expected_account_digest)
        ver = self._invoke("version", deadline=deadline, serialize_config=True).strip()
        if ver != b"Version: 0.8.1":
            raise ColabCliError("Expected google-colab-cli 0.8.1")
        who = self._invoke("whoami", deadline=deadline, serialize_config=True).decode(
            "utf-8"
        )
        match = _EMAIL_RE.search(who)
        if not match:
            raise ColabCliError("Unable to verify Colab account identity")
        actual_digest = digest(match.group(1).lower().encode("utf-8"))
        if actual_digest != expected_account_digest:
            raise ColabCliError(
                "Colab CLI identity does not match authorized research account"
            )

    def list_sessions(
        self, *, deadline: float = float("inf")
    ) -> dict[str, ColabServerSession]:
        raw = self._invoke("sessions", deadline=deadline, serialize_config=True).decode(
            "utf-8"
        )
        return parse_colab_sessions_output(raw)

    def usage(self, *, deadline: float = float("inf")) -> ColabUsageReport:
        raw = self._invoke("usage", deadline=deadline, serialize_config=True).decode(
            "utf-8"
        )
        return parse_colab_usage_output(raw)

    def checked_sessions(
        self, *, deadline: float = float("inf")
    ) -> tuple[dict[str, ColabServerSession], ColabUsageReport]:
        with self._config_lock:
            sessions = self.list_sessions(deadline=deadline)
            usage_info = self.usage(deadline=deadline)
        if usage_info.active_assignments != len(sessions):
            raise ColabAssignmentMismatchError(
                f"Conflicting Colab assignment counts: sessions={len(sessions)} "
                f"vs usage.active_assignments={usage_info.active_assignments}"
            )
        return sessions, usage_info

    def create_session(
        self,
        session_name: str,
        *,
        device: str,
        pre_existing_endpoints: Sequence[str],
        deadline: float = float("inf"),
        timeout: int = 120,
    ) -> ColabServerSession:
        if not _RESEARCH_SESSION_NAME_RE.fullmatch(session_name):
            raise ColabCliError(
                f"Colab session_name must match 'research-<hex>', got {session_name!r}"
            )
        if device != "CPU" and device not in GPU_TIERS:
            raise ColabCliError(f"Unsupported Colab device tier {device!r}")
        gpu_args = ("--gpu", device) if device != "CPU" else ()
        with self._config_lock:
            self._invoke(
                "new",
                "-s",
                session_name,
                *gpu_args,
                deadline=deadline,
                timeout=timeout,
            )
            current, _ = self.checked_sessions(deadline=deadline)
        prior_set = set(pre_existing_endpoints)
        matches = [
            sess
            for ep, sess in current.items()
            if sess.session_name == session_name and ep not in prior_set
        ]
        if len(matches) != 1:
            raise ColabCliError(
                f"Cannot bind unique newly allocated Colab endpoint for {session_name}"
            )
        allocated = matches[0]
        if allocated.hardware != device:
            raise ColabCliError(
                f"Incorrect Colab hardware allocated: expected {device}, got {allocated.hardware}"
            )
        return allocated

    def upload_file(
        self,
        session_name: str,
        local_path: Path,
        remote_path: str,
        *,
        deadline: float = float("inf"),
        timeout: int = 120,
    ) -> None:
        for candidate in (local_path.name.lower(), remote_path.lower()):
            if "holdout" in candidate:
                raise HoldoutContaminationError(
                    f"Uploading holdout data to Colab is strictly forbidden: {remote_path!r}"
                )
            if "/content/drive" in candidate or "drive.mount" in candidate:
                raise CredentialBoundaryViolationError(
                    f"Uploading to /content/drive is strictly forbidden: {remote_path!r}"
                )
        if not remote_path.startswith("/content/"):
            raise ColabCliError("Colab upload remote_path must reside under /content/")
        self._invoke(
            "upload",
            "-s",
            session_name,
            str(local_path),
            remote_path,
            deadline=deadline,
            timeout=timeout,
        )

    def exec_script(
        self,
        session_name: str,
        script_path: Path,
        *,
        timeout_seconds: int = 300,
        deadline: float = float("inf"),
    ) -> bytes:
        source_text = script_path.read_text(encoding="utf-8")
        lowered = source_text.lower()
        if "drive.mount" in lowered or "/content/drive" in lowered:
            raise CredentialBoundaryViolationError(
                "google.colab.drive.mount and /content/drive are strictly forbidden in Colab scripts"
            )
        if "history-drive" in lowered or "catalog_key" in lowered:
            raise CredentialBoundaryViolationError(
                "Master history-drive / catalog_key references are forbidden in Colab scripts"
            )
        return self._invoke(
            "exec",
            "-s",
            session_name,
            "--timeout",
            str(max(1, int(timeout_seconds))),
            "-f",
            str(script_path),
            deadline=deadline,
            timeout=max(5, int(timeout_seconds) + 15),
        )

    def download_file(
        self,
        session_name: str,
        remote_path: str,
        local_path: Path,
        *,
        deadline: float = float("inf"),
        timeout: int = 120,
    ) -> None:
        if not remote_path.startswith("/content/"):
            raise ColabCliError(
                "Colab download remote_path must reside under /content/"
            )
        self._invoke(
            "download",
            "-s",
            session_name,
            remote_path,
            str(local_path),
            deadline=deadline,
            timeout=timeout,
        )

    def stop_session(
        self,
        target_name_or_endpoint: str,
        *,
        deadline: float = float("inf"),
        timeout: int = 45,
    ) -> None:
        if not target_name_or_endpoint or target_name_or_endpoint.startswith("-"):
            raise ColabCliError(
                f"Invalid stop target {target_name_or_endpoint!r}; 'stop --all' is forbidden"
            )
        self._invoke(
            "stop",
            "-s",
            target_name_or_endpoint,
            deadline=deadline,
            timeout=timeout,
            serialize_config=True,
        )


@dataclass(frozen=True)
class ColabSessionRecord:
    """Persisted row in WAL-mode `colab_sessions.sqlite`."""

    session_name: str
    endpoint: str | None
    account_digest: str
    plan_digest: str
    shard_id: str
    allocated_tier: str
    estimated_vram_mb: int
    reserved_cu: str
    actual_cu: str | None
    lease_expires_at: int
    pre_existing_endpoints: tuple[str, ...]
    lifecycle_state: str
    created_at: int
    updated_at: int
    stopped_at: int | None
    stop_reason: str | None

    def to_dict(self) -> dict[str, Any]:
        return {
            "account_digest": self.account_digest,
            "actual_cu": self.actual_cu,
            "allocated_tier": self.allocated_tier,
            "created_at": self.created_at,
            "endpoint": self.endpoint,
            "estimated_vram_mb": self.estimated_vram_mb,
            "lease_expires_at": self.lease_expires_at,
            "lifecycle_state": self.lifecycle_state,
            "plan_digest": self.plan_digest,
            "pre_existing_endpoints": list(self.pre_existing_endpoints),
            "reserved_cu": self.reserved_cu,
            "session_name": self.session_name,
            "shard_id": self.shard_id,
            "stop_reason": self.stop_reason,
            "stopped_at": self.stopped_at,
            "updated_at": self.updated_at,
        }


class ColabSessionLedger:
    """Concurrent multi-session quota & lifecycle ledger (`colab_sessions.sqlite`)."""

    def __init__(
        self,
        db_path: Path,
        *,
        max_concurrent_sessions: int = 4,
        cu_budget_limit: str = "30.0",
    ) -> None:
        check_int(max_concurrent_sessions, low=1, high=64)
        cu_str, cu_dec = check_decimal_str(
            cu_budget_limit, field_name="cu_budget_limit"
        )
        self.db_path = db_path
        self.max_concurrent_sessions = max_concurrent_sessions
        self.cu_budget_limit = cu_str
        self._cu_budget_decimal = cu_dec
        self._lock = threading.RLock()
        self.db = _open_sessions_db(db_path)
        with self._lock:
            self.db.executescript(
                """
                CREATE TABLE IF NOT EXISTS colab_sessions (
                    session_name TEXT PRIMARY KEY NOT NULL,
                    endpoint TEXT,
                    account_digest TEXT NOT NULL,
                    plan_digest TEXT NOT NULL,
                    shard_id TEXT NOT NULL,
                    allocated_tier TEXT NOT NULL,
                    estimated_vram_mb INTEGER NOT NULL CHECK(estimated_vram_mb >= 0),
                    reserved_cu TEXT NOT NULL,
                    actual_cu TEXT,
                    lease_expires_at INTEGER NOT NULL,
                    pre_existing_endpoints_json TEXT NOT NULL,
                    lifecycle_state TEXT NOT NULL CHECK(
                        lifecycle_state IN (
                            'allocating',
                            'bootstrapping',
                            'running',
                            'tearing_down',
                            'stopped',
                            'aborted_init',
                            'reaped',
                            'failed'
                        )
                    ),
                    created_at INTEGER NOT NULL,
                    updated_at INTEGER NOT NULL,
                    stopped_at INTEGER,
                    stop_reason TEXT
                ) STRICT;

                CREATE TABLE IF NOT EXISTS reaper_runs (
                    reap_seq INTEGER PRIMARY KEY AUTOINCREMENT,
                    reaped_at INTEGER NOT NULL,
                    reaped_count INTEGER NOT NULL CHECK(reaped_count >= 0),
                    reaped_sessions_json TEXT NOT NULL,
                    active_sessions_after INTEGER NOT NULL CHECK(active_sessions_after >= 0),
                    remaining_cu TEXT NOT NULL,
                    low_cu_alert INTEGER NOT NULL CHECK(low_cu_alert IN (0, 1))
                ) STRICT;
                """
            )

    def close(self) -> None:
        with self._lock:
            self.db.close()

    @staticmethod
    def _row_to_record(row: tuple[Any, ...]) -> ColabSessionRecord:
        return ColabSessionRecord(
            session_name=str(row[0]),
            endpoint=None if row[1] is None else str(row[1]),
            account_digest=str(row[2]),
            plan_digest=str(row[3]),
            shard_id=str(row[4]),
            allocated_tier=str(row[5]),
            estimated_vram_mb=int(row[6]),
            reserved_cu=str(row[7]),
            actual_cu=None if row[8] is None else str(row[8]),
            lease_expires_at=int(row[9]),
            pre_existing_endpoints=tuple(json.loads(str(row[10]))),
            lifecycle_state=str(row[11]),
            created_at=int(row[12]),
            updated_at=int(row[13]),
            stopped_at=None if row[14] is None else int(row[14]),
            stop_reason=None if row[15] is None else str(row[15]),
        )

    def _active_usage_locked(self, now_ts: int) -> tuple[int, Decimal]:
        rows = self.db.execute(
            """
            SELECT reserved_cu, actual_cu, lifecycle_state
            FROM colab_sessions
            WHERE stopped_at IS NULL OR created_at>=?
            """,
            (now_ts - 86_400,),
        ).fetchall()
        active_count = 0
        total_cu = Decimal("0")
        for res_cu, act_cu, state in rows:
            if state in ACTIVE_SESSION_STATES:
                active_count += 1
            cu_text = act_cu if act_cu is not None else res_cu
            _, cu_val = check_decimal_str(cu_text, field_name="session_cu")
            total_cu += cu_val
        return active_count, total_cu

    def active_count_and_remaining_cu(
        self, *, now_ts: int | None = None
    ) -> tuple[int, Decimal]:
        with self._lock:
            active_count, used_cu = self._active_usage_locked(
                int(time.time()) if now_ts is None else now_ts
            )
            rem_cu = max(Decimal("0"), self._cu_budget_decimal - used_cu)
            return active_count, rem_cu

    def reserve_session(
        self,
        *,
        session_name: str,
        account_digest: str,
        plan_digest: str,
        shard_id: str,
        allocated_tier: str,
        estimated_vram_mb: int,
        reserved_cu: str,
        lease_expires_at: int,
        pre_existing_endpoints: Sequence[str],
        max_attempts: int | None = None,
        plan_cu_limit: Decimal | None = None,
        now_ts: int | None = None,
    ) -> ColabSessionRecord:
        """Atomically reserve concurrency & CU budget in `colab_sessions.sqlite` BEFORE `colab new`."""
        if not _RESEARCH_SESSION_NAME_RE.fullmatch(session_name):
            raise ColabCliError(f"Invalid research session_name {session_name!r}")
        check_digest(account_digest)
        check_digest(plan_digest)
        if allocated_tier != "CPU" and allocated_tier not in GPU_TIERS:
            raise ColabCliError(f"Invalid allocated_tier {allocated_tier!r}")
        check_int(estimated_vram_mb, low=0, high=1_048_576)
        res_cu_str, res_cu_dec = check_decimal_str(
            reserved_cu, field_name="reserved_cu"
        )
        now = int(time.time()) if now_ts is None else now_ts
        check_int(lease_expires_at, low=now + 1, high=2**40)
        sorted_pre = sorted(set(str(ep) for ep in pre_existing_endpoints))

        with self._lock, self.db:
            self.db.execute("BEGIN IMMEDIATE")
            # A short Drive lease can expire before execution or teardown ends.
            # Only reconciliation or normal release frees this shard locally.
            if self.db.execute(
                """SELECT 1 FROM colab_sessions
                WHERE plan_digest=? AND shard_id=? AND stopped_at IS NULL LIMIT 1""",
                (plan_digest, shard_id),
            ).fetchone():
                raise ColabQuotaExceededError("Shard already has an active session")
            history = self.db.execute(
                """SELECT shard_id, COALESCE(actual_cu,reserved_cu) FROM colab_sessions
                   WHERE plan_digest=? AND stop_reason IS NOT 'allocation_denied'""",
                (plan_digest,),
            ).fetchall()
            if (
                max_attempts is not None
                and sum(prior == shard_id for prior, _ in history) >= max_attempts
            ):
                raise ColabQuotaExceededError(
                    f"Exhausted {max_attempts} Colab retry attempts for {shard_id}"
                )
            if (
                plan_cu_limit is not None
                and sum((Decimal(value) for _, value in history), Decimal(0))
                + res_cu_dec
                > plan_cu_limit
            ):
                raise ColabQuotaExceededError("Plan Compute Unit budget exhausted")
            active_count, used_cu = self._active_usage_locked(now)
            if active_count >= self.max_concurrent_sessions:
                raise ColabQuotaExceededError(
                    f"Concurrent Colab session limit reached ({active_count}/{self.max_concurrent_sessions})"
                )
            if used_cu + res_cu_dec > self._cu_budget_decimal:
                rem = max(Decimal("0"), self._cu_budget_decimal - used_cu)
                raise ColabQuotaExceededError(
                    f"Colab Compute Unit budget exhausted: remaining={rem}, requested={res_cu_dec}"
                )
            self.db.execute(
                """
                INSERT INTO colab_sessions(
                    session_name, endpoint, account_digest, plan_digest, shard_id,
                    allocated_tier, estimated_vram_mb, reserved_cu, actual_cu,
                    lease_expires_at, pre_existing_endpoints_json, lifecycle_state,
                    created_at, updated_at, stopped_at, stop_reason
                ) VALUES(?, NULL, ?, ?, ?, ?, ?, ?, NULL, ?, ?, 'allocating', ?, ?, NULL, NULL)
                """,
                (
                    session_name,
                    account_digest,
                    plan_digest,
                    shard_id,
                    allocated_tier,
                    estimated_vram_mb,
                    res_cu_str,
                    lease_expires_at,
                    encode(sorted_pre).decode("ascii"),
                    now,
                    now,
                ),
            )
            row = self.db.execute(
                "SELECT * FROM colab_sessions WHERE session_name=?",
                (session_name,),
            ).fetchone()
            assert row is not None
            return self._row_to_record(row)

    def bind_endpoint_and_state(
        self,
        session_name: str,
        *,
        endpoint: str | None = None,
        lifecycle_state: str,
        now_ts: int | None = None,
    ) -> ColabSessionRecord:
        if lifecycle_state not in ACTIVE_SESSION_STATES:
            raise ColabCliError(
                f"bind_endpoint_and_state expects active state, got {lifecycle_state!r}"
            )
        now = int(time.time()) if now_ts is None else now_ts
        with self._lock, self.db:
            self.db.execute("BEGIN IMMEDIATE")
            if endpoint is not None:
                updated = self.db.execute(
                    """
                    UPDATE colab_sessions
                    SET endpoint=?, lifecycle_state=?, updated_at=?
                    WHERE session_name=?
                    """,
                    (endpoint, lifecycle_state, now, session_name),
                ).rowcount
            else:
                updated = self.db.execute(
                    """
                    UPDATE colab_sessions
                    SET lifecycle_state=?, updated_at=?
                    WHERE session_name=?
                    """,
                    (lifecycle_state, now, session_name),
                ).rowcount
            if not updated:
                raise ColabCliError(f"Unknown Colab session {session_name!r}")
            row = self.db.execute(
                "SELECT * FROM colab_sessions WHERE session_name=?",
                (session_name,),
            ).fetchone()
            assert row is not None
            return self._row_to_record(row)

    def mark_terminal(
        self,
        session_name: str,
        *,
        lifecycle_state: str,
        actual_cu: str | None = None,
        stop_reason: str | None = None,
        now_ts: int | None = None,
    ) -> ColabSessionRecord:
        if lifecycle_state not in TERMINAL_SESSION_STATES:
            raise ColabCliError(
                f"mark_terminal expects terminal state, got {lifecycle_state!r}"
            )
        if actual_cu is not None:
            check_decimal_str(actual_cu, field_name="actual_cu")
        now = int(time.time()) if now_ts is None else now_ts
        with self._lock, self.db:
            self.db.execute("BEGIN IMMEDIATE")
            cur = self.db.execute(
                "SELECT reserved_cu, actual_cu FROM colab_sessions WHERE session_name=?",
                (session_name,),
            ).fetchone()
            if cur is None:
                raise ColabCliError(f"Unknown Colab session {session_name!r}")
            settled_cu = (
                actual_cu
                if actual_cu is not None
                else (cur[1] if cur[1] is not None else cur[0])
            )
            self.db.execute(
                """
                UPDATE colab_sessions
                SET lifecycle_state=?, actual_cu=?, updated_at=?, stopped_at=?, stop_reason=?
                WHERE session_name=?
                """,
                (
                    lifecycle_state,
                    settled_cu,
                    now,
                    now,
                    stop_reason,
                    session_name,
                ),
            )
            row = self.db.execute(
                "SELECT * FROM colab_sessions WHERE session_name=?",
                (session_name,),
            ).fetchone()
            assert row is not None
            return self._row_to_record(row)

    def get_session(self, session_name: str) -> ColabSessionRecord | None:
        with self._lock:
            row = self.db.execute(
                "SELECT * FROM colab_sessions WHERE session_name=?",
                (session_name,),
            ).fetchone()
            return None if row is None else self._row_to_record(row)

    def list_sessions(
        self, *, states: Collection[str] | None = None
    ) -> tuple[ColabSessionRecord, ...]:
        with self._lock:
            rows = self.db.execute(
                "SELECT * FROM colab_sessions ORDER BY created_at ASC, session_name ASC"
            ).fetchall()
        records = [self._row_to_record(r) for r in rows]
        if states is not None:
            allowed = set(states)
            records = [r for r in records if r.lifecycle_state in allowed]
        return tuple(records)

    def record_reaper_run(
        self,
        *,
        reaped_at: int,
        reaped_sessions: Sequence[str],
        active_sessions_after: int,
        remaining_cu: str,
        low_cu_alert: bool,
    ) -> int:
        """Record a periodic orphan reaper execution and return cumulative reaped orphan count."""
        check_decimal_str(remaining_cu, field_name="remaining_cu")
        with self._lock, self.db:
            self.db.execute("BEGIN IMMEDIATE")
            self.db.execute(
                """
                INSERT INTO reaper_runs(
                    reaped_at, reaped_count, reaped_sessions_json,
                    active_sessions_after, remaining_cu, low_cu_alert
                ) VALUES(?, ?, ?, ?, ?, ?)
                """,
                (
                    reaped_at,
                    len(reaped_sessions),
                    encode(list(reaped_sessions)).decode("ascii"),
                    active_sessions_after,
                    remaining_cu,
                    1 if low_cu_alert else 0,
                ),
            )
            total_row = self.db.execute(
                "SELECT COALESCE(SUM(reaped_count), 0) FROM reaper_runs"
            ).fetchone()
            return int(total_row[0]) if total_row is not None else 0

    def cumulative_reaped_orphans(self) -> tuple[int, int | None]:
        """Return `(total_reaped_orphans, last_reaped_at_ts)`."""
        with self._lock:
            row = self.db.execute(
                "SELECT COALESCE(SUM(reaped_count), 0), MAX(reaped_at) FROM reaper_runs"
            ).fetchone()
            if row is None:
                return 0, None
            return int(row[0]), (None if row[1] is None else int(row[1]))


def wipe_sensitive_scratch(
    scratch_dir: Path | None,
    *,
    wipe_callbacks: Sequence[Callable[[], None]] = (),
) -> None:
    """Zero-overwrite temporary credential/context files and delete session scratch directory."""
    for cb in wipe_callbacks:
        try:
            cb()
        except Exception:
            pass
    if scratch_dir is None or not scratch_dir.exists():
        return
    if scratch_dir.is_symlink():
        scratch_dir.unlink(missing_ok=True)
        return
    for item in sorted(scratch_dir.rglob("*"), reverse=True):
        try:
            if item.is_symlink():
                item.unlink(missing_ok=True)
            elif item.is_file():
                size = item.stat().st_size
                if 0 < size <= 1024 * 1024:
                    with item.open("r+b") as handle:
                        handle.write(b"\x00" * size)
                        handle.flush()
                        os.fsync(handle.fileno())
                item.unlink(missing_ok=True)
        except OSError:
            pass
    shutil.rmtree(scratch_dir, ignore_errors=True)


def teardown_colab_session(
    *,
    cli: ColabCliTransport,
    ledger: ColabSessionLedger,
    session_name: str,
    terminal_state: str = "stopped",
    actual_cu: str | None = None,
    stop_reason: str = "normal_completion",
    scratch_dir: Path | None = None,
    wipe_callbacks: Sequence[Callable[[], None]] = (),
    now_ts: int | None = None,
) -> ColabSessionRecord:
    """Guaranteed `finally`-block Colab teardown: wipe secrets, `colab stop`, verify `sessions` + `usage`."""
    if terminal_state not in TERMINAL_SESSION_STATES:
        raise ColabCliError(f"Invalid terminal_state {terminal_state!r}")
    now = int(time.time()) if now_ts is None else now_ts

    # 1. Always scrub temporary pull tokens and local scratch first, even if CLI fails.
    wipe_sensitive_scratch(scratch_dir, wipe_callbacks=wipe_callbacks)

    rec = ledger.get_session(session_name)
    if rec is None:
        raise ColabCliError(f"Cannot tear down unregistered session {session_name!r}")
    if rec.lifecycle_state in TERMINAL_SESSION_STATES:
        return rec

    ledger.bind_endpoint_and_state(
        session_name,
        endpoint=rec.endpoint,
        lifecycle_state="tearing_down",
        now_ts=now,
    )

    current_sessions, _ = cli.checked_sessions()
    pre_existing = set(rec.pre_existing_endpoints)
    target_to_stop: str | None = None
    matched_endpoint: str | None = rec.endpoint

    if matched_endpoint is not None and matched_endpoint in current_sessions:
        srv = current_sessions[matched_endpoint]
        if matched_endpoint in pre_existing or srv.session_name not in (
            session_name,
            "?",
        ):
            raise ColabCliError(
                f"Session ownership changed on endpoint {matched_endpoint}; refusing unsafe stop"
            )
        target_to_stop = (
            session_name if srv.session_name == session_name else matched_endpoint
        )
    else:
        by_name = [
            srv
            for ep, srv in current_sessions.items()
            if srv.session_name == session_name and ep not in pre_existing
        ]
        if len(by_name) > 1:
            raise ColabCliError(f"Ambiguous server sessions matching {session_name!r}")
        if len(by_name) == 1:
            matched_endpoint = by_name[0].endpoint
            target_to_stop = session_name

    if target_to_stop is not None:
        cli.stop_session(target_to_stop)

    # Cross-check BOTH `colab sessions` AND `colab usage` (`Active assignments`) after stop!
    after_sessions, after_usage = cli.checked_sessions()
    if after_usage.active_assignments != len(after_sessions):
        raise ColabAssignmentMismatchError(
            "Post-teardown Colab assignment count mismatch"
        )
    if (matched_endpoint is not None and matched_endpoint in after_sessions) or any(
        srv.session_name == session_name for srv in after_sessions.values()
    ):
        raise ColabCliError(
            f"Colab teardown unconfirmed: {session_name} still active in server assignments"
        )

    return ledger.mark_terminal(
        session_name,
        lifecycle_state=terminal_state,
        actual_cu=actual_cu,
        stop_reason=stop_reason,
        now_ts=now,
    )


def discover_online_research_nodes(
    research_out_transport: ResearchSnapshotTransport | None,
    *,
    now_ts: int,
    heartbeat_ttl_seconds: int = 300,
) -> list[dict[str, Any]]:
    """Scan `nodes/*/gpu-capability-manifest.v1.json` on `research-out` for online 24h nodes."""
    if research_out_transport is None:
        return []
    try:
        files = research_out_transport.list_files("nodes")
    except Exception:
        return []
    online: list[dict[str, Any]] = []
    for relpath in sorted(files):
        if not relpath.endswith("gpu-capability-manifest.v1.json"):
            continue
        try:
            raw = decode(research_out_transport.get_bytes(relpath, max_bytes=65_536))
        except Exception:
            continue
        if (
            not isinstance(raw, dict)
            or raw.get("schema") != "gpu-capability-manifest.v1"
        ):
            continue
        probed_at = raw.get("probed_at")
        status = str(raw.get("status", "offline"))
        if type(probed_at) is not int or status == "offline":
            continue
        expires_at = probed_at + heartbeat_ttl_seconds
        if now_ts >= expires_at:
            continue
        devices = raw.get("gpu_devices") or []
        first_dev = devices[0] if isinstance(devices, list) and devices else {}
        gpu_model = (
            str(first_dev.get("model_name"))
            if isinstance(first_dev, Mapping) and first_dev.get("model_name")
            else str(raw.get("gpu_tier", "NONE"))
        )
        vram_mb = (
            int(first_dev.get("total_vram_mb", 0))
            if isinstance(first_dev, Mapping)
            else 0
        )
        online.append(
            {
                "cuda_version": raw.get("cuda_runtime_version"),
                "expires_at": format_rfc3339_utc(expires_at),
                "gpu_model": gpu_model,
                "node_id": str(raw.get("node_id", "unknown-node")),
                "state": status,
                "verification_mode": str(
                    raw.get("verification_mode", "simulated_verification")
                ),
                "verified_at": format_rfc3339_utc(probed_at),
                "vram_mb": vram_mb,
            }
        )
    online.sort(key=lambda item: str(item["node_id"]))
    return online


def _require_bool(value: object, field_name: str) -> bool:
    if type(value) is not bool:
        raise ValueError(f"{field_name} must be a boolean")
    return value


def write_dispatcher_status_json(
    status_json_path: Path,
    *,
    status: str,
    active_colab_sessions: int,
    max_colab_sessions: int,
    last_orphan_reap_at: str | None,
    reaped_orphans: int,
    online_research_nodes: Sequence[Mapping[str, Any]],
    available_tiers: Sequence[str] = GPU_TIERS,
    remaining_daily_cu: str = "0",
    low_cu_alert: bool = False,
) -> dict[str, Any]:
    """Atomically write the canonical `research_dispatcher` status JSON file (`0o600`)."""
    check_int(active_colab_sessions, low=0, high=1024)
    check_int(max_colab_sessions, low=1, high=1024)
    check_int(reaped_orphans, low=0, high=10**9)
    cu_text, _ = check_decimal_str(remaining_daily_cu, field_name="remaining_daily_cu")
    checked_alert = _require_bool(low_cu_alert, "low_cu_alert")

    payload: dict[str, Any] = {
        "active_colab_sessions": active_colab_sessions,
        "available_tiers": list(available_tiers),
        "last_orphan_reap_at": last_orphan_reap_at,
        "low_cu_alert": checked_alert,
        "max_colab_sessions": max_colab_sessions,
        "online_research_nodes": [dict(node) for node in online_research_nodes],
        "reaped_orphans": reaped_orphans,
        "remaining_daily_cu": cu_text,
        "schema": DISPATCHER_STATUS_SCHEMA,
        "status": status,
    }
    status_json_path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
    raw_bytes = encode(payload)
    tmp_path = status_json_path.with_name(f".tmp-{status_json_path.name}-{os.getpid()}")
    fd = os.open(
        tmp_path,
        os.O_CREAT | os.O_TRUNC | os.O_WRONLY | os.O_NOFOLLOW,
        0o600,
    )
    try:
        os.write(fd, raw_bytes)
        os.fsync(fd)
    finally:
        os.close(fd)
    os.replace(tmp_path, status_json_path)
    return payload


@dataclass(frozen=True)
class OrphanReapReport:
    """Result of a single `OrphanSessionReaper` reconciliation pass."""

    reaped_at: int
    reaped_at_rfc3339: str
    reaped_sessions: tuple[str, ...]
    cumulative_reaped_orphans: int
    active_colab_sessions: int
    remaining_daily_cu: str
    low_cu_alert: bool
    alerts: tuple[str, ...]
    dispatcher_status: dict[str, Any]


class OrphanSessionReaper:
    """Periodic reconciler stopping leaked/orphaned `research-*` Colab sessions and writing status JSON."""

    def __init__(
        self,
        *,
        cli: ColabCliTransport,
        ledger: ColabSessionLedger,
        status_json_path: Path,
        low_cu_threshold: str = "5.0",
        available_tiers: Sequence[str] = GPU_TIERS,
        stale_allocating_seconds: int = 120,
    ) -> None:
        _, threshold_dec = check_decimal_str(
            low_cu_threshold, field_name="low_cu_threshold"
        )
        check_int(stale_allocating_seconds, low=5, high=86_400)
        self.cli = cli
        self.ledger = ledger
        self.status_json_path = status_json_path
        self.low_cu_threshold = low_cu_threshold
        self._low_cu_threshold_dec = threshold_dec
        self.available_tiers = tuple(available_tiers)
        self.stale_allocating_seconds = stale_allocating_seconds

    def reap_once(
        self,
        *,
        now_ts: int | None = None,
        assume_controller_crashed: bool = False,
        policy_remaining_cu: str | None = None,
        health_paused_reason: str | None = None,
        research_out_transport: ResearchSnapshotTransport | None = None,
        online_research_nodes_override: Sequence[Mapping[str, Any]] | None = None,
    ) -> OrphanReapReport:
        """Reconcile `colab sessions` + `colab usage` against `colab_sessions.sqlite` and stop orphans."""
        now = int(time.time()) if now_ts is None else now_ts
        server_sessions, server_usage = self.cli.checked_sessions()
        all_records = self.ledger.list_sessions()
        by_name = {rec.session_name: rec for rec in all_records}
        by_endpoint = {
            rec.endpoint: rec for rec in all_records if rec.endpoint is not None
        }

        # Union of pre-existing non-managed endpoints known before our allocations.
        protected_pre_existing: set[str] = set()
        for rec in all_records:
            protected_pre_existing.update(rec.pre_existing_endpoints)

        valid_live_names: set[str] = set()
        valid_live_endpoints: set[str] = set()
        stale_ledger_rows: list[ColabSessionRecord] = []

        for rec in all_records:
            if rec.lifecycle_state not in ACTIVE_SESSION_STATES:
                continue
            is_expired = now >= rec.lease_expires_at
            is_stale_init = rec.lifecycle_state in (
                "allocating",
                "tearing_down",
            ) and (now - rec.updated_at >= self.stale_allocating_seconds)
            if assume_controller_crashed or is_expired or is_stale_init:
                stale_ledger_rows.append(rec)
            else:
                valid_live_names.add(rec.session_name)
                if rec.endpoint is not None:
                    valid_live_endpoints.add(rec.endpoint)

        orphans_to_stop: list[tuple[str, str, str | None]] = []
        # Tuple: (stop_target, display_label, ledger_session_name_if_known)
        for endpoint, srv in sorted(server_sessions.items()):
            sname = srv.session_name
            owner = by_endpoint.get(endpoint)
            bound = (
                owner is not None
                and owner.lifecycle_state in ACTIVE_SESSION_STATES
                and endpoint not in owner.pre_existing_endpoints
                and sname in ("?", owner.session_name)
            )
            if endpoint in protected_pre_existing and not bound:
                continue
            if sname.startswith("research-"):
                record = by_name.get(sname)
                if record is not None and (
                    record.endpoint not in (None, endpoint)
                    or endpoint in record.pre_existing_endpoints
                ):
                    continue
                if record is None and not (
                    assume_controller_crashed and stale_ledger_rows
                ):
                    continue
                if sname not in valid_live_names:
                    orphans_to_stop.append(
                        (sname, sname, sname if sname in by_name else None)
                    )
            elif sname == "?":
                owner = by_endpoint.get(endpoint)
                if owner is not None and owner.session_name not in valid_live_names:
                    orphans_to_stop.append(
                        (endpoint, owner.session_name, owner.session_name)
                    )
                elif (
                    owner is None
                    and endpoint not in protected_pre_existing
                    and any(
                        r.endpoint is None and endpoint not in r.pre_existing_endpoints
                        for r in stale_ledger_rows
                    )
                ):
                    orphans_to_stop.append(
                        (endpoint, f"orphan-endpoint:{endpoint}", None)
                    )

        reaped_labels: list[str] = []
        reaped_ledger_names: set[str] = set()
        for stop_target, label, ledger_name in orphans_to_stop:
            self.cli.stop_session(stop_target)
            reaped_labels.append(label)
            if ledger_name is not None:
                reaped_ledger_names.add(ledger_name)

        # Confirm server sessions + `Active assignments` dropped cleanly!
        after_sessions, after_usage = self.cli.checked_sessions()
        if after_usage.active_assignments != len(after_sessions):
            raise ColabAssignmentMismatchError(
                "Post-reap Colab assignment count mismatch"
            )
        for stop_target, label, _ in orphans_to_stop:
            if stop_target in after_sessions or any(
                s.session_name == stop_target for s in after_sessions.values()
            ):
                raise ColabCliError(
                    f"Orphan session reaper failed to confirm termination of {label}"
                )

        # Reconcile stale/reaped rows in SQLite WAL ledger so active count is exact.
        for rec in stale_ledger_rows:
            still_on_server = (
                rec.endpoint is not None and rec.endpoint in after_sessions
            ) or any(
                s.session_name == rec.session_name for s in after_sessions.values()
            )
            if not still_on_server:
                self.ledger.mark_terminal(
                    rec.session_name,
                    lifecycle_state="reaped",
                    stop_reason="orphan_reaper_reconciled",
                    now_ts=now,
                )
                if (
                    rec.session_name not in reaped_ledger_names
                    and rec.session_name in reaped_labels
                ):
                    reaped_ledger_names.add(rec.session_name)

        for ledger_name in sorted(reaped_ledger_names):
            cur = by_name.get(ledger_name)
            if cur is not None and cur.lifecycle_state in ACTIVE_SESSION_STATES:
                self.ledger.mark_terminal(
                    ledger_name,
                    lifecycle_state="reaped",
                    stop_reason="orphan_reaped_on_server",
                    now_ts=now,
                )

        active_ledger_count, ledger_rem_cu = self.ledger.active_count_and_remaining_cu(
            now_ts=now
        )
        effective_cu = ledger_rem_cu
        if policy_remaining_cu is not None:
            _, pol_cu = check_decimal_str(
                policy_remaining_cu, field_name="policy_remaining_cu"
            )
            effective_cu = min(effective_cu, pol_cu)
        if after_usage.remaining_compute_units is not None:
            _, srv_cu = check_decimal_str(
                after_usage.remaining_compute_units,
                field_name="server_remaining_cu",
            )
            effective_cu = min(effective_cu, srv_cu)

        rem_cu_str = _format_decimal_clean(effective_cu)
        low_cu = effective_cu <= self._low_cu_threshold_dec
        alerts: list[str] = []
        if reaped_labels:
            alerts.append(f"reaped_orphan_sessions:{','.join(reaped_labels)}")
        if low_cu:
            alerts.append(
                f"low_compute_units_balance:{rem_cu_str}<={self.low_cu_threshold}"
            )
        if health_paused_reason:
            alerts.append(f"production_health_guard_paused:{health_paused_reason}")

        managed_active_on_server = sum(
            1 for s in after_sessions.values() if s.session_name.startswith("research-")
        )
        active_sessions_reported = max(active_ledger_count, managed_active_on_server)

        cumulative_reaped = self.ledger.record_reaper_run(
            reaped_at=now,
            reaped_sessions=reaped_labels,
            active_sessions_after=active_sessions_reported,
            remaining_cu=rem_cu_str,
            low_cu_alert=low_cu,
        )

        if online_research_nodes_override is not None:
            online_nodes = [dict(n) for n in online_research_nodes_override]
        else:
            online_nodes = discover_online_research_nodes(
                research_out_transport, now_ts=now
            )

        if health_paused_reason:
            status_code = "paused_health_guard"
        elif low_cu:
            status_code = "degraded_low_cu"
        elif active_sessions_reported > 0:
            status_code = "healthy"
        else:
            status_code = "idle"

        reap_rfc3339 = format_rfc3339_utc(now)
        status_doc = write_dispatcher_status_json(
            self.status_json_path,
            status=status_code,
            active_colab_sessions=active_sessions_reported,
            max_colab_sessions=self.ledger.max_concurrent_sessions,
            last_orphan_reap_at=reap_rfc3339,
            reaped_orphans=cumulative_reaped,
            online_research_nodes=online_nodes,
            available_tiers=self.available_tiers,
            remaining_daily_cu=rem_cu_str,
            low_cu_alert=low_cu,
        )

        return OrphanReapReport(
            reaped_at=now,
            reaped_at_rfc3339=reap_rfc3339,
            reaped_sessions=tuple(reaped_labels),
            cumulative_reaped_orphans=cumulative_reaped,
            active_colab_sessions=active_sessions_reported,
            remaining_daily_cu=rem_cu_str,
            low_cu_alert=low_cu,
            alerts=tuple(alerts),
            dispatcher_status=status_doc,
        )
