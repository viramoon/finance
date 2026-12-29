"""One-time revocable `study-policy-grant.v1` and SQLite WAL derived-grant ledger.

Eliminates per-task manual `study-grant.v2` (`waiting_grant`) bottlenecks and
the 64-file `grants/` directory cap while preserving 100% compatibility with
manual `study-grant.v2` files and `exchange.check_grant`.

Hard security invariants:
1. A request payload can NEVER self-authorize, override limits, or expand budget.
2. `PolicyGrantV1` NEVER grants `"holdout"` or `sole_evaluator=True`; Holdout
   partitions remain physically isolated behind manual evaluator authority.
3. Revocation or expiry fails closed immediately across all derived grants.
4. All daily Compute Unit (CU) budgets use exact `Decimal` strings (zero `float`).
"""

from collections.abc import Callable, Mapping, Sequence
from contextlib import closing
from dataclasses import dataclass
from decimal import Decimal
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import time
from typing import Any

from ...core.object_ref import Envelope, ObjectContractError, ObjectRef
from ...core.research_dataset import PrecisionViolationError
from ...core.research_plan import MAX_RECORD, check_digest, check_int, digest, encode
from ...core.study_evidence import EvidenceRequest
from ...core.study_request import Request
from ...core.study_v4 import (
    GPU_TIERS,
    MATRIX_LAYOUTS,
    SCHEMA_V4,
    TASK_TYPES as V4_TASK_TYPES,
    StudyRequestV4,
    check_decimal_str,
    decode_strict_json,
    parse_utc_nanos_str,
)
from .storage import Drive, Folder, external, read_file

POLICY_GRANT_SCHEMA = "study-policy-grant.v1"
MANUAL_GRANT_SCHEMA = "study-grant.v2"
ROLLING_DAY_SECONDS = 86_400

POLICY_ROLES: tuple[str, ...] = (
    "publisher",
    "worker",
    "reporter",
    "controller",
)
ALLOWED_STUDY_SCHEMAS: tuple[str, ...] = (
    "research.v2",
    "research.v3",
    SCHEMA_V4,
)
LEGACY_TEMPLATES: tuple[str, ...] = (
    "daily-ridge-v1",
    "prediction-audit-v1",
    "drawdown-audit-v1",
    "expiry-pricing-v1",
    "intraday-direction-v1",
    "event-surprise-v1",
    "decision-window-v1",
    "news-window-v1",
)
ALL_TASK_AND_TEMPLATE_TYPES: tuple[str, ...] = (
    *LEGACY_TEMPLATES,
    *V4_TASK_TYPES,
)
ROLE_PURPOSES: dict[str, tuple[str, ...]] = {
    "publisher": ("publish", "report"),
    "worker": ("research", "gpu"),
    "reporter": ("report",),
    "controller": ("publish", "research", "report", "gpu"),
}
FORBIDDEN_SELF_AUTH_KEYS: frozenset[str] = frozenset(
    {
        "grant",
        "policy_grant",
        "study_grant",
        "override_budget",
        "allow_holdout",
        "sole_evaluator",
        "bypass_policy",
    }
)

_SLUG_RE = re.compile(r"[a-z0-9][a-z0-9_.-]{0,63}")
_FOLDER_ID_RE = re.compile(r"(?:local|[A-Za-z0-9_][A-Za-z0-9_.-]{2,159})")
_PREFIX_RE = re.compile(r"[a-z0-9][a-z0-9_./-]{0,63}")


class PolicyGrantError(PermissionError):
    """Raised when a policy grant or derived authorization fails validation."""

    def __init__(self, message: str, *, missing_items: Sequence[str] = ()) -> None:
        super().__init__(message)
        self.missing_items: tuple[str, ...] = tuple(missing_items)


def _require_bool(value: object, name: str) -> bool:
    if type(value) is not bool:
        raise ValueError(f"{name} must be a boolean")
    return value


def _normalize_unique_tuple(
    items: object,
    *,
    field_name: str,
    allowed: Sequence[str] | None = None,
    pattern: re.Pattern[str] | None = None,
    allow_empty: bool = False,
    max_len: int = 32,
) -> tuple[str, ...]:
    if isinstance(items, (str, bytes)) or not isinstance(items, Sequence):
        raise ValueError(f"{field_name} must be a sequence of strings")
    if not allow_empty and len(items) == 0:
        raise ValueError(f"{field_name} must be non-empty")
    if len(items) > max_len:
        raise ValueError(f"{field_name} exceeds maximum length {max_len}")
    seen: set[str] = set()
    out: list[str] = []
    for raw in items:
        if not isinstance(raw, str) or not raw:
            raise ValueError(f"{field_name} entries must be non-empty strings")
        if allowed is not None and raw not in allowed:
            raise ValueError(f"Unsupported {field_name} entry {raw!r}")
        if pattern is not None and not pattern.fullmatch(raw):
            raise ValueError(f"Invalid format in {field_name} entry {raw!r}")
        if raw in seen:
            raise ValueError(f"Duplicate entry {raw!r} in {field_name}")
        seen.add(raw)
        out.append(raw)
    return tuple(out)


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
            raise PolicyGrantError("Policy ledger sidecar exists without base database")
        if (
            not stat.S_ISREG(meta.st_mode)
            or meta.st_nlink != 1
            or meta.st_uid != os.getuid()
            or (meta.st_mode & 0o077) != 0
        ):
            raise PolicyGrantError("Unsafe policy ledger file permissions or ownership")
        present = True
    return present


def _open_policy_db(path: Path) -> sqlite3.Connection:
    parent = path.parent
    parent.mkdir(parents=True, mode=0o700, exist_ok=True)
    p_meta = parent.lstat()
    if not stat.S_ISDIR(p_meta.st_mode) or p_meta.st_uid != os.getuid():
        raise PolicyGrantError("Unsafe policy ledger parent directory")
    try:
        fd = os.open(path, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600)
    except FileExistsError:
        pass
    else:
        os.close(fd)
    _check_safe_sqlite_files(path)
    conn = sqlite3.connect(path.as_uri() + "?mode=rw", uri=True, timeout=5)
    conn.execute("PRAGMA trusted_schema=OFF")
    conn.execute("PRAGMA journal_mode=WAL")
    conn.execute("PRAGMA synchronous=FULL")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


def _read_private_grant_dict(path: Path) -> dict[str, Any]:
    raw = read_file(external(path), MAX_RECORD, private=True)
    return decode_strict_json(raw, max_bytes=MAX_RECORD)


def _folder_destination(folder: Folder) -> str:
    return folder.folder_id if isinstance(folder, Drive) else "local"


def ensure_no_self_authorization(raw_payload: Mapping[str, Any]) -> None:
    """Reject any request dictionary attempting to embed self-authorizing grant fields."""
    forbidden = sorted(set(raw_payload.keys()) & FORBIDDEN_SELF_AUTH_KEYS)
    if forbidden:
        raise PolicyGrantError(
            f"Self-authorizing fields forbidden in request payload: {forbidden}",
            missing_items=[f"self_authorization_forbidden:{k}" for k in forbidden],
        )


@dataclass(frozen=True)
class PolicyGrantV1:
    """One-time operator-issued revocable policy grant (`study-policy-grant.v1`)."""

    schema: str
    policy_id: str
    role: str
    trusted_submitters: tuple[str, ...]
    allowed_schemas: tuple[str, ...]
    allowed_task_types: tuple[str, ...]
    allowed_matrix_layouts: tuple[str, ...]
    max_parallel_shards: int
    allowed_dataset_prefixes: tuple[str, ...]
    require_hosted_colab_license: bool
    input_root_folder_id: str
    output_root_folder_id: str
    allowed_gpu_tiers: tuple[str, ...]
    max_concurrent_sessions: int
    max_study_wall_seconds: int
    max_daily_gpu_seconds: int
    max_daily_compute_units: str
    issued_at: int
    expires_at: int
    revoked: bool = False

    def __post_init__(self) -> None:
        if self.schema != POLICY_GRANT_SCHEMA:
            raise ValueError(
                f"Expected schema {POLICY_GRANT_SCHEMA!r}, got {self.schema!r}"
            )
        if not isinstance(self.policy_id, str) or not _SLUG_RE.fullmatch(
            self.policy_id
        ):
            raise ValueError("Invalid policy_id")
        if self.role not in POLICY_ROLES:
            raise ValueError(f"Unsupported role {self.role!r}")
        _normalize_unique_tuple(
            self.trusted_submitters,
            field_name="trusted_submitters",
            pattern=_SLUG_RE,
        )
        _normalize_unique_tuple(
            self.allowed_schemas,
            field_name="allowed_schemas",
            allowed=ALLOWED_STUDY_SCHEMAS,
        )
        _normalize_unique_tuple(
            self.allowed_task_types,
            field_name="allowed_task_types",
            allowed=ALL_TASK_AND_TEMPLATE_TYPES,
        )
        _normalize_unique_tuple(
            self.allowed_matrix_layouts,
            field_name="allowed_matrix_layouts",
            allowed=MATRIX_LAYOUTS,
            allow_empty="research.v4" not in self.allowed_schemas,
        )
        check_int(self.max_parallel_shards, low=1, high=32)
        prefixes = _normalize_unique_tuple(
            self.allowed_dataset_prefixes,
            field_name="allowed_dataset_prefixes",
            pattern=_PREFIX_RE,
        )
        for pfx in prefixes:
            if any(tok.lower() == "holdout" for tok in re.split(r"[/._-]", pfx) if tok):
                raise ValueError(
                    f"Holdout prefix {pfx!r} is forbidden in allowed_dataset_prefixes"
                )
        _require_bool(self.require_hosted_colab_license, "require_hosted_colab_license")
        if not isinstance(
            self.input_root_folder_id, str
        ) or not _FOLDER_ID_RE.fullmatch(self.input_root_folder_id):
            raise ValueError("Invalid input_root_folder_id")
        if not isinstance(
            self.output_root_folder_id, str
        ) or not _FOLDER_ID_RE.fullmatch(self.output_root_folder_id):
            raise ValueError("Invalid output_root_folder_id")
        if (
            self.input_root_folder_id != "local"
            and self.input_root_folder_id == self.output_root_folder_id
        ):
            raise ValueError(
                "input_root_folder_id and output_root_folder_id must be distinct Drive folders"
            )
        _normalize_unique_tuple(
            self.allowed_gpu_tiers,
            field_name="allowed_gpu_tiers",
            allowed=GPU_TIERS,
            allow_empty=True,
            max_len=4,
        )
        check_int(self.max_concurrent_sessions, low=1, high=64)
        check_int(self.max_study_wall_seconds, low=30, high=86_400)
        check_int(self.max_daily_gpu_seconds, low=0, high=86_400 * 64)
        _, max_cu = check_decimal_str(
            self.max_daily_compute_units, field_name="max_daily_compute_units"
        )
        if max_cu > Decimal(1_000_000):
            raise ValueError("max_daily_compute_units exceeds ceiling")
        check_int(self.issued_at, low=1, high=2**40)
        check_int(self.expires_at, low=self.issued_at + 1, high=2**40)
        _require_bool(self.revoked, "revoked")

    @property
    def max_daily_cu_decimal(self) -> Decimal:
        return Decimal(self.max_daily_compute_units)

    def to_dict(self) -> dict[str, Any]:
        return {
            "allowed_dataset_prefixes": list(self.allowed_dataset_prefixes),
            "allowed_gpu_tiers": list(self.allowed_gpu_tiers),
            "allowed_matrix_layouts": list(self.allowed_matrix_layouts),
            "allowed_schemas": list(self.allowed_schemas),
            "allowed_task_types": list(self.allowed_task_types),
            "expires_at": self.expires_at,
            "input_root_folder_id": self.input_root_folder_id,
            "issued_at": self.issued_at,
            "max_concurrent_sessions": self.max_concurrent_sessions,
            "max_daily_compute_units": self.max_daily_compute_units,
            "max_daily_gpu_seconds": self.max_daily_gpu_seconds,
            "max_parallel_shards": self.max_parallel_shards,
            "max_study_wall_seconds": self.max_study_wall_seconds,
            "output_root_folder_id": self.output_root_folder_id,
            "policy_id": self.policy_id,
            "require_hosted_colab_license": self.require_hosted_colab_license,
            "revoked": self.revoked,
            "role": self.role,
            "schema": self.schema,
            "trusted_submitters": list(self.trusted_submitters),
        }

    @property
    def key(self) -> str:
        return digest(encode(self.to_dict()))

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "PolicyGrantV1":
        expected = {
            "schema",
            "policy_id",
            "role",
            "trusted_submitters",
            "allowed_schemas",
            "allowed_task_types",
            "allowed_matrix_layouts",
            "max_parallel_shards",
            "allowed_dataset_prefixes",
            "require_hosted_colab_license",
            "input_root_folder_id",
            "output_root_folder_id",
            "allowed_gpu_tiers",
            "max_concurrent_sessions",
            "max_study_wall_seconds",
            "max_daily_gpu_seconds",
            "max_daily_compute_units",
            "issued_at",
            "expires_at",
            "revoked",
        }
        if not isinstance(raw, Mapping) or set(raw.keys()) != expected:
            missing = sorted(
                expected - set(raw.keys() if isinstance(raw, Mapping) else ())
            )
            extra = sorted(
                set(raw.keys() if isinstance(raw, Mapping) else ()) - expected
            )
            raise ValueError(
                f"Invalid PolicyGrantV1 fields: missing={missing}, extra={extra}"
            )
        for seq_key in (
            "trusted_submitters",
            "allowed_schemas",
            "allowed_task_types",
            "allowed_matrix_layouts",
            "allowed_dataset_prefixes",
            "allowed_gpu_tiers",
        ):
            if not isinstance(raw[seq_key], list):
                raise ValueError(f"{seq_key} must be a JSON list")

        return cls(
            schema=raw["schema"],
            policy_id=raw["policy_id"],
            role=raw["role"],
            trusted_submitters=tuple(raw["trusted_submitters"]),
            allowed_schemas=tuple(raw["allowed_schemas"]),
            allowed_task_types=tuple(raw["allowed_task_types"]),
            allowed_matrix_layouts=tuple(raw["allowed_matrix_layouts"]),
            max_parallel_shards=raw["max_parallel_shards"],
            allowed_dataset_prefixes=tuple(raw["allowed_dataset_prefixes"]),
            require_hosted_colab_license=raw["require_hosted_colab_license"],
            input_root_folder_id=raw["input_root_folder_id"],
            output_root_folder_id=raw["output_root_folder_id"],
            allowed_gpu_tiers=tuple(raw["allowed_gpu_tiers"]),
            max_concurrent_sessions=raw["max_concurrent_sessions"],
            max_study_wall_seconds=raw["max_study_wall_seconds"],
            max_daily_gpu_seconds=raw["max_daily_gpu_seconds"],
            max_daily_compute_units=raw["max_daily_compute_units"],
            issued_at=raw["issued_at"],
            expires_at=raw["expires_at"],
            revoked=raw["revoked"],
        )

    @classmethod
    def load_file(cls, path: Path) -> "PolicyGrantV1":
        return cls.from_dict(_read_private_grant_dict(path))

    def write_private_file(self, path: Path) -> None:
        path.parent.mkdir(parents=True, mode=0o700, exist_ok=True)
        payload = encode(self.to_dict())
        fd = os.open(
            path,
            os.O_CREAT | os.O_TRUNC | os.O_WRONLY | os.O_NOFOLLOW,
            0o600,
        )
        try:
            os.write(fd, payload)
            os.fsync(fd)
        finally:
            os.close(fd)


@dataclass(frozen=True)
class PolicyEvaluationResult:
    """Outcome of checking & deriving a request-bound grant from `PolicyGrantV1`."""

    approved: bool
    status: str
    policy_id: str
    request_key: str
    derivation_id: str | None
    cohort: str | None
    derived_grant_v2: dict[str, Any] | None
    missing_items: tuple[str, ...]
    remaining_daily_gpu_seconds: int
    remaining_daily_compute_units: str
    active_sessions: int


class PolicyGrantLedger:
    """SQLite WAL ledger (`derived_grants.sqlite`) deriving request-bound receipts & charges."""

    def __init__(self, db_path: Path) -> None:
        self.db_path = db_path
        self.db = _open_policy_db(db_path)
        self.db.executescript(
            """
            CREATE TABLE IF NOT EXISTS policies (
                policy_id TEXT PRIMARY KEY NOT NULL,
                policy_digest TEXT NOT NULL,
                canonical_json TEXT NOT NULL,
                revoked INTEGER NOT NULL CHECK(revoked IN (0, 1)),
                updated_at INTEGER NOT NULL
            ) STRICT;

            CREATE TABLE IF NOT EXISTS derived_grants (
                derivation_id TEXT PRIMARY KEY NOT NULL,
                policy_id TEXT NOT NULL REFERENCES policies(policy_id),
                policy_digest TEXT NOT NULL,
                request_key TEXT NOT NULL,
                schema_name TEXT NOT NULL,
                task_type TEXT NOT NULL,
                submitter TEXT NOT NULL,
                purposes_json TEXT NOT NULL,
                grant_v2_json TEXT NOT NULL,
                cohort TEXT NOT NULL,
                derived_at INTEGER NOT NULL,
                expires_at INTEGER NOT NULL,
                UNIQUE(policy_id, policy_digest, request_key)
            ) STRICT;

            CREATE TABLE IF NOT EXISTS prior_attempts (
                derivation_id TEXT NOT NULL REFERENCES derived_grants(derivation_id),
                policy_id TEXT NOT NULL,
                actual_gpu_seconds INTEGER NOT NULL,
                actual_cu TEXT NOT NULL,
                started_at INTEGER NOT NULL
            ) STRICT;
            CREATE TABLE IF NOT EXISTS usage_charges (
                derivation_id TEXT PRIMARY KEY NOT NULL REFERENCES derived_grants(derivation_id),
                policy_id TEXT NOT NULL REFERENCES policies(policy_id),
                request_key TEXT NOT NULL,
                session_id TEXT NOT NULL,
                gpu_tier TEXT NOT NULL,
                reserved_gpu_seconds INTEGER NOT NULL CHECK(reserved_gpu_seconds >= 0),
                actual_gpu_seconds INTEGER CHECK(actual_gpu_seconds IS NULL OR actual_gpu_seconds >= 0),
                reserved_cu TEXT NOT NULL,
                actual_cu TEXT,
                state TEXT NOT NULL CHECK(state IN ('active', 'settled', 'released', 'revoked')),
                started_at INTEGER NOT NULL,
                settled_at INTEGER
            ) STRICT;

            CREATE TABLE IF NOT EXISTS colab_charges (
                session_name TEXT PRIMARY KEY,
                shard_id TEXT NOT NULL,
                derivation_id TEXT NOT NULL REFERENCES derived_grants(derivation_id),
                policy_id TEXT NOT NULL REFERENCES policies(policy_id),
                reserved_gpu_seconds INTEGER NOT NULL CHECK(reserved_gpu_seconds >= 0),
                actual_gpu_seconds INTEGER CHECK(actual_gpu_seconds IS NULL OR actual_gpu_seconds >= 0),
                reserved_cu TEXT NOT NULL,
                actual_cu TEXT,
                started_at INTEGER NOT NULL,
                settled_at INTEGER
            ) STRICT;
            CREATE INDEX IF NOT EXISTS per_grant_colab ON colab_charges(derivation_id);
            """
        )

    def close(self) -> None:
        self.db.close()

    def register_policy(
        self, policy: PolicyGrantV1, *, now_ts: int | None = None
    ) -> str:
        now = int(time.time()) if now_ts is None else now_ts
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            prior = self.db.execute(
                "SELECT revoked FROM policies WHERE policy_id=?",
                (policy.policy_id,),
            ).fetchone()
            # A previously revoked policy_id stays permanently revoked unless a new policy_id is issued.
            revoked_flag = 1 if (policy.revoked or (prior and prior[0] == 1)) else 0
            self.db.execute(
                """
                INSERT INTO policies(policy_id, policy_digest, canonical_json, revoked, updated_at)
                VALUES(?, ?, ?, ?, ?)
                ON CONFLICT(policy_id) DO UPDATE SET
                    policy_digest=excluded.policy_digest,
                    canonical_json=excluded.canonical_json,
                    revoked=MAX(policies.revoked, excluded.revoked),
                    updated_at=excluded.updated_at
                """,
                (
                    policy.policy_id,
                    policy.key,
                    encode(policy.to_dict()).decode("ascii"),
                    revoked_flag,
                    now,
                ),
            )
        return policy.key

    def revoke_policy(self, policy_id: str, *, now_ts: int | None = None) -> None:
        now = int(time.time()) if now_ts is None else now_ts
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            updated = self.db.execute(
                "UPDATE policies SET revoked=1, updated_at=? WHERE policy_id=?",
                (now, policy_id),
            ).rowcount
            if not updated:
                raise PolicyGrantError(
                    f"Unknown policy_id {policy_id!r}",
                    missing_items=[f"unknown_policy:{policy_id}"],
                )
            self.db.execute(
                """
                UPDATE usage_charges
                SET state='revoked', settled_at=COALESCE(settled_at, ?)
                WHERE policy_id=? AND state='active'
                """,
                (now, policy_id),
            )

    def is_policy_revoked(self, policy_id: str) -> bool:
        row = self.db.execute(
            "SELECT revoked FROM policies WHERE policy_id=?", (policy_id,)
        ).fetchone()
        return bool(row and row[0] == 1)

    def rolling_usage(self, policy_id: str, *, now_ts: int) -> tuple[int, Decimal, int]:
        """Return `(used_gpu_seconds_24h, used_cu_24h, active_concurrent_sessions)`."""
        window_start = now_ts - ROLLING_DAY_SECONDS
        rows = self.db.execute(
            """
            SELECT COALESCE(actual_gpu_seconds, reserved_gpu_seconds),
                   COALESCE(actual_cu, reserved_cu), state='active'
            FROM usage_charges
            WHERE policy_id=? AND state!='released' AND (state='active' OR started_at>=?)
              AND NOT EXISTS (SELECT 1 FROM colab_charges c
                              WHERE c.derivation_id=usage_charges.derivation_id)
            UNION ALL
            SELECT COALESCE(actual_gpu_seconds, reserved_gpu_seconds),
                   COALESCE(actual_cu, reserved_cu), settled_at IS NULL
            FROM colab_charges
            WHERE policy_id=? AND (settled_at IS NULL OR started_at>=?)
            UNION ALL SELECT actual_gpu_seconds,actual_cu,0 FROM prior_attempts
            WHERE policy_id=? AND started_at>=?
            """,
            (policy_id, window_start, policy_id, window_start, policy_id, window_start),
        )
        gpu_sec = 0
        cu_total = Decimal("0")
        active = 0
        for gpu, cu, pending in rows:
            gpu_sec += gpu
            cu_total += check_decimal_str(cu, field_name="ledger_cu")[1]
            active += pending
        return gpu_sec, cu_total, active

    def reserve_colab_session(
        self,
        policy: PolicyGrantV1,
        request: StudyRequestV4,
        derivation_id: str,
        *,
        session_name: str,
        shard_id: str,
        gpu_seconds: int,
        compute_units: str,
        now_ts: int,
    ) -> None:
        """Reserve each worker under a write lock, including pending siblings."""
        cu = check_decimal_str(compute_units, field_name="reserved_cu")[1]
        check_int(gpu_seconds, low=0, high=86_400 * 30)
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            if (
                not self.db.execute(
                    """SELECT 1 FROM derived_grants AS d JOIN policies AS p USING(policy_id,policy_digest)
                   WHERE d.derivation_id=? AND d.request_key=? AND d.policy_id=?
                     AND d.policy_digest=? AND p.revoked=0 AND d.expires_at>?""",
                    (derivation_id, request.key, policy.policy_id, policy.key, now_ts),
                ).fetchone()
                or now_ts >= policy.expires_at
            ):
                raise PolicyGrantError("Invalid or expired Colab authorization")
            used_gpu, used_cu, active = self.rolling_usage(
                policy.policy_id, now_ts=now_ts
            )
            history = self.db.execute(
                """SELECT shard_id, COALESCE(actual_cu,reserved_cu)
                   FROM colab_charges JOIN derived_grants USING(derivation_id)
                   WHERE request_key=?""",
                (request.key,),
            ).fetchall()
            if (
                sum(prior == shard_id for prior, _ in history)
                >= request.budget.max_attempts
            ):
                raise PolicyGrantError(
                    f"Exhausted {request.budget.max_attempts} Colab retry attempts for {shard_id}"
                )
            if (
                sum((Decimal(value) for _, value in history), Decimal(0)) + cu
                > request.budget.max_cu_decimal
            ):
                raise PolicyGrantError("Plan Compute Unit budget exhausted")
            if active >= policy.max_concurrent_sessions:
                raise PolicyGrantError("concurrent_sessions_exhausted")
            if used_gpu + gpu_seconds > policy.max_daily_gpu_seconds:
                raise PolicyGrantError("daily_gpu_seconds_exhausted")
            if used_cu + cu > policy.max_daily_cu_decimal:
                raise PolicyGrantError("daily_compute_units_exhausted")
            self.db.execute(
                """INSERT INTO colab_charges(
                     session_name,shard_id,derivation_id,policy_id,reserved_gpu_seconds,reserved_cu,started_at
                   ) VALUES(?,?,?,?,?,?,?)""",
                (
                    session_name,
                    shard_id,
                    derivation_id,
                    policy.policy_id,
                    gpu_seconds,
                    compute_units,
                    now_ts,
                ),
            )

    def settle_colab_session(
        self,
        session_name: str,
        *,
        gpu_seconds: int | None,
        compute_units: str,
        now_ts: int,
    ) -> None:
        """Settle at most once. Reaper recovery retains the authorized GPU limit if unmeasured."""
        check_decimal_str(compute_units, field_name="actual_cu")
        with self.db:
            changed = self.db.execute(
                """UPDATE colab_charges SET actual_gpu_seconds=COALESCE(?,reserved_gpu_seconds),
                         actual_cu=?, settled_at=?
                   WHERE session_name=? AND settled_at IS NULL""",
                (gpu_seconds, compute_units, now_ts, session_name),
            ).rowcount
            if changed:
                # Keep the original per-grant audit total, but use individual
                # attempts (each with its own window) for rolling admission.
                derivation_id = self.db.execute(
                    "SELECT derivation_id FROM colab_charges WHERE session_name=?",
                    (session_name,),
                ).fetchone()[0]
                settled = self.db.execute(
                    "SELECT actual_gpu_seconds,actual_cu FROM colab_charges WHERE derivation_id=? AND settled_at IS NOT NULL",
                    (derivation_id,),
                ).fetchall()
                self.db.execute(
                    """UPDATE usage_charges SET actual_gpu_seconds=?,actual_cu=?,state='settled',settled_at=?
                       WHERE derivation_id=?""",
                    (
                        sum(seconds for seconds, _ in settled),
                        str(sum((Decimal(cu) for _, cu in settled), Decimal(0))),
                        now_ts,
                        derivation_id,
                    ),
                )

    def pending_colab_sessions(self, policy_id: str) -> tuple[str, ...]:
        return tuple(
            row[0]
            for row in self.db.execute(
                "SELECT session_name FROM colab_charges WHERE policy_id=? AND settled_at IS NULL",
                (policy_id,),
            )
        )

    def _extract_request_profile(
        self,
        request: Request | EvidenceRequest | StudyRequestV4,
        *,
        legacy_wall_seconds: int = 600,
        legacy_cu: str = "1.0",
    ) -> dict[str, Any]:
        if isinstance(request, StudyRequestV4):
            refs = request.all_input_refs()
            needs_gpu = request.compute in ("prefer_gpu", "gpu_only")
            return {
                "schema": request.schema,
                "key": request.key,
                "snapshot": request.snapshot,
                "expires_at": request.expires_at,
                "task_type": request.task_type,
                "matrix_layout": request.matrix_mode.layout,
                "parallel_shards": request.matrix_mode.max_parallel_shards,
                "ref_ids": tuple(r.id for r in refs),
                "refs": refs,
                "execution_venue": request.execution_venue,
                "needs_gpu": needs_gpu,
                "preferred_tiers": request.gpu_policy.preferred_tiers,
                "wall_seconds": request.budget.max_wall_seconds,
                "requested_gpu_seconds": request.budget.max_wall_seconds
                if needs_gpu
                else 0,
                "requested_cu": Decimal(request.budget.max_compute_units),
            }
        if isinstance(request, EvidenceRequest):
            ref_ids = (f"{request.category}/{request.source_id}",)
        else:
            ref_ids = (
                ("synthetic/daily_ridge",)
                if request.snapshot == "synthetic"
                else (f"snapshot/{request.research_id}",)
            )
        needs_gpu = request.compute in ("prefer_gpu", "gpu_only")
        _, cu_dec = check_decimal_str(legacy_cu, field_name="legacy_cu")
        return {
            "schema": request.schema,
            "key": request.key,
            "snapshot": request.snapshot,
            "expires_at": request.expires_at,
            "task_type": request.template,
            "matrix_layout": None,
            "parallel_shards": 1,
            "ref_ids": ref_ids,
            "refs": (),
            "execution_venue": "local_worker",
            "needs_gpu": needs_gpu,
            "preferred_tiers": (),
            "wall_seconds": legacy_wall_seconds,
            "requested_gpu_seconds": legacy_wall_seconds if needs_gpu else 0,
            "requested_cu": cu_dec,
        }

    def evaluate_and_derive(
        self,
        policy: PolicyGrantV1,
        request: Request | EvidenceRequest | StudyRequestV4,
        *,
        purpose: str,
        submitter: str = "local_admin",
        input_destination: str | None = None,
        output_destination: str | None = None,
        catalog_envelopes: Mapping[tuple[str, str, str], Envelope] | None = None,
        session_id: str = "default-session",
        retry_derivation: str | None = None,
        allocated_gpu_tier: str | None = None,
        legacy_wall_seconds: int = 600,
        legacy_cu: str = "1.0",
        colab_per_session: bool = False,
        now_ts: int | None = None,
    ) -> PolicyEvaluationResult:
        """Verify request against policy + rolling daily balance and deterministically derive receipt."""
        now = int(time.time()) if now_ts is None else now_ts
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            # Register/sync policy row first so revocation monotonic latch applies.
            prior = self.db.execute(
                "SELECT revoked FROM policies WHERE policy_id=?",
                (policy.policy_id,),
            ).fetchone()
            is_revoked = bool(policy.revoked or (prior and prior[0] == 1))
            self.db.execute(
                """
                INSERT INTO policies(policy_id, policy_digest, canonical_json, revoked, updated_at)
                VALUES(?, ?, ?, ?, ?)
                ON CONFLICT(policy_id) DO UPDATE SET
                    policy_digest=excluded.policy_digest,
                    canonical_json=excluded.canonical_json,
                    revoked=MAX(policies.revoked, excluded.revoked),
                    updated_at=excluded.updated_at
                """,
                (
                    policy.policy_id,
                    policy.key,
                    encode(policy.to_dict()).decode("ascii"),
                    1 if is_revoked else 0,
                    now,
                ),
            )

            used_gpu, used_cu, active_sessions = self.rolling_usage(
                policy.policy_id, now_ts=now
            )
            rem_gpu = max(0, policy.max_daily_gpu_seconds - used_gpu)
            rem_cu = max(Decimal("0"), policy.max_daily_cu_decimal - used_cu)

            prof = self._extract_request_profile(
                request,
                legacy_wall_seconds=legacy_wall_seconds,
                legacy_cu=legacy_cu,
            )
            missing: list[str] = []

            if is_revoked:
                missing.append("policy_revoked")
            if now < policy.issued_at:
                missing.append("policy_not_yet_valid")
            if now >= policy.expires_at:
                missing.append("policy_expired")
            if now >= prof["expires_at"]:
                missing.append("request_expired")
            if prof["expires_at"] > policy.expires_at:
                missing.append("request_expires_after_policy")
            if purpose == "holdout":
                missing.append("holdout_requires_manual_sole_evaluator_grant")
            elif purpose not in ROLE_PURPOSES.get(policy.role, ()):
                missing.append(f"purpose_not_permitted_for_role:{purpose}")
            if submitter not in policy.trusted_submitters:
                missing.append(f"untrusted_submitter:{submitter}")
            if prof["schema"] not in policy.allowed_schemas:
                missing.append(f"disallowed_schema:{prof['schema']}")
            if prof["task_type"] not in policy.allowed_task_types:
                missing.append(f"disallowed_task_type:{prof['task_type']}")
            if (
                prof["matrix_layout"] is not None
                and prof["matrix_layout"] not in policy.allowed_matrix_layouts
            ):
                missing.append(f"disallowed_matrix_layout:{prof['matrix_layout']}")
            if prof["parallel_shards"] > policy.max_parallel_shards:
                missing.append(
                    f"parallel_shards_exceeded:{prof['parallel_shards']}>{policy.max_parallel_shards}"
                )

            if (
                input_destination is not None
                and input_destination != policy.input_root_folder_id
            ):
                missing.append(f"destination_mismatch:input={input_destination}")
            if (
                output_destination is not None
                and output_destination != policy.output_root_folder_id
            ):
                missing.append(f"destination_mismatch:output={output_destination}")

            for ref_id in prof["ref_ids"]:
                if any(
                    tok.lower() == "holdout"
                    for tok in re.split(r"[/._-]", ref_id)
                    if tok
                ):
                    missing.append(f"holdout_partition_forbidden:{ref_id}")
                elif not any(
                    ref_id.startswith(pfx) for pfx in policy.allowed_dataset_prefixes
                ):
                    missing.append(f"disallowed_dataset_prefix:{ref_id}")

            check_colab_license = (
                policy.require_hosted_colab_license
                or prof["execution_venue"] == "hosted_colab"
            )
            if check_colab_license and prof["refs"]:
                cutoff_ns = (
                    parse_utc_nanos_str(request.as_of_ns, field_name="as_of_ns")
                    if isinstance(request, StudyRequestV4)
                    else now * 1_000_000_000
                )
                for ref in prof["refs"]:
                    assert isinstance(ref, ObjectRef)
                    if catalog_envelopes is None:
                        missing.append(f"missing_catalog_envelope:{ref.id}")
                        continue
                    env = catalog_envelopes.get(ref.identity_slot)
                    if env is None:
                        missing.append(f"missing_catalog_envelope:{ref.id}")
                    elif env.visibility_partition != "dev":
                        missing.append(f"holdout_partition_forbidden:{ref.id}")
                    elif not env.license.allows_target("hosted_colab", at_ns=cutoff_ns):
                        missing.append(f"hosted_colab_license_missing:{ref.id}")

            if prof["wall_seconds"] > policy.max_study_wall_seconds:
                missing.append(
                    f"study_wall_seconds_exceeded:{prof['wall_seconds']}>{policy.max_study_wall_seconds}"
                )

            if prof["needs_gpu"] or purpose == "gpu":
                if not policy.allowed_gpu_tiers:
                    missing.append("gpu_not_allowed_by_policy")
                elif prof["preferred_tiers"]:
                    disallowed = [
                        t
                        for t in prof["preferred_tiers"]
                        if t not in policy.allowed_gpu_tiers
                    ]
                    if len(disallowed) == len(prof["preferred_tiers"]):
                        missing.append("disallowed_gpu_tier:" + ",".join(disallowed))
                if (
                    allocated_gpu_tier is not None
                    and allocated_gpu_tier != "CPU"
                    and allocated_gpu_tier not in policy.allowed_gpu_tiers
                ):
                    missing.append(f"disallowed_gpu_tier:{allocated_gpu_tier}")

            # Check existing derivation for idempotent re-verification of same request.
            existing = self.db.execute(
                """
                SELECT derivation_id, grant_v2_json, cohort, purposes_json
                FROM derived_grants
                WHERE policy_id=? AND policy_digest=? AND request_key=?
                """,
                (policy.policy_id, policy.key, prof["key"]),
            ).fetchone()

            if retry_derivation is not None:
                if existing is None or existing[0] != retry_derivation:
                    missing.append("original_derivation_required")
                elif not self.db.execute(
                    "SELECT 1 FROM usage_charges WHERE derivation_id=? AND state='settled'",
                    (retry_derivation,),
                ).fetchone():
                    missing.append("settled_attempt_required")
            if existing is None or retry_derivation is not None:
                if active_sessions >= policy.max_concurrent_sessions:
                    missing.append(
                        f"concurrent_sessions_exhausted:{active_sessions}/{policy.max_concurrent_sessions}"
                    )
                if prof["requested_gpu_seconds"] > rem_gpu:
                    missing.append(
                        f"daily_gpu_seconds_exhausted:remaining={rem_gpu},requested={prof['requested_gpu_seconds']}"
                    )
                if prof["requested_cu"] > rem_cu:
                    missing.append(
                        f"daily_compute_units_exhausted:remaining={rem_cu},requested={prof['requested_cu']}"
                    )

            if missing:
                return PolicyEvaluationResult(
                    approved=False,
                    status="blocked_policy",
                    policy_id=policy.policy_id,
                    request_key=prof["key"],
                    derivation_id=None,
                    cohort=None,
                    derived_grant_v2=None,
                    missing_items=tuple(missing),
                    remaining_daily_gpu_seconds=rem_gpu,
                    remaining_daily_compute_units=str(rem_cu),
                    active_sessions=active_sessions,
                )

            if existing is not None:
                deriv_id, grant_json, cohort_hex, purposes_json = existing
                allowed_purposes = json.loads(purposes_json)
                if purpose not in allowed_purposes:
                    return PolicyEvaluationResult(
                        approved=False,
                        status="blocked_policy",
                        policy_id=policy.policy_id,
                        request_key=prof["key"],
                        derivation_id=None,
                        cohort=None,
                        derived_grant_v2=None,
                        missing_items=(f"purpose_not_in_derived_grant:{purpose}",),
                        remaining_daily_gpu_seconds=rem_gpu,
                        remaining_daily_compute_units=str(rem_cu),
                        active_sessions=active_sessions,
                    )
                if retry_derivation is not None:
                    self.db.execute(
                        """INSERT INTO prior_attempts
                    SELECT derivation_id,policy_id,actual_gpu_seconds,actual_cu,started_at
                    FROM usage_charges WHERE derivation_id=?""",
                        (retry_derivation,),
                    )
                    self.db.execute(
                        """UPDATE usage_charges SET state='active',actual_gpu_seconds=NULL,actual_cu=NULL,started_at=?,settled_at=NULL WHERE derivation_id=?""",
                        (now, retry_derivation),
                    )
                    active_sessions += 1
                    rem_gpu -= prof["requested_gpu_seconds"]
                    rem_cu -= prof["requested_cu"]
                return PolicyEvaluationResult(
                    approved=True,
                    status="reused_active_derivation",
                    policy_id=policy.policy_id,
                    request_key=prof["key"],
                    derivation_id=deriv_id,
                    cohort=cohort_hex,
                    derived_grant_v2=json.loads(grant_json),
                    missing_items=(),
                    remaining_daily_gpu_seconds=rem_gpu,
                    remaining_daily_compute_units=str(rem_cu),
                    active_sessions=active_sessions,
                )

            role_allowed = list(ROLE_PURPOSES[policy.role])
            if not (prof["needs_gpu"] and policy.allowed_gpu_tiers):
                role_allowed = [p for p in role_allowed if p != "gpu"]
            cohort_hex = digest(
                encode(["policy-cohort.v1", policy.policy_id, policy.key])
            )
            derived_grant = {
                "schema": MANUAL_GRANT_SCHEMA,
                "request": prof["key"],
                "snapshot": prof["snapshot"],
                "expires_at": prof["expires_at"],
                "input": policy.input_root_folder_id,
                "output": policy.output_root_folder_id,
                "purposes": role_allowed,
                "derive_non_display": True,
                "retain_outputs": True,
                "cross_device": True,
                "redistribute": False,
                "cohort": cohort_hex,
                "sole_evaluator": False,
            }
            derivation_id = digest(
                encode(
                    [
                        "derived-grant.v1",
                        policy.policy_id,
                        policy.key,
                        prof["key"],
                    ]
                )
            )
            chosen_tier = allocated_gpu_tier or (
                next(
                    (
                        t
                        for t in prof["preferred_tiers"]
                        if t in policy.allowed_gpu_tiers
                    ),
                    policy.allowed_gpu_tiers[0],
                )
                if prof["needs_gpu"] and policy.allowed_gpu_tiers
                else "CPU"
            )

            self.db.execute(
                """
                INSERT INTO derived_grants(
                    derivation_id, policy_id, policy_digest, request_key,
                    schema_name, task_type, submitter, purposes_json,
                    grant_v2_json, cohort, derived_at, expires_at
                ) VALUES(?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    derivation_id,
                    policy.policy_id,
                    policy.key,
                    prof["key"],
                    prof["schema"],
                    prof["task_type"],
                    submitter,
                    encode(role_allowed).decode("ascii"),
                    encode(derived_grant).decode("ascii"),
                    cohort_hex,
                    now,
                    prof["expires_at"],
                ),
            )
            self.db.execute(
                """
                INSERT INTO usage_charges(
                    derivation_id, policy_id, request_key, session_id, gpu_tier,
                    reserved_gpu_seconds, actual_gpu_seconds, reserved_cu, actual_cu,
                    state, started_at, settled_at
                ) VALUES(?, ?, ?, ?, ?, ?, NULL, ?, NULL, 'active', ?, NULL)
                """,
                (
                    derivation_id,
                    policy.policy_id,
                    prof["key"],
                    session_id,
                    chosen_tier,
                    prof["requested_gpu_seconds"],
                    str(prof["requested_cu"]),
                    now,
                ),
            )

            if colab_per_session:
                # The grant authorizes a plan. A monitoring-only pass uses no VM.
                self.db.execute(
                    "UPDATE usage_charges SET state='released', settled_at=? WHERE derivation_id=?",
                    (now, derivation_id),
                )
            new_rem_gpu = max(0, rem_gpu - prof["requested_gpu_seconds"])
            new_rem_cu = max(Decimal("0"), rem_cu - prof["requested_cu"])
            return PolicyEvaluationResult(
                approved=True,
                status="derived",
                policy_id=policy.policy_id,
                request_key=prof["key"],
                derivation_id=derivation_id,
                cohort=cohort_hex,
                derived_grant_v2=derived_grant,
                missing_items=(),
                remaining_daily_gpu_seconds=rem_gpu
                if colab_per_session
                else new_rem_gpu,
                remaining_daily_compute_units=str(
                    rem_cu if colab_per_session else new_rem_cu
                ),
                active_sessions=active_sessions + (0 if colab_per_session else 1),
            )

    def settle_charge(
        self,
        derivation_id: str,
        *,
        actual_gpu_seconds: int,
        actual_compute_units: str,
        now_ts: int | None = None,
    ) -> None:
        check_int(actual_gpu_seconds, low=0, high=86_400 * 64)
        check_decimal_str(actual_compute_units, field_name="actual_compute_units")
        now = int(time.time()) if now_ts is None else now_ts
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            updated = self.db.execute(
                """
                UPDATE usage_charges
                SET actual_gpu_seconds=?, actual_cu=?, state='settled', settled_at=?
                WHERE derivation_id=? AND state='active'
                """,
                (actual_gpu_seconds, actual_compute_units, now, derivation_id),
            ).rowcount
            if not updated:
                previous = self.db.execute(
                    "SELECT actual_gpu_seconds,actual_cu FROM usage_charges WHERE derivation_id=? AND state='settled'",
                    (derivation_id,),
                ).fetchone()
                if (
                    previous
                    and previous[0] == actual_gpu_seconds
                    and Decimal(previous[1]) == Decimal(actual_compute_units)
                ):
                    return
                raise PolicyGrantError(
                    f"No active charge found for derivation_id={derivation_id!r}"
                )


def verify_manual_study_grant_v2(
    grant: Mapping[str, Any],
    request: Request | EvidenceRequest | StudyRequestV4,
    *,
    purpose: str,
    input_destination: str,
    output_destination: str,
    now_ts: float,
) -> str:
    """Validate a per-request manual `study-grant.v2` dictionary (100% legacy compatible)."""
    if now_ts >= request.expires_at:
        raise PermissionError("Expired study")
    required = {
        "schema",
        "request",
        "snapshot",
        "expires_at",
        "input",
        "output",
        "purposes",
        "derive_non_display",
        "retain_outputs",
        "cross_device",
        "redistribute",
        "cohort",
        "sole_evaluator",
    }
    if set(grant.keys()) != required:
        raise PermissionError("Unrecognized study permission")
    check_int(grant["expires_at"], low=request.expires_at, high=2**40)
    allowed = grant["purposes"]
    if (
        grant["schema"] != MANUAL_GRANT_SCHEMA
        or grant["request"] != request.key
        or grant["snapshot"] != request.snapshot
        or grant["input"] != input_destination
        or grant["output"] != output_destination
        or not isinstance(allowed, list)
        or purpose not in allowed
        or not set(allowed) <= {"publish", "research", "report", "holdout", "gpu"}
        or grant["derive_non_display"] is not True
        or grant["retain_outputs"] is not True
        or grant["cross_device"] is not True
        or grant["redistribute"] is not False
        or type(grant["sole_evaluator"]) is not bool
        or (purpose == "holdout" and not grant["sole_evaluator"])
    ):
        raise PermissionError("Insufficient study permission")
    return check_digest(grant["cohort"])


def verify_exchange_policy_grant(
    inputs: Folder,
    outputs: Folder,
    ledger_dir: Path,
    raw_grant: Mapping[str, Any],
    request: Request | EvidenceRequest | StudyRequestV4,
    purpose: str,
    *,
    now: Callable[[], float] = time.time,
) -> str:
    """Hook called by `exchange.check_grant` when `--grant` points to `study-policy-grant.v1`."""
    now_val = int(now())
    try:
        policy = PolicyGrantV1.from_dict(raw_grant)
    except (ValueError, TypeError, ObjectContractError, PrecisionViolationError) as exc:
        raise PolicyGrantError("Invalid study-policy-grant.v1 document") from exc

    db_path = ledger_dir / "derived_grants.sqlite"
    with closing(PolicyGrantLedger(db_path)) as ledger:
        outcome = ledger.evaluate_and_derive(
            policy,
            request,
            purpose=purpose,
            input_destination=_folder_destination(inputs),
            output_destination=_folder_destination(outputs),
            now_ts=now_val,
        )
    if not outcome.approved or outcome.cohort is None:
        raise PolicyGrantError(
            "Policy auto-grant denied: " + ", ".join(outcome.missing_items),
            missing_items=outcome.missing_items,
        )
    return check_digest(outcome.cohort)
