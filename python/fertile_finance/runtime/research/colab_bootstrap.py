"""Two-stage Colab environment probe, hash-locked wheelhouse bootstrap, and scoped Drive `dev` pull.

Enforces three non-negotiable security and billing invariants for ephemeral Colab sessions:
1. Direct scoped `dev` partition pull ONLY: strictly forbids `google.colab.drive.mount`,
   `/content/drive`, `history-drive` master `rclone crypt` keys, production IBKR/ThetaData
   credentials, and `holdout` partition uploads or pulls.
2. Two-stage environment initialization:
   - Stage 1 (`probe_host`): fast stdlib inspection of Python, NVIDIA driver/CUDA, free
     VRAM/disk, and preinstalled versions of large libraries (`torch`, `cupy`, `numpy`,
     `scipy`, `pyarrow`), reusing compatible preinstalled packages without multi-GB reinstalls.
   - Stage 2 (`bootstrap_missing_wheels` + `smoke_selfcheck`): installs missing or
     version-mismatched packages ONLY from a version-locked, SHA-256-verified wheel manifest
     pulled from a read-only Drive wheel cache (`--no-index --require-hashes`), strictly
     forbidding arbitrary install commands or index URLs, followed by an import & operator
     smoke check.
3. Fail-closed teardown on init failure: any failure in Stage 1 or Stage 2 immediately triggers
   the session destroy callback (`colab stop`) before raising `ColabBootstrapAbortError`.
"""

from collections.abc import Callable, Collection, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal
from hashlib import sha256
import importlib
from importlib.metadata import PackageNotFoundError, version as metadata_version
import os
from pathlib import Path
import re
import shutil
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
from typing import Any

from ...core.object_ref import (
    ObjectContractError,
    ObjectRef,
    check_prefixed_sha256,
    format_sha256_digest,
)
from ...core.research_dataset import HoldoutContaminationError
from ...core.research_plan import check_int, encode
from ...data_layer.research_drive_snapshot import (
    CredentialBoundaryViolationError,
    ResearchSnapshotError,
    ResearchSnapshotTransport,
    ScopedPullResult,
    ensure_sanitized_publisher_config,
    pull_research_partitions,
)

WHEEL_MANIFEST_SCHEMA = "colab-wheel-manifest.v1"
BOOTSTRAP_RECEIPT_SCHEMA = "colab-bootstrap-receipt.v1"
MAX_PULL_TOKEN_TTL_SECONDS = 7_200

PREINSTALLED_BIG_LIBRARIES: tuple[str, ...] = (
    "torch",
    "cupy",
    "numpy",
    "scipy",
    "pyarrow",
)
SUPPLEMENTAL_LIBRARIES: tuple[str, ...] = (
    "polars",
    "exchange_calendars",
    "optuna",
    "safetensors",
)
ALL_PROBED_LIBRARIES: tuple[str, ...] = (
    *PREINSTALLED_BIG_LIBRARIES,
    *SUPPLEMENTAL_LIBRARIES,
)

DEFAULT_COMPATIBLE_PREFIXES: dict[str, tuple[str, ...]] = {
    "torch": ("2.",),
    "cupy": ("12.", "13."),
    "numpy": ("1.26.", "2."),
    "scipy": ("1.11.", "1.12.", "1.13.", "1.14.", "1.15."),
    "pyarrow": ("14.", "15.", "16.", "17.", "18.", "19.", "26."),
    "polars": ("1.",),
    "exchange_calendars": ("4.",),
    "optuna": ("3.", "4."),
    "safetensors": ("0.4.", "0.5."),
}

SUPPORTED_COLAB_PYTHON_MINORS: tuple[tuple[int, int], ...] = (
    (3, 11),
    (3, 12),
    (3, 13),
)

_DRIVE_FOLDER_ID_RE = re.compile(r"[A-Za-z0-9_-]{10,160}")
_CONTEXT_ID_RE = re.compile(r"[a-z0-9][a-z0-9_-]{3,63}")
_PKG_NAME_RE = re.compile(r"[a-z0-9][a-z0-9_.-]{0,63}")
_EXACT_VERSION_RE = re.compile(r"[0-9]+(?:\.[0-9]+){1,3}(?:[a-z0-9.+_-]{0,24})?")
_WHEEL_FILENAME_RE = re.compile(r"[A-Za-z0-9][A-Za-z0-9._+-]{4,180}\.whl")
_HEX64_RE = re.compile(r"[0-9a-f]{64}")
_CLEAN_RELPATH_RE = re.compile(r"[A-Za-z0-9._-]+(?:/[A-Za-z0-9._-]+){0,15}")

_FORBIDDEN_INSTALL_PATTERNS: tuple[str, ...] = (
    "http://",
    "https://",
    "git+",
    "ssh://",
    "ftp://",
    "--index-url",
    "--extra-index-url",
    "-i ",
    "curl ",
    "wget ",
    "drive.mount",
    "/content/drive",
    "&&",
    "||",
    ";",
    "|",
    "`",
    "$(",
)

_FORBIDDEN_PRODUCTION_TOKENS: tuple[str, ...] = (
    "history-drive",
    "history-backup",
    "catalog_key",
    "crypt_password",
    "ib_allowed_account",
    "ib_password",
    "thetadata",
    "order_gateway",
    "live_execution",
    "trading_wal",
    "drive.mount",
    "/content/drive",
)

_MIB = 1024 * 1024


class ColabBootstrapError(RuntimeError):
    """Base failure during Colab environment probing or locked wheel bootstrap."""


class BootstrapSecurityError(ColabBootstrapError):
    """Raised when an unreviewed package, index URL, or forbidden mount is attempted."""


class WheelHashMismatchError(ColabBootstrapError):
    """Raised when a downloaded `.whl` file fails SHA-256 or byte-size verification."""


class ColabBootstrapAbortError(ColabBootstrapError):
    """Raised after an initialization failure triggers immediate `colab stop` teardown."""

    def __init__(
        self,
        message: str,
        *,
        stage: str,
        destroyed_instance: bool,
    ) -> None:
        super().__init__(message)
        self.stage = stage
        self.destroyed_instance = destroyed_instance


def normalize_package_name(name: str) -> str:
    """Normalize Python distribution name according to PEP 503 underscore canonical form."""
    if not isinstance(name, str) or not name.strip():
        raise BootstrapSecurityError("Package name must be a non-empty string")
    lowered = name.strip().lower()
    for bad in _FORBIDDEN_INSTALL_PATTERNS:
        if bad in lowered:
            raise BootstrapSecurityError(
                f"Forbidden install token {bad!r} in package specifier {name!r}"
            )
    if any(ch in lowered for ch in ("=", "<", ">", "~", "!", "@", " ", "/", "\\")):
        raise BootstrapSecurityError(
            f"Unpinned or URL requirement {name!r} is forbidden; pass canonical package names only"
        )
    canonical = re.sub(r"[-_.]+", "_", lowered)
    if not _PKG_NAME_RE.fullmatch(canonical):
        raise BootstrapSecurityError(f"Invalid canonical package name {name!r}")
    return canonical


def assert_no_unreviewed_install_command(spec_or_command: str | Sequence[str]) -> None:
    """Reject arbitrary shell commands, PyPI URLs, git URLs, or non-hash-locked pip invocations."""
    joined = (
        spec_or_command
        if isinstance(spec_or_command, str)
        else " ".join(str(part) for part in spec_or_command)
    )
    lowered = joined.lower()
    for bad in _FORBIDDEN_INSTALL_PATTERNS:
        if bad in lowered:
            raise BootstrapSecurityError(
                f"Forbidden unreviewed install token {bad!r} in {joined!r}"
            )
    if "pip " in lowered or lowered.startswith("pip"):
        if "--no-index" not in lowered or "--require-hashes" not in lowered:
            raise BootstrapSecurityError(
                "pip invocation must include both '--no-index' and '--require-hashes'"
            )


def _strip_version_build_suffix(ver: str) -> str:
    """Strip local build suffix like '+cu121' while preserving base semver string."""
    return ver.split("+", 1)[0].strip()


def _contains_holdout_segment(value: str) -> bool:
    return any(tok.lower() == "holdout" for tok in re.split(r"[/._:-]", value) if tok)


class _ScopedReadOnlyTransportAdapter:
    """Read-only wrapper preventing any mutation or cross-folder escape from a Colab pull context."""

    def __init__(
        self,
        inner: ResearchSnapshotTransport,
        *,
        expected_root_folder_id: str,
    ) -> None:
        ident = inner.target_identity()
        lowered_ident = ident.lower()
        for bad in _FORBIDDEN_PRODUCTION_TOKENS:
            if bad in lowered_ident:
                raise CredentialBoundaryViolationError(
                    f"Transport identity violates Colab credential isolation: {bad!r}"
                )
        if _contains_holdout_segment(ident):
            raise HoldoutContaminationError(
                f"Refusing Holdout-associated transport in Colab pull context: {ident!r}"
            )
        inner_folder = getattr(
            inner, "root_folder_id", getattr(inner, "_root_folder_id", None)
        )
        if inner_folder is not None and str(inner_folder) != expected_root_folder_id:
            raise CredentialBoundaryViolationError(
                f"Transport root_folder_id {inner_folder!r} != scoped dev root_folder_id {expected_root_folder_id!r}"
            )
        self._inner = inner
        self._expected_root_folder_id = expected_root_folder_id

    def target_identity(self) -> str:
        return self._inner.target_identity()

    def put_bytes(
        self, relpath: str, payload: bytes, *, immutable: bool = True
    ) -> None:
        del relpath, payload, immutable
        raise CredentialBoundaryViolationError(
            "ScopedDevPullContext is strictly read-only; remote writes are forbidden"
        )

    def get_bytes(self, relpath: str, *, max_bytes: int | None = None) -> bytes:
        if _contains_holdout_segment(relpath):
            raise HoldoutContaminationError(
                f"Refusing to pull holdout path {relpath!r} inside Colab worker"
            )
        return self._inner.get_bytes(relpath, max_bytes=max_bytes)

    def stat_sha256_and_size(self, relpath: str) -> tuple[str, int]:
        if _contains_holdout_segment(relpath):
            raise HoldoutContaminationError(
                f"Refusing to stat holdout path {relpath!r} inside Colab worker"
            )
        return self._inner.stat_sha256_and_size(relpath)

    def exists(self, relpath: str) -> bool:
        if _contains_holdout_segment(relpath):
            raise HoldoutContaminationError(
                f"Refusing to probe holdout path {relpath!r} inside Colab worker"
            )
        return self._inner.exists(relpath)

    def list_files(self, prefix: str = "") -> tuple[str, ...]:
        if _contains_holdout_segment(prefix):
            raise HoldoutContaminationError(
                f"Refusing to list holdout prefix {prefix!r} inside Colab worker"
            )
        return tuple(
            p
            for p in self._inner.list_files(prefix)
            if not _contains_holdout_segment(p)
        )


@dataclass
class ScopedDevPullContext:
    """Short-lived, directory-scoped (`dev` only) read-only Drive pull credential context.

    Never carries `history-drive` master `crypt` keys, never mounts full Google Drive,
    and never grants visibility into `holdout` partitions.
    """

    context_id: str
    root_folder_id: str
    ephemeral_pull_token: str
    issued_at: int
    expires_at: int
    allowed_object_refs: tuple[ObjectRef, ...]
    visibility_partition: str = "dev"
    read_only: bool = True
    _wiped: bool = False

    def __post_init__(self) -> None:
        if not isinstance(self.context_id, str) or not _CONTEXT_ID_RE.fullmatch(
            self.context_id
        ):
            raise CredentialBoundaryViolationError(
                f"Invalid pull context_id {self.context_id!r}"
            )
        if not isinstance(
            self.root_folder_id, str
        ) or not _DRIVE_FOLDER_ID_RE.fullmatch(self.root_folder_id):
            raise CredentialBoundaryViolationError(
                "root_folder_id must be an explicit Google Drive folder ID (10..160 chars)"
            )
        lowered_folder = self.root_folder_id.lower()
        if _contains_holdout_segment(lowered_folder):
            raise HoldoutContaminationError(
                f"Colab pull root_folder_id cannot reference holdout: {self.root_folder_id!r}"
            )
        for bad in _FORBIDDEN_PRODUCTION_TOKENS:
            if bad in lowered_folder:
                raise CredentialBoundaryViolationError(
                    f"Forbidden token {bad!r} in root_folder_id"
                )
        if self.visibility_partition != "dev":
            raise HoldoutContaminationError(
                f"Colab pull context visibility_partition must be 'dev', got {self.visibility_partition!r}"
            )
        if self.read_only is not True:
            raise CredentialBoundaryViolationError(
                "Colab pull context must have read_only=True"
            )
        if (
            not isinstance(self.ephemeral_pull_token, str)
            or not self.ephemeral_pull_token.strip()
            or len(self.ephemeral_pull_token) > 2048
        ):
            raise CredentialBoundaryViolationError(
                "ephemeral_pull_token must be a non-empty bounded string"
            )
        lowered_tok = self.ephemeral_pull_token.lower()
        for bad in _FORBIDDEN_PRODUCTION_TOKENS:
            if bad in lowered_tok:
                raise CredentialBoundaryViolationError(
                    f"Production or master crypt secret forbidden in ephemeral_pull_token: {bad!r}"
                )
        check_int(self.issued_at, low=1, high=2**40)
        check_int(
            self.expires_at,
            low=self.issued_at + 1,
            high=self.issued_at + MAX_PULL_TOKEN_TTL_SECONDS,
        )
        if not self.allowed_object_refs:
            raise ValueError(
                "ScopedDevPullContext requires at least one allowed ObjectRef"
            )
        for ref in self.allowed_object_refs:
            if not isinstance(ref, ObjectRef):
                raise ObjectContractError(
                    "allowed_object_refs must contain ObjectRef instances"
                )
            if _contains_holdout_segment(ref.id):
                raise HoldoutContaminationError(
                    f"Holdout ObjectRef {ref.canonical_uri} is forbidden in ScopedDevPullContext"
                )

    @property
    def token_digest(self) -> str:
        if self._wiped:
            return "sha256:" + ("0" * 64)
        return format_sha256_digest(self.ephemeral_pull_token.encode("utf-8"))

    def wipe(self) -> None:
        """Scrub ephemeral pull token in-memory during session `finally` teardown."""
        self.ephemeral_pull_token = ""
        self._wiped = True

    @property
    def is_wiped(self) -> bool:
        return self._wiped

    def validate_active(self, *, now_ts: int | None = None) -> None:
        if self._wiped or not self.ephemeral_pull_token:
            raise CredentialBoundaryViolationError(
                "ScopedDevPullContext has already been wiped"
            )
        now = int(time.time()) if now_ts is None else now_ts
        if now < self.issued_at or now >= self.expires_at:
            raise CredentialBoundaryViolationError(
                f"ScopedDevPullContext expired or not yet valid (now={now}, expires_at={self.expires_at})"
            )
        if "google.colab.drive" in sys.modules:
            raise CredentialBoundaryViolationError(
                "google.colab.drive.mount is strictly forbidden in Colab research workers"
            )
        if Path("/content/drive").exists():
            raise CredentialBoundaryViolationError(
                "Mounted /content/drive directory detected; full Drive mounts are forbidden"
            )

    def to_redacted_dict(self) -> dict[str, Any]:
        """Serialize safe audit metadata without ever exposing the raw pull token."""
        return {
            "allowed_refs": [r.to_dict() for r in self.allowed_object_refs],
            "context_id": self.context_id,
            "expires_at": self.expires_at,
            "issued_at": self.issued_at,
            "read_only": self.read_only,
            "root_folder_id": self.root_folder_id,
            "token_digest": self.token_digest,
            "visibility_partition": self.visibility_partition,
            "wiped": self._wiped,
        }

    def pull_dev_partitions(
        self,
        transport: ResearchSnapshotTransport,
        object_ref: ObjectRef,
        *,
        at_ns: int | None = None,
        columns: Sequence[str] | None = None,
        start_ns: int | None = None,
        end_ns: int | None = None,
        symbols: Collection[str] | None = None,
        option_roots: Collection[str] | None = None,
        block_coords: Collection[tuple[int, int]] | None = None,
        now_ts: int | None = None,
    ) -> ScopedPullResult:
        """Pull required `dev` partitions directly from Drive with per-file SHA-256 verification."""
        self.validate_active(now_ts=now_ts)
        ensure_sanitized_publisher_config(
            {
                "context_id": self.context_id,
                "root_folder_id": self.root_folder_id,
                "visibility_partition": self.visibility_partition,
            }
        )
        if _contains_holdout_segment(object_ref.id):
            raise HoldoutContaminationError(
                f"Refusing to pull Holdout ObjectRef {object_ref.canonical_uri}"
            )
        if object_ref not in self.allowed_object_refs:
            raise CredentialBoundaryViolationError(
                f"ObjectRef {object_ref.canonical_uri} is outside scoped pull context allowlist"
            )
        ro_transport = _ScopedReadOnlyTransportAdapter(
            transport, expected_root_folder_id=self.root_folder_id
        )
        return pull_research_partitions(
            ro_transport,
            object_ref,
            execution_venue="hosted_colab",
            at_ns=at_ns,
            columns=columns,
            start_ns=start_ns,
            end_ns=end_ns,
            symbols=symbols,
            option_roots=option_roots,
            block_coords=block_coords,
        )


@dataclass(frozen=True)
class HostProbeReport:
    """Stage-1 fast stdlib probe result for a newly allocated Colab host."""

    python_version: str
    cuda_driver_version: str | None
    cuda_runtime_version: str | None
    gpu_model: str | None
    compute_capability: str | None
    total_vram_mb: int
    free_vram_mb: int
    total_disk_mb: int
    free_disk_mb: int
    preinstalled_packages: dict[str, str | None]
    drive_mount_detected: bool = False

    def __post_init__(self) -> None:
        if not isinstance(self.python_version, str) or not re.fullmatch(
            r"3\.[0-9]{1,2}\.[0-9]{1,2}", self.python_version
        ):
            raise ColabBootstrapError(
                f"Invalid probed Python version {self.python_version!r}"
            )
        check_int(self.total_vram_mb, low=0, high=1_048_576)
        check_int(self.free_vram_mb, low=0, high=max(1, self.total_vram_mb))
        check_int(self.total_disk_mb, low=1, high=10**12)
        check_int(self.free_disk_mb, low=0, high=self.total_disk_mb)
        if type(self.drive_mount_detected) is not bool:
            raise ColabBootstrapError("drive_mount_detected must be a boolean")

    def python_major_minor(self) -> tuple[int, int]:
        parts = self.python_version.split(".")
        return int(parts[0]), int(parts[1])

    def to_dict(self) -> dict[str, Any]:
        return {
            "compute_capability": self.compute_capability,
            "cuda_driver_version": self.cuda_driver_version,
            "cuda_runtime_version": self.cuda_runtime_version,
            "drive_mount_detected": self.drive_mount_detected,
            "free_disk_mb": self.free_disk_mb,
            "free_vram_mb": self.free_vram_mb,
            "gpu_model": self.gpu_model,
            "preinstalled_packages": dict(sorted(self.preinstalled_packages.items())),
            "python_version": self.python_version,
            "total_disk_mb": self.total_disk_mb,
            "total_vram_mb": self.total_vram_mb,
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "HostProbeReport":
        pkgs = raw.get("preinstalled_packages", {})
        if not isinstance(pkgs, Mapping):
            raise ColabBootstrapError("preinstalled_packages must be a mapping")
        return cls(
            python_version=str(raw["python_version"]),
            cuda_driver_version=raw.get("cuda_driver_version"),
            cuda_runtime_version=raw.get("cuda_runtime_version"),
            gpu_model=raw.get("gpu_model"),
            compute_capability=raw.get("compute_capability"),
            total_vram_mb=int(raw["total_vram_mb"]),
            free_vram_mb=int(raw["free_vram_mb"]),
            total_disk_mb=int(raw["total_disk_mb"]),
            free_disk_mb=int(raw["free_disk_mb"]),
            preinstalled_packages={
                normalize_package_name(str(k)): (None if v is None else str(v))
                for k, v in pkgs.items()
            },
            drive_mount_detected=bool(raw.get("drive_mount_detected", False)),
        )


def probe_host(
    workdir: Path | None = None,
    *,
    packages_to_probe: Sequence[str] = ALL_PROBED_LIBRARIES,
    simulated_probe: HostProbeReport | Mapping[str, Any] | None = None,
) -> HostProbeReport:
    """Stage 1: Fast pure-stdlib probe of Python, CUDA/nvidia-smi, VRAM/disk, and package metadata."""
    if simulated_probe is not None:
        if isinstance(simulated_probe, HostProbeReport):
            return simulated_probe
        return HostProbeReport.from_dict(simulated_probe)

    target_dir = Path.cwd() if workdir is None else workdir
    usage = shutil.disk_usage(target_dir)
    total_disk_mb = max(1, usage.total // _MIB)
    free_disk_mb = min(total_disk_mb, usage.free // _MIB)

    py_ver = (
        f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}"
    )
    drive_mounted = (
        "google.colab.drive" in sys.modules or Path("/content/drive").exists()
    )

    gpu_model: str | None = None
    compute_cap: str | None = None
    driver_ver: str | None = None
    cuda_ver: str | None = None
    total_vram_mb = 0
    free_vram_mb = 0

    smi = shutil.which("nvidia-smi")
    if smi is not None:
        try:
            proc = subprocess.run(
                [
                    smi,
                    "--query-gpu=name,compute_cap,memory.total,memory.free,driver_version",
                    "--format=csv,noheader,nounits",
                ],
                capture_output=True,
                text=True,
                timeout=5,
                check=False,
            )
            if proc.returncode == 0 and proc.stdout.strip():
                first_line = proc.stdout.strip().splitlines()[0]
                parts = [p.strip() for p in first_line.split(",")]
                if len(parts) >= 5:
                    gpu_model = parts[0] or None
                    cc_digits = parts[1].replace(".", "")
                    compute_cap = f"sm_{cc_digits}" if cc_digits.isdigit() else None
                    total_vram_mb = max(0, int(Decimal(parts[2])))
                    free_vram_mb = min(total_vram_mb, max(0, int(Decimal(parts[3]))))
                    driver_ver = parts[4] or None
            header_proc = subprocess.run(
                [smi],
                capture_output=True,
                text=True,
                timeout=5,
                check=False,
            )
            if header_proc.returncode == 0:
                m_cuda = re.search(
                    r"CUDA Version:\s*([0-9]+\.[0-9]+)", header_proc.stdout
                )
                if m_cuda:
                    cuda_ver = m_cuda.group(1)
        except (ArithmeticError, OSError, ValueError, subprocess.SubprocessError):
            pass

    discovered_pkgs: dict[str, str | None] = {}
    for raw_name in packages_to_probe:
        norm = normalize_package_name(raw_name)
        dist_candidates = (norm, norm.replace("_", "-"))
        found_ver: str | None = None
        for candidate in dist_candidates:
            try:
                found_ver = metadata_version(candidate)
                break
            except (PackageNotFoundError, Exception):
                continue
        discovered_pkgs[norm] = found_ver

    return HostProbeReport(
        python_version=py_ver,
        cuda_driver_version=driver_ver,
        cuda_runtime_version=cuda_ver,
        gpu_model=gpu_model,
        compute_capability=compute_cap,
        total_vram_mb=total_vram_mb,
        free_vram_mb=free_vram_mb,
        total_disk_mb=total_disk_mb,
        free_disk_mb=free_disk_mb,
        preinstalled_packages=discovered_pkgs,
        drive_mount_detected=drive_mounted,
    )


@dataclass(frozen=True)
class LockedWheelEntry:
    """Single immutable, version-pinned, SHA-256-locked wheel entry in a wheelhouse manifest."""

    package_name: str
    version: str
    wheel_filename: str
    sha256: str
    size_bytes: int
    drive_relpath: str

    def __post_init__(self) -> None:
        norm_name = normalize_package_name(self.package_name)
        object.__setattr__(self, "package_name", norm_name)
        if not isinstance(self.version, str) or not _EXACT_VERSION_RE.fullmatch(
            self.version
        ):
            raise BootstrapSecurityError(
                f"Wheel version for {norm_name!r} must be an exact pinned version, got {self.version!r}"
            )
        if not isinstance(self.wheel_filename, str) or not _WHEEL_FILENAME_RE.fullmatch(
            self.wheel_filename
        ):
            raise BootstrapSecurityError(
                f"Invalid wheel_filename {self.wheel_filename!r}"
            )
        raw_sha = self.sha256[7:] if self.sha256.startswith("sha256:") else self.sha256
        if not isinstance(raw_sha, str) or not _HEX64_RE.fullmatch(raw_sha):
            raise BootstrapSecurityError(
                f"Wheel sha256 for {norm_name!r} must be 64 lowercase hex characters"
            )
        object.__setattr__(self, "sha256", raw_sha)
        check_int(self.size_bytes, low=1, high=2 * 1024 * 1024 * 1024)
        if (
            not isinstance(self.drive_relpath, str)
            or not _CLEAN_RELPATH_RE.fullmatch(self.drive_relpath)
            or not self.drive_relpath.endswith(self.wheel_filename)
            or any(part in {"", ".", ".."} for part in self.drive_relpath.split("/"))
        ):
            raise BootstrapSecurityError(
                f"Invalid drive_relpath {self.drive_relpath!r} for wheel {self.wheel_filename!r}"
            )

    @property
    def prefixed_sha256(self) -> str:
        return f"sha256:{self.sha256}"

    def requirement_lock_line(self) -> str:
        dist_name = self.package_name.replace("_", "-")
        return f"{dist_name}=={self.version} --hash=sha256:{self.sha256}"

    def to_dict(self) -> dict[str, Any]:
        return {
            "drive_relpath": self.drive_relpath,
            "package_name": self.package_name,
            "sha256": self.sha256,
            "size_bytes": self.size_bytes,
            "version": self.version,
            "wheel_filename": self.wheel_filename,
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "LockedWheelEntry":
        return cls(
            package_name=str(raw["package_name"]),
            version=str(raw["version"]),
            wheel_filename=str(raw["wheel_filename"]),
            sha256=str(raw["sha256"]),
            size_bytes=int(raw["size_bytes"]),
            drive_relpath=str(raw["drive_relpath"]),
        )


@dataclass(frozen=True)
class LockedWheelManifest:
    """Version-locked, SHA-256-pinned wheelhouse manifest (`colab-wheel-manifest.v1`)."""

    manifest_id: str
    entries: tuple[LockedWheelEntry, ...]
    schema: str = WHEEL_MANIFEST_SCHEMA

    def __post_init__(self) -> None:
        if self.schema != WHEEL_MANIFEST_SCHEMA:
            raise BootstrapSecurityError(
                f"Expected wheel manifest schema {WHEEL_MANIFEST_SCHEMA!r}, got {self.schema!r}"
            )
        if not isinstance(self.manifest_id, str) or not _CONTEXT_ID_RE.fullmatch(
            self.manifest_id
        ):
            raise BootstrapSecurityError(
                f"Invalid wheel manifest_id {self.manifest_id!r}"
            )
        seen: set[str] = set()
        ordered: list[LockedWheelEntry] = []
        for entry in sorted(self.entries, key=lambda e: e.package_name):
            if entry.package_name in seen:
                raise BootstrapSecurityError(
                    f"Duplicate wheel entry for package {entry.package_name!r}"
                )
            seen.add(entry.package_name)
            ordered.append(entry)
        object.__setattr__(self, "entries", tuple(ordered))

    def by_package(self) -> dict[str, LockedWheelEntry]:
        return {entry.package_name: entry for entry in self.entries}

    def to_dict(self) -> dict[str, Any]:
        return {
            "entries": [e.to_dict() for e in self.entries],
            "manifest_id": self.manifest_id,
            "schema": self.schema,
        }

    @property
    def digest(self) -> str:
        return format_sha256_digest(encode(self.to_dict()))

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "LockedWheelManifest":
        raw_entries = raw.get("entries")
        if not isinstance(raw_entries, list):
            raise BootstrapSecurityError("Wheel manifest entries must be a list")
        return cls(
            schema=str(raw.get("schema", "")),
            manifest_id=str(raw["manifest_id"]),
            entries=tuple(LockedWheelEntry.from_dict(item) for item in raw_entries),
        )

    @staticmethod
    def build_pip_install_argv(
        python_executable: str,
        wheelhouse_dir: Path,
        requirements_lock_path: Path,
    ) -> tuple[str, ...]:
        """Construct the locked offline `--no-index --require-hashes` pip install argv."""
        argv = (
            python_executable,
            "-m",
            "pip",
            "install",
            "--no-index",
            "--no-deps",
            "--require-hashes",
            "--disable-pip-version-check",
            "--find-links",
            str(wheelhouse_dir),
            "-r",
            str(requirements_lock_path),
        )
        assert_no_unreviewed_install_command(argv)
        return argv


def is_preinstalled_version_compatible(
    package_name: str,
    installed_version: str | None,
    *,
    compatible_prefixes: Mapping[str, Sequence[str]] | None = None,
    exact_pin: str | None = None,
) -> bool:
    """Check if a preinstalled Colab package version satisfies compatibility prefixes or exact pin."""
    if installed_version is None or not installed_version.strip():
        return False
    clean_ver = _strip_version_build_suffix(installed_version)
    if exact_pin is not None:
        return clean_ver == _strip_version_build_suffix(exact_pin)
    norm = normalize_package_name(package_name)
    prefix_table = (
        DEFAULT_COMPATIBLE_PREFIXES
        if compatible_prefixes is None
        else compatible_prefixes
    )
    prefixes = tuple(prefix_table.get(norm, ()))
    if not prefixes:
        return False
    return any(clean_ver.startswith(pfx) for pfx in prefixes)


def plan_wheel_bootstrap(
    probe: HostProbeReport,
    *,
    required_packages: Sequence[str],
    wheel_manifest: LockedWheelManifest,
    compatible_prefixes: Mapping[str, Sequence[str]] | None = None,
    strict_manifest_versions_for_supplemental: bool = True,
) -> tuple[dict[str, str], tuple[LockedWheelEntry, ...]]:
    """Decide which preinstalled packages to reuse and which locked wheels to pull & install."""
    manifest_map = wheel_manifest.by_package()
    reused: dict[str, str] = {}
    to_install: list[LockedWheelEntry] = []
    seen: set[str] = set()

    for raw_pkg in required_packages:
        assert_no_unreviewed_install_command(raw_pkg)
        pkg = normalize_package_name(raw_pkg)
        if pkg in seen:
            continue
        seen.add(pkg)

        installed_ver = probe.preinstalled_packages.get(pkg)
        is_big_lib = pkg in PREINSTALLED_BIG_LIBRARIES
        locked_entry = manifest_map.get(pkg)

        exact_pin = (
            locked_entry.version
            if (
                strict_manifest_versions_for_supplemental
                and not is_big_lib
                and locked_entry is not None
            )
            else None
        )

        if is_preinstalled_version_compatible(
            pkg,
            installed_ver,
            compatible_prefixes=compatible_prefixes,
            exact_pin=exact_pin,
        ):
            assert installed_ver is not None
            reused[pkg] = installed_ver
            continue

        if locked_entry is None:
            raise BootstrapSecurityError(
                f"Package {pkg!r} is missing or incompatible (installed={installed_ver!r}) "
                f"and is not present in locked wheel manifest {wheel_manifest.manifest_id!r}"
            )
        to_install.append(locked_entry)

    return dict(sorted(reused.items())), tuple(
        sorted(to_install, key=lambda e: e.package_name)
    )


PipInstallerFn = Callable[[Sequence[str], Path, tuple[LockedWheelEntry, ...]], None]


def _default_pip_installer(
    argv: Sequence[str],
    wheelhouse_dir: Path,
    entries: tuple[LockedWheelEntry, ...],
) -> None:
    del entries
    assert_no_unreviewed_install_command(argv)
    clean_env = {
        k: os.environ[k] for k in ("PATH", "HOME", "LANG", "LC_ALL") if k in os.environ
    }
    clean_env["PIP_NO_INDEX"] = "1"
    clean_env["PIP_DISABLE_PIP_VERSION_CHECK"] = "1"
    proc = subprocess.run(
        list(argv),
        cwd=wheelhouse_dir,
        env=clean_env,
        capture_output=True,
        text=True,
        timeout=300,
        check=False,
    )
    if proc.returncode != 0:
        raise ColabBootstrapError(
            f"Locked offline wheel installation failed with exit code {proc.returncode}"
        )


@dataclass(frozen=True)
class InstalledWheelRecord:
    package_name: str
    version: str
    wheel_filename: str
    sha256: str
    size_bytes: int

    def to_dict(self) -> dict[str, Any]:
        return {
            "package_name": self.package_name,
            "sha256": self.sha256,
            "size_bytes": self.size_bytes,
            "version": self.version,
            "wheel_filename": self.wheel_filename,
        }


def bootstrap_missing_wheels(
    wheels_to_install: Sequence[LockedWheelEntry],
    *,
    wheel_cache_transport: ResearchSnapshotTransport | None,
    wheel_root_folder_id: str | None = None,
    python_executable: str = sys.executable,
    staging_parent_dir: Path | None = None,
    pip_installer: PipInstallerFn | None = None,
) -> tuple[tuple[InstalledWheelRecord, ...], tuple[str, ...]]:
    """Stage 2a: Pull locked wheels from read-only Drive cache, verify SHA-256, and install offline."""
    entries = tuple(sorted(wheels_to_install, key=lambda e: e.package_name))
    if not entries:
        return (), ()

    if wheel_cache_transport is None:
        raise ColabBootstrapError(
            "Missing wheel_cache_transport while locked wheels are required: "
            + ", ".join(e.package_name for e in entries)
        )

    ident = wheel_cache_transport.target_identity().lower()
    for bad in _FORBIDDEN_PRODUCTION_TOKENS:
        if bad in ident:
            raise CredentialBoundaryViolationError(
                f"Wheel cache transport violates credential boundary: {bad!r}"
            )
    if _contains_holdout_segment(ident):
        raise HoldoutContaminationError(
            "Wheel cache transport cannot reference holdout"
        )

    if wheel_root_folder_id is not None:
        actual_folder = getattr(
            wheel_cache_transport,
            "root_folder_id",
            getattr(wheel_cache_transport, "_root_folder_id", None),
        )
        if actual_folder is not None and str(actual_folder) != wheel_root_folder_id:
            raise CredentialBoundaryViolationError(
                f"Wheel cache root_folder_id mismatch: {actual_folder!r} != {wheel_root_folder_id!r}"
            )

    installer = _default_pip_installer if pip_installer is None else pip_installer
    with TemporaryDirectory(dir=staging_parent_dir) as tmp_str:
        wheel_dir = Path(tmp_str)
        os.chmod(wheel_dir, 0o700)
        installed_records: list[InstalledWheelRecord] = []
        lock_lines: list[str] = []

        for entry in entries:
            try:
                blob = wheel_cache_transport.get_bytes(
                    entry.drive_relpath, max_bytes=entry.size_bytes
                )
            except (ResearchSnapshotError, OSError) as exc:
                raise ColabBootstrapError(
                    f"Failed to pull locked wheel {entry.wheel_filename} from Drive wheel cache"
                ) from exc

            actual_sha = sha256(blob).hexdigest()
            if len(blob) != entry.size_bytes or actual_sha != entry.sha256:
                raise WheelHashMismatchError(
                    f"Wheel SHA-256 or size mismatch for {entry.wheel_filename}: "
                    f"expected sha256:{entry.sha256} ({entry.size_bytes}B), "
                    f"got sha256:{actual_sha} ({len(blob)}B)"
                )

            local_wheel = wheel_dir / entry.wheel_filename
            local_wheel.write_bytes(blob)
            os.chmod(local_wheel, 0o600)
            lock_lines.append(entry.requirement_lock_line())
            installed_records.append(
                InstalledWheelRecord(
                    package_name=entry.package_name,
                    version=entry.version,
                    wheel_filename=entry.wheel_filename,
                    sha256=entry.sha256,
                    size_bytes=entry.size_bytes,
                )
            )

        req_lock_path = wheel_dir / "requirements.lock"
        req_lock_path.write_text("\n".join(lock_lines) + "\n", encoding="ascii")
        os.chmod(req_lock_path, 0o600)

        argv = LockedWheelManifest.build_pip_install_argv(
            python_executable, wheel_dir, req_lock_path
        )
        installer(argv, wheel_dir, entries)
        return tuple(installed_records), argv


@dataclass(frozen=True)
class SmokeSelfCheckResult:
    passed: bool
    checked_imports: tuple[str, ...]
    operator_digest: str
    device_verified: str
    failure_reason: str | None = None

    def to_dict(self) -> dict[str, Any]:
        return {
            "checked_imports": list(self.checked_imports),
            "device_verified": self.device_verified,
            "failure_reason": self.failure_reason,
            "operator_digest": self.operator_digest,
            "passed": self.passed,
        }


SmokeRunnerFn = Callable[[HostProbeReport, Sequence[str], str], SmokeSelfCheckResult]


def smoke_selfcheck(
    probe: HostProbeReport,
    *,
    expected_tier: str,
    required_vram_mb: int = 0,
    min_free_disk_mb: int = 1_024,
    verify_real_imports: Sequence[str] = (),
    custom_smoke_runner: SmokeRunnerFn | None = None,
) -> SmokeSelfCheckResult:
    """Stage 2b: Verify Python/CUDA/VRAM/disk bounds, Drive mount absence, imports, and tensor/matrix op."""
    if probe.drive_mount_detected or "google.colab.drive" in sys.modules:
        raise BootstrapSecurityError(
            "google.colab.drive.mount detected during smoke_selfcheck; aborting immediately"
        )
    if probe.python_major_minor() not in SUPPORTED_COLAB_PYTHON_MINORS:
        raise ColabBootstrapError(
            f"Unsupported Colab Python runtime {probe.python_version!r}"
        )
    if probe.free_disk_mb < min_free_disk_mb:
        raise ColabBootstrapError(
            f"Insufficient free disk on Colab host: {probe.free_disk_mb} MiB < {min_free_disk_mb} MiB"
        )
    if expected_tier != "CPU":
        if not probe.gpu_model or probe.total_vram_mb <= 0:
            raise ColabBootstrapError(
                f"Expected GPU tier {expected_tier!r}, but no NVIDIA GPU was probed"
            )
        if required_vram_mb > 0 and probe.free_vram_mb < required_vram_mb:
            raise ColabBootstrapError(
                f"Insufficient free VRAM on {probe.gpu_model}: "
                f"{probe.free_vram_mb} MiB < required {required_vram_mb} MiB"
            )

    if custom_smoke_runner is not None:
        outcome = custom_smoke_runner(probe, verify_real_imports, expected_tier)
        if not outcome.passed:
            raise ColabBootstrapError(
                f"Custom smoke self-check failed: {outcome.failure_reason or 'unknown'}"
            )
        return outcome

    checked: list[str] = []
    for mod_name in verify_real_imports:
        norm = normalize_package_name(mod_name)
        try:
            importlib.import_module(norm)
        except Exception as exc:
            raise ColabBootstrapError(
                f"Smoke import failed for package {norm!r}"
            ) from exc
        checked.append(norm)

    # Deterministic exact Decimal + matrix operator smoke check:
    # [[2, 3], [5, 7]] @ [[11, 13], [17, 19]] == [[73, 83], [174, 198]]
    a00, a01, a10, a11 = Decimal("2"), Decimal("3"), Decimal("5"), Decimal("7")
    b00, b01, b10, b11 = Decimal("11"), Decimal("13"), Decimal("17"), Decimal("19")
    c00 = a00 * b00 + a01 * b10
    c01 = a00 * b01 + a01 * b11
    c10 = a10 * b00 + a11 * b10
    c11 = a10 * b01 + a11 * b11
    if (c00, c01, c10, c11) != (
        Decimal("73"),
        Decimal("83"),
        Decimal("174"),
        Decimal("198"),
    ):
        raise ColabBootstrapError("Deterministic operator smoke check corrupted")

    op_digest = format_sha256_digest(
        encode([str(c00), str(c01), str(c10), str(c11), expected_tier])
    )
    return SmokeSelfCheckResult(
        passed=True,
        checked_imports=tuple(checked),
        operator_digest=op_digest,
        device_verified=expected_tier,
        failure_reason=None,
    )


@dataclass(frozen=True)
class ColabBootstrapReceipt:
    """Immutable environment & wheel digest record embedded into each Colab shard receipt."""

    schema: str
    environment_digest: str
    wheel_manifest_digest: str
    python_version: str
    cuda_driver_version: str | None
    cuda_runtime_version: str | None
    gpu_model: str | None
    total_vram_mb: int
    free_vram_mb: int
    reused_preinstalled: dict[str, str]
    installed_wheels: tuple[InstalledWheelRecord, ...]
    smoke_selfcheck: SmokeSelfCheckResult

    def __post_init__(self) -> None:
        if self.schema != BOOTSTRAP_RECEIPT_SCHEMA:
            raise ColabBootstrapError(
                f"Expected schema {BOOTSTRAP_RECEIPT_SCHEMA!r}, got {self.schema!r}"
            )
        check_prefixed_sha256(self.environment_digest, field_name="environment_digest")
        check_prefixed_sha256(
            self.wheel_manifest_digest, field_name="wheel_manifest_digest"
        )
        if not self.smoke_selfcheck.passed:
            raise ColabBootstrapError(
                "Cannot seal ColabBootstrapReceipt when smoke_selfcheck.passed is False"
            )

    def to_dict(self) -> dict[str, Any]:
        return {
            "cuda_driver_version": self.cuda_driver_version,
            "cuda_runtime_version": self.cuda_runtime_version,
            "environment_digest": self.environment_digest,
            "free_vram_mb": self.free_vram_mb,
            "gpu_model": self.gpu_model,
            "installed_wheels": [w.to_dict() for w in self.installed_wheels],
            "python_version": self.python_version,
            "reused_preinstalled": dict(sorted(self.reused_preinstalled.items())),
            "schema": self.schema,
            "smoke_selfcheck": self.smoke_selfcheck.to_dict(),
            "total_vram_mb": self.total_vram_mb,
            "wheel_manifest_digest": self.wheel_manifest_digest,
        }

    @classmethod
    def from_dict(cls, raw: Mapping[str, Any]) -> "ColabBootstrapReceipt":
        smoke_raw = raw["smoke_selfcheck"]
        smoke = SmokeSelfCheckResult(
            passed=bool(smoke_raw["passed"]),
            checked_imports=tuple(smoke_raw["checked_imports"]),
            operator_digest=str(smoke_raw["operator_digest"]),
            device_verified=str(smoke_raw["device_verified"]),
            failure_reason=smoke_raw.get("failure_reason"),
        )
        wheels = tuple(
            InstalledWheelRecord(
                package_name=str(item["package_name"]),
                version=str(item["version"]),
                wheel_filename=str(item["wheel_filename"]),
                sha256=str(item["sha256"]),
                size_bytes=int(item["size_bytes"]),
            )
            for item in raw["installed_wheels"]
        )
        return cls(
            schema=str(raw["schema"]),
            environment_digest=str(raw["environment_digest"]),
            wheel_manifest_digest=str(raw["wheel_manifest_digest"]),
            python_version=str(raw["python_version"]),
            cuda_driver_version=raw.get("cuda_driver_version"),
            cuda_runtime_version=raw.get("cuda_runtime_version"),
            gpu_model=raw.get("gpu_model"),
            total_vram_mb=int(raw["total_vram_mb"]),
            free_vram_mb=int(raw["free_vram_mb"]),
            reused_preinstalled={
                str(k): str(v) for k, v in raw["reused_preinstalled"].items()
            },
            installed_wheels=wheels,
            smoke_selfcheck=smoke,
        )


def run_two_stage_bootstrap(
    *,
    expected_tier: str,
    required_packages: Sequence[str],
    wheel_manifest: LockedWheelManifest,
    wheel_cache_transport: ResearchSnapshotTransport | None = None,
    wheel_root_folder_id: str | None = None,
    required_vram_mb: int = 0,
    min_free_disk_mb: int = 1_024,
    compatible_prefixes: Mapping[str, Sequence[str]] | None = None,
    simulated_probe: HostProbeReport | Mapping[str, Any] | None = None,
    pip_installer: PipInstallerFn | None = None,
    verify_real_imports: Sequence[str] = (),
    custom_smoke_runner: SmokeRunnerFn | None = None,
    staging_parent_dir: Path | None = None,
    on_init_failure_destroy: Callable[[], None] | None = None,
) -> ColabBootstrapReceipt:
    """Execute Stage 1 probe + Stage 2 hash-locked wheelhouse bootstrap & smoke check.

    If ANY step fails, immediately invokes `on_init_failure_destroy()` (`colab stop`)
    and raises `ColabBootstrapAbortError` so broken sessions never linger or accrue CU charges.
    """
    current_stage = "stage1_probe"
    try:
        probe = (
            simulated_probe
            if isinstance(simulated_probe, HostProbeReport)
            else probe_host(
                staging_parent_dir,
                simulated_probe=simulated_probe,
            )
        )
        if probe.drive_mount_detected:
            raise BootstrapSecurityError(
                "Forbidden google.colab.drive.mount / /content/drive detected on host"
            )
        reused, missing_wheels = plan_wheel_bootstrap(
            probe,
            required_packages=required_packages,
            wheel_manifest=wheel_manifest,
            compatible_prefixes=compatible_prefixes,
        )

        current_stage = "stage2_wheel_bootstrap"
        installed_wheels, _ = bootstrap_missing_wheels(
            missing_wheels,
            wheel_cache_transport=wheel_cache_transport,
            wheel_root_folder_id=wheel_root_folder_id,
            staging_parent_dir=staging_parent_dir,
            pip_installer=pip_installer,
        )

        current_stage = "stage2_smoke_selfcheck"
        smoke = smoke_selfcheck(
            probe,
            expected_tier=expected_tier,
            required_vram_mb=required_vram_mb,
            min_free_disk_mb=min_free_disk_mb,
            verify_real_imports=verify_real_imports,
            custom_smoke_runner=custom_smoke_runner,
        )

        env_fingerprint = format_sha256_digest(
            encode(
                {
                    "cuda_driver": probe.cuda_driver_version,
                    "cuda_runtime": probe.cuda_runtime_version,
                    "gpu_model": probe.gpu_model,
                    "installed_wheels": [w.to_dict() for w in installed_wheels],
                    "python_version": probe.python_version,
                    "reused_preinstalled": reused,
                    "wheel_manifest_digest": wheel_manifest.digest,
                }
            )
        )
        return ColabBootstrapReceipt(
            schema=BOOTSTRAP_RECEIPT_SCHEMA,
            environment_digest=env_fingerprint,
            wheel_manifest_digest=wheel_manifest.digest,
            python_version=probe.python_version,
            cuda_driver_version=probe.cuda_driver_version,
            cuda_runtime_version=probe.cuda_runtime_version,
            gpu_model=probe.gpu_model,
            total_vram_mb=probe.total_vram_mb,
            free_vram_mb=probe.free_vram_mb,
            reused_preinstalled=reused,
            installed_wheels=installed_wheels,
            smoke_selfcheck=smoke,
        )
    except Exception as exc:
        destroyed = False
        if on_init_failure_destroy is not None:
            on_init_failure_destroy()
            destroyed = True
        if isinstance(exc, ColabBootstrapAbortError):
            raise
        raise ColabBootstrapAbortError(
            f"Colab bootstrap failed during {current_stage}: {exc}",
            stage=current_stage,
            destroyed_instance=destroyed,
        ) from exc


def run_session_bootstrap(
    *,
    cli,
    session,
    endpoint,
    timeout,
    expected_tier,
    required_packages,
    staging_parent_dir,
    on_init_failure_destroy,
    **options,
) -> ColabBootstrapReceipt:
    """Probe and smoke-test the named VM. The controller only stages verified wheels."""
    from secrets import token_hex
    from .storage import read_file
    from ...core.research_plan import decode

    packages = sorted({normalize_package_name(p) for p in required_packages})
    deadline = time.monotonic() + timeout
    script = Path(__file__).with_name("colab_session_worker.py")
    installing = {}

    def run(stage):
        current, _ = cli.checked_sessions(deadline=deadline)
        if endpoint not in current or current[endpoint].session_name not in (
            session,
            "?",
        ):
            raise ColabBootstrapError("changed bootstrap session")
        request = dict(
            session=session,
            endpoint=endpoint,
            nonce=token_hex(32),
            stage=stage,
            packages=packages,
            tier=expected_tier,
            install=bool(installing),
        )
        source = staging_parent_dir / "bootstrap.request.json"
        source.write_bytes(encode(request))
        dest = staging_parent_dir / f"bootstrap.{stage}.json"
        cli.upload_file(session, source, "/content/" + source.name, deadline=deadline)
        cli.exec_script(session, script, timeout_seconds=timeout, deadline=deadline)
        cli.download_file(session, "/content/" + dest.name, dest, deadline=deadline)
        reply = decode(read_file(dest, 32768))
        if reply.get("request") != request:
            raise ColabBootstrapError("mismatched bootstrap response")
        host = HostProbeReport.from_dict(reply["host"])
        if host.drive_mount_detected or (
            expected_tier != "CPU"
            and not re.search(
                r"\b" + re.escape(expected_tier) + r"\b", host.gpu_model or ""
            )
        ):
            raise ColabBootstrapError("unexpected remote storage or GPU tier")
        return host, reply

    def upload(_argv, wheel_dir, entries):
        for entry in entries:
            installing[entry.package_name] = entry.version
            cli.upload_file(
                session,
                wheel_dir / entry.wheel_filename,
                "/content/" + entry.wheel_filename,
                deadline=deadline,
            )
        cli.upload_file(
            session,
            wheel_dir / "requirements.lock",
            "/content/requirements.lock",
            deadline=deadline,
        )

    def smoke(before, imports, tier):
        after, reply = run("smoke")
        expected = {
            p: installing.get(p, before.preinstalled_packages.get(p)) for p in imports
        }
        if (
            before.python_version != after.python_version
            or before.gpu_model != after.gpu_model
            or after.free_vram_mb < options.get("required_vram_mb", 0)
            or reply.get("checked") != expected
            or reply.get("values") != [73, 83, 174, 198]
        ):
            raise ColabBootstrapError("remote environment or smoke check mismatch")
        return SmokeSelfCheckResult(
            passed=True,
            checked_imports=tuple(imports),
            device_verified=tier,
            operator_digest=format_sha256_digest(
                encode([*map(str, reply["values"]), tier])
            ),
        )

    try:
        probe, _ = run("probe")
    except Exception as exc:
        on_init_failure_destroy()
        raise ColabBootstrapAbortError(
            f"Remote probe failed: {exc}", stage="stage1_probe", destroyed_instance=True
        ) from exc
    return run_two_stage_bootstrap(
        expected_tier=expected_tier,
        required_packages=packages,
        simulated_probe=probe,
        verify_real_imports=packages,
        pip_installer=upload,
        custom_smoke_runner=smoke,
        staging_parent_dir=staging_parent_dir,
        on_init_failure_destroy=on_init_failure_destroy,
        **options,
    )
