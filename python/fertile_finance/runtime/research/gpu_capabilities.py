"""Hardware & CUDA capability probe and machine-readable node capability manifest.

Inspects GPU model/architecture/VRAM, NVIDIA driver & CUDA runtime versions,
local disk capacity, package versions, and study grant readiness.

Explicitly distinguishes `"hardware_verified"` (probed from real attached NVIDIA
hardware) from `"simulated_verification"` (deterministic mock/simulation hooks
or CPU-only environments), and classifies node state into one of the six
canonical states:
`offline | waiting_grant | ready_idle | running | degraded | error`.
"""

from collections.abc import Mapping, Sequence
from contextlib import closing
from dataclasses import dataclass
from importlib import import_module
from importlib.metadata import PackageNotFoundError, version as pkg_version
from pathlib import Path
import re
import shutil
import subprocess
import sys
import time
from typing import Any

from ...core.research_plan import MAX_RECORD, check_int, decode, digest, encode
from ...core.study_v4 import decode_strict_json
from .policy_grant import (
    MANUAL_GRANT_SCHEMA,
    POLICY_GRANT_SCHEMA,
    PolicyGrantError,
    PolicyGrantLedger,
    PolicyGrantV1,
)
from .storage import external, read_file

CAPABILITY_MANIFEST_SCHEMA = "gpu-capability-manifest.v1"

CAPABILITY_STATES: tuple[str, ...] = (
    "offline",
    "waiting_grant",
    "ready_idle",
    "running",
    "degraded",
    "error",
)
VERIFICATION_MODES: tuple[str, ...] = (
    "hardware_verified",
    "simulated_verification",
)
GRANT_STATUSES: tuple[str, ...] = (
    "active_policy_grant",
    "active_manual_grant",
    "missing",
    "expired",
    "revoked",
    "invalid",
)
INSPECTED_PACKAGES: tuple[str, ...] = (
    "torch",
    "numpy",
    "pyarrow",
    "safetensors",
)

_NODE_ID_RE = re.compile(r"[a-z0-9][a-z0-9_.-]{0,63}")
_REASON_RE = re.compile(r"[a-z][a-z0-9_]{0,63}")
_MIB = 1024 * 1024


@dataclass(frozen=True)
class GpuDeviceInfo:
    index: int
    model_name: str
    compute_capability: str
    total_vram_mb: int
    free_vram_mb: int
    temperature_c: int | None = None
    power_watts: int | None = None

    def __post_init__(self) -> None:
        check_int(self.index, low=0, high=63)
        if not isinstance(self.model_name, str) or not self.model_name.strip():
            raise ValueError("model_name must be non-empty")
        if not isinstance(self.compute_capability, str) or not re.fullmatch(
            r"sm_[0-9]{2,3}[a-z]?", self.compute_capability
        ):
            raise ValueError(
                f"compute_capability must match 'sm_XX', got {self.compute_capability!r}"
            )
        check_int(self.total_vram_mb, low=1, high=1_048_576)
        check_int(self.free_vram_mb, low=0, high=self.total_vram_mb)
        if self.temperature_c is not None:
            check_int(self.temperature_c, low=0, high=200)
        if self.power_watts is not None:
            check_int(self.power_watts, low=0, high=5_000)

    def to_dict(self) -> dict[str, Any]:
        return {
            "compute_capability": self.compute_capability,
            "free_vram_mb": self.free_vram_mb,
            "index": self.index,
            "model_name": self.model_name,
            "power_watts": self.power_watts,
            "temperature_c": self.temperature_c,
            "total_vram_mb": self.total_vram_mb,
        }


@dataclass(frozen=True)
class DiskCapabilityInfo:
    total_mb: int
    free_mb: int
    min_required_mb: int
    healthy: bool

    def __post_init__(self) -> None:
        check_int(self.total_mb, low=0, high=10**12)
        check_int(self.free_mb, low=0, high=max(1, self.total_mb))
        check_int(self.min_required_mb, low=1, high=10**12)
        if type(self.healthy) is not bool:
            raise ValueError("DiskCapabilityInfo.healthy must be a boolean")

    def to_dict(self) -> dict[str, Any]:
        return {
            "free_mb": self.free_mb,
            "healthy": self.healthy,
            "min_required_mb": self.min_required_mb,
            "total_mb": self.total_mb,
        }


@dataclass(frozen=True)
class SimulatedHardwareSpec:
    """Deterministic simulation hook when testing or running without physical GPUs."""

    devices: tuple[GpuDeviceInfo, ...] = ()
    nvidia_driver_version: str | None = None
    cuda_runtime_version: str | None = None
    disk_total_mb: int = 102_400
    disk_free_mb: int = 51_200
    package_overrides: Mapping[str, str | None] | None = None
    force_offline: bool = False
    driver_error: bool = False


def infer_gpu_tier(devices: Sequence[GpuDeviceInfo]) -> str:
    """Map probed GPU model/VRAM deterministically to canonical tier."""
    if not devices:
        return "NONE"
    primary = max(devices, key=lambda d: d.total_vram_mb)
    upper = primary.model_name.upper()
    if "H100" in upper:
        return "H100"
    if "A100" in upper:
        return "A100"
    if "L4" in upper and "L40" not in upper:
        return "L4"
    if "T4" in upper:
        return "T4"
    if primary.total_vram_mb >= 75_000:
        return "H100"
    if primary.total_vram_mb >= 38_000:
        return "A100"
    if primary.total_vram_mb >= 21_000:
        return "L4"
    if primary.total_vram_mb >= 14_000:
        return "T4"
    return "OTHER_GPU"


@dataclass(frozen=True)
class GpuCapabilityManifest:
    """Machine-readable GPU & node capability report (`gpu-capability-manifest.v1`)."""

    schema: str
    node_id: str
    probed_at: int
    status: str
    status_reason: str
    verification_mode: str
    simulated: bool
    gpu_present: bool
    gpu_tier: str
    gpu_devices: tuple[GpuDeviceInfo, ...]
    nvidia_driver_version: str | None
    cuda_runtime_version: str | None
    disk: DiskCapabilityInfo
    packages: dict[str, str | None]
    grant_status: str
    active_session_id: str | None = None

    def __post_init__(self) -> None:
        if self.schema != CAPABILITY_MANIFEST_SCHEMA:
            raise ValueError(f"Expected schema {CAPABILITY_MANIFEST_SCHEMA!r}")
        if not _NODE_ID_RE.fullmatch(self.node_id):
            raise ValueError(f"Invalid node_id {self.node_id!r}")
        check_int(self.probed_at, low=1, high=2**40)
        if self.status not in CAPABILITY_STATES:
            raise ValueError(f"Unsupported capability status {self.status!r}")
        if not _REASON_RE.fullmatch(self.status_reason):
            raise ValueError(f"Invalid status_reason {self.status_reason!r}")
        if self.verification_mode not in VERIFICATION_MODES:
            raise ValueError(
                f"Unsupported verification_mode {self.verification_mode!r}"
            )
        if type(self.simulated) is not bool or type(self.gpu_present) is not bool:
            raise ValueError("simulated and gpu_present must be booleans")
        # HARD RULE: simulated probes or probes without real GPU hardware can NEVER claim hardware_verified.
        if self.simulated and self.verification_mode != "simulated_verification":
            raise ValueError(
                "Simulated hardware probes must be labeled 'simulated_verification', never 'hardware_verified'"
            )
        if not self.gpu_present and self.verification_mode == "hardware_verified":
            raise ValueError(
                "Cannot claim 'hardware_verified' GPU capability when gpu_present=False"
            )
        if self.gpu_present != (len(self.gpu_devices) > 0):
            raise ValueError("gpu_present must match non-empty gpu_devices")
        if self.gpu_tier not in ("T4", "L4", "A100", "H100", "OTHER_GPU", "NONE"):
            raise ValueError(f"Unsupported gpu_tier {self.gpu_tier!r}")
        if self.grant_status not in GRANT_STATUSES:
            raise ValueError(f"Unsupported grant_status {self.grant_status!r}")

    def to_dict(self) -> dict[str, Any]:
        return {
            "active_session_id": self.active_session_id,
            "cuda_runtime_version": self.cuda_runtime_version,
            "disk": self.disk.to_dict(),
            "gpu_devices": [d.to_dict() for d in self.gpu_devices],
            "gpu_present": self.gpu_present,
            "gpu_tier": self.gpu_tier,
            "grant_status": self.grant_status,
            "node_id": self.node_id,
            "nvidia_driver_version": self.nvidia_driver_version,
            "packages": dict(sorted(self.packages.items())),
            "probed_at": self.probed_at,
            "schema": self.schema,
            "simulated": self.simulated,
            "status": self.status,
            "status_reason": self.status_reason,
            "verification_mode": self.verification_mode,
        }

    def to_json_bytes(self) -> bytes:
        return encode(self.to_dict())

    @property
    def digest(self) -> str:
        return digest(self.to_json_bytes())

    @classmethod
    def from_json_bytes(cls, raw: bytes) -> "GpuCapabilityManifest":
        data = decode(raw)
        if not isinstance(data, dict):
            raise ValueError("Expected capability manifest object")
        devices = tuple(GpuDeviceInfo(**d) for d in data["gpu_devices"])
        disk = DiskCapabilityInfo(**data["disk"])
        return cls(
            schema=data["schema"],
            node_id=data["node_id"],
            probed_at=data["probed_at"],
            status=data["status"],
            status_reason=data["status_reason"],
            verification_mode=data["verification_mode"],
            simulated=data["simulated"],
            gpu_present=data["gpu_present"],
            gpu_tier=data["gpu_tier"],
            gpu_devices=devices,
            nvidia_driver_version=data["nvidia_driver_version"],
            cuda_runtime_version=data["cuda_runtime_version"],
            disk=disk,
            packages=dict(data["packages"]),
            grant_status=data["grant_status"],
            active_session_id=data.get("active_session_id"),
        )


def _inspect_packages(
    overrides: Mapping[str, str | None] | None = None,
) -> dict[str, str | None]:
    versions: dict[str, str | None] = {
        "python": f"{sys.version_info.major}.{sys.version_info.minor}.{sys.version_info.micro}"
    }
    for name in INSPECTED_PACKAGES:
        if overrides is not None and name in overrides:
            versions[name] = overrides[name]
            continue
        try:
            versions[name] = pkg_version(name)
        except (PackageNotFoundError, Exception):
            versions[name] = None
    if overrides is not None and "python" in overrides and overrides["python"]:
        versions["python"] = overrides["python"]
    return versions


def _inspect_grant_status(
    grant_path: Path | None,
    *,
    ledger_db_path: Path | None,
    now_ts: int,
) -> str:
    if grant_path is None or not grant_path.exists():
        return "missing"
    try:
        raw = decode_strict_json(
            read_file(external(grant_path), MAX_RECORD, private=True),
            max_bytes=MAX_RECORD,
        )
    except Exception:
        return "invalid"

    schema = raw.get("schema")
    if schema == POLICY_GRANT_SCHEMA:
        try:
            policy = PolicyGrantV1.from_dict(raw)
        except Exception:
            return "invalid"
        if policy.revoked:
            return "revoked"
        if ledger_db_path is not None and ledger_db_path.exists():
            try:
                with closing(PolicyGrantLedger(ledger_db_path)) as ledger:
                    if ledger.is_policy_revoked(policy.policy_id):
                        return "revoked"
            except PolicyGrantError:
                return "invalid"
        if now_ts >= policy.expires_at:
            return "expired"
        return "active_policy_grant"

    if schema == MANUAL_GRANT_SCHEMA:
        exp = raw.get("expires_at")
        if type(exp) is not int:
            return "invalid"
        return "expired" if now_ts >= exp else "active_manual_grant"

    return "invalid"


def _probe_real_nvidia_hardware() -> tuple[
    tuple[GpuDeviceInfo, ...], str | None, str | None, bool, bool
]:
    """Inspect real attached NVIDIA GPUs via `nvidia-smi` and optional `torch.cuda` smoke verification."""
    smi = shutil.which("nvidia-smi")
    if smi is None:
        return (), None, None, False, False

    try:
        proc = subprocess.run(
            [
                smi,
                "--query-gpu=index,name,compute_cap,memory.total,memory.free,temperature.gpu,power.draw,driver_version",
                "--format=csv,noheader,nounits",
            ],
            capture_output=True,
            text=True,
            timeout=5,
            check=False,
        )
    except (OSError, subprocess.SubprocessError):
        return (), None, None, False, True

    if proc.returncode != 0 or not proc.stdout.strip():
        return (), None, None, False, True

    devices: list[GpuDeviceInfo] = []
    driver_ver: str | None = None
    for line in proc.stdout.strip().splitlines():
        parts = [p.strip() for p in line.split(",")]
        if len(parts) < 8:
            continue
        try:
            idx = int(parts[0])
            name = parts[1]
            cc_clean = parts[2].replace(".", "")
            if not cc_clean.isdigit():
                cc_clean = "80"
            total_mb = max(1, int(float(parts[3])))
            free_mb = min(total_mb, max(0, int(float(parts[4]))))
            temp = (
                int(float(parts[5])) if parts[5] not in ("", "[N/A]", "N/A") else None
            )
            power = (
                int(float(parts[6])) if parts[6] not in ("", "[N/A]", "N/A") else None
            )
            driver_ver = parts[7] or driver_ver
            devices.append(
                GpuDeviceInfo(
                    index=idx,
                    model_name=name,
                    compute_capability=f"sm_{cc_clean}",
                    total_vram_mb=total_mb,
                    free_vram_mb=free_mb,
                    temperature_c=temp,
                    power_watts=power,
                )
            )
        except ValueError:
            continue

    if not devices:
        return (), driver_ver, None, False, True

    cuda_ver: str | None = None
    cuda_smoke_ok = False
    try:
        torch = import_module("torch")
        cuda_ver = getattr(torch.version, "cuda", None)
        if torch.cuda.is_available():
            t = torch.tensor([1, 2, 3], device="cuda")
            cuda_smoke_ok = int(t.sum().item()) == 6
    except Exception:
        cuda_smoke_ok = False

    return tuple(devices), driver_ver, cuda_ver, cuda_smoke_ok, False


def probe_gpu_capabilities(
    root: Path,
    *,
    node_id: str = "local-research-node",
    grant_path: Path | None = None,
    ledger_db_path: Path | None = None,
    min_disk_mb: int = 2_048,
    gpu_required: bool = False,
    active_session_id: str | None = None,
    last_heartbeat_at: int | None = None,
    heartbeat_ttl_seconds: int = 120,
    simulated_spec: SimulatedHardwareSpec | None = None,
    now_ts: int | None = None,
) -> GpuCapabilityManifest:
    """Probe local or simulated hardware & grant readiness and emit `GpuCapabilityManifest`."""
    now = int(time.time()) if now_ts is None else now_ts
    check_int(min_disk_mb, low=1, high=10**9)
    check_int(heartbeat_ttl_seconds, low=5, high=86_400)

    is_offline = (
        not root.exists()
        or (simulated_spec is not None and simulated_spec.force_offline)
        or (
            last_heartbeat_at is not None
            and now - last_heartbeat_at > heartbeat_ttl_seconds
        )
    )

    if simulated_spec is not None:
        simulated = True
        devices = simulated_spec.devices
        driver_ver = simulated_spec.nvidia_driver_version
        cuda_ver = simulated_spec.cuda_runtime_version
        driver_err = simulated_spec.driver_error
        verification_mode = "simulated_verification"
        disk_total = simulated_spec.disk_total_mb
        disk_free = simulated_spec.disk_free_mb
        packages = _inspect_packages(simulated_spec.package_overrides)
    else:
        devices, driver_ver, cuda_ver, cuda_smoke_ok, driver_err = (
            _probe_real_nvidia_hardware()
        )
        if devices and cuda_smoke_ok:
            simulated = False
            verification_mode = "hardware_verified"
        else:
            # Without verified physical CUDA execution, explicitly tag as simulated/CPU verification.
            simulated = False
            verification_mode = "simulated_verification"
        if root.exists():
            usage = shutil.disk_usage(root)
            disk_total = usage.total // _MIB
            disk_free = usage.free // _MIB
        else:
            disk_total = 0
            disk_free = 0
        packages = _inspect_packages()

    disk_healthy = disk_free >= min_disk_mb and disk_total > 0
    disk_info = DiskCapabilityInfo(
        total_mb=disk_total,
        free_mb=disk_free,
        min_required_mb=min_disk_mb,
        healthy=disk_healthy,
    )
    gpu_present = len(devices) > 0
    tier = infer_gpu_tier(devices)
    grant_status = _inspect_grant_status(
        grant_path, ledger_db_path=ledger_db_path, now_ts=now
    )

    # Deterministic 6-state classification: offline | error | waiting_grant | running | degraded | ready_idle
    status: str
    reason: str
    if is_offline:
        status = "offline"
        reason = "node_unreachable_or_stale_heartbeat"
    elif not disk_healthy:
        status = "error"
        reason = "insufficient_disk_space"
    elif grant_status == "invalid":
        status = "error"
        reason = "corrupt_or_invalid_grant"
    elif driver_err and gpu_required:
        status = "error"
        reason = "nvidia_driver_or_cuda_failure"
    elif not gpu_present and gpu_required:
        status = "error"
        reason = "required_gpu_missing"
    elif grant_status in ("missing", "expired", "revoked"):
        status = "waiting_grant"
        reason = (
            "missing_study_grant"
            if grant_status == "missing"
            else "expired_study_grant"
            if grant_status == "expired"
            else "revoked_study_grant"
        )
    elif driver_err or (gpu_present and cuda_ver is None):
        status = "degraded"
        reason = "cuda_runtime_unavailable_cpu_fallback_only"
    elif not gpu_present:
        status = "running" if active_session_id is not None else "degraded"
        reason = (
            "active_cpu_session"
            if active_session_id is not None
            else "no_physical_gpu_cpu_only"
        )
    elif any(d.temperature_c is not None and d.temperature_c >= 85 for d in devices):
        status = "degraded"
        reason = "gpu_thermal_throttling"
    elif active_session_id is not None:
        status = "running"
        reason = "active_study_session"
    else:
        status = "ready_idle"
        reason = "ready"

    return GpuCapabilityManifest(
        schema=CAPABILITY_MANIFEST_SCHEMA,
        node_id=node_id,
        probed_at=now,
        status=status,
        status_reason=reason,
        verification_mode=verification_mode,
        simulated=simulated,
        gpu_present=gpu_present,
        gpu_tier=tier,
        gpu_devices=devices,
        nvidia_driver_version=driver_ver,
        cuda_runtime_version=cuda_ver,
        disk=disk_info,
        packages=packages,
        grant_status=grant_status,
        active_session_id=active_session_id,
    )
