"""Pinned preflight executed on the allocated host before transferring training examples."""

from importlib import metadata
import json
from pathlib import Path
import platform
import shutil
import sys


def probe():
    # No mounts, installs, secret reads, or network clients. Keep the full list fixed.
    if "google.colab.drive" in sys.modules or (Path("/content") / "drive").exists():
        raise RuntimeError("mounted storage forbidden")
    request = Path("neural.probe.json").read_bytes()
    args = json.loads(request)
    if set(args) != {"nonce", "tier"} or args["tier"] not in (
        "CPU",
        "T4",
        "L4",
        "A100",
        "H100",
    ):
        raise ValueError("invalid preflight")
    installed = {}
    for pkg in (
        "torch",
        "cupy",
        "numpy",
        "scipy",
        "pyarrow",
        "polars",
        "exchange_calendars",
        "optuna",
        "safetensors",
    ):
        try:
            installed[pkg] = metadata.version(pkg)
        except metadata.PackageNotFoundError:
            installed[pkg] = None
    info = shutil.disk_usage(Path.cwd())
    model = runtime = capability = None
    free = total = 0
    if args["tier"] != "CPU":
        from importlib import import_module

        torch = import_module("torch")
        if not torch.cuda.is_available():
            raise RuntimeError("CUDA required")
        model = torch.cuda.get_device_name()
        runtime = torch.version.cuda
        capability = "sm_" + "".join(map(str, torch.cuda.get_device_capability()))
        free, total = torch.cuda.mem_get_info()
        check = torch.tensor([[1, 2], [3, 4]], dtype=torch.int64, device="cuda")
        if not check.is_cuda or (check * check).sum().item() != 30:
            raise RuntimeError("GPU self-check failed")
    reply = dict(
        request=args,
        host=dict(
            python_version=platform.python_version(),
            cuda_driver_version=None,
            cuda_runtime_version=runtime,
            gpu_model=model,
            compute_capability=capability,
            total_vram_mb=total // 2**20,
            free_vram_mb=free // 2**20,
            total_disk_mb=info.total // 2**20,
            free_disk_mb=info.free // 2**20,
            preinstalled_packages=installed,
            drive_mount_detected=False,
        ),
    )
    with Path("neural.host.json").open("xb") as dest:
        dest.write(
            json.dumps(reply, sort_keys=True, separators=(",", ":")).encode("ascii")
        )


if __name__ == "__main__":
    probe()
