"""Standalone preflight run on the assigned VM before receiving any research input."""

from importlib import import_module, metadata
import json
from pathlib import Path
import platform
import shutil
import subprocess
import sys


def observe(packages, tier):
    if "google.colab.drive" in sys.modules or (Path("/content") / "drive").exists():
        raise RuntimeError("mounted storage forbidden")
    installed = {}
    for package in packages:
        try:
            installed[package] = metadata.version(package)
        except metadata.PackageNotFoundError:
            installed[package] = None
    model = driver = capability = None
    free = total = 0
    if tier != "CPU":
        row = subprocess.check_output(
            [
                "nvidia-smi",
                "-i",
                "0",
                "--query-gpu=name,driver_version,compute_cap,memory.total,memory.free",
                "--format=csv,noheader,nounits",
            ],
            text=True,
            timeout=15,
        )
        model, driver, capability, total, free = map(str.strip, row.split(","))
    disk = shutil.disk_usage(Path.cwd())
    return dict(
        python_version=platform.python_version(),
        cuda_driver_version=driver,
        cuda_runtime_version=None,
        gpu_model=model,
        compute_capability=capability,
        total_vram_mb=int(total),
        free_vram_mb=int(free),
        total_disk_mb=disk.total // 2**20,
        free_disk_mb=disk.free // 2**20,
        preinstalled_packages=installed,
        drive_mount_detected=False,
    )


def main():
    request = json.loads(Path("bootstrap.request.json").read_bytes())
    packages, tier = request["packages"], request["tier"]
    host = observe(packages, tier)
    result = {"request": request, "host": host}
    if request["stage"] == "smoke":
        if request["install"]:
            subprocess.run(
                [
                    sys.executable,
                    "-m",
                    "pip",
                    "--isolated",
                    "install",
                    "--no-index",
                    "--no-deps",
                    "--require-hashes",
                    "--disable-pip-version-check",
                    "--find-links",
                    ".",
                    "-r",
                    "requirements.lock",
                ],
                check=True,
                timeout=300,
            )
            host.update(observe(packages, tier))
        checked = {}
        for pkg in packages:
            module = import_module(pkg)
            checked[pkg] = metadata.version(pkg)
            if pkg == "torch" and tier != "CPU":
                tensor = module.tensor([1, 2, 3, 4], device="cuda:0")
                if not tensor.is_cuda or (tensor * tensor).sum().item() != 30:
                    raise RuntimeError("GPU smoke check failed")
                host["cuda_runtime_version"] = module.version.cuda
        values = [
            a * c + b * d for a, b in ((2, 3), (5, 7)) for c, d in ((11, 17), (13, 19))
        ]
        result.update(checked=checked, values=values)
    with Path("bootstrap." + request["stage"] + ".json").open("xb") as output:
        output.write(json.dumps(result, sort_keys=True, separators=(",", ":")).encode())


if __name__ == "__main__":
    main()
