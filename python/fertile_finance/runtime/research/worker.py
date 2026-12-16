"""Entry point inside the allowlisted, read-only worker zipapp."""

from importlib import import_module
import os
from pathlib import Path
import platform
import re
import shutil
import sys

from ...core.research_plan import (
    MAX_PART,
    MAX_RECORD,
    WORKER_PYTHONS,
    Plan,
    check_int,
    decode,
    digest,
    encode,
    verify,
)
from ...data_layer.research_snapshot import panel
from ...domain.daily_ridge import evaluate_trial


def hardware(plan: Plan) -> tuple[dict, object]:
    version = platform.python_version()
    if version.rpartition(".")[0] not in WORKER_PYTHONS:
        raise RuntimeError("Expected Python 3.12 or 3.13 for the research worker")
    if shutil.disk_usage(".").free < 256 * 1024**2:
        raise RuntimeError("Insufficient temporary disk")
    if (
        sys.platform == "linux"
        and os.sysconf("SC_AVPHYS_PAGES") * os.sysconf("SC_PAGE_SIZE") < 256 * 1024**2
    ):
        raise RuntimeError("Insufficient free memory")
    environment = {
        "python": version,
        "device": plan.device,
        "torch": None,
        "cuda": None,
    }
    if plan.device == "CPU":
        return environment, None
    torch = import_module("torch")
    if (
        torch.__version__.split("+")[0] != plan.torch_version
        or not torch.cuda.is_available()
    ):
        raise RuntimeError("Required PyTorch or CUDA unavailable")
    name = torch.cuda.get_device_name(0)
    if (
        not re.search(rf"\b{plan.device}\b", name)
        or torch.cuda.mem_get_info(0)[0] < 256 * 1024**2
    ):
        raise RuntimeError("Wrong accelerator or insufficient GPU memory")
    environment.update(torch=str(torch.__version__), cuda=torch.version.cuda)
    return environment, lambda values: torch.tensor(
        values, dtype=torch.int64, device="cuda:0"
    )


def _read(name: str, limit: int) -> bytes:
    with Path(name).open("rb") as file:
        data = file.read(limit + 1)
    if len(data) > limit:
        raise ValueError("Oversized worker input")
    return data


def main():
    plan = Plan.load(_read("plan.txt", MAX_RECORD), sys.argv[1])
    verify(Path(sys.argv[0]).read_bytes(), plan.runner)
    plan.require_time()
    env, tensor = hardware(plan)
    if sys.argv[2] == "probe":
        Path("probe.txt").write_bytes(encode(env))
        return
    task = decode(verify(_read("trial.txt", MAX_RECORD), sys.argv[2]))
    if task["plan"] != plan.key or set(task) != {"plan", "attempt", "lag", "frozen"}:
        raise ValueError("Task does not match plan")
    check_int(task["attempt"], low=1, high=plan.max_attempts)
    study = _read("study.bin", MAX_PART)
    holdout = _read("holdout.bin", MAX_PART) if task["frozen"] is not None else None
    result = evaluate_trial(
        plan,
        *panel(plan, study, holdout),
        task["lag"],
        task["frozen"],
        tensor,
    )
    record = {"task": task, "environment": env, "result": result}
    plan.require_time()
    Path(f"result-{task['attempt']}.txt").write_bytes(
        encode({"record": record, "sha256": digest(encode(record))})
    )
