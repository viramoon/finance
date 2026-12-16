"""Manual, single-attempt Colab handoff for synthetic acceptance testing."""

from base64 import b64encode
from dataclasses import asdict
from pathlib import Path
import time
import zlib

from ...core.research_plan import MAX_RECORD, digest, encode
from .journal import Journal
from .publish import Study
from .storage import Local, external, read_file


def generate(local: Local, journal: Journal, study: Study) -> dict:
    plan = study.plan
    if plan.source != "synthetic":
        raise PermissionError("Manual notebooks are restricted to synthetic trials")
    if journal.replay(study) or journal.finished:
        return journal.finalize()
    if journal.pending_manual():
        task = journal.task(journal.attempts)
    else:
        task, _ = journal.reserve()
    journal.folder.put(journal.name(f"{task['attempt']}-manual"), encode(task))
    attempt = task["attempt"]
    payload = {
        "runner.pyz": study.runner,
        "plan.txt": encode(asdict(plan)),
        "trial.txt": encode(task),
        "study.bin": study.study,
    }
    if task["frozen"] is not None:
        payload["holdout.bin"] = study.holdout
    packed = {k: b64encode(zlib.compress(v)).decode() for k, v in payload.items()}
    args = [
        "-I",
        *(["-S"] if plan.device == "CPU" else []),
        "runner.pyz",
        plan.key,
        digest(encode(task)),
    ]
    program = f"""import base64, hashlib, pathlib, subprocess, sys, tempfile, time, zlib
from google.colab import files

payload = {packed!r}
output = pathlib.Path("research-{plan.key}-{attempt}.txt").resolve()
with tempfile.TemporaryDirectory() as folder:
    root = pathlib.Path(folder)
    for name, contents in payload.items():
        (root / name).write_bytes(zlib.decompress(base64.b64decode(contents)))
    if hashlib.sha256((root / "runner.pyz").read_bytes()).hexdigest() != {plan.runner!r}:
        raise ValueError("Worker hash mismatch")
    remaining = {plan.expires_at} - time.time()
    if remaining <= 0:
        raise ValueError("Expired plan")
    subprocess.run([sys.executable, *{args!r}], cwd=root, check=True,
                   timeout=min({plan.attempt_seconds}, remaining))
    output.write_bytes((root / "result-{attempt}.txt").read_bytes())
files.download(str(output))
"""
    notebook = {
        "nbformat": 4,
        "nbformat_minor": 4,
        "metadata": {"kernelspec": {"name": "python3", "display_name": "Python 3"}},
        "cells": [
            {
                "cell_type": "markdown",
                "metadata": {},
                "source": [
                    f"# 合成研究试验 {attempt} · {plan.device}\n",
                    f"选择 Python 3.12 或 3.13，设备选 {plan.device}。"
                    + (
                        f"需预装带 CUDA 的 PyTorch {plan.torch_version}。"
                        if plan.torch_version
                        else ""
                    )
                    + "运行失败也要断开并删除运行时。\n",
                    f"计划 SHA-256 `{plan.key}`。只运行一次。下载结果后断开并删除运行时，在控制端用 accept 校验。",
                ],
            },
            {
                "cell_type": "code",
                "metadata": {},
                "execution_count": None,
                "outputs": [],
                "source": program.splitlines(keepends=True),
            },
        ],
    }
    name = journal.name(f"{attempt}-manual").removesuffix(".json") + ".ipynb"
    local.put(name, encode(notebook))
    return {"notebook": name, "attempt": attempt}


def accept(journal: Journal, study: Study, path: Path) -> dict:
    if study.plan.source != "synthetic":
        raise PermissionError("Only synthetic notebook outputs are accepted")
    if journal.replay(study) or journal.finished:
        return journal.finalize()
    if not journal.pending_manual():
        raise ValueError("No outstanding manual trial")
    attempt = journal.attempts
    task = journal.task(attempt)
    if journal.folder.require(journal.name(f"{attempt}-manual")) != encode(task):
        raise ValueError("No matching manual reservation")
    data = read_file(external(path), MAX_RECORD)
    study.plan.require_time()
    deadline = time.monotonic() + study.plan.attempt_seconds
    journal.folder.deadline = deadline
    journal.commit(study, task, data, deadline)
    if journal.finished:
        return journal.finalize()
    return {"completed": len(journal.records), "attempts": journal.attempts}


def abandon(journal: Journal, attempt: int) -> dict:
    journal.replay()
    if attempt != journal.attempts or not journal.pending_manual():
        raise ValueError("No matching outstanding notebook")
    journal.folder.put(
        journal.name(f"{attempt}-abandoned"), encode(journal.task(attempt))
    )
    return {"abandoned": attempt}
