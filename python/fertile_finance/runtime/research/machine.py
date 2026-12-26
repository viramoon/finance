"""One foreground controller, one disposable worker, no remote credentials."""

from collections.abc import Callable
from dataclasses import asdict
import os
from pathlib import Path
import re
import secrets
import sys
import time

from ...core.research_plan import MAX_RECORD, decode, digest, encode
from ...core.source_events import observe
from .publish import Study
from .storage import Local, cli_env, command, read_file


@observe("colab")
def _colab(local: Local, *args: str, deadline=float("inf"), timeout=30) -> bytes:
    config = local.root / "sessions.json"
    if config.is_symlink():
        raise RuntimeError("Unexpected Colab session store")
    return command(
        ["colab", "--config", str(config), *args],
        min(timeout, deadline - time.monotonic()),
        env=cli_env(),
    )


def _account(local: Local, deadline=float("inf")) -> str:
    text = _colab(local, "whoami", deadline=deadline).decode()
    match = re.search(r"^Email:\s+(\S+@\S+)$", text, re.MULTILINE)
    if not match:
        raise RuntimeError("Unable to verify Colab identity")
    return digest(match[1].lower().encode())


def _sessions(local: Local, deadline=float("inf")) -> dict[str, tuple[str, str]]:
    listing = _colab(local, "sessions", deadline=deadline).decode().strip()
    empty = False
    sessions = {}
    for line in listing.splitlines():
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
            empty = True
            continue
        row = re.fullmatch(
            r"\[([^\]]+)\] ([a-zA-Z0-9_.-]+) \| Hardware: (\w+) \| Shape: .+ \| Variant: \w+",
            line,
        )
        if not row or row[2] in sessions:
            raise RuntimeError("Unrecognized Colab session list")
        sessions[row[2]] = (row[1], row[3])
    if bool(sessions) == empty:
        raise RuntimeError("Empty Colab session response")
    return sessions


def _checked_sessions(
    local: Local, deadline=float("inf")
) -> dict[str, tuple[str, str]]:
    sessions = _sessions(local, deadline)
    # CLI 0.8.1 can return an empty list when authentication fails with no local state.
    usage = _colab(local, "usage", deadline=deadline).decode()
    count = re.search(r"^Active assignments: (\d+)$", usage, re.MULTILINE)
    if count is None or int(count[1]) != len(sessions):
        raise RuntimeError("Conflicting Colab assignment counts")
    return sessions


def release(local: Local, *, confirm_inactive=False) -> None:
    """May be retried even after the plan or the data grant expires."""
    active = local.get("active.json")
    if active is None:
        return
    state = decode(active)
    if _account(local) != state["account"]:
        raise RuntimeError("Restore the original Colab identity to check release")
    name = state["name"]
    endpoint = local.get(name + ".endpoint")
    current = _sessions(local)
    endpoints = [key for key, row in current.items() if row[0] == name]
    if len(endpoints) > 1:
        raise RuntimeError("Ambiguous Colab session name")
    known = endpoint.decode() if endpoint else next(iter(endpoints), None)
    if known is not None and known in current:
        alias = current[known][0]
        if known in state["before"] or alias not in (name, "?"):
            raise RuntimeError("Session ownership changed; check Colab manually")
        local.put(name + ".endpoint", known.encode())
        if alias == "?" and any(row[0] == known for row in current.values()):
            raise RuntimeError("Ambiguous Colab endpoint")
        _colab(local, "stop", "-s", name if alias == name else known, timeout=45)
    after = _checked_sessions(local)
    if (
        (known is None and not confirm_inactive)
        or known in after
        or any(row[0] == name for row in after.values())
        or (known is None and after.keys() - set(state["before"]))
    ):
        raise RuntimeError("Colab release unconfirmed; check server assignments")
    local.put(name + ".released", active)
    (local.root / "active.json").unlink()
    local.flush()


class Machine:
    """Run the signed-off package in an isolated process, one attempt at a time."""

    def __init__(
        self,
        scratch: Path,
        study: Study,
        *,
        forbid_remote_holdout: bool = False,
    ):
        self.scratch = scratch
        self.study = study
        self.plan = study.plan
        self.deadline = float("inf")
        self.environment = None
        self.forbid_remote_holdout = forbid_remote_holdout

    def launch(self):
        pass

    def close(self):
        pass

    def send(self, name: str, data: bytes):
        (self.scratch / name).write_bytes(data)

    def invoke(self, request: str, filename: str) -> bytes:
        args = [sys.executable, "-I"]
        if self.plan.device == "CPU":
            args.append("-S")
        args.extend(["runner.pyz", self.plan.key, request])
        env = {
            k: os.environ[k]
            for k in (
                "CUDA_VISIBLE_DEVICES",
                "CUDA_DEVICE_ORDER",
                "NVIDIA_VISIBLE_DEVICES",
            )
            if k in os.environ
        }
        command(args, self.deadline - time.monotonic(), cwd=self.scratch, env=env)
        return read_file(self.scratch / filename, MAX_RECORD)

    def submit(self, task: dict) -> bytes:
        if task["frozen"] is not None and (
            self.forbid_remote_holdout
            or getattr(self.plan, "schema", "") == "research.v4"
        ):
            raise PermissionError("Uploading holdout.bin to remote worker is forbidden")
        if self.environment is None:
            self.launch()
            self.send("runner.pyz", self.study.runner)
            self.send("plan.txt", encode(asdict(self.plan)))
            self.environment = decode(self.invoke("probe", "probe.txt"))
            if self.environment["device"] != self.plan.device:
                raise RuntimeError("Unexpected device")
            self.send("study.bin", self.study.study)
        if task["frozen"] is not None:
            self.send("holdout.bin", self.study.holdout)
        self.send("trial.txt", encode(task))
        return self.invoke(digest(encode(task)), f"result-{task['attempt']}.txt")


class Colab(Machine):
    def __init__(
        self,
        scratch: Path,
        study: Study,
        local: Local,
        account: str,
        check: Callable[[], None],
        *,
        forbid_remote_holdout: bool = False,
    ):
        super().__init__(
            scratch,
            study,
            forbid_remote_holdout=forbid_remote_holdout,
        )
        self.local = local
        self.name = "research-" + secrets.token_hex(8)
        self.account = digest(account.lower().encode())
        self.check = check
        self.pending = False

    def _cli(self, action: str, *args: str):
        self.check()
        _colab(
            self.local,
            action,
            "-s",
            self.name,
            *args,
            deadline=self.deadline,
            timeout=self.plan.attempt_seconds,
        )

    def _identity(self):
        if _account(self.local, self.deadline) != self.account:
            raise RuntimeError("Unexpected Colab identity")

    def launch(self):
        if (
            _colab(self.local, "version", deadline=self.deadline).strip()
            != b"Version: 0.8.1"
        ):
            raise RuntimeError("Expected google-colab-cli 0.8.1")
        self._identity()
        before = _checked_sessions(self.local, self.deadline)
        if time.monotonic() >= self.deadline:
            raise TimeoutError("Time exhausted before allocation")
        if any(name == self.name for name, _ in before.values()):
            raise RuntimeError("Existing session with same name")
        self.local.put(
            "active.json",
            encode(
                {
                    "account": self.account,
                    "before": sorted(before),
                    "name": self.name,
                    "plan": self.plan.key,
                }
            ),
        )
        self.pending = True
        self._cli(
            "new", *(["--gpu", self.plan.device] if self.plan.device != "CPU" else [])
        )
        current = _sessions(self.local, self.deadline)
        matches = [key for key, row in current.items() if row[0] == self.name]
        if len(matches) != 1 or matches[0] in before:
            raise RuntimeError("Cannot bind newly allocated Colab endpoint")
        self.local.put(self.name + ".endpoint", matches[0].encode())
        if current[matches[0]][1] != self.plan.device:
            raise RuntimeError("Incorrect Colab hardware")

    def close(self):
        if self.pending:
            release(self.local)

    def send(self, name: str, data: bytes):
        if (
            self.forbid_remote_holdout
            or getattr(self.plan, "schema", "") == "research.v4"
        ) and "holdout" in name.lower():
            raise PermissionError("Uploading holdout partition to Colab is forbidden")
        super().send(name, data)
        if name.endswith(".bin"):
            self._identity()
        self._cli("upload", str(self.scratch / name), "/content/" + name)

    def invoke(self, request: str, filename: str) -> bytes:
        # The CLI records executed source. Only identifiers and hashes go into it.
        args = [
            "-I",
            *(["-S"] if self.plan.device == "CPU" else []),
            "runner.pyz",
            self.plan.key,
            request,
        ]
        program = self.scratch / "bootstrap.py"
        seconds = max(1, int(self.deadline - time.monotonic()))
        stop_at = min(self.plan.expires_at, int(time.time()) + seconds)
        program.write_text(
            "import hashlib, pathlib, subprocess, sys, time\n"
            "code = pathlib.Path('runner.pyz').read_bytes()\n"
            f"if hashlib.sha256(code).hexdigest() != {self.plan.runner!r}:\n"
            "    raise ValueError('Worker hash mismatch')\n"
            f"remaining = {stop_at} - time.time()\n"
            "if remaining <= 0: raise TimeoutError('Expired task')\n"
            f"subprocess.run([sys.executable, *{args!r}], check=True, timeout=remaining, env={{}}, "
            "stdout=subprocess.DEVNULL, stderr=subprocess.DEVNULL)\n",
            encoding="utf-8",
        )
        self._cli("exec", "--timeout", str(seconds), "-f", str(program))
        path = self.scratch / filename
        self._cli("download", "/content/" + filename, str(path))
        return read_file(path, MAX_RECORD)
