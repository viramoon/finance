"""Replay immutable reservations and verified receipts, including interrupted runs."""

from dataclasses import dataclass, field
import re
import secrets
import time
from typing import Callable

from ...core.research_plan import (
    MAX_RECORD,
    WORKER_PYTHONS,
    Plan,
    decode,
    digest,
    encode,
    verify,
)
from ...data_layer.research_snapshot import panel
from ...domain.daily_ridge import evaluate_trial, winner
from .machine import Machine
from .publish import Study, destination
from .storage import Folder, Local


class Replicated(Folder):
    """Drive can acknowledge a local intent. It cannot create a new result."""

    def __init__(self, local: Local, remote: Folder, *, readonly: bool):
        self.local = local
        self.remote = remote
        self.readonly = readonly

    def get(self, name: str, limit: int = MAX_RECORD) -> bytes | None:
        self.remote.deadline = self.deadline
        previous = self.local.get(name, limit)
        intent = self.local.get(name + ".pending", limit)
        remote = self.remote.get(name, limit)
        if previous is not None:
            if remote != previous:
                raise ValueError("Drive journal changed or rolled back")
        elif intent is not None:
            if self.readonly:
                raise RuntimeError("Pending upload needs controller recovery")
            if remote is None:
                self.remote.put(name, intent)
                remote = intent
            if remote != intent:
                raise ValueError("Drive conflicts with pending local intent")
            self._confirm(name, intent)
        elif remote is not None:
            raise ValueError("Unrecognized remote journal entry")
        return remote

    def _confirm(self, name: str, data: bytes):
        self.local.put(name, data)
        (self.local.root / (name + ".pending")).unlink()
        self.local.flush()

    def _create(self, name: str, data: bytes):
        if self.readonly:
            raise PermissionError("Read-only research journal")
        self.local.put(name + ".pending", data)
        self.remote.deadline = self.deadline
        self.remote.put(name, data)
        self._confirm(name, data)


def controller_id(local: Local, *, create=False) -> str:
    if create and local.get("controller.id") is None:
        local.put("controller.id", secrets.token_bytes(32))
    return digest(local.require("controller.id"))


def bind(local: Local, outputs: Folder, plan: Plan, *, readonly=False) -> Folder:
    """Bind both read and write operations to the same persistent controller."""
    key = f"owner-{plan.key}.json"
    owner = controller_id(local, create=not readonly)
    target = encode(
        {"target": destination(outputs), "controller": owner, "plan": plan.key}
    )
    folder = (
        local if outputs is local else Replicated(local, outputs, readonly=readonly)
    )
    if readonly:
        if folder.require(key) != target:
            raise ValueError("Wrong journal or controller")
    else:
        folder.put(key, target)
    return folder


def _check_results(metrics: dict):
    keys = {
        "start",
        "end",
        "periods",
        "ic_counts",
        "gross_return",
        "net_return",
        "benchmark_net_return",
        "turnover",
        "fee_fraction",
        "max_drawdown",
        "annual_volatility",
        "sharpe_zero_rf",
        "coverage",
        "net_information_ratio",
        "rank_ic_1",
        "rank_ic_5",
        "rank_ic_20",
        "icir_1",
        "icir_5",
        "icir_20",
    }
    if (
        set(metrics) != keys
        or type(metrics["periods"]) is not int
        or metrics["periods"] < 2
    ):
        raise ValueError("Unexpected or incomplete evaluation metrics")
    counts = metrics["ic_counts"]
    if set(counts) != {"1", "5", "20"} or any(
        type(n) is not int or not 0 <= n <= metrics["periods"] for n in counts.values()
    ):
        raise ValueError("Invalid IC observation counts")
    for key in keys - {"start", "end", "periods", "ic_counts"}:
        if metrics[key] is not None:
            _number(metrics[key])
    for key in ("net_return", "gross_return", "max_drawdown", "turnover", "coverage"):
        if metrics[key] is None:
            raise ValueError("Missing required metric")


def _number(value):
    if not isinstance(value, str) or not re.fullmatch(
        r"-?\d{1,40}(\.\d{1,40})?(E[+-]?\d{1,5})?", value
    ):
        raise ValueError("Invalid decimal result")


def validated(plan: Plan, data: bytes, task: dict) -> dict:
    envelope = decode(data)
    record = envelope["record"]
    verify(encode(record), envelope["sha256"])
    if (
        set(envelope) != {"record", "sha256"}
        or set(record) != {"task", "environment", "result"}
        or encode(record["task"]) != encode(task)
    ):
        raise ValueError("Mismatched result identity")
    env = record["environment"]
    if (
        set(env) != {"device", "python", "torch", "cuda"}
        or env["device"] != plan.device
        or not re.fullmatch(r"\d+\.\d+\.\d+", env["python"])
        or env["python"].rpartition(".")[0] not in WORKER_PYTHONS
    ):
        raise ValueError("Incompatible research environment")
    if plan.device == "CPU":
        if env["torch"] is not None or env["cuda"] is not None:
            raise ValueError("Unexpected CPU dependency")
    elif env["torch"].split("+")[0] != plan.torch_version or not re.fullmatch(
        r"\d+\.\d+", env["cuda"]
    ):
        raise ValueError("Unexpected GPU dependency")
    result = record["result"]
    if task["frozen"] is None:
        if (
            set(result) != {"weights", "train", "validation"}
            or not isinstance(result["weights"], list)
            or len(result["weights"]) != 2
        ):
            raise ValueError("Invalid candidate result")
        for weight in result["weights"]:
            _number(weight)
        windows = [
            ("train", "", plan.train_end),
            ("validation", plan.train_end, plan.validation_end),
        ]
    else:
        if set(result) != {"out_of_sample"}:
            raise ValueError("Invalid holdout result")
        windows = [("out_of_sample", plan.validation_end, plan.holdout_end)]
    for key, previous, end in windows:
        _check_results(result[key])
        if not previous < result[key]["start"] < end or result[key]["end"] != end:
            raise ValueError("Wrong evaluation window")
    return {
        "lag": task["lag"],
        "result": result,
        "environment": env,
        "sha256": digest(data),
    }


@dataclass
class Journal:
    plan: Plan
    folder: Folder
    authorize: Callable[[], None] | None = None
    attempts: int = 0
    records: list[dict] = field(default_factory=list)

    def name(self, item: str) -> str:
        return f"run-{self.plan.key}-{item}.json"

    @property
    def finished(self) -> bool:
        return len(self.records) == len(self.plan.lookbacks) + 1

    def selection(self) -> dict:
        chosen = winner(self.records[: len(self.plan.lookbacks)])
        return {
            "plan": self.plan.key,
            "lag": chosen["lag"],
            "weights": chosen["result"]["weights"],
            "candidate_sha256": chosen["sha256"],
        }

    def task(self, attempt: int) -> dict:
        if self.finished:
            raise ValueError("Unexpected attempt after holdout")
        if len(self.records) == len(self.plan.lookbacks):
            chosen = self.selection()
            if self.folder.require(self.name("frozen")) != encode(chosen):
                raise ValueError("Candidate lock changed")
            lag, frozen = chosen["lag"], chosen["weights"]
        else:
            lag, frozen = self.plan.lookbacks[len(self.records)], None
        return {"plan": self.plan.key, "attempt": attempt, "lag": lag, "frozen": frozen}

    def pending_manual(self) -> bool:
        if not self.attempts or self.finished:
            return False
        prefix = str(self.attempts)
        return (
            self.folder.get(self.name(prefix + "-manual")) is not None
            and self.folder.get(self.name(prefix + "-done")) is None
            and self.folder.get(self.name(prefix + "-abandoned")) is None
        )

    def check_access(self):
        self.plan.require_time()
        if self.authorize is not None:
            self.authorize()

    def _inventory(self) -> dict[int, set[str]]:
        """Detect incomplete restores before trusting a missing reservation as free."""
        local = (
            self.folder.local if isinstance(self.folder, Replicated) else self.folder
        )
        if not isinstance(local, Local):
            raise ValueError("A persistent local controller is required")
        prefix = f"run-{self.plan.key}-"
        attempts: dict[int, set[str]] = {}
        for path in local.root.glob(prefix + "*"):
            item = path.name.removeprefix(prefix).removesuffix(".pending")
            if item in {"frozen.json", "validation.json", "summary.json"}:
                continue
            match = re.fullmatch(
                r"([1-9][0-9]?)-(start|done|result|manual|abandoned)\.(json|ipynb)",
                item,
            )
            if not match or int(match[1]) > self.plan.max_attempts:
                raise ValueError("Invalid journal entry")
            number = int(match[1])
            if match[3] == "ipynb" and match[2] != "manual":
                raise ValueError("Unknown notebook in journal")
            entries = attempts.setdefault(number, set())
            entries.add("notebook" if match[3] == "ipynb" else match[2])
        if set(attempts) != set(range(1, len(attempts) + 1)) or any(
            "start" not in tags for tags in attempts.values()
        ):
            raise ValueError(
                "Incomplete attempt ledger; restore the original controller"
            )
        for number, tags in attempts.items():
            if (
                (tags & {"notebook", "abandoned"} and "manual" not in tags)
                or {"abandoned", "done"} <= tags
                or (
                    "manual" in tags
                    and number < len(attempts)
                    and not tags & {"abandoned", "done"}
                )
            ):
                raise ValueError("Incomplete manual attempt ledger")
        return attempts

    def replay(self, study: Study | None = None, *, validation_only=False):
        self.check_access()
        self.attempts = 0
        self.records.clear()
        inventory = self._inventory()
        reserved_count = len(inventory)
        validation_attempt = None
        for attempt in range(1, self.plan.max_attempts + 1):
            self.check_access()
            if (
                validation_only
                and validation_attempt is not None
                and attempt <= reserved_count
            ):
                raise ValueError("Holdout has already been opened for this plan")
            reserved = self.folder.get(self.name(f"{attempt}-start"))
            if reserved is None:
                if attempt <= reserved_count:
                    raise ValueError("Missing attempt reservation")
                break
            task = self.task(attempt)
            if reserved != encode(task):
                raise ValueError("Attempt history does not match the frozen plan")
            for marker in ("manual", "abandoned"):
                if (
                    marker in inventory.get(attempt, set())
                    and self.folder.require(self.name(f"{attempt}-{marker}"))
                    != reserved
                ):
                    raise ValueError("Inconsistent manual attempt")
            self.attempts = attempt
            receipt = self.folder.get(self.name(f"{attempt}-done"))
            if receipt is not None:
                self.check_access()
                data = self.folder.require(self.name(f"{attempt}-result"))
                if receipt != self.receipt(task, data):
                    raise ValueError("Invalid result receipt")
                row = validated(self.plan, data, task)
                if study is not None:
                    self.check_cpu(study, task, row)
                self.records.append(row)
                if len(self.records) == len(self.plan.lookbacks):
                    validation_attempt = attempt
        self.check_access()
        frozen = self.folder.get(self.name("frozen"))
        if frozen is not None and (
            validation_attempt is None or frozen != encode(self.selection())
        ):
            raise ValueError("Candidate lock changed")
        review = self.folder.get(self.name("validation"))
        if review is not None and (
            frozen is None
            or review
            != encode({**self.validation_summary(), "attempts": validation_attempt})
        ):
            raise ValueError("Invalid validation summary")
        summary = self.folder.get(self.name("summary"))
        if summary is not None:
            if not self.finished or summary != encode(self.summary()):
                raise ValueError("Invalid final summary")
            return True
        return False

    @staticmethod
    def receipt(task: dict, blob: bytes) -> bytes:
        return encode({"task": digest(encode(task)), "result": digest(blob)})

    def validation_summary(self) -> dict:
        return {
            "plan": self.plan.key,
            "attempts": self.attempts,
            "winner": self.selection()["lag"],
            "validation": [
                {
                    "lag": row["lag"],
                    "rank_ic_1": row["result"]["validation"]["rank_ic_1"],
                }
                for row in self.records[: len(self.plan.lookbacks)]
            ],
        }

    def summary(self) -> dict:
        if not self.finished:
            raise ValueError("Incomplete research run")
        return {
            **self.validation_summary(),
            "out_of_sample": self.records[-1]["result"]["out_of_sample"],
            "artifacts": [row["sha256"] for row in self.records],
        }

    def check_cpu(self, study: Study, task: dict, record: dict):
        # A worker-supplied digest detects corruption, not invented scores.
        # This bounded template can afford an independent exact recomputation.
        self.check_access()
        holdout = study.holdout if task["frozen"] is not None else None
        data = panel(self.plan, study.study, holdout)
        self.check_access()
        expected = evaluate_trial(self.plan, *data, task["lag"], task["frozen"])
        self.check_access()
        if encode(expected) != encode(record["result"]):
            raise ValueError("CPU recomputation mismatch")

    def finalize(self):
        self.plan.require_time()
        summary = self.summary()
        self.folder.put(self.name("summary"), encode(summary))
        return summary

    def reserve(self) -> tuple[dict, float]:
        if self.attempts >= self.plan.max_attempts:
            raise RuntimeError("Attempt budget exhausted")
        self.check_access()
        self.plan.require_time(self.plan.attempt_seconds)
        if len(self._inventory()) != self.attempts:
            raise ValueError("Attempt inventory changed")
        deadline = time.monotonic() + self.plan.attempt_seconds
        self.folder.deadline = deadline
        if len(self.records) == len(self.plan.lookbacks):
            self.folder.put(self.name("frozen"), encode(self.selection()))
        attempt = self.attempts + 1
        task = self.task(attempt)
        self.folder.put(self.name(f"{attempt}-start"), encode(task))
        self.attempts = attempt
        return task, deadline

    def commit(
        self, study: Study, task: dict, data: bytes, deadline: float, environment=None
    ):
        attempt = task["attempt"]
        record = validated(self.plan, data, task)
        if environment is not None and environment != record["environment"]:
            raise ValueError("Probed worker changed during trial")
        self.check_cpu(study, task, record)
        self.plan.require_time()
        if time.monotonic() >= deadline:
            raise TimeoutError("Attempt expired during verification")
        self.folder.put(self.name(f"{attempt}-result"), data)
        self.plan.require_time()
        if time.monotonic() >= deadline:
            raise TimeoutError("Attempt expired before receipt")
        self.folder.put(self.name(f"{attempt}-done"), self.receipt(task, data))
        self.records.append(record)

    def run(self, machine: Machine, *, validation_only=False) -> dict:
        if self.replay(machine.study, validation_only=validation_only):
            self.check_access()
            return self.summary()
        if self.pending_manual():
            raise RuntimeError("Outstanding notebook; accept or explicitly abandon it")
        try:
            while not self.finished:
                if validation_only and len(self.records) == len(self.plan.lookbacks):
                    break
                self.check_access()
                task, deadline = self.reserve()
                # Reserve at least a fifth of this attempt for validation and persistence.
                machine.deadline = deadline - self.plan.attempt_seconds // 5
                data = machine.submit(task)
                self.check_access()
                self.commit(machine.study, task, data, deadline, machine.environment)
        finally:
            self.folder.deadline = float("inf")
            machine.close()
        self.check_access()
        if validation_only:
            self.folder.put(self.name("frozen"), encode(self.selection()))
            summary = self.validation_summary()
            self.folder.put(self.name("validation"), encode(summary))
            return summary
        return self.finalize()
