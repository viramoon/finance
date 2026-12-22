"""Independent worker-side verification of the Finance study inbox protocol."""

from dataclasses import asdict, dataclass, field, replace
import re

from .research_plan import (
    TEMPLATE,
    Plan,
    check_digest,
    check_int,
    decode,
    digest,
    encode,
    exact,
    verify,
)


@dataclass(frozen=True)
class Request:
    schema: str
    research_id: str
    version: int
    template: str
    snapshot: str
    seed: int
    train: int
    validation: int
    lookbacks: tuple[int, ...]
    cost_bps: str
    method: str
    trials: int
    batch_size: int
    retries: int
    priority: int
    compute: str
    cpu_fallback: bool
    budget: str
    expires_at: int

    def __post_init__(self):
        if (
            self.schema != "research.v2"
            or self.template != TEMPLATE
            or not re.fullmatch(r"[a-z][a-z0-9-]{0,47}", self.research_id)
            or self.method not in ("grid", "random", "sobol", "bayes")
            or self.compute not in ("cpu", "gpu_only", "prefer_gpu", "data_local")
            or type(self.cpu_fallback) is not bool
            or (self.cpu_fallback and self.compute != "prefer_gpu")
            or self.budget not in ("bounded", "exclusive")
            or exact(self.cost_bps) > 1000
        ):
            raise ValueError("Invalid study declaration")
        check_int(self.version, low=1, high=1_000_000)
        check_int(self.seed, low=0, high=2**31 - 1)
        check_int(self.train, low=5, high=12000)
        check_int(self.validation, low=3, high=12000)
        if self.snapshot != "synthetic":
            check_digest(self.snapshot)
        elif self.train + self.validation > 117:
            raise ValueError("Not enough synthetic holdout sessions")
        check_int(len(self.lookbacks), low=1, high=12)
        for lag in self.lookbacks:
            check_int(lag, low=2, high=min(252, self.train - 3))
        if tuple(sorted(set(self.lookbacks))) != self.lookbacks:
            raise ValueError("Candidate lags must be strictly increasing")
        check_int(self.trials, low=1, high=len(self.lookbacks))
        check_int(self.batch_size, low=1, high=self.trials)
        check_int(self.retries, low=0, high=4)
        check_int(self.priority, low=0, high=9)
        check_int(self.expires_at, low=1, high=2**40)

    @classmethod
    def load(cls, data: bytes, key: str) -> "Request":
        if len(data) > 16384:
            raise ValueError("Oversized request")
        record = decode(verify(data, key))
        if not isinstance(record, dict) or not isinstance(
            record.get("lookbacks"), list
        ):
            raise ValueError("Expected named study fields")
        record["lookbacks"] = tuple(record["lookbacks"])
        return cls(**record)

    @property
    def key(self) -> str:
        return digest(encode(asdict(self)))

    @property
    def limit(self) -> int:
        return self.trials + 1 + self.retries

    def bind(self, plan: Plan):
        """An existing input can be reused, never its old budget or authority."""
        if (
            (self.snapshot == "synthetic") != (plan.source == "synthetic")
            or (self.snapshot != "synthetic" and self.snapshot != plan.key)
            or self.lookbacks != plan.lookbacks
            or self.seed != plan.seed
            or self.cost_bps != plan.cost_bps
            or self.expires_at > plan.expires_at
            or plan.device != "CPU"
        ):
            raise ValueError("Snapshot does not match the study")


@dataclass(frozen=True)
class Control:
    revision: int
    action: str
    value: int
    created: int
    observed: tuple[str, ...] = field(default=(), compare=False)

    def __post_init__(self):
        if (
            len(self.observed) > 512
            or tuple(sorted(set(self.observed))) != self.observed
        ):
            raise ValueError("Invalid control witnesses")
        for key in self.observed:
            check_digest(key)
        check_int(self.revision, low=1, high=128)
        check_int(self.created, low=1, high=2**40)
        check_int(self.value, low=0, high=17)
        if self.action not in ("pause", "resume", "priority", "lower_budget", "cancel"):
            raise ValueError("Unknown control")


@dataclass(frozen=True)
class Directive:
    revision: int
    state: str
    priority: int
    limit: int
    changes: tuple[Control, ...]

    @classmethod
    def replay(cls, r: Request, commands: list[Control]) -> "Directive":
        result = cls(0, "active", r.priority, r.limit, ())
        for c in sorted(commands, key=lambda c: c.revision):
            if (
                c.revision != result.revision + 1
                or result.state == "cancelled"
                or (c.revision == 128 and c.action != "cancel")
                or (result.changes and c.created < result.changes[-1].created)
            ):
                raise ValueError("Control gap, conflict or rollback")
            match c.action, c.value:
                case "cancel", 0:
                    result = replace(result, state="cancelled")
                case "pause", 0 if result.state == "active":
                    result = replace(result, state="paused")
                case "resume", 0 if result.state == "paused":
                    result = replace(result, state="active")
                case "priority", value if value <= 9:
                    result = replace(result, priority=value)
                case "lower_budget", value if value < result.limit:
                    result = replace(result, limit=value)
                case _:
                    raise ValueError("Control would exceed authority")
            result = replace(result, revision=c.revision, changes=(*result.changes, c))
        return result


def computation(plan: Plan, lag: int, *, frozen: list[str] | None = None) -> str:
    """No expiry, approval or host ID in a computation key. Recheck on each read."""
    return digest(
        encode(
            {
                "template": plan.template,
                "code": plan.runner,
                "basis": plan.price_basis,
                "study": plan.study,
                "holdout": plan.holdout if frozen is not None else None,
                "train": plan.train_end,
                "validation": plan.validation_end,
                "role": "point-in-time-members",
                "precision": "decimal34-ppm-int64-v1",
                "cost": plan.cost_bps,
                "warmup": max(plan.lookbacks),
                "lag": lag,
                "frozen": frozen,
            }
        )
    )


def example(expires_at: int) -> Request:
    """Small generated, synthetic-only test. No private defaults."""
    return Request(
        "research.v2",
        "simulation",
        1,
        TEMPLATE,
        "synthetic",
        42,
        60,
        30,
        (2, 5, 10),
        "5",
        "grid",
        3,
        2,
        2,
        1,
        "cpu",
        False,
        "bounded",
        expires_at,
    )
