"""Event-study extension. The byte-pinned daily protocol remains independently readable."""

from dataclasses import asdict, dataclass, fields, replace
from datetime import UTC, date, datetime
from functools import lru_cache
import re

from .research_plan import (
    TEMPLATE,
    Plan,
    check_digest,
    decode,
    digest,
    encode,
    verify,
)
from .study_request import Request, computation, example

CATEGORIES = {
    "prediction-audit-v1": ("prediction",),
    "drawdown-audit-v1": ("drawdown",),
    "expiry-pricing-v1": ("expiry",),
    "intraday-direction-v1": ("intraday",),
    "event-surprise-v1": ("macro", "earnings"),
    "decision-window-v1": ("macro",),
    "news-window-v1": ("news",),
}
DAY_NS = 86_400_000_000_000
HALF_HOUR_NS = 1_800_000_000_000
BASELINE = "matched-direction-v1"
HISTORICAL_BASELINES = {
    "prediction": "equal-width-v1",
    "drawdown": "matched-probability-v1",
}
DAY_LIMIT = 12_000
MAX_SLICES = 192
SLICE_BYTES = 1 << 20


def timestamp(text: str) -> int:
    if (
        not isinstance(text, str)
        or not re.fullmatch(r"0|[1-9][0-9]{0,18}", text)
        or int(text) > 2**63 - 1
    ):
        raise ValueError("Expected a nonnegative UTC nanosecond string")
    return int(text)


@lru_cache(maxsize=256)
def utc_day(ns: int) -> str:
    return datetime.fromtimestamp(ns // 1_000_000_000, UTC).date().isoformat()


@dataclass(frozen=True)
class Scope:
    card_digest: str
    as_of_ns: str
    visibility: str
    category: str
    source_id: str
    instrument: str
    verification: str
    window_ns: str
    latency_ns: str
    timezone: str
    baseline: str

    def validate(self, template: str, expires_at: int) -> None:
        check_digest(self.card_digest)
        width, delay = timestamp(self.window_ns), timestamp(self.latency_ns)
        if (
            not 0 < timestamp(self.as_of_ns) <= expires_at * 1_000_000_000
            or self.visibility not in ("public", "recorded")
            or self.category not in CATEGORIES.get(template, ())
            or not re.fullmatch(r"[a-z0-9][a-z0-9_.-]{0,63}", self.source_id)
            or not re.fullmatch(r"[A-Z][A-Z0-9.-]{0,23}", self.instrument)
            or self.verification not in ("verified", "historical")
            or self.category in ("macro", "earnings", "news")
            and self.verification != "verified"
            or self.timezone != "UTC"
            or not isinstance(self.baseline, str)
            or self.baseline not in (BASELINE, HISTORICAL_BASELINES.get(self.category))
            or not 0 < width <= 366 * DAY_NS
            or delay > DAY_NS
            or (self.category == "intraday" and width != HALF_HOUR_NS)
        ):
            raise ValueError("Unsupported evidence scope")


@dataclass(frozen=True)
class EvidenceRequest(Request, Scope):
    def __post_init__(self):
        if self.schema != "research.v3" or self.compute not in ("cpu", "data_local"):
            raise ValueError("Expected a CPU evidence study")
        # Reuse every v2 count, cost and budget rule, without adding optional keys
        # to an existing daily request. The audit implementation never runs ridge.
        base = {k.name: getattr(self, k.name) for k in fields(Request)}
        Request(**(base | {"schema": "research.v2", "template": TEMPLATE}))
        self.validate(self.template, self.expires_at)
        if self.snapshot == "synthetic" and (
            timestamp(self.window_ns) + max(timestamp(self.latency_ns), 1)
            > 14_400_000_000_000
            or timestamp(self.as_of_ns) < 1_704_067_200_000_000_000
        ):
            raise ValueError("Outside the synthetic tape")

    @property
    def scope(self) -> Scope:
        return Scope(**{k.name: getattr(self, k.name) for k in fields(Scope)})

    @property
    def design(self) -> str:
        return digest(
            encode(
                {
                    "scope": asdict(self.scope),
                    "template": self.template,
                    "method": self.method,
                    "seed": self.seed,
                    "lags": self.lookbacks,
                    "cost_bps": self.cost_bps,
                    "train": self.train,
                    "validation": self.validation,
                    "trials": self.trials,
                    "batch": self.batch_size,
                }
            )
        )

    def bind(self, plan: Plan):
        super().bind(plan)
        if (
            not isinstance(plan, EvidencePlan)
            or plan.template != self.template
            or self.scope != plan.scope
            or self.design != plan.design
            or plan.max_attempts < self.limit
        ):
            raise ValueError("Inconsistent evidence binding")


@dataclass(frozen=True)
class EvidencePlan(Plan):
    scope: Scope
    design: str
    license_digest: str
    checkpoint: str | None
    validation_start: str
    holdout_start: str

    def __post_init__(self):
        if self.source not in ("synthetic", "projection") or self.device != "CPU":
            raise ValueError("Unsupported evidence input")
        self.scope.validate(self.template, self.expires_at)
        check_digest(self.design)
        check_digest(self.license_digest)
        if self.scope.category in ("macro", "earnings", "news"):
            if self.checkpoint is None:
                raise ValueError("Pin an archive checkpoint")
            check_digest(self.checkpoint)
        elif self.checkpoint is not None:
            raise ValueError("Spurious archive checkpoint")
        base = {k.name: getattr(self, k.name) for k in fields(Plan)}
        Plan(
            **(
                base
                | {
                    "template": TEMPLATE,
                    "source": "synthetic" if self.source == "synthetic" else "parquet",
                }
            )
        )
        if (
            self.source != "synthetic"
            and self.price_basis != "unadjusted"
            or any(
                date.fromisoformat(day).isoformat() != day
                for day in (self.validation_start, self.holdout_start)
            )
            or not (
                self.train_end
                < self.validation_start
                <= self.validation_end
                < self.holdout_start
                <= self.holdout_end
            )
            or date.fromisoformat(self.holdout_end)
            > date.fromisoformat(utc_day(timestamp(self.scope.as_of_ns)))
        ):
            raise ValueError("Input extends beyond evidence cutoff")

    @classmethod
    def load(cls, data: bytes, expected: str) -> "EvidencePlan":
        if len(data) > 65536:
            raise ValueError("Oversized evidence plan")
        raw = decode(verify(data, expected))
        if not isinstance(raw, dict) or not isinstance(raw.get("lookbacks"), list):
            raise ValueError("Invalid projection plan")
        raw["lookbacks"] = tuple(raw["lookbacks"])
        raw["scope"] = Scope(**raw["scope"])
        return cls(**raw)


def load_request(data: bytes, key: str) -> Request:
    if len(data) > 16384:
        raise ValueError("Oversized request")
    raw = decode(verify(data, key))
    if isinstance(raw, dict) and raw.get("schema") == "research.v3":
        return EvidenceRequest.load(data, key)
    return Request.load(data, key)


def experiment(plan: Plan, lag: int, *, frozen: list[str] | None = None) -> str:
    old = computation(plan, lag, frozen=frozen)
    if not isinstance(plan, EvidencePlan):
        return old
    return digest(
        encode(["events-v1", old, plan.design, plan.source_sha256, plan.seed])
    )


def sample_request(template: str, expires_at: int) -> EvidenceRequest:
    """A labelled simulation never grants access to private partitions."""
    base = replace(example(expires_at), train=12, validation=10, lookbacks=(2, 3, 5))
    return EvidenceRequest(
        **(
            asdict(base)
            | {
                "schema": "research.v3",
                "template": template,
                "card_digest": digest(encode(["example", template])),
                "category": CATEGORIES[template][0],
                "source_id": "example",
                "visibility": "public",
                "instrument": "SYN",
                "verification": "verified",
                "baseline": HISTORICAL_BASELINES.get(CATEGORIES[template][0], BASELINE),
                "timezone": "UTC",
                "as_of_ns": "1704067200000000000",
                "window_ns": str(HALF_HOUR_NS),
                "latency_ns": "1",
            }
        )
    )
