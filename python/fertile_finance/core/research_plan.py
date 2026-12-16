"""Closed, canonical contracts for one finite cross-sectional study."""

from dataclasses import asdict, dataclass
from datetime import date
from decimal import Decimal
from hashlib import sha256
import json
import re
import time


TEMPLATE = "daily-ridge-v1"
# Only the standalone zipapp supports hosted interpreters outside pyproject.toml.
WORKER_PYTHONS = ("3.12", "3.13")
DEVICES = ("CPU", "T4", "L4", "A100", "H100")
MAX_PART = 16 * 1024 * 1024
MAX_RECORD = 64 * 1024
MAX_MARKS = 60_000


def encode(value) -> bytes:
    return json.dumps(
        value, allow_nan=False, sort_keys=True, separators=(",", ":")
    ).encode("ascii")


def digest(data: bytes) -> str:
    return sha256(data).hexdigest()


def check_digest(value: str) -> str:
    if not isinstance(value, str) or not re.fullmatch("[0-9a-f]{64}", value):
        raise ValueError("Expected a lowercase SHA-256 digest")
    return value


def verify(data: bytes, expected: str) -> bytes:
    if digest(data) != check_digest(expected):
        raise ValueError("Research artifact digest mismatch")
    return data


def decode(data: bytes):
    def reject(_):
        raise ValueError("Floating point and nonfinite JSON numbers are forbidden")

    result = json.loads(data, parse_float=reject, parse_constant=reject)
    # Reject duplicate keys, alternate encodings and appended content.
    if encode(result) != data:
        raise ValueError("Expected canonical research JSON")
    return result


def check_int(value: int, *, low: int, high: int) -> None:
    if type(value) is not int or not low <= value <= high:
        raise ValueError(f"Expected an integer in [{low}, {high}]")


def exact(value: str) -> Decimal:
    if not isinstance(value, str) or not re.fullmatch(
        r"(0|[1-9][0-9]{0,17})(\.[0-9]{1,16})?", value
    ):
        raise ValueError("Expected an exact, unsigned decimal string")
    return Decimal(value)


@dataclass(frozen=True)
class Plan:
    template: str
    runner: str
    source: str
    source_sha256: str
    price_basis: str
    study: str
    holdout: str
    seed: int
    train_end: str
    validation_end: str
    holdout_end: str
    lookbacks: tuple[int, ...]
    cost_bps: str
    device: str
    torch_version: str | None
    max_attempts: int
    attempt_seconds: int
    expires_at: int

    def __post_init__(self):
        if self.template != TEMPLATE or self.source not in ("synthetic", "parquet"):
            raise ValueError("Unknown template or input source")
        if self.price_basis not in (
            "synthetic",
            "unadjusted",
            "point_in_time_adjusted",
        ):
            raise ValueError("Unknown price basis")
        if (self.price_basis == "synthetic") != (self.source == "synthetic"):
            raise ValueError("Source does not match the price basis")
        for key in (self.runner, self.source_sha256, self.study, self.holdout):
            check_digest(key)
        if self.study == self.holdout:
            raise ValueError("Separate development and holdout inputs are required")
        check_int(self.seed, low=0, high=2**31 - 1)
        bounds = (self.train_end, self.validation_end, self.holdout_end)
        if any(date.fromisoformat(d).isoformat() != d for d in bounds) or not (
            self.train_end < self.validation_end < self.holdout_end
        ):
            raise ValueError("Expected ordered, disjoint windows")
        check_int(len(self.lookbacks), low=1, high=12)
        for value in self.lookbacks:
            check_int(value, low=2, high=252)
        if tuple(sorted(set(self.lookbacks))) != self.lookbacks:
            raise ValueError("Lookbacks must be unique and increasing")
        if exact(self.cost_bps) > 1000:
            raise ValueError("Cost exceeds template limit")
        if self.device not in DEVICES:
            raise ValueError("Unsupported device")
        if self.device == "CPU":
            if self.torch_version is not None:
                raise ValueError("CPU jobs use the Python standard library")
        elif not isinstance(self.torch_version, str) or not re.fullmatch(
            r"2\.[0-9]{1,2}\.[0-9]{1,2}", self.torch_version
        ):
            raise ValueError("Pin a trusted PyTorch release for GPU research")
        check_int(
            self.max_attempts, low=len(self.lookbacks) + 1, high=len(self.lookbacks) + 5
        )
        check_int(self.attempt_seconds, low=30, high=1800)
        check_int(self.expires_at, low=1, high=2**40)

    def require_time(self, seconds: int = 0) -> None:
        if time.time() + seconds >= self.expires_at:
            raise ValueError("Plan expired or insufficient time remains")

    @property
    def key(self) -> str:
        return digest(encode(asdict(self)))

    @classmethod
    def load(cls, data: bytes, expected: str) -> "Plan":
        if len(data) > MAX_RECORD:
            raise ValueError("Oversized plan")
        raw = decode(verify(data, expected))
        if not isinstance(raw, dict) or not isinstance(raw.get("lookbacks"), list):
            raise ValueError("Invalid research plan")
        raw["lookbacks"] = tuple(raw["lookbacks"])
        return cls(**raw)
