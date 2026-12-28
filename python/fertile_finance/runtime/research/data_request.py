"""Capability-free requests for one instrument, bar frequency and session range.

The Drive inbox is separate from the computation queue.  The controller chooses
the sources, approved cutoff, grants, cost limits and publication destination.
"""

from dataclasses import dataclass
from datetime import date
from hashlib import sha256
from time import time

from ...data_layer.market_requirements import requirements
from ...core.research_plan import decode, encode

PREFIX = "data-only"
DAYS = 86400
MAX_TTL = 7 * DAYS
MAX_PLAN = 4096
MAX_RECEIPT = 16384


def checked(condition, reason="invalid data_only plan"):
    if not condition:
        raise ValueError(reason)


@dataclass(frozen=True)
class DataPlan:
    instrument_id: str
    start_date: str
    end_date: str
    frequency: str
    created_at: int
    expires_at: int
    priority: int = 1

    @property
    def requirement(self):
        return {
            "instrument_id": self.instrument_id,
            "start_date": self.start_date,
            "end_date": self.end_date,
            "frequency": self.frequency,
        }

    def __post_init__(self):
        checked(
            all(
                type(x) is int
                for x in (self.created_at, self.expires_at, self.priority)
            )
            and 0 < self.created_at <= int(time()) + 60
            and 0 < self.expires_at - self.created_at <= MAX_TTL
            and 0 <= self.priority <= 9
            and self.frequency in ("1m", "1d")
            and all(isinstance(v, str) for v in self.requirement.values())
        )
        span = (
            date.fromisoformat(self.end_date) - date.fromisoformat(self.start_date)
        ).days
        checked(0 <= span <= (1080 if self.frequency == "1m" else 7305))
        parts = requirements([self.requirement])
        checked(
            parts[0].asset.kind != "option",
            "specify an instrument with a single price series",
        )

    def encode(self):
        return encode(dict(schema="market-request.v1", kind="data_only", **vars(self)))

    @classmethod
    def parse(cls, raw: bytes):
        checked(len(raw) <= MAX_PLAN)
        record = decode(raw)
        checked(
            isinstance(record, dict)
            and set(record)
            == {
                "schema",
                "kind",
                "instrument_id",
                "start_date",
                "end_date",
                "frequency",
                "created_at",
                "expires_at",
                "priority",
            }
        )
        record.pop("kind")
        record.pop("schema")
        result = cls(**record)
        checked(result.encode() == raw, "noncanonical data_only request")
        return result

    @property
    def key(self):
        return sha256(self.encode()).hexdigest()

    @property
    def path(self):
        return f"{PREFIX}/requests/{self.key}.json"

    @property
    def receipt(self):
        return f"{PREFIX}/receipts/{self.key}.json"

    @property
    def progress(self):
        return f"{PREFIX}/progress/{self.key}.json"
