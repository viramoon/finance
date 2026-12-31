"""One closed, capability-free market manifest shared with research drafts."""

from dataclasses import dataclass
from datetime import date
from functools import cached_property
from time import time

from ...core.epoch import unix_nanos
from ...core.research_plan import check_digest, decode, digest, encode
from ...data_layer.market_requirements import requirements

PREFIX = "market"
DAYS = 86400
MAX_TTL = 7 * DAYS
MAX_PLAN = 256 * 1024
MAX_RECEIPT = 1024 * 1024


def checked(condition, reason="invalid market request"):
    if not condition:
        raise ValueError(reason)


@dataclass(frozen=True)
class MarketRequest:
    start_date: str
    end_date: str
    requirements: list[dict]
    created_at: int
    expires_at: int | None = None
    priority: int | None = None
    as_of_ns: str | None = None
    request_id: str | None = None

    def __post_init__(self):
        checked(
            type(self.created_at) is int
            and 0 < self.created_at <= int(time()) + 60
            and (
                self.expires_at is None
                or type(self.expires_at) is int
                and 0 < self.expires_at - self.created_at <= MAX_TTL
            )
            and (
                self.priority is None
                or type(self.priority) is int
                and 0 <= self.priority <= 9
            )
            and isinstance(self.start_date, str)
            and isinstance(self.end_date, str)
            and "2007-01-01" <= self.start_date <= self.end_date <= "2100-12-31"
            and all(
                str(date.fromisoformat(v)) == v
                for v in (self.start_date, self.end_date)
            )
        )
        if self.request_id is not None:
            check_digest(self.request_id)
        if self.as_of_ns is not None:
            checked(
                isinstance(self.as_of_ns, str)
                and self.as_of_ns != "0"
                and str(unix_nanos(int(self.as_of_ns))) == self.as_of_ns
            )
        checked(len(self.encode()) <= MAX_PLAN and self.parts)

    @cached_property
    def parts(self):
        return requirements(
            self.requirements,
            start_date=self.start_date,
            end_date=self.end_date,
            strict=True,
        )

    @cached_property
    def groups(self):
        groups = {}
        for part in self.parts:
            groups.setdefault(part.group, []).append(part)
        return tuple(groups[k] for k in sorted(groups))

    def encode(self):
        return encode(
            dict(
                schema="market-request.v2",
                **{
                    k: getattr(self, k)
                    for k in self.__dataclass_fields__
                    if getattr(self, k) is not None
                },
            )
        )

    @classmethod
    def parse(cls, raw: bytes):
        checked(len(raw) <= MAX_PLAN)
        record = decode(raw)
        checked(
            isinstance(record, dict)
            and record.pop("schema", None) == "market-request.v2"
            and set(record) <= cls.__dataclass_fields__.keys()
            and {"start_date", "end_date", "requirements", "created_at"} <= set(record)
        )
        result = cls(**record)
        checked(result.encode() == raw, "noncanonical market request")
        return result

    def applied(self, default_priority=1, default_ttl_days=1):
        """Apply the receiver's settings without changing the immutable wire key."""
        checked(
            type(default_priority) is int
            and 0 <= default_priority <= 9
            and type(default_ttl_days) is int
            and 1 <= default_ttl_days <= 7
        )
        return (
            self.priority if self.priority is not None else default_priority,
            self.expires_at or self.created_at + default_ttl_days * DAYS,
        )

    @property
    def key(self):
        return digest(self.encode())

    @property
    def path(self):
        return f"{PREFIX}/requests/{self.key}.json"

    @property
    def receipt(self):
        return f"{PREFIX}/receipts/{self.key}.json"

    @property
    def progress(self):
        return f"{PREFIX}/progress/{self.key}.json"

    @property
    def cancellation(self):
        return f"{PREFIX}/cancellations/{self.key}.json"

    def cancel_bytes(self):
        return encode(dict(schema="market-cancel.v2", request=self.key))


def route_digest(parts):
    return digest(encode([parts[0].group, [str(part.day) for part in parts]]))
