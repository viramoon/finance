"""Immutable identities and point-in-time terms. No account or gateway side effects."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Context, Decimal, InvalidOperation, ROUND_HALF_EVEN, localcontext
from fractions import Fraction
from functools import cached_property
from hashlib import sha256
import json
import re
from typing import Any
from zoneinfo import ZoneInfo

from .market_policy import FUTURES, INDEXES
from .option_contract import OptionContract

D = Decimal
MONEY = Context(prec=128, rounding=ROUND_HALF_EVEN)
MAX_NS = 2**63 - 1
SECOND = 1_000_000_000


class Unverified(ValueError):
    """Stable rejection code suitable for a holder-only diagnostic."""


def require(condition: object, reason: str):
    if not condition:
        raise Unverified(reason)


def amount(value: object, *, positive=False) -> Decimal:
    if type(value) not in (int, Decimal, str):
        raise Unverified("inexact_value")
    try:
        n = D(str(value))
    except InvalidOperation as exc:
        raise Unverified("invalid_value") from exc
    exponent = n.as_tuple().exponent
    require(
        n.is_finite()
        and isinstance(exponent, int)
        and -24 <= exponent <= 30
        and len(n.as_tuple().digits) <= 36
        and n.copy_abs() <= D("1e30")
        and (not positive or n > 0),
        "invalid_value",
    )
    return n


def time_ns(value: int) -> int:
    require(type(value) is int and 0 < value <= MAX_NS, "invalid_clock")
    return value


def at_zone(ns: int, zone: str) -> datetime:
    return (
        datetime(1970, 1, 1, tzinfo=UTC) + timedelta(microseconds=time_ns(ns) // 1000)
    ).astimezone(ZoneInfo(zone))


def canonical(value: object) -> bytes:
    def encode(item):
        if isinstance(item, Decimal):
            return format(item, "f")
        if isinstance(item, date):
            return item.isoformat()
        raise TypeError("unrecognized contract field")

    return json.dumps(
        value,
        sort_keys=True,
        ensure_ascii=True,
        allow_nan=False,
        separators=(",", ":"),
        default=encode,
    ).encode()


def fingerprint(value: object) -> str:
    return sha256(canonical(value)).hexdigest()


@dataclass(frozen=True)
class Tick:
    """Price floor (inclusive), increment and first applicable exchange instant."""

    floor: Decimal | None
    step: Decimal
    since: int = 1

    def __post_init__(self):
        time_ns(self.since)
        if self.floor is not None:
            object.__setattr__(self, "floor", amount(self.floor))
        object.__setattr__(self, "step", amount(self.step, positive=True))


@dataclass(frozen=True, kw_only=True)
class ContractSpec:
    asset: str
    underlying_id: str
    root: str
    contract_id: str
    name: str
    source: str
    source_id: str
    original: str
    venue: str
    currency: str
    calendar: str
    zone: str
    valid_from: int
    valid_until: int
    known_ns: int
    received_ns: int
    revision_ns: int
    evidence: str
    settlement: str
    unit: str
    scale: Decimal
    step: int
    ticks: tuple[Tick, ...]
    multiplier: Decimal | None = None
    aliases: tuple[str, ...] = ()
    trading_class: str = ""
    month: str = ""
    expiration: str = ""
    last_trade_ns: int | None = None
    notice_ns: int | None = None
    delivery_ns: int | None = None
    broker_close_ns: int | None = None
    buffer_ns: int = 0
    roll_ns: int | None = None
    final_settlement_ns: int | None = None
    exercise: str = ""
    deliverable_shares: Decimal | None = None
    deliverable_cash: Decimal | None = None
    exercise_multiplier: Decimal | None = None
    series: str = ""
    reference_start: str = ""
    listing_since: str = ""
    missing: tuple[str, ...] = ()

    def __post_init__(self):
        require(
            self.asset in {"stock", "etf", "future", "option", "index", "fop"},
            "unknown_asset",
        )
        # A frozen dataclass alone does not protect a revision from changes to
        # caller-owned lists. Snapshot them before validating their contents.
        for key in ("aliases", "missing"):
            values = getattr(self, key)
            require(isinstance(values, (tuple, list)), "invalid_spec_sequence")
            object.__setattr__(self, key, tuple(values))
        for value in (
            self.trading_class,
            self.month,
            self.expiration,
            self.exercise,
            self.series,
            self.reference_start,
            self.listing_since,
        ):
            require(isinstance(value, str), "invalid_spec_text")
        for item in (
            self.underlying_id,
            self.root,
            self.contract_id,
            self.name,
            self.source,
            self.source_id,
            self.original,
            self.venue,
            self.calendar,
            self.evidence,
            self.unit,
            self.settlement,
            *self.aliases,
            *self.missing,
        ):
            require(
                isinstance(item, str) and 0 < len(item) <= 256 and item.isprintable(),
                "missing_identity",
            )
        require(re.fullmatch("[A-Z]{3}", self.currency), "invalid_currency")
        require(
            time_ns(self.valid_from) < time_ns(self.valid_until), "invalid_interval"
        )
        time_ns(self.known_ns)
        time_ns(self.received_ns)
        time_ns(self.revision_ns)
        ZoneInfo(self.zone)
        require(
            type(self.step) is int
            and 0 < self.step <= 1_000_000
            and type(self.buffer_ns) is int
            and self.buffer_ns >= 0,
            "invalid_step",
        )
        object.__setattr__(self, "scale", amount(self.scale, positive=True))
        if self.multiplier is not None:
            object.__setattr__(
                self, "multiplier", amount(self.multiplier, positive=True)
            )
        if self.exercise_multiplier is not None:
            object.__setattr__(
                self,
                "exercise_multiplier",
                amount(self.exercise_multiplier, positive=True),
            )
        for key in ("deliverable_shares", "deliverable_cash"):
            if getattr(self, key) is not None:
                object.__setattr__(self, key, amount(getattr(self, key)))
        require(
            isinstance(self.ticks, tuple)
            and all(isinstance(t, Tick) for t in self.ticks),
            "invalid_ticks",
        )
        require(
            len(set((t.since, t.floor) for t in self.ticks)) == len(self.ticks),
            "conflicting_ticks",
        )
        for instant in (
            self.last_trade_ns,
            self.notice_ns,
            self.delivery_ns,
            self.broker_close_ns,
            self.roll_ns,
            self.final_settlement_ns,
        ):
            if instant is not None:
                time_ns(instant)
        if self.listing_since:
            date.fromisoformat(self.listing_since)
        if self.asset in ("future", "option", "fop"):
            require(
                self.last_trade_ns is not None and self.trading_class,
                "missing_expiration",
            )
            date.fromisoformat(self.expiration)
        if self.asset == "future":
            require(
                self.source == "ibkr"
                and self.source_id.isascii()
                and self.source_id.isdigit()
                and 0 < int(self.source_id) < 2**31
                and str(int(self.source_id)) == self.source_id,
                "invalid_conid",
            )
            require(self.last_trade_ns is not None, "missing_last_trade")
            last = at_zone(int(self.last_trade_ns or 0), self.zone).date()
            require(
                self.name == f"{self.root}-{last:%Y%m%d}"
                and re.fullmatch("[0-9]{6}", self.month),
                "invalid_dated_name",
            )
            date.fromisoformat(self.month + "01")
            policy = FUTURES.get(self.root)
            require(
                policy
                and self.venue == policy["venue"]
                and self.currency == "USD"
                and self.trading_class == policy["class"]
                and self.series == "standard",
                "unverified_family",
            )
            if self.multiplier is not None:
                require(
                    self.multiplier == D(policy["point"]),
                    "instrument_multiplier_mismatch",
                )
            require(
                all(t.step in tuple(map(D, policy["ticks"])) for t in self.ticks),
                "tick_conflict",
            )
            if policy["model"] == "rate3m":
                require(
                    date.fromisoformat(self.reference_start).month in (3, 6, 9, 12),
                    "wrong_reference_period",
                )
        if self.asset == "index":
            require(
                self.source == "ibkr"
                and self.name == self.root
                and INDEXES.get(self.root) == self.venue,
                "unknown_index",
            )
        if self.asset == "option":
            parsed = OptionContract.from_native(self.name)
            require(
                self.source == "thetadata"
                and parsed.root == self.trading_class
                and str(parsed.expiry) == self.expiration,
                "wrong_listing",
            )
        if self.asset in ("stock", "etf"):
            require(
                self.source == "databento" and self.multiplier == 1, "unverified_equity"
            )

    @classmethod
    def decode(cls, raw: bytes | str) -> ContractSpec:
        data = json.loads(raw)
        data["ticks"] = tuple(Tick(**v) for v in data["ticks"])
        return cls(**data)

    @cached_property
    def version(self) -> str:
        """Reuse one digest per immutable revision without adding a wire field."""
        return fingerprint(asdict(self))

    @property
    def available_ns(self) -> int:
        return max(self.known_ns, self.received_ns, self.revision_ns)

    @property
    def market_end(self) -> int:
        return min(self.valid_until, self.last_trade_ns or MAX_NS)

    @property
    def open_end(self) -> int:
        return (
            min(
                self.market_end,
                self.notice_ns or MAX_NS,
                self.delivery_ns or MAX_NS,
                self.broker_close_ns or MAX_NS,
            )
            - self.buffer_ns
        )

    def visible(self, at: int, *, known_at: int | None = None) -> bool:
        return self.valid_from <= time_ns(
            at
        ) < self.valid_until and self.available_ns <= (
            at if known_at is None else time_ns(known_at)
        )

    def point(self) -> Decimal:
        if self.multiplier is None:
            raise Unverified("unknown_multiplier")
        require(not self.missing, "incomplete_spec")
        return self.multiplier

    def option_point(self, name: str, at: int, *, known_at: int | None = None) -> int:
        require(
            self.asset == "option"
            and self.source == "thetadata"
            and self.name == name
            and self.visible(at, known_at=known_at),
            "wrong_listing",
        )
        require(at < self.market_end, "expired_contract")
        n = self.point()
        require(
            n == int(n)
            and 0 < n <= 1_000_000
            and self.scale == 1
            and self.unit == "premium"
            and self.currency == "USD",
            "unknown_multiplier",
        )
        require(
            self.exercise in ("american", "european")
            and self.settlement in ("cash", "physical")
            and self.deliverable_cash is not None
            and self.deliverable_shares is not None
            and self.exercise_multiplier is not None
            and self.series
            and self.ticks,
            "incomplete_spec",
        )
        return int(n)

    def tick(self, price: Decimal, at: int) -> Decimal:
        require(self.visible(at), "stale_spec")
        active = [t for t in self.ticks if t.since <= at]
        require(active, "missing_tick")
        since = max(t.since for t in active)
        tier = [
            t
            for t in active
            if t.since == since and (t.floor is None or t.floor <= price)
        ]
        require(tier, "no_price_tier")
        return max(tier, key=lambda t: (t.floor is not None, t.floor or D(0))).step

    def normalize(self, raw: Decimal | str | int, at: int) -> Decimal:
        with localcontext(MONEY):
            price = amount(raw) * self.scale
            require(
                (Fraction(price) / Fraction(self.tick(price, at))).denominator == 1,
                "off_tick",
            )
            return price

    def as_record(self) -> dict[str, Any]:
        return json.loads(canonical(asdict(self)))


def treasury_quote(points: int, thirty_seconds: int, eighths: int = 0) -> Decimal:
    """Convert explicit 32nds and 1/8 of a 32nd, preserving fractional ticks."""
    require(
        all(type(n) is int for n in (points, thirty_seconds, eighths))
        and 0 <= points < 10000
        and 0 <= thirty_seconds < 32
        and 0 <= eighths < 8,
        "invalid_treasury_quote",
    )
    with localcontext(MONEY):
        return D(points) + D(8 * thirty_seconds + eighths) / 256
