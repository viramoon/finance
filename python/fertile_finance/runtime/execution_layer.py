"""Whole-share execution primitives. No broker SDK or venue-specific identifiers."""

from collections.abc import Callable
from dataclasses import dataclass
from decimal import Decimal
import json
import os
from pathlib import Path
import re
import stat
import time
from typing import Protocol

from ..core.market_protocol import DecimalText, ProtocolError, U64Text
from ..domain.strategy_evaluation import _unique_object
from .execution_checks import Halt, require


def money(text):
    try:
        amount = DecimalText(text).decimal
    except ProtocolError:
        raise Halt("invalid_price") from None
    require(amount > 0, "invalid_price")
    return amount


@dataclass(frozen=True)
class Intent:
    venue: str
    symbol: str
    previous: int
    target: int

    @property
    def delta(self):
        return self.target - self.previous


@dataclass(frozen=True)
class Reservation:
    """Only in-memory checks may run while the venue holds its callback lock."""

    check_fresh: Callable[[], None]
    abort: Callable[[], None] | None


@dataclass(frozen=True)
class Book:
    bid: Decimal
    ask: Decimal
    verify: Callable[[], None]
    check_fresh: Callable[[], None] | None = None

    bid_size: Decimal | None = None
    ask_size: Decimal | None = None
    diagnostic_only: bool = False
    observed_ns: int | None = None
    instrument_id: int | None = None

    def side(self, delta: int):
        require(delta and 0 < self.bid <= self.ask, "invalid_quote")
        return self.ask if delta > 0 else self.bid

    def guard(
        self,
        delta: int,
        limit: Decimal,
        reserve: Callable[[], None],
        *,
        validate: Callable[[], None] | None = None,
        check_signal: Callable[[], None] | None = None,
        abort: Callable[[], None] | None = None,
    ):
        """Verify the book and decision, then hand off the final time checks."""

        require(not self.diagnostic_only, "option_execution_disabled")

        def verify():
            require(limit == self.side(delta), "quote_changed")
            self.verify()
            if validate is not None:
                validate()

        def check_fresh():
            if self.check_fresh is not None:
                self.check_fresh()
            if check_signal is not None:
                check_signal()

        def checked():
            verify()
            reserve()
            try:
                verify()
            except BaseException:
                if abort is not None:
                    abort()
                raise
            return Reservation(check_fresh, abort)

        return checked


class Market(Protocol):
    def book(self, symbol: str) -> Book: ...


class Venue(Protocol):
    def execute(self, intent: Intent, book: Book) -> None: ...


def route(intent: Intent, market: Market, venue: Venue):
    """An independent leg. No netting across venues or atomicity across legs."""
    if intent.delta:
        venue.execute(intent, market.book(intent.symbol))


@dataclass(frozen=True)
class ModelClose:
    reference: str | None

    def book(self, symbol: str):
        price = money(self.reference)
        return Book(price, price, lambda: None)


@dataclass(frozen=True)
class Simulation:
    fill: Callable[[Decimal], None]

    def execute(self, intent: Intent, book: Book):
        price = book.side(intent.delta)
        book.verify()
        self.fill(price)


@dataclass(frozen=True)
class Snapshot:
    """Read an atomically published, per-source local BBO snapshot, never a URL."""

    path: Path
    source: str

    def __post_init__(self):
        require(
            self.path.is_absolute()
            and re.fullmatch(r"[a-z][a-z0-9_-]{0,31}", self.source),
            "invalid_source",
        )

    @staticmethod
    def _check_age(stamp):
        require(0 <= time.time_ns() - stamp <= 3_000_000_000, "stale_quote")

    def _read(self, symbol):
        try:
            fd = os.open(self.path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            with os.fdopen(fd, "rb") as stream:
                require(stat.S_ISREG(os.fstat(fd).st_mode), "invalid_snapshot")
                raw = stream.read(1024 * 1024 + 1)
            require(len(raw) <= 1024 * 1024, "invalid_snapshot")
            payload = json.loads(raw, object_pairs_hook=_unique_object)
            require(payload["source"] == self.source, "wrong_quote_source")
            row = payload["quotes"][symbol]
            require(row["realtime"] is True, "non_realtime_quote")
            stamp = U64Text(row["observed_ns"]).integer
            self._check_age(stamp)
            bid, ask = money(row["bid"]), money(row["ask"])
            require(bid <= ask, "invalid_quote")
            return stamp, bid, ask, money(row["bid_size"]), money(row["ask_size"])
        except (
            OSError,
            ProtocolError,
            ValueError,
            KeyError,
            TypeError,
            RecursionError,
        ):
            raise Halt("invalid_snapshot") from None

    def book(self, symbol: str):
        row = self._read(symbol)

        def verify():
            require(row == self._read(symbol), "quote_changed")

        return Book(row[1], row[2], verify, lambda: self._check_age(row[0]))
