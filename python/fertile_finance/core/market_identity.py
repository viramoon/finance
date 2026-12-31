"""Validated market identities shared by publishers and offline controllers."""

from dataclasses import dataclass
import re
from typing import NamedTuple

from .historical_types import future_spec
from .market_policy import FUTURES, FUTURE_VENUES, REFERENCE_INDEX_ROOTS as INDICES
from .option_contract import ROOT

SYMBOL = re.compile(r"(?=.{1,24}\Z)[A-Z][A-Z0-9-]*(?:\.[A-Z0-9][A-Z0-9-]*)*")


class Listing(NamedTuple):
    symbol: str
    venue: str
    asset: str
    con_id: int | None


def listing(symbol: str, venue: str, asset: str, con_id: str = "") -> Listing:
    value = int(con_id) if con_id else None
    if (
        not SYMBOL.fullmatch(symbol)
        or symbol in INDICES
        or re.search(r"-[0-9]{6,8}$", symbol)
        or ("-" in symbol and symbol.partition("-")[0] in FUTURE_VENUES)
        or re.fullmatch(r"D?U[0-9]+", symbol)
        or not re.fullmatch(r"[A-Z][A-Z0-9]{0,15}", venue)
        or asset not in ("stock", "etf")
        or (value is not None and not 0 < value < 2**31)
    ):
        raise ValueError("invalid or non-equity listing")
    return Listing(symbol, venue, asset, value)


class Blocked(ValueError):
    """Fixed public reason codes only."""


def reference(symbol: str) -> str | None:
    if symbol in INDICES:
        return "index"
    if future_spec(symbol):
        return "future"
    if "-" in symbol and symbol.partition("-")[0] in FUTURES:
        raise Blocked("invalid")
    return None


@dataclass(frozen=True, order=True)
class Asset:
    kind: str
    symbol: str
    venue: str

    def __post_init__(self):
        if (
            not isinstance(self.symbol, str)
            or not isinstance(self.venue, str)
            or not re.fullmatch("[A-Z][A-Z0-9]{0,15}", self.venue)
        ):
            raise ValueError("invalid market identity")
        if self.kind in ("stock", "etf"):
            listing(self.symbol, self.venue, self.kind)
        elif self.kind == "option":
            if self.venue != "OPRA":
                raise ValueError("invalid option identity")
            if not ROOT.fullmatch(self.symbol):
                raise ValueError("invalid option root")
        elif self.kind == "future":
            spec = future_spec(self.symbol)
            if not spec or spec[0] != self.venue:
                raise ValueError("require a dated future and its venue")
        elif self.kind != "index" or reference(self.symbol) != "index":
            raise ValueError("unrecognized market identity")

    @property
    def id(self) -> str:
        return f"{self.kind}:{self.symbol}:{self.venue}"

    @classmethod
    def parse(cls, value: str) -> "Asset":
        if not isinstance(value, str) or value.count(":") != 2:
            raise ValueError("use the canonical catalog ID")
        return cls(*value.split(":"))
