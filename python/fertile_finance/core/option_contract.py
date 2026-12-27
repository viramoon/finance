"""Lossless option identity and New York clock for the collector tape and research."""

from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, date, datetime, time
from decimal import Decimal
import re
from typing import Any
from zoneinfo import ZoneInfo

from .research_dataset import DatasetContractError

ROOT = re.compile(r"(?!DU[0-9]+$)(?!U[0-9]+$)(?!.*\.\.)[A-Z][A-Z0-9.\-]{0,23}")
ALIASES = {
    "SPXW": "SPX",
    "SPXPM": "SPX",
    "SPXQ": "SPX",
    "NDXP": "NDX",
    "VIXW": "VIX",
    "RUTW": "RUT",
}
_COLLECTOR = re.compile(
    r"([A-Z][A-Z0-9.\-]{0,23}):([0-9]{4}-[0-9]{2}-[0-9]{2}):([1-9][0-9]{0,11}):([CP])"
)
_COMPACT = re.compile(r"([0-9]{6}|[0-9]{8})([CP])([0-9]{1,9}(?:\.[0-9]{1,3})?)")


def tape_time_ns(day: str, milliseconds: int) -> int:
    """Convert New York milliseconds on the trading date without a fixed UTC offset."""
    if type(milliseconds) is not int or not 0 <= milliseconds < 86_400_000:
        raise DatasetContractError("invalid NY tape millisecond")
    local = datetime.combine(
        date.fromisoformat(day), time(), tzinfo=ZoneInfo("America/New_York")
    )
    elapsed = local.astimezone(UTC) - datetime(1970, 1, 1, tzinfo=UTC)
    return (elapsed.days * 86_400 + elapsed.seconds) * 10**9 + milliseconds * 10**6


@dataclass(frozen=True)
class OptionContract:
    root: str
    expiry: date
    strike_millis: int
    right: str

    def __post_init__(self) -> None:
        if (
            not isinstance(self.root, str)
            or not ROOT.fullmatch(self.root)
            or type(self.expiry) is not date
            or type(self.strike_millis) is not int
            or not 1 <= self.strike_millis <= 100_000_000_000
            or self.right not in ("C", "P")
        ):
            raise DatasetContractError("invalid option contract")

    @property
    def strike(self) -> Decimal:
        return Decimal(f"{self.strike_millis // 1000}.{self.strike_millis % 1000:03d}")

    @property
    def contract_id(self) -> str:
        return f"{self.root}:{self.expiry}:{self.strike_millis}:{self.right}"

    @property
    def underlying(self) -> str:
        return ALIASES.get(self.root, self.root)

    def verify_payload(
        self, payload: Mapping[str, Any], *, require_identity: bool
    ) -> None:
        for field, expected in (
            ("root", self.root),
            ("expiry", str(self.expiry)),
            ("strike_millis", self.strike_millis),
            ("right", self.right),
        ):
            if field not in payload and not require_identity:
                continue
            value = payload.get(field)
            if type(value) is not type(expected) or value != expected:
                raise DatasetContractError(f"option payload mismatch: {field}")

    @classmethod
    def parse(cls, raw: str, symbol: str) -> "OptionContract":
        """Resolve compact expiry length against the symbol, preserving adjusted roots."""
        if (
            not isinstance(raw, str)
            or not isinstance(symbol, str)
            or not ROOT.fullmatch(symbol)
        ):
            raise DatasetContractError("invalid option symbol or contract ID")
        try:
            match = _COLLECTOR.fullmatch(raw)
            if match:
                root, expiry, millis, right = match.groups()
                value = cls(root, date.fromisoformat(expiry), int(millis), right)
                if value.underlying != symbol:
                    raise DatasetContractError("option symbol mismatch")
                return value
            roots = (symbol, *(key for key, base in ALIASES.items() if base == symbol))
            for root in roots:
                if not raw.startswith(root):
                    continue
                suffix = raw[len(root) :]
                if suffix.startswith((" ", "_", "-")):
                    suffix = suffix[1:]
                compact = _COMPACT.fullmatch(suffix)
                if compact is None:
                    continue
                exp, right, strike = compact.groups()
                day = date.fromisoformat("20" + exp if len(exp) == 6 else exp)
                # OCC uses an eight-digit integer in mills. Legacy dollar
                # strings use an explicit decimal point or a shorter integer.
                dollars, _, fraction = strike.partition(".")
                mills = (
                    int(strike)
                    if len(strike) == 8 and "." not in strike
                    else (int(dollars) * 1000 + int(fraction.ljust(3, "0")))
                )
                return cls(root, day, mills, right)
        except ValueError as exc:
            raise DatasetContractError("invalid option date or strike") from exc
        raise DatasetContractError("unrecognized option contract or underlying")
