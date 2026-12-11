"""Point-in-time portfolio input rows shared by the data and strategy layers."""

from collections.abc import Callable, Collection, Mapping
from dataclasses import dataclass
from datetime import date
from datetime import date as _Date
from decimal import Decimal


@dataclass(frozen=True)
class UniverseSnapshot:
    """Complete membership effective from the named session open."""

    date: date
    available_ts: int
    members: Collection[str]


@dataclass(frozen=True)
class TargetWeights:
    """Long-only weights effective from the named session close."""

    date: date
    available_ts: int
    weights: Mapping[str, Decimal]


@dataclass(frozen=True)
class FactorValue:
    """A score usable at the named session close if already available."""

    date: date
    available_ts: int
    instrument_id: str
    value: Decimal


@dataclass(frozen=True)
class SignalContext:
    """Values available to a target-weight function at the current session close."""

    date: date
    signal_ts: int
    members: frozenset[str]
    closes: Mapping[str, Decimal]
    equity: Decimal | None


type TargetFunction = Callable[[SignalContext], Mapping[str, Decimal]]


@dataclass(frozen=True)
class DataGap:
    date: date
    instrument_id: str
    kind: str
    filled_from: _Date | None = None
