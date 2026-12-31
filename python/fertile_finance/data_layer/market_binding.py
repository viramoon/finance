"""Shared market requirement and its publisher-resolved native identity."""

from collections.abc import Iterable
from dataclasses import dataclass
from functools import lru_cache
from datetime import date
from hashlib import sha256

from ..core.market_identity import Asset
from . import source_plan as plan
from .history_partitions import Series, canonical
from . import ingest_continuity as continuity
from .ingest_minutes import reference_session, session_for
from .option_history.demands import PRODUCTS
from .option_history.store import root_name
from .demand_storage import market_symbol, reference


@dataclass(frozen=True)
class Need:
    source: str
    symbol: str
    day: date
    frequency: str
    equity_dataset: str = "equs.mini"
    option_kind: str = "ohlc"

    def __post_init__(self):
        if self.source == "thetadata":
            root_name(self.symbol)
            if not any(
                kind == self.option_kind and self.frequency in freqs
                for _, kind, freqs in PRODUCTS.values()
            ):
                raise ValueError("invalid option stream or frequency")
        else:
            if self.option_kind != "ohlc":
                raise ValueError("unexpected option stream")
            market_symbol(self.symbol)
        if self.equity_dataset not in ("equs.mini", "equs.summary") or (
            self.source == "databento"
            and (
                reference(self.symbol)
                or (self.frequency == "1m" and self.equity_dataset != "equs.mini")
            )
        ):
            raise ValueError("invalid equity dataset or instrument")
        if self.source not in (
            "ibkr",
            "thetadata",
            "databento",
        ) or (self.source != "thetadata" and self.frequency not in ("1m", "1d")):
            raise ValueError("invalid research series")
        reference_session(
            self.day, self.symbol
        ) if self.source == "ibkr" else session_for(self.day)

    @property
    def name(self):
        asset = (
            self.equity_dataset
            if self.source == "databento"
            else "underlying"
            if self.source == "ibkr"
            else "options"
            if self.option_kind == "ohlc"
            else "options." + self.option_kind
        )
        return (
            f"{self.source}.{asset}.{self.frequency}/{self.symbol}/{self.day}.parquet"
        )

    @property
    def target(self):
        return str(self.day), self.symbol


@dataclass
class Evidence:
    metadata: dict
    rows: Iterable[dict]


@lru_cache(maxsize=2)
def _columns(kind):
    return continuity.columns(kind)


def _row(kind, table, row) -> dict:
    return dict(
        zip(_columns(kind)[table].split(","), continuity._decode(row), strict=True)
    )


@dataclass(frozen=True, order=True)
class Part:
    asset: Asset
    day: date
    frequency: str
    dataset: str
    source: str
    product: str
    version: str
    product_explicit: bool

    @property
    def group(self):
        return (
            self.asset.id,
            self.dataset,
            self.frequency,
            self.source,
            self.product,
            self.version,
        )

    @property
    def route(self):
        return dict(
            zip(
                (
                    "instrument_id",
                    "dataset",
                    "frequency",
                    "source",
                    "product",
                    "version",
                ),
                self.group,
                strict=True,
            )
        )


@dataclass(frozen=True)
class Binding:
    part: Part
    need: Need
    alias: str
    series: Series
    access: plan.Access
    definition: str
    volume: str

    @property
    def fingerprint(self):
        return sha256(
            canonical(
                [
                    self.part.asset.id,
                    str(self.part.day),
                    self.part.frequency,
                    self.part.dataset,
                    self.series.identity,
                    self.definition,
                    self.volume,
                    self.access.feed.stream,
                ]
            )
        ).hexdigest()
