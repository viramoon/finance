"""Arrow records registered with the pinned Nautilus custom-data writer."""

from dataclasses import fields
from datetime import date
from decimal import Decimal

from nautilus_trader.core.data import Data
from nautilus_trader.model.custom import customdataclass

from .historical_factors import FredObservation, FrenchFactor


# The vendor's schema inference accepts str and int, and makes columns nullable.
# Decimal text preserves source scale and avoids a per-partition fixed point limit.
@customdataclass
class KenFrenchDaily(Data):
    session: str
    mkt_rf: str
    smb: str
    hml: str
    rf: str
    mom: str
    available_on: str


@customdataclass
class FredDailyObservation(Data):
    observation_date: str
    value: str
    realtime_start: str
    realtime_end: str


def encode_record(record_type, row, when):
    values = {}
    for field in fields(record_type):
        value = getattr(row, field.name)
        values[field.name] = str(value) if isinstance(value, (date, Decimal)) else value
    return record_type(ts_event=when, ts_init=when, **values)


def _decimal(value):
    return None if value is None else Decimal(value)


def _date(value):
    return None if value is None else date.fromisoformat(value)


def french_factor(row):
    return FrenchFactor(
        date.fromisoformat(row.session),
        _decimal(row.mkt_rf),
        _decimal(row.smb),
        _decimal(row.hml),
        _decimal(row.rf),
        _decimal(row.mom),
        _date(row.available_on),
    )


def fred_observation(row):
    return FredObservation(
        date.fromisoformat(row.observation_date),
        _decimal(row.value),
        _date(row.realtime_start),
        _date(row.realtime_end),
    )
