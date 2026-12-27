"""Shared daily identity and XNYS clock for admission and point-in-time replay."""

from datetime import date
from functools import lru_cache
import re

import exchange_calendars

from ..core.epoch import EPOCH, unix_nanos
from ..core.historical_types import REFERENCE_INDEX_ROOTS

# A venue suffix cannot turn a known reference index into a tradable equity.
_INDEX_ROOTS = "|".join(map(re.escape, sorted(REFERENCE_INDEX_ROOTS)))
ID = re.compile(rf"(?!(?:{_INDEX_ROOTS})\.)[A-Z][A-Z0-9-]{{0,15}}\.XNYS")
LATEST = date(2100, 12, 31)


@lru_cache(maxsize=1)
def nyse():
    return exchange_calendars.get_calendar("XNYS", start=str(EPOCH), end=str(LATEST))


def sessions(start, end):
    return {
        label.date(): unix_nanos(close.value)
        for label, close in nyse().schedule.loc[str(start) : str(end), "close"].items()
    }


def immutable_lineage(label: str) -> bool:
    folded = label.casefold()
    return (
        "yahoo" not in folded
        and "yfinance" not in folded
        and not any(
            word.lower() in {"current", "latest"}
            for word in re.split("[^a-zA-Z0-9]+", label)
        )
    )


def valid_catalog_reference(reference: object) -> bool:
    return (
        isinstance(reference, str)
        and re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._@-]{0,255}", reference) is not None
        and immutable_lineage(reference)
    )
