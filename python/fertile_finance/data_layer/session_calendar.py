"""Shared daily identity and XNYS clock for admission and point-in-time replay."""

from datetime import date
from functools import lru_cache
import re

import exchange_calendars

from ..core.epoch import EPOCH, unix_nanos

ID = re.compile(r"[A-Z][A-Z0-9-]{0,15}\.XNYS")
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
    return "yahoo" not in label.casefold() and not re.search(
        r"(?:^|[ .@/()_-])(current|latest)(?:$|[ .@/()_-])", label, re.I
    )
