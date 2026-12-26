"""Closed US cash-session bars."""

from datetime import date, datetime
from zoneinfo import ZoneInfo

from ..core.epoch import EPOCH, unix_nanos
from .research_catalog import LATEST, nyse


EQUITY_INSTRUMENTS = {
    "QQQ": "QQQ.XNAS",
    "SPY": "SPY.ARCA",
    "AAPL": "AAPL.XNAS",
    "MSFT": "MSFT.XNAS",
    "NVDA": "NVDA.XNAS",
    "AMZN": "AMZN.XNAS",
    "GOOGL": "GOOGL.XNAS",
    "META": "META.XNAS",
    "TSLA": "TSLA.XNAS",
}
_NEW_YORK = ZoneInfo("America/New_York")


def equity_sessions(start: date, end: date):
    """Yield date, UTC open ns and UTC close ns for inclusive New York dates."""
    if (
        type(start) is not date
        or type(end) is not date
        or not EPOCH <= start <= end <= LATEST
    ):
        raise ValueError(
            f"Expected ordered New York session dates from {EPOCH} through {LATEST}"
        )
    schedule = nyse().schedule.loc[str(start) : str(end), ["open", "close"]]
    for label, opens, closes in schedule.itertuples():
        yield label.date(), unix_nanos(opens.value), unix_nanos(closes.value)


def _ny_date(timestamp_ns):
    return datetime.fromtimestamp(
        unix_nanos(timestamp_ns) // 1_000_000_000, tz=_NEW_YORK
    ).date()


def equity_daily_closes(start_ns: int, end_ns: int) -> dict[date, int]:
    """Return the sessions with a scheduled daily close in the inclusive UTC range."""
    start, end = _ny_date(start_ns), _ny_date(end_ns)
    if start_ns > end_ns:
        raise ValueError("Expected an ordered daily bar range")
    return {
        day: close
        for day, _, close in equity_sessions(max(EPOCH, start), max(EPOCH, end))
        if start_ns <= close <= end_ns
    }


def audit_fixed_close(bars, instrument: str):
    """Diagnose legacy 21:00 UTC native daily bars without publishing or retiming them."""
    from nautilus_trader.model.data import BarType

    expected = BarType.from_str(f"{instrument}-1-DAY-LAST-EXTERNAL")
    if not instrument.endswith((".XNYS", ".ARCA", ".XNAS")):
        raise ValueError("Unsupported equity venue")
    by_day = {}
    for bar in bars:
        if bar.bar_type != expected:
            raise ValueError("Unexpected instrument or bar type")
        stamp = unix_nanos(bar.ts_event)
        day = _ny_date(stamp)
        if stamp % (86400 * 10**9) != 21 * 3600 * 10**9:
            raise ValueError(f"Legacy bar on {day} has a ts_event other than 21:00 UTC")
        if day in by_day:
            raise ValueError(f"Duplicate legacy session: {day}")
        by_day[day] = stamp
    if not by_day:
        raise ValueError("No bars found")
    calendar = {
        day: close for day, _, close in equity_sessions(min(by_day), max(by_day))
    }
    early = {day.date() for day in nyse().early_closes}
    samples = {}
    for day, stamp in sorted(by_day.items()):
        close = calendar.get(day)
        if close is None:
            raise ValueError(f"Legacy date {day} is not an XNYS session")
        if day in early:
            kind = "early_close"
        elif close == stamp:
            kind = "standard_time"
        elif stamp - close == 3600 * 10**9:
            kind = "daylight_time"
        else:
            continue
        samples.setdefault(
            kind,
            {"date": str(day), "legacy_ns": str(stamp), "session_close_ns": str(close)},
        )
    required = {"standard_time", "daylight_time", "early_close"}
    if missing := required - samples.keys():
        raise ValueError(
            "Insufficient evidence of fixed 21:00 UTC bars: "
            + ", ".join(sorted(missing))
        )
    return {
        "instrument": instrument,
        "observations": len(by_day),
        "first": str(min(by_day)),
        "last": str(max(by_day)),
        "missing_sessions": len(calendar) - len(by_day),
        "session_close_samples": samples,
    }
