"""Check the full minute sequence, including intervening closed sessions."""

from datetime import datetime
from zoneinfo import ZoneInfo

MINUTE = 60_000_000_000
EASTERN = ZoneInfo("America/New_York")


class MinuteClock:
    def __init__(self):
        try:
            from exchange_calendars import get_calendar
        except ImportError:
            raise ValueError("PaperStrategy requires the XNYS calendar") from None
        self.calendar = get_calendar("XNYS", start="1970-01-01", end="2100-12-31")
        self.day = None
        self.end = 0
        self.opens = 0
        self.closes = 0

    def advance(self, end):
        day = str(datetime.fromtimestamp(end // 1_000_000_000, EASTERN).date())
        if day != self.day:
            row = self.calendar.schedule.loc[day]
            opens, closes = int(row["open"].value), int(row["close"].value)
            if self.day is not None and (
                self.end != self.closes
                or end != opens + MINUTE
                or str(self.calendar.next_session(self.day).date()) != day
            ):
                raise ValueError("minute_gap")
            self.day, self.opens, self.closes = day, opens, closes
        elif self.end + MINUTE != end:
            raise ValueError("minute_gap")
        if not self.opens < end <= self.closes or end % MINUTE:
            raise ValueError("invalid_minute")
        self.end = end
        return day, (end - self.opens) // MINUTE, (self.closes - end) // MINUTE
