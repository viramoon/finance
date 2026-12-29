"""Calendar and resetting-window exposure, with strictly post-hoc entry omissions."""

from calendar import monthrange
from collections import Counter
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import date, timedelta
from types import MappingProxyType

from ..core.research_plan import check_int
from .attribution_ledger import Path, Study, run


@dataclass(frozen=True)
class Window:
    start: date
    stop: date
    partial: bool
    path: Path


@dataclass(frozen=True)
class Family:
    kind: str
    windows: tuple[Window, ...]
    date_counts: Mapping[date, int]
    plan_counts: Mapping[str, int]
    entry_counts: Mapping[str, int]
    common_days: tuple[date, ...]
    shared_observations: bool
    distinct_dates: int
    distinct_entries: int
    settled_uses: int
    unresolved_uses: int
    distinct_settled: tuple[str, ...]
    distinct_unresolved: tuple[str, ...]
    round_trip_days: tuple[date, ...]
    profitable: int
    evaluable: int


@dataclass(frozen=True)
class Assessment:
    omitted: str | None
    continuous: Path
    families: tuple[Family, ...]

    def family(self, kind: str) -> Family:
        return next(f for f in self.families if f.kind == kind)


@dataclass(frozen=True)
class Attribution:
    baseline: Assessment
    removals: tuple[Assessment, ...]
    purpose: str = "post_hoc_only"


def _months(day: date, n: int):
    y, m = divmod(day.year * 12 + day.month - 1 + n, 12)
    return date(y, m + 1, min(day.day, monthrange(y, m + 1)[1]))


def _bounds(days, first, stop, months, sessions):
    quarter = date(first.year, 3 * ((first.month - 1) // 3) + 1, 1)
    while quarter < stop:
        end = _months(quarter, 3)
        yield "quarter", quarter, end, quarter < first or end > stop
        quarter = end
    for i, day in enumerate(days):
        end = _months(day, months)
        if end <= stop:
            yield "rolling_months", day, end, False
        if i + sessions <= len(days):
            yield (
                "trading_sessions",
                day,
                days[i + sessions - 1] + timedelta(days=1),
                False,
            )


def _summarize(study, kind, windows, omitted):
    dates = Counter()
    counts = Counter()
    settled = Counter()
    unresolved = Counter()
    planned = Counter()
    trips = set()
    by_date = {d.day: d for d in study.days}
    for window in windows:
        path = window.path
        for close in path.closes:
            dates[close.day] += 1
            if close.day in by_date:
                planned.update(
                    e.key for e in by_date[close.day].entries if e.key != omitted
                )
        counts.update(t.key for t in path.trades if t.bought)
        settled.update(path.settled)
        unresolved.update(path.unresolved)
        trips.update(path.round_trip_days)

    def all_counts(counter):
        return MappingProxyType(
            {e.key: counter[e.key] for d in study.days for e in d.entries}
        )

    known = [w.path.net for w in windows if not w.partial and w.path.net is not None]
    return Family(
        kind,
        tuple(windows),
        MappingProxyType(dict(sorted(dates.items()))),
        all_counts(planned),
        all_counts(counts),
        tuple(sorted(day for day, n in dates.items() if n == len(windows))),
        any(n > 1 for n in dates.values()),
        len(dates),
        len(counts),
        settled.total(),
        unresolved.total(),
        tuple(sorted(settled)),
        tuple(sorted(unresolved)),
        tuple(sorted(trips)),
        sum(1 for value in known if value > 0),
        len(known),
    )


def attribute(
    study: Study,
    *,
    first: date,
    stop: date,
    months: int,
    sessions: int,
    remove: tuple[str, ...] = (),
) -> Attribution:
    """Study calendar is authoritative, with an explicit half-open reporting range."""
    from bisect import bisect_left

    check_int(months, low=1, high=1200)
    check_int(sessions, low=1, high=100000)
    if len(set(remove)) != len(remove):
        raise ValueError("each experiment removes one distinct entry")
    days = tuple(s.day for s in study.calendar)
    if not first <= days[0] <= days[-1] < stop:
        raise ValueError("calendar outside coverage")
    ranges = tuple(_bounds(days, first, stop, months, sessions))

    def assess(omit):
        continuous = run(study, omit=omit)
        by_kind = {"quarter": [], "rolling_months": [], "trading_sessions": []}
        for kind, start, end, partial in ranges:
            i, j = bisect_left(days, start), bisect_left(days, end)
            if i >= j:
                continue
            path = run(study, start=i, stop=j, omit=omit)
            by_kind[kind].append(Window(start, end, partial, path))
        return Assessment(
            omit,
            continuous,
            tuple(_summarize(study, k, v, omit) for k, v in by_kind.items()),
        )

    return Attribution(assess(None), tuple(assess(key) for key in remove))
