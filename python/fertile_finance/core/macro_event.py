"""Exact macro.v1 wire values shared by the offline archive and worker."""

from calendar import timegm
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from functools import lru_cache
import re
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from .research_plan import check_digest, digest, encode

FIELDS = frozenset(
    "schema source series measure period release_id kind evidence available_ns "
    "value previous unit details".split()
)
ANNOTATIONS = frozenset(
    "recorded_ns row_sha256 batch source_version license checkpoint".split()
)
SOURCE = re.compile("[a-z0-9][a-z0-9_.-]{0,63}")
TEXT = re.compile(r"[^\x00-\x1f\x7f]{1,512}")
DAY = re.compile(r"[0-9]{4}-[0-9]{2}-[0-9]{2}")
STAMP = re.compile(
    r"([0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2})"
    r"(?:\.([0-9]{1,9}))?(Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])"
)
NANOS = re.compile(r"0|[1-9][0-9]{0,18}")
VALUE_DIGITS = 40
NUMBER = re.compile(
    rf"(<=|>=|≤|≥|<|>)?([+-]?[0-9]{{1,{VALUE_DIGITS}}}(?:\.[0-9]{{1,{VALUE_DIGITS}}})?)(%?)"
)
CIK = re.compile("[0-9]{1,10}")
# A closed unit shared by projection, report classification and comparison.
PER_SHARE = re.compile(
    r"([A-Z]{3})(?: ?/ ?|[ _.-]per[ _.-])(?:shares?|sh)",
    re.IGNORECASE | re.ASCII,
)
REPORT_CATEGORIES = {None, "macro", "earnings"}
EVIDENCE = {"published", "captured", "date_only", "archive_date", "accepted"}
GAPS = {"omitted", "withdrawn", "base_missing", "estimate_missing"}
FORECASTS = {
    "forecast",
    "survey",
    "nowcast",
    "first_visible",
    "estimate_added",
    "estimate_updated",
    "estimate_missing",
    "schedule_moved",
    "analyst_count_changed",
    "time_hint_changed",
}
KINDS = (
    FORECASTS
    | GAPS
    | {
        "first",
        "revision",
        "restatement",
        "news",
        "correction",
        "decision",
        "capture",
        "retrospective",
        "bound",
        "baseline",
        "archive_baseline",
        "new_period",
        "historical_addition",
        "base_available",
        "inputs_only",
        "display_change",
        "resumed",
        "first_seen",
        "unchanged",
        "value_changed",
    }
)
SECOND = 1_000_000_000


class FutureFiscalPeriod(ValueError):
    """Syntactically valid filing with an impossible historical period."""


def nanos(text: object) -> int:
    if not isinstance(text, str) or not NANOS.fullmatch(text) or int(text) >= 2**63:
        raise ValueError("expected exact nonnegative int64 nanosecond text")
    return int(text)


@lru_cache(maxsize=8192)
def day(text: str) -> date:
    if not isinstance(text, str) or not DAY.fullmatch(text):
        raise ValueError("expected a calendar date")
    return date.fromisoformat(text)


@lru_cache(maxsize=8192)
def eastern_next_day(text: str) -> str:
    """Apply the date-only rule to the original evidence date exactly once."""
    tomorrow = day(text) + timedelta(days=1)
    midnight = datetime.combine(
        tomorrow, datetime.min.time(), ZoneInfo("America/New_York")
    )
    return str(timegm(midnight.astimezone(UTC).timetuple()) * SECOND)


@lru_cache(maxsize=4096)
def instant(text: str) -> int:
    """Parse the offset-bearing whole second and fractional nanoseconds separately."""
    match = STAMP.fullmatch(text)
    if not match:
        raise ValueError("expected an offset-bearing timestamp")
    second, fraction, offset = match.groups()
    clock = datetime.fromisoformat(second + offset)
    return timegm(clock.utctimetuple()) * SECOND + int((fraction or "").ljust(9, "0"))


def decimal_value(text: str) -> Decimal:
    """Only a point value can be used in an arithmetic operation."""
    match = NUMBER.fullmatch(text) if isinstance(text, str) else None
    if not match or match[1] or match[3]:
        raise ValueError("expected an unqualified decimal in the stated unit")
    return Decimal(match[2])


def row_digest(event: dict) -> str:
    return digest(encode({key: event[key] for key in FIELDS}))


def lane(event: dict) -> str:
    """Keep beliefs and observations separate even for coincident timestamps."""
    kind, details = event["kind"], event["details"]
    if details.get("category") == "news":
        return "news"
    if (
        event.get("source") in {"bea-calendar", "bls-calendar"}
        and event.get("measure") == "schedule"
        and event.get("series") == event.get("period") == event.get("release_id")
        and details.get("status") in {"TENTATIVE", "CONFIRMED", "CANCELLED"}
        and "review_schema" not in details
        and kind in {"capture", "schedule_moved", "withdrawn"}
    ):
        return "calendar"
    if kind in ("survey", "nowcast", "bound", "retrospective"):
        return kind
    if (
        kind in FORECASTS
        or (kind == "withdrawn" and details.get("review_schema") == "macro-evidence.v1")
        or details.get("category") == "forecast_snapshot"
        or (kind == "unchanged" and "snapshot_day" in details)
    ):
        return "forecast"
    return "observation"


def _news(event: dict, available: int) -> None:
    details = event["details"]
    if not all(
        details.get(k, "").strip()
        for k in (
            "event_id",
            "published_ns",
            "captured_ns",
            "source_tz",
            "source_ref",
            "symbols",
            "revision",
        )
    ):
        raise ValueError("missing news provenance")
    try:
        ZoneInfo(details["source_tz"])
    except ZoneInfoNotFoundError:
        raise ValueError("unknown news timezone") from None
    published = nanos(details["published_ns"])
    captured = nanos(details["captured_ns"])
    when = {"published": published, "captured": captured}.get(event["evidence"])
    if (
        when != available
        or captured < published
        or event["kind"] not in {"news", "correction", "withdrawn"}
        or details["event_id"] != event["series"]
        or not NANOS.fullmatch(details["revision"])
        or not re.fullmatch(r"\*|[A-Z0-9.-]+(?:,[A-Z0-9.-]+)*", details["symbols"])
        or (event["kind"] == "withdrawn" and details.get("body"))
    ):
        raise ValueError("invalid news history")


def _filing(details: dict, available: int) -> None:
    if (
        not all(
            details.get(k, "").strip()
            for k in (
                "cik",
                "period_start",
                "period_end",
                "tag",
                "taxonomy",
                "form",
                "filed",
            )
        )
        or not CIK.fullmatch(details["cik"])
        or not int(details["cik"])
        or instant(details.get("accepted_at", "")) != available
    ):
        raise ValueError("invalid filing evidence")
    start = day(details["period_start"])
    end = day(details["period_end"])
    filed = day(details["filed"])
    if end < start:
        raise ValueError("inverted fiscal period")
    # SEC filing and acceptance dates can differ. Neither can attest to a
    # completed period lying in the future; do not approximate the timestamp.
    accepted = date(1970, 1, 1) + timedelta(days=available // (86_400 * SECOND))
    if end > min(filed, accepted):
        raise FutureFiscalPeriod("future fiscal period")


def _evidence(event: dict, available: int) -> None:
    evidence, kind, details = event["evidence"], event["kind"], event["details"]
    category = details.get("category")
    if (
        (
            kind == "first"
            and (
                evidence != "published"
                or category not in REPORT_CATEGORIES
                or {"accepted_at", "formed_ns", "snapshot_day"}.intersection(details)
            )
        )
        or (category == "forecast_snapshot" and kind != "forecast")
        or (category in {"nowcast", "survey", "retrospective"} and kind != category)
        or (
            kind in {"nowcast", "survey", "retrospective"}
            and category not in {None, kind}
        )
        or ("body" in details and category != "news")
    ):
        raise ValueError("inconsistent event category")
    for key in ("captured", "published"):
        if key + "_ns" in details:
            stamp = nanos(details[key + "_ns"])
            if evidence == key and stamp != available:
                raise ValueError("evidence timestamp contradicts availability")
    published = nanos(details.get("published_ns", event["available_ns"]))
    captured = nanos(details.get("captured_ns", event["available_ns"]))
    if evidence in {"captured", "published"} and captured < published:
        raise ValueError("capture predates publication")
    if evidence in {"date_only", "archive_date"}:
        keys = {
            "evidence_date",
            "vintage_date",
            "snapshot_day",
            "as_of_date",
            "release_date",
        }
        dates = {details[key] for key in keys.intersection(details)}
        if len(dates) != 1 or eastern_next_day(dates.pop()) != event["available_ns"]:
            raise ValueError("date evidence is not the next New York midnight")
    elif evidence not in EVIDENCE:
        raise ValueError("unknown event evidence")
    if "formed_ns" in details and nanos(details["formed_ns"]) > available:
        raise ValueError("forecast appeared before its formation")
    if "scheduled_ns" in details:
        nanos(details["scheduled_ns"])
    if kind == "forecast" and (
        evidence != "captured"
        or details.get("category") != "forecast_snapshot"
        or not {"formed_ns", "scheduled_ns"} <= details.keys()
        or nanos(details["formed_ns"]) > nanos(details["scheduled_ns"])
    ):
        raise ValueError("expected an actual forecast snapshot")
    if details.get("category") == "news" or kind in {"news", "correction"}:
        if details.get("category") != "news":
            raise ValueError("missing news category")
        _news(event, available)
    if evidence == "accepted":
        # The filing is public, not necessarily a contemporaneous company print.
        _filing(details, available)


def check_event(event: dict, *, annotated: bool = False) -> None:
    """Validate the original row, and optionally its immutable archive annotations."""
    if (
        not isinstance(event, dict)
        or not FIELDS <= event.keys()
        or (event.keys() - FIELDS - (ANNOTATIONS if annotated else set()))
    ):
        raise ValueError("unknown macro.v1 field or missing field")
    if (
        event["schema"] != "macro.v1"
        or any(
            not isinstance(event[k], str)
            or not TEXT.fullmatch(event[k])
            or not event[k].strip()
            for k in (
                "source",
                "series",
                "measure",
                "period",
                "release_id",
                "unit",
                "kind",
                "evidence",
            )
        )
        or not SOURCE.fullmatch(event["source"])
        or event["kind"] not in KINDS
    ):
        raise ValueError("invalid macro.v1 dimensions")
    details = event["details"]
    if (
        not isinstance(details, dict)
        or len(details) > 128
        or any(
            not isinstance(k, str)
            or not TEXT.fullmatch(k)
            or not isinstance(value, str)
            or len(value) > 65536
            for k, value in details.items()
        )
    ):
        raise ValueError("expected bounded text details")
    for k in ("value", "previous"):
        value = event[k]
        if value is not None and (
            not isinstance(value, str) or not NUMBER.fullmatch(value)
        ):
            raise ValueError("expected exact event value or null")
    if event["kind"] in GAPS and event["value"] is not None:
        raise ValueError("missing value must interrupt forward fill")
    available = nanos(event["available_ns"])
    _evidence(event, available)
    if annotated:
        nanos(event.get("recorded_ns", ""))
        if check_digest(event.get("row_sha256", "")) != row_digest(event):
            raise ValueError("event provenance mismatch")


def visible_time(event: dict, visibility: str) -> int:
    available = nanos(event["available_ns"])
    if visibility == "public":
        return available
    if visibility == "recorded":
        return max(available, nanos(event["recorded_ns"]))
    raise ValueError("visibility must be public or recorded")
