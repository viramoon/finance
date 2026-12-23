"""One auditable event window, without cross-sectional inference or execution."""

from collections.abc import Iterable
from dataclasses import dataclass
from decimal import Decimal, localcontext
import re

from ..core.macro_event import (
    CIK,
    GAPS,
    PER_SHARE,
    REPORT_CATEGORIES,
    VALUE_DIGITS,
    check_event,
    day,
    decimal_value,
    lane,
    nanos,
    visible_time,
)
from ..core.research_decimal import EXACT_RESEARCH_CONTEXT
from ..core.research_plan import MAX_MARKS, exact
from .event_returns import net_amount, net_return


def earnings_identity(event: dict) -> bool:
    details = event["details"]
    # Separate period numbers, delimiters and camel-case filing tags. Q1EPS
    # and EPS12M need the same evidence as EPS; policy steps do not.
    separated = re.sub(r"(?<=[a-z])(?=[A-Z])", "_", event["measure"])
    terms = re.findall(r"[a-z]+", separated.lower())
    return (
        details.get("category") == "earnings"
        or PER_SHARE.fullmatch(event.get("unit", "")) is not None
        or "earningspershare" in "".join(terms)
        or any(terms[i : i + 3] == ["e", "p", "s"] for i in range(len(terms) - 2))
        or any(
            re.match(
                r"(?:adj|adjusted|gaap|nongaap|basic|diluted|reported|normalized|ttm|fy|fq|q)?eps(?!ilon)",
                term,
            )
            for term in terms
        )
        or bool(
            {"issuer", "issuer_id", "cik", "eps_basis", "split_basis", "fiscal_period"}
            & details.keys()
        )
    )


def _same_basis(forecast: dict, report: dict) -> bool:
    a, b = forecast["details"], report["details"]
    if (
        forecast["unit"] != report["unit"]
        or a.get("basis") != b.get("basis")
        or ("basis" in a and not a["basis"].strip())
        or a.get("currency") != b.get("currency")
    ):
        return False
    keys = ("issuer", "fiscal_period", "currency", "split_basis", "eps_basis")
    if earnings_identity(report) or earnings_identity(forecast):
        if (
            not all(a.get(k, "").strip() and a[k] == b.get(k) for k in keys)
            or not re.fullmatch("[A-Z]{3}", a["currency"])
            or a["fiscal_period"] != report["period"]
        ):
            return False
        unit = report["unit"]
        per_share = PER_SHARE.fullmatch(unit)
        if per_share and per_share[1].upper() != a["currency"]:
            return False
        if re.fullmatch("[A-Za-z]{3}", unit) and unit.upper() != a["currency"]:
            return False
        if "cik" in a or "cik" in b:
            if not all(
                CIK.fullmatch(d.get("cik", "")) and int(d["cik"]) for d in (a, b)
            ) or int(a["cik"]) != int(b["cik"]):
                return False
        for key in ("issuer_id", "lei", "isin", "period_start", "period_end"):
            if key in a or key in b:
                if not a.get(key, "").strip() or a[key] != b.get(key):
                    return False
        if "period_start" in a or "period_end" in a:
            try:
                if day(a["period_start"]) > day(a["period_end"]):
                    return False
            except (KeyError, ValueError):
                return False
    return True


def _pair(events: Iterable[dict], cutoff: int, visibility: str):
    """Freeze the first verified report. Later restatements cannot replace it."""
    rows: dict[tuple[int, str], dict] = {}
    identity = None
    breaks = GAPS | {"schedule_moved", "resumed"}
    relevant = breaks | {"forecast", "first"}
    for n, event in enumerate(events, 1):
        if n > MAX_MARKS:
            raise ValueError("project a smaller observation history")
        check_event(event, annotated=True)
        kind = event["kind"]
        if (
            visible_time(event, visibility) > cutoff
            or lane(event) == "news"
            or kind not in relevant
        ):
            continue
        current = tuple(event[k] for k in ("source", "series", "measure", "period"))
        if identity is not None and current != identity:
            raise ValueError("expected one source, series, measure and target period")
        identity = current
        key = (nanos(event["available_ns"]), kind)
        if rows.setdefault(key, event) != event:
            raise ValueError("ambiguous event vintage")

    # Freeze the comparison at the public release, even when the report itself
    # is recorded late. A late backfill cannot become a pre-release snapshot
    # or retroactively end its validity in recorded mode.
    reports = [
        (when, row)
        for (when, kind), row in rows.items()
        if kind == "first"
        and row["evidence"] == "published"
        and row["details"].get("category") in REPORT_CATEGORIES
    ]
    if not reports:
        return None, None
    released, report = min(
        reports, key=lambda item: (visible_time(item[1], visibility), item[0])
    )
    eligible = [
        (when, kind in breaks, row)
        for (when, kind), row in rows.items()
        if kind != "first" and visible_time(row, visibility) < released
    ]
    if not eligible or report["value"] is None:
        return None, report
    # Prefer a gap on a tied nanosecond; archive order is never a tie-break.
    when, broken, forecast = max(eligible, key=lambda item: (item[0], item[1]))
    if (
        broken
        or forecast["value"] is None
        or nanos(forecast["details"]["scheduled_ns"]) <= when
        or not _same_basis(forecast, report)
    ):
        return None, report
    return forecast, report


@dataclass(frozen=True)
class SurpriseWindow:
    event_ns: int
    entry: tuple[int, Decimal]
    exit_mark: tuple[int, Decimal]
    surprise: Decimal
    evidence: tuple[str, str]


def match_surprise(
    events: Iterable[dict],
    marks: Iterable[dict],
    *,
    cutoff_ns: str,
    visibility: str,
    latency_ns: str,
    window_ns: str,
) -> SurpriseWindow | str:
    """Evaluate a first print against an actual ex ante snapshot of the same basis.

    Marks must represent an approved tradable tape for one mapped instrument.
    A zero delay still requires a strictly subsequent tick. A recorded replay
    cannot place a backfilled report into a historical trading opportunity.
    """
    cutoff, delay, width = map(nanos, (cutoff_ns, latency_ns, window_ns))
    if visibility not in {"public", "recorded"} or width == 0:
        raise ValueError("invalid event window")
    forecast, report = _pair(events, cutoff, visibility)
    if report is None:
        return "missing_verified_first"
    if forecast is None:
        return "missing_comparable_snapshot"
    try:
        with localcontext(EXACT_RESEARCH_CONTEXT) as context:
            # 40 integer + 40 fractional digits and a possible carry.
            context.prec = 2 * VALUE_DIGITS + 1
            surprise = decimal_value(report["value"]) - decimal_value(forecast["value"])
    except ValueError:
        return "non_point_value"
    when = visible_time(report, visibility)
    first_allowed = when + max(1, delay)
    last, entry, exit_mark = -1, None, None
    for n, mark in enumerate(marks, 1):
        if (
            n > MAX_MARKS
            or not isinstance(mark, dict)
            or set(mark) != {"ts_ns", "price"}
        ):
            raise ValueError("invalid or oversized market projection")
        ts, price = nanos(mark["ts_ns"]), exact(mark["price"])
        if ts <= last or price <= 0:
            raise ValueError("expected increasing timestamps and positive prices")
        last = ts
        if ts > cutoff:
            continue
        if entry is None and ts >= first_allowed:
            entry = ts, price
        if entry is not None and exit_mark is None and ts >= entry[0] + width:
            exit_mark = ts, price
    if entry is None or exit_mark is None:
        return "incomplete_tradable_window"
    return SurpriseWindow(
        when, entry, exit_mark, surprise, (forecast["row_sha256"], report["row_sha256"])
    )


def evaluate_surprise(
    events: Iterable[dict],
    marks: Iterable[dict],
    *,
    cutoff_ns: str,
    visibility: str,
    latency_ns: str,
    window_ns: str,
    cost_bps: str,
) -> dict:
    """The standalone report always measures the long market return."""
    cost = exact(cost_bps)
    if cost > 10000:
        raise ValueError("invalid event window")
    result = match_surprise(
        events,
        marks,
        cutoff_ns=cutoff_ns,
        visibility=visibility,
        latency_ns=latency_ns,
        window_ns=window_ns,
    )
    if isinstance(result, str):
        return {"status": "pending", "reason": result}
    entry = result.entry[1]
    amount = net_amount(entry, result.exit_mark[1], 1, cost)
    return {
        "status": "evaluated",
        "reason": None,
        "event_ns": str(result.event_ns),
        "entry_ns": str(result.entry[0]),
        "exit_ns": str(result.exit_mark[0]),
        "surprise": format(result.surprise, "f"),
        "return_net": format(net_return(amount, entry), "f"),
        "evidence": list(result.evidence),
    }
