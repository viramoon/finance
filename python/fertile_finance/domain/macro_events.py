"""One auditable event window, without cross-sectional inference or execution."""

from collections.abc import Iterable
from decimal import Decimal, localcontext

from ..core.macro_event import (
    GAPS,
    check_event,
    decimal_value,
    nanos,
    visible_time,
)
from ..core.research_decimal import EXACT_RESEARCH_CONTEXT, RESEARCH_CONTEXT
from ..core.research_plan import MAX_MARKS, exact


def _pending(reason: str) -> dict:
    return {"status": "pending", "reason": reason}


def _same_basis(forecast: dict, report: dict) -> bool:
    a, b = forecast["details"], report["details"]
    if forecast["unit"] != report["unit"] or a.get("basis") != b.get("basis"):
        return False
    if (
        "eps" in report["measure"].lower()
        or b.get("category") == "earnings"
        or "issuer" in a
        or "issuer" in b
    ):
        keys = ("issuer", "fiscal_period", "currency", "split_basis", "eps_basis")
        return all(a.get(k) and a[k] == b.get(k) for k in keys) and (
            a["fiscal_period"] == report["period"]
        )
    return True


def _pair(events: Iterable[dict], cutoff: int, visibility: str):
    """Freeze the first verified report. Later restatements cannot replace it."""
    rows: dict[tuple[int, str], dict] = {}
    identity = None
    for n, event in enumerate(events, 1):
        if n > MAX_MARKS:
            raise ValueError("project a smaller observation history")
        check_event(event, annotated=True)
        if visible_time(event, visibility) > cutoff:
            continue
        current = tuple(event[k] for k in ("source", "series", "measure", "period"))
        if identity is not None and current != identity:
            raise ValueError("expected one source, series, measure and target period")
        identity = current
        key = (nanos(event["available_ns"]), event["kind"])
        if rows.setdefault(key, event) != event:
            raise ValueError("ambiguous event vintage")

    forecast = None
    for (available, kind), event in sorted(rows.items()):
        if kind in GAPS or kind in {"schedule_moved", "resumed"}:
            forecast = None
        elif kind == "forecast":
            forecast = (
                event
                if (
                    event["value"] is not None
                    and nanos(event["details"]["scheduled_ns"]) > available
                )
                else None
            )
        elif kind == "first" and event["evidence"] == "published":
            if (
                forecast is None
                or visible_time(forecast, visibility) >= available
                or event["value"] is None
                or not _same_basis(forecast, event)
            ):
                return None, event
            return forecast, event
    return None, None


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
    """Evaluate a first print against an actual ex ante snapshot of the same basis.

    Marks must represent an approved tradable tape for one mapped instrument.
    A zero delay still requires a strictly subsequent tick. A recorded replay
    cannot place a backfilled report into a historical trading opportunity.
    """
    cutoff, delay, width = map(nanos, (cutoff_ns, latency_ns, window_ns))
    cost = exact(cost_bps)
    if visibility not in {"public", "recorded"} or width == 0 or cost > 10000:
        raise ValueError("invalid event window")
    forecast, report = _pair(events, cutoff, visibility)
    if report is None:
        return _pending("missing_verified_first")
    if forecast is None:
        return _pending("missing_comparable_snapshot")
    try:
        with localcontext(EXACT_RESEARCH_CONTEXT):
            surprise = decimal_value(report["value"]) - decimal_value(forecast["value"])
    except ValueError:
        return _pending("non_point_value")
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
        return _pending("incomplete_tradable_window")
    with localcontext(RESEARCH_CONTEXT):
        net = exit_mark[1] / entry[1] - Decimal(1) - cost / 10000
    return {
        "status": "evaluated",
        "reason": None,
        "event_ns": str(when),
        "entry_ns": str(entry[0]),
        "exit_ns": str(exit_mark[0]),
        "surprise": format(surprise, "f"),
        "return_net": format(net, "f"),
        "evidence": [forecast["row_sha256"], report["row_sha256"]],
    }
