"""Policy changes at the publication instant. No forecasts or revisions as beliefs."""

from collections.abc import Iterable

from ..core.macro_event import decimal_value, lane, nanos, visible_time
from ..core.research_plan import MAX_MARKS

RATE_UNITS = {"percent", "%", "pct", "bp", "pp", "percentage points", "basis points"}


def decision_history(
    events: Iterable[dict], anchor: dict, visibility: str
) -> list[dict]:
    """Select the last known observation per rate and the co-published decision.

    Do not step over an intervening gap or pick one edge of a range after
    seeing its direction. The archive supplies the entire approved series.
    """
    if anchor["kind"] != "decision" or anchor["evidence"] != "published":
        raise ValueError("Expected a published policy decision")
    published = nanos(anchor["available_ns"])
    at = visible_time(anchor, visibility)
    last: dict[str, dict] = {}
    current: dict[str, dict] = {}
    incomplete = False
    for i, row in enumerate(events, 1):
        if i > MAX_MARKS:
            raise ValueError("Select a shorter reviewable policy series")
        if any(row[key] != anchor[key] for key in ("source", "series")):
            raise ValueError("Expected one policy source and series")
        if lane(row) != "observation":
            continue
        when = nanos(row["available_ns"])
        if visible_time(row, visibility) > at:
            # Use only the fact that a co-published leg is missing, never
            # its value or a later recorded timestamp in the projection.
            incomplete |= when == published
            continue
        metric = row["measure"]
        if when > published:
            # A later decision was already observable at this delayed intake.
            raise ValueError("The decision no longer represents the latest observation")
        if when == published:
            if metric in current or row["kind"] != "decision":
                raise ValueError("Resolve conflicting simultaneous decisions")
            current[metric] = row
        elif visible_time(row, visibility) < published:
            prior = last.get(metric)
            if prior is not None and when == nanos(prior["available_ns"]):
                raise ValueError("Resolve conflicting earlier decisions")
            if prior is None or when > nanos(prior["available_ns"]):
                last[metric] = row
        if len(last) > 32 or len(current) > 32:
            raise ValueError("Project a smaller policy series")
    if current.get(anchor["measure"]) != anchor:
        raise ValueError("The anchor is not part of this policy announcement")
    if incomplete:
        return []
    return [last[k] for k in sorted(current) if k in last] + [
        current[k] for k in sorted(current)
    ]


def decision_signal(events: list[dict], visibility: str, at: int) -> int | str:
    """Rate cuts map to +1, hikes to -1. Each paired change must agree."""
    if not events or len(events) > 64:
        raise ValueError("Expected a bounded policy release")
    # Input order is canonical by measure, not by archive arrival.
    anchor = max(events, key=lambda event: visible_time(event, visibility))
    if (
        visible_time(anchor, visibility) != at
        or decision_history(events, anchor, visibility) != events
    ):
        raise ValueError("Noncanonical policy announcement")
    old = {}
    signs = set()
    for event in events:
        name = event["measure"]
        if event["available_ns"] != anchor["available_ns"]:
            old[name] = event
            continue
        before = old.get(name)
        if (
            before is None
            or before["kind"] != "decision"
            or before["evidence"] != "published"
            or event["evidence"] != "published"
            or visible_time(event, visibility) != at
            or event["unit"].lower() not in RATE_UNITS
            or event["unit"] != before["unit"]
            or any(
                before["details"].get(k) != event["details"].get(k)
                for k in ("basis", "currency")
            )
        ):
            return "insufficient_evidence"
        try:
            level = decimal_value(event["value"])
            prior = decimal_value(event["previous"])
            if prior != decimal_value(before["value"]):
                return "insufficient_evidence"
        except ValueError:
            return "non_point_value"
        signs.add((level < prior) - (level > prior))
    if len(signs) != 1:
        return "insufficient_evidence"
    return signs.pop() or "unchanged_decision"
