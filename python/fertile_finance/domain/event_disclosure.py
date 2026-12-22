"""The worker uses approved dimensions and numbers, never archive free text."""

import re

from ..core.macro_event import PER_SHARE, check_event, row_digest
from ..core.research_plan import check_digest, digest

_DIMENSION = re.compile(r"[A-Za-z0-9%][A-Za-z0-9_.%+:-]{0,159}")
_COMMON: set[str] = set("category published_ns captured_ns".split())
_NEWS = _COMMON | set("event_id source_tz source_ref symbols revision".split())
_REPORT = _COMMON | set(
    "basis issuer issuer_id lei isin cik fiscal_period currency split_basis "
    "eps_basis period_start period_end scheduled_ns formed_ns evidence_date "
    "vintage_date snapshot_day as_of_date release_date".split()
)
_FILING: set[str] = set("tag taxonomy form filed accepted_at".split())


def _allowed(event: dict) -> set[str]:
    if event["details"].get("category") == "news":
        return _NEWS
    return _REPORT | _FILING if event["evidence"] == "accepted" else _REPORT


def _identifier(text: str):
    if not _DIMENSION.fullmatch(text) or ".." in text:
        raise ValueError("Use a bounded code for projected identifiers")


def check_projected(event: dict):
    """Check direct projections and archive joins at each trust boundary."""
    check_event(event, annotated=True)
    check_digest(event["batch"])
    check_digest(event["checkpoint"])
    for field in ("series", "measure", "period", "release_id"):
        _identifier(event[field])
    if not PER_SHARE.fullmatch(event["unit"]) and event["unit"].lower() not in (
        "basis points",
        "percentage points",
    ):
        _identifier(event["unit"])
    if not re.fullmatch(
        r"[A-Za-z0-9][A-Za-z0-9_.-]{0,159}", event["source_version"]
    ) or not re.fullmatch(r"[a-z0-9][a-z0-9_.-]{0,63}", event["license"]):
        raise ValueError("Unapproved event provenance")
    details = event["details"]
    if set(details) - _allowed(event) - {"archive_sha256"}:
        raise ValueError("Unapproved event details")
    for field, value in details.items():
        if field in {"source_ref", "archive_sha256"}:
            check_digest(value)
        elif field not in {"source_tz", "symbols", "accepted_at"}:
            _identifier(value)
        # check_event validates the zone, symbol list and SEC timestamp.


def project_event(event: dict) -> dict:
    """Keep a locator for the original row when making a smaller derivative."""
    check_event(event, annotated=True)
    if "archive_sha256" in event["details"]:
        raise ValueError("Reserved archive locator")
    details = {
        k: event["details"][k] for k in _allowed(event) & event["details"].keys()
    }
    if "source_ref" in details:
        details["source_ref"] = digest(details["source_ref"].encode())
    if event["details"] != details:
        details["archive_sha256"] = event["row_sha256"]
        event = event | {"details": details}
        event["row_sha256"] = row_digest(event)
    check_projected(event)
    return event
