"""Intersect explicit absences in independent, reviewed, licensed coverage reports."""

from datetime import UTC, datetime
from pathlib import Path
import re

from ..core.research_plan import check_digest, digest, encode
from .databento_history import SCHEMAS
from .history_partitions import document
from .history_storage import private

SECOND = 1_000_000_000
SOURCES = ("snapshot", "replica", "local")
MONTHS = "FGHJKMNQUVXZ"


def fields(obj, required: str) -> None:
    if not isinstance(obj, dict) or set(obj) != set(required.split()):
        raise ValueError("unexpected or incomplete historical fields")


def token(value) -> bool:
    return isinstance(value, str) and bool(
        re.fullmatch(r"[a-z0-9][a-z0-9_.-]{0,63}", value)
    )


def instant(value) -> int:
    if type(value) is not int or not 0 < value < 2**63:
        raise ValueError("use exact positive UTC nanoseconds")
    return value


def validate_scope(scope: dict, now: int) -> None:
    fields(scope, "dataset symbol contract_month schema start_ns end_ns")
    symbol, month = scope["symbol"], scope["contract_month"]
    match = re.fullmatch(r"(?:ES|NQ)([HMUZ])([0-9]{1,2})", symbol)
    if (
        scope["dataset"] != "GLBX.MDP3"
        or scope["schema"] not in SCHEMAS
        or not match
        or not re.fullmatch(r"20[0-9]{2}-(03|06|09|12)", month)
        or MONTHS[int(month[-2:]) - 1] != match[1]
        or not month[:4].endswith(match[2])
    ):
        raise ValueError("require one precise GLBX.MDP3 quarterly ES/NQ contract")
    start, end = instant(scope["start_ns"]), instant(scope["end_ns"])
    # A raw symbol may repeat in a subsequent decade. The reviewed definition
    # supplies the actual expiry; a distant contract year must never alias it.
    if not start < end <= now or not (
        datetime.fromtimestamp((end - 1) // SECOND, UTC).strftime("%Y-%m") <= month
        and int(month[:4]) <= datetime.fromtimestamp(start // SECOND, UTC).year + 4
    ):
        raise ValueError("invalid or ambiguous historical window")


def proof(folder: Path, expected: str) -> None:
    raw = private(folder / (check_digest(expected) + ".proof"))
    if not raw.strip() or digest(raw) != expected:
        raise ValueError("historical supporting evidence changed")


def _missing(report: dict, scope: dict) -> list[tuple[int, int]]:
    segments = report["segments"]
    if not isinstance(segments, list):
        raise ValueError("expected reviewed historical segments")
    missing = []
    cursor = scope["start_ns"]
    for row in segments:
        if not isinstance(row, list) or len(row) != 3:
            raise ValueError("invalid historical segment")
        start, end, state = row
        if (
            instant(start) != cursor
            or instant(end) <= start
            or state not in ("missing", "covered", "closed")
        ):
            raise ValueError("gaps, overlaps and unknown coverage require review")
        if state == "missing":
            if missing and missing[-1][1] == start:
                start = missing.pop()[0]
            missing.append((start, end))
        cursor = end
    if cursor != scope["end_ns"]:
        raise ValueError("incomplete historical coverage report")
    return missing


def _intersection(left, right) -> list[tuple[int, int]]:
    result = []
    i = j = 0
    while i < len(left) and j < len(right):
        start, end = max(left[i][0], right[j][0]), min(left[i][1], right[j][1])
        if start < end:
            result.append((start, end))
        if left[i][1] <= right[j][1]:
            i += 1
        else:
            j += 1
    return result


def plan(folder: Path, now: int) -> dict:
    scope = document(private(folder / "scope.json"))
    validate_scope(scope, now)
    gaps = [(scope["start_ns"], scope["end_ns"])]
    reports = {}
    proofs = set()
    for source in SOURCES:
        report = document(private(folder / f"{source}.json"))
        fields(
            report,
            "format source scope license_id reviewed checked_ns expires_ns proof_sha256 segments",
        )
        checked, expires = instant(report["checked_ns"]), instant(report["expires_ns"])
        if (
            report["format"] != "paid-coverage.v1"
            or report["source"] != source
            or report["scope"] != scope
            or not token(report["license_id"])
            or report["reviewed"] is not True
            or not scope["end_ns"] <= checked <= now < expires
            or expires - checked > 86400 * SECOND
        ):
            raise ValueError("require current reviewed coverage for all three sources")
        proof(folder, report["proof_sha256"])
        proofs.add(report["proof_sha256"])
        reports[source] = digest(encode(report))
        gaps = _intersection(gaps, _missing(report, scope))
    if len(proofs) != len(SOURCES):
        raise ValueError("each historical source needs its own supporting evidence")
    requests = [{**scope, "start_ns": start, "end_ns": end} for start, end in gaps]
    return {"reports": reports, "gaps": {digest(encode(r)): r for r in requests}}
