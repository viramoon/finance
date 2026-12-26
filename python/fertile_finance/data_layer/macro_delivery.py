"""One controlled transport boundary for official feeds and reviewed snapshots."""

from collections import Counter
from datetime import UTC, datetime
from pathlib import Path
from tempfile import TemporaryDirectory
from time import time_ns
from urllib.parse import urlsplit
from zipfile import ZipFile, ZipInfo
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

from ..core.atomic_file import create_new
from ..core.macro_event import SECOND, SOURCE, TEXT, check_event, nanos
from ..core.research_plan import check_digest, digest, encode
from .history_storage import directory, private
from .macro_archive import MacroArchive
from .macro_seed import document


def write_seed(path: Path, source: str, rows: list[dict]) -> None:
    """Encode an uncompressed, deterministic single-source macro-seed.v1."""
    if (
        not SOURCE.fullmatch(source)
        or not rows
        or any(row["source"] != source for row in rows)
    ):
        raise ValueError("one licensed macro source required")
    name = f"streams/{source}.jsonl"
    content = b"".join(encode(row) + b"\n" for row in rows)
    first = min(nanos(row["available_ns"]) for row in rows)
    last = max(nanos(row["available_ns"]) for row in rows)
    spec = {
        "source": source,
        "path": name,
        "package": "local-v1",
        "bytes": len(content),
        "rows": len(rows),
        "first_ns": str(first),
        "last_ns": str(last),
        "sha256": digest(content),
        "counts": dict(Counter(row["kind"] for row in rows)),
        "evidence": dict(Counter(row["evidence"] for row in rows)),
        "skipped": {},
    }
    manifest = {
        "schema": "macro-seed.v1",
        "edition": "local-v1",
        "rows": len(rows),
        "streams": {source: spec},
    }
    start, end = (
        datetime.fromtimestamp(t // SECOND, UTC).isoformat() for t in (first, last)
    )
    summary = f"source,package,rows,first_utc,last_utc\n{source},local-v1,{len(rows)},{start},{end}\n"
    directory(path.parent)
    with create_new(path) as output, ZipFile(output, "w") as archive:
        archive.writestr(ZipInfo("manifest.json"), encode(manifest))
        archive.writestr(ZipInfo("sources.csv"), summary.encode())
        archive.writestr(ZipInfo(name), content)


def stage_events(archive: MacroArchive, alias: str, rows: list[dict]) -> dict:
    """Validate and stage locally. Only an explicit publish may contact replicas."""
    source = archive.source(alias)
    with TemporaryDirectory(dir=directory(archive.cache)) as folder:
        path = Path(folder) / "local.zip"
        write_seed(path, source, rows)
        return archive.import_seed(alias, path)


_REQUIRED: frozenset[str] = frozenset(
    "schema source series measure period release_id snapshot_id kind value unit source_ref "
    "publisher captured_ns scheduled_ns evidence_sha256 license review_ref reviewed method".split()
)
_EXTRA_DETAILS = frozenset(
    "issuer issuer_id fiscal_period currency split_basis eps_basis cik lei isin period_start "
    "period_end basis previous_scheduled_ns sample_size source_tz snapshot_version".split()
)


def import_evidence(archive: MacroArchive, alias: str, path: Path) -> dict:
    """Unreviewed search candidates have no import path."""
    source = archive.source(alias)
    data = document(private(path))
    if (
        data.keys() - {"published_ns", "details"} != _REQUIRED
        or data["schema"] != "macro-evidence.v1"
        or data["reviewed"] is not True
        or data["source"] != source
        or data["license"] != archive.license_id(alias)
        or any(
            not isinstance(data[key], str)
            or not TEXT.fullmatch(data[key])
            or not data[key].strip()
            for key in _REQUIRED - {"value", "reviewed"}
        )
    ):
        raise ValueError("unapproved macro evidence")
    check_digest(data["evidence_sha256"])
    ref = urlsplit(data["source_ref"])
    if (
        ref.scheme != "https"
        or not ref.hostname
        or ref.username is not None
        or ref.query
        or ref.fragment
    ):
        raise ValueError("use a stable public reference without credentials")
    kind = data["kind"]
    if kind not in {
        "forecast",
        "retrospective",
        "survey",
        "nowcast",
        "schedule_moved",
        "withdrawn",
        "estimate_missing",
    }:
        raise ValueError("unsupported evidence kind")
    if kind == "forecast" and data["method"] not in {
        "consensus",
        "analyst_consensus",
        "survey_consensus",
        "market_consensus",
        "estimate",
    }:
        raise ValueError(
            "use a separate nowcast or survey for model or institutional evidence"
        )
    gap = kind in {"schedule_moved", "withdrawn", "estimate_missing"}
    if gap != (data["value"] is None):
        raise ValueError("require the original value or an explicit interruption")
    captured, scheduled = nanos(data["captured_ns"]), nanos(data["scheduled_ns"])
    if captured > time_ns() or (kind == "forecast" and captured >= scheduled):
        raise ValueError("late observations cannot be submitted as ex ante forecasts")
    extra = data.get("details", {})
    if not isinstance(extra, dict) or extra.keys() - _EXTRA_DETAILS:
        raise ValueError("invalid review details")
    if "source_tz" in extra:
        try:
            ZoneInfo(extra["source_tz"])
        except (TypeError, ZoneInfoNotFoundError):
            raise ValueError("unknown source timezone") from None
    if "snapshot_version" in extra and (
        not isinstance(extra["snapshot_version"], str)
        or not TEXT.fullmatch(extra["snapshot_version"])
        or not extra["snapshot_version"].strip()
    ):
        raise ValueError("invalid supplier snapshot version")
    if "previous_scheduled_ns" in extra:
        nanos(extra["previous_scheduled_ns"])
    if (
        kind == "schedule_moved"
        and nanos(extra.get("previous_scheduled_ns")) == scheduled
    ):
        raise ValueError("require a changed release schedule")
    details = {
        k: data[k]
        for k in (
            "snapshot_id",
            "source_ref",
            "publisher",
            "captured_ns",
            "scheduled_ns",
            "evidence_sha256",
            "license",
            "review_ref",
            "method",
        )
    }
    details.update(extra, review_schema=data["schema"])
    if "published_ns" in data:
        if nanos(data["published_ns"]) > captured:
            raise ValueError("release evidence is later than capture")
        details["published_ns"] = data["published_ns"]
    if kind == "forecast":
        details.update(
            category="forecast_snapshot",
            formed_ns=data.get("published_ns", data["captured_ns"]),
            formed_basis="published"
            if "published_ns" in data
            else "capture_upper_bound",
        )
    elif kind in {"retrospective", "survey", "nowcast"}:
        details["category"] = kind
    row = {
        k: data[k]
        for k in (
            "source",
            "series",
            "measure",
            "period",
            "release_id",
            "kind",
            "value",
            "unit",
        )
    }
    row.update(
        schema="macro.v1",
        evidence="captured",
        available_ns=data["captured_ns"],
        previous=None,
        details=details,
    )
    check_event(row)
    return stage_events(archive, alias, [row])
