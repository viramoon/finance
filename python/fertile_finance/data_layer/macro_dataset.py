"""Loss-aware projection from authenticated macro.v1 rows to research-dataset.v1."""

from collections.abc import Iterable, Mapping
from typing import Any

from ..core.macro_event import check_event, decimal_value, lane, nanos
from ..core.research_dataset import DatasetContractError, MacroEarningsRecord
from ..core.research_plan import check_digest, digest, encode


def project_archive(
    events: Iterable[Mapping[str, Any]], *, audit: list[dict] | None
) -> list[MacroEarningsRecord]:
    """Assign revision sequence within a complete, pinned archive prefix."""
    unique: dict[str, dict] = {}
    checkpoints: dict[tuple[str, str], str] = {}
    for raw in events:
        event = dict(raw)
        check_event(event, annotated=True)
        for key in ("batch", "checkpoint"):
            check_digest(event[key])
        source = (event["source"], event["license"])
        if checkpoints.setdefault(source, event["checkpoint"]) != event["checkpoint"]:
            raise DatasetContractError(
                "project a single pinned macro checkpoint per source"
            )
        checksum = event["row_sha256"]
        if unique.setdefault(checksum, event) != event:
            raise DatasetContractError("ambiguous macro provenance")
    revisions: dict[tuple[str, str], int] = {}
    result = []
    for row in sorted(
        unique.values(), key=lambda e: (nanos(e["available_ns"]), e["row_sha256"])
    ):
        details = row["details"]
        category = details.get("category", "macro")
        instrument = details.get("instrument_id")
        # A series identifier alone cannot distinguish sources, units or measures.
        stream = [row[k] for k in ("source", "license", "series", "measure", "unit")]
        series_id = "macro-" + digest(encode([*stream, category, instrument]))
        event_id = "event-" + row["row_sha256"]
        receipt = {
            k: row[k]
            for k in (
                "source",
                "series",
                "measure",
                "period",
                "release_id",
                "kind",
                "row_sha256",
                "checkpoint",
                "license",
            )
        }
        receipt.update(event_id=event_id, series_id=series_id)
        reason = None
        value = None
        available = nanos(row["available_ns"])
        release = available
        if row["evidence"] == "captured" and "published_ns" in details:
            release = nanos(details["published_ns"])
        elif row["evidence"] != "published":
            reason = "unknown_release_time"
        # A reviewed withdrawal interrupts forecasts, never actual observations.
        if (
            lane(row) != "observation"
            or row["kind"]
            not in {
                "first",
                "revision",
                "restatement",
                "new_period",
                "archive_baseline",
                "omitted",
                "withdrawn",
                "resumed",
                "decision",
                "inputs_only",
                "display_change",
            }
            or category not in {"macro", "earnings"}
        ):
            reason = "unsupported_kind"
        elif category == "earnings" and not instrument:
            reason = "missing_instrument"
        elif row["value"] is not None:
            try:
                value = decimal_value(row["value"])
            except ValueError:
                reason = "non_point_value"
        if reason:
            if audit is None:
                raise DatasetContractError(
                    f"Macro projection requires an audit: {reason}"
                )
            audit.append({**receipt, "reason": reason})
            continue
        key = (series_id, row["period"])
        seq = revisions[key] = revisions.get(key, 0) + 1
        result.append(
            MacroEarningsRecord(
                event_id=event_id,
                category=category,
                series_id=series_id,
                period=row["period"],
                instrument_id=instrument,
                revision_seq=seq,
                value=value,
                unit=row["unit"],
                release_ts_ns=release,
                first_available_ts_ns=available,
                recorded_ts_ns=nanos(row["recorded_ns"]),
            )
        )
        if audit is not None:
            audit.append({**receipt, "reason": None, "revision_seq": seq})
    return result
