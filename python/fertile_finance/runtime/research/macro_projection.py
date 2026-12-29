"""Join reviewed market marks to a committed macro checkpoint, off the worker."""

from hashlib import sha256
from pathlib import Path

from ...core.macro_event import visible_time
from ...domain.decision_window import decision_history
from ...domain.event_disclosure import project_event
from ...core.research_plan import MAX_RECORD, check_digest, digest, encode
from ...core.study_evidence import (
    EvidenceRequest,
    MAX_SLICES,
    SLICE_BYTES,
    load_request,
    timestamp,
)
from .event_inputs import _projection_rows
from .storage import external, read_file


def _request(spec: Path) -> EvidenceRequest:
    data = read_file(external(spec), 16384, private=True)
    request = load_request(data, digest(data))
    if not isinstance(request, EvidenceRequest) or request.snapshot != "0" * 64:
        raise ValueError("Use the reviewed pre-projection declaration")
    return request


def review(spec: Path, records: Path, expected: str) -> dict:
    """Describe the proposed grant without granting any of its rights."""
    r = _request(spec)
    count = sum(1 for _ in _projection_rows(external(records), check_digest(expected)))
    return {
        "design": r.design,
        "input_sha256": expected,
        "observations": count,
        "expires_at": r.expires_at,
    }


def join(row: dict, r: EvidenceRequest, read, checkpoint: str) -> dict:
    # The tape names the particular announcement and its market window.
    # It can supply neither a belief nor a realised fundamental value.
    if set(row) != {
        "source_id",
        "instrument",
        "decision_ns",
        "through_ns",
        "settled_ns",
        "benchmark",
        "ref",
        "series",
        "measure",
        "period",
        "event_sha256",
        "observation",
    }:
        raise ValueError("Unexpected market tape fields")
    if row["source_id"] != r.source_id or row["instrument"] != r.instrument:
        raise ValueError("Tape is for a different mapping")
    decision = timestamp(row["decision_ns"])
    if decision > timestamp(r.as_of_ns) or any(
        not isinstance(row[k], str) or not 0 < len(row[k]) <= 512
        for k in ("series", "measure", "period")
    ):
        raise ValueError("Use a bounded, specific event identity")
    anchor = check_digest(row["event_sha256"])
    x = row["observation"]
    news = r.category == "news"
    if not isinstance(x, dict) or set(x) != (
        {"entry_ns", "prediction", "entry", "exit"} if news else {"marks"}
    ):
        raise ValueError("Use an approved tape without macro values")
    rows = []
    match = []
    size = 0
    for event in read(
        r.source_id,
        cutoff_ns=row["decision_ns"],
        visibility=r.visibility,
        series=row["series"],
        measure=row["measure"],
        period=row["period"],
        checkpoint=checkpoint,
        latest=news,
    ):
        if (event["details"].get("category") == "news") != news:
            continue
        if event["checkpoint"] != checkpoint:
            raise PermissionError("Do not distribute a different generation")
        projected = project_event(event)
        size += len(encode(projected))
        if size > MAX_RECORD:
            raise ValueError("Project one smaller event history")
        rows.append(projected)
        if event["row_sha256"] == anchor:
            match.append(event)
    if len(match) != 1 or visible_time(match[0], r.visibility) != decision:
        raise ValueError("The requested event was not visible at the decision")
    trigger = match[0]
    if news:
        if sum(visible_time(e, r.visibility) == decision for e in rows) != 1:
            raise ValueError("Resolve simultaneous news revisions")
        observation = x | {"event": project_event(trigger)}
    elif r.template == "decision-window-v1":
        # Check the announcement roster on the pinned publication clock.
        # decision_history applies the requested visibility to each actual value.
        history = read(
            r.source_id,
            cutoff_ns=row["decision_ns"],
            visibility="public",
            series=row["series"],
            checkpoint=checkpoint,
            latest=False,
        )
        observations = decision_history(history, trigger, r.visibility)
        if any(e["checkpoint"] != checkpoint for e in observations):
            raise PermissionError("Unapproved decision evidence")
        observation = (
            x | {"events": [project_event(e) for e in observations]}
            if observations
            else {"gap": "insufficient_evidence"}
        )
    else:
        if trigger["kind"] != "first" or trigger["evidence"] != "published":
            raise ValueError("Only a verified first release can trigger a surprise")
        observation = x | {"events": rows}
    return {
        **{
            k: row[k]
            for k in (
                "source_id",
                "instrument",
                "decision_ns",
                "through_ns",
                "settled_ns",
                "benchmark",
            )
        },
        # The approved tie order must not change with a new checkpoint. Each
        # observation already carries its immutable checkpoint and row digests.
        "ref": check_digest(row["ref"]),
        "available_ns": trigger["available_ns"],
        "recorded_ns": trigger["recorded_ns"],
        "observation": observation,
    }


def macro_input(
    *,
    spec: Path,
    tape: Path,
    tape_sha256: str,
    config: Path,
    checkpoint: str,
    output: Path,
):
    from ...data_layer.macro_archive import MacroArchive
    from ..macro import output as new_output

    r = _request(spec)
    if r.category not in ("macro", "earnings", "news"):
        raise ValueError("Expected a macro or news template")
    archive = MacroArchive(external(config))
    if external(output).is_relative_to(archive.cache):
        raise ValueError("Keep market projections outside the history archive")
    evidence = archive.verify(r.source_id, checkpoint=check_digest(checkpoint))
    if evidence["checkpoint"] != checkpoint or evidence["replicas"] != 2:
        raise ValueError("Review a replicated checkpoint first")
    h = sha256()
    total = count = 0
    previous = (-1, "")
    announcements = set()
    with new_output(output, authorize=lambda: archive.source(r.source_id)) as stream:
        for item in _projection_rows(external(tape), check_digest(tape_sha256)):
            position = timestamp(item["decision_ns"]), check_digest(item["ref"])
            if position <= previous:
                raise ValueError("Approve a strictly ordered tape")
            previous = position
            projected = join(item, r, archive.read, checkpoint)
            if r.template == "decision-window-v1":
                key = item["series"], projected["available_ns"]
                if key in announcements:
                    raise ValueError("Duplicate policy announcement tape")
                announcements.add(key)
            line = encode(projected) + b"\n"
            total += len(line)
            if len(line) > MAX_RECORD or total > 2 * MAX_SLICES * SLICE_BYTES:
                raise ValueError("Market projection too large")
            count += 1
            h.update(line)
            stream.write(line)
        if not count:
            raise ValueError("Empty tape")
    return {
        "design": r.design,
        "input_sha256": h.hexdigest(),
        "checkpoint": checkpoint,
        "observations": count,
    }
