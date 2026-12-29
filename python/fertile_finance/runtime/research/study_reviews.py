"""Offline, operator-only display approval for existing verified studies.

No transport is opened. The API checks the current development catalog again.
A result, its display approval and the independent disposition history have
distinct commitments. Replacing one cannot transfer approval to another.
"""

from collections.abc import Mapping, Sequence
from decimal import Context, Decimal, ROUND_HALF_EVEN
import fcntl
import os
from pathlib import Path
from typing import Any

from ...core.object_ref import CatalogIndex, ObjectRef
from ...core.read_projection import publish_bytes
from ...core.research_plan import check_digest, check_int, decode, digest, encode
from ...core.study_v4 import MatrixResultManifestV4, StudyRequestV4
from .dispatch_views import _private, _read
from .publication_access import require_display
from .storage import read_file
from .study_observations import (
    MAX_OBSERVATION_BYTES,
    OBSERVATIONS,
    observations,
    sdk_observations,
)


FINDINGS = "plan-findings"
REVIEWS = "plan-reviews"
MAX_RECORD = 2 * 1024 * 1024
DISPOSITIONS = frozenset(
    {
        "pending_review",
        "adopted_to_validation",
        "rejected_counterexample",
        "deflated_below_threshold",
    }
)


def _ledger(root: Path, family: str, key: str) -> tuple[dict, dict]:
    pointer = _read(root / family / f"{check_digest(key)}.json", 4096)
    if not pointer:
        return {}, {}
    if (
        pointer.get("schema") != "study-pointer.v1"
        or pointer.get("plan_digest") != key
        or pointer.get("family") != family
    ):
        raise ValueError("Unrelated evidence")
    sha = check_digest(pointer["entry_sha256"])
    doc = _read(root / (family + "-records") / f"{sha}.json", MAX_RECORD)
    if digest(encode(doc)) != sha or doc.get("plan_digest") != key:
        raise ValueError("Corrupt study publication")
    return pointer, doc


def _append(root: Path, family: str, key: str, doc: dict) -> Path:
    pointer, previous = _ledger(root, family, key)
    # The previous digest gives a total order even when a withdrawal
    # follows the approval in the same UTC second.
    if previous and previous["recorded_at"] > doc["recorded_at"]:
        raise ValueError("Recorded time cannot go backwards")
    raw = encode({**doc, "previous_sha256": pointer.get("entry_sha256")})
    sha = digest(raw)
    publish_bytes(
        root / (family + "-records") / f"{sha}.json",
        raw,
        limit=MAX_RECORD,
        immutable=True,
    )
    return publish_bytes(
        root / family / f"{key}.json",
        encode(
            dict(
                schema="study-pointer.v1",
                family=family,
                plan_digest=key,
                entry_sha256=sha,
            )
        ),
        limit=4096,
    )


def _result(request: StudyRequestV4, raw: Mapping[str, Any]) -> MatrixResultManifestV4:
    result = MatrixResultManifestV4(
        **{
            **raw,
            "emitted_refs": tuple(ObjectRef.from_dict(r) for r in raw["emitted_refs"]),
        }
    )
    result.validate_against(request)
    if result.to_dict() != raw:
        raise ValueError("Result does not round trip")
    return result


def _bound(
    request: StudyRequestV4, result: MatrixResultManifestV4, expected: str
) -> str:
    result.validate_against(request)
    if len(set(result.emitted_refs)) != len(result.emitted_refs):
        raise ValueError("Duplicate emitted object")
    raw = encode(result.to_dict())
    if digest(raw) != check_digest(expected):
        raise ValueError("Result digest mismatch")
    return raw.decode("ascii")


def _validate_result_measurements(result, summary, source):
    """A review must never bind a selected metric from another search."""
    primary = Decimal(result.primary_metric_value)
    rounding = Context(prec=144, rounding=ROUND_HALF_EVEN)

    def selected(text):
        score = Decimal(text)
        return score == primary or (
            source == "sdk"
            and score.quantize(Decimal("0.000000000001"), context=rounding) == primary
        )

    top = summary.get("top_trials")
    if top and not selected(top[0]["score"]):
        raise ValueError("Selected score differs from the result")
    if source == "sdk" and not top and summary["accepted"] != [1]:
        raise ValueError("Epochs cannot count as additional trials")
    validation = [
        r["validation_loss"]
        for r in summary.get("loss_curve", ())
        if "validation_loss" in r
    ]
    if validation and not any(selected(v) for v in validation):
        raise ValueError("Selected epoch differs from the result")


def _approve(
    root: Path,
    request: StudyRequestV4,
    result: MatrixResultManifestV4,
    *,
    catalog: CatalogIndex,
    summary: dict[str, Any],
    source: str,
    expected_result_digest: str,
    approved_at: int,
    verdict: str,
    run_ref: ObjectRef | None = None,
    stages: Mapping[str, int] | None = None,
) -> Path:
    check_int(approved_at, low=1, high=9_223_372_036)
    manifest = _bound(request, result, expected_result_digest)
    if (
        (request.is_synthetic and verdict != "simulation")
        or (
            not request.is_synthetic
            and verdict not in ("inconclusive", "rejected", "candidate_verified")
        )
        or summary.get("schema") != "study-observations.v1"
        or summary.get("plan_digest") != request.key
        or not summary.get("accepted")
        or not (summary.get("trial_score_histogram") or summary.get("loss_curve"))
    ):
        raise ValueError("Incomplete or inconsistent verification")
    _validate_result_measurements(result, summary, source)
    if stages:
        prior = 1
        remaining = set(stages)
        for key in ("registered", "published", "claimed", "verified_complete"):
            if key in stages:
                check_int(stages[key], low=prior, high=approved_at)
                prior = stages[key]
                remaining.remove(key)
        if remaining:
            raise ValueError("Unrecognised controller stage")
    if source != "dispatcher" and summary["source_digest"] != expected_result_digest:
        raise ValueError("Observations belong to another result")
    for ref in (*request.all_input_refs(), *result.emitted_refs):
        require_display(catalog, ref, approved_at * 10**9)
    if run_ref is not None:
        plan_ref = ObjectRef(
            "study_plan",
            f"plans/{request.research_id}/{request.request_id}",
            request.version,
            "sha256:" + request.key,
        )
        run = require_display(catalog, run_ref, approved_at * 10**9)
        if (
            run_ref.kind != "study_run"
            or run_ref.hex_digest != expected_result_digest
            or plan_ref not in run.dependencies
            or tuple(result.emitted_refs) != run.outputs
        ):
            raise ValueError("Unlinked study run")
        require_display(catalog, plan_ref, approved_at * 10**9)
    doc = dict(
        schema="study-finding.v1",
        plan_digest=request.key,
        recorded_at=approved_at,
        source=source,
        run_ref=run_ref.to_dict() if run_ref else None,
        report_sha256=expected_result_digest,
        canonical=request.canonical_json,
        manifest=manifest,
        observations=summary,
        stage_timestamps=stages or {},
        verdict=verdict,
        revoked=False,
    )
    with _private(root / FINDINGS):
        return _append(root, FINDINGS, request.key, doc)


def _workspace_record(workspace: Path, plan_digest: str):
    if (
        not workspace.is_absolute()
        or ".." in workspace.parts
        or any(item.is_symlink() for item in (workspace, *workspace.parents))
    ):
        raise ValueError("Unsafe controller workspace")

    def load(name):
        path = workspace / name
        if any(p.is_symlink() for p in path.parents):
            raise ValueError("Unexpected workspace alias")
        return decode(read_file(path, 16 * 1024 * 1024, private=True))

    queue = load("queue/plans_queue.v1.json")
    if queue["schema"] != "research-agent-queue.v1":
        raise ValueError("Unknown controller workspace")
    record = queue["plans"].get(check_digest(plan_digest))
    if (
        not record
        or record["digest"] != plan_digest
        or record.get("lifecycle_stage") != "verified_complete"
        or record.get("ephemeral_cleaned_verified") is not True
        or record.get("running_attempt") is not None
    ):
        raise ValueError("No verified controller result")
    request = StudyRequestV4.load(encode(record["canonical_plan"]), plan_digest)
    result = _result(request, record["result_manifest"])
    catalog = CatalogIndex.from_manifest_dict(load("catalog/object_catalog.v1.json"))
    if (
        ObjectRef.from_dict(record["plan_object_ref"])
        != ObjectRef(
            "study_plan",
            f"plans/{request.research_id}/{request.request_id}",
            request.version,
            "sha256:" + plan_digest,
        )
        or result.completed_shards != record["completed_shards"]
        or result.total_shards != record["total_shards"]
    ):
        raise ValueError("Unrelated controller request")
    run = workspace / "objects" / "runs" / plan_digest
    if any(p.is_symlink() for p in (run, *run.parents)):
        raise ValueError("Unexpected run alias")
    summary = _read(run / OBSERVATIONS, MAX_OBSERVATION_BYTES)
    if encode(summary) != encode(sdk_observations(run, request, result)):
        raise ValueError("Trial or result changed after verification")
    return record, request, result, catalog, summary


def publish_sdk_result(
    research_root: Path,
    workspace: Path,
    plan_digest: str,
    *,
    expected_result_digest: str,
    approved_at: int,
    verdict: str,
) -> tuple[StudyRequestV4, MatrixResultManifestV4]:
    """Approve an existing, exact SDK run without creating or changing a task."""
    fd = os.open(workspace, os.O_NOFOLLOW | os.O_DIRECTORY)
    try:
        fcntl.flock(fd, fcntl.LOCK_SH)
        record, request, result, catalog, summary = _workspace_record(
            workspace, plan_digest
        )
        _approve(
            research_root,
            request,
            result,
            catalog=catalog,
            summary=summary,
            source="sdk",
            run_ref=ObjectRef.from_dict(record["study_run_ref"]),
            stages=record.get("stage_timestamps"),
            expected_result_digest=expected_result_digest,
            approved_at=approved_at,
            verdict=verdict,
        )
        return request, result
    finally:
        os.close(fd)


def publish_matrix_result(
    research_root: Path,
    request: StudyRequestV4,
    result: MatrixResultManifestV4,
    *,
    catalog: CatalogIndex,
    expected_result_digest: str,
    approved_at: int,
    verdict: str,
    trials: Sequence[Mapping[str, Any]] = (),
    loss_curve: Sequence[Mapping[str, Any]] = (),
    controller_views_root: Path | None = None,
) -> Path:
    """Attach independently verified evidence to an existing registered or hosted result.

    The controller's dispatch-report.v1 is not a MatrixResultManifestV4.
    An offline reviewer must provide the latter and verify its emitted objects.
    """
    _bound(request, result, expected_result_digest)
    if controller_views_root is None:
        source = "registry"
        summary = observations(
            request, expected_result_digest, trials=trials, loss_curve=loss_curve
        )
    else:
        if trials or loss_curve:
            raise ValueError("Controller observations must be read from the controller")
        source = "dispatcher"
        name = f"{request.key}.json"
        view = _read(controller_views_root / "plan-views" / name)
        summary = _read(
            controller_views_root / "trial-evidence" / name, MAX_OBSERVATION_BYTES
        )
        if (
            view.get("status") not in ("computation_verified", "simulation_complete")
            or view.get("withheld") is not False
            or view.get("canonical") != request.canonical_json
            or view.get("completed_shards") != result.completed_shards
            or view.get("observation_digest") != digest(encode(summary))
            or view.get("dispatch_digest") != summary.get("source_digest")
            or not any(
                ref.kind == "model_artifact"
                and ref.hex_digest == summary.get("model_digest")
                for ref in result.emitted_refs
            )
            or not summary.get("top_trials")
            or summary["top_trials"][0]["score"] != result.primary_metric_value
        ):
            raise ValueError("Unverified controller observations")
    return _approve(
        research_root,
        request,
        result,
        catalog=catalog,
        summary=summary,
        source=source,
        expected_result_digest=expected_result_digest,
        approved_at=approved_at,
        verdict=verdict,
    )


def _approved(root, request, result):
    pointer, doc = _ledger(root, FINDINGS, request.key)
    if (
        not doc
        or doc.get("revoked") is not False
        or doc.get("canonical") != request.canonical_json
        or _bound(request, result, doc["report_sha256"]) != doc.get("manifest")
    ):
        raise ValueError("Result is not approved for display")
    return pointer["entry_sha256"], doc


def revoke_matrix_result(
    research_root: Path,
    request: StudyRequestV4,
    result: MatrixResultManifestV4,
    *,
    reviewed_at: int,
) -> Path:
    check_int(reviewed_at, low=1, high=9_223_372_036)
    with _private(research_root / FINDINGS):
        _, doc = _approved(research_root, request, result)
        return _append(
            research_root,
            FINDINGS,
            request.key,
            dict(
                schema="study-finding.v1",
                plan_digest=request.key,
                recorded_at=reviewed_at,
                report_sha256=doc["report_sha256"],
                revoked=True,
            ),
        )


def _review(research_root, request, result, dispositions, reviewed_at, revoked):
    check_int(reviewed_at, low=1, high=9_223_372_036)
    if not revoked and not dispositions:
        raise ValueError("Missing independent review")
    rows = []
    for ref, status in sorted(
        dispositions.items(), key=lambda item: item[0].sort_key()
    ):
        if ref not in result.emitted_refs or status not in DISPOSITIONS:
            raise ValueError("Unrelated or unknown disposition")
        rows.append(
            dict(
                object_ref={**ref.to_dict(), "version": ref.version_key},
                status=status,
                reviewed_at=reviewed_at,
            )
        )
    with _private(research_root / FINDINGS), _private(research_root / REVIEWS):
        finding, doc = _approved(research_root, request, result)
        if reviewed_at < doc["recorded_at"]:
            raise ValueError("A review cannot precede the result")
        return _append(
            research_root,
            REVIEWS,
            request.key,
            dict(
                schema="study-review.v1",
                plan_digest=request.key,
                report_sha256=doc["report_sha256"],
                finding_sha256=finding,
                recorded_at=reviewed_at,
                revoked=revoked,
                dispositions=rows,
            ),
        )


def publish_plan_reviews(
    research_root: Path,
    request: StudyRequestV4,
    result: MatrixResultManifestV4,
    *,
    dispositions: Mapping[ObjectRef, str],
    reviewed_at: int,
) -> Path:
    """Record explicit decisions only for objects emitted by this exact approved result."""
    return _review(research_root, request, result, dispositions, reviewed_at, False)


def revoke_plan_reviews(
    research_root: Path,
    request: StudyRequestV4,
    result: MatrixResultManifestV4,
    *,
    reviewed_at: int,
) -> Path:
    return _review(research_root, request, result, {}, reviewed_at, True)


def approved_result(research_root: Path, plan_digest: str, expected_result_digest: str):
    """Load the exact existing approved result for an operator review or withdrawal."""
    _, doc = _ledger(research_root, FINDINGS, check_digest(plan_digest))
    if (
        not doc
        or doc["revoked"]
        or doc["report_sha256"] != check_digest(expected_result_digest)
    ):
        raise ValueError("Missing or changed approval")
    request = StudyRequestV4.load(doc["canonical"].encode("ascii"), plan_digest)
    result = _result(request, decode(doc["manifest"].encode("ascii")))
    _bound(request, result, expected_result_digest)
    return request, result
