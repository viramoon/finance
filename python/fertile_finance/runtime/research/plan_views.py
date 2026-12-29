"""Read-only study projections, separate from canonical requests and admission.

These offline writers never submit a plan, touch a broker or change permissions.
"""

from pathlib import Path
import re

from ...core.read_projection import display_text, publish_bytes
from ...core.research_plan import check_digest, check_int, encode
from .dispatch_views import publish_dispatcher_capacity, publish_held_plan

from .study_reviews import (
    publish_sdk_result,
    publish_matrix_result,
    publish_plan_reviews,
    revoke_matrix_result,
    revoke_plan_reviews,
    approved_result,
)

__all__ = [
    "publish_dispatcher_capacity",
    "publish_held_plan",
    "publish_plan_metadata",
    "publish_sdk_result",
    "publish_matrix_result",
    "publish_plan_reviews",
    "revoke_matrix_result",
    "revoke_plan_reviews",
    "approved_result",
]


def publish_plan_metadata(
    research_root: Path,
    plan_digest: str,
    *,
    study_id: str | None = None,
    round_number: int | None = None,
    parent_plan_digest: str | None = None,
    title: str | None = None,
    hypothesis_summary: str | None = None,
) -> Path:
    """Attach an explicit display-only label to an existing canonical plan digest.

    Replacing a label does not replace or even load the signed plan. Orphaned
    labels cannot make a plan visible. The API checks both digests on read.
    """
    key = check_digest(plan_digest)
    fields: dict[str, str | int] = {}
    if study_id is not None or round_number is not None:
        if (
            study_id is None
            or round_number is None
            or not re.fullmatch("[a-z0-9][a-z0-9_-]{0,63}", display_text(study_id, 64))
        ):
            raise ValueError("Expected a study and round together")
        check_int(round_number, low=1, high=999999)
        fields.update(study_id=study_id, round_number=round_number)
    if parent_plan_digest is not None:
        if check_digest(parent_plan_digest) == key:
            raise ValueError("A plan cannot be its own parent")
        fields["parent_plan_digest"] = parent_plan_digest
    if title is not None:
        fields["title"] = display_text(title, 160)
    if hypothesis_summary is not None:
        fields["hypothesis_summary"] = display_text(hypothesis_summary, 512)
    if not fields:
        raise ValueError("Missing study metadata")
    return publish_bytes(
        research_root / "plan-metadata" / f"{key}.json",
        encode({"schema": "study-metadata.v1", "plan_digest": key, **fields}),
        limit=16 * 1024,
    )
