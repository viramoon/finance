"""Deterministic, bounded observations. No plan, result or review authority."""

from collections.abc import Mapping, Sequence
from decimal import Decimal
import logging
from pathlib import Path
import re
from typing import Any

from ...core.object_ref import CatalogIndex, ObjectRef
from ...core.read_projection import display_text, histogram_ticks, publish_bytes
from ...core.research_plan import check_digest, check_int, decode, digest, encode
from ...core.study_v4 import MatrixResultManifestV4, StudyRequestV4
from .publication_access import require_display
from .storage import read_file


TOP_K = 16
OBSERVATIONS = "observations.v1.json"
MAX_OBSERVATION_BYTES = 1024 * 1024
_LOG = logging.getLogger(__name__)


def _exact(value, *, signed=True):
    if not isinstance(value, str) or not re.fullmatch(
        r"-?(?:0|[1-9][0-9]{0,47})(?:[.][0-9]{1,80})?", value
    ):
        raise ValueError("Invalid fixed-point observation")
    text = value
    if text.startswith("-") and (not signed or Decimal(text) == 0):
        raise ValueError("Invalid observation sign")
    return text


def _parameter(plan, grid, key, value):
    if not re.fullmatch("[a-z][a-z0-9_]{0,63}", display_text(key, 64)):
        raise ValueError("Invalid parameter key")
    text = display_text(value, 128)
    if not text.isascii():
        raise ValueError("Expected a plan parameter")
    if key in grid and text in grid[key]:
        return text
    if plan.task_type == "factor_combination_search":
        # Weights refer to the pinned factor order. Sending names would
        # duplicate references and risk silently merging different versions.
        if match := re.fullmatch(r"weight_(0|[1-9][0-9]{0,2})", key):
            if (
                int(match.group(1)) < len(plan.factor_refs)
                and Decimal(_exact(text)).copy_abs() <= 1
            ):
                return text
        elif (
            key == "rebalance_horizon"
            and re.fullmatch("[1-9][0-9]{0,2}", text)
            and int(text) <= 252
        ):
            return text
        elif key in ("shrinkage", "turnover_penalty", "threshold"):
            return _exact(text, signed=False)
    raise ValueError("Unknown parameter or value")


def observations(
    plan: StudyRequestV4,
    source_digest: str,
    *,
    trials: Sequence[Mapping[str, Any]] = (),
    loss_curve: Sequence[Mapping[str, Any]] = (),
) -> dict[str, Any]:
    """Only actually evaluated validation scores. Epochs and tiles are not trials."""
    check_digest(source_digest)
    if len(trials) > plan.search_space.trials or len(loss_curve) > 256:
        raise ValueError("Observation limit exceeded")
    results: dict[int, dict[str, Any]] = {}
    grid = dict(plan.search_space.param_grid)
    for trial in trials:
        if set(trial) != {"trial_index", "score", "parameters"}:
            raise ValueError("Unexpected trial fields")
        number = trial["trial_index"]
        check_int(number, low=1, high=plan.search_space.trials)
        params = trial["parameters"]
        if number in results or not isinstance(params, Mapping) or len(params) > 260:
            raise ValueError("Invalid trial parameters or identity")
        result = _exact(trial["score"])
        metric = plan.objective.primary_metric
        if (metric == "rank_ic" and Decimal(result).copy_abs() > 1) or (
            metric == "validation_huber_loss" and Decimal(result) < 0
        ):
            raise ValueError("Score outside metric range")
        results[number] = dict(
            trial_index=number,
            score=result,
            parameters={k: _parameter(plan, grid, k, v) for k, v in params.items()},
        )
    result_doc: dict[str, Any] = dict(
        schema="study-observations.v1",
        plan_digest=plan.key,
        source_digest=source_digest,
        accepted=sorted(results),
    )
    if results:
        # Two stable orderings keep trial number ascending across ties without
        # applying the active Decimal context to any score, even by negation.
        ordered = sorted(
            (results[k] for k in sorted(results)),
            key=lambda r: Decimal(r["score"]),
            reverse=plan.objective.direction == "maximize",
        )
        result_doc.update(
            top_trials=ordered[:TOP_K],
            trial_score_histogram=histogram_ticks(
                [row["score"] for row in ordered],
                max_scale=80,
                unit_range=plan.objective.primary_metric == "rank_ic",
            ),
        )
    if loss_curve:
        if plan.task_type != "deep_learning_factor":
            raise ValueError("Unexpected training history")
        points = []
        for row in loss_curve:
            if (
                not {"epoch", "train_loss"}
                <= set(row)
                <= {"epoch", "train_loss", "validation_loss"}
            ):
                raise ValueError("Unexpected training fields")
            check_int(
                row["epoch"], low=(points[-1]["epoch"] + 1 if points else 1), high=256
            )
            point = dict(
                epoch=row["epoch"], train_loss=_exact(row["train_loss"], signed=False)
            )
            if row.get("validation_loss") is not None:
                point["validation_loss"] = _exact(row["validation_loss"], signed=False)
            points.append(point)
        result_doc["loss_curve"] = points
        if not results:
            # The SDK train-and-emit kernel returns exactly one fitted model,
            # regardless of the maximum search budget in the request.
            result_doc["accepted"] = [1]
    if not results and not loss_curve:
        raise ValueError("Missing observed trials or epoch history")
    if len(encode(result_doc)) > MAX_OBSERVATION_BYTES:
        raise ValueError("Oversized observation summary")
    return result_doc


def sdk_observations(
    run_dir: Path, request: StudyRequestV4, result: MatrixResultManifestV4
) -> dict[str, Any]:
    source = encode(result.to_dict())
    if read_file(run_dir / "result_manifest.json", 65536) != source:
        raise ValueError("Result changed after execution")
    raw = read_file(run_dir / "trials.json", 32 * 1024 * 1024)
    records = decode(raw)
    if not isinstance(records, list):
        raise ValueError("Invalid study records")
    trials = []
    curve = []
    if request.task_type == "factor_mining":
        for row in records:
            if row["primary_metric"] != result.primary_metric_name:
                raise ValueError("Objective changed")
            if row["primary_value"] is not None:
                trials.append(
                    dict(
                        trial_index=row["trial_index"],
                        score=row["primary_value"],
                        parameters=row["parameters"],
                    )
                )
    elif request.task_type == "factor_combination_search":
        for row in records:
            if not row["constraints_satisfied"] or row["val_objective_value"] is None:
                continue
            params = {
                k: str(v) if type(v) is int else v
                for k, v in row["strategy_params"].items()
            }
            if len(row["weights"]) != len(request.factor_refs):
                raise ValueError("Factor axis changed")
            for index, ref in enumerate(request.factor_refs):
                weight = row["weights"][index]
                if row["weights_by_factor"].get(ref.id) != weight:
                    raise ValueError("Factor weight changed")
                params[f"weight_{index}"] = weight
            check_int(row["trial_index"], low=0, high=request.search_space.trials - 1)
            trials.append(
                dict(
                    trial_index=row["trial_index"] + 1,
                    score=row["val_objective_value"],
                    parameters=params,
                )
            )
    elif request.task_type == "deep_learning_factor":
        curve = [
            dict(
                epoch=r["epoch"],
                train_loss=r["train_loss"],
                validation_loss=r["val_loss"],
            )
            for r in records
        ]
    return {
        **observations(request, digest(source), trials=trials, loss_curve=curve),
        "raw_digest": digest(raw),
    }


def record_sdk_observations(
    run_dir: Path,
    request: StudyRequestV4,
    result: MatrixResultManifestV4,
    catalog: CatalogIndex,
    now: int,
    run_ref: ObjectRef,
) -> None:
    """Store a candidate locally after execution, without any display approval."""
    if request.task_type == "factor_correlation":
        return
    try:
        result.validate_against(request)
        for ref in (run_ref, *request.all_input_refs(), *result.emitted_refs):
            require_display(catalog, ref, now * 10**9)
        summary = sdk_observations(run_dir, request, result)
        publish_bytes(
            run_dir / OBSERVATIONS, encode(summary), limit=MAX_OBSERVATION_BYTES
        )
    except Exception:
        # Optional display work must never change the completed run or its
        # controller accounting. Do not copy a supplier's error into a log.
        _LOG.warning("Verified study observations unavailable for display")
