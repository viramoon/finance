"""Study metrics and receipt validation shared by the evaluator and the isolated worker."""

from collections.abc import Callable
from decimal import Decimal, localcontext
import re

from ..core.research_decimal import RESEARCH_CONTEXT
from ..core.research_plan import check_int
from ..core.study_evidence import EvidencePlan
from ..data_layer.event_projection import Reader, label_limit, read_rows, check_split
from .event_windows import EXCLUSIONS, GROUPS, Window, observation


def preflight(
    plan: EvidencePlan,
    manifest: bytes,
    read: Reader,
    train: int,
    validation: int,
    *,
    final: bool = False,
    check: Callable[[], None] | None = None,
):
    """Validate one authorized partition without accumulating any statistics."""
    check_split(plan, manifest, read, train, validation, final=final)
    with localcontext(RESEARCH_CONTEXT):
        for i, (day, row) in enumerate(read_rows(plan, manifest, read, final=final)):
            if check and i % 256 == 0:
                check()
            phase = (
                "out_of_sample"
                if final
                else ("train" if day <= plan.train_end else "validation")
            )
            observation(plan, row, label_limit(plan, phase))


def evaluate_events(
    plan: EvidencePlan,
    manifest: bytes,
    read: Reader,
    lag: int,
    frozen: list[str] | None,
    *,
    check: Callable[[], None] | None = None,
) -> dict:
    if lag not in plan.lookbacks or (
        frozen is not None and frozen != [str(lag), plan.design]
    ):
        raise ValueError("Stale event selection")
    with localcontext(RESEARCH_CONTEXT):
        final = frozen is not None
        parts = ("out_of_sample",) if final else ("train", "validation")
        windows = {name: Window(lag) for name in parts}
        boundaries = {phase: label_limit(plan, phase) for phase in parts}
        for i, (day, row) in enumerate(read_rows(plan, manifest, read, final=final)):
            if check and i % 256 == 0:
                check()
            phase = (
                "out_of_sample"
                if final
                else ("train" if day <= plan.train_end else "validation")
            )
            paired = observation(plan, row, boundaries[phase])
            windows[phase].add(int(row["decision_ns"]), int(row["through_ns"]), paired)
        result: dict = {name: window.result() for name, window in windows.items()}
        if not final:
            result["weights"] = [str(lag), plan.design]
        return result


def _metric(text, *, unit: bool = False, rate: bool = False):
    if not isinstance(text, str) or not re.fullmatch(
        r"-?(?:0|[1-9][0-9]{0,39})(?:\.[0-9]{1,40})?(?:E[+-]?[0-9]{1,3})?", text
    ):
        raise ValueError("Expected a bounded decimal metric")
    value = Decimal(text)
    if (
        len(value.as_tuple().digits) > 34
        or (unit and abs(value) > 1)
        or (rate and not 0 <= value <= 1)
    ):
        raise ValueError("Invalid event metric")


def validate_result(plan: EvidencePlan, result: dict, lag: int, *, final: bool):
    """Reject unknown fields and inconsistent counts before entering search."""
    expected = {"out_of_sample"} if final else {"weights", "train", "validation"}
    if (
        not isinstance(result, dict)
        or set(result) != expected
        or (not final and result["weights"] != [str(lag), plan.design])
    ):
        raise ValueError("Invalid event receipt")
    for phase in expected - {"weights"}:
        item = result[phase]
        if not isinstance(item, dict) or set(item) != {
            "evaluated",
            "excluded",
            "overlapping",
            "joint_misses",
            "brier",
            "baseline_brier",
            "hit_rate",
            "baseline_rate",
            "mean_net_return",
            "score",
            "groups",
            "reasons",
        }:
            raise ValueError("Invalid event statistics")
        n = item["evaluated"]
        check_int(n, low=0, high=1_000_000)
        check_int(item["excluded"], low=0, high=1_000_000 - n)
        check_int(item["overlapping"], low=0, high=item["excluded"])
        check_int(item["joint_misses"], low=0, high=n)
        for key, allowed in (
            ("groups", GROUPS[plan.scope.category]),
            ("reasons", EXCLUSIONS),
        ):
            groups = item[key]
            if not isinstance(groups, dict) or not set(groups) <= allowed:
                raise ValueError("Invalid group dimensions")
        for count in item["reasons"].values():
            check_int(count, low=1, high=item["excluded"])
        if (
            sum(item["reasons"].values()) != item["excluded"]
            or item["reasons"].get("overlap", 0) != item["overlapping"]
        ):
            raise ValueError("Exclusions disagree")
        for group in item["groups"].values():
            if not isinstance(group, list) or len(group) != 3:
                raise ValueError("Invalid group")
            check_int(group[0], low=1, high=n)
            for count in group[1:]:
                check_int(count, low=0, high=group[0])
        if sum(g[0] for g in item["groups"].values()) != n or not n + item["excluded"]:
            raise ValueError("Group count mismatch")
        hits, ref = (sum(g[i] for g in item["groups"].values()) for i in (1, 2))
        if not max(0, n - hits - ref) <= item["joint_misses"] <= n - max(hits, ref):
            raise ValueError("Impossible joint miss count")
        priced = plan.scope.category not in ("prediction", "drawdown")
        for k in ("brier", "baseline_brier"):
            if n and plan.scope.baseline == "matched-probability-v1":
                _metric(item[k], rate=True)
            elif item[k] is not None:
                raise ValueError("Unexpected probability score")
        if (item["mean_net_return"] is not None) != (priced and n > 0):
            raise ValueError("Unexpected return statistic")
        with localcontext(RESEARCH_CONTEXT):
            for i, key in enumerate(("hit_rate", "baseline_rate"), 1):
                if n:
                    _metric(item[key], rate=True)
                    if (
                        Decimal(item[key])
                        != Decimal(sum(g[i] for g in item["groups"].values())) / n
                    ):
                        raise ValueError("Group hit count mismatch")
                elif item[key] is not None:
                    raise ValueError("Undefined rates")
            if n >= lag:
                _metric(item["score"], unit=True)
            elif item["score"] is not None:
                raise ValueError("Insufficient rolling observations")
            if item["mean_net_return"] is not None:
                _metric(item["mean_net_return"])


def validation_score(result: dict) -> str | None:
    validation = result["validation"]
    return validation["score"] if "score" in validation else validation["rank_ic_1"]


def best_event(candidates: list[dict]) -> dict:
    valid = [
        trial for trial in candidates if validation_score(trial["result"]) is not None
    ]
    if not valid:
        raise ValueError("Insufficient independent events")
    return max(
        valid,
        key=lambda item: (Decimal(item["result"]["validation"]["score"]), -item["lag"]),
    )
