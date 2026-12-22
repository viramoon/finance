"""Offline synthetic diagnostics. Never consumes a live study, grant or account."""

import argparse
from collections.abc import Sequence
from decimal import Decimal, localcontext
from statistics import mean
import time

from ...core.research_decimal import RESEARCH_CONTEXT
from ...core.research_plan import check_int, digest, encode
from ...domain.research_search import (
    METHODS,
    SEARCH_VERSION,
    freeze_round,
    selection_diagnostics,
)
from ...domain.research_search_audit import audit_validation
from .publish import prepare

_SPACE = tuple(range(2, 66))
_SEEDS = (7, 19, 43, 71, 101)
_PEAKS = {"smooth_left": _SPACE[0], "smooth_middle": 31, "smooth_right": _SPACE[-1]}
_CASES = (*_PEAKS, "isolated", "flat", "flat_noise", "regime_shift", "undefined")


def _surface(case: str, seed: int, lag: int, *, shifted: bool) -> Decimal | None:
    if case == "undefined":
        return None
    if case == "flat":
        return Decimal(0)
    if case == "flat_noise":
        # Common random numbers across methods, fresh noise for transfer.
        word = int(digest(encode(["noise", seed, lag, shifted]))[:8], 16)
        return Decimal(word % 2001 - 1000) / 100_000
    if case == "isolated":
        return (
            Decimal(1)
            if lag == 37
            else Decimal("0.5") - Decimal((lag - 18) ** 2) / 4096
        )
    if case == "regime_shift":
        peak = 57 if shifted else 9
    else:
        peak = _PEAKS[case]
    return 1 - Decimal((lag - peak) ** 2) / 4096


def _gap(case: str, seed: int, score: Decimal, shifted: bool) -> dict:
    # The oracle runs after selection. No optimizer can inspect its values.
    values = [_surface(case, seed, lag, shifted=shifted) for lag in _SPACE]
    best = max(value for value in values if value is not None)
    return {"selected": str(score), "gap": str(best - score)}


def _trial(case: str, method: str, seed: int, budget: int, batch_size: int) -> dict:
    context = digest(encode(["synthetic-v1", case, seed]))
    scores: dict[int, str | None] = {}
    rounds = []
    while len(scores) < budget:
        batch = freeze_round(
            _SPACE,
            context=context,
            method=method,
            seed=seed,
            budget=budget,
            batch_size=batch_size,
            scores=scores,
        )
        rounds.append({"proposal": batch.key, "candidates": batch.candidates})
        for lag in batch.candidates:
            value = _surface(case, seed, lag, shifted=False)
            scores[lag] = None if value is None else str(value)

    diagnostics = selection_diagnostics(_SPACE, scores)
    chosen = diagnostics["best_lag"]
    transfer = None
    validation = None
    if chosen is not None:
        shifted = _surface(case, seed, chosen, shifted=True)
        if shifted is None:
            raise ValueError("No transfer score for selected lag")
        validation = _gap(case, seed, Decimal(diagnostics["best_score"]), False)
        transfer = _gap(case, seed, shifted, True)
    return {
        "case": case,
        "seed": seed,
        "method": method,
        "rounds": rounds,
        "observations": list(scores.items()),
        "search_evaluations": len(scores),
        "transfer_evaluations": int(chosen is not None),
        "oracle_evaluations": 2 * len(_SPACE) if chosen is not None else 0,
        "status": "undefined" if chosen is None else "evaluated",
        "validation": validation,
        "transfer": transfer,
        **diagnostics,
    }


def _summary(trials: list[dict]) -> dict:
    valid = [row for row in trials if row["status"] == "evaluated"]
    lags = sorted(row["best_lag"] for row in valid)

    def average_gap(phase: str) -> str | None:
        return str(mean(Decimal(row[phase]["gap"]) for row in valid)) if valid else None

    def spread() -> list[int] | None:
        # Nearest-rank quartiles of the actual selections, no interpolation.
        return [lags[(k * len(lags) - 1) // 4] for k in (1, 3)] if lags else None

    return {
        "runs": len(trials),
        "search_evaluations": sum(row["search_evaluations"] for row in trials),
        "transfer_evaluations": sum(row["transfer_evaluations"] for row in trials),
        "oracle_evaluations": sum(row["oracle_evaluations"] for row in trials),
        "selection_failure_rate": str(1 - Decimal(len(valid)) / len(trials)),
        "lag_quartiles": spread(),
        "boundary_count": sum(row["boundary"] for row in valid),
        "ties": sum(row["tied"] > 1 for row in valid),
        "mean_gap": average_gap("validation"),
        "mean_transfer_gap": average_gap("transfer"),
    }


def benchmark(
    *, budget: int = 8, batch_size: int = 2, seeds: Sequence[int] = _SEEDS
) -> dict:
    """Pair methods by surface and seed. Compare equal objective calls, not time."""
    check_int(len(seeds), low=2, high=32)
    for seed in seeds:
        check_int(seed, low=0, high=2**31 - 1)
    if len(set(seeds)) != len(seeds):
        raise ValueError("Repeat with distinct seeds")
    check_int(budget, low=1, high=len(_SPACE))
    check_int(batch_size, low=1, high=budget)
    with localcontext(RESEARCH_CONTEXT):
        all_trials = []
        summaries = {}
        for case in _CASES:
            summaries[case] = {}
            for method in METHODS:
                trials = [
                    _trial(case, method, seed, budget, batch_size) for seed in seeds
                ]
                summaries[case][method] = _summary(trials)
                all_trials.extend(trials)
        return {
            "source": "synthetic",
            "version": SEARCH_VERSION,
            "lookbacks": _SPACE,
            "seeds": tuple(seeds),
            "budget_per_search": budget,
            "batch_size": batch_size,
            "summaries": summaries,
            "trials_sha256": digest(encode(all_trials)),
            "trials": all_trials,
        }


def synthetic_audit(seed: int) -> dict:
    """An opt-in separate budget. Generate only point-in-time synthetic marks."""
    check_int(seed, low=0, high=2**31 - 1)
    fixture = prepare(expires_at=int(time.time()) + 3600, validation=32, seed=seed)
    result = audit_validation(
        fixture.plan,
        fixture.study,
        folds=4,
        embargo=1,
        delay=1,
        block=3,
        draws=499,
        stress_cost_bps="15",
        seed=int(digest(encode(["control", seed]))[:8], 16) % 2**31,
    )
    return {"data_seed": seed, **result, "audit_sha256": digest(encode(result))}


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--budget", type=int, default=8)
    parser.add_argument("--batch-size", type=int, default=2)
    parser.add_argument("--seeds", type=int, nargs="+", default=_SEEDS)
    parser.add_argument("--details", action="store_true")
    parser.add_argument(
        "--audit-panel",
        type=int,
        metavar="SEED",
        help="Also run a separate synthetic walk-forward stress audit",
    )
    args = parser.parse_args()
    try:
        report = benchmark(
            budget=args.budget, batch_size=args.batch_size, seeds=args.seeds
        )
        if args.audit_panel is not None:
            report["development_audit"] = synthetic_audit(args.audit_panel)
    except ValueError as error:
        parser.error(str(error))
    if not args.details:
        report.pop("trials")
        if "development_audit" in report:
            report["development_audit"].pop("folds")
    print(encode(report).decode("ascii"))


if __name__ == "__main__":
    main()
