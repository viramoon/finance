"""Development-window diagnostics. No independent holdout is consumed here."""

from collections.abc import Mapping, Sequence
from decimal import Decimal, localcontext
from fractions import Fraction
from itertools import combinations
from math import lcm
from random import Random
from statistics import mean

from ..core.research_decimal import RESEARCH_CONTEXT
from ..core.research_plan import check_int


def holm(values: Mapping[int, Decimal | None]) -> dict[int, Decimal | None]:
    """Step-down adjustment, counting even untestable members of the family."""
    with localcontext(RESEARCH_CONTEXT):
        result: dict[int, Decimal | None] = dict.fromkeys(values, None)
        defined = []
        for lag, p in values.items():
            if p is not None:
                if not isinstance(p, Decimal) or not p.is_finite() or not 0 <= p <= 1:
                    raise ValueError("Expected a finite probability")
                defined.append((p, lag))
        previous = Decimal(0)
        for rank, (p, lag) in enumerate(sorted(defined)):
            previous = max(previous, min(Decimal(1), (len(values) - rank) * p))
            result[lag] = previous
        return result


def _resample(fold: Sequence[int], block: int, rng: Random) -> int:
    total = 0
    for start in range(0, len(fold), block):
        offset = rng.randrange(len(fold))
        for i in range(min(block, len(fold) - start)):
            total += fold[(offset + i) % len(fold)]
    return total


def excess_diagnostics(
    folds: Sequence[Sequence[Decimal]], *, block: int, draws: int, seed: int
) -> dict:
    """Circular moving-block bootstrap on paired net daily excess returns.

    Each disjoint fold starts from cash. No block crosses an artificial reset.
    Seeding each candidate identically keeps the resampling indices paired.
    """
    check_int(block, low=1, high=252)
    check_int(draws, low=99, high=1999)
    check_int(seed, low=0, high=2**31 - 1)
    if not folds or any(len(fold) < 2 for fold in folds):
        raise ValueError("Require nonempty folds with at least two periods")
    values = [x for fold in folds for x in fold]
    if any(not isinstance(x, Decimal) or not x.is_finite() for x in values):
        raise ValueError("Expected exact finite daily returns")
    with localcontext(RESEARCH_CONTEXT):
        observed = mean(values)
        largest = max(values, key=abs)
        reduced = list(values)
        reduced.remove(largest)
        result = {
            "periods": len(values),
            "mean_excess": str(observed),
            "mean_without_largest_absolute_day": str(mean(reduced)),
            "block_interval": None,
            "p_one_sided": None,
            "draws": 0,
        }
        if min(map(len, folds)) < 2 * block or sum(len(f) // block for f in folds) < 8:
            return {**result, "status": "insufficient_blocks"}
        if all(min(f) == max(f) for f in folds):
            return {**result, "status": "no_within_fold_variation"}
        # Sum blocks as exact integers on a common scale. Addition order
        # must not turn a point mass into apparent statistical variation.
        scale = 1
        for v in values:
            scale = lcm(scale, Fraction(v).denominator)
        fixed = [tuple(int(Fraction(v) * scale) for v in fold) for fold in folds]
        observed_total = sum(map(sum, fixed))
        rng = Random(seed)
        simulated = sorted(
            sum(_resample(fold, block, rng) for fold in fixed) for _ in range(draws)
        )
        if simulated[0] == simulated[-1]:
            # Within-fold variation does not imply variation in block sums.
            return {**result, "draws": draws, "status": "degenerate_resampling"}
        # H0: mean excess <= 0. Recenter the empirical distribution at zero.
        count = sum(sample >= 2 * observed_total for sample in simulated)
        return {
            **result,
            "status": "exploratory",
            "block_interval": [
                str(Decimal(simulated[(k * draws - 1) // 40]) / (len(values) * scale))
                for k in (1, 39)
            ],
            "p_one_sided": str(Decimal(count + 1) / (draws + 1)),
            "draws": draws,
        }


def cscv(
    by_lag: Mapping[int, Sequence[Decimal | None]], periods: Sequence[int]
) -> dict:
    """Cross-sectional ranks of mean IC on complementary sets of equal folds.

    This diagnoses selection instability of a complete predeclared matrix.
    It is not a chronological backtest, nor a new out-of-sample test.
    """
    size = len(periods)
    missing = {"pbo": None, "splits": 0}
    if (
        size % 2
        or not 4 <= size <= 12
        or len(set(periods)) != 1
        or any(type(n) is not int or n < 2 for n in periods)
    ):
        return {**missing, "status": "need_even_equal_folds"}
    if len(by_lag) < 2:
        return {**missing, "status": "need_comparison"}
    matrix = {}
    for lag, scores in by_lag.items():
        if len(scores) != size or None in scores:
            return {**missing, "status": "incomplete_ic"}
        if any(
            not isinstance(v, Decimal) or not v.is_finite() or v.copy_abs() > 1
            for v in scores
        ):
            raise ValueError("Expected finite rank IC")
        # Sum the reported scores exactly. Rounding before a comparison can
        # turn a strict ordering into a tie and change every split.
        matrix[lag] = tuple(Fraction(v) for v in scores if v is not None)
    if len(set(matrix.values())) == 1:
        return {**missing, "status": "indistinguishable"}
    with localcontext(RESEARCH_CONTEXT):
        splits = below = equal = train_ties = 0
        for group in combinations(range(size), size // 2):
            train = {lag: sum(row[i] for i in group) for lag, row in matrix.items()}
            test = {
                lag: sum(v for i, v in enumerate(row) if i not in group)
                for lag, row in matrix.items()
            }
            best = max(train.values())
            tied = [lag for lag in train if train[lag] == best]
            held = test[min(tied)]
            # Twice the 1-indexed midrank. logit(rank/(N+1)) <= 0 iff
            # twice the rank is <= N+1. Avoid log and handle exact ties.
            rank2 = 1 + sum((x < held) + (x <= held) for x in test.values())
            below += rank2 < len(test) + 1
            equal += rank2 == len(test) + 1
            train_ties += len(tied) > 1
            splits += 1
        return {
            "status": "exploratory",
            "splits": splits,
            "below_median": below,
            "at_median": equal,
            "selection_ties": train_ties,
            "pbo": str(Decimal(below + equal) / splits),
        }
