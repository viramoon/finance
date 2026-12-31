"""Decimal statistics shared by the offline worker and the full research stack."""

from collections.abc import Sequence
from decimal import Decimal, localcontext
from itertools import groupby
from statistics import mean, stdev

from ..core.research_decimal import RESEARCH_CONTEXT

TRADING_DAYS = Decimal(252)


def rank_correlation(
    left: Sequence[Decimal], right: Sequence[Decimal]
) -> Decimal | None:
    """Compute Spearman correlation on already paired scores using average ranks for ties."""
    if len(left) != len(right):
        raise ValueError("Rank correlation requires paired values")
    count = len(left)
    if count < 2:
        return None
    x = doubled_average_ranks(left)
    y = doubled_average_ranks(right)
    sum_x, sum_y = sum(x), sum(y)
    variance_x = count * sum(rank**2 for rank in x) - sum_x**2
    variance_y = count * sum(rank**2 for rank in y) - sum_y**2
    if not variance_x or not variance_y:
        return None
    covariance = count * sum(a * b for a, b in zip(x, y, strict=True)) - sum_x * sum_y
    with localcontext(RESEARCH_CONTEXT):
        correlation = Decimal(covariance) / Decimal(variance_x * variance_y).sqrt()
        return max(Decimal(-1), min(Decimal(1), correlation))


def doubled_average_ranks(values: Sequence[Decimal]) -> list[int]:
    """Return twice each one-based midrank, in the original input order."""
    ranks = [0] * len(values)
    first = 1
    for _, indices in groupby(
        sorted(range(len(values)), key=values.__getitem__), key=values.__getitem__
    ):
        group = list(indices)
        last = first + len(group) - 1
        for index in group:
            ranks[index] = first + last
        first = last + 1
    return ranks


def sharpe_ratio(returns: Sequence[Decimal | None]) -> Decimal | None:
    """Annualize daily excess returns using sample standard deviation and 252 sessions."""
    available = [value for value in returns if value is not None]
    if len(available) < 2 or len(available) != len(returns):
        return None
    with localcontext(RESEARCH_CONTEXT):
        volatility = stdev(available)
        return (
            mean(available) / volatility * TRADING_DAYS.sqrt() if volatility else None
        )
