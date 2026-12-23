"""Exact trade amounts and decimal34 returns for the event templates."""

from decimal import Decimal, localcontext

from ..core.research_decimal import EXACT_RESEARCH_CONTEXT, RESEARCH_CONTEXT


def net_amount(
    entry: Decimal, exit_mark: Decimal, direction: int, cost_bps: Decimal
) -> Decimal:
    # Prices have at most 18 integer and 16 fractional places. Cost is at
    # most 10,000 bp with 16 fractional places. Allow a carry and 16+16+4
    # fractional places, trapping any loss before the sign test.
    with localcontext(EXACT_RESEARCH_CONTEXT, prec=19 + 36):
        return direction * (exit_mark - entry) - entry * cost_bps / 10000


def net_return(amount: Decimal, entry: Decimal) -> Decimal:
    with localcontext(RESEARCH_CONTEXT):
        return amount / entry
