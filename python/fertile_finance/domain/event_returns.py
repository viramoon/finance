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


class UnresolvedMean(ValueError):
    """No certified decimal34 result within the bounded event protocol."""


class ReturnMean:
    """Stream exact amount/entry ratios, rounding only the final mean."""

    # For every row use Euclidean division, including for negative amounts.
    # The two sums enclose the exact total to less than 1 unit per nonzero
    # remainder. Scale determines the fast path, never a zero tolerance.
    SCALE = 10**128
    MAX_DENOMINATORS = 256

    def __init__(self):
        self.count = self.lower = self.inexact = 0
        self.residuals: dict[int, int] | None = {}

    def add(self, amount: Decimal, entry: Decimal):
        a, b = amount.as_integer_ratio()
        c, d = entry.as_integer_ratio()
        denominator = b * c
        q, r = divmod(a * d * self.SCALE, denominator)
        self.count += 1
        self.lower += q
        if not r:
            return
        self.inexact += 1
        # Group only fractional remainders, bounded even for a million
        # distinct prices. Do not build a growing common denominator here.
        if self.residuals is not None:
            if denominator in self.residuals:
                self.residuals[denominator] += r
            elif len(self.residuals) < self.MAX_DENOMINATORS:
                self.residuals[denominator] = r
            else:
                self.residuals = None

    def result(self) -> Decimal | None:
        if not self.count:
            return None
        divisor = self.SCALE * self.count
        with localcontext(RESEARCH_CONTEXT):
            low = Decimal(self.lower) / divisor
            high = Decimal(self.lower + self.inexact) / divisor
            # Nearest-even rounding is monotone. Equal rounded endpoints
            # certify all digits, even across severe cancellation.
            if low == high:
                return low
            if self.residuals is None:
                raise UnresolvedMean("Mean return exceeds exact residual budget")
            from fractions import Fraction

            total = Fraction(self.lower)
            for denominator, remainder in self.residuals.items():
                total += Fraction(remainder, denominator)
            mean = Decimal(total.numerator) / (divisor * total.denominator)
            if mean.adjusted() < -999:
                raise UnresolvedMean("Mean return outside event exponent range")
            return mean
