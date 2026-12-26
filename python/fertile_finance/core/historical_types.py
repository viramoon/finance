"""Exact source records shared by the historical daily adapters and catalog."""

from collections.abc import Callable, Iterable
from dataclasses import dataclass
from datetime import date
from typing import Literal

from .epoch import EPOCH, MAX_UNIX_NS, filter_pre_epoch


EpochPolicy = Literal["reject", "drop"]
# Keep the cash-equity roster and replay admission aligned with finance_ib::market.
REFERENCE_INDEX_ROOTS = frozenset({"SPX", "VIX", "VVIX", "XSP", "NDX", "RUT"})


@dataclass(frozen=True)
class EpochDiscard:
    count: int = 0
    first: date | None = None
    last: date | None = None


def guard_epoch[T](
    rows: Iterable[T],
    *,
    date_of: Callable[[T], date],
    policy: EpochPolicy,
) -> tuple[tuple[T, ...], EpochDiscard]:
    """Reject or count pre-epoch dates before conversion to Nautilus nanoseconds."""
    if policy not in {"reject", "drop"}:
        raise ValueError("pre_epoch must be 'reject' or 'drop'")
    pre_epoch_days: list[date] = []

    def epoch_check_ns(row: T) -> int:
        day = date_of(row)
        midnight_ns = (day - EPOCH).days * 86_400 * 10**9
        if midnight_ns < 0:
            pre_epoch_days.append(day)
        # The adapter filters calendar dates. Clip this check value while retaining
        # the exact source date. The writer validates actual storage timestamps.
        return max(-MAX_UNIX_NS - 1, min(midnight_ns, MAX_UNIX_NS))

    try:
        kept, dropped = filter_pre_epoch(rows, timestamp=epoch_check_ns, mode=policy)
    except ValueError as exc:
        if policy == "reject" and pre_epoch_days:
            raise ValueError(
                f"Pre-epoch observation {pre_epoch_days[0]} is before 1970-01-01; use pre_epoch='drop' to discard it"
            ) from exc
        raise
    return tuple(kept), EpochDiscard(
        dropped.count,
        min(pre_epoch_days, default=None),
        max(pre_epoch_days, default=None),
    )
