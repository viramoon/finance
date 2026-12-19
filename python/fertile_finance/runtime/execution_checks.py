"""Safe diagnostics shared by execution and the paper adapter."""

from hashlib import sha256

BUY_BLOCKS = frozenset(
    {"session_buy_count", "session_buy_budget", "position_value_limit"}
)


class Halt(Exception):
    """Only fixed, non-sensitive diagnostic codes may reach the CLI."""


def require(valid, code):
    if not valid:
        raise Halt(code)


def order_key(plan, symbol, stamp):
    """Stable across replay offsets and process restarts."""
    raw = f"{plan}/{symbol}/{stamp}"
    return "ft-" + sha256(raw.encode()).hexdigest()[:28]


FINAL_STATUSES = ("Filled", "Cancelled", "ApiCancelled")


def ledger_state(target, previous, delta, status, filled):
    """Use the same terminal invariants when budgeting and reporting."""
    if not (
        type(target) is int
        and type(previous) is int
        and type(delta) is int
        and target >= 0
        and previous >= 0
        and delta == target - previous
    ):
        return "inconsistent_ledger"
    if status == "pending":
        return "pending" if filled is None and delta != 0 else "inconsistent_ledger"
    if type(filled) is not int:
        return "inconsistent_ledger"
    if status in BUY_BLOCKS or status in ("not_sent", "unchanged"):
        if (
            filled
            or (status == "unchanged") != (delta == 0)
            or (status in BUY_BLOCKS and delta < 0)
        ):
            return "inconsistent_ledger"
        return status
    if (
        status not in FINAL_STATUSES
        or delta == 0
        or not 0 <= filled <= abs(delta)
        or (status == "Filled" and filled != abs(delta))
    ):
        return "inconsistent_ledger"
    return "full" if filled == abs(delta) else "partial" if filled else "cancelled"
