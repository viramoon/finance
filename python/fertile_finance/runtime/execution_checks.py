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
