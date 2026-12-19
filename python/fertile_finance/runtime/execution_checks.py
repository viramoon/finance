"""Safe diagnostics shared by execution and the paper adapter."""

BUY_BLOCKS = frozenset(
    {"session_buy_count", "session_buy_budget", "position_value_limit"}
)


class Halt(Exception):
    """Only fixed, non-sensitive diagnostic codes may reach the CLI."""


def require(valid, code):
    if not valid:
        raise Halt(code)
