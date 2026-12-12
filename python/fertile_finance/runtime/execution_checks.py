"""Safe diagnostics shared by execution and the paper adapter."""


class Halt(Exception):
    """Only fixed, non-sensitive diagnostic codes may reach the CLI."""


def require(valid, code):
    if not valid:
        raise Halt(code)
