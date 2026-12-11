"""Finance batch jobs and Python research tools."""

from typing import TYPE_CHECKING


if TYPE_CHECKING:
    from .runtime.research_backtest import run_backtest as run_backtest


__all__ = ["run_backtest"]


def __getattr__(name):
    if name == "run_backtest":
        from .runtime.research_backtest import run_backtest

        return run_backtest
    raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
