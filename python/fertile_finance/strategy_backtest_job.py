"""Compatibility import for fertile_finance.strategy_backtest_job."""

import sys

from .runtime import strategy_backtest_job as _implementation

sys.modules[__name__] = _implementation
