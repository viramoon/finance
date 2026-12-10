"""Compatibility import for fertile_finance.backtest_research."""

import sys

from .runtime import backtest_research as _implementation

sys.modules[__name__] = _implementation
