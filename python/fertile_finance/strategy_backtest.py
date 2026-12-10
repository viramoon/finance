"""Compatibility import for fertile_finance.strategy_backtest."""

import sys

from .runtime import strategy_backtest as _implementation

sys.modules[__name__] = _implementation
