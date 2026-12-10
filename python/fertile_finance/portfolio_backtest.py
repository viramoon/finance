"""Compatibility import for fertile_finance.portfolio_backtest."""

import sys

from .runtime import portfolio_backtest as _implementation

sys.modules[__name__] = _implementation
