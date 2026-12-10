"""Compatibility import for fertile_finance.research_backtest."""

import sys

from .runtime import research_backtest as _implementation

sys.modules[__name__] = _implementation
