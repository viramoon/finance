"""Compatibility import for fertile_finance.strategy_signals."""

import sys

from .domain import strategy_signals as _implementation

sys.modules[__name__] = _implementation
