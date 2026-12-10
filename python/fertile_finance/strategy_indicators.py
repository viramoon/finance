"""Compatibility import for fertile_finance.strategy_indicators."""

import sys

from .domain import strategy_indicators as _implementation

sys.modules[__name__] = _implementation
