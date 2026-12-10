"""Compatibility import for fertile_finance.strategy_allocation."""

import sys

from .domain import strategy_allocation as _implementation

sys.modules[__name__] = _implementation
