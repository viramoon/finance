"""Compatibility import for fertile_finance.strategy_plan."""

import sys

from .domain import strategy_plan as _implementation

sys.modules[__name__] = _implementation
