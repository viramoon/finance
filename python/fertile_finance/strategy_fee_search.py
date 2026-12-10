"""Compatibility import for fertile_finance.strategy_fee_search."""

import sys

from .domain import strategy_fee_search as _implementation

sys.modules[__name__] = _implementation
