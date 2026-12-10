"""Compatibility import for fertile_finance.strategy_evaluation."""

import sys

from .domain import strategy_evaluation as _implementation

sys.modules[__name__] = _implementation
