"""Compatibility import for fertile_finance.factor_evaluation."""

import sys

from .domain import factor_evaluation as _implementation

sys.modules[__name__] = _implementation
