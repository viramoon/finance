"""Compatibility import for fertile_finance.factor_analysis."""

import sys

from .domain import factor_analysis as _implementation

sys.modules[__name__] = _implementation
