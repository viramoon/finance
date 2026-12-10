"""Compatibility import for fertile_finance.factor_read."""

import sys

from .domain import factor_read as _implementation

sys.modules[__name__] = _implementation
