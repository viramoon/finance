"""Compatibility import for fertile_finance.research_metrics."""

import sys

from .domain import research_metrics as _implementation

sys.modules[__name__] = _implementation
