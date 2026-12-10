"""Compatibility import for fertile_finance.research_windows."""

import sys

from .domain import research_windows as _implementation

sys.modules[__name__] = _implementation
