"""Compatibility import for fertile_finance.research_decimal."""

import sys

from .core import research_decimal as _implementation

sys.modules[__name__] = _implementation
