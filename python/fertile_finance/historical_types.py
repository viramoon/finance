"""Compatibility import for fertile_finance.historical_types."""

import sys

from .core import historical_types as _implementation

sys.modules[__name__] = _implementation
