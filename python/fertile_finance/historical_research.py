"""Compatibility import for fertile_finance.historical_research."""

import sys

from .data_layer import historical_research as _implementation

sys.modules[__name__] = _implementation
