"""Compatibility import for fertile_finance.historical_equity."""

import sys

from .data_layer import historical_equity as _implementation

sys.modules[__name__] = _implementation
