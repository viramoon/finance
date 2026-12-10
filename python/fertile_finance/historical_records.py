"""Compatibility import for fertile_finance.historical_records."""

import sys

from .data_layer import historical_records as _implementation

sys.modules[__name__] = _implementation
