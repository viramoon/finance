"""Compatibility import for fertile_finance.historical_catalog."""

import sys

from .data_layer import historical_catalog as _implementation

sys.modules[__name__] = _implementation
