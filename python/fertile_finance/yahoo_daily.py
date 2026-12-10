"""Compatibility import for fertile_finance.yahoo_daily."""

import sys

from .data_layer import yahoo_daily as _implementation

sys.modules[__name__] = _implementation
