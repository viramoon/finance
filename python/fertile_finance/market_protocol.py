"""Compatibility import for fertile_finance.market_protocol."""

import sys

from .core import market_protocol as _implementation

sys.modules[__name__] = _implementation
