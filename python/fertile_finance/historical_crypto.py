"""Compatibility import for fertile_finance.historical_crypto."""

import sys

from .data_layer import historical_crypto as _implementation

sys.modules[__name__] = _implementation
