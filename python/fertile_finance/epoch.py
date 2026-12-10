"""Compatibility import for fertile_finance.epoch."""

import sys

from .core import epoch as _implementation

sys.modules[__name__] = _implementation
