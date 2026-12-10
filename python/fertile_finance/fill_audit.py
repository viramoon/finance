"""Compatibility import for fertile_finance.fill_audit."""

import sys

from .runtime import fill_audit as _implementation

sys.modules[__name__] = _implementation
