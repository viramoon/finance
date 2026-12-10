"""Compatibility import for fertile_finance.history_paths."""

import sys

from .core import history_paths as _implementation

sys.modules[__name__] = _implementation
