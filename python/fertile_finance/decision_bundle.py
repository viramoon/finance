"""Compatibility import for fertile_finance.decision_bundle."""

import sys

from .runtime import decision_bundle as _implementation

sys.modules[__name__] = _implementation
