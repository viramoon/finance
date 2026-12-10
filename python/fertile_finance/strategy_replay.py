"""Compatibility import for fertile_finance.strategy_replay."""

import sys

from .domain import strategy_replay as _implementation

sys.modules[__name__] = _implementation
