"""Compatibility import for fertile_finance.portfolio_inputs."""

import sys

from .data_layer import portfolio_inputs as _implementation

sys.modules[__name__] = _implementation
