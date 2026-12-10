"""Compatibility import for fertile_finance.backtest_sample."""

import sys

from .runtime import backtest_sample as _implementation

if __name__ == "__main__":
    _implementation.main()
else:
    sys.modules[__name__] = _implementation
