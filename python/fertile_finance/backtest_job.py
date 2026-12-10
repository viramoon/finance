"""Compatibility import for fertile_finance.backtest_job."""

import sys

from .runtime import backtest_job as _implementation

if __name__ == "__main__":
    _implementation.main()
else:
    sys.modules[__name__] = _implementation
