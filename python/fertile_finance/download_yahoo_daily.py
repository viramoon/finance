"""Compatibility import for fertile_finance.download_yahoo_daily."""

import sys

from .data_layer import download_yahoo_daily as _implementation

if __name__ == "__main__":
    _implementation.main()
else:
    sys.modules[__name__] = _implementation
