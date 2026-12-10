"""Compatibility import for fertile_finance.binance_transport."""

import sys

from .data_layer import binance_transport as _implementation

if __name__ == "__main__":
    _implementation.main()
else:
    sys.modules[__name__] = _implementation
