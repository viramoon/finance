"""Compatibility import for fertile_finance.hyperliquid_transport."""

import sys

from .data_layer import hyperliquid_transport as _implementation

if __name__ == "__main__":
    _implementation.main()
else:
    sys.modules[__name__] = _implementation
