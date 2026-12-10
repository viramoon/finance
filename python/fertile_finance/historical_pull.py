"""Compatibility import for fertile_finance.historical_pull."""

import sys

from .data_layer import historical_pull as _implementation

if __name__ == "__main__":
    sys.exit(_implementation.main())
else:
    sys.modules[__name__] = _implementation
