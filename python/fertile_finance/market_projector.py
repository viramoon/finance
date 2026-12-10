"""Compatibility import for fertile_finance.market_projector."""

import sys

from .data_layer import market_projector as _implementation

if __name__ == "__main__":
    raise SystemExit(_implementation.main())
else:
    sys.modules[__name__] = _implementation
