"""Compatibility import for fertile_finance.migrate_spy."""

import sys

from .data_layer import migrate_spy as _implementation

if __name__ == "__main__":
    sys.exit(_implementation.main())
else:
    sys.modules[__name__] = _implementation
