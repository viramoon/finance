"""Compatibility import for fertile_finance.decision."""

import sys

from .runtime import decision as _implementation

if __name__ == "__main__":
    raise SystemExit(_implementation.main())
else:
    sys.modules[__name__] = _implementation
