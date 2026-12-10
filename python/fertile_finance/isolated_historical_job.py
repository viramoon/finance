"""Compatibility import for fertile_finance.isolated_historical_job."""

import sys

from .runtime import isolated_historical_job as _implementation

if __name__ == "__main__":
    sys.exit(_implementation.main())
else:
    sys.modules[__name__] = _implementation
