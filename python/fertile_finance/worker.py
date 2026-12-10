"""Compatibility import for fertile_finance.worker."""

import sys

from .runtime import worker as _implementation

if __name__ == "__main__":
    _implementation.main()
else:
    sys.modules[__name__] = _implementation
