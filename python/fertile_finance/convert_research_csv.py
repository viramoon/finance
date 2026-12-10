"""Compatibility import for fertile_finance.convert_research_csv."""

import sys

from .data_layer import convert_research_csv as _implementation

if __name__ == "__main__":
    _implementation.main()
else:
    sys.modules[__name__] = _implementation
