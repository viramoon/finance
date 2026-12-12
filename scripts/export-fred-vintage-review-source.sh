#!/bin/sh
# Export the committed source of the synthetic FRED vintage cases.
set -eu
root=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
exec git -C "$root" archive --format=tar HEAD -- tests/test_fred_vintages.py
