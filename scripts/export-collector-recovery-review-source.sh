#!/bin/sh
# Export the exact synthetic Arrow and catalog recovery cases from this commit.
set -eu
root=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
exec git -C "$root" archive --format=tar HEAD -- tests/test_collector_recovery.py
