#!/bin/sh
# Export only the committed generators for the synthetic archive and restart cases.
set -eu
root=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
exec git -C "$root" archive --format=tar HEAD -- \
    tests/test_history_archive.py \
    tests/test_history_native.py \
    tests/test_history_recovery.py
