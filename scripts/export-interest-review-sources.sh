#!/bin/sh
# Export only the committed source of the synthetic OI receipts and assertions.
set -eu
root=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
exec git -C "$root" archive --format=tar HEAD -- \
    crates/finance-collector/src/line_budget/interest/tests.rs
