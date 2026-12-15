#!/bin/sh
# Export the committed source of the deterministic indicator cases.
set -eu
root=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
exec git -C "$root" archive --format=tar HEAD -- \
    crates/finance-api/tests/price_momentum.rs \
    crates/finance-api/tests/price_trend.rs \
    crates/finance-api/tests/volume_indicators.rs \
    tests/test_strategy_indicator_history.py
