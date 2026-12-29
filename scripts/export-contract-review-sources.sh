#!/bin/sh
# Synthetic event constructors and public calculation rules only.
set -eu
root=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
exec git -C "$root" archive --format=tar HEAD -- \
    crates/finance-api/tests/market_context_metrics.rs \
    crates/finance-api/src/market_context_metrics/breadth.rs \
    crates/finance-api/src/radar/managed.rs \
    tests/market_examples.py tests/market_radar_fixture.py \
    tests/test_market_first_order.py tests/test_market_references.py \
    tests/test_market_options.py tests/test_reference_owner.py
