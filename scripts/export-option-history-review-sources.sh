#!/bin/sh
# Source only. Does not read from the deployment or from any data root.
set -eu
root=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
exec git -C "$root" archive --format=tar HEAD -- \
    crates/finance-api/src/radar/options/tests.rs \
    docs/integrations/option-history.md \
    python/fertile_finance/data_layer/option_history \
    sql/option-research.sql \
    tests/test_option_history.py
