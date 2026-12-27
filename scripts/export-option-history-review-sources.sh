#!/bin/sh
# Source only. Does not read from the deployment or from any data root.
set -eu
root=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
exec git -C "$root" archive --format=tar HEAD -- \
    crates/finance-api/src/radar/options/tests.rs \
    python/fertile_finance/data_layer/option_slice.py \
    tests/test_option_slice.py \
    docs/integrations/option-history.md \
    python/fertile_finance/data_layer/option_history \
    sql/option-research.sql \
    crates/finance-collector/tests/option_snapshot_identity.rs \
    python/fertile_finance/core/option_contract.py \
    python/fertile_finance/data_layer/research_drive_snapshot.py \
    sql/market-options.sql \
    python/fertile_finance/core/option_timeline.py \
    python/fertile_finance/core/research_dataset.py \
    python/fertile_finance/domain/option_replay.py \
    python/fertile_finance/domain/option_factors.py \
    python/fertile_finance/domain/option_volatility.py \
    python/fertile_finance/domain/option_evaluation.py \
    python/fertile_finance/runtime/research/option_panels.py \
    tests/test_option_factors.py \
    tests/test_option_volatility.py \
    tests/test_option_replay.py \
    tests/test_option_snapshot_identity.py \
    tests/test_option_history.py
