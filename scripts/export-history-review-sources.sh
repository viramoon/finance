#!/bin/sh
# Export only the committed generators for the synthetic archive, import, replay, and restart cases.
set -eu
root=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
exec git -C "$root" archive --format=tar HEAD -- \
    tests/test_history_archive.py \
    tests/test_history_native.py \
    tests/test_history_recovery.py \
    scripts/generate_synthetic_fixtures.py \
    tests/test_catalog_binding.py \
    tests/test_convert_research_csv.py \
    tests/test_historical_catalog.py \
    tests/test_portfolio_replay.py \
    tests/test_run_backtest.py
