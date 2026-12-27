#!/bin/sh
# Export only versioned Python sources for the offline attribution examples.
set -eu
root=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
exec git -C "$root" archive --format=tar HEAD -- \
    python/fertile_finance/domain/attribution_ledger.py \
    python/fertile_finance/domain/option_replay.py \
    python/fertile_finance/domain/window_attribution.py \
    tests/test_option_replay.py \
    docs/window-attribution.md \
    python/fertile_finance/domain/paired_replay.py \
    python/fertile_finance/domain/replay_difference.py \
    tests/test_paired_replay.py \
    docs/paired-replay-attribution.md \
    tests/test_window_attribution.py
