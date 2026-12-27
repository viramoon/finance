#!/bin/sh
# Export the committed executor and its synthetic regression cases.
set -eu
root=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
exec git -C "$root" archive --format=tar HEAD -- \
    python/fertile_finance/runtime/execution.py \
    tests/test_live_execution.py tests/test_target_execution.py \
    tests/test_minute_replay.py tests/test_minute_strategy.py \
    tests/test_session_buys.py tests/test_decision_follow.py
