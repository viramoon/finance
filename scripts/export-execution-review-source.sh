#!/bin/sh
# Export the committed source of the synthetic target execution cases.
set -eu
root=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
exec git -C "$root" archive --format=tar HEAD -- tests/test_live_execution.py tests/test_target_execution.py tests/test_minute_replay.py tests/test_minute_strategy.py
