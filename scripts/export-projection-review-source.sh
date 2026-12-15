#!/bin/sh
# Export the committed projection scenarios and the synthetic F1 seed they read.
set -eu
root=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
exec git -C "$root" archive --format=tar HEAD -- tests/test_market_projector.py protocol/v1/examples.json
