#!/bin/sh
# Export only the fixed, synthetic projection test inputs from this checkout.
set -eu
root=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
exec git -C "$root" archive --format=tar HEAD -- tests/test_factor_views.py tests/test_ingest_plan_views.py
