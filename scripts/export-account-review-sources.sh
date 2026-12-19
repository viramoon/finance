#!/bin/sh
# Export the exact sources reviewed for the IB sentinels and offline accounts.
set -eu
root=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
exec git -C "$root" archive --format=tar HEAD -- \
    python/fertile_finance/runtime/accounts/ibkr.py \
    tests/test_accounts_ledger.py tests/test_accounts_providers.py
