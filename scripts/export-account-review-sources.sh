#!/bin/sh
# Export the exact sources reviewed for the IB sentinels and offline accounts.
set -eu
root=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
exec git -C "$root" archive --format=tar HEAD -- \
    crates/finance-api/tests/subaccount_execution_api.rs \
    python/fertile_finance/runtime/accounts/ibkr.py \
    tests/test_accounts_ledger.py tests/test_accounts_providers.py \
    tests/test_accounts_margin_valuation.py \
    tests/test_accounts_execution.py tests/test_accounts_ibkr_reports.py tests/unified_fixture.py tests/test_unified_workflow.py \
    tests/test_strategy_lab.py tests/test_strategy_lab_execution.py \
    tests/test_subaccount_coordinator_and_reconcile.py tests/test_subaccount_regressions.py \
    tests/test_minute_strategy.py \
    tests/test_minute_roles.py tests/test_minute_library.py tests/test_minute_replay.py tests/test_target_execution.py
