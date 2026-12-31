#!/bin/sh
# Fixed local clocks, synthetic contracts, and generated prices only.
set -eu
root=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
exec git -C "$root" archive --format=tar HEAD -- \
    crates/finance-api/src/radar/minute_sync/tests.rs \
    crates/finance-api/src/radar/coverage/reference_tests.rs \
    crates/finance-api/src/radar/coverage/tests.rs \
    crates/finance-api/src/radar/coverage.rs \
    crates/finance-api/src/radar/tape/tests.rs \
    docs/integrations/market-ingest.md \
    tests/test_ingest_recovery.py \
    crates/finance-collector/src/radar/bars.rs \
    tests/test_ingest_references.py \
    tests/test_historical_crypto.py \
    tests/history_health.py \
    tests/test_ingest_backfill.py \
    tests/test_ingest_databento.py \
    tests/test_ingest_databento_reconciliation.py \
    tests/test_market_ingest.py
