#!/bin/sh
# Export only the committed fixed-parameter examples and synthetic test sources.
set -eu
root=$(git -C "$(dirname "$0")" rev-parse --show-toplevel)
exec git -C "$root" archive --format=tar HEAD -- \
    crates/finance-api/src/research_plans/fixtures/legacy.rs \
    crates/finance-api/tests/research_plans.rs \
    tests/test_ingest_drive_colab.py \
    python/fertile_finance/core/study_request.py \
    python/fertile_finance/domain/research_coverage.py \
    python/fertile_finance/runtime/research/resources.py \
    tests/test_event_predictions.py \
    python/fertile_finance/runtime/research/matrix_benchmark.py \
    tests/test_matrix_benchmark.py \
    tests/test_event_returns.py \
    tests/test_paper_replay.py \
    tests/research_v4_readback.json \
    tests/test_strategy_lab.py \
    tests/test_unified_ideas.py \
    tests/test_unified_forecasts.py \
    tests/test_research_search.py
