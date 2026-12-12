-- Probe the physical schema, including indexes. An older release or a
-- restored queue can lack objects even if it was upgraded before.
SELECT count(*) = 9
FROM sqlite_schema
WHERE (type = 'table' AND name IN (
    'jobs', 'strategy_backtest_versions', 'strategy_backtest_snapshots',
    'job_leases', 'backtest_reviews', 'backtest_review_orders', 'backtest_review_bars'
  ))
  OR (type = 'index' AND name IN ('jobs_status_id', 'jobs_legacy_id'));
