-- Private staging for existing handoffs and approved reference contracts.
-- A completed, verified archive may release the bars. Coverage stays queryable.
CREATE TABLE IF NOT EXISTS handoff (
    id INTEGER PRIMARY KEY CHECK (id=1),
    version INTEGER NOT NULL CHECK (version=1),
    seed_license TEXT, ib_license TEXT NOT NULL, digest TEXT NOT NULL,
    through_day TEXT NOT NULL, planned_through TEXT NOT NULL,
    roster_date TEXT NOT NULL, roster_digest TEXT NOT NULL,
    pause_until INTEGER NOT NULL DEFAULT 0, imported_ns INTEGER NOT NULL,
    seed_stats TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS listings (
    symbol TEXT NOT NULL, venue TEXT NOT NULL, asset TEXT NOT NULL CHECK (asset IN ('stock','etf')),
    since TEXT NOT NULL, until_day TEXT, con_id INTEGER,
    PRIMARY KEY(symbol,since), CHECK (until_day IS NULL OR until_day>=since)
) WITHOUT ROWID;
CREATE UNIQUE INDEX IF NOT EXISTS active_listing ON listings(symbol) WHERE until_day IS NULL;

-- One mapped instrument per symbol and session across all one-off export shards.
CREATE TABLE IF NOT EXISTS seed_identity (
    day TEXT NOT NULL, symbol TEXT NOT NULL, publisher_id INTEGER, instrument_id INTEGER,
    PRIMARY KEY(day,symbol)
) WITHOUT ROWID;

CREATE TABLE IF NOT EXISTS jobs (
    day TEXT NOT NULL, symbol TEXT NOT NULL, venue TEXT NOT NULL,
    asset TEXT NOT NULL, con_id INTEGER, source TEXT NOT NULL,
    expected INTEGER NOT NULL, actual INTEGER NOT NULL DEFAULT 0,
    state TEXT NOT NULL CHECK(state IN ('waiting','running','retry','blocked','complete','sparse')),
    cause TEXT, tries INTEGER NOT NULL DEFAULT 0, closed_tries INTEGER NOT NULL DEFAULT 0, due_ms INTEGER,
    updated_ns INTEGER, bars BLOB, archive TEXT, daily TEXT,
    PRIMARY KEY(day,symbol),
    CHECK (source IN ('ibkr','databento')),
    CHECK (expected BETWEEN 1 AND CASE WHEN asset='future' THEN 1380 ELSE 390 END AND actual BETWEEN 0 AND expected),
    CHECK ((state='complete')=(expected=actual)),
    CHECK (source='ibkr' OR (state IN ('complete','sparse') AND due_ms IS NULL))
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS due_jobs ON jobs(due_ms,day,symbol) WHERE due_ms IS NOT NULL;
CREATE INDEX IF NOT EXISTS today_jobs ON jobs(day,due_ms,symbol) WHERE due_ms IS NOT NULL;
CREATE INDEX IF NOT EXISTS ready_to_archive ON jobs(source,day,symbol)
    WHERE state='complete' AND archive IS NULL;
CREATE INDEX IF NOT EXISTS recent_completions ON jobs(updated_ns)
    WHERE state='complete' AND source='ibkr';
CREATE INDEX IF NOT EXISTS staged_minutes ON jobs(source,day,symbol)
    WHERE state='complete' AND bars IS NOT NULL;

-- A demand changes order only. The shared job owns the lease and all evidence.
CREATE TABLE IF NOT EXISTS task_demands (
    day TEXT NOT NULL,
    symbol TEXT NOT NULL,
    task_sha256 TEXT NOT NULL,
    priority INTEGER NOT NULL DEFAULT 100,
    created_ms INTEGER NOT NULL,
    PRIMARY KEY (day, symbol, task_sha256)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS active_task_demands
    ON task_demands(priority DESC, created_ms ASC, day ASC, symbol ASC);
CREATE INDEX IF NOT EXISTS demands_by_task ON task_demands(task_sha256);

-- Keep the v1 job/receipt layout unchanged. A finite priority may only affect
-- the approved identity, and a released task leaves no priority metadata.
CREATE TABLE IF NOT EXISTS reference_terms (
    day TEXT NOT NULL, symbol TEXT NOT NULL, task_sha256 TEXT NOT NULL,
    version TEXT NOT NULL, con_id INTEGER, expires_ms INTEGER NOT NULL,
    PRIMARY KEY(day,symbol,task_sha256)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS expiring_reference_terms ON reference_terms(expires_ms);
CREATE TRIGGER IF NOT EXISTS release_reference_terms AFTER DELETE ON task_demands
BEGIN
    DELETE FROM reference_terms WHERE day=OLD.day AND symbol=OLD.symbol AND task_sha256=OLD.task_sha256;
END;
