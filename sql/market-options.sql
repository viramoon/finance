-- Private trade evidence. No retention based on expiry or alert thresholds.
CREATE TABLE IF NOT EXISTS tape_owner (
    id INTEGER PRIMARY KEY CHECK(id=1), version INTEGER NOT NULL CHECK(version=1),
    license TEXT NOT NULL
);
CREATE TABLE IF NOT EXISTS prints (
    day TEXT NOT NULL, symbol TEXT NOT NULL, ms INTEGER NOT NULL, contract TEXT NOT NULL,
    seq INTEGER NOT NULL, exchange INTEGER NOT NULL, condition INTEGER NOT NULL,
    received_ns INTEGER NOT NULL, payload TEXT NOT NULL,
    PRIMARY KEY(day, symbol, ms, contract, seq, exchange, condition)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS tape_days (
    day TEXT PRIMARY KEY, connections INTEGER NOT NULL DEFAULT 0,
    interruptions INTEGER NOT NULL DEFAULT 0, invalid INTEGER NOT NULL DEFAULT 0,
    duplicates INTEGER NOT NULL DEFAULT 0, conflicts INTEGER NOT NULL DEFAULT 0,
    last_ns INTEGER, active INTEGER NOT NULL DEFAULT 0,
    sealed INTEGER NOT NULL DEFAULT 0
);
CREATE TABLE IF NOT EXISTS tape_series (
    day TEXT NOT NULL, symbol TEXT NOT NULL, trades INTEGER NOT NULL,
    unpaired INTEGER NOT NULL, corrections INTEGER NOT NULL,
    first_ms INTEGER NOT NULL, last_ms INTEGER NOT NULL,
    archive TEXT, minute_archive TEXT,
    PRIMARY KEY(day,symbol)
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS tape_intervals (
    id INTEGER PRIMARY KEY, day TEXT NOT NULL, start_ns INTEGER NOT NULL,
    end_ns INTEGER, reason TEXT
);
CREATE TABLE IF NOT EXISTS print_conflicts (
    day TEXT NOT NULL, symbol TEXT NOT NULL, contract TEXT NOT NULL,
    received_ns INTEGER NOT NULL, payload TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS conflicted_roots ON print_conflicts(day,symbol);
-- Revision hints for downstream readers. A late insert invalidates its
-- minute, without a secondary index on every full-market print.
CREATE TABLE IF NOT EXISTS tape_minutes (
    day TEXT NOT NULL, root TEXT NOT NULL, minute INTEGER NOT NULL,
    revision INTEGER NOT NULL, PRIMARY KEY(day,root,minute)
) WITHOUT ROWID;
