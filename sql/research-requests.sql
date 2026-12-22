-- Local admin inbox and read model only. Never place SQLite on Drive.
PRAGMA foreign_keys=ON;
CREATE TABLE IF NOT EXISTS requests (
    digest TEXT PRIMARY KEY NOT NULL,
    research_id TEXT NOT NULL,
    version INTEGER NOT NULL,
    canonical TEXT NOT NULL,
    created INTEGER NOT NULL,
    UNIQUE (research_id, version)
) STRICT;
CREATE TABLE IF NOT EXISTS controls (
    digest TEXT NOT NULL REFERENCES requests(digest),
    revision INTEGER NOT NULL,
    action TEXT NOT NULL,
    value INTEGER NOT NULL,
    created INTEGER NOT NULL,
    PRIMARY KEY (digest, revision)
) STRICT;
CREATE TABLE IF NOT EXISTS summaries (
    digest TEXT PRIMARY KEY NOT NULL REFERENCES requests(digest),
    revision INTEGER NOT NULL,
    snapshot TEXT NOT NULL
) STRICT;
