-- Separate from both the immutable live evidence and the rotating radar alerts.
CREATE TABLE IF NOT EXISTS option_owner(
 id INTEGER PRIMARY KEY CHECK(id=1),version INTEGER NOT NULL,license TEXT NOT NULL,settings TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS work(
 day TEXT NOT NULL,root TEXT NOT NULL,kind TEXT NOT NULL,lo INTEGER NOT NULL,hi INTEGER NOT NULL,
 state TEXT NOT NULL DEFAULT 'waiting',attempts INTEGER NOT NULL DEFAULT 0,next_ns INTEGER NOT NULL DEFAULT 0,
 rows INTEGER NOT NULL DEFAULT 0,completed_ns INTEGER,reason TEXT,PRIMARY KEY(day,root,kind,lo,hi)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS due ON work(next_ns,day,root) WHERE state IN ('waiting','retry');
CREATE INDEX IF NOT EXISTS problems ON work(state,kind,root,reason) WHERE state IN ('blocked','retry');
CREATE INDEX IF NOT EXISTS bars_due ON work(day,hi,root) WHERE kind='ohlc_live' AND state IN ('waiting','retry');
CREATE INDEX IF NOT EXISTS bars_served ON work(day,root,hi DESC)
 WHERE kind='ohlc_live' AND attempts>0;
CREATE TABLE IF NOT EXISTS ohlc_discovery(day TEXT PRIMARY KEY) WITHOUT ROWID;
-- Minute of the opening timestamp, ET. No inferred trades, prices or volume.
CREATE TABLE IF NOT EXISTS option_bars(
 day TEXT NOT NULL,root TEXT NOT NULL,expiry TEXT NOT NULL,strike INTEGER NOT NULL,right TEXT NOT NULL,
 minute INTEGER NOT NULL,open TEXT,high TEXT,low TEXT,close TEXT,volume INTEGER NOT NULL,trades INTEGER NOT NULL,
 available_ns INTEGER NOT NULL,provisional INTEGER NOT NULL,
 batch INTEGER NOT NULL,
 PRIMARY KEY(day,root,expiry,strike,right,minute)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS preliminary ON option_bars(day,root,minute) WHERE provisional=1 AND volume>0;
-- One monotonically increasing identity per committed response. Distinguishes
-- a duplicate within one CSV from an operator's idempotent historical recheck.
CREATE TABLE IF NOT EXISTS bar_sequence(id INTEGER PRIMARY KEY CHECK(id=1),seq INTEGER NOT NULL);
INSERT OR IGNORE INTO bar_sequence VALUES(1,0);
-- Only the active follow worker writes this single, market-data-free row.
CREATE TABLE IF NOT EXISTS option_health(
 id INTEGER PRIMARY KEY CHECK(id=1),pid INTEGER NOT NULL,updated_ns INTEGER NOT NULL,
 min_free_mb INTEGER NOT NULL,blocked INTEGER NOT NULL,retrying INTEGER NOT NULL,
 due INTEGER NOT NULL,pending INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS source_days(
 day TEXT NOT NULL,root TEXT NOT NULL,interruptions INTEGER NOT NULL DEFAULT 0,
 conflicts INTEGER NOT NULL DEFAULT 0,released INTEGER NOT NULL DEFAULT 0,
 PRIMARY KEY(day,root)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS revisions(
 day TEXT NOT NULL,root TEXT NOT NULL,minute INTEGER NOT NULL,revision INTEGER NOT NULL,rejected INTEGER NOT NULL,
 PRIMARY KEY(day,root,minute)) WITHOUT ROWID;
-- Membership in the provider's dated quoted directory, independent of OI and Greeks.
CREATE TABLE IF NOT EXISTS quoted_contracts(
 day TEXT NOT NULL,root TEXT NOT NULL,expiry TEXT NOT NULL,strike INTEGER NOT NULL,
 right TEXT NOT NULL,available_ns INTEGER NOT NULL,
 PRIMARY KEY(day,root,expiry,strike,right)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS contracts(
 day TEXT NOT NULL,root TEXT NOT NULL,expiry TEXT NOT NULL,strike INTEGER NOT NULL,right TEXT NOT NULL,
 oi INTEGER,publication_ms INTEGER,oi_ns INTEGER,eod TEXT,latest TEXT,
 PRIMARY KEY(day,root,expiry,strike,right)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS greeks(
 day TEXT NOT NULL,root TEXT NOT NULL,expiry TEXT NOT NULL,strike INTEGER NOT NULL,right TEXT NOT NULL,
 ms INTEGER NOT NULL,body TEXT NOT NULL,PRIMARY KEY(day,root,expiry,strike,right,ms)) WITHOUT ROWID;
-- Never coalesce unlike sequence numbers or overwrite the first live pairing.
CREATE TABLE IF NOT EXISTS pairs(
 id INTEGER PRIMARY KEY,day TEXT NOT NULL,root TEXT NOT NULL,ms INTEGER NOT NULL,
 expiry TEXT NOT NULL,strike INTEGER NOT NULL,right TEXT NOT NULL,
 seq INTEGER NOT NULL,exchange INTEGER NOT NULL,condition INTEGER NOT NULL,
 live TEXT,ordered TEXT,strict TEXT,inclusive TEXT,disputed INTEGER NOT NULL DEFAULT 0,
 unusual INTEGER NOT NULL DEFAULT 0,cluster TEXT,quality TEXT NOT NULL DEFAULT 'unknown',
 UNIQUE(day,root,ms,expiry,strike,right,seq,exchange,condition));
CREATE INDEX IF NOT EXISTS by_contract ON pairs(day,root,expiry,strike,right,ms,id);
CREATE INDEX IF NOT EXISTS by_time ON pairs(day,root,ms,id);
CREATE INDEX IF NOT EXISTS by_large ON pairs(day,root,ms,id) WHERE unusual=1;
CREATE TABLE IF NOT EXISTS minutes(
 day TEXT NOT NULL,root TEXT NOT NULL,expiry TEXT NOT NULL,strike INTEGER NOT NULL,right TEXT NOT NULL,
 minute INTEGER NOT NULL,body TEXT NOT NULL,PRIMARY KEY(day,root,expiry,strike,right,minute)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS by_minute ON minutes(day,root,minute);
CREATE TABLE IF NOT EXISTS checks(
 day TEXT NOT NULL,root TEXT NOT NULL,minute INTEGER NOT NULL,body TEXT NOT NULL,
 PRIMARY KEY(day,root,minute)) WITHOUT ROWID;
-- Pending projections survive a clean shutdown or crash after a batch commit.
CREATE TABLE IF NOT EXISTS dirty(day TEXT NOT NULL,root TEXT NOT NULL,PRIMARY KEY(day,root)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS reports(day TEXT NOT NULL,root TEXT NOT NULL,body TEXT NOT NULL,
 PRIMARY KEY(day,root)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS cells(day TEXT NOT NULL,root TEXT NOT NULL,expiry TEXT NOT NULL,
 strike INTEGER NOT NULL,right TEXT NOT NULL,last_trade TEXT NOT NULL,body TEXT NOT NULL,
 PRIMARY KEY(day,root,expiry,strike,right)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS strikes ON cells(day,root,strike,expiry,right);
CREATE INDEX IF NOT EXISTS history ON cells(root,expiry,strike,right,day);
CREATE TABLE IF NOT EXISTS schedules(
 identity TEXT PRIMARY KEY,through_day TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS overdue ON work(day,kind) WHERE kind='ordered' AND state IN ('waiting','retry');
CREATE TABLE IF NOT EXISTS scanned(day TEXT NOT NULL,root TEXT NOT NULL,PRIMARY KEY(day,root)) WITHOUT ROWID;
-- Reinstall on upgrade. Bar-only state is read directly and never rebuilds the chain.
DROP TRIGGER IF EXISTS task_state;
CREATE TRIGGER task_state AFTER UPDATE OF state ON work
WHEN NEW.root!='*' AND NEW.kind NOT IN ('ohlc','ohlc_live','chain') BEGIN
 INSERT OR IGNORE INTO dirty VALUES(NEW.day,NEW.root);
END;
CREATE INDEX IF NOT EXISTS new_due ON work(day DESC,CASE WHEN kind='ordered' THEN 0 WHEN kind='oi' THEN 1 ELSE 2 END,next_ns DESC,root,lo)
 WHERE state IN ('waiting','retry');
CREATE INDEX IF NOT EXISTS old_due ON work(day,next_ns,root,lo) WHERE state IN ('waiting','retry');
CREATE TABLE IF NOT EXISTS active_scope(identity TEXT PRIMARY KEY);
CREATE TABLE IF NOT EXISTS restored(
 day TEXT NOT NULL,root TEXT NOT NULL,partition_key TEXT NOT NULL,digest TEXT NOT NULL,rejected INTEGER NOT NULL,
 PRIMARY KEY(day,root)) WITHOUT ROWID;
-- A zero-valued non-correction is not a fill. Keep its identity for the
-- audit, counting repeat HTTP deliveries of the same method only once.
CREATE TABLE IF NOT EXISTS rejected_history(
 day TEXT NOT NULL,root TEXT NOT NULL,kind TEXT NOT NULL,ms INTEGER NOT NULL,
 expiry TEXT NOT NULL,strike INTEGER NOT NULL,right TEXT NOT NULL,
 seq INTEGER NOT NULL,exchange INTEGER NOT NULL,condition INTEGER NOT NULL,
 PRIMARY KEY(day,root,kind,ms,expiry,strike,right,seq,exchange,condition)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS stream_status(
 day TEXT NOT NULL,root TEXT NOT NULL,invalid INTEGER NOT NULL,open INTEGER NOT NULL,
 PRIMARY KEY(day,root)) WITHOUT ROWID;
DROP TRIGGER IF EXISTS task_planned;
CREATE TRIGGER task_planned AFTER INSERT ON work
WHEN NEW.root!='*' AND NEW.kind NOT IN ('ohlc','ohlc_live','chain')
 AND EXISTS(SELECT 1 FROM reports WHERE day=NEW.day AND root=NEW.root)
BEGIN
 INSERT OR IGNORE INTO dirty VALUES(NEW.day,NEW.root);
END;

-- Provider cooldown survives an option writer restart.
CREATE TABLE IF NOT EXISTS terminal_pause(
 id INTEGER PRIMARY KEY CHECK(id=1), until_ns INTEGER NOT NULL);
-- Product-specific observation. Never equate this set to the entire listed market.
CREATE TABLE IF NOT EXISTS observed_series(
 day TEXT NOT NULL,product TEXT NOT NULL,name TEXT NOT NULL,root TEXT NOT NULL,expiry TEXT NOT NULL,
 underlying TEXT NOT NULL,seen_ns INTEGER NOT NULL,PRIMARY KEY(day,product,name)) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS series_history ON observed_series(root,day,seen_ns);
CREATE TABLE IF NOT EXISTS amount_repairs(
 day TEXT NOT NULL,root TEXT NOT NULL,generation TEXT NOT NULL,reason TEXT NOT NULL,
 completed_ns INTEGER,PRIMARY KEY(day,root,generation)) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS amount_versions(
 version TEXT PRIMARY KEY) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS amount_cursor(
 id INTEGER PRIMARY KEY CHECK(id=1), source TEXT NOT NULL, newest INTEGER NOT NULL,
 count INTEGER NOT NULL, version TEXT NOT NULL);
