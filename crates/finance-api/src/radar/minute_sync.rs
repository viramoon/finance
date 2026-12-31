//! Single-owner IBKR reference queue. Historical stock rows remain readable.
use super::{
    Config,
    config::BackfillHealth,
    model::Minutes,
    session::{self, Clock},
};
use crate::read_store;
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Duration, NaiveDate, Utc};
use finance_collector::radar::{
    bars::{MIN_SPARSE_CONFIRMATIONS, OPEN, SettledSparse, aggregate_session},
    valid_root,
};
use finance_ib::market::{MarketError, RadarContract, option_market_time};
use rusqlite::{Connection, OptionalExtension, params};
use sha2::{Digest, Sha256};
use std::{
    path::Path,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
};
use tokio::sync::{mpsc, oneshot, watch};
mod references;
mod schema;
mod windows;
pub(super) use references::{reference_kind, valid_references};
pub(super) use windows::minute_at;

const DB: &str = "market-radar/minutes-v1.sqlite";
const LEASE_MS: i64 = 180_000;

fn terminal(error: MarketError) -> Option<&'static str> {
    match error {
        MarketError::NotEntitled => Some("not_entitled"),
        MarketError::InvalidRequest => Some("invalid"),
        MarketError::ExpiredContract => Some("outside_lifecycle"),
        MarketError::UnconfirmedContract => Some("contract"),
        _ => None,
    }
}

fn refusal(cause: &str) -> MarketError {
    match cause {
        "not_entitled" => MarketError::NotEntitled,
        "contract" => MarketError::UnconfirmedContract,
        "outside_lifecycle" => MarketError::ExpiredContract,
        _ => MarketError::InvalidRequest,
    }
}

pub(super) struct Store {
    managed: Option<Vec<super::managed::Page>>,
    db: Connection,
    reader: Arc<std::sync::Mutex<Connection>>,
    cfg: Arc<Config>,
    planned: NaiveDate,
    latest: NaiveDate,
    turn: u32,
    promotions: u8,
    health: BackfillHealth,
}

#[derive(Debug)]
pub(super) struct Job {
    pub day: NaiveDate,
    pub symbol: String,
    pub venue: String,
    pub con_id: Option<i32>,
    pub clock: Clock,
    attempt: i64,
    closed_attempt: i64,
    close_ms: i64,
}

#[derive(Debug, Clone)]
pub(super) struct Identity {
    venue: String,
    con_id: i32,
}

impl Identity {
    pub fn confirmed(contract: &RadarContract) -> Option<Self> {
        Some(Self {
            venue: contract.history_venue()?.to_owned(),
            con_id: contract.con_id(),
        })
    }
    pub(super) fn matches(&self, venue: &str, id: Option<i32>) -> bool {
        self.con_id > 0
            && id.is_none_or(|v| v == self.con_id)
            && (venue == self.venue
                || matches!(
                    (venue, self.venue.as_str()),
                    ("NASDAQ", "ISLAND") | ("ISLAND", "NASDAQ")
                ))
    }
}

pub(super) struct Page {
    pub day: NaiveDate,
    pub symbol: String,
    pub identity: Identity,
    pub minutes: Minutes,
}

// Compute the offset for the requested date, not for the requesting process.
// At the US cash close there is no ambiguity from DST transitions.
fn cutoff(day: NaiveDate, cfg: &Config) -> Result<Clock> {
    let end = session::close(day, cfg);
    ensure!(end > OPEN, "not a trading session");
    let utc = day
        .and_hms_opt(0, 0, 0)
        .context("invalid session")?
        .and_utc()
        + Duration::minutes(i64::from(end))
        + Duration::seconds(3);
    let shifted = option_market_time(utc)?;
    let at = Clock::at(utc + (utc.naive_utc() - shifted), cfg);
    ensure!(
        at.day == day && at.settled() == end,
        "invalid session clock"
    );
    Ok(at)
}

fn check_db(db: &Connection, cfg: &Config) -> Result<NaiveDate> {
    let ib = cfg.ib.as_ref().context("missing IB history grant")?;
    let (license, through, planned): (String, String, String) = db.query_row(
        "SELECT ib_license,through_day,planned_through FROM handoff WHERE id=1 AND version=1",
        [],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?)),
    )?;
    let (through, planned) = (through.parse::<NaiveDate>()?, planned.parse::<NaiveDate>()?);
    ensure!(
        license == ib.access.license.as_str() && through <= planned,
        "IB history handoff does not match the active grant"
    );
    // A reference-only handoff has no stock roster.
    Ok(planned)
}

impl Store {
    pub fn check(root: &Path, cfg: &Config) -> Result<()> {
        if cfg.ib.as_ref().is_some_and(|b| b.full_market.is_some()) {
            let db = read_store::open(root, Path::new(DB))
                .map_err(|_| anyhow::anyhow!("cannot open IB history"))?
                .context("initialize the IB universe with finance-ingest first")?;
            check_db(&db, cfg)?;
            if read_store::has_table(&db, "reference_scope")? {
                references::checked_scope(&db, cfg)?;
            }
        }
        Ok(())
    }
    pub fn open(root: &Path, cfg: Arc<Config>) -> Result<Option<Self>> {
        Self::check(root, &cfg)?;
        if cfg.ib.as_ref().is_none_or(|b| b.full_market.is_none()) {
            return Ok(None);
        }
        let mut db = read_store::open_queue(root, Path::new(DB))
            .map_err(|_| anyhow::anyhow!("invalid IB history store"))?;
        let planned = check_db(&db, &cfg)?;
        db.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;")?;
        // Apply the same idempotent demand DDL to pre-existing handoffs.
        schema::prepare(&mut db, &cfg)?;
        // Existing handoffs may hold a pacing notice from an older writer.
        db.execute_batch(
            "CREATE TABLE IF NOT EXISTS history_gate(
                id INTEGER PRIMARY KEY CHECK(id=1), shared_ms INTEGER NOT NULL, background_ms INTEGER NOT NULL);
             INSERT OR IGNORE INTO history_gate SELECT 1,pause_until,0 FROM handoff WHERE id=1;
             CREATE TABLE IF NOT EXISTS early_denials(
                day TEXT NOT NULL,symbol TEXT NOT NULL,venue TEXT NOT NULL,con_id INTEGER NOT NULL,
                cause TEXT NOT NULL,PRIMARY KEY(day,symbol,con_id)) WITHOUT ROWID;
             CREATE TABLE IF NOT EXISTS retired_pages(
                day TEXT NOT NULL,symbol TEXT NOT NULL,expected INTEGER,actual INTEGER,
                updated_ns INTEGER,con_id INTEGER,bars BLOB,cause TEXT NOT NULL);
             CREATE TABLE IF NOT EXISTS sparse_confirmations(
                day TEXT NOT NULL,symbol TEXT NOT NULL,digest TEXT NOT NULL,
                passes INTEGER NOT NULL,updated_ms INTEGER NOT NULL,
                PRIMARY KEY(day,symbol)) WITHOUT ROWID;
             CREATE INDEX IF NOT EXISTS ready_sparse_to_archive ON jobs(source,day,symbol)
                WHERE state='sparse' AND archive IS NULL;
             CREATE INDEX IF NOT EXISTS staged_sparse_minutes ON jobs(source,day,symbol)
                WHERE state='sparse' AND bars IS NOT NULL;"
        )?;
        let latest = db
            .query_row(
                "SELECT max(?1,coalesce((SELECT max(day) FROM jobs),?1))",
                [planned.to_string()],
                |r| r.get::<_, String>(0),
            )?
            .parse()?;
        let mut cfg = cfg;
        let managed = super::managed::current(&cfg, super::managed::now()).map(|p| p.history);
        if let Some(rows) = &managed {
            let today = windows::day_limit(Clock::at(Utc::now(), &cfg));
            references::window(&mut db, Arc::make_mut(&mut cfg), rows, today)?;
        } else {
            references::reconcile(&mut db, &cfg, latest)?;
        }
        let reader = read_store::open(root, Path::new(DB))
            .map_err(|_| anyhow::anyhow!("cannot open history permissions"))?
            .context("missing history permissions")?;
        reader.busy_timeout(std::time::Duration::from_millis(100))?;
        Ok(Some(Self {
            managed,
            db,
            reader: Arc::new(std::sync::Mutex::new(reader)),
            cfg,
            planned,
            // A single on-demand symbol beyond the cursor is not proof that
            // the entire roster for that day has been planned. Re-seed on open.
            latest: planned,
            health: BackfillHealth::from_env(),
            turn: 0,
            promotions: 0,
        }))
    }

    fn plan(&mut self, now: Clock) -> Result<()> {
        let limit = if self.cfg.references_only {
            windows::day_limit(now)
        } else {
            now.day
        };
        if let Some(snapshot) = &self.managed {
            let Some(plan) = super::managed::current(&self.cfg, super::managed::now()) else {
                return Ok(());
            };
            if snapshot != &plan.history || self.latest < limit {
                references::window(
                    &mut self.db,
                    Arc::make_mut(&mut self.cfg),
                    &plan.history,
                    limit,
                )?;
                self.managed = Some(plan.history);
                self.latest = limit;
            }
            return references::promote(&mut self.db, &self.cfg, now.utc.timestamp_millis());
        }
        // Limit each pass so a long outage cannot monopolize the writer.
        // Seed today's jobs before walking years of dated membership. The
        // contiguous watermark must still visit every intervening day.
        for i in 0..3 {
            if self.planned >= limit {
                break;
            }
            let ahead = i == 0 && self.latest < limit && (limit - self.planned).num_days() > 3;
            let day = if ahead {
                limit
            } else {
                self.planned.succ_opt().context("invalid handoff day")?
            };
            let tx = self
                .db
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            references::plan(&tx, &self.cfg, day)?;
            if !self.cfg.references_only && session::close(day, &self.cfg) > 0 {
                let end = cutoff(day, &self.cfg)?;
                tx.execute(
                    "INSERT OR IGNORE INTO jobs(day,symbol,venue,asset,con_id,source,expected,state,due_ms)
                    SELECT ?1,symbol,venue,asset,con_id,'ibkr',?2,'waiting',?3 FROM listings
                    WHERE since<=?1 AND (until_day IS NULL OR until_day>=?1)",
                    params![
                        day.to_string(),
                        end.close - OPEN,
                        // Idle intraday requests can fetch the first closed bar at 09:31:03.
                        (end.utc - Duration::minutes(i64::from(end.close - OPEN - 1)))
                            .timestamp_millis()
                    ],
                )?;
            }
            // Preserve legacy stock denials without applying them to a frozen row.
            let denials = if self.cfg.references_only {
                "WHERE day=?1 AND symbol IN (SELECT symbol FROM reference_scope WHERE since<=?1)"
            } else {
                "WHERE day=?1"
            };
            {
                let mut stmt = tx.prepare(&format!(
                    "SELECT symbol,venue,con_id,cause FROM early_denials {denials}"
                ))?;
                let mut rows = stmt.query([day.to_string()])?;
                while let Some(row) = rows.next()? {
                    let identity = Identity {
                        venue: row.get(1)?,
                        con_id: row.get(2)?,
                    };
                    Self::block(
                        &tx,
                        &day.to_string(),
                        &row.get::<_, String>(0)?,
                        &identity,
                        &row.get::<_, String>(3)?,
                    )?;
                }
            }
            tx.execute(
                &format!("DELETE FROM early_denials {denials}"),
                [day.to_string()],
            )?;
            if ahead {
                tx.commit()?;
                self.latest = day;
                continue;
            }
            tx.execute(
                "UPDATE handoff SET planned_through=?1 WHERE id=1",
                [day.to_string()],
            )?;
            tx.commit()?;
            self.planned = day;
            self.latest = self.latest.max(day);
        }
        Ok(())
    }

    fn job_filter(&self) -> &'static str {
        if self.managed.is_some() {
            "AND j.asset IN ('index','future') AND j.source='ibkr' AND EXISTS(
              SELECT 1 FROM finite_window w WHERE w.name=j.symbol AND j.day BETWEEN w.first AND w.last
              AND (j.con_id IS NULL OR j.con_id=w.con_id))"
        } else if self.cfg.references_only {
            "AND asset IN ('index','future') AND source='ibkr'"
        } else {
            ""
        }
    }

    fn due(&self) -> Result<Option<i64>> {
        Ok(self.db.query_row(
            &format!(
                "SELECT max(pause_until,shared_ms,background_ms,
                        (SELECT min(due_ms) FROM jobs j WHERE due_ms IS NOT NULL {}))
            FROM handoff JOIN history_gate USING(id) WHERE id=1",
                self.job_filter()
            ),
            [],
            |r| r.get(0),
        )?)
    }

    fn reserve(&mut self, now: Clock) -> Result<Option<Job>> {
        let ms = now.utc.timestamp_millis();
        // Offline ledger planning is also used for replay. The connected
        // Queue requires a signal before reservation and each outbound call.
        if self.due()?.is_none_or(|at| at > ms)
            || (self.health.0.is_some() && !self.health.available(now.utc.timestamp()))
        {
            return Ok(None);
        }
        let filter = self.job_filter();
        let limit = if self.cfg.references_only {
            windows::day_limit(now)
        } else {
            now.day
        };
        let options = self
            .cfg
            .ib
            .as_ref()
            .and_then(|b| b.full_market.as_ref())
            .context("history disabled")?;
        let tx = self
            .db
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        // During an overnight session the newest due future belongs to the
        // next trade date. Keep the fourth turn for older pages.
        let latest = if self.cfg.references_only {
            Some(limit)
        } else if now.after() && now.settled() == now.close {
            Some(now.day)
        } else {
            session::prior(now.day, &self.cfg)
        };
        let decode = |r: &rusqlite::Row<'_>| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?,
                r.get::<_, Option<i32>>(3)?,
                r.get::<_, i64>(4)?,
                r.get::<_, u16>(5)?,
                r.get::<_, i64>(6)?,
                r.get::<_, String>(7)?,
            ))
        };
        // A managed binding must still match the current generation. Never
        // promote a released or expired task, even if its collector is idle.
        let demand = if self.managed.is_some() {
            "AND EXISTS (SELECT 1 FROM reference_terms t JOIN finite_window w
               ON w.name=t.symbol AND w.con_id=t.con_id AND w.version=t.version
               WHERE t.day=d.day AND t.symbol=d.symbol AND t.task_sha256=d.task_sha256
               AND t.expires_ms>?1)"
        } else if self.cfg.references_only {
            "AND EXISTS (SELECT 1 FROM reference_terms t WHERE t.day=d.day AND t.symbol=d.symbol
               AND t.task_sha256=d.task_sha256 AND t.con_id IS NULL AND t.expires_ms>?1)"
        } else {
            ""
        };
        // Iterate the small demand index first. Multiple manifests share a
        // single job and its existing due time, including a live worker lease.
        let mut row = tx
            .query_row(
                &format!("SELECT j.day,j.symbol,j.venue,j.con_id,j.tries,j.expected,j.closed_tries,j.asset
             FROM task_demands d CROSS JOIN jobs j ON j.day=d.day AND j.symbol=d.symbol
             WHERE ?3<8 AND j.due_ms<=?1 AND j.day<=?2 AND j.source='ibkr'
               AND j.state IN ('waiting','retry','running') {filter} {demand}
             ORDER BY d.priority DESC,d.created_ms ASC,j.due_ms ASC,j.day ASC,j.symbol ASC LIMIT 1"),
                params![ms, limit.to_string(), self.promotions],
                decode,
            )
            .optional()?;
        // Bound promotion bursts without consuming any of the regular 3:1 turns.
        if row.is_some() {
            self.promotions += 1;
        } else {
            self.promotions = 0;
            self.turn = self.turn.wrapping_add(1);
            if let Some(day) = latest.filter(|_| !self.turn.is_multiple_of(4)) {
                row = tx
                    .query_row(
                        &format!("SELECT day,symbol,venue,con_id,tries,expected,closed_tries,asset FROM jobs j
                     WHERE due_ms<=?1 AND day=?2 {filter} ORDER BY due_ms,symbol LIMIT 1"),
                        params![ms, day.to_string()],
                        decode,
                    )
                    .optional()?;
            }
            if row.is_none() {
                row = tx
                    .query_row(
                        &format!("SELECT day,symbol,venue,con_id,tries,expected,closed_tries,asset FROM jobs j
                     WHERE due_ms<=?1 AND day<=?2 {filter} ORDER BY due_ms,day,symbol LIMIT 1"),
                        params![ms, limit.to_string()],
                        decode,
                    )
                    .optional()?;
            }
        }
        let Some((date, symbol, venue, con_id, tries, expected, closed, asset)) = row else {
            return Ok(None);
        };
        let day = date.parse()?;
        if matches!(asset.as_str(), "index" | "future")
            && !references::matches(&self.cfg, &symbol, &venue, &asset, day)
        {
            // A legacy retry command may have revived an out-of-scope row.
            // Quarantine only that row and preserve historical equity evidence.
            tx.execute(
                "UPDATE jobs SET state='blocked',cause='unselected',due_ms=NULL
                WHERE day=? AND symbol=? AND source='ibkr'",
                params![date, symbol],
            )?;
            tx.commit()?;
            return Ok(None);
        }
        if windows::too_old(&symbol, now.day) {
            tx.execute(
                "UPDATE jobs SET state='blocked',cause='outside_lifecycle',due_ms=NULL
                WHERE symbol=? AND source='ibkr' AND asset='future' AND due_ms IS NOT NULL",
                [&symbol],
            )?;
            tx.commit()?;
            return Ok(None);
        }
        let actual_close = windows::close(day, &symbol, &self.cfg);
        if actual_close != OPEN + expected {
            // Do not mix a prior cash-hours VX page into a new overnight page.
            // Scope calendar repairs to the affected series on a live worker.
            if self.cfg.references_only {
                if actual_close > OPEN {
                    tx.execute("INSERT INTO retired_pages
                        SELECT day,symbol,expected,actual,updated_ns,con_id,bars,'calendar'
                        FROM jobs WHERE day=? AND symbol=? AND actual>0 AND cause='calendar_reviewed'",
                        params![date,symbol])?;
                    tx.execute("UPDATE jobs SET actual=0,bars=NULL,daily=NULL,updated_ns=NULL,closed_tries=0,expected=?3
                        WHERE day=?1 AND symbol=?2 AND (actual=0 OR cause='calendar_reviewed')",
                        params![date,symbol,actual_close-OPEN])?;
                }
                tx.execute(
                    "DELETE FROM sparse_confirmations WHERE day=? AND symbol=?",
                    params![date, symbol],
                )?;
                tx.execute(
                    "UPDATE jobs SET state='blocked',cause='calendar',due_ms=NULL
                    WHERE day=?1 AND symbol=?2 AND expected+?3!=?4",
                    params![date, symbol, OPEN, actual_close],
                )?;
                tx.commit()?;
                return Ok(None);
            }
            // A calendar change must not destroy prior observations or take
            // other sessions out of service. Empty jobs can safely be resized.
            if actual_close > OPEN {
                // A reviewed calendar change needs a fresh coherent page.
                // Keep the prior evidence out of the new daily coverage.
                tx.execute(
                    "INSERT INTO retired_pages
                    SELECT day,symbol,expected,actual,updated_ns,con_id,bars,'calendar'
                    FROM jobs WHERE day=?1 AND source='ibkr' AND cause='calendar_reviewed'
                    AND state='retry' AND expected!=?2 AND actual>0",
                    params![date, actual_close - OPEN],
                )?;
                tx.execute(
                    "UPDATE jobs SET actual=0,bars=NULL,daily=NULL,updated_ns=NULL,closed_tries=0
                    WHERE day=?1 AND source='ibkr' AND cause='calendar_reviewed'
                    AND state='retry' AND expected!=?2",
                    params![date, actual_close - OPEN],
                )?;
                tx.execute(
                    "DELETE FROM sparse_confirmations WHERE day=?1",
                    params![date],
                )?;
                tx.execute(
                    "UPDATE jobs SET expected=?2 WHERE day=?1 AND source='ibkr'
                    AND actual=0 AND state!='blocked'",
                    params![date, actual_close - OPEN],
                )?;
            }
            tx.execute(
                "UPDATE jobs SET state='blocked',cause='calendar',due_ms=NULL
                WHERE day=?1 AND source='ibkr'
                AND (state NOT IN ('complete','sparse','blocked') OR (state='sparse' AND archive IS NULL))
                AND expected+?2!=?3",
                params![date, OPEN, actual_close],
            )?;
            tx.commit()?;
            return Ok(None);
        }
        let end = windows::end(day, &symbol, &self.cfg)?;
        let close_ms = end.utc.timestamp_millis();
        if self.cfg.references_only && ms < windows::first_due(end) {
            // A reviewed refusal can become due before this trade date opens.
            tx.execute(
                "UPDATE jobs SET due_ms=? WHERE day=? AND symbol=?",
                params![windows::first_due(end), date, symbol],
            )?;
            tx.commit()?;
            return Ok(None);
        }
        // Don't dispatch a partial request just as the final minute settles.
        if (close_ms - 5_000..close_ms).contains(&ms) {
            return Ok(None);
        }
        let clock = windows::at(now, end)?;
        ensure!(
            valid_root(&symbol)
                && references::matches(&self.cfg, &symbol, &venue, &asset, day)
                && clock.day == day
                && clock.settled() > OPEN
                && end.close - OPEN == expected,
            "inconsistent historical session"
        );
        let closed_attempt = closed + i64::from(ms >= close_ms);
        tx.execute("UPDATE jobs SET state='running',tries=tries+1, due_ms=?3, cause='in_flight',closed_tries=?4 WHERE day=?1 AND symbol=?2 AND source='ibkr'",
            params![date,symbol,ms+LEASE_MS,closed_attempt])?;
        tx.execute(
            "UPDATE handoff SET pause_until=?1 WHERE id=1",
            [ms + options.interval_ms],
        )?;
        tx.commit()?;
        Ok(Some(Job {
            day,
            symbol,
            venue,
            con_id,
            clock,
            attempt: tries + 1,
            closed_attempt,
            close_ms,
        }))
    }

    fn pause(&self, ms: i64) -> Result<()> {
        let tx = self.db.unchecked_transaction()?;
        tx.execute(
            "UPDATE history_gate SET shared_ms=max(shared_ms,?1) WHERE id=1",
            [ms + 60_000],
        )?;
        tx.execute(
            "UPDATE handoff SET pause_until=max(pause_until,?1) WHERE id=1",
            [ms + 60_000],
        )?;
        tx.commit()?;
        Ok(())
    }

    // Admission happens after the contract lookup, just before the wire
    // request. A lease time alone is not a reliable start time.
    fn admit(
        &mut self,
        request: &Request,
        now: impl FnOnce() -> i64,
    ) -> Result<Result<i64, MarketError>> {
        let tx = self
            .db
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let ms = now();
        let ready = Self::permission(&tx, request, ms)?;
        if !matches!(ready, Ok(0)) {
            return Ok(ready);
        }
        if self.managed.is_some() {
            let Some(plan) = super::managed::current(&self.cfg, super::managed::now()) else {
                return Ok(Err(MarketError::InvalidRequest));
            };
            let Some(page) = plan.page(&request.symbol, request.day) else {
                return Ok(Err(MarketError::NotEntitled));
            };
            if plan.history_slots == 0
                || !request
                    .identity
                    .as_ref()
                    .is_some_and(|id| id.matches(&page.binding.venue, Some(page.binding.con_id)))
            {
                return Ok(Err(MarketError::UnconfirmedContract));
            }
            let key = params![page.binding.con_id, request.day.to_string()];
            let last: Option<i64> = tx
                .query_row(
                    "SELECT sent FROM finite_sent WHERE con_id=? AND day=?",
                    key,
                    |r| r.get(0),
                )
                .optional()?;
            if let Some(t) = last
                && t + 15_000 > ms
            {
                return Ok(Ok(t + 15_000 - ms));
            }
            tx.execute(
                "INSERT OR REPLACE INTO finite_sent VALUES(?,?,?)",
                params![page.binding.con_id, request.day.to_string(), ms],
            )?;
        }
        if self.cfg.references_only {
            let day = Clock::at(
                DateTime::from_timestamp_millis(ms).context("invalid request clock")?,
                &self.cfg,
            )
            .day;
            if windows::too_old(&request.symbol, day) {
                return Ok(Err(MarketError::ExpiredContract));
            }
            if !self
                .cfg
                .ib
                .as_ref()
                .and_then(|ib| ib.full_market.as_ref())
                .is_some_and(|scope| scope.references.contains_key(&request.symbol))
            {
                return Ok(Err(MarketError::InvalidRequest));
            }
        }
        let mut next_background = 0;
        if request.attempt.is_some() {
            next_background = ms
                + self
                    .cfg
                    .ib
                    .as_ref()
                    .and_then(|b| b.full_market.as_ref())
                    .context("history disabled")?
                    .interval_ms
                    .max(if self.managed.is_some() { 10_001 } else { 0 });
            tx.execute(
                "UPDATE handoff SET pause_until=max(pause_until,?1) WHERE id=1",
                [next_background],
            )?;
        }
        tx.execute(
            "UPDATE history_gate SET shared_ms=?1,background_ms=max(background_ms,?2) WHERE id=1",
            params![ms + 400, next_background],
        )?;
        tx.commit()?;
        Ok(Ok(0))
    }

    fn permission(tx: &Connection, request: &Request, ms: i64) -> Result<Result<i64, MarketError>> {
        if let Some(identity) = &request.identity {
            if let Some((venue,cause))=tx.query_row(
                "SELECT venue,cause FROM early_denials WHERE day=?1 AND symbol=?2 AND con_id=?3",
                params![request.day.to_string(),request.symbol,identity.con_id],
                |r|Ok((r.get::<_,String>(0)?,r.get::<_,String>(1)?))).optional()?
                && identity.matches(&venue,None) {
                return Ok(Err(refusal(&cause)));
            }
            let row = tx
                .query_row(
                    "SELECT venue,con_id,state,cause,tries FROM jobs
                WHERE day=?1 AND symbol=?2 AND source='ibkr'",
                    params![request.day.to_string(), request.symbol],
                    |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, Option<i32>>(1)?,
                            r.get::<_, String>(2)?,
                            r.get::<_, Option<String>>(3)?,
                            r.get::<_, i64>(4)?,
                        ))
                    },
                )
                .optional()?;
            if let Some((venue, id, state, cause, tries)) = row
                && identity.matches(&venue, id)
            {
                if state == "blocked"
                    && !matches!(
                        cause.as_deref(),
                        Some("calendar" | "damaged" | "unselected")
                    )
                {
                    return Ok(Err(refusal(cause.as_deref().unwrap_or_default())));
                }
                if request
                    .attempt
                    .is_some_and(|attempt| state != "running" || attempt != tries)
                {
                    return Ok(Err(MarketError::Transport));
                }
            } else if request.attempt.is_some() {
                return Ok(Err(MarketError::UnconfirmedContract));
            }
        }
        let (shared, background): (i64, i64) = tx.query_row(
            "SELECT shared_ms,background_ms FROM history_gate WHERE id=1",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )?;
        let next = if request.attempt.is_some() {
            shared.max(background)
        } else {
            shared
        };
        Ok(Ok(next.saturating_sub(ms).max(0)))
    }

    fn deny(
        &self,
        day: NaiveDate,
        symbol: &str,
        identity: &Identity,
        error: MarketError,
    ) -> Result<()> {
        if self.cfg.references_only && reference_kind(symbol).is_none() {
            return Ok(());
        }
        let Some(cause) = terminal(error) else {
            return Ok(());
        };
        let date = day.to_string();
        let tx = self.db.unchecked_transaction()?;
        if day > self.planned && day != self.latest {
            tx.execute(
                "INSERT OR REPLACE INTO early_denials VALUES(?1,?2,?3,?4,?5)",
                params![date, symbol, identity.venue, identity.con_id, cause],
            )?;
        }
        // A targeted job may already exist ahead of both cursors.
        Self::block(&tx, &date, symbol, identity, cause)?;
        tx.commit()?;
        Ok(())
    }

    fn block(
        tx: &Connection,
        date: &str,
        symbol: &str,
        identity: &Identity,
        cause: &str,
    ) -> Result<()> {
        // A prior calendar or damaged-page stop must not mask a new broker
        // refusal. After permission review the page/calendar is checked again.
        let row = tx
            .query_row(
                "SELECT venue,con_id FROM jobs WHERE day=?1 AND symbol=?2 AND source='ibkr'
                AND (state NOT IN ('complete','sparse','blocked')
                     OR (state='blocked' AND cause IN ('calendar','damaged','unselected')))",
                params![date, symbol],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, Option<i32>>(1)?)),
            )
            .optional()?;
        if let Some((venue, id)) = row
            && identity.matches(&venue, id)
        {
            tx.execute(
                "DELETE FROM sparse_confirmations WHERE day=?1 AND symbol=?2",
                params![date, symbol],
            )?;
            tx.execute("UPDATE jobs SET state='blocked',cause=?3,due_ms=NULL,con_id=?4 WHERE day=?1 AND symbol=?2",
                params![date,symbol,cause,identity.con_id])?;
        }
        Ok(())
    }

    fn defer(&self, job: &Job, ms: i64) -> Result<()> {
        self.db.execute(
            "UPDATE jobs SET state='waiting',cause='foreground',due_ms=?4,
            closed_tries=max(0,closed_tries-?5)
            WHERE day=?1 AND symbol=?2 AND tries=?3 AND state='running'",
            params![
                job.day.to_string(),
                job.symbol,
                job.attempt,
                ms + 15_000,
                job.closed_attempt > 0
            ],
        )?;
        Ok(())
    }
    fn failure(&self, job: &Job, error: &MarketError, ms: i64) -> Result<()> {
        let (reason, retry) = match error {
            MarketError::Pacing => {
                self.pause(ms)?;
                ("pacing", true)
            }
            MarketError::Disconnected => ("disconnected", true),
            MarketError::Timeout => ("timeout", true),
            e => terminal(*e).map_or(("transport", true), |reason| (reason, false)),
        };
        let next = if job.closed_attempt == 0 {
            (ms + 300_000).min(job.close_ms)
        } else {
            retry_at(ms, job.closed_attempt)
        };
        let date = job.day.to_string();
        if !retry {
            self.db.execute(
                "DELETE FROM sparse_confirmations WHERE day=?1 AND symbol=?2",
                params![date, job.symbol],
            )?;
        }
        self.db.execute("UPDATE jobs SET state=?4,cause=?5,due_ms=?6 WHERE day=?1 AND symbol=?2 AND tries=?3 AND state='running'",
            params![date,job.symbol,job.attempt,if retry{"retry"}else{"blocked"},reason,retry.then_some(next)])?;
        Ok(())
    }
    fn save(
        &mut self,
        page: impl std::borrow::Borrow<Page>,
        job: Option<&Job>,
        received: DateTime<Utc>,
    ) -> Result<()> {
        let Page {
            day,
            symbol,
            identity,
            minutes,
        } = page.borrow();
        let day = *day;
        let date = day.to_string();
        let tx = self
            .db
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let row = tx
            .query_row(
                "SELECT venue,con_id,expected,tries,state,bars,updated_ns,actual FROM jobs
            WHERE day=?1 AND symbol=?2 AND source='ibkr' AND state NOT IN ('complete','sparse','blocked')
            AND (NOT ?3 OR asset IN ('future','index'))",
                // An already issued lease can finish during a handoff. Never accept an
                // unsolicited stock page after entering reference-only mode.
                params![date, symbol, self.cfg.references_only && job.is_none()],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, Option<i32>>(1)?,
                        r.get::<_, u16>(2)?,
                        r.get::<_, i64>(3)?,
                        r.get::<_, String>(4)?,
                        r.get::<_, Option<Vec<u8>>>(5)?,
                        r.get::<_, Option<i64>>(6)?,
                        r.get::<_, u16>(7)?,
                    ))
                },
            )
            .optional()?;
        let Some((venue, id, expected, tries, state, old, updated, actual)) = row else {
            return Ok(());
        };
        if !identity.matches(&venue, id)
            || windows::close(day, symbol, &self.cfg) != OPEN + expected
            || job.is_some_and(|j| {
                j.attempt != tries || state != "running" || j.day != day || j.symbol != *symbol
            })
        {
            return Ok(());
        }
        let mut merged: Minutes = match old
            .as_deref()
            .map(serde_json::from_slice::<Minutes>)
            .transpose()
        {
            Ok(Some(bars))
                if bars.len() == usize::from(actual)
                    && bars.iter().all(|(m, b)| {
                        *m > OPEN && *m <= OPEN + expected && b.valid_for_symbol(symbol)
                    }) =>
            {
                bars
            }
            Ok(None) if actual == 0 => Minutes::new(),
            _ => {
                tx.execute(
                    "DELETE FROM sparse_confirmations WHERE day=?1 AND symbol=?2",
                    params![date, symbol],
                )?;
                tx.execute(
                    "INSERT INTO retired_pages
                    SELECT day,symbol,expected,actual,updated_ns,con_id,bars,'damaged'
                    FROM jobs WHERE day=?1 AND symbol=?2",
                    params![date, symbol],
                )?;
                tx.execute("UPDATE jobs SET state='blocked',cause='damaged',due_ms=NULL WHERE day=?1 AND symbol=?2",
                    params![date,symbol])?;
                tx.commit()?;
                return Ok(());
            }
        };
        let empty = minutes.is_empty();
        let end = OPEN + expected;
        let cutoff_minute = job.map_or(end, |j| j.clock.settled());
        ensure!(
            minutes
                .iter()
                .all(|(m, b)| *m > OPEN && *m <= cutoff_minute && b.valid_for_symbol(symbol)),
            "out-of-session historical bar"
        );
        // TRADES is split-adjusted as of the request. A revision or a new
        // acquisition day cannot be stitched onto an older partial snapshot.
        let revised = !empty
            && !merged.is_empty()
            && (updated.is_none_or(|ns| {
                Clock::at(DateTime::from_timestamp_nanos(ns), &self.cfg).day
                    != Clock::at(received, &self.cfg).day
            }) || minutes
                .iter()
                .any(|(m, b)| merged.get(m).is_some_and(|old| old != b)));
        let previous = merged.len();
        if revised {
            merged.clear();
        }
        merged.extend(minutes.iter().map(|(&m, &b)| (m, b)));
        let merged_bytes = serde_json::to_vec(&merged)?;
        let daily = aggregate_session(&merged, end);
        let received_ms = received.timestamp_millis();
        let mut schedule = job.is_some() || daily.is_some();
        let mut settled_sparse: Option<SettledSparse> = None;
        let (status, cause, due) = if daily.is_some() {
            tx.execute(
                "DELETE FROM sparse_confirmations WHERE day=?1 AND symbol=?2",
                params![date, symbol],
            )?;
            ("complete", None, None)
        } else if let Some(j) = job.filter(|j| j.closed_attempt > 0 && received_ms >= j.close_ms) {
            let digest = format!("{:x}", Sha256::digest(&merged_bytes));
            let prior = tx
                .query_row(
                    "SELECT digest,passes FROM sparse_confirmations WHERE day=?1 AND symbol=?2",
                    params![date, symbol],
                    |r| Ok((r.get::<_, String>(0)?, r.get::<_, u16>(1)?)),
                )
                .optional()?;
            let consistent = !revised && minutes == &merged;
            let passes = if consistent {
                match prior {
                    Some((ref prev, n)) if *prev == digest => n.saturating_add(1),
                    _ => 1,
                }
            } else if revised {
                1
            } else {
                prior
                    .filter(|(prev, _)| *prev == digest)
                    .map_or(0, |(_, n)| n)
            };
            if consistent && passes >= MIN_SPARSE_CONFIRMATIONS {
                let settled = SettledSparse::for_symbol(symbol, &merged, end, passes)
                    .context("invalid settled sparse session")?;
                tx.execute(
                    "DELETE FROM sparse_confirmations WHERE day=?1 AND symbol=?2",
                    params![date, symbol],
                )?;
                let reason = settled.cause();
                settled_sparse = Some(settled);
                ("sparse", Some(reason), None)
            } else {
                if passes > 0 {
                    tx.execute(
                        "INSERT OR REPLACE INTO sparse_confirmations VALUES(?1,?2,?3,?4,?5)",
                        params![date, symbol, digest, passes, received_ms],
                    )?;
                }
                (
                    "retry",
                    Some(if empty {
                        "empty"
                    } else if revised {
                        "revision"
                    } else {
                        "partial"
                    }),
                    Some(retry_at(received_ms, j.closed_attempt)),
                )
            }
        } else if job.is_some() || (state == "waiting" && !empty) {
            // A live minute refresh also pays down this listing's work. Do
            // not request it twice. Intraday passes never consume close retries.
            let close_ms = windows::end(day, symbol, &self.cfg)?.utc.timestamp_millis();
            schedule = true;
            (
                "waiting",
                Some(if empty { "empty" } else { "collecting" }),
                Some((received_ms + 900_000).min(close_ms)),
            )
        } else {
            if !empty {
                let digest = format!("{:x}", Sha256::digest(&merged_bytes));
                tx.execute(
                    "DELETE FROM sparse_confirmations WHERE day=?1 AND symbol=?2 AND digest!=?3",
                    params![date, symbol, digest],
                )?;
            }
            (state.as_str(), None, None)
        };
        let daily_json = match (&daily, &settled_sparse) {
            (Some(bar), _) => Some(serde_json::to_string(bar)?),
            (None, Some(meta)) => Some(serde_json::to_string(meta)?),
            (None, None) => None,
        };
        // A live partial snapshot must not revoke a background lease or reopen
        // a permission refusal. A full or settled-sparse day is immutable once committed.
        tx.execute(
            "UPDATE jobs SET actual=?3,con_id=?4,bars=?5,updated_ns=?6,daily=?7,state=?8,
          cause=CASE WHEN ?11 THEN ?9 ELSE cause END,due_ms=CASE WHEN ?11 THEN ?10 ELSE due_ms END
          WHERE day=?1 AND symbol=?2",
            params![
                date,
                symbol,
                u16::try_from(merged.len())?,
                identity.con_id,
                merged_bytes,
                if empty && updated.is_some() && settled_sparse.is_none() {
                    updated
                } else {
                    Some(
                        received
                            .timestamp_nanos_opt()
                            .context("invalid receive time")?,
                    )
                },
                daily_json,
                status,
                cause,
                due,
                schedule
            ],
        )?;
        tx.commit()?;
        // Never count before the commit. Front-office refreshes and repeated
        // close confirmations can overlap previously stored minutes.
        let overlap = if revised {
            0
        } else {
            previous + minutes.len() - merged.len()
        };
        finance_ib::observations::emit(
            finance_ib::observations::Source::IbkrHistory,
            finance_ib::observations::Outcome::Persist,
            None,
            finance_ib::observations::Facts {
                new_rows: Some(minutes.len() - overlap),
                duplicate_downloads: Some(overlap),
                reused_rows: Some(if revised { 0 } else { previous - overlap }),
                revisions: Some(usize::from(revised)),
                ..Default::default()
            },
        );
        Ok(())
    }
}

fn retry_at(ms: i64, tries: i64) -> i64 {
    // Give missing minutes several passes, then leave persistent gaps visible
    // without allowing an illiquid listing to starve fresh dates indefinitely.
    ms + match tries {
        0 | 1 => 60_000,
        2 => 300_000,
        3 => 1_800_000,
        4 => 7_200_000,
        // Keep retrying old gaps, with successively less load on new sessions.
        _ => 86_400_000_i64 * (1_i64 << (tries - 5).clamp(0, 8)),
    }
}

#[derive(Clone)]
pub(super) struct Request {
    pub day: NaiveDate,
    pub symbol: String,
    pub identity: Option<Identity>,
    pub attempt: Option<i64>,
}
impl Job {
    pub fn is_retry(&self) -> bool {
        self.closed_attempt > 1
    }
    pub fn request(&self, identity: Identity) -> Request {
        Request {
            day: self.day,
            symbol: self.symbol.clone(),
            identity: Some(identity),
            attempt: Some(self.attempt),
        }
    }
}

pub(super) enum Command {
    Poll,
    Started(i64),
    Admit(Request, oneshot::Sender<Result<i64, MarketError>>),
    Denied(NaiveDate, String, Identity, MarketError),
    Defer(Job),
    Reserve(oneshot::Sender<Option<Job>>),
    Observed(Page, DateTime<Utc>),
    Finish(Job, Result<Page, MarketError>, DateTime<Utc>),
    Paced,
}

struct PendingDenial {
    day: NaiveDate,
    symbol: String,
    venue: String,
    con_id: Option<i32>,
    attempt: i64,
    error: MarketError,
}

#[derive(Clone)]
pub(super) struct Queue {
    pub tx: mpsc::Sender<Command>,
    reader: Arc<std::sync::Mutex<Connection>>,
    denials: Arc<Mutex<Vec<PendingDenial>>>,
    pacing: Arc<AtomicBool>,
    health: BackfillHealth,
    due: watch::Receiver<Option<i64>>,
}

impl Queue {
    // Reserve half the mailbox for replies, denials and a pacing notice.
    // The optional disk writer must not block streaming subscriptions.
    pub fn offer(&self, cmd: Command) -> bool {
        self.tx.capacity() > 32 && self.tx.try_send(cmd).is_ok()
    }
    pub fn can_dispatch(&self) -> bool {
        // A closed optional writer cannot accept work. Live history can
        // still consult the read-only permission ledger independently.
        self.tx.is_closed() || self.tx.capacity() > 8
    }
    pub fn background_ready(&self) -> bool {
        self.can_dispatch()
            && !self.tx.is_closed()
            && self.tx.capacity() > 32
            && !self.pacing.load(Ordering::Acquire)
    }

    pub async fn try_slot(&self) -> Option<std::fs::File> {
        self.health.acquire().await
    }

    pub async fn paced(&self) {
        if !self.pacing.swap(true, Ordering::AcqRel) {
            let _ = self.tx.send(Command::Paced).await;
        }
    }

    /// Publish a denial before the writer can block. Keep this small set
    /// through reconnects until the transaction is visible to WAL readers.
    pub async fn finish(&self, job: Job, result: Result<Page, MarketError>) {
        if let Err(error) = &result
            && terminal(*error).is_some()
        {
            self.denials
                .lock()
                .expect("denial queue")
                .push(PendingDenial {
                    day: job.day,
                    symbol: job.symbol.clone(),
                    venue: job.venue.clone(),
                    con_id: job.con_id,
                    attempt: job.attempt,
                    error: *error,
                });
        }
        let _ = self.tx.send(Command::Finish(job, result, Utc::now())).await;
    }
    /// A separate read-only WAL connection prevents the optional writer or
    /// a lengthy roster transaction from occupying live request slots.
    pub async fn foreground(&self, request: Request) -> Result<i64, MarketError> {
        if let Some(identity) = &request.identity
            && let Some(denied) = self
                .denials
                .lock()
                .map_err(|_| MarketError::Transport)?
                .iter()
                .find(|d| {
                    d.day == request.day
                        && d.symbol == request.symbol
                        && identity.matches(&d.venue, d.con_id)
                })
        {
            return Err(denied.error);
        }
        let reader = self.reader.clone();
        tokio::task::spawn_blocking(move || {
            let mut db = reader.lock().map_err(|_| MarketError::Transport)?;
            let tx = db.transaction().map_err(|_| MarketError::Transport)?;
            Store::permission(&tx, &request, Utc::now().timestamp_millis())
                .map_err(|_| MarketError::Transport)?
        })
        .await
        .map_err(|_| MarketError::Transport)?
    }

    pub fn ready(&self, within: i64) -> bool {
        self.health.0.is_some()
            && !self.tx.is_closed()
            && self
                .due
                .borrow()
                .is_some_and(|at| at <= Utc::now().timestamp_millis() + within)
    }
    pub fn start(
        mut store: Store,
        stop: watch::Receiver<bool>,
    ) -> (Self, tokio::task::JoinHandle<Result<()>>) {
        // A manually constructed worker has the same hard limit as serve-radar.
        Arc::make_mut(&mut store.cfg).references_only = true;
        let (tx, mut rx) = mpsc::channel(64);
        let (ready, rx_ready) = watch::channel(None);
        let reader = store.reader.clone();
        let health = store.health.clone();
        let denials = Arc::new(Mutex::new(Vec::<PendingDenial>::new()));
        let pending = denials.clone();
        let pacing = Arc::new(AtomicBool::new(false));
        let paced = pacing.clone();
        let task = tokio::task::spawn_blocking(move || {
            while let Some(cmd) = rx.blocking_recv() {
                let now = Clock::at(Utc::now(), &store.cfg);
                match cmd {
                    Command::Poll => super::retry_busy(&stop, || store.plan(now))?,
                    Command::Started(at) => super::retry_busy(&stop, || {
                        store.db.execute(
                            "UPDATE history_gate SET shared_ms=max(shared_ms,?1) WHERE id=1",
                            [at + 400],
                        )?;
                        Ok(())
                    })?,
                    Command::Admit(request, reply) => {
                        let _ = reply.send(super::retry_busy(&stop, || {
                            store.admit(&request, || Utc::now().timestamp_millis())
                        })?);
                    }
                    Command::Denied(day, symbol, identity, error) => {
                        super::retry_busy(&stop, || store.deny(day, &symbol, &identity, error))?
                    }
                    Command::Defer(job) => {
                        super::retry_busy(&stop, || store.defer(&job, now.utc.timestamp_millis()))?
                    }
                    Command::Reserve(reply) => {
                        if store.health.0.is_none() {
                            let _ = reply.send(None);
                            continue;
                        }
                        let _ = reply.send(super::retry_busy(&stop, || {
                            store.reserve(Clock::at(Utc::now(), &store.cfg))
                        })?);
                    }
                    Command::Observed(page, received) => {
                        super::retry_busy(&stop, || store.save(&page, None, received))?
                    }
                    Command::Finish(job, result, received) => match result {
                        Ok(page) => {
                            super::retry_busy(&stop, || store.save(&page, Some(&job), received))?
                        }
                        Err(e) => {
                            super::retry_busy(&stop, || {
                                store.failure(&job, &e, now.utc.timestamp_millis())
                            })?;
                            pending.lock().expect("denial queue").retain(|d| {
                                d.day != job.day
                                    || d.symbol != job.symbol
                                    || d.attempt != job.attempt
                            });
                        }
                    },
                    Command::Paced => {
                        paced.store(false, Ordering::Release);
                        super::retry_busy(&stop, || store.pause(Utc::now().timestamp_millis()))?
                    }
                }
                ready.send_replace(super::retry_busy(&stop, || store.due())?);
            }
            Ok(())
        });
        (
            Self {
                tx,
                due: rx_ready,
                health,
                reader,
                denials,
                pacing,
            },
            task,
        )
    }
}

#[cfg(test)]
mod reference_tests;

#[cfg(test)]
mod tests;

#[cfg(test)]
mod sparse_settlement_tests {
    use super::*;
    use crate::radar::tests::cfg;
    use finance_collector::radar::bars::Bar;
    use tempfile::tempdir;

    const SCHEMA: &str = include_str!("../../../../sql/market-minutes.sql");

    fn clock(utc: &str) -> Clock {
        Clock::at(utc.parse().unwrap(), &cfg())
    }

    fn setup_store() -> (tempfile::TempDir, Store) {
        let dir = tempdir().unwrap();
        let mut config = (*cfg()).clone();
        config.ib.as_mut().unwrap().full_market = Some(Default::default());
        config.validate().unwrap();
        let config = Arc::new(config);
        read_store::private_directory(dir.path(), Path::new("market-radar"), true).unwrap();
        {
            let db = Connection::open(dir.path().join(DB)).unwrap();
            db.execute_batch(SCHEMA).unwrap();
            db.execute(
                "INSERT INTO handoff VALUES(1,1,NULL,'synthetic','hash','2025-11-26','2025-11-26','2025-11-26','roster',0,1,'{}')",
                [],
            )
            .unwrap();
            db.execute(
                "INSERT INTO listings(symbol,venue,asset,since,con_id) VALUES('ILLIQ','NASDAQ','stock','2025-11-26',42)",
                [],
            )
            .unwrap();
            db.execute(
                "INSERT INTO listings(symbol,venue,asset,since,con_id) VALUES('QUIET','NASDAQ','etf','2025-11-26',43)",
                [],
            )
            .unwrap();
        }
        let store = Store::open(dir.path(), config).unwrap().unwrap();
        (dir, store)
    }

    fn sparse_page(job: &Job, minutes: &[u16], price: &str) -> Page {
        let bar = Bar::parse(price, price, price, price, "5").unwrap();
        Page {
            day: job.day,
            symbol: job.symbol.clone(),
            identity: Identity {
                venue: "ISLAND".to_string(),
                con_id: job.con_id.unwrap(),
            },
            minutes: minutes.iter().map(|&m| (m, bar)).collect(),
        }
    }

    #[test]
    fn sparse_illiquid_session_settles_only_after_consistent_post_close_reverification() {
        let (_dir, mut db) = setup_store();
        // Intraday pass on 2025-11-28 (half-day close 13:00 ET = 18:00 UTC, 210 minutes)
        let intraday = clock("2025-11-28T15:00:05Z");
        db.plan(intraday).unwrap();
        let j0 = db.reserve(intraday).unwrap().unwrap();
        assert_eq!(j0.symbol, "ILLIQ");
        assert_eq!(j0.closed_attempt, 0);
        db.save(
            sparse_page(&j0, &[571, 590], "15.25"),
            Some(&j0),
            intraday.utc,
        )
        .unwrap();
        let j0_quiet = db.reserve(clock("2025-11-28T15:00:10Z")).unwrap().unwrap();
        db.save(
            sparse_page(&j0_quiet, &[], "10"),
            Some(&j0_quiet),
            intraday.utc,
        )
        .unwrap();

        // First post-close pass: must remain retry/partial (ILLIQ) and retry/empty (QUIET)
        let close1 = clock("2025-11-28T18:00:05Z");
        let j1 = db.reserve(close1).unwrap().unwrap();
        assert_eq!(j1.symbol, "ILLIQ");
        assert_eq!(j1.closed_attempt, 1);
        db.save(
            sparse_page(&j1, &[571, 590, 775], "15.25"),
            Some(&j1),
            close1.utc,
        )
        .unwrap();

        let close1_q = clock("2025-11-28T18:00:10Z");
        let jq1 = db.reserve(close1_q).unwrap().unwrap();
        assert_eq!(jq1.symbol, "QUIET");
        db.save(sparse_page(&jq1, &[], "10"), Some(&jq1), close1_q.utc)
            .unwrap();

        for (sym, expected_cause, expected_actual) in
            [("ILLIQ", "partial", 3), ("QUIET", "empty", 0)]
        {
            let (st, cause, actual, due, daily): (
                String,
                Option<String>,
                u16,
                Option<i64>,
                Option<String>,
            ) = db
                .db
                .query_row(
                    "SELECT state,cause,actual,due_ms,daily FROM jobs WHERE symbol=?1",
                    [sym],
                    |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
                )
                .unwrap();
            assert_eq!(st, "retry");
            assert_eq!(cause.as_deref(), Some(expected_cause));
            assert_eq!(actual, expected_actual);
            assert!(due.is_some());
            assert!(daily.is_none());
        }

        // An anomalous empty page or transport error on ILLIQ must NOT confirm the sparse bars
        let close2_err = clock("2025-11-28T18:01:15Z");
        let j2 = db.reserve(close2_err).unwrap().unwrap();
        assert_eq!(j2.symbol, "ILLIQ");
        db.save(sparse_page(&j2, &[], "15.25"), Some(&j2), close2_err.utc)
            .unwrap();
        let st: String = db
            .db
            .query_row("SELECT state FROM jobs WHERE symbol='ILLIQ'", [], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(st, "retry");

        // Confirm QUIET on its second consistent post-close empty pass -> no_trade_confirmed
        let jq2 = db.reserve(clock("2025-11-28T18:01:20Z")).unwrap().unwrap();
        assert_eq!(jq2.symbol, "QUIET");
        db.save(
            sparse_page(&jq2, &[], "10"),
            Some(&jq2),
            clock("2025-11-28T18:01:20Z").utc,
        )
        .unwrap();
        let (q_state, q_cause, q_due, q_actual, q_daily): (
            String,
            Option<String>,
            Option<i64>,
            u16,
            String,
        ) = db
            .db
            .query_row(
                "SELECT state,cause,due_ms,actual,daily FROM jobs WHERE symbol='QUIET'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
            )
            .unwrap();
        assert_eq!(q_state, "sparse");
        assert_eq!(q_cause.as_deref(), Some("no_trade_confirmed"));
        assert!(q_due.is_none());
        assert_eq!(q_actual, 0);
        let q_meta: SettledSparse = serde_json::from_str(&q_daily).unwrap();
        assert!(q_meta.validate(210, 0));

        // A price revision on ILLIQ resets confirmation count back to 1 (stays retry/revision)
        let close3_rev = clock("2025-11-28T18:06:30Z");
        let j3 = db.reserve(close3_rev).unwrap().unwrap();
        assert_eq!(j3.symbol, "ILLIQ");
        db.save(
            sparse_page(&j3, &[571, 590, 775], "15.50"),
            Some(&j3),
            close3_rev.utc,
        )
        .unwrap();
        let (rev_state, rev_cause): (String, Option<String>) = db
            .db
            .query_row(
                "SELECT state,cause FROM jobs WHERE symbol='ILLIQ'",
                [],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(rev_state, "retry");
        assert_eq!(rev_cause.as_deref(), Some("revision"));

        // Matching post-close re-verification pass settles ILLIQ without fabricating zero bars
        let close4_ok = clock("2025-11-28T18:36:35Z");
        let j4 = db.reserve(close4_ok).unwrap().unwrap();
        db.save(
            sparse_page(&j4, &[571, 590, 775], "15.50"),
            Some(&j4),
            close4_ok.utc,
        )
        .unwrap();
        let (i_state, i_cause, i_due, i_actual, i_bars, i_daily): (
            String,
            Option<String>,
            Option<i64>,
            u16,
            Vec<u8>,
            String,
        ) = db
            .db
            .query_row(
                "SELECT state,cause,due_ms,actual,bars,daily FROM jobs WHERE symbol='ILLIQ'",
                [],
                |r| {
                    Ok((
                        r.get(0)?,
                        r.get(1)?,
                        r.get(2)?,
                        r.get(3)?,
                        r.get(4)?,
                        r.get(5)?,
                    ))
                },
            )
            .unwrap();
        assert_eq!(i_state, "sparse");
        assert_eq!(i_cause.as_deref(), Some("settled_sparse"));
        assert!(i_due.is_none());
        assert_eq!(i_actual, 3);
        let stored_bars: Minutes = serde_json::from_slice(&i_bars).unwrap();
        assert_eq!(stored_bars.len(), 3);
        let meta: SettledSparse = serde_json::from_str(&i_daily).unwrap();
        assert!(meta.validate(210, 3));
        assert!(meta.matches_bars(&stored_bars));
        assert!(db.due().unwrap().is_none());
    }
}
