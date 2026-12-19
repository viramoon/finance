//! Durable, single-owner IBKR history lane. Only closed XNYS minutes are due.
//! One row per instrument/session keeps 10,000 names out of the live L1 pool.
use super::{
    Config,
    model::Minutes,
    session::{self, Clock},
};
use crate::read_store;
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, Duration, NaiveDate, Utc};
use finance_collector::radar::{
    bars::{OPEN, session_bar},
    valid_root,
};
use finance_ib::market::{MarketError, RadarContract, option_market_time};
use rusqlite::{Connection, OptionalExtension, params};
use std::{path::Path, sync::Arc};
use tokio::sync::{mpsc, oneshot, watch};

const DB: &str = "market-radar/minutes-v1.sqlite";
const LEASE_MS: i64 = 180_000;

pub(super) struct Store {
    db: Connection,
    cfg: Arc<Config>,
    planned: NaiveDate,
    turn: u32,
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
            venue: contract.stock_venue()?.to_owned(),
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
    ensure!(
        db.query_row(
            "SELECT EXISTS(SELECT 1 FROM listings WHERE until_day IS NULL)",
            [],
            |r| r.get::<_, bool>(0)
        )?,
        "missing active universe"
    );
    Ok(planned)
}

impl Store {
    pub fn check(root: &Path, cfg: &Config) -> Result<()> {
        if cfg.ib.as_ref().is_some_and(|b| b.full_market.is_some()) {
            let db = read_store::open(root, Path::new(DB))
                .map_err(|_| anyhow::anyhow!("cannot open IB history"))?
                .context("initialize the IB universe with finance-ingest first")?;
            check_db(&db, cfg)?;
        }
        Ok(())
    }
    pub fn open(root: &Path, cfg: Arc<Config>) -> Result<Option<Self>> {
        Self::check(root, &cfg)?;
        if cfg.ib.as_ref().is_none_or(|b| b.full_market.is_none()) {
            return Ok(None);
        }
        let db = read_store::open_queue(root, Path::new(DB))
            .map_err(|_| anyhow::anyhow!("invalid IB history store"))?;
        let planned = check_db(&db, &cfg)?;
        db.execute_batch("PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL;")?;
        Ok(Some(Self {
            db,
            cfg,
            planned,
            turn: 0,
        }))
    }

    fn plan(&mut self, now: Clock) -> Result<()> {
        // Limit each pass so a long outage cannot monopolize the writer.
        for _ in 0..3 {
            if self.planned >= now.day {
                break;
            }
            let day = self.planned.succ_opt().context("invalid handoff day")?;
            let tx = self
                .db
                .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
            if session::close(day, &self.cfg) > 0 {
                let end = cutoff(day, &self.cfg)?;
                tx.execute(
                    "INSERT INTO jobs(day,symbol,venue,asset,con_id,source,expected,state,due_ms)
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
            tx.execute(
                "UPDATE handoff SET planned_through=?1 WHERE id=1",
                [day.to_string()],
            )?;
            tx.commit()?;
            self.planned = day;
        }
        Ok(())
    }

    fn due(&self) -> Result<Option<i64>> {
        Ok(self.db.query_row(
            "SELECT max(pause_until,(SELECT min(due_ms) FROM jobs WHERE due_ms IS NOT NULL))
            FROM handoff WHERE id=1",
            [],
            |r| r.get(0),
        )?)
    }

    fn reserve(&mut self, now: Clock) -> Result<Option<Job>> {
        let ms = now.utc.timestamp_millis();
        if self.due()?.is_none_or(|at| at > ms) {
            return Ok(None);
        }
        let options = self
            .cfg
            .ib
            .as_ref()
            .and_then(|b| b.full_market.as_ref())
            .context("history disabled")?;
        let tx = self
            .db
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let latest = if now.after() && now.settled() == now.close {
            Some(now.day)
        } else {
            session::prior(now.day, &self.cfg)
        };
        // Three slots for the latest close, one for the oldest outstanding work.
        self.turn = self.turn.wrapping_add(1);
        let mut row = None;
        for newest in [true, false] {
            if newest && (latest.is_none() || self.turn.is_multiple_of(4)) {
                continue;
            }
            let sql = if newest {
                "SELECT day,symbol,venue,con_id,tries,expected,closed_tries FROM jobs
                 WHERE due_ms<=?1 AND day=?2 ORDER BY due_ms,symbol LIMIT 1"
            } else {
                "SELECT day,symbol,venue,con_id,tries,expected,closed_tries FROM jobs
                 WHERE due_ms<=?1 AND day<=?2 ORDER BY due_ms,day,symbol LIMIT 1"
            };
            let end = if newest {
                latest.unwrap_or(now.day)
            } else {
                now.day
            };
            row = tx
                .query_row(sql, params![ms, end.to_string()], |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, String>(1)?,
                        r.get::<_, String>(2)?,
                        r.get::<_, Option<i32>>(3)?,
                        r.get::<_, i64>(4)?,
                        r.get::<_, u16>(5)?,
                        r.get::<_, i64>(6)?,
                    ))
                })
                .optional()?;
            if row.is_some() {
                break;
            }
        }
        let Some((date, symbol, venue, con_id, tries, expected, closed)) = row else {
            return Ok(None);
        };
        let day = date.parse()?;
        let end = cutoff(day, &self.cfg)?;
        let close_ms = end.utc.timestamp_millis();
        // Don't dispatch a partial request just as the final minute settles.
        if (close_ms - 5_000..close_ms).contains(&ms) {
            return Ok(None);
        }
        let clock = if ms < close_ms { now } else { end };
        ensure!(
            valid_root(&symbol)
                && !matches!(
                    symbol.as_str(),
                    "SPX" | "VIX" | "VVIX" | "XSP" | "NDX" | "RUT"
                )
                && !symbol.starts_with("VX-")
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
        self.db.execute(
            "UPDATE handoff SET pause_until=max(pause_until,?1) WHERE id=1",
            [ms + 60_000],
        )?;
        Ok(())
    }
    fn failure(&self, job: &Job, error: &MarketError, ms: i64) -> Result<()> {
        let (reason, retry) = match error {
            MarketError::NotEntitled => ("not_entitled", false),
            MarketError::InvalidRequest | MarketError::ExpiredContract => ("invalid", false),
            MarketError::UnconfirmedContract => ("contract", false),
            MarketError::Pacing => {
                self.pause(ms)?;
                ("pacing", true)
            }
            MarketError::Disconnected => ("disconnected", true),
            MarketError::Timeout => ("timeout", true),
            _ => ("transport", true),
        };
        let next = if job.closed_attempt == 0 {
            (ms + 300_000).min(job.close_ms)
        } else {
            retry_at(ms, job.closed_attempt)
        };
        self.db.execute("UPDATE jobs SET state=?4,cause=?5,due_ms=?6 WHERE day=?1 AND symbol=?2 AND tries=?3 AND state='running'",
            params![job.day.to_string(),job.symbol,job.attempt,if retry{"retry"}else{"blocked"},reason,retry.then_some(next)])?;
        Ok(())
    }
    fn save(&mut self, page: Page, job: Option<&Job>, received: DateTime<Utc>) -> Result<()> {
        let Page {
            day,
            symbol,
            identity,
            minutes,
        } = page;
        let date = day.to_string();
        let tx = self
            .db
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let row = tx
            .query_row(
                "SELECT venue,con_id,expected,tries,state,bars FROM jobs
            WHERE day=?1 AND symbol=?2 AND source='ibkr' AND state!='complete'",
                params![date, symbol],
                |r| {
                    Ok((
                        r.get::<_, String>(0)?,
                        r.get::<_, Option<i32>>(1)?,
                        r.get::<_, u16>(2)?,
                        r.get::<_, i64>(3)?,
                        r.get::<_, String>(4)?,
                        r.get::<_, Option<Vec<u8>>>(5)?,
                    ))
                },
            )
            .optional()?;
        let Some((venue, id, expected, tries, state, old)) = row else {
            return Ok(());
        };
        if !identity.matches(&venue, id)
            || job.is_some_and(|j| {
                j.attempt != tries || state != "running" || j.day != day || j.symbol != symbol
            })
        {
            return Ok(());
        }
        let mut merged: Minutes = old
            .as_deref()
            .map(serde_json::from_slice)
            .transpose()?
            .unwrap_or_default();
        let empty = minutes.is_empty();
        let end = OPEN + expected;
        let cutoff_minute = job.map_or(end, |j| j.clock.settled());
        ensure!(
            minutes.keys().all(|m| *m > OPEN && *m <= cutoff_minute),
            "out-of-session historical bar"
        );
        merged.extend(minutes);
        let daily = session_bar(&merged, end);
        let received_ms = received.timestamp_millis();
        let mut schedule = job.is_some() || daily.is_some();
        let (status, cause, due) = if daily.is_some() {
            ("complete", None, None)
        } else if let Some(j) = job.filter(|j| j.closed_attempt > 0) {
            (
                "retry",
                Some(if empty { "empty" } else { "partial" }),
                Some(retry_at(received_ms, j.closed_attempt)),
            )
        } else if job.is_some() || (state == "waiting" && !empty) {
            // A live minute refresh also pays down this listing's work. Do
            // not request it twice. Intraday passes never consume close retries.
            let close_ms = cutoff(day, &self.cfg)?.utc.timestamp_millis();
            schedule = true;
            (
                "waiting",
                Some(if empty { "empty" } else { "collecting" }),
                Some((received_ms + 900_000).min(close_ms)),
            )
        } else {
            (state.as_str(), None, None)
        };
        // A live partial snapshot must not revoke a background lease or reopen
        // a permission refusal. A full day is immutable once committed.
        tx.execute(
            "UPDATE jobs SET actual=?3,con_id=?4,bars=?5,updated_ns=?6,daily=?7,state=?8,
          cause=CASE WHEN ?11 THEN ?9 ELSE cause END,due_ms=CASE WHEN ?11 THEN ?10 ELSE due_ms END
          WHERE day=?1 AND symbol=?2",
            params![
                date,
                symbol,
                u16::try_from(merged.len())?,
                identity.con_id,
                serde_json::to_vec(&merged)?,
                received
                    .timestamp_nanos_opt()
                    .context("invalid receive time")?,
                daily.map(|d| serde_json::to_string(&d)).transpose()?,
                status,
                cause,
                due,
                schedule
            ],
        )?;
        tx.commit()?;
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

pub(super) enum Command {
    Poll,
    Reserve(oneshot::Sender<Option<Job>>),
    Observed(Page),
    Finish(Job, Result<Page, MarketError>),
    Paced,
}

#[derive(Clone)]
pub(super) struct Queue {
    pub tx: mpsc::Sender<Command>,
    due: watch::Receiver<Option<i64>>,
}

impl Queue {
    pub fn ready(&self, within: i64) -> bool {
        !self.tx.is_closed()
            && self
                .due
                .borrow()
                .is_some_and(|at| at <= Utc::now().timestamp_millis() + within)
    }
    pub fn start(mut store: Store) -> (Self, tokio::task::JoinHandle<Result<()>>) {
        let (tx, mut rx) = mpsc::channel(64);
        let (ready, rx_ready) = watch::channel(None);
        let task = tokio::task::spawn_blocking(move || {
            while let Some(cmd) = rx.blocking_recv() {
                let now = Clock::at(Utc::now(), &store.cfg);
                match cmd {
                    Command::Poll => store.plan(now)?,
                    Command::Reserve(reply) => {
                        let _ = reply.send(store.reserve(now)?);
                    }
                    Command::Observed(page) => store.save(page, None, now.utc)?,
                    Command::Finish(job, result) => match result {
                        Ok(page) => store.save(page, Some(&job), now.utc)?,
                        Err(e) => store.failure(&job, &e, now.utc.timestamp_millis())?,
                    },
                    Command::Paced => store.pause(now.utc.timestamp_millis())?,
                }
                ready.send_replace(store.due()?);
            }
            Ok(())
        });
        (Self { tx, due: rx_ready }, task)
    }
}

#[cfg(test)]
mod tests;
