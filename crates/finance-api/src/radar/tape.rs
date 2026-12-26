//! Long-lived evidence is separate from the disposable alert projection.
use super::Config;
use crate::read_store;
use anyhow::{Result, ensure};
use chrono::{NaiveDate, Utc};
use finance_collector::radar::flow::capture::{Print, Recorder};
use rusqlite::{Connection, params};
use std::path::Path;
use tokio::sync::mpsc;

const DB: &str = "market-radar/tape-v1.sqlite";
const SCHEMA: &str = include_str!("../../../../sql/market-options.sql");

pub(super) struct Store(Connection);

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Edge {
    Connected,
    Batch,
    Interrupted,
    Stopped,
    Midnight,
}
struct Block {
    day: NaiveDate,
    ns: i64,
    edge: Edge,
    invalid: u64,
    rows: Vec<Print>,
}

impl Store {
    pub fn check(root: &Path, cfg: &Config) -> Result<()> {
        if let Some(theta) = cfg.theta.as_ref().filter(|t| t.capture_trades)
            && let Some(db) = read_store::open(root, Path::new(DB))
                .map_err(|_| anyhow::anyhow!("cannot open local option tape"))?
        {
            verify(&db, theta.access.license.as_str())?;
        }
        Ok(())
    }
    pub fn open(root: &Path, cfg: &Config) -> Result<Option<Self>> {
        let Some(theta) = cfg.theta.as_ref().filter(|t| t.capture_trades) else {
            return Ok(None);
        };
        let db = read_store::open_queue(root, Path::new(DB))
            .map_err(|_| anyhow::anyhow!("cannot open local option tape"))?;
        db.execute_batch(
            "PRAGMA journal_mode=WAL; PRAGMA synchronous=FULL; PRAGMA cache_size=-65536;",
        )?;
        let tx = db.unchecked_transaction()?;
        tx.execute_batch(SCHEMA)?;
        tx.execute(
            "INSERT OR IGNORE INTO tape_owner VALUES(1,1,?1)",
            [theta.access.license.as_str()],
        )?;
        verify(&tx, theta.access.license.as_str())?;
        // A process crash cannot turn an unfinished capture into a clean day.
        tx.execute(
            "UPDATE tape_intervals SET reason='unclean' WHERE reason IS NULL",
            [],
        )?;
        tx.execute(
            "UPDATE tape_days SET interruptions=interruptions+1,active=0 WHERE active=1",
            [],
        )?;
        tx.commit()?;
        Ok(Some(Self(db)))
    }
    fn save(&mut self, block: impl std::borrow::Borrow<Block>) -> Result<()> {
        let block = block.borrow();
        let tx = self
            .0
            .transaction_with_behavior(rusqlite::TransactionBehavior::Immediate)?;
        let day = block.day.to_string();
        let at = block.ns;
        tx.execute("INSERT OR IGNORE INTO tape_days(day) VALUES(?1)", [&day])?;
        ensure!(
            tx.query_row("SELECT sealed=0 FROM tape_days WHERE day=?1", [&day], |r| r
                .get::<_, bool>(0))?,
            "tape already sealed"
        );
        if block.edge == Edge::Connected {
            tx.execute(
                "INSERT INTO tape_intervals(day,start_ns) VALUES(?1,?2)",
                params![day, at],
            )?;
            tx.execute(
                "UPDATE tape_days SET connections=connections+1,active=1 WHERE day=?1",
                [&day],
            )?;
        }
        let mut duplicates = 0i64;
        let mut conflicts = 0i64;
        {
            let mut put = tx.prepare_cached(
                "INSERT INTO prints VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9)
                ON CONFLICT(day,symbol,ms,contract,seq,exchange,condition) DO NOTHING",
            )?;
            let mut count=tx.prepare_cached("INSERT INTO tape_series(day,symbol,trades,unpaired,corrections,first_ms,last_ms)
                VALUES(?1,?2,1,?3,?4,?5,?5) ON CONFLICT(day,symbol) DO UPDATE SET
                trades=trades+1,unpaired=unpaired+excluded.unpaired,corrections=corrections+excluded.corrections,
                first_ms=min(first_ms,excluded.first_ms),last_ms=max(last_ms,excluded.last_ms)")?;
            let mut changed = std::collections::BTreeMap::new();
            for p in &block.rows {
                let symbol = p.symbol();
                let contract = p.contract();
                let ms = p.ms_of_day;
                let payload = serde_json::to_string(p)?;
                if put.execute(params![
                    day,
                    symbol,
                    ms,
                    contract,
                    p.sequence,
                    p.exchange,
                    p.condition,
                    p.received_ns,
                    payload
                ])? == 0
                {
                    // Replayed prints may be preceded by a different book. The first
                    // observed book and availability remain the point-in-time pair.
                    let same:bool=tx.query_row("SELECT json_extract(payload,'$.price')=?8 AND json_extract(payload,'$.size')=?9
                        FROM prints WHERE day=?1 AND symbol=?2 AND ms=?3 AND contract=?4 AND seq=?5 AND exchange=?6 AND condition=?7",
                        params![day,symbol,ms,contract,p.sequence,p.exchange,p.condition,p.price,i64::try_from(p.size)?],|row|row.get(0))?;
                    if same {
                        duplicates += 1;
                    } else {
                        tx.execute(
                            "INSERT INTO print_conflicts VALUES(?1,?2,?3,?4,?5)",
                            params![day, symbol, contract, p.received_ns, payload],
                        )?;
                        conflicts += 1;
                    }
                    continue;
                }
                count.execute(params![day, symbol, p.quote.is_none(), p.correction(), ms])?;
                *changed
                    .entry((p.root.as_str(), ms / 60_000))
                    .or_insert(0_i64) += 1;
            }
            let mut note = tx.prepare_cached(
                "INSERT INTO tape_minutes VALUES(?1,?2,?3,?4) ON CONFLICT(day,root,minute)
                 DO UPDATE SET revision=revision+excluded.revision",
            )?;
            for ((root, minute), count) in changed {
                note.execute(params![day, root, minute, count])?;
            }
        }
        if let Some(reason) = match block.edge {
            Edge::Interrupted => Some("disconnected"),
            Edge::Stopped => Some("stopped"),
            Edge::Midnight => Some("rollover"),
            _ => None,
        } {
            tx.execute(
                "UPDATE tape_intervals SET end_ns=?2,reason=?3 WHERE day=?1 AND reason IS NULL",
                params![day, at, reason],
            )?;
            tx.execute(
                "UPDATE tape_days SET active=0,interruptions=interruptions+?2 WHERE day=?1",
                params![day, block.edge == Edge::Interrupted],
            )?;
        }
        tx.execute(
            "UPDATE tape_days SET last_ns=?2,duplicates=duplicates+?3,conflicts=conflicts+?4,
            invalid=invalid+?5 WHERE day=?1",
            params![
                day,
                at,
                duplicates,
                conflicts,
                i64::try_from(block.invalid)?
            ],
        )?;
        tx.commit()?;
        if !block.rows.is_empty() {
            finance_ib::observations::emit(
                finance_ib::observations::Source::Thetadata,
                finance_ib::observations::Outcome::Persist,
                None,
                finance_ib::observations::Facts {
                    new_rows: Some(block.rows.len() - (duplicates + conflicts) as usize),
                    duplicate_writes: Some(duplicates as usize),
                    conflicts: Some(conflicts as usize),
                    ..Default::default()
                },
            );
        }
        Ok(())
    }
}

fn verify(db: &Connection, license: &str) -> Result<()> {
    let allowed: bool = db.query_row(
        "SELECT version=1 AND license=?1 FROM tape_owner WHERE id=1",
        [license],
        |r| r.get(0),
    )?;
    ensure!(allowed, "option tape license mismatch");
    Ok(())
}

pub(super) struct Channel {
    pub recorder: Recorder,
    tx: mpsc::Sender<Block>,
}
impl Channel {
    pub fn start(
        mut store: Store,
        stop: tokio::sync::watch::Receiver<bool>,
    ) -> (Self, tokio::task::JoinHandle<Result<()>>) {
        let (tx, mut rx) = mpsc::channel::<Block>(16);
        let task = tokio::task::spawn_blocking(move || {
            while let Some(batch) = rx.blocking_recv() {
                super::retry_busy(&stop, || store.save(&batch))?;
            }
            Ok(())
        });
        (
            Self {
                tx,
                recorder: Recorder::default(),
            },
            task,
        )
    }
    pub async fn send(&mut self, day: NaiveDate, edge: Edge) -> bool {
        if self.tx.is_closed() {
            return false;
        }
        if edge == Edge::Batch && self.recorder.prints.is_empty() && self.recorder.rejected == 0 {
            return true;
        }
        if edge != Edge::Batch {
            self.recorder.reset_quotes()
        }
        let batch = Block {
            day,
            edge,
            ns: Utc::now().timestamp_nanos_opt().expect("current time"),
            rows: std::mem::take(&mut self.recorder.prints),
            invalid: std::mem::take(&mut self.recorder.rejected),
        };
        self.tx.send(batch).await.is_ok()
    }
}

#[cfg(test)]
mod tests;
