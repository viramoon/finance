//! Private journal, partitioned by the exact source grants. No account data,
//! raw frames or independently redistributable feed are written here.
use super::{Config, model::*, session::Clock};
use crate::read_store;
use anyhow::{Context, Result, ensure};
use chrono::{DateTime, NaiveDate, Timelike, Utc};
use finance_collector::radar::{bars::Bar, flow::RadarAlert, valid_root};
use finance_ib::market::option_market_time;
use rusqlite::{Connection, params};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use sha2::{Digest, Sha256};
use std::{
    collections::{BTreeMap, HashMap},
    path::Path,
};

pub(super) type Daily = HashMap<String, BTreeMap<NaiveDate, Bar>>;
#[derive(Default)]
pub(super) struct Archive {
    pub daily: Option<Daily>,
    pub minutes: Option<HashMap<String, Minutes>>,
}
#[derive(Deserialize)]
struct Record {
    symbol: String,
    date: Option<NaiveDate>,
    minute: Option<u16>,
    ts_event: Option<String>,
    open: String,
    high: String,
    low: String,
    close: String,
    volume: String,
}
impl Record {
    fn bar(&self) -> Result<Bar> {
        Bar::parse(&self.open, &self.high, &self.low, &self.close, &self.volume)
            .context("bad OHLCV")
    }
    fn stamp(&self) -> Result<DateTime<Utc>> {
        let v = self.ts_event.as_deref().context("missing ts_event")?;
        Ok(if let Ok(nanos) = v.parse::<i64>() {
            DateTime::from_timestamp_nanos(nanos)
        } else {
            v.parse()?
        })
    }
    fn day(&self) -> Result<NaiveDate> {
        if let Some(d) = self.date {
            return Ok(d);
        }
        // Databento ohlcv-1d timestamps identify UTC start dates.
        Ok(self.stamp()?.date_naive())
    }
    fn end(&self, day: NaiveDate) -> Result<u16> {
        if let Some(minute) = self.minute {
            ensure!(self.date.is_none_or(|d| d == day), "wrong minute session");
            return Ok(minute);
        }
        let t = option_market_time(self.stamp()?)?;
        ensure!(
            t.date() == day && t.second() == 0 && t.nanosecond() == 0,
            "invalid minute boundary"
        );
        Ok((t.hour() * 60 + t.minute() + 1) as u16)
    }
}
fn feed(
    path: &Path,
    relative: &Path,
    mut accept: impl FnMut(Record) -> Result<()>,
) -> Result<bool> {
    let Some(file) = read_store::open_file(path, relative)? else {
        return Ok(false);
    };
    let mut reader = csv::ReaderBuilder::new()
        .trim(csv::Trim::All)
        .from_reader(file);
    for row in reader.deserialize::<Record>() {
        let r = row?;
        ensure!(valid_root(&r.symbol), "unsafe symbol in local history");
        accept(r)?;
    }
    Ok(true)
}
impl Archive {
    pub fn load(root: &Path, now: Clock) -> Result<Self> {
        let mut history = Daily::new();
        let daily = feed(root, Path::new("market-radar/daily.csv"), |r| {
            let d = r.day()?;
            if d >= now.day {
                return Ok(());
            }
            let bar = r.bar()?;
            let series = history.entry(r.symbol).or_default();
            ensure!(
                series.insert(d, bar).is_none_or(|v| v == bar),
                "conflicting daily bars"
            );
            if series.len() > 260 {
                series.pop_first();
            }
            Ok(())
        })?;
        let mut bars = HashMap::<String, Minutes>::new();
        let file = format!("market-radar/minutes/{}.csv", now.day);
        let found = now.after()
            && feed(root, Path::new(&file), |r| {
                let t = r.end(now.day)?;
                if t <= 570 || t > now.settled() {
                    return Ok(());
                }
                let bar = r.bar()?;
                ensure!(
                    bars.entry(r.symbol)
                        .or_default()
                        .insert(t, bar)
                        .is_none_or(|b| b == bar),
                    "conflicting minute bars"
                );
                Ok(())
            })?;
        Ok(Self {
            daily: daily.then_some(history),
            minutes: found.then_some(bars),
        })
    }
}
// The remaining identity columns (session and millisecond) are explicit in
// the ledger. Keep contract details and provider sequence out of cursors.
fn alert_id(a: &RadarAlert) -> String {
    let key = format!(
        "{}:{}:{}:{}:{}:{}:{}",
        a.root, a.expiry, a.strike, a.right, a.exchange, a.sequence, a.condition
    );
    format!("{:x}", Sha256::digest(key.as_bytes()))
}

pub(super) struct Journal(pub(super) Connection, pub(super) std::path::PathBuf);
impl Journal {
    fn name(config: &Config) -> Result<String> {
        // Never mix legacy alert amounts with verified contract versions.
        let id = if config.theta.is_some() {
            Sha256::digest(serde_json::to_vec(&("terms.v2", config.policies()))?)
        } else {
            Sha256::digest(serde_json::to_vec(&config.policies())?)
        };
        Ok(format!("market-radar/{id:x}.sqlite"))
    }
    pub fn reader(root: &Path, config: &Config) -> Result<Self> {
        let file = Self::name(config)?;
        let conn = read_store::open(root, Path::new(&file))
            .map_err(|_| anyhow::anyhow!("private ledger unavailable"))?
            .context("private ledger missing")?;
        Ok(Self(conn, root.to_owned()))
    }
    pub fn open(root: &Path, config: &Config) -> Result<Self> {
        let file = Self::name(config)?;
        read_store::private_directory(root, Path::new("market-radar"), true)?;
        let conn = read_store::open_queue(root, Path::new(&file))
            .map_err(|_| anyhow::anyhow!("private ledger unavailable"))?;
        conn.execute_batch("
            PRAGMA journal_mode=WAL;
            PRAGMA synchronous=NORMAL;
            CREATE TABLE IF NOT EXISTS entries(
              session TEXT NOT NULL,kind TEXT NOT NULL,key TEXT NOT NULL,value TEXT NOT NULL,
              PRIMARY KEY(session,kind,key)) WITHOUT ROWID;
            CREATE TABLE IF NOT EXISTS alerts(
              session TEXT NOT NULL,ms INTEGER NOT NULL,id TEXT NOT NULL,symbol TEXT NOT NULL,value TEXT NOT NULL,
              PRIMARY KEY(session,ms,id)) WITHOUT ROWID;
            CREATE INDEX IF NOT EXISTS by_root ON alerts(session,symbol,ms,id);
            CREATE TABLE IF NOT EXISTS minutes(
              session TEXT NOT NULL,symbol TEXT NOT NULL,end_minute INTEGER NOT NULL,value TEXT NOT NULL,
              PRIMARY KEY(session,symbol,end_minute)) WITHOUT ROWID;")?;
        let version = conn.query_row("PRAGMA user_version", [], |r| r.get::<_, i64>(0))?;
        if version < 3 {
            // V1 used raw identities, V2 hashes omitted the condition. Re-key
            // both atomically so ordering and Web cursor validation agree.
            let tx = conn.unchecked_transaction()?;
            let mut after = (String::new(), 0u32, String::new());
            loop {
                let keys = tx
                    .prepare(
                        "SELECT session,ms,id,value FROM alerts
                        WHERE (session,ms,id) > (?1,?2,?3) ORDER BY session,ms,id LIMIT 512",
                    )?
                    .query_map(params![after.0, after.1, after.2], |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, u32>(1)?,
                            r.get::<_, String>(2)?,
                            r.get::<_, String>(3)?,
                        ))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                let Some((day, ms, id, _)) = keys.last() else {
                    break;
                };
                after = (day.clone(), *ms, id.clone());
                for (day, ms, key, value) in keys {
                    let hash = alert_id(&serde_json::from_str(&value)?);
                    // An updated key may reappear beyond this page.
                    if hash == key {
                        continue;
                    }
                    tx.execute(
                        "UPDATE OR IGNORE alerts SET id=?4 WHERE session=?1 AND ms=?2 AND id=?3",
                        params![day, ms, key, hash],
                    )?;
                    tx.execute(
                        "DELETE FROM alerts WHERE session=?1 AND ms=?2 AND id=?3",
                        params![day, ms, key],
                    )?;
                }
            }
            if version < 2 {
                // Preserve the extent of already observed prints even if an
                // earlier process recorded no connection counters. Do not invent
                // continuous coverage or infer a direction against condition flags.
                tx.execute_batch("UPDATE alerts SET value=json_set(value,
                '$.taker','unknown','$.inferred_dealer_change',NULL,
                '$.kind','block','$.cluster_premium',NULL)
                WHERE (json_extract(value,'$.condition')=145 AND json_extract(value,'$.taker')='sell')
                   OR (json_extract(value,'$.condition')=146 AND json_extract(value,'$.taker')='buy');")?;
                let ranges = tx
                    .prepare("SELECT session,MIN(ms),MAX(ms) FROM alerts GROUP BY session")?
                    .query_map([], |r| {
                        Ok((
                            r.get::<_, String>(0)?,
                            r.get::<_, u32>(1)?,
                            r.get::<_, u32>(2)?,
                        ))
                    })?
                    .collect::<rusqlite::Result<Vec<_>>>()?;
                for (day, start, end) in ranges {
                    use rusqlite::OptionalExtension;
                    let body:Option<String>=tx.query_row("SELECT value FROM entries WHERE session=?1 AND kind='coverage' AND key='recent'",
                    [&day],|r|r.get(0)).optional()?;
                    let mut coverage: super::alerts::RadarFlowCoverage = body
                        .as_deref()
                        .map(serde_json::from_str)
                        .transpose()?
                        .unwrap_or_default();
                    coverage.first_ms = Some(coverage.first_ms.unwrap_or(start).min(start));
                    coverage.last_ms = Some(coverage.last_ms.unwrap_or(end).max(end));
                    tx.execute(
                        "INSERT OR REPLACE INTO entries VALUES(?1,'coverage','recent',?2)",
                        params![day, serde_json::to_string(&coverage)?],
                    )?;
                }
            }
            tx.pragma_update(None, "user_version", 3)?;
            tx.commit()?;
        }
        Ok(Self(conn, root.to_owned()))
    }
    pub fn prune(&self, day: NaiveDate) -> Result<()> {
        let cutoff = (day - chrono::Days::new(14)).to_string();
        self.0
            .execute("DELETE FROM alerts WHERE session < ?1", [&cutoff])?;
        self.0
            .execute("DELETE FROM minutes WHERE session < ?1", [&cutoff])?;
        self.0.execute(
            "DELETE FROM entries WHERE session < ?1 AND kind NOT IN ('daily','trial','trial_prints')",
            [&cutoff],
        )?;
        self.0.execute(
            "DELETE FROM entries WHERE session < ?1 AND kind IN ('trial','trial_prints')",
            [(day - chrono::Days::new(62)).to_string()],
        )?;
        self.0.execute(
            "DELETE FROM entries WHERE session < ?1",
            [(day - chrono::Days::new(400)).to_string()],
        )?;
        Ok(())
    }
    pub fn series(&self, day: NaiveDate) -> Result<Daily> {
        let mut history = Daily::new();
        let mut q=self.0.prepare("SELECT session,key,value FROM entries WHERE kind='daily' AND session < ?1 ORDER BY session")?;
        let mut rows = q.query([day.to_string()])?;
        while let Some(r) = rows.next()? {
            let date = r.get::<_, String>(0)?.parse()?;
            let bar = serde_json::from_str(&r.get::<_, String>(2)?)?;
            history.entry(r.get(1)?).or_default().insert(date, bar);
        }
        Ok(history)
    }
    pub fn minutes(&self, now: Clock) -> Result<HashMap<String, Minutes>> {
        let mut data = HashMap::<String, Minutes>::new();
        let mut q = self.0.prepare(
            "SELECT symbol,end_minute,value FROM minutes WHERE session=?1 AND end_minute<=?2",
        )?;
        let mut rows = q.query(params![now.day.to_string(), now.settled()])?;
        while let Some(r) = rows.next()? {
            data.entry(r.get(0)?)
                .or_default()
                .insert(r.get(1)?, serde_json::from_str(&r.get::<_, String>(2)?)?);
        }
        Ok(data)
    }
    pub fn write_bars(&self, day: NaiveDate, symbol: &str, new: &Minutes) -> Result<()> {
        if new.is_empty() {
            return Ok(());
        }
        let tx = self.0.unchecked_transaction()?;
        let date = day.to_string();
        {
            let mut put =
                tx.prepare_cached("INSERT OR REPLACE INTO minutes VALUES(?1,?2,?3,?4)")?;
            for (t, bar) in new {
                put.execute(params![date, symbol, t, serde_json::to_string(bar)?])?;
            }
        }
        tx.commit()?;
        Ok(())
    }
    pub fn persist(
        &self,
        day: NaiveDate,
        kind: &str,
        key: &str,
        value: &impl Serialize,
    ) -> Result<()> {
        self.0.execute(
            "INSERT OR REPLACE INTO entries VALUES(?1,?2,?3,?4)",
            params![day.to_string(), kind, key, serde_json::to_string(value)?],
        )?;
        Ok(())
    }
    pub fn write_entries<'a, T: Serialize + 'a>(
        &self,
        day: NaiveDate,
        kind: &str,
        iter: impl Iterator<Item = (&'a String, &'a T)>,
    ) -> Result<()> {
        let tx = self.0.unchecked_transaction()?;
        let date = day.to_string();
        {
            let mut put =
                tx.prepare_cached("INSERT OR REPLACE INTO entries VALUES(?1,?2,?3,?4)")?;
            for (name, v) in iter {
                put.execute(params![date, kind, name, serde_json::to_string(v)?])?;
            }
        }
        tx.commit()?;
        Ok(())
    }
    pub fn entries<T: DeserializeOwned>(
        &self,
        day: NaiveDate,
        kind: &str,
    ) -> Result<HashMap<String, T>> {
        let mut out = HashMap::new();
        let mut q = self
            .0
            .prepare("SELECT key,value FROM entries WHERE session=?1 AND kind=?2")?;
        let mut rows = q.query(params![day.to_string(), kind])?;
        while let Some(r) = rows.next()? {
            out.insert(r.get(0)?, serde_json::from_str(&r.get::<_, String>(1)?)?);
        }
        Ok(out)
    }
    pub fn recent<T: DeserializeOwned + Default>(&self, day: NaiveDate, kind: &str) -> Result<T> {
        Ok(self
            .entries(day, kind)?
            .remove("recent")
            .unwrap_or_default())
    }
}

pub(super) fn protected(root: &Path) -> Result<std::collections::BTreeSet<String>> {
    use std::io::Read;
    let mut file = read_store::open_file(root, Path::new("market-radar/held.txt"))?
        .context("no protected list")?;
    ensure!(
        file.metadata()?.len() <= 64 * 1024,
        "protected list too long"
    );
    let mut body = String::new();
    file.read_to_string(&mut body)?;
    let mut names = std::collections::BTreeSet::new();
    for s in body.lines().map(str::trim).filter(|s| !s.is_empty()) {
        ensure!(valid_root(s), "expected one root per line");
        names.insert(s.to_string());
    }
    Ok(names)
}

/// Only the most recent gap-free tail is suitable for preselection. Publish
/// stale observations for context without treating a month-long gap as a day.
pub(super) fn screen(
    history: BTreeMap<NaiveDate, Bar>,
    day: NaiveDate,
    cfg: &Config,
) -> Option<finance_collector::radar::bars::DailyScreen> {
    use super::session::{close, prior};
    use finance_collector::radar::bars::daily;
    let mut before = day;
    let mut continuous = BTreeMap::new();
    for (&d, &bar) in history
        .range(..day)
        .rev()
        .filter(|(d, _)| close(**d, cfg) > 0)
    {
        if prior(before, cfg) != Some(d) {
            if continuous.is_empty() {
                continuous.insert(d, bar);
            }
            break;
        }
        continuous.insert(d, bar);
        before = d;
        if continuous.len() >= 260 {
            break;
        }
    }
    daily(&continuous, day)
}
impl Journal {
    pub fn append_alerts(&self, day: NaiveDate, items: &[RadarAlert]) -> Result<()> {
        if items.is_empty() {
            return Ok(());
        }
        let tx = self.0.unchecked_transaction()?;
        // Use the same transaction and deduplication key as the alert journal.
        let mut counts: BTreeMap<finance_collector::radar::flow::PrintKind, u64> =
            self.recent(day, "trial_prints")?;
        let date = day.to_string();
        {
            let mut put =
                tx.prepare_cached("INSERT OR IGNORE INTO alerts VALUES(?1,?2,?3,?4,?5)")?;
            for a in items {
                if put.execute(params![
                    date,
                    a.ms,
                    alert_id(a),
                    a.symbol,
                    serde_json::to_string(a)?
                ])? == 1
                {
                    *counts.entry(a.kind).or_default() += 1;
                }
            }
        }
        self.persist(day, "trial_prints", "recent", &counts)?;
        tx.commit()?;
        Ok(())
    }
    pub fn alerts(&self, day: NaiveDate, symbol: Option<&str>) -> Result<Vec<RadarAlert>> {
        let mut query=self.0.prepare(if symbol.is_some(){
            "SELECT value FROM alerts WHERE session=?1 AND symbol=?2 ORDER BY ms DESC,id DESC LIMIT 100"
        }else{
            "SELECT value FROM alerts WHERE session=?1 AND ?2 IS NULL ORDER BY ms DESC,id DESC LIMIT 100"
        })?;
        let mut rows = query.query(params![day.to_string(), symbol])?;
        let mut out = Vec::new();
        while let Some(row) = rows.next()? {
            out.push(serde_json::from_str(&row.get::<_, String>(0)?)?);
        }
        Ok(out)
    }
    pub fn prior_outcomes(&self, day: NaiveDate, symbol: &str) -> Result<Vec<RadarOutcome>> {
        let mut q = self
            .0
            .prepare("SELECT value FROM entries WHERE session=?1 AND kind='outcomes' AND key=?2")?;
        let mut rows = q.query(params![day.to_string(), symbol])?;
        let Some(r) = rows.next()? else {
            return Ok(vec![]);
        };
        Ok(serde_json::from_str(&r.get::<_, String>(0)?)?)
    }
}
