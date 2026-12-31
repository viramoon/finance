//! Local-only research projections. Browser reads never trigger Terminal calls.
mod lifetime;
#[cfg(test)]
mod tests;
mod types;
use super::{ApiError, ErrorBody, ReadSources, invalid, parse, session::Clock, unavailable};
use crate::read_store;
use anyhow::{Context, Result, ensure};
use axum::{
    Json,
    extract::{Query, rejection::QueryRejection},
};
use chrono::{Days, NaiveDate, Utc};
use finance_collector::{
    market_ingress::ProductPolicy,
    option_exposure::{FlipCrossing, sampled_crossings},
    radar::{exact, positive_price, valid_root},
};
use finance_market_protocol::DecimalText;
use rusqlite::{Connection, OptionalExtension, params};
use rust_decimal::Decimal;
use rustix::fs::{AtFlags, FileType, statat};
use serde::{Deserialize, Serialize};
use std::{
    collections::BTreeMap,
    path::{Path, PathBuf},
    sync::Arc,
};
use types::*;
use utoipa::{IntoParams, ToSchema};

const ROWS: usize = 21;
const COLUMNS: usize = 8;
const PRINTS: usize = 50;
const MILLIS: u32 = 86_400_000;

fn read_cell(raw: &str) -> Result<OptionCell> {
    ensure!(raw.len() < 4096);
    let mut cell: OptionCell = serde_json::from_str(raw)?;
    // Older projections preferred the EOD field. Serve the same tape-only
    // alias for old and new sessions without rewriting the evidence.
    ensure!(
        cell.volume.is_none() || cell.volume == cell.tape_volume || cell.volume == cell.eod_volume
    );
    cell.volume.clone_from(&cell.tape_volume);
    Ok(cell)
}

pub(super) struct Reader {
    pub(super) root: PathBuf,
    pub(super) limit: Arc<tokio::sync::Semaphore>,
}
impl Reader {
    pub(super) fn new(root: PathBuf) -> Self {
        Self {
            root,
            limit: Arc::new(tokio::sync::Semaphore::new(4)),
        }
    }
}

pub(super) fn open_ledger(dir: &Path, name: &str) -> Result<Connection> {
    let private = read_store::private_directory(dir, Path::new("market-radar"), false)?
        .context("missing study")?;
    for suffix in ["", "-wal", "-shm", "-journal"] {
        match statat(
            &private,
            format!("{name}{suffix}"),
            AtFlags::SYMLINK_NOFOLLOW,
        ) {
            Ok(st)
                if st.st_uid == rustix::process::geteuid().as_raw()
                    && st.st_mode & 0o077 == 0
                    && st.st_nlink == 1
                    && FileType::from_raw_mode(st.st_mode) == FileType::RegularFile => {}
            Err(rustix::io::Errno::NOENT) if !suffix.is_empty() => (),
            _ => anyhow::bail!("private study unavailable"),
        }
    }
    let db = read_store::open(dir, &Path::new("market-radar").join(name))
        .map_err(|_| anyhow::anyhow!("unavailable"))?
        .context("missing study")?;
    db.execute_batch("PRAGMA query_only=ON; PRAGMA trusted_schema=OFF; BEGIN DEFERRED;")?;
    Ok(db)
}
pub(super) fn open(dir: &Path, license: &str) -> Result<Connection> {
    let db = open_ledger(dir, "options-v1.sqlite")?;
    let ok: bool = db.query_row(
        "SELECT version=1 AND license=? FROM option_owner WHERE id=1",
        [license],
        |r| r.get(0),
    )?;
    ensure!(ok, "grant mismatch");
    Ok(db)
}
/// Session parameters only. The stored multiplier overrides are not evidence for a print.
pub(super) struct StudySession {
    pub(super) start: u16,
    pub(super) extra: u16,
    pub(super) legacy: bool,
}

pub(super) fn study_session(db: &Connection, symbol: &str) -> Result<StudySession> {
    let raw: String = db.query_row(
        "SELECT settings FROM option_owner WHERE id=1 AND version=1",
        [],
        |r| r.get(0),
    )?;
    // Settings.projection_version wraps the original JSON *string* exactly once.
    // Decode the fixed-size payload itself, never recurse into a nested envelope.
    let (payload, legacy) = match serde_json::from_str::<(String, String)>(&raw) {
        Ok((tag, payload)) => {
            ensure!(tag == "terms.v2", "unknown option projection");
            (payload, false)
        }
        Err(_) => (raw, true),
    };
    type Fields = (
        DecimalText,
        BTreeMap<String, u32>,
        u16,
        BTreeMap<String, u16>,
        u16,
    );
    let (premium, overrides, start, ends, slice) = serde_json::from_str::<Fields>(&payload)?;
    ensure!(
        premium.value() > Decimal::ZERO
            && premium.value() <= Decimal::from(1_000_000_000_000_000u64)
            && start <= finance_collector::radar::bars::OPEN
            && (1..=1440).contains(&slice)
            && ends.values().all(|&m| m <= 479)
            && overrides.values().all(|m| (1..=1_000_000).contains(m)),
        "invalid option projection"
    );
    Ok(StudySession {
        start,
        extra: ends.get(symbol).copied().unwrap_or_default(),
        legacy,
    })
}

/// A continuity checkpoint removed the raw study rows in the same transaction
/// as this marker. A tape restore does not hydrate these rows.
pub(super) fn detail_cold(db: &Connection, day: &str, root: &str) -> Result<bool> {
    Ok(read_store::has_table(db, "cold_study")?
        && db.query_row(
            "SELECT EXISTS(SELECT 1 FROM cold_study WHERE day=? AND root=?)",
            params![day, root],
            |r| r.get(0),
        )?)
}

async fn read<T: Send + 'static>(
    sources: ReadSources,
    root: &str,
    day: NaiveDate,
    f: impl FnOnce(&Connection, ProductPolicy) -> Result<T> + Send + 'static,
) -> Result<Json<T>, ApiError> {
    let handle = sources.0.radar.as_ref().ok_or_else(unavailable)?;
    if !valid_root(root)
        || day > Clock::at(Utc::now(), &handle.config).day
        || day < NaiveDate::from_ymd_opt(2012, 1, 1).unwrap()
    {
        return Err(invalid());
    }
    let permit = handle
        .options
        .limit
        .clone()
        .try_acquire_owned()
        .map_err(|_| unavailable())?;
    let policy = handle
        .config
        .theta
        .as_ref()
        .ok_or_else(unavailable)?
        .access
        .clone();
    let dir = handle.options.root.clone();
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        f(&open(&dir, policy.license.as_str())?, policy)
    })
    .await
    .map_err(|_| unavailable())?
    .map(Json)
    .map_err(|_| unavailable())
}

fn decode(day: &str, body: &str) -> Result<OptionSession> {
    ensure!(body.len() <= 65536);
    let mut v: OptionSession = serde_json::from_str(body)?;
    ensure!(
        v.session_date.to_string() == day
            && v.comparisons.len() == 6
            && v.sources.len() <= 10
            && v.curve.len() <= 201
    );
    v.crossings.clear();
    if !v.curve.is_empty() {
        let spots = v
            .curve
            .iter()
            .map(|p| p.spot.parse::<DecimalText>())
            .collect::<Result<Vec<_>, _>>()?;
        let values = v
            .curve
            .iter()
            .map(|p| Decimal::from_str_exact(&p.net))
            .collect::<Result<Vec<_>, _>>()?;
        v.crossings = sampled_crossings(&values, &spots).context("invalid curve")?;
    }
    Ok(v)
}

#[derive(Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in=Query)]
pub struct HeatmapQuery {
    pub root: String,
    pub session_date: NaiveDate,
    pub zero_dte: Option<bool>,
    pub expiry_offset: Option<u32>,
    pub strike_offset: Option<u32>,
    pub center: Option<String>,
}
pub(super) fn mills(s: &str) -> Option<i64> {
    let p = positive_price(s)?;
    let m = p.checked_mul(Decimal::from(1000))?;
    m.fract()
        .is_zero()
        .then(|| m.trunc().to_string().parse().ok())
        .flatten()
}
fn strike(m: i64) -> String {
    exact(Decimal::new(m, 3))
}

impl HeatmapQuery {
    fn valid(&self) -> bool {
        self.strike_offset.unwrap_or(0) <= 100000
            && self.expiry_offset.unwrap_or(0) <= 10000
            && self
                .center
                .as_deref()
                .is_none_or(|v| self.strike_offset.is_none() && mills(v).is_some())
    }
    fn page(self, db: &Connection, access: ProductPolicy) -> Result<OptionHeatmap> {
        let root = self.root;
        let session_date = self.session_date;
        let day = session_date.to_string();
        let mut report = db
            .query_row(
                "SELECT body FROM reports WHERE day=? AND root=?",
                params![day, root],
                |r| r.get::<_, String>(0),
            )
            .optional()?
            .map(|v| decode(&day, &v))
            .transpose()?;
        let pending = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM dirty WHERE day=? AND root=?)",
            params![day, root],
            |r| r.get(0),
        )?;
        if let Some(s) = &mut report {
            s.pending = pending;
        }
        let zero = self.zero_dte.unwrap_or(false);
        let mut c=db.prepare("SELECT DISTINCT expiry FROM cells WHERE day=? AND root=? AND (NOT ? OR last_trade=day) ORDER BY expiry LIMIT 10001")?;
        let all = c
            .query_map(params![day, root, zero], |r| r.get::<_, String>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        ensure!(all.len() <= 10000);
        let expiry_count = all.len() as u32;
        let expiry_offset = self.expiry_offset.unwrap_or_default().min(expiry_count);
        let expiries = all
            .iter()
            .skip(expiry_offset as usize)
            .take(COLUMNS)
            .map(|v| v.parse::<NaiveDate>())
            .collect::<Result<Vec<_>, _>>()?;
        let mut c = db.prepare(
            "SELECT DISTINCT strike FROM cells WHERE day=? AND root=? AND (NOT ? OR last_trade=day)
             AND expiry BETWEEN ? AND ? ORDER BY strike DESC LIMIT 100001",
        )?;
        let lo = expiries.first().map(ToString::to_string);
        let hi = expiries.last().map(ToString::to_string);
        let prices = c
            .query_map(params![day, root, zero, lo, hi], |r| r.get::<_, i64>(0))?
            .collect::<Result<Vec<_>, _>>()?;
        ensure!(prices.len() <= 100000);
        let strike_count = prices.len() as u32;
        let anchor = self.center.as_deref().and_then(mills).or_else(|| {
            let s = report.as_ref()?.spot.as_deref().and_then(positive_price)?;
            s.checked_mul(1000.into())?
                .round()
                .to_string()
                .parse::<i64>()
                .ok()
        });
        let offset = self
            .strike_offset
            .map(|v| v as usize)
            .unwrap_or_else(|| {
                let i = anchor
                    .map(|a| prices.partition_point(|p| *p > a))
                    .unwrap_or(prices.len() / 2);
                i.saturating_sub(ROWS / 2)
                    .min(prices.len().saturating_sub(ROWS))
            })
            .min(prices.len());
        let visible = &prices[offset..(offset + ROWS).min(prices.len())];
        let mut cells = Vec::new();
        let mut sql=db.prepare("SELECT body FROM cells WHERE day=? AND root=? AND (NOT ? OR last_trade=day)
            AND expiry BETWEEN ? AND ? AND strike BETWEEN ? AND ? ORDER BY strike DESC,expiry,right LIMIT 337")?;
        let mut rows = sql.query(params![
            day,
            root,
            zero,
            lo,
            hi,
            visible.last(),
            visible.first()
        ])?;
        while let Some(row) = rows.next()? {
            ensure!(cells.len() < ROWS * COLUMNS * 2);
            let v = row.get::<_, String>(0)?;
            cells.push(read_cell(&v)?);
        }
        Ok(OptionHeatmap {
            access,
            root,
            session_date,
            report,
            pending,
            strike_offset: offset as u32,
            strike_count,
            expiry_offset,
            expiry_count,
            strikes: visible.iter().map(|m| strike(*m)).collect(),
            expiries,
            cells,
        })
    }
}

#[utoipa::path(get,path="/api/v1/market/radar/heatmap",params(HeatmapQuery),
    responses((status=200,body=OptionHeatmap),(status=400,body=ErrorBody),(status=503,body=ErrorBody)))]
pub(crate) async fn option_heatmap(
    sources: ReadSources,
    query: Result<Query<HeatmapQuery>, QueryRejection>,
) -> Result<Json<OptionHeatmap>, ApiError> {
    let q = parse(query)?;
    if !q.valid() {
        return Err(invalid());
    }
    read(sources, &q.root.clone(), q.session_date, move |db, a| {
        q.page(db, a)
    })
    .await
}

#[derive(Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in=Query)]
pub struct ComparisonQuery {
    pub root: String,
    pub start: NaiveDate,
    pub end: NaiveDate,
}
#[utoipa::path(get,path="/api/v1/market/radar/reconciliation",params(ComparisonQuery),
    responses((status=200,body=OptionReconciliation),(status=400,body=ErrorBody),(status=503,body=ErrorBody)))]
pub(crate) async fn option_reconciliation(
    sources: ReadSources,
    query: Result<Query<ComparisonQuery>, QueryRejection>,
) -> Result<Json<OptionReconciliation>, ApiError> {
    let q = parse(query)?;
    if !(0..62).contains(&(q.end - q.start).num_days()) {
        return Err(invalid());
    }
    read(sources, &q.root.clone(), q.end, move |db, access| {
        let mut sql = db.prepare(
            "SELECT r.day,r.body,d.day IS NOT NULL FROM reports r LEFT JOIN dirty d USING(day,root)
             WHERE r.root=? AND r.day BETWEEN ? AND ? ORDER BY r.day DESC LIMIT 63",
        )?;
        let mut rows = sql.query(params![q.root, q.start.to_string(), q.end.to_string()])?;
        let mut sessions = Vec::new();
        while let Some(row) = rows.next()? {
            let mut s = decode(&row.get::<_, String>(0)?, &row.get::<_, String>(1)?)?;
            s.pending = row.get(2)?;
            s.curve.clear();
            s.crossings.clear();
            sessions.push(s);
        }
        ensure!(sessions.len() <= 62);
        Ok(OptionReconciliation {
            access,
            root: q.root,
            start: q.start,
            end: q.end,
            sessions,
        })
    })
    .await
}

#[derive(Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in=Query)]
pub struct PrintQuery {
    pub root: String,
    pub session_date: NaiveDate,
    pub expiry: Option<NaiveDate>,
    pub strike: Option<String>,
    pub right: Option<String>,
    pub unusual: Option<bool>,
    pub before: Option<String>,
}

fn decode_sample(r: &rusqlite::Row<'_>, i: usize) -> Result<Option<QuoteMatch>> {
    r.get::<_, Option<String>>(i)?
        .map(|v| {
            ensure!(v.len() <= 4096);
            Ok(serde_json::from_str(&v)?)
        })
        .transpose()
}

// Exposure audit belongs to the exact execution clock. The session summary
// can include revisions published after individual prints.
impl OptionPrintPage {
    pub(super) fn bind_terms(&mut self, dir: &Path) -> Result<()> {
        let mut terms = super::option_terms::Reader::open(dir);
        let base = super::watermarks::eastern_minute_utc(self.session_date, 0)?
            .timestamp_nanos_opt()
            .context("invalid trade clock")?;
        for row in &mut self.rows {
            let at = base
                .checked_add(i64::from(row.ms) * 1_000_000)
                .context("invalid trade clock")?;
            let name = format!(
                "{}:{}:{}:{}",
                self.root,
                row.expiry,
                mills(&row.strike).context("invalid strike")?,
                row.right
            );
            let proof = terms.as_mut().and_then(|reader| reader.at(&name, at));
            row.native_id = Some(name);
            if let Some(t) = proof {
                row.spec_version = Some(t.version);
                row.multiplier = Some(t.multiplier);
                row.contract_id = Some(t.contract_id);
                row.underlying_id = Some(t.underlying_id);
            } else {
                row.amount_reason = Some("unknown_multiplier".into());
                row.cluster = None;
                row.unusual = false;
            }
        }
        if self.unusual {
            // Old pending shelves can include alerts computed using a root default.
            // A page cannot attest that filter until the terms repair completes.
            ensure!(
                self.rows.iter().all(|r| r.unusual),
                "unverified premium filter"
            );
        }
        Ok(())
    }
}

impl PrintQuery {
    fn prefix(&self) -> String {
        format!(
            "{}~{}~{}~{}~{}~{}~",
            self.session_date,
            self.root,
            self.expiry.map(|d| d.to_string()).unwrap_or_default(),
            self.strike
                .as_deref()
                .and_then(mills)
                .map(strike)
                .unwrap_or_default(),
            self.right.as_deref().unwrap_or_default(),
            u8::from(self.unusual.unwrap_or(false))
        )
    }
    fn bounds(&self) -> Option<(u32, i64)> {
        match (self.expiry, self.strike.as_deref(), self.right.as_deref()) {
            (Some(e), Some(s), Some("C" | "P")) if e >= self.session_date && mills(s).is_some() => {
            }
            (None, None, None) if self.unusual == Some(true) => (),
            _ => return None,
        }
        let Some(key) = self.before.as_deref() else {
            return Some((MILLIS, i64::MAX));
        };
        let key = key.strip_prefix(&self.prefix())?;
        if key.len() > 40 || !key.bytes().all(|b| b.is_ascii_digit() || b == b'.') {
            return None;
        }
        let (time, last) = key.split_once('.')?;
        let ms = time.parse::<u32>().ok()?;
        let id = last.parse::<i64>().ok()?;
        (ms < MILLIS && id > 0).then_some((ms, id))
    }
    fn page(self, db: &Connection, access: ProductPolicy) -> Result<OptionPrintPage> {
        let (ms, id) = self.bounds().context("bad cursor")?;
        let day = self.session_date.to_string();
        let expiry = self.expiry.map(|d| d.to_string());
        let price = self.strike.as_deref().and_then(mills);
        let only_large = self.unusual.unwrap_or(false);
        let filter = if expiry.is_some() {
            "expiry=?5 AND strike=?6 AND right=?7"
        } else {
            "?5 IS NULL AND ?6 IS NULL AND ?7 IS NULL"
        };
        let big = if only_large { "AND unusual=1" } else { "" };
        let sql=format!("SELECT ms,id,expiry,strike,right,seq,exchange,condition,live,ordered,strict,inclusive,unusual,cluster,quality
            FROM pairs WHERE day=?1 AND root=?2 AND (ms,id)<(?3,?4) AND {filter} {big} ORDER BY ms DESC,id DESC LIMIT 51");
        let mut stmt = db.prepare(&sql)?;
        let mut items = stmt.query(params![day, self.root, ms, id, expiry, price, self.right])?;
        let mut rows = Vec::new();
        let mut last = None;
        let mut next_cursor = None;
        let prefix = self.prefix();
        while let Some(r) = items.next()? {
            if rows.len() == PRINTS {
                next_cursor = last;
                break;
            }
            let ms = r.get::<_, u32>(0)?;
            last = Some(format!("{prefix}{}.{}", ms, r.get::<_, i64>(1)?));
            rows.push(OptionPrint {
                native_id: None,
                contract_id: None,
                underlying_id: None,
                spec_version: None,
                multiplier: None,
                amount_reason: None,
                ms,
                expiry: r.get::<_, String>(2)?.parse()?,
                strike: strike(r.get(3)?),
                right: r.get(4)?,
                sequence: r.get::<_, i64>(5)?.to_string(),
                exchange: r.get(6)?,
                condition: r.get(7)?,
                live: decode_sample(r, 8)?,
                ordered: decode_sample(r, 9)?,
                strict: decode_sample(r, 10)?,
                inclusive: decode_sample(r, 11)?,
                unusual: r.get(12)?,
                cluster: r.get(13)?,
                quality: r.get(14)?,
            });
        }
        let pending: bool = db.query_row(
            "SELECT EXISTS(SELECT 1 FROM dirty WHERE day=? AND root=?)",
            params![day, self.root],
            |r| r.get(0),
        )?;
        let pending = pending || detail_cold(db, &day, &self.root)?;
        let mut history = Vec::new();
        let mut observed = lifetime::Observed::default();
        let mut minutes = BTreeMap::<u32, OptionMinute>::new();
        if let (Some(expiry), Some(price), Some(side)) = (expiry, price, self.right.as_deref())
            && self.before.is_none()
        {
            let contract = params![day, self.root, expiry, price, side];
            let start = self
                .session_date
                .checked_sub_days(Days::new(61))
                .context("bad start")?
                .to_string();
            let mut h = db.prepare(
                "SELECT c.day,c.body,d.day IS NOT NULL FROM cells c INDEXED BY history
                 LEFT JOIN dirty d USING(day,root) WHERE c.day<=? AND c.root=? AND c.expiry=?
                 AND c.strike=? AND c.right=? ORDER BY c.day LIMIT 10001",
            )?;
            let mut records = h.query(contract)?;
            while let Some(row) = records.next()? {
                let stamp = row.get::<_, String>(0)?;
                let session_date = stamp.parse::<NaiveDate>()?;
                let raw = row.get::<_, String>(1)?;
                let cell = read_cell(&raw)?;
                ensure!(
                    cell.expiry.to_string() == expiry
                        && mills(&cell.strike) == Some(price)
                        && cell.right == side
                );
                observed.include(session_date, &cell, row.get(2)?)?;
                if stamp >= start {
                    ensure!(history.len() < 62);
                    history.push(ContractSession {
                        pending: row.get(2)?,
                        session_date,
                        cell,
                    });
                }
            }
            let mut m=db.prepare("SELECT minute,body FROM minutes WHERE day=? AND root=? AND expiry=? AND strike=? AND right=? ORDER BY minute LIMIT 1441")?;
            let mut records = m.query(contract)?;
            while let Some(row) = records.next()? {
                let minute = row.get::<_, u32>(0)?;
                ensure!(minute < 1440);
                let mut f: MinuteFlow = serde_json::from_str(&row.get::<_, String>(1)?)?;
                if f.buy.is_none() || f.sell.is_none() {
                    f.premium = None;
                    f.buy = None;
                    f.sell = None;
                }
                if f.volume == f.unknown {
                    f.dealer = None;
                }
                minutes.insert(
                    minute,
                    OptionMinute {
                        minute,
                        flow: Some(f),
                        greeks: None,
                    },
                );
            }
            let mut g=db.prepare("SELECT ms,body FROM greeks WHERE day=? AND root=? AND expiry=? AND strike=? AND right=? ORDER BY ms LIMIT 1441")?;
            let mut records = g.query(contract)?;
            let mut samples = 0;
            while let Some(row) = records.next()? {
                let ms = row.get::<_, u32>(0)?;
                samples += 1;
                ensure!(ms < MILLIS && samples <= 1440);
                let minute = ms / 60000;
                let sample: MinuteGreeks = serde_json::from_str(&row.get::<_, String>(1)?)?;
                ensure!(sample.ms == ms);
                minutes
                    .entry(minute)
                    .or_insert_with(|| OptionMinute {
                        minute,
                        ..Default::default()
                    })
                    .greeks = Some(sample);
            }
        }
        Ok(OptionPrintPage {
            pending,
            expiry: self.expiry,
            strike: price.map(strike),
            right: self.right,
            unusual: only_large,
            before: self.before,
            access,
            root: self.root,
            session_date: self.session_date,
            rows,
            minutes: minutes.into_values().collect(),
            history,
            observed: observed.finish(),
            next_cursor,
        })
    }
}

#[utoipa::path(get,path="/api/v1/market/radar/prints",params(PrintQuery),
    responses((status=200,body=OptionPrintPage),(status=400,body=ErrorBody),(status=503,body=ErrorBody)))]
pub(crate) async fn option_prints(
    sources: ReadSources,
    query: Result<Query<PrintQuery>, QueryRejection>,
) -> Result<Json<OptionPrintPage>, ApiError> {
    let q = parse(query)?;
    q.bounds().ok_or_else(invalid)?;
    let dir = sources
        .0
        .radar
        .as_ref()
        .ok_or_else(unavailable)?
        .options
        .root
        .clone();
    read(sources, &q.root.clone(), q.session_date, move |db, a| {
        let mut page = q.page(db, a)?;
        page.bind_terms(&dir)?;
        Ok(page)
    })
    .await
}
