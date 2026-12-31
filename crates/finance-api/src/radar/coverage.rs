//! Minute-level evidence from the private staging ledgers. A read never queues
//! a broker request, opens an archive, or infers trades from OI, quotes or Greeks.
mod final_session;
mod gaps;
mod mini;
mod option;
use crate::read_values::{GapReason, GapSpan};
#[cfg(test)]
mod reference_tests;
#[cfg(test)]
mod tests;
mod underlying;

use super::{
    ApiError, Config, ErrorBody, ReadSources, invalid,
    minute_sync::reference_kind,
    options, parse,
    session::{self, Clock},
    unavailable,
};
use anyhow::{Context, Result, ensure};
use axum::{
    Json,
    extract::{Query, State, rejection::QueryRejection},
};
use chrono::{NaiveDate, Utc};
use finance_collector::{
    market_ingress::ProductPolicy,
    radar::{
        bars::{Bar, GapClass, OPEN, SettledSparse, classify_minute_code, classify_session_gap},
        exact, morning_settlement, valid_root,
    },
};
use finance_ib::market::future_spec;
use finance_market_protocol::DecimalText;
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};

#[derive(Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in=Query)]
pub struct CoverageQuery {
    symbol: String,
    start: NaiveDate,
    end: NaiveDate,
    expiry: Option<NaiveDate>,
    strike: Option<String>,
    right: Option<String>,
    detail: Option<NaiveDate>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct MinuteCoverage {
    access: ProductPolicy,
    symbol: String,
    asset: String,
    expiry: Option<NaiveDate>,
    strike: Option<String>,
    right: Option<String>,
    as_of: String,
    days: Vec<CoverageDay>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    gap_spans: Vec<GapSpan>,
    detail: Option<NaiveDate>,
    bars: Vec<CoverageBar>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    watermarks: Option<super::watermarks::RadarSourceWatermark>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct CoverageDay {
    session_date: NaiveDate,
    start_minute: u16,
    minutes: String,
    state: String,
    reason: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    receipt: Option<super::watermarks::DayPartitionReceipt>,
    /// Verified final trading instant. A trailing 'o' is outside the contract lifecycle.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    last_trade_at: Option<chrono::DateTime<Utc>>,
}

impl CoverageDay {
    pub fn gap_class(&self, is_option: bool) -> GapClass {
        classify_session_gap(&self.state, self.reason.as_deref(), is_option)
    }

    pub fn minute_gap_class(&self, offset: usize) -> Option<GapClass> {
        let code = *self.minutes.as_bytes().get(offset)?;
        classify_minute_code(code, &self.state, self.reason.as_deref())
    }
}

#[derive(Debug, Serialize, ToSchema)]
pub struct CoverageBar {
    minute: u16,
    open: String,
    high: String,
    low: String,
    close: String,
    volume: Option<String>,
    trades: Option<String>,
}

struct Day {
    symbol: String,
    date: NaiveDate,
    start: u16,
    mask: Vec<u8>,
    option_gaps: Vec<Option<GapReason>>,
    state: &'static str,
    reason: Option<String>,
    last_trade_at: Option<chrono::DateTime<Utc>>,
    detail: bool,
    bars: Vec<CoverageBar>,
}
impl Day {
    fn span(&mut self, start: u16, end: u16, code: u8) -> Result<()> {
        ensure!(
            start >= self.start && start < end && usize::from(end - self.start) <= self.mask.len()
        );
        self.mask[usize::from(start - self.start)..usize::from(end - self.start)].fill(code);
        Ok(())
    }
    fn set(&mut self, state: &'static str, code: u8) {
        self.state = state;
        self.mask.fill(code);
    }
    fn bar(
        &mut self,
        minute: u16,
        code: u8,
        price: Bar,
        volume: bool,
        count: Option<i64>,
    ) -> Result<()> {
        ensure!(price.valid_for_symbol(&self.symbol) && minute < 1440);
        self.span(minute, minute + 1, code)?;
        if self.detail {
            self.bars.push(CoverageBar {
                minute,
                open: exact(price.open),
                high: exact(price.high),
                low: exact(price.low),
                close: exact(price.close),
                volume: volume.then(|| exact(price.volume)),
                trades: count.map(|c| c.to_string()),
            });
        }
        Ok(())
    }
    fn finish(
        mut self,
        now: Clock,
        is_option: bool,
        bars: &mut Vec<CoverageBar>,
        gaps: &mut Vec<GapSpan>,
        extra: u16,
    ) -> Result<CoverageDay> {
        let overnight = self.start == 0 && !is_option;
        if self.date == now.day || (overnight && self.date.pred_opt() == Some(now.day)) {
            let elapsed = if !overnight {
                now.ms
            } else if self.date == now.day {
                now.ms + 6 * 3_600_000
            } else {
                now.ms.saturating_sub(18 * 3_600_000)
            };
            let closed = ((elapsed.saturating_sub(2_000) / 60_000) as u16).max(self.start);
            for slot in self.mask.iter_mut().skip(usize::from(closed - self.start)) {
                if *slot != b'o' {
                    *slot = b'f';
                }
            }
            self.bars.retain(|v| v.minute < closed);
        }
        self.append_gaps(gaps, is_option, extra, now.utc)?;
        bars.extend(self.bars);
        let out = CoverageDay {
            session_date: self.date,
            start_minute: self.start,
            state: self.state.to_owned(),
            reason: self.reason,
            minutes: String::from_utf8(self.mask)?,
            receipt: None,
            last_trade_at: self.last_trade_at,
        };
        let _ = out.gap_class(is_option);
        ensure!(
            (0..out.minutes.len()).all(|i| out.minute_gap_class(i).is_some()),
            "unclassified coverage minute code"
        );
        Ok(out)
    }
}

impl CoverageQuery {
    fn mini_symbol(&self) -> Option<&str> {
        self.symbol.strip_prefix("EQUS.MINI:")
    }

    fn valid(&self, today: NaiveDate) -> bool {
        let root = self.mini_symbol().unwrap_or(&self.symbol);
        let valid_contract = match (&self.expiry, &self.strike, self.right.as_deref()) {
            (None, None, None) if self.mini_symbol().is_some() => {
                !finance_ib::market::dated_candidate(root) && reference_kind(root).is_none()
            }
            (None, None, None) => {
                !finance_ib::market::dated_candidate(&self.symbol)
                    || reference_kind(&self.symbol).is_some()
            }
            (Some(exp), Some(s), Some("C" | "P")) => {
                self.mini_symbol().is_none()
                    && future_spec(&self.symbol).is_none()
                    && !finance_ib::market::dated_candidate(&self.symbol)
                    && *exp >= NaiveDate::from_ymd_opt(2007, 1, 1).unwrap()
                    && *exp <= NaiveDate::from_ymd_opt(9999, 12, 31).unwrap()
                    && s.len() <= 32
                    && s.parse::<DecimalText>().is_ok()
                    && options::mills(s).is_some()
            }
            _ => false,
        };
        valid_root(root)
            && valid_contract
            && self.start >= NaiveDate::from_ymd_opt(2007, 1, 1).unwrap()
            && self.end <= today
            && (0..93).contains(&(self.end - self.start).num_days())
            && self
                .detail
                .is_none_or(|d| (self.start..=self.end).contains(&d))
    }
    fn outside(&self, day: NaiveDate, final_session: bool) -> bool {
        if let Some(expiry) = self.expiry {
            return day > expiry || (day == expiry && morning_settlement(&self.symbol));
        }
        future_spec(&self.symbol)
            .is_some_and(|(_, end)| day > end || (day == end && !final_session))
    }
    fn load(
        self,
        db: &Connection,
        cfg: &Config,
        now: Clock,
        access: ProductPolicy,
    ) -> Result<MinuteCoverage> {
        self.load_with_catalog(db, cfg, now, access, None)
    }

    fn load_with_catalog(
        self,
        db: &Connection,
        cfg: &Config,
        now: Clock,
        access: ProductPolicy,
        catalog: Option<&Connection>,
    ) -> Result<MinuteCoverage> {
        let mut asset = reference_kind(&self.symbol).unwrap_or("equity");
        let mut start = OPEN;
        let mut extra = 0;
        let mut has_bars = false;
        let mini = self
            .mini_symbol()
            .map(|symbol| mini::Ledger::new(db, symbol, &access, now))
            .transpose()?;
        if self.expiry.is_some() {
            asset = "option";
            (start, extra, has_bars) = option::settings(db, &self.symbol)?;
        } else if mini.is_none() {
            let granted: bool = db.query_row(
                "SELECT version=1 AND ib_license=? FROM handoff WHERE id=1",
                [access.license.as_str()],
                |r| r.get(0),
            )?;
            ensure!(granted, "history grant mismatch");
        }
        let mut bars = Vec::new();
        let mut days = Vec::new();
        let mut gap_spans = Vec::new();
        for date in self.start.iter_days().take_while(|day| *day <= self.end) {
            let mut close = session::close(date, cfg);
            let mut origin = start;
            // Older VX pages are cash-session comparisons. Preserve their
            // original 570-based wall clock, including signed receipts.
            let mut final_bound = None;
            if asset == "future" {
                let expected = db
                    .prepare_cached("SELECT expected FROM jobs WHERE day=? AND symbol=?")?
                    .query_row(params![date.to_string(), self.symbol], |r| {
                        r.get::<_, u16>(0)
                    })
                    .optional()?;
                if expected.is_none_or(|n| n > 390) {
                    origin = 0;
                    close = session::futures_close(date).saturating_sub(OPEN);
                    if close > 0
                        && expected.is_some()
                        && future_spec(&self.symbol).is_some_and(|(_, last)| date == last)
                    {
                        final_bound = Some(final_session::bound(
                            catalog.context("missing final session evidence")?,
                            db,
                            &self.symbol,
                            date,
                            now,
                        )?);
                    }
                }
            }
            let mut day = Day {
                symbol: if asset == "index" {
                    self.symbol.clone()
                } else {
                    String::new()
                },
                date,
                start: origin,
                mask: Vec::new(),
                option_gaps: Vec::new(),
                state: "closed",
                reason: None,
                last_trade_at: final_bound.map(|(at, _)| at),
                detail: self.detail == Some(date),
                bars: Vec::new(),
            };
            let mut receipt = None;
            if close != 0 {
                if self.outside(date, final_bound.is_some()) {
                    day.state = "outside";
                } else {
                    ensure!(origin < close + extra && close + extra < 1440);
                    day.mask = vec![b'u'; usize::from(close + extra - origin)];
                    day.state = "unplanned";
                    if self.expiry.is_some() {
                        day.option_gaps.resize(day.mask.len(), None);
                        option::load(&self, db, &mut day, has_bars)?;
                    } else if let Some(ledger) = &mini {
                        receipt = ledger.load(&mut day)?;
                    } else {
                        underlying::load(&self, db, &mut day, asset)?;
                        if let Some((_, limit)) = final_bound {
                            // Preserve the exchange-session length and signed sparse receipt.
                            for code in day.mask.iter_mut().skip(limit) {
                                *code = b'o';
                            }
                            day.bars.retain(|bar| usize::from(bar.minute) < limit);
                        }
                    }
                }
            }
            let mut row =
                day.finish(now, self.expiry.is_some(), &mut bars, &mut gap_spans, extra)?;
            row.receipt = receipt;
            days.push(row);
        }
        Ok(MinuteCoverage {
            access,
            symbol: self.mini_symbol().unwrap_or(&self.symbol).to_owned(),
            asset: asset.into(),
            expiry: self.expiry,
            strike: self.strike,
            right: self.right,
            as_of: now.utc.to_rfc3339(),
            days,
            gap_spans,
            detail: self.detail,
            bars,
            watermarks: None,
        })
    }
}

#[utoipa::path(get,path="/api/v1/market/radar/coverage",params(CoverageQuery),
    responses((status=200,body=MinuteCoverage),(status=400,body=ErrorBody),(status=503,body=ErrorBody)))]
pub(crate) async fn minute_coverage(
    State(app): State<crate::AppState>,
    sources: ReadSources,
    query: Result<Query<CoverageQuery>, QueryRejection>,
) -> Result<Json<MinuteCoverage>, ApiError> {
    let q = parse(query)?;
    let handle = sources.0.radar.as_ref().ok_or_else(unavailable)?;
    let cfg = handle.config.clone();
    let now = Clock::at(Utc::now(), &cfg);
    let last = now.trade_date_limit(q.expiry.is_none() && future_spec(&q.symbol).is_some());
    if !q.valid(last) {
        return Err(invalid());
    }
    let permit = handle
        .options
        .limit
        .clone()
        .try_acquire_owned()
        .map_err(|_| unavailable())?;
    let dir = handle.options.root.clone();
    let research_root = app.research_root.clone();
    tokio::task::spawn_blocking(move || {
        let _permit = permit;
        if q.mini_symbol().is_some() {
            let access = cfg.mini.as_ref().context("MINI disabled")?;
            let db = options::open_ledger(&dir, "databento-v1.sqlite")?;
            // The other sources' watermarks and receipts do not cover MINI.
            return q.load(&db, &cfg, now, access.clone());
        }
        let is_opt = q.expiry.is_some();
        let (db, access) = if is_opt {
            let policy = &cfg.theta.as_ref().context("options disabled")?.access;
            (options::open(&dir, policy.license.as_str())?, policy)
        } else {
            let policy = &cfg.ib.as_ref().context("underlying disabled")?.access;
            (options::open_ledger(&dir, "minutes-v1.sqlite")?, policy)
        };
        let mut out = if !is_opt
            && future_spec(&q.symbol).is_some_and(|(_, last)| (q.start..=q.end).contains(&last))
        {
            let catalog = options::open_ledger(&dir, "contracts.sqlite").ok();
            q.load_with_catalog(&db, &cfg, now, access.clone(), catalog.as_ref())?
        } else {
            q.load(&db, &cfg, now, access.clone())?
        };
        let wm_src = if is_opt {
            super::watermarks::WatermarkSource::Options
        } else {
            super::watermarks::WatermarkSource::Ib
        };
        let (wm_summary, snapshot) = super::watermarks::summarize_single_source_for_coverage(
            &dir,
            &research_root,
            &cfg,
            wm_src,
            now,
        )
        .map_or((None, Default::default()), |(wm, cov)| (Some(wm), cov));
        out.watermarks = wm_summary;
        for day_item in &mut out.days {
            if day_item.state == "outside" && out.asset == "future" {
                continue;
            }
            let snap_covered = snapshot.covers_day(wm_src, &out.symbol, day_item.session_date);
            day_item.receipt = if is_opt {
                super::watermarks::load_option_day_receipt(
                    &db,
                    &out.symbol,
                    day_item.session_date,
                    snap_covered,
                )
            } else {
                super::watermarks::load_ib_day_receipt(
                    &db,
                    &cfg,
                    &out.symbol,
                    day_item.session_date,
                    snap_covered,
                )
            };
        }
        Ok::<_, anyhow::Error>(out)
    })
    .await
    .map_err(|_| unavailable())?
    .map(Json)
    .map_err(|_| unavailable())
}
