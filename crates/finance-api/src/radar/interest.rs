//! Theta OI is one publication per contract per day. Never manufacture
//! intraday buckets or IB identifiers for these observations.
use super::{
    ApiError, Config, ErrorBody, ReadSources, invalid, parse,
    session::{Clock, close, prior},
    theta, unavailable,
};
use anyhow::{Context, Result, ensure};
use axum::{
    Extension, Json,
    extract::{Query, rejection::QueryRejection},
};
use chrono::{NaiveDate, NaiveDateTime, Utc};
use finance_collector::{
    market_ingress::ProductPolicy,
    radar::{exact, positive_price, valid_root},
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::Arc,
    time::Duration,
};
use tokio::{sync::Mutex, time::Instant};
use utoipa::{IntoParams, ToSchema};

#[derive(Debug, Clone, Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in=Query)]
pub struct RadarInterestQuery {
    pub root: String,
    pub expiry: NaiveDate,
    pub session_date: Option<NaiveDate>,
    pub compare_date: Option<NaiveDate>,
}
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct RadarOiDay {
    pub published: NaiveDate,
    pub business_date: Option<NaiveDate>,
    pub calls: Option<String>,
    pub puts: Option<String>,
    pub contracts: usize,
}
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct RadarOiContract {
    pub strike: String,
    pub right: String,
    pub current: Option<String>,
    pub previous: Option<String>,
    pub change: Option<String>,
}
#[derive(Debug, Clone, Serialize, ToSchema)]
pub struct RadarOiWindow {
    pub access: ProductPolicy,
    pub root: String,
    pub expiry: NaiveDate,
    pub current: RadarOiDay,
    pub previous: RadarOiDay,
    pub matched: usize,
    pub call_change: Option<String>,
    pub put_change: Option<String>,
    pub rows: Vec<RadarOiContract>,
    pub truncated: bool,
}
#[derive(Deserialize)]
struct Record {
    symbol: String,
    expiration: String,
    strike: String,
    right: String,
    timestamp: String,
    open_interest: u64,
}
type Series = BTreeMap<(Decimal, bool), u64>;
type Key = (String, NaiveDate, NaiveDate, NaiveDate);
type Cache = BTreeMap<Key, (Instant, RadarOiWindow)>;
#[derive(Default)]
pub(super) struct Interest {
    cache: Mutex<Cache>,
}
fn decode(body: &[u8], root: &str, expiry: NaiveDate, day: NaiveDate) -> Result<Series> {
    let mut records = csv::ReaderBuilder::new()
        .trim(csv::Trim::All)
        .from_reader(body);
    let mut out = Series::new();
    for item in records.deserialize::<Record>() {
        let v = item?;
        let at: NaiveDateTime = v.timestamp.parse()?;
        ensure!(
            v.symbol == root && theta::date(&v.expiration) == Some(expiry) && at.date() == day,
            "mismatched OI session"
        );
        let call = match v.right.to_ascii_lowercase().as_str() {
            "c" | "call" => true,
            "p" | "put" => false,
            _ => anyhow::bail!("bad right"),
        };
        let key = (positive_price(&v.strike).context("bad strike")?, call);
        ensure!(
            out.insert(key, v.open_interest).is_none(),
            "duplicate OI series"
        );
    }
    Ok(out)
}
async fn fetch(port: u16, root: &str, expiry: NaiveDate, day: NaiveDate) -> Result<Series> {
    let url = format!(
        "/v3/option/history/open_interest?symbol={root}&expiration={expiry}&date={day}&format=csv"
    );
    let body = theta::csv(port, &url, 8 * 1024 * 1024).await?;
    decode(&body, root, expiry, day)
}
fn window(cfg: &Config, key: &Key, current: Series, previous: Series) -> RadarOiWindow {
    let (root, expiry, day, compare) = key;
    let snapshot = |d, series: &Series| {
        let total = |call: bool| {
            series
                .iter()
                .filter(|((_, c), _)| *c == call)
                .map(|(_, v)| u128::from(*v))
                .reduce(|a, b| a + b)
                .map(|v| v.to_string())
        };
        RadarOiDay {
            published: d,
            business_date: prior(d, cfg),
            calls: total(true),
            puts: total(false),
            contracts: series.len(),
        }
    };
    let keys: BTreeSet<_> = current.keys().chain(previous.keys()).copied().collect();
    let mut rows = Vec::new();
    let mut matched = 0;
    let mut changes = [None::<i128>, None];
    for (strike, call) in keys {
        let a = current.get(&(strike, call));
        let b = previous.get(&(strike, call));
        let change = a.zip(b).map(|(a, b)| i128::from(*a) - i128::from(*b));
        if let Some(delta) = change {
            matched += 1;
            *changes[usize::from(call)].get_or_insert(0) += delta;
        }
        rows.push(RadarOiContract {
            strike: exact(strike),
            right: if call { "C" } else { "P" }.into(),
            current: a.map(u64::to_string),
            previous: b.map(u64::to_string),
            change: change.map(|v| v.to_string()),
        });
    }
    rows.sort_by_cached_key(|v| {
        std::cmp::Reverse(
            v.change
                .as_ref()
                .and_then(|s| s.parse::<i128>().ok())
                .map(i128::abs),
        )
    });
    let truncated = rows.len() > 500;
    rows.truncate(500);
    RadarOiWindow {
        access: cfg.theta.as_ref().unwrap().access.clone(),
        root: root.clone(),
        expiry: *expiry,
        current: snapshot(*day, &current),
        previous: snapshot(*compare, &previous),
        matched,
        call_change: changes[1].map(|v| v.to_string()),
        put_change: changes[0].map(|v| v.to_string()),
        rows,
        truncated,
    }
}
impl Interest {
    fn resolve(cfg: &Config, q: RadarInterestQuery, now: NaiveDate) -> Option<Key> {
        if !valid_root(&q.root) {
            return None;
        }
        let last = if matches!(q.root.as_str(), "VIX" | "VIXW" | "SPX" | "RUT" | "NDX") {
            prior(q.expiry, cfg)?
        } else {
            q.expiry
        };
        let default = last.min(now);
        let day = q.session_date.unwrap_or(if close(default, cfg) == 0 {
            prior(default, cfg)?
        } else {
            default
        });
        let compare = q.compare_date.or_else(|| prior(day, cfg))?;
        (day <= last
            && day <= now
            && compare < day
            && close(day, cfg) > 0
            && close(compare, cfg) > 0
            && compare >= NaiveDate::from_ymd_opt(2000, 1, 1)?)
        .then_some((q.root, q.expiry, day, compare))
    }
    async fn read(
        &self,
        cfg: Arc<Config>,
        q: RadarInterestQuery,
    ) -> Result<RadarOiWindow, ApiError> {
        let port = cfg.theta.as_ref().ok_or_else(unavailable)?.http_port;
        let key = Self::resolve(&cfg, q, Clock::at(Utc::now(), &cfg).day).ok_or_else(invalid)?;
        let mut cache = self.cache.try_lock().map_err(|_| unavailable())?;
        cache.retain(|_, (ts, _)| ts.elapsed() < Duration::from_secs(300));
        if let Some((_, v)) = cache.get(&key) {
            return Ok(v.clone());
        }
        let (root, exp, day, prev) = &key;
        let current = fetch(port, root, *exp, *day)
            .await
            .map_err(|_| unavailable())?;
        let previous = fetch(port, root, *exp, *prev)
            .await
            .map_err(|_| unavailable())?;
        let data = window(&cfg, &key, current, previous);
        if cache.len() >= 32 {
            cache.pop_first();
        }
        cache.insert(key, (Instant::now(), data.clone()));
        Ok(data)
    }
}
#[utoipa::path(get,path="/api/v1/market/radar/interest",params(RadarInterestQuery),
    responses((status=200,body=RadarOiWindow),(status=400,body=ErrorBody),(status=503,body=ErrorBody)))]
pub(crate) async fn radar_interest(
    Extension(sources): ReadSources,
    query: Result<Query<RadarInterestQuery>, QueryRejection>,
) -> Result<Json<RadarOiWindow>, ApiError> {
    let q = parse(query)?;
    let handle = sources.radar.as_ref().ok_or_else(unavailable)?;
    handle
        .interest
        .read(handle.config.clone(), q)
        .await
        .map(Json)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn only_date_matched_contracts_contribute_to_the_difference() {
        let cfg = super::super::tests::cfg();
        let day = "2026-12-16".parse().unwrap();
        let expiry = "2026-12-18".parse().unwrap();
        let previous = prior(day, &cfg).unwrap();
        let lines=b"symbol,expiration,strike,right,timestamp,open_interest\nSYNTH,2026-12-18,50.000,call,2026-12-16T06:30:00.000,9007199254740993\nSYNTH,2026-12-18,50,put,2026-12-16T06:30:00.000,0\n";
        let current = decode(lines, "SYNTH", expiry, day).unwrap();
        assert!(decode(lines, "OTHER", expiry, day).is_err());
        assert!(decode(lines, "SYNTH", expiry, previous).is_err());
        let prior = Series::from([
            ((50.into(), true), 9007199254740991),
            ((51.into(), false), 12),
        ]);
        let key = ("SYNTH".into(), expiry, day, previous);
        let result = window(&cfg, &key, current, prior);
        assert_eq!(result.current.calls.as_deref(), Some("9007199254740993"));
        assert_eq!(result.current.puts.as_deref(), Some("0"));
        assert_eq!(result.call_change.as_deref(), Some("2"));
        assert_eq!(result.put_change, None);
        assert_eq!(result.matched, 1);
        assert_eq!(result.rows.len(), 3);
        assert_eq!(result.current.business_date, Some(previous));
    }
}
