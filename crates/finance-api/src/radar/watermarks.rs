//! Per-source ingest, dual-replica archive, and Drive `dev` research snapshot watermarks,
//! gap-to-partition receipt drilldown, and point-in-time underlying + option overlay read views.

mod option_days;
mod overlay_reference;
use option_days::summarize_options_source;
use overlay_reference::{Identity, Lookup, SeriesQuery};

use super::{
    ApiError, Config, ErrorBody, ReadSources, invalid,
    model::Minutes,
    options, parse,
    session::{self, Clock},
    unavailable,
};
use crate::{AppState, error, read_store};
use anyhow::{Context, Result, ensure};
use axum::{
    Extension, Json, Router,
    extract::{Query, State, rejection::QueryRejection},
    http::StatusCode,
    routing::get,
};
use chrono::{DateTime, Duration, NaiveDate, Utc};
use finance_collector::{
    market_ingress::ProductPolicy,
    radar::{
        bars::{OPEN, SettledSparse, classify_session_gap},
        exact, valid_root,
    },
};
use finance_ib::market::{future_spec, option_market_time};
use regex::Regex;
use rusqlite::{Connection, OptionalExtension, params};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, HashSet},
    io::Read,
    path::{Path, PathBuf},
    str::FromStr,
    sync::{Arc, LazyLock},
};
use utoipa::{IntoParams, ToSchema};

const MAX_SAFE_INT: u64 = (1 << 53) - 1;
const MIN_EPOCH_SECS: i64 = 946_684_800; // 2000-01-01T00:00:00Z
const MAX_CAUSE_BUCKETS: usize = 32;
const MAX_GAP_SYMBOLS: usize = 32;
const DEFAULT_DRILLDOWN_LIMIT: u16 = 50;
const MAX_DRILLDOWN_LIMIT: u16 = 200;
const DEFAULT_OVERLAY_CONTRACTS: u16 = 64;
const MAX_OVERLAY_CONTRACTS: u16 = 200;
// Bound work independently of the returned chain. A partial aggregate is not a watermark.
const MAX_OVERLAY_INPUT_ROWS: usize = 500_000;
const MAX_OVERLAY_UNIQUE_CONTRACTS: usize = 50_000;
const MAX_SNAPSHOT_JSON_BYTES: u64 = 4 * 1024 * 1024;

static EXACT_DECIMAL_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^-?(?:0|[1-9][0-9]{0,47})(?:\.[0-9]{1,32})?$").unwrap());
static HEX64_RE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^[0-9a-f]{64}$").unwrap());
static PARTITION_KEY_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[A-Za-z0-9._:-]+(?:/[A-Za-z0-9._:-]+){0,15}$").unwrap());

/// Exact fixed-point Decimal string for market prices, strikes, volumes, OI, IV, and skew.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, ToSchema)]
#[serde(try_from = "String", into = "String")]
#[schema(
    value_type = String,
    pattern = r"^-?(?:0|[1-9][0-9]{0,47})(?:\.[0-9]{1,32})?$"
)]
pub struct RadarDecimalText(String);

impl RadarDecimalText {
    pub fn from_decimal(value: Decimal) -> Self {
        Self(exact(value))
    }

    pub fn as_str(&self) -> &str {
        &self.0
    }
}

impl TryFrom<String> for RadarDecimalText {
    type Error = &'static str;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        if !EXACT_DECIMAL_RE.is_match(&value) || Decimal::from_str(&value).is_err() {
            return Err("expected canonical exact decimal string");
        }
        Ok(Self(value))
    }
}

impl From<RadarDecimalText> for String {
    fn from(value: RadarDecimalText) -> Self {
        value.0
    }
}

/// Cloneable radar read context shared across `radar_router` and `router_with_market_reads`.
#[derive(Clone)]
pub(crate) struct RadarReaderContext {
    pub(crate) root: PathBuf,
    pub(crate) limit: Arc<tokio::sync::Semaphore>,
    pub(crate) config: Arc<Config>,
}

#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, ToSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum WatermarkSource {
    #[serde(alias = "ibkr")]
    Ib,
    #[serde(alias = "theta")]
    Options,
    #[serde(alias = "flow")]
    Tape,
    #[serde(alias = "macro")]
    Events,
}

impl WatermarkSource {
    const ALL: [Self; 4] = [Self::Ib, Self::Options, Self::Tape, Self::Events];
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct PendingBackfillWindow {
    pub start_day: NaiveDate,
    pub end_day: NaiveDate,
    pub pending_sessions: u64,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct SettledSparseDrilldown {
    pub confirmations: u16,
    pub expected_minutes: u16,
    pub observed_minutes: u16,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct DayPartitionReceipt {
    pub partition_key: Option<String>,
    pub receipt_sha256: Option<String>,
    pub archive_replicas_verified: bool,
    pub research_snapshot_published: bool,
    pub attempt_count: u32,
    pub due_ms: Option<i64>,
    pub failure_cause: Option<String>,
    pub settled_sparse: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settled_sparse_detail: Option<SettledSparseDrilldown>,
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
pub struct PartitionReceiptDrilldown {
    pub source: WatermarkSource,
    pub session_date: NaiveDate,
    pub symbol: String,
    pub gap_class: String,
    pub state: String,
    pub partition_key: Option<String>,
    pub receipt_sha256: Option<String>,
    pub archive_replicas_verified: bool,
    pub research_snapshot_published: bool,
    pub attempt_count: u32,
    pub due_ms: Option<i64>,
    pub failure_cause: Option<String>,
    pub settled_sparse: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub settled_sparse_detail: Option<SettledSparseDrilldown>,
}

#[derive(Clone, Debug, Serialize, Deserialize, ToSchema)]
pub struct RadarSourceWatermark {
    pub source: WatermarkSource,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub access: Option<ProductPolicy>,
    pub first_day: Option<NaiveDate>,
    pub last_day: Option<NaiveDate>,
    pub completed: u64,
    pub pending: u64,
    pub gaps: u64,
    pub blocked: u64,
    pub archived: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub latest_data_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verified_archive_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub research_snapshot_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pending_backfill_window: Option<PendingBackfillWindow>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_retry_due_ms: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub next_retry_at: Option<DateTime<Utc>>,
    pub backlog_by_cause: BTreeMap<String, u64>,
    pub sample_gap_symbols: Vec<String>,
}

#[derive(Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub struct RadarWatermarksQuery {
    pub source: Option<WatermarkSource>,
    pub symbol: Option<String>,
    pub start: Option<NaiveDate>,
    pub end: Option<NaiveDate>,
    #[param(minimum = 1, maximum = 200)]
    pub limit: Option<u16>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct RadarWatermarksResponse {
    pub as_of: DateTime<Utc>,
    pub sources: Vec<RadarSourceWatermark>,
    pub partitions: Vec<PartitionReceiptDrilldown>,
}

#[derive(Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub struct OptionOverlayQuery {
    pub symbol: String,
    pub session_date: NaiveDate,
    /// Start minute of the underlying bar in ET (e.g. 570 for 09:30). Defaults to last closed minute.
    pub minute: Option<u16>,
    /// Optional explicit point-in-time cutoff in UTC nanoseconds within the requested bar window.
    pub bar_close_ns: Option<i64>,
    pub expiry: Option<NaiveDate>,
    #[param(minimum = 1, maximum = 200)]
    pub max_contracts: Option<u16>,
}

#[derive(Clone, Debug, Serialize, ToSchema)]
pub struct UnderlyingOverlayBar {
    pub minute: u16,
    pub open: RadarDecimalText,
    pub high: RadarDecimalText,
    pub low: RadarDecimalText,
    pub close: RadarDecimalText,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub volume: Option<RadarDecimalText>,
    pub gap_class: String,
}

#[derive(Clone, Debug, Serialize, ToSchema)]
pub struct OptionOverlayActivitySummary {
    pub visible_contracts: u32,
    pub call_volume: RadarDecimalText,
    pub put_volume: RadarDecimalText,
    pub total_volume: RadarDecimalText,
    pub put_call_volume_ratio: Option<RadarDecimalText>,
    pub visible_call_oi: RadarDecimalText,
    pub visible_put_oi: RadarDecimalText,
    pub total_visible_oi: RadarDecimalText,
    pub put_call_oi_ratio: Option<RadarDecimalText>,
    pub call_premium: Option<RadarDecimalText>,
    pub put_premium: Option<RadarDecimalText>,
    pub known_premium: Option<RadarDecimalText>,
    pub priced_contracts: Option<RadarDecimalText>,
    pub unpriced_contracts: Option<RadarDecimalText>,
    pub amount_reason: Option<String>,
    pub net_signed_volume: RadarDecimalText,
    pub excluded_future_quotes: u64,
    pub excluded_future_oi: u64,
}

#[derive(Clone, Debug, Serialize, ToSchema)]
pub struct OptionOverlaySkewSummary {
    pub reference_spot: Option<RadarDecimalText>,
    pub atm_iv: Option<RadarDecimalText>,
    pub put_25d_proxy_iv: Option<RadarDecimalText>,
    pub call_25d_proxy_iv: Option<RadarDecimalText>,
    pub put_call_iv_skew: Option<RadarDecimalText>,
}

#[derive(Clone, Debug, Serialize, ToSchema)]
pub struct OptionOverlayContractRow {
    pub spec_version: Option<String>,
    pub unpriced_contracts: Option<RadarDecimalText>,
    pub known_premium: Option<RadarDecimalText>,
    pub amount_reason: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub listing_root: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub contract_id: Option<String>,
    pub expiry: NaiveDate,
    pub strike: RadarDecimalText,
    pub right: String,
    pub bid: Option<RadarDecimalText>,
    pub ask: Option<RadarDecimalText>,
    pub mid: Option<RadarDecimalText>,
    pub last_trade_price: Option<RadarDecimalText>,
    pub quote_ts_ns: Option<i64>,
    pub cumulative_volume: RadarDecimalText,
    pub trade_count: u64,
    pub visible_oi: Option<RadarDecimalText>,
    pub oi_available_ts_ns: Option<i64>,
    pub iv: Option<RadarDecimalText>,
    pub gamma: Option<RadarDecimalText>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct OptionTermPoint {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub listing_root: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub contract_id: Option<String>,
    pub expiry: NaiveDate,
    pub atm_strike: RadarDecimalText,
    pub atm_iv: RadarDecimalText,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct OptionSmilePoint {
    #[serde(skip_serializing_if = "Option::is_none")]
    pub listing_root: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub contract_id: Option<String>,
    pub expiry: NaiveDate,
    pub strike: RadarDecimalText,
    pub right: String,
    pub iv: RadarDecimalText,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct OptionOverlayResponse {
    pub underlying_id: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub listing_root: Option<String>,
    pub asset_class: Option<String>,
    pub reference_source: Option<String>,
    pub reference_available_ns: Option<i64>,
    pub missing_reason: Option<String>,
    pub underlying_access: ProductPolicy,
    pub options_access: ProductPolicy,
    pub symbol: String,
    pub session_date: NaiveDate,
    pub bar_minute: u16,
    pub bar_open_ns: i64,
    pub bar_close_ns: i64,
    pub underlying_bar: Option<UnderlyingOverlayBar>,
    pub activity_summary: OptionOverlayActivitySummary,
    pub skew_summary: OptionOverlaySkewSummary,
    pub chain: Vec<OptionOverlayContractRow>,
    /// Nearest positive observed IV per expiry. No interpolation across dates.
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub term_structure: Vec<OptionTermPoint>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub smile_points: Vec<OptionSmilePoint>,
}

pub(crate) fn valid_cause_slug(key: &str) -> bool {
    (1..=48).contains(&key.len())
        && key.as_bytes()[0].is_ascii_lowercase()
        && !key.ends_with(['_', '-'])
        && !key.contains("__")
        && !key.contains("--")
        && key
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || matches!(b, b'_' | b'-'))
        && !matches!(
            key,
            "password" | "api_key" | "api_token" | "access_token" | "client_secret"
        )
}

pub(crate) fn normalize_cause_slug(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.contains('/')
        || trimmed.contains('\\')
        || trimmed.contains(':')
        || trimmed.contains("..")
    {
        return "other".to_owned();
    }
    let lowered = trimmed.to_ascii_lowercase();
    for forbidden in [
        "password",
        "api_key",
        "api_token",
        "access_token",
        "client_secret",
        "catalog_key",
        "bearer",
        "secret",
    ] {
        if lowered.contains(forbidden) {
            return "other".to_owned();
        }
    }
    let mapped = match lowered.as_str() {
        "throttled" => "pacing",
        "denied" => "not_entitled",
        other => other,
    };
    let mut cleaned = String::with_capacity(mapped.len());
    for ch in mapped.chars() {
        if ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '_' || ch == '-' {
            cleaned.push(ch);
        } else {
            cleaned.push('_');
        }
    }
    while cleaned.contains("__") {
        cleaned = cleaned.replace("__", "_");
    }
    while cleaned.contains("--") {
        cleaned = cleaned.replace("--", "-");
    }
    let cleaned = cleaned.trim_matches(['_', '-']);
    let truncated = if cleaned.len() > 48 {
        cleaned[..48].trim_matches(['_', '-'])
    } else {
        cleaned
    };
    if valid_cause_slug(truncated) {
        truncated.to_owned()
    } else {
        "other".to_owned()
    }
}

fn valid_gap_symbol(symbol: &str, source: WatermarkSource) -> bool {
    valid_root(symbol)
        && !symbol.ends_with(['.', '-'])
        && (!finance_ib::market::dated_candidate(symbol)
            || (source == WatermarkSource::Ib && future_spec(symbol).is_some()))
}

fn sanitize_gap_symbols(
    candidates: impl IntoIterator<Item = String>,
    source: WatermarkSource,
) -> Vec<String> {
    let mut seen = HashSet::new();
    let mut out = Vec::new();
    for raw in candidates {
        if raw.contains('/') || raw.contains('\\') || raw.contains("..") {
            continue;
        }
        let token = raw.split(':').next().unwrap_or("").trim();
        if valid_gap_symbol(token, source) && seen.insert(token.to_owned()) {
            out.push(token.to_owned());
            if out.len() >= MAX_GAP_SYMBOLS {
                break;
            }
        }
    }
    out
}

fn clamp_safe_u64(v: i64) -> u64 {
    if v <= 0 {
        0
    } else {
        (v as u64).min(MAX_SAFE_INT)
    }
}

fn sanitize_partition_key(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.len() > 256
        || trimmed.starts_with('/')
        || trimmed.ends_with('/')
        || trimmed.contains('\\')
        || trimmed.contains("..")
        || !PARTITION_KEY_RE.is_match(trimmed)
    {
        return None;
    }
    Some(trimmed.to_owned())
}

fn parse_archive_marker(marker: Option<&str>) -> (Option<String>, Option<String>, bool) {
    let Some(raw) = marker else {
        return (None, None, false);
    };
    if let Some((left, right)) = raw.rsplit_once(':')
        && HEX64_RE.is_match(right)
    {
        let key = sanitize_partition_key(left);
        return (key, Some(right.to_owned()), true);
    }
    if HEX64_RE.is_match(raw) {
        return (None, Some(raw.to_owned()), true);
    }
    (None, None, false)
}

fn observed_dt_from_ns(ns: Option<i64>, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
    let val = ns?;
    if val <= 0 {
        return None;
    }
    let dt = DateTime::<Utc>::from_timestamp_nanos(val);
    let min_dt = DateTime::<Utc>::from_timestamp(MIN_EPOCH_SECS, 0)?;
    (dt >= min_dt && dt <= now + Duration::seconds(5)).then_some(dt)
}

fn retry_dt_from_ms(ms: Option<i64>, now: DateTime<Utc>) -> Option<DateTime<Utc>> {
    let val = ms?;
    let dt = DateTime::<Utc>::from_timestamp_millis(val)?;
    let min_dt = DateTime::<Utc>::from_timestamp(MIN_EPOCH_SECS, 0)?;
    (dt >= min_dt && dt <= now + Duration::days(366)).then_some(dt)
}

pub(super) fn eastern_minute_utc(
    day: NaiveDate,
    minute_from_midnight: u16,
) -> Result<DateTime<Utc>> {
    let base_utc = day.and_hms_opt(0, 0, 0).context("invalid date")?.and_utc()
        + Duration::minutes(i64::from(minute_from_midnight));
    let shifted = option_market_time(base_utc)?;
    Ok(base_utc + (base_utc.naive_utc() - shifted))
}

#[derive(Default, Clone)]
pub(super) struct ResearchSnapshotState {
    published_at_ns: BTreeMap<WatermarkSource, i64>,
    sessions: BTreeSet<(WatermarkSource, String, NaiveDate)>,
}

impl ResearchSnapshotState {
    fn targets(kind: &str) -> &'static [WatermarkSource] {
        match kind {
            "dataset_bars" => &[WatermarkSource::Ib],
            "dataset_options" => &[WatermarkSource::Options, WatermarkSource::Tape],
            "dataset_macro" => &[WatermarkSource::Events],
            _ => &[],
        }
    }

    fn record(&mut self, kind: &str, visibility: &str, published_ns: i64) {
        if visibility == "dev" && published_ns > 0 {
            for &src in Self::targets(kind) {
                let latest = self.published_at_ns.entry(src).or_insert(0);
                *latest = (*latest).max(published_ns);
            }
        }
    }

    fn add_session(&mut self, kind: &str, symbol: &str, day: NaiveDate) {
        for &src in Self::targets(kind) {
            if valid_gap_symbol(symbol, src) {
                self.sessions.insert((src, symbol.to_owned(), day));
            }
        }
    }

    pub(super) fn covers_day(&self, source: WatermarkSource, symbol: &str, day: NaiveDate) -> bool {
        self.sessions.contains(&(source, symbol.to_owned(), day))
    }

    fn read_manifest(
        &mut self,
        base: &Path,
        index: &Path,
        entry: &serde_json::Value,
    ) -> Option<()> {
        use sha2::{Digest, Sha256};
        let rel = Path::new(entry.get("manifest_relpath")?.as_str()?);
        if !rel
            .components()
            .all(|c| matches!(c, std::path::Component::Normal(_)))
            || entry.get("visibility_partition")? != "dev"
        {
            return None;
        }
        let mut doc = read_json_bounded(base, &index.parent()?.join(rel))?;
        let digest = doc.as_object_mut()?.remove("manifest_digest")?;
        doc.sort_all_objects();
        if digest != *entry.get("manifest_digest")?
            || digest
                != format!(
                    "sha256:{:x}",
                    Sha256::digest(serde_json::to_vec(&doc).ok()?)
                )
            || doc.get("manifest_schema")? != "research-dataset-manifest.v1"
            || doc.pointer("/envelope/ref")? != entry.get("ref")?
            || doc.pointer("/envelope/visibility_partition")? != "dev"
        {
            return None;
        }
        let kind = entry.pointer("/ref/kind")?.as_str()?;
        let published = doc.pointer("/envelope/created_at_ns")?.as_i64()?;
        self.record(kind, "dev", published);
        let local_day = |stamp| {
            option_market_time(DateTime::from_timestamp_nanos(stamp))
                .ok()
                .map(|dt| dt.date())
        };
        for partition in doc.get("partitions")?.as_array()? {
            if partition.get("visibility_partition")? != "dev" {
                continue;
            }
            let day = local_day(partition.get("start_ts_ns")?.as_i64()?)?;
            // A range spanning several days does not prove a particular symbol traded on each.
            if Some(day) != local_day(partition.get("end_ts_ns")?.as_i64()?) {
                continue;
            }
            let id = partition.get("partition_id")?.as_str()?;
            for root in doc
                .get("partition_details")?
                .get(id)?
                .get("listing_roots")?
                .as_array()?
            {
                self.add_session(kind, root.as_str()?, day);
            }
        }
        Some(())
    }
}

fn read_json_bounded(root: &Path, relative: &Path) -> Option<serde_json::Value> {
    let file = read_store::open_file(root, relative).ok()??;
    let mut buf = Vec::new();
    file.take(MAX_SNAPSHOT_JSON_BYTES + 1)
        .read_to_end(&mut buf)
        .ok()?;
    if buf.len() as u64 > MAX_SNAPSHOT_JSON_BYTES {
        return None;
    }
    serde_json::from_slice(&buf).ok()
}

fn load_research_snapshot_state(data_root: &Path, research_root: &Path) -> ResearchSnapshotState {
    let mut out = ResearchSnapshotState::default();

    for (base, rel) in [
        (research_root, Path::new("publish_watermarks.sqlite3")),
        (research_root, Path::new("state/publish_watermarks.sqlite3")),
        (
            data_root,
            Path::new("finance-state/research-snapshots/publish_watermarks.sqlite3"),
        ),
    ] {
        if let Ok(Some(db)) = read_store::open(base, rel)
            && read_store::has_table(&db, "publish_watermarks").unwrap_or(false)
            && let Ok(mut stmt) = db.prepare(
                "SELECT kind, visibility_partition, max(updated_at_ns), max(max_first_available_ts_ns)
                 FROM publish_watermarks
                 WHERE visibility_partition = 'dev' AND object_id NOT LIKE 'feeds/%'
                 GROUP BY kind, visibility_partition",
            )
            && let Ok(mut rows) = stmt.query([])
        {
            while let Ok(Some(r)) = rows.next() {
                if let (Ok(kind), Ok(vis), Ok(upd), Ok(cov)) = (
                    r.get::<_, String>(0),
                    r.get::<_, String>(1),
                    r.get::<_, Option<i64>>(2),
                    r.get::<_, Option<i64>>(3),
                ) {
                    let pub_ns = upd.or(cov).unwrap_or(0);
                    out.record(&kind, &vis, pub_ns);
                }
            }
            if let Ok(mut stmt) = db.prepare(
                "SELECT s.kind,s.symbol,s.day FROM published_sessions s
                 JOIN publish_watermarks w USING(kind,object_id,manifest_digest)
                 WHERE w.visibility_partition='dev' AND w.object_id NOT LIKE 'feeds/%'
                       AND w.updated_at_ns>0")
                && let Ok(mut rows) = stmt.query([]) {
                while let Ok(Some(r)) = rows.next() {
                    if let (Ok(kind), Ok(symbol), Ok(day)) = (
                        r.get::<_,String>(0), r.get::<_,String>(1), r.get::<_,String>(2))
                        && let Ok(day) = day.parse() {
                        out.add_session(&kind, &symbol, day);
                    }
                }
            }
            // The local checkpoint is authoritative even when no dev rows remain.
            return out;
        }
    }

    for (base, rel) in [
        (research_root, Path::new("research-dataset-index.v1.json")),
        (
            research_root,
            Path::new("dev/research-dataset-index.v1.json"),
        ),
        (
            data_root,
            Path::new("finance-state/research-snapshots/research-dataset-index.v1.json"),
        ),
    ] {
        if let Some(doc) = read_json_bounded(base, rel) {
            let entries: Vec<&serde_json::Value> = doc
                .get("datasets")
                .or_else(|| doc.get("entries"))
                .map(|v| match v {
                    serde_json::Value::Array(arr) => arr.iter().collect(),
                    serde_json::Value::Object(map) => map.values().collect(),
                    _ => Vec::new(),
                })
                .unwrap_or_default();
            for entry in entries {
                let env = entry.get("envelope").unwrap_or(entry);
                if env
                    .pointer("/ref/id")
                    .and_then(serde_json::Value::as_str)
                    .is_some_and(|id| id.starts_with("feeds/"))
                {
                    continue;
                }
                if entry.get("manifest_relpath").is_some() {
                    out.read_manifest(base, rel, entry);
                    continue;
                }
                let kind = env
                    .pointer("/ref/kind")
                    .or_else(|| entry.get("kind"))
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("");
                let vis = env
                    .get("visibility_partition")
                    .or_else(|| entry.get("visibility_partition"))
                    .and_then(serde_json::Value::as_str)
                    .unwrap_or("");
                let pub_ns = env
                    .get("created_at_ns")
                    .or_else(|| entry.get("updated_at_ns"))
                    .or_else(|| env.get("as_of_ns"))
                    .and_then(serde_json::Value::as_i64)
                    .unwrap_or(0);
                out.record(kind, vis, pub_ns);
            }
        }
    }

    out
}

fn load_archive_cache_watermarks(data_root: &Path) -> BTreeMap<WatermarkSource, i64> {
    let mut out = BTreeMap::new();
    for rel in [
        Path::new("history-v1/cache.sqlite3"),
        Path::new("cache/history-v1/cache.sqlite3"),
    ] {
        let Ok(Some(db)) = read_store::open(data_root, rel) else {
            continue;
        };
        if !read_store::has_table(&db, "cache").unwrap_or(false) {
            continue;
        }
        let query = if read_store::has_table(&db, "history_series").unwrap_or(false) {
            "SELECT c.key, coalesce(h.source||'.'||h.product||'.'||h.channel,c.series), c.receipt
             FROM cache c LEFT JOIN history_series h ON c.series=h.identity"
        } else {
            "SELECT key,series,receipt FROM cache"
        };
        let Ok(mut stmt) = db.prepare(query) else {
            continue;
        };
        let Ok(mut rows) = stmt.query([]) else {
            continue;
        };
        while let Ok(Some(r)) = rows.next() {
            let key = r.get::<_, String>(0).unwrap_or_default();
            let series = r.get::<_, String>(1).unwrap_or_default();
            let Some(source) = [series, key].iter().find_map(|value| {
                let token = value.to_ascii_lowercase().replace('/', ".");
                if [
                    "thetadata.option.",
                    "theta.option.",
                    "thetadata.options.",
                    "option.",
                ]
                .iter()
                .any(|prefix| token.starts_with(prefix))
                {
                    Some(if token.contains(".trade_quote") {
                        WatermarkSource::Tape
                    } else {
                        WatermarkSource::Options
                    })
                } else if token.starts_with("tape.") {
                    Some(WatermarkSource::Tape)
                } else if token.starts_with("ibkr.") {
                    Some(WatermarkSource::Ib)
                } else {
                    None
                }
            }) else {
                continue;
            };
            let receipt_ns = r
                .get::<_, Vec<u8>>(2)
                .ok()
                .and_then(|bytes| {
                    let body = bytes
                        .iter()
                        .position(|&b| b == b'\n')
                        .map_or(bytes.as_slice(), |idx| &bytes[idx + 1..]);
                    serde_json::from_slice::<serde_json::Value>(body).ok()
                })
                .and_then(|v| v.get("available").and_then(serde_json::Value::as_i64));
            if let Some(ts) = receipt_ns
                && ts > *out.get(&source).unwrap_or(&0)
            {
                out.insert(source, ts);
            }
        }
    }
    out
}

fn finalize_backlog(raw: BTreeMap<String, u64>) -> BTreeMap<String, u64> {
    let mut merged: BTreeMap<String, u64> = BTreeMap::new();
    for (k, count) in raw {
        if count == 0 {
            continue;
        }
        let slug = normalize_cause_slug(&k);
        let slot = merged.entry(slug).or_insert(0);
        *slot = slot.saturating_add(count).min(MAX_SAFE_INT);
    }
    let mut ranked: Vec<(String, u64)> = merged.into_iter().collect();
    ranked.sort_by(|a, b| b.1.cmp(&a.1).then_with(|| a.0.cmp(&b.0)));
    ranked.truncate(MAX_CAUSE_BUCKETS);
    ranked.into_iter().collect()
}

pub(crate) fn load_ib_day_receipt(
    db: &Connection,
    cfg: &Config,
    symbol: &str,
    day: NaiveDate,
    research_covered: bool,
) -> Option<DayPartitionReceipt> {
    let row = db
        .query_row(
            "SELECT source, state, cause, expected, actual, tries, due_ms, archive, daily
             FROM jobs WHERE day = ?1 AND symbol = ?2",
            params![day.to_string(), symbol],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, Option<String>>(2)?,
                    r.get::<_, u16>(3)?,
                    r.get::<_, u16>(4)?,
                    r.get::<_, i64>(5)?,
                    r.get::<_, Option<i64>>(6)?,
                    r.get::<_, Option<String>>(7)?,
                    r.get::<_, Option<String>>(8)?,
                ))
            },
        )
        .optional()
        .ok()??;
    let (source, state, cause, expected, actual, tries, due_ms, archive, daily_raw) = row;
    let (parsed_key, receipt_sha256, archive_verified) = parse_archive_marker(archive.as_deref());
    let partition_key =
        parsed_key.or_else(|| sanitize_partition_key(&format!("{source}/bars.1m/{symbol}/{day}")));
    let mut settled_detail = None;
    let is_settled_sparse = state == "sparse"
        && matches!(
            cause.as_deref(),
            Some("settled_sparse" | "no_trade_confirmed")
        );
    if is_settled_sparse
        && let Some(meta) = daily_raw
            .as_deref()
            .and_then(|s| serde_json::from_str::<SettledSparse>(s).ok())
            .filter(|m| m.validate_for_symbol(symbol, expected, actual))
    {
        settled_detail = Some(SettledSparseDrilldown {
            confirmations: meta.confirmations,
            expected_minutes: meta.expected,
            observed_minutes: meta.observed,
        });
    }
    let _ = cfg;
    let failure_cause = cause
        .as_deref()
        .filter(|_| state != "complete")
        .map(normalize_cause_slug);
    Some(DayPartitionReceipt {
        partition_key,
        receipt_sha256,
        archive_replicas_verified: archive_verified,
        research_snapshot_published: research_covered,
        attempt_count: u32::try_from(tries.max(0)).unwrap_or(u32::MAX),
        due_ms,
        failure_cause,
        settled_sparse: is_settled_sparse && settled_detail.is_some(),
        settled_sparse_detail: settled_detail,
    })
}

pub(crate) fn load_option_day_receipt(
    db: &Connection,
    symbol: &str,
    day: NaiveDate,
    research_covered: bool,
) -> Option<DayPartitionReceipt> {
    option_receipt(db, symbol, day, research_covered).map(|(_, rec)| rec)
}

fn option_receipt(
    db: &Connection,
    symbol: &str,
    day: NaiveDate,
    research_covered: bool,
) -> Option<(String, DayPartitionReceipt)> {
    let day_text = day.to_string();
    let args = params![day_text, symbol];
    let cold = options::detail_cold(db, &day_text, symbol).ok()?;
    let digest = if cold {
        db.query_row(
            "SELECT digest FROM cold_study WHERE day=? AND root=?",
            args,
            |r| r.get::<_, Option<String>>(0),
        )
        .ok()?
        .filter(|s| HEX64_RE.is_match(s))
    } else {
        None
    };
    // Match coverage's priority. A zero retry clock means immediately eligible,
    // not that a pending task has already completed.
    let work = db
        .query_row(
            "SELECT state, reason, sum(attempts) OVER (),
            min(CASE WHEN state IN ('waiting','retry') AND next_ns>0 THEN next_ns END) OVER ()
         FROM work WHERE day=? AND root=? AND state NOT IN ('split','expired')
         ORDER BY CASE state WHEN 'blocked' THEN 0 WHEN 'retry' THEN 1 WHEN 'paused' THEN 2
              WHEN 'running' THEN 3 WHEN 'waiting' THEN 4 WHEN 'done' THEN 5 ELSE 6 END,
              kind,lo,hi LIMIT 1",
            args,
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, Option<String>>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, Option<i64>>(3)?,
                ))
            },
        )
        .optional()
        .ok()?;
    let (mut state, reason, attempts, next) = if let Some(work) = work {
        work
    } else if cold {
        ("archived".into(), None, 0, None)
    } else {
        return None;
    };
    let mut cause = reason.as_deref().map(normalize_cause_slug);
    if cold {
        state = "archived".into();
        cause = Some("detail_released".into());
    } else if matches!(state.as_str(), "done" | "empty") {
        cause = None;
    }
    let channel = if cold { "ingest.rows" } else { "option.1m" };
    let receipt = DayPartitionReceipt {
        partition_key: sanitize_partition_key(&format!("thetadata/{channel}/{symbol}/{day}")),
        archive_replicas_verified: digest.is_some(),
        receipt_sha256: digest,
        research_snapshot_published: research_covered,
        attempt_count: u32::try_from(attempts.max(0)).unwrap_or(u32::MAX),
        due_ms: next.map(|ns| ns / 1_000_000),
        failure_cause: cause,
        settled_sparse: state == "empty",
        settled_sparse_detail: None,
    };
    Some((state, receipt))
}

pub(super) fn summarize_single_source_for_coverage(
    data_root: &Path,
    research_root: &Path,
    cfg: &Config,
    source: WatermarkSource,
    now: Clock,
) -> Option<(RadarSourceWatermark, ResearchSnapshotState)> {
    let snap_state = load_research_snapshot_state(data_root, research_root);
    let archive_cache = load_archive_cache_watermarks(data_root);
    let mut drilldowns = Vec::new();
    let wm = match source {
        WatermarkSource::Ib => summarize_ib_source(
            data_root,
            cfg,
            now,
            archive_cache.get(&WatermarkSource::Ib).copied(),
            &snap_state,
            None,
            None,
            None,
            0,
            &mut drilldowns,
        )
        .ok()??,
        WatermarkSource::Options => summarize_options_source(
            data_root,
            cfg,
            now,
            archive_cache.get(&WatermarkSource::Options).copied(),
            &snap_state,
            None,
            None,
            None,
            0,
            &mut drilldowns,
        )
        .ok()??,
        _ => return None,
    };
    Some((wm, snap_state))
}

#[allow(clippy::too_many_arguments)]
fn summarize_ib_source(
    data_root: &Path,
    cfg: &Config,
    now: Clock,
    archive_hint_ns: Option<i64>,
    snap_state: &ResearchSnapshotState,
    filter_symbol: Option<&str>,
    start: Option<NaiveDate>,
    end: Option<NaiveDate>,
    drilldown_limit: usize,
    drilldowns: &mut Vec<PartitionReceiptDrilldown>,
) -> Result<Option<RadarSourceWatermark>> {
    let Some(ib_cfg) = cfg.ib.as_ref() else {
        return Ok(None);
    };
    let Ok(db) = options::open_ledger(data_root, "minutes-v1.sqlite") else {
        return Ok(None);
    };
    let granted: bool = db.query_row(
        "SELECT version = 1 AND ib_license = ?1 FROM handoff WHERE id = 1",
        [ib_cfg.access.license.as_str()],
        |r| r.get(0),
    )?;
    ensure!(granted, "IB history grant mismatch");

    let pause_until_ms: i64 =
        db.query_row("SELECT pause_until FROM handoff WHERE id = 1", [], |r| {
            r.get(0)
        })?;

    let (
        first_day,
        last_day,
        completed,
        pending,
        gaps,
        blocked,
        archived,
        latest_ns,
        archived_ns,
        _archived_day,
        min_due_ms,
        pend_start,
        pend_end,
    ) = db.query_row(
        "SELECT
             min(CASE WHEN actual > 0 THEN day END),
             max(CASE WHEN actual > 0 THEN day END),
             coalesce(sum(state = 'complete'), 0),
             coalesce(sum(state IN ('waiting', 'running', 'retry')), 0),
             coalesce(sum(state IN ('retry', 'sparse')), 0),
             coalesce(sum(state = 'blocked'), 0),
             coalesce(sum(archive IS NOT NULL), 0),
             max(CASE WHEN actual > 0 OR (state = 'sparse' AND cause IN ('settled_sparse', 'no_trade_confirmed'))
                      THEN updated_ns END),
             max(CASE WHEN archive IS NOT NULL THEN updated_ns END),
             max(CASE WHEN archive IS NOT NULL THEN day END),
             min(CASE WHEN state IN ('waiting', 'running', 'retry') AND due_ms IS NOT NULL THEN due_ms END),
             min(CASE WHEN state IN ('waiting', 'running', 'retry') THEN day END),
             max(CASE WHEN state IN ('waiting', 'running', 'retry') THEN day END)
         FROM jobs WHERE source = 'ibkr'",
        [],
        |r| {
            Ok((
                r.get::<_, Option<String>>(0)?,
                r.get::<_, Option<String>>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, i64>(4)?,
                r.get::<_, i64>(5)?,
                r.get::<_, i64>(6)?,
                r.get::<_, Option<i64>>(7)?,
                r.get::<_, Option<i64>>(8)?,
                r.get::<_, Option<String>>(9)?,
                r.get::<_, Option<i64>>(10)?,
                r.get::<_, Option<String>>(11)?,
                r.get::<_, Option<String>>(12)?,
            ))
        },
    )?;

    let mut raw_backlog = BTreeMap::new();
    {
        let mut stmt = db.prepare(
            "SELECT coalesce(cause, state), count(*)
             FROM jobs WHERE source = 'ibkr' AND state != 'complete'
             GROUP BY coalesce(cause, state)",
        )?;
        let mut rows = stmt.query([])?;
        while let Some(r) = rows.next()? {
            raw_backlog.insert(r.get::<_, String>(0)?, clamp_safe_u64(r.get::<_, i64>(1)?));
        }
    }

    let mut gap_candidates = Vec::new();
    {
        let mut stmt = db.prepare(
            "SELECT symbol FROM jobs
             WHERE source = 'ibkr'
               AND (state IN ('blocked', 'retry')
                    OR (state = 'sparse' AND coalesce(cause, '') NOT IN ('settled_sparse', 'no_trade_confirmed')))
             ORDER BY CASE state WHEN 'blocked' THEN 0 WHEN 'retry' THEN 1 ELSE 2 END,
                      day DESC, symbol ASC
             LIMIT 128",
        )?;
        let mut rows = stmt.query([])?;
        while let Some(r) = rows.next()? {
            gap_candidates.push(r.get::<_, String>(0)?);
        }
    }

    if drilldown_limit > 0 && drilldowns.len() < drilldown_limit {
        let remaining = drilldown_limit - drilldowns.len();
        let start_s = start.map(|d| d.to_string());
        let end_s = end.map(|d| d.to_string());
        let mut stmt = db.prepare(
            "SELECT day, symbol, state, cause, expected, actual, tries, due_ms, archive, daily
             FROM jobs
             WHERE source = 'ibkr'
               AND (?1 IS NULL OR symbol = ?1)
               AND (?2 IS NULL OR day >= ?2)
               AND (?3 IS NULL OR day <= ?3)
               AND (?1 IS NOT NULL OR ?2 IS NOT NULL OR state != 'complete')
             ORDER BY CASE WHEN state = 'blocked' THEN 0 WHEN state = 'retry' THEN 1 WHEN state = 'sparse' THEN 2 ELSE 3 END,
                      day DESC, symbol ASC
             LIMIT ?4",
        )?;
        let mut rows = stmt.query(params![
            filter_symbol,
            start_s,
            end_s,
            i64::try_from(remaining).unwrap_or(50)
        ])?;
        while let Some(r) = rows.next()? {
            let day_str: String = r.get(0)?;
            let symbol: String = r.get(1)?;
            if !valid_gap_symbol(&symbol, WatermarkSource::Ib) {
                continue;
            }
            let Ok(session_date) = day_str.parse::<NaiveDate>() else {
                continue;
            };
            let state: String = r.get(2)?;
            let cause: Option<String> = r.get(3)?;
            let expected: u16 = r.get(4)?;
            let actual: u16 = r.get(5)?;
            let tries: i64 = r.get(6)?;
            let due_ms: Option<i64> = r.get(7)?;
            let archive: Option<String> = r.get(8)?;
            let daily_raw: Option<String> = r.get(9)?;

            let (parsed_key, receipt_sha256, archive_verified) =
                parse_archive_marker(archive.as_deref());
            let partition_key = parsed_key.or_else(|| {
                sanitize_partition_key(&format!("ibkr/bars.1m/{symbol}/{session_date}"))
            });
            let is_settled_sparse = state == "sparse"
                && matches!(
                    cause.as_deref(),
                    Some("settled_sparse" | "no_trade_confirmed")
                );
            let settled_detail = if is_settled_sparse {
                daily_raw
                    .as_deref()
                    .and_then(|s| serde_json::from_str::<SettledSparse>(s).ok())
                    .filter(|m| m.validate_for_symbol(&symbol, expected, actual))
                    .map(|m| SettledSparseDrilldown {
                        confirmations: m.confirmations,
                        expected_minutes: m.expected,
                        observed_minutes: m.observed,
                    })
            } else {
                None
            };
            let gap_class = format!(
                "{:?}",
                classify_session_gap(&state, cause.as_deref(), false)
            );
            let gap_class_snake = camel_to_snake(&gap_class);
            let research_pub = snap_state.covers_day(WatermarkSource::Ib, &symbol, session_date);
            drilldowns.push(PartitionReceiptDrilldown {
                source: WatermarkSource::Ib,
                session_date,
                symbol,
                gap_class: gap_class_snake,
                state: state.clone(),
                partition_key,
                receipt_sha256,
                archive_replicas_verified: archive_verified,
                research_snapshot_published: research_pub,
                attempt_count: u32::try_from(tries.max(0)).unwrap_or(u32::MAX),
                due_ms,
                failure_cause: cause
                    .as_deref()
                    .filter(|_| state != "complete")
                    .map(normalize_cause_slug),
                settled_sparse: is_settled_sparse && settled_detail.is_some(),
                settled_sparse_detail: settled_detail,
            });
        }
    }

    let first_parsed = first_day
        .as_deref()
        .and_then(|s| s.parse::<NaiveDate>().ok());
    let last_parsed = last_day
        .as_deref()
        .and_then(|s| s.parse::<NaiveDate>().ok());
    let (norm_first, norm_last) = match (first_parsed, last_parsed) {
        (Some(f), Some(l)) if f <= l => (Some(f), Some(l)),
        _ => (None, None),
    };
    let latest_resolved_ns = latest_ns;
    let ledger_arch_ns = archived_ns;
    let verified_arch_ns = [archive_hint_ns, ledger_arch_ns]
        .into_iter()
        .flatten()
        .max();
    let effective_due_ms = min_due_ms.map(|m| m.max(pause_until_ms));
    let pending_u64 = clamp_safe_u64(pending);
    let pending_backfill_window = match (
        pend_start
            .as_deref()
            .and_then(|s| s.parse::<NaiveDate>().ok()),
        pend_end
            .as_deref()
            .and_then(|s| s.parse::<NaiveDate>().ok()),
    ) {
        (Some(s), Some(e)) if s <= e && pending_u64 > 0 => Some(PendingBackfillWindow {
            start_day: s,
            end_day: e,
            pending_sessions: pending_u64,
        }),
        _ => None,
    };

    Ok(Some(RadarSourceWatermark {
        source: WatermarkSource::Ib,
        access: Some(ib_cfg.access.clone()),
        first_day: norm_first,
        last_day: norm_last,
        completed: clamp_safe_u64(completed),
        pending: pending_u64,
        gaps: clamp_safe_u64(gaps),
        blocked: clamp_safe_u64(blocked),
        archived: clamp_safe_u64(archived),
        latest_data_at: observed_dt_from_ns(latest_resolved_ns, now.utc),
        verified_archive_at: observed_dt_from_ns(verified_arch_ns, now.utc),
        research_snapshot_at: observed_dt_from_ns(
            snap_state
                .published_at_ns
                .get(&WatermarkSource::Ib)
                .copied(),
            now.utc,
        ),
        pending_backfill_window,
        next_retry_due_ms: effective_due_ms,
        next_retry_at: retry_dt_from_ms(effective_due_ms, now.utc),
        backlog_by_cause: finalize_backlog(raw_backlog),
        sample_gap_symbols: sanitize_gap_symbols(gap_candidates, WatermarkSource::Ib),
    }))
}

#[allow(clippy::too_many_arguments)]
fn summarize_intraday_source(
    data_root: &Path,
    cfg: &Config,
    now: Clock,
    archive_hint_ns: Option<i64>,
    snap_state: &ResearchSnapshotState,
    filter_symbol: Option<&str>,
    start: Option<NaiveDate>,
    end: Option<NaiveDate>,
    drilldown_limit: usize,
    drilldowns: &mut Vec<PartitionReceiptDrilldown>,
) -> Result<Option<RadarSourceWatermark>> {
    let Some(theta_cfg) = cfg.theta.as_ref() else {
        return Ok(None);
    };
    let Ok(db) = options::open(data_root, theta_cfg.access.license.as_str()) else {
        return Ok(None);
    };

    let (
        first_day,
        last_day,
        completed,
        pending,
        gaps,
        blocked,
        latest_ns,
        min_next_ns,
        pend_start,
        pend_end,
    ) = db.query_row(
        "SELECT
             min(CASE WHEN state = 'done' THEN day END),
             max(CASE WHEN state = 'done' THEN day END),
             coalesce(sum(state = 'done'), 0),
             coalesce(sum(state IN ('waiting', 'running', 'retry')), 0),
             coalesce(sum(state IN ('retry', 'empty')), 0),
             coalesce(sum(state = 'blocked'), 0),
             max(CASE WHEN state IN ('done', 'empty') THEN completed_ns END),
             min(CASE WHEN state IN ('waiting', 'retry') AND next_ns > 0 THEN next_ns END),
             min(CASE WHEN state IN ('waiting', 'running', 'retry') THEN day END),
             max(CASE WHEN state IN ('waiting', 'running', 'retry') THEN day END)
         FROM work",
        [],
        |r| {
            Ok((
                r.get::<_, Option<String>>(0)?,
                r.get::<_, Option<String>>(1)?,
                r.get::<_, i64>(2)?,
                r.get::<_, i64>(3)?,
                r.get::<_, i64>(4)?,
                r.get::<_, i64>(5)?,
                r.get::<_, Option<i64>>(6)?,
                r.get::<_, Option<i64>>(7)?,
                r.get::<_, Option<String>>(8)?,
                r.get::<_, Option<String>>(9)?,
            ))
        },
    )?;

    let mut archived_count: i64 = 0;
    if read_store::has_table(&db, "cold_study").unwrap_or(false) {
        archived_count =
            archived_count.max(db.query_row("SELECT count(*) FROM cold_study WHERE length(digest)=64 AND digest NOT GLOB '*[^a-f0-9]*'", [], |r| {
                r.get::<_, i64>(0)
            })?);
    }
    let bar_latest_ns = if read_store::has_table(&db, "option_bars").unwrap_or(false) {
        db.query_row("SELECT max(available_ns) FROM option_bars", [], |r| {
            r.get::<_, Option<i64>>(0)
        })?
    } else {
        None
    };

    let mut raw_backlog = BTreeMap::new();
    {
        let mut stmt = db.prepare(
            "SELECT coalesce(reason, state), count(*)
             FROM work
             WHERE state IN ('waiting', 'running', 'retry', 'blocked', 'paused')
             GROUP BY coalesce(reason, state)",
        )?;
        let mut rows = stmt.query([])?;
        while let Some(r) = rows.next()? {
            raw_backlog.insert(r.get::<_, String>(0)?, clamp_safe_u64(r.get::<_, i64>(1)?));
        }
    }

    let mut gap_candidates = Vec::new();
    {
        let mut stmt = db.prepare(
            "SELECT root FROM work
             WHERE state IN ('blocked', 'retry', 'paused') AND root != '*'
             ORDER BY CASE state WHEN 'blocked' THEN 0 WHEN 'retry' THEN 1 ELSE 2 END,
                      day DESC, root ASC
             LIMIT 128",
        )?;
        let mut rows = stmt.query([])?;
        while let Some(r) = rows.next()? {
            gap_candidates.push(r.get::<_, String>(0)?);
        }
    }

    if drilldown_limit > 0 && drilldowns.len() < drilldown_limit {
        let remaining = drilldown_limit - drilldowns.len();
        let start_s = start.map(|d| d.to_string());
        let end_s = end.map(|d| d.to_string());
        let mut stmt = db.prepare(
            "SELECT DISTINCT day, root
             FROM work
             WHERE root != '*'
               AND state NOT IN ('split', 'expired')
               AND (?1 IS NULL OR root = ?1)
               AND (?2 IS NULL OR day >= ?2)
               AND (?3 IS NULL OR day <= ?3)
               AND (?1 IS NOT NULL OR ?2 IS NOT NULL OR state != 'done')
             ORDER BY day DESC, root ASC
             LIMIT ?4",
        )?;
        let mut rows = stmt.query(params![
            filter_symbol,
            start_s,
            end_s,
            i64::try_from(remaining).unwrap_or(50)
        ])?;
        while let Some(r) = rows.next()? {
            let day_s: String = r.get(0)?;
            let root_sym: String = r.get(1)?;
            if !valid_gap_symbol(&root_sym, WatermarkSource::Options) {
                continue;
            }
            let Ok(session_date) = day_s.parse::<NaiveDate>() else {
                continue;
            };
            let research_cov =
                snap_state.covers_day(WatermarkSource::Options, &root_sym, session_date);
            if let Some((state, rec)) = option_receipt(&db, &root_sym, session_date, research_cov) {
                let class_state = match state.as_str() {
                    "done" => "complete",
                    "empty" => "checked",
                    other => other,
                };
                let gap_class = camel_to_snake(&format!(
                    "{:?}",
                    classify_session_gap(class_state, rec.failure_cause.as_deref(), true)
                ));
                drilldowns.push(PartitionReceiptDrilldown {
                    source: WatermarkSource::Options,
                    session_date,
                    symbol: root_sym,
                    gap_class,
                    state: state.to_owned(),
                    partition_key: rec.partition_key,
                    receipt_sha256: rec.receipt_sha256,
                    archive_replicas_verified: rec.archive_replicas_verified,
                    research_snapshot_published: rec.research_snapshot_published,
                    attempt_count: rec.attempt_count,
                    due_ms: rec.due_ms,
                    failure_cause: rec.failure_cause,
                    settled_sparse: rec.settled_sparse,
                    settled_sparse_detail: rec.settled_sparse_detail,
                });
            }
        }
    }

    let first_parsed = first_day
        .as_deref()
        .and_then(|s| s.parse::<NaiveDate>().ok());
    let last_parsed = last_day
        .as_deref()
        .and_then(|s| s.parse::<NaiveDate>().ok());
    let (norm_first, norm_last) = match (first_parsed, last_parsed) {
        (Some(f), Some(l)) if f <= l => (Some(f), Some(l)),
        _ => (None, None),
    };
    let latest_resolved_ns = [latest_ns, bar_latest_ns].into_iter().flatten().max();
    let verified_arch_ns = archive_hint_ns;
    let next_retry_due_ms = min_next_ns.map(|ns| ns / 1_000_000);
    let pending_u64 = clamp_safe_u64(pending);
    let pending_backfill_window = match (
        pend_start
            .as_deref()
            .and_then(|s| s.parse::<NaiveDate>().ok()),
        pend_end
            .as_deref()
            .and_then(|s| s.parse::<NaiveDate>().ok()),
    ) {
        (Some(s), Some(e)) if s <= e && pending_u64 > 0 => Some(PendingBackfillWindow {
            start_day: s,
            end_day: e,
            pending_sessions: pending_u64,
        }),
        _ => None,
    };

    Ok(Some(RadarSourceWatermark {
        source: WatermarkSource::Options,
        access: Some(theta_cfg.access.clone()),
        first_day: norm_first,
        last_day: norm_last,
        completed: clamp_safe_u64(completed),
        pending: pending_u64,
        gaps: clamp_safe_u64(gaps),
        blocked: clamp_safe_u64(blocked),
        archived: clamp_safe_u64(archived_count),
        latest_data_at: observed_dt_from_ns(latest_resolved_ns, now.utc),
        verified_archive_at: observed_dt_from_ns(verified_arch_ns, now.utc),
        research_snapshot_at: observed_dt_from_ns(
            snap_state
                .published_at_ns
                .get(&WatermarkSource::Options)
                .copied(),
            now.utc,
        ),
        pending_backfill_window,
        next_retry_due_ms,
        next_retry_at: retry_dt_from_ms(next_retry_due_ms, now.utc),
        backlog_by_cause: finalize_backlog(raw_backlog),
        sample_gap_symbols: sanitize_gap_symbols(gap_candidates, WatermarkSource::Options),
    }))
}

#[allow(clippy::too_many_arguments)]
fn summarize_tape_source(
    data_root: &Path,
    cfg: &Config,
    now: Clock,
    archive_hint_ns: Option<i64>,
    snap_state: &ResearchSnapshotState,
    filter_symbol: Option<&str>,
    start: Option<NaiveDate>,
    end: Option<NaiveDate>,
    drilldown_limit: usize,
    drilldowns: &mut Vec<PartitionReceiptDrilldown>,
) -> Result<Option<RadarSourceWatermark>> {
    let Some(theta_cfg) = cfg.theta.as_ref() else {
        return Ok(None);
    };
    let Ok(db) = options::open_ledger(data_root, "tape-v1.sqlite") else {
        return Ok(None);
    };
    let allowed: bool = db.query_row(
        "SELECT version = 1 AND license = ?1 FROM tape_owner WHERE id = 1",
        [theta_cfg.access.license.as_str()],
        |r| r.get(0),
    )?;
    ensure!(allowed, "option tape license mismatch");

    let (first_day, last_day, completed, pending, gaps, archived, pend_start, pend_end) = db
        .query_row(
            "SELECT
                 min(day),
                 max(day),
                 count(*),
                 coalesce(sum(archive IS NULL), 0),
                 (SELECT count(*) FROM tape_days WHERE interruptions > 0 OR conflicts > 0 OR invalid > 0),
                 coalesce(sum(archive IS NOT NULL), 0),
                 min(CASE WHEN archive IS NULL THEN day END),
                 max(CASE WHEN archive IS NULL THEN day END)
             FROM tape_series",
            [],
            |r| {
                Ok((
                    r.get::<_, Option<String>>(0)?,
                    r.get::<_, Option<String>>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, i64>(3)?,
                    r.get::<_, i64>(4)?,
                    r.get::<_, i64>(5)?,
                    r.get::<_, Option<String>>(6)?,
                    r.get::<_, Option<String>>(7)?,
                ))
            },
        )?;

    let (latest_ns, interrupted_days, conflict_days, invalid_days): (Option<i64>, i64, i64, i64) =
        db.query_row(
            "SELECT
             max(last_ns),
             coalesce(sum(interruptions > 0), 0),
             coalesce(sum(conflicts > 0), 0),
             coalesce(sum(invalid > 0), 0)
         FROM tape_days",
            [],
            |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?)),
        )?;

    let (arch_ns, _arch_day): (Option<i64>, Option<String>) = db.query_row(
        "SELECT max(d.last_ns), max(s.day)
         FROM tape_series s JOIN tape_days d USING(day)
         WHERE s.archive IS NOT NULL",
        [],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;

    let mut raw_backlog = BTreeMap::new();
    if pending > 0 {
        raw_backlog.insert("unarchived".into(), clamp_safe_u64(pending));
    }
    if interrupted_days > 0 {
        raw_backlog.insert("interrupted".into(), clamp_safe_u64(interrupted_days));
    }
    if conflict_days > 0 {
        raw_backlog.insert("print_conflict".into(), clamp_safe_u64(conflict_days));
    }
    if invalid_days > 0 {
        raw_backlog.insert("stream_invalid".into(), clamp_safe_u64(invalid_days));
    }

    let mut gap_candidates = Vec::new();
    {
        let mut stmt = db.prepare(
            "SELECT DISTINCT s.symbol
             FROM tape_series s JOIN tape_days d USING(day)
             WHERE s.archive IS NULL OR d.interruptions > 0 OR EXISTS(SELECT 1 FROM print_conflicts c WHERE c.day=s.day AND c.symbol=s.symbol)
             ORDER BY s.day DESC, s.symbol ASC
             LIMIT 128",
        )?;
        let mut rows = stmt.query([])?;
        while let Some(r) = rows.next()? {
            gap_candidates.push(r.get::<_, String>(0)?);
        }
    }

    if drilldown_limit > 0 && drilldowns.len() < drilldown_limit {
        let remaining = drilldown_limit - drilldowns.len();
        let start_s = start.map(|d| d.to_string());
        let end_s = end.map(|d| d.to_string());
        let mut stmt = db.prepare(
            "SELECT s.day, s.symbol, s.archive, d.connections, d.interruptions, EXISTS(SELECT 1 FROM print_conflicts c WHERE c.day=s.day AND c.symbol=s.symbol), d.sealed
             FROM tape_series s JOIN tape_days d USING(day)
             WHERE (?1 IS NULL OR s.symbol = ?1)
               AND (?2 IS NULL OR s.day >= ?2)
               AND (?3 IS NULL OR s.day <= ?3)
               AND (?1 IS NOT NULL OR ?2 IS NOT NULL OR s.archive IS NULL OR d.interruptions > 0 OR EXISTS(SELECT 1 FROM print_conflicts c WHERE c.day=s.day AND c.symbol=s.symbol))
             ORDER BY s.day DESC, s.symbol ASC
             LIMIT ?4",
        )?;
        let mut rows = stmt.query(params![
            filter_symbol,
            start_s,
            end_s,
            i64::try_from(remaining).unwrap_or(50)
        ])?;
        while let Some(r) = rows.next()? {
            let day_s: String = r.get(0)?;
            let raw_sym: String = r.get(1)?;
            let sym = raw_sym.split(':').next().unwrap_or("").to_owned();
            if !valid_gap_symbol(&sym, WatermarkSource::Tape) {
                continue;
            }
            let Ok(session_date) = day_s.parse::<NaiveDate>() else {
                continue;
            };
            let archive: Option<String> = r.get(2)?;
            let connections: i64 = r.get(3)?;
            let interruptions: i64 = r.get(4)?;
            let conflicts: i64 = r.get(5)?;
            let sealed: i64 = r.get(6)?;

            let (parsed_key, receipt_sha256, archive_verified) =
                parse_archive_marker(archive.as_deref());
            let partition_key = parsed_key.or_else(|| {
                sanitize_partition_key(&format!(
                    "thetadata/option.trade_quote/{sym}/{session_date}"
                ))
            });
            let (state, cause, gap_class) = if conflicts > 0 {
                ("conflict", Some("print_conflict".to_owned()), "isolated")
            } else if interruptions > 0 {
                (
                    "interrupted",
                    Some("interrupted".to_owned()),
                    "retryable_missing",
                )
            } else if archive_verified {
                ("archived", None, "regular_bar")
            } else if sealed > 0 {
                ("sealed", Some("unarchived".to_owned()), "retryable_missing")
            } else {
                (
                    "recording",
                    Some("in_flight".to_owned()),
                    "retryable_missing",
                )
            };
            let research_pub = snap_state.covers_day(WatermarkSource::Tape, &sym, session_date);
            drilldowns.push(PartitionReceiptDrilldown {
                source: WatermarkSource::Tape,
                session_date,
                symbol: sym,
                gap_class: gap_class.to_owned(),
                state: state.to_owned(),
                partition_key,
                receipt_sha256,
                archive_replicas_verified: archive_verified,
                research_snapshot_published: research_pub,
                attempt_count: u32::try_from(connections.max(0)).unwrap_or(u32::MAX),
                due_ms: None,
                failure_cause: cause,
                settled_sparse: false,
                settled_sparse_detail: None,
            });
        }
    }

    let first_parsed = first_day
        .as_deref()
        .and_then(|s| s.parse::<NaiveDate>().ok());
    let last_parsed = last_day
        .as_deref()
        .and_then(|s| s.parse::<NaiveDate>().ok());
    let (norm_first, norm_last) = match (first_parsed, last_parsed) {
        (Some(f), Some(l)) if f <= l => (Some(f), Some(l)),
        _ => (None, None),
    };
    let latest_resolved_ns = latest_ns;
    let ledger_arch_ns = arch_ns;
    let verified_arch_ns = [archive_hint_ns, ledger_arch_ns]
        .into_iter()
        .flatten()
        .max();
    let pending_u64 = clamp_safe_u64(pending);
    let pending_backfill_window = match (
        pend_start
            .as_deref()
            .and_then(|s| s.parse::<NaiveDate>().ok()),
        pend_end
            .as_deref()
            .and_then(|s| s.parse::<NaiveDate>().ok()),
    ) {
        (Some(s), Some(e)) if s <= e && pending_u64 > 0 => Some(PendingBackfillWindow {
            start_day: s,
            end_day: e,
            pending_sessions: pending_u64,
        }),
        _ => None,
    };

    Ok(Some(RadarSourceWatermark {
        source: WatermarkSource::Tape,
        access: Some(theta_cfg.access.clone()),
        first_day: norm_first,
        last_day: norm_last,
        completed: clamp_safe_u64(completed),
        pending: pending_u64,
        gaps: clamp_safe_u64(gaps),
        blocked: 0,
        archived: clamp_safe_u64(archived),
        latest_data_at: observed_dt_from_ns(latest_resolved_ns, now.utc),
        verified_archive_at: observed_dt_from_ns(verified_arch_ns, now.utc),
        research_snapshot_at: observed_dt_from_ns(
            snap_state
                .published_at_ns
                .get(&WatermarkSource::Tape)
                .copied(),
            now.utc,
        ),
        pending_backfill_window,
        next_retry_due_ms: None,
        next_retry_at: None,
        backlog_by_cause: finalize_backlog(raw_backlog),
        sample_gap_symbols: sanitize_gap_symbols(gap_candidates, WatermarkSource::Tape),
    }))
}

fn summarize_events_source(
    data_root: &Path,
    now: Clock,
    snap_state: &ResearchSnapshotState,
) -> Result<Option<RadarSourceWatermark>> {
    let db = [
        Path::new("market-radar/events-v1.sqlite"),
        Path::new("finance-state/macro/projection.sqlite"),
    ]
    .into_iter()
    .find_map(|rel| read_store::open(data_root, rel).ok().flatten());
    let Some(db) = db else {
        return Ok(None);
    };
    if !read_store::has_table(&db, "events").unwrap_or(false) {
        return Ok(None);
    }
    let (first_day, last_day, completed, latest_ns, recorded_ns): (
        Option<String>,
        Option<String>,
        i64,
        Option<i64>,
        Option<i64>,
    ) = db.query_row(
        "SELECT
             date(min(available) / 1000000000, 'unixepoch'),
             date(max(available) / 1000000000, 'unixepoch'),
             count(*),
             max(available),
             max(recorded)
         FROM events",
        [],
        |r| Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?, r.get(4)?)),
    )?;
    let quarantined = if read_store::has_table(&db, "quarantine_receipts").unwrap_or(false) {
        db.query_row("SELECT count(*) FROM quarantine_receipts", [], |r| {
            r.get::<_, i64>(0)
        })?
    } else {
        0
    };
    let mut raw_backlog = BTreeMap::new();
    if quarantined > 0 {
        raw_backlog.insert("quarantined".into(), clamp_safe_u64(quarantined));
    }
    let (norm_first, norm_last) = if completed > 0 {
        match (
            first_day
                .as_deref()
                .and_then(|s| s.parse::<NaiveDate>().ok()),
            last_day
                .as_deref()
                .and_then(|s| s.parse::<NaiveDate>().ok()),
        ) {
            (Some(f), Some(l)) if f <= l => (Some(f), Some(l)),
            _ => (None, None),
        }
    } else {
        (None, None)
    };
    Ok(Some(RadarSourceWatermark {
        source: WatermarkSource::Events,
        access: None,
        first_day: norm_first,
        last_day: norm_last,
        completed: clamp_safe_u64(completed),
        pending: 0,
        gaps: clamp_safe_u64(quarantined),
        blocked: 0,
        archived: clamp_safe_u64(completed),
        latest_data_at: observed_dt_from_ns(latest_ns, now.utc),
        verified_archive_at: observed_dt_from_ns(recorded_ns.or(latest_ns), now.utc),
        research_snapshot_at: observed_dt_from_ns(
            snap_state
                .published_at_ns
                .get(&WatermarkSource::Events)
                .copied(),
            now.utc,
        ),
        pending_backfill_window: None,
        next_retry_due_ms: None,
        next_retry_at: None,
        backlog_by_cause: finalize_backlog(raw_backlog),
        sample_gap_symbols: Vec::new(),
    }))
}

fn camel_to_snake(name: &str) -> String {
    let mut out = String::with_capacity(name.len() + 4);
    for (idx, ch) in name.chars().enumerate() {
        if ch.is_ascii_uppercase() {
            if idx > 0 {
                out.push('_');
            }
            out.push(ch.to_ascii_lowercase());
        } else {
            out.push(ch);
        }
    }
    out
}

fn extract_reader_context(
    ext_ctx: Option<Extension<Option<RadarReaderContext>>>,
    ext_sources: Option<ReadSources>,
) -> Result<RadarReaderContext, ApiError> {
    if let Some(Extension(Some(ctx))) = ext_ctx {
        return Ok(ctx);
    }
    if let Some(Extension(sources)) = ext_sources
        && let Some(handle) = sources.radar.as_ref()
    {
        return Ok(handle.reader_context());
    }
    Err(unavailable())
}

#[utoipa::path(
    get,
    path = "/api/v1/market/radar/watermarks",
    operation_id = "radar_watermarks",
    params(RadarWatermarksQuery),
    responses(
        (status = 200, body = RadarWatermarksResponse),
        (status = 400, body = ErrorBody),
        (status = 503, body = ErrorBody)
    )
)]
pub(crate) async fn radar_watermarks(
    State(app): State<AppState>,
    ext_ctx: Option<Extension<Option<RadarReaderContext>>>,
    ext_sources: Option<ReadSources>,
    query: Result<Query<RadarWatermarksQuery>, QueryRejection>,
) -> Result<Json<RadarWatermarksResponse>, ApiError> {
    let q = parse(query)?;
    let ctx = extract_reader_context(ext_ctx, ext_sources)?;
    let now = Clock::at(Utc::now(), &ctx.config);
    let last = now.trade_date_limit(
        q.source.unwrap_or(WatermarkSource::Ib) == WatermarkSource::Ib
            && q.symbol.as_deref().is_none_or(|s| future_spec(s).is_some()),
    );
    let drilldown_limit = usize::from(q.limit.unwrap_or(DEFAULT_DRILLDOWN_LIMIT));
    if !(1..=usize::from(MAX_DRILLDOWN_LIMIT)).contains(&drilldown_limit)
        || q.symbol
            .as_deref()
            .is_some_and(|s| !valid_gap_symbol(s, q.source.unwrap_or(WatermarkSource::Ib)))
        || q.start
            .is_some_and(|s| s < NaiveDate::from_ymd_opt(2007, 1, 1).unwrap() || s > last)
        || q.end.is_some_and(|e| e > last)
        || match (q.start, q.end) {
            (Some(s), Some(e)) => e < s || (e - s).num_days() >= 93,
            _ => false,
        }
    {
        return Err(invalid());
    }

    let permit = ctx
        .limit
        .clone()
        .try_acquire_owned()
        .map_err(|_| unavailable())?;
    let data_root = ctx.root.clone();
    let research_root = app.research_root.clone();
    let cfg = ctx.config.clone();

    tokio::task::spawn_blocking(move || -> Result<RadarWatermarksResponse> {
        let _permit = permit;
        let snap_state = load_research_snapshot_state(&data_root, &research_root);
        let archive_cache = load_archive_cache_watermarks(&data_root);
        let requested_sources: Vec<WatermarkSource> = match q.source {
            Some(s) => vec![s],
            None => WatermarkSource::ALL.to_vec(),
        };
        let mut sources = Vec::new();
        let mut partitions = Vec::new();
        for src in requested_sources {
            let item = match src {
                WatermarkSource::Ib => summarize_ib_source(
                    &data_root,
                    &cfg,
                    now,
                    archive_cache.get(&WatermarkSource::Ib).copied(),
                    &snap_state,
                    q.symbol.as_deref(),
                    q.start,
                    q.end,
                    drilldown_limit,
                    &mut partitions,
                )?,
                WatermarkSource::Options => summarize_options_source(
                    &data_root,
                    &cfg,
                    now,
                    archive_cache.get(&WatermarkSource::Options).copied(),
                    &snap_state,
                    q.symbol.as_deref(),
                    q.start,
                    q.end,
                    drilldown_limit,
                    &mut partitions,
                )?,
                WatermarkSource::Tape => summarize_tape_source(
                    &data_root,
                    &cfg,
                    now,
                    archive_cache.get(&WatermarkSource::Tape).copied(),
                    &snap_state,
                    q.symbol.as_deref(),
                    q.start,
                    q.end,
                    drilldown_limit,
                    &mut partitions,
                )?,
                WatermarkSource::Events => summarize_events_source(&data_root, now, &snap_state)?,
            };
            if let Some(wm) = item {
                sources.push(wm);
            }
        }
        partitions.retain(|p| {
            p.session_date
                <= now.trade_date_limit(
                    p.source == WatermarkSource::Ib && future_spec(&p.symbol).is_some(),
                )
        });
        Ok(RadarWatermarksResponse {
            as_of: now.utc,
            sources,
            partitions,
        })
    })
    .await
    .map_err(|_| unavailable())?
    .map(Json)
    .map_err(|_| unavailable())
}

#[derive(Default)]
struct ContractOverlayAcc {
    listing_root: Option<String>,
    native: Option<String>,
    unpriced: Decimal,
    version: Option<String>,
    missing_prints: bool,
    bid: Option<Decimal>,
    ask: Option<Decimal>,
    last_trade_price: Option<Decimal>,
    quote_ts_ns: Option<i64>,
    volume: Decimal,
    premium: Decimal,
    signed_volume: Decimal,
    trade_count: u64,
    visible_oi: Option<Decimal>,
    oi_day: Option<NaiveDate>,
    oi_available_ts_ns: Option<i64>,
    iv: Option<Decimal>,
    gamma: Option<Decimal>,
    greek_spot: Option<Decimal>,
    greek_event_ns: Option<i64>,
    last_bar_minute: Option<u16>,
    last_print: Option<(u32, i64, i64, i64)>,
}

type VisibleContracts = BTreeMap<(NaiveDate, i64, String), ContractOverlayAcc>;

/// Reuse the already PIT-filtered ledger. Include both rights and choose a
/// deterministic nearest strike independently for every represented expiry.
fn option_surface(
    contracts: &VisibleContracts,
    spot: Option<Decimal>,
) -> (Vec<OptionTermPoint>, Vec<OptionSmilePoint>) {
    let mut points = BTreeMap::new();
    for ((expiry, mills, right), acc) in contracts {
        if let Some(iv) = acc.iv.filter(|v| *v > Decimal::ZERO) {
            let strike = Decimal::new(*mills, 3);
            points
                .entry(*expiry)
                .or_insert_with(Vec::new)
                .push((strike, right, iv, acc));
        }
    }
    let mut terms = Vec::new();
    let mut smile = Vec::new();
    for (expiry, mut marks) in points.into_iter().take(128) {
        if let Some(spot) = spot.filter(|v| *v > Decimal::ZERO) {
            marks.sort_by_key(|(strike, right, _, _)| ((*strike - spot).abs(), *strike, *right));
            let (strike, _, iv, acc) = marks[0];
            terms.push(OptionTermPoint {
                listing_root: acc.listing_root.clone(),
                contract_id: acc.native.clone(),
                expiry,
                atm_strike: RadarDecimalText::from_decimal(strike),
                atm_iv: RadarDecimalText::from_decimal(iv),
            });
        }
        marks.truncate(64);
        marks.sort_by_key(|(strike, right, _, _)| (*strike, *right));
        smile.extend(
            marks
                .into_iter()
                .map(|(strike, right, iv, acc)| OptionSmilePoint {
                    listing_root: acc.listing_root.clone(),
                    contract_id: acc.native.clone(),
                    expiry,
                    strike: RadarDecimalText::from_decimal(strike),
                    right: right.to_owned(),
                    iv: RadarDecimalText::from_decimal(iv),
                }),
        );
    }
    (terms, smile)
}

fn ratio_8dp(numer: Decimal, denom: Decimal) -> Option<RadarDecimalText> {
    if denom.is_zero() {
        return None;
    }
    numer
        .checked_div(denom)
        .map(|d| RadarDecimalText::from_decimal(d.round_dp(8)))
}

fn count_overlay_row(remaining: &mut usize) -> Result<()> {
    *remaining = remaining
        .checked_sub(1)
        .context("overlay input limit exceeded")?;
    Ok(())
}

fn evidence_ns(
    sample: &serde_json::Value,
    event: i64,
    midnight: i64,
    quote_field: &str,
) -> Result<i64> {
    let available = sample["available_ns"]
        .as_str()
        .context("missing receipt")?
        .parse::<i64>()?;
    ensure!(available > 0, "invalid receipt");
    let quote = if sample[quote_field].is_null() {
        event
    } else {
        let ms = sample[quote_field]
            .as_i64()
            .context("invalid evidence time")?;
        ensure!((0..86_400_000).contains(&ms), "invalid evidence time");
        midnight + ms * 1_000_000
    };
    Ok(event.max(available).max(quote))
}

// Match option_history.analysis.assess, but only compare evidence already
// visible at this cutoff. One print may have four distinct delivery times.
struct OverlayPrint {
    sample: serde_json::Value,
    at: i64,
    signed: bool,
}

fn visible_print(
    row: &rusqlite::Row<'_>,
    event: i64,
    midnight: i64,
    cutoff: i64,
    excluded: &mut u64,
) -> Result<Option<OverlayPrint>> {
    if matches!(row.get::<_, i64>(4)?, 40..=44 | 117) || row.get::<_, bool>(5)? {
        return Ok(None);
    }
    let mut variants = Vec::with_capacity(4);
    for column in 6..=9 {
        let Some(raw) = row.get::<_, Option<String>>(column)? else {
            continue;
        };
        let sample: serde_json::Value = serde_json::from_str(&raw)?;
        let at = evidence_ns(&sample, event, midnight, "quote_ms")?;
        if at <= cutoff {
            variants.push((column, sample, at));
        }
    }
    let Some((column, best, at)) = variants.first() else {
        *excluded += 1;
        return Ok(None);
    };
    if variants.iter().any(|(_, v, _)| {
        v["price"] != best["price"] || v["size"] != best["size"] || v["side"] == "correction"
    }) {
        return Ok(None);
    }
    let consistent = variants.iter().all(|(_, v, _)| v["side"] == best["side"])
        && !variants.windows(2).any(|pair| {
            let [(8, strict, _), (9, inclusive, _)] = pair else {
                return false;
            };
            strict["bid"] != inclusive["bid"] || strict["ask"] != inclusive["ask"]
        });
    let signed = consistent && (*column <= 7 || variants.len() > 1);
    Ok(Some(OverlayPrint {
        sample: best.clone(),
        at: *at,
        signed,
    }))
}

fn load_underlying_overlay_bar(
    db: &Connection,
    symbol: &str,
    day: NaiveDate,
    bar_minute: u16,
    bar_close_ns: i64,
) -> Result<Option<UnderlyingOverlayBar>> {
    let end_minute = bar_minute + 1;
    if eastern_minute_utc(day, end_minute)?
        .timestamp_nanos_opt()
        .context("bar close")?
        > bar_close_ns
    {
        return Ok(None);
    }
    let row = db
        .query_row(
            "SELECT source, asset, state, cause, expected, actual, updated_ns,
                    CASE WHEN source = 'ibkr' AND length(bars) <= 524288 THEN bars END
             FROM jobs WHERE day = ?1 AND symbol = ?2",
            params![day.to_string(), symbol],
            |r| {
                Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, String>(1)?,
                    r.get::<_, String>(2)?,
                    r.get::<_, Option<String>>(3)?,
                    r.get::<_, u16>(4)?,
                    r.get::<_, u16>(5)?,
                    r.get::<_, Option<i64>>(6)?,
                    r.get::<_, Option<Vec<u8>>>(7)?,
                ))
            },
        )
        .optional()?;
    let Some((source, asset, state, cause, _expected, _actual, _updated_ns, raw_bars)) = row else {
        return Ok(None);
    };
    if source != "ibkr" {
        return Ok(None);
    }
    let gap_class = camel_to_snake(&format!(
        "{:?}",
        classify_session_gap(&state, cause.as_deref(), false)
    ));
    let Some(bytes) = raw_bars else {
        return Ok(None);
    };
    let bars: Minutes = serde_json::from_slice(&bytes).context("corrupt staged bars")?;
    let Some(bar) = bars.get(&end_minute) else {
        return Ok(None);
    };
    ensure!(bar.valid(), "invalid staged underlying bar");
    Ok(Some(UnderlyingOverlayBar {
        minute: bar_minute,
        open: RadarDecimalText::from_decimal(bar.open),
        high: RadarDecimalText::from_decimal(bar.high),
        low: RadarDecimalText::from_decimal(bar.low),
        close: RadarDecimalText::from_decimal(bar.close),
        volume: (asset != "index").then(|| RadarDecimalText::from_decimal(bar.volume)),
        gap_class,
    }))
}

#[utoipa::path(
    get,
    path = "/api/v1/market/radar/option-overlay",
    operation_id = "radar_option_overlay",
    params(SeriesQuery),
    responses(
        (status = 200, body = OptionOverlayResponse),
        (status = 400, body = ErrorBody),
        (status = 403, body = ErrorBody),
        (status = 503, body = ErrorBody)
    )
)]
pub(crate) async fn radar_option_overlay(
    ext_ctx: Option<Extension<Option<RadarReaderContext>>>,
    ext_sources: Option<ReadSources>,
    query: Result<Query<OptionOverlayQuery>, QueryRejection>,
) -> Result<Json<OptionOverlayResponse>, ApiError> {
    compute_overlay(ext_ctx, ext_sources, parse(query)?, None).await
}

async fn compute_overlay(
    ext_ctx: Option<Extension<Option<RadarReaderContext>>>,
    ext_sources: Option<ReadSources>,
    q: OptionOverlayQuery,
    identity: Option<Identity>,
) -> Result<Json<OptionOverlayResponse>, ApiError> {
    let ctx = extract_reader_context(ext_ctx, ext_sources)?;
    let cfg = ctx.config.clone();
    let now = Clock::at(Utc::now(), &cfg);

    let max_contracts = usize::from(q.max_contracts.unwrap_or(DEFAULT_OVERLAY_CONTRACTS));
    if finance_ib::market::dated_candidate(&q.symbol)
        || !valid_gap_symbol(&q.symbol, WatermarkSource::Options)
        || q.session_date < NaiveDate::from_ymd_opt(2012, 1, 1).unwrap()
        || q.session_date > now.day
        || q.expiry.is_some_and(|exp| exp < q.session_date)
        || !(1..=usize::from(MAX_OVERLAY_CONTRACTS)).contains(&max_contracts)
    {
        return Err(invalid());
    }

    let close_minute = session::close(q.session_date, &cfg);
    if close_minute <= OPEN {
        return Err(invalid());
    }
    let settled_end = if q.session_date == now.day {
        ((now.ms.saturating_sub(2_000) / 60_000) as u16).min(close_minute)
    } else {
        close_minute
    };
    if settled_end <= OPEN {
        return Err(invalid());
    }
    let bar_minute = q.minute.unwrap_or(settled_end - 1);
    if bar_minute < OPEN || bar_minute >= settled_end {
        return Err(invalid());
    }

    let bar_open_dt = eastern_minute_utc(q.session_date, bar_minute).map_err(|_| invalid())?;
    let bar_close_dt = eastern_minute_utc(q.session_date, bar_minute + 1).map_err(|_| invalid())?;
    let bar_open_ns = bar_open_dt.timestamp_nanos_opt().ok_or_else(invalid)?;
    let computed_close_ns = bar_close_dt.timestamp_nanos_opt().ok_or_else(invalid)?;
    let effective_close_ns = match q.bar_close_ns {
        Some(explicit) if explicit >= bar_open_ns && explicit <= computed_close_ns => explicit,
        Some(_) => return Err(invalid()),
        None => computed_close_ns,
    };
    let session_midnight_ns = bar_open_ns - i64::from(bar_minute) * 60_000_000_000_i64;

    let ib_policy = match identity.as_ref().map(|i| i.asset.as_str()) {
        None | Some("index") => cfg.ib.as_ref().map(|ib| ib.access.clone()),
        _ => cfg.mini.clone(),
    }
    .ok_or_else(unavailable)?;
    let theta_policy = cfg.theta.as_ref().ok_or_else(unavailable)?.access.clone();
    if !ib_policy.display_live || !theta_policy.display_live {
        return Err(error(
            StatusCode::FORBIDDEN,
            "market_read_forbidden",
            "Active market license does not permit point-in-time overlay display",
        ));
    }

    let permit = ctx
        .limit
        .clone()
        .try_acquire_owned()
        .map_err(|_| unavailable())?;
    let data_root = ctx.root.clone();

    tokio::task::spawn_blocking(move || -> Result<OptionOverlayResponse> {
        let _permit = permit;
        let opt_db = options::open(&data_root, theta_policy.access_license_str())?;
        ensure!(!options::detail_cold(&opt_db,&q.session_date.to_string(),&q.symbol)?,"option detail needs hydration");
        let v2=opt_db.query_row("SELECT json_extract(settings,'$[0]')='terms.v2' FROM option_owner WHERE id=1",[],|r|r.get::<_,bool>(0))?;
        let strict=identity.is_some();
        let mut evidence=super::option_terms::Reader::open(&data_root);
        let (underlying_bar,reference_available_ns,asset_class,mut reference_source,mut missing_reason)=if let Some(id)=&identity{
            let result=Lookup{root:&data_root,policy:&ib_policy,day:q.session_date,identity:id,minute:bar_minute,close:computed_close_ns,cutoff:effective_close_ns}.read();
            let source=if id.asset=="index"{"ibkr.index"}else{"databento.equs.mini"};
            match result{
                Ok(Some(found))=>(Some(found.bar),Some(found.available),Some(found.asset),Some(source.to_owned()),None),
                other=>(None,None,Some(id.asset.clone()),Some(source.to_owned()),
                    Some(if id.asset=="unknown"{"unknown_underlying"}else if other.is_err(){"reference_unverified"}else{"not_visible_at_cutoff"}.into()))
            }
        }else{
            // An untyped request can read only an unconverted, isolated v1 archive.
            ensure!(!v2 && cfg.mini.is_none() && evidence.is_none(),"series identity required");
            let ib_db=options::open_ledger(&data_root,"minutes-v1.sqlite")?;
            let granted:bool=ib_db.query_row("SELECT version=1 AND ib_license=? FROM handoff WHERE id=1",[ib_policy.license.as_str()],|r|r.get(0))?;
            ensure!(granted,"IB history grant mismatch");
            (load_underlying_overlay_bar(&ib_db,&q.symbol,q.session_date,bar_minute,effective_close_ns)?,None,None,Some("legacy_v1".into()),None)
        };
        let day_str = q.session_date.to_string();
        let expiry_filter = q.expiry.map(|d| d.to_string());
        let mut contracts_map: BTreeMap<(NaiveDate, i64, String), ContractOverlayAcc> =
            BTreeMap::new();
        let mut excluded_future_quotes: u64 = 0;
        let mut excluded_future_oi: u64 = 0;
        let mut remaining = MAX_OVERLAY_INPUT_ROWS;
        let legacy_multiplier = cfg.theta.as_ref().and_then(|t| t.multipliers.get(&q.symbol)).copied()
            .or_else(|| (!q.symbol.bytes().any(|b| b.is_ascii_digit())).then_some(100));

        // 1. Point-in-time option prints & quote pairings: strictly quote_ts_ns <= bar_close_ns!
        if read_store::has_table(&opt_db, "pairs")? {
            let mut stmt = opt_db.prepare(
                "SELECT ms, expiry, strike, right, condition, disputed, live, ordered, strict, inclusive, seq, exchange
                 FROM pairs
                 WHERE day = ?1 AND root = ?2 AND (?3 IS NULL OR expiry = ?3)",
            )?;
            let mut rows = stmt.query(params![day_str, q.symbol, expiry_filter])?;
            while let Some(r) = rows.next()? {
                count_overlay_row(&mut remaining)?;
                ensure!(contracts_map.len() <= MAX_OVERLAY_UNIQUE_CONTRACTS, "overlay contract limit exceeded");
                let ms: u32 = r.get(0)?;
                let exp_s: String = r.get(1)?;
                let strike_mills: i64 = r.get(2)?;
                let right: String = r.get(3)?;
                let event = session_midnight_ns + i64::from(ms) * 1_000_000;
                let Some(OverlayPrint { sample, at: quote_ts_ns, signed }) =
                    visible_print(r, event, session_midnight_ns, effective_close_ns, &mut excluded_future_quotes)? else {continue};
                let Ok(expiry) = exp_s.parse::<NaiveDate>() else {
                    continue;
                };
                if expiry < q.session_date || !matches!(right.as_str(), "C" | "P") || strike_mills <= 0 {
                    continue;
                }
                let native=format!("{}:{expiry}:{strike_mills}:{right}",q.symbol);
                let term=evidence.as_mut().and_then(|r|r.at(&native,event));
                let multiplier=if strict{term.as_ref().map(|t|t.multiplier)}else{legacy_multiplier};
                let entry = contracts_map
                    .entry((expiry, strike_mills, right))
                    .or_default();
                entry.trade_count = entry.trade_count.saturating_add(1);
                entry.quote_ts_ns = Some(
                    entry
                        .quote_ts_ns
                        .map_or(quote_ts_ns, |prev| prev.max(quote_ts_ns)),
                );
                let decimal = |key:&str| sample[key].as_str().and_then(|s| Decimal::from_str_exact(s).ok());
                let price = decimal("price").context("invalid print price")?;
                let size = decimal("size").context("invalid print size")?;
                ensure!(price > Decimal::ZERO && size > Decimal::ZERO && size.fract().is_zero(), "invalid print");
                let order = (ms, r.get(10)?, r.get(11)?, r.get(4)?);
                if entry.last_print.is_none_or(|prev| order > prev) {
                    entry.last_print = Some(order);
                    entry.last_trade_price = Some(price);
                    entry.bid = decimal("bid");
                    entry.ask = decimal("ask");
                }
                if let Some(mult) = multiplier {
                    let premium = price.checked_mul(size).and_then(|v| v.checked_mul(Decimal::from(mult))).context("premium overflow")?;
                    entry.premium = entry.premium.checked_add(premium).context("premium overflow")?;
                }else if strict {
                    entry.unpriced=entry.unpriced.checked_add(size).context("quantity overflow")?;
                }
                entry.volume=entry.volume.checked_add(size).context("quantity overflow")?;
                if signed {
                    match sample["side"].as_str() {
                        Some("buy") => entry.signed_volume += size,
                        Some("sell") => entry.signed_volume -= size,
                        _ => {}
                    }
                }
            }
        }

        // 2. Supplement volume/price from closed option_bars strictly closing <= bar_close_ns
        if read_store::has_table(&opt_db, "option_bars")? {
            let mut pairs_seeded: BTreeSet<(NaiveDate, i64, String)> = contracts_map
                .iter()
                .filter(|(_, acc)| acc.trade_count > 0)
                .map(|(k, _)| k.clone())
                .collect();
            let mut stmt = opt_db.prepare(
                "SELECT expiry, strike, right, minute, close, volume, trades, available_ns
                 FROM option_bars
                 WHERE day = ?1 AND root = ?2 AND (?3 IS NULL OR expiry = ?3)",
            )?;
            let mut rows = stmt.query(params![day_str, q.symbol, expiry_filter])?;
            while let Some(r) = rows.next()? {
                count_overlay_row(&mut remaining)?;
                ensure!(contracts_map.len() <= MAX_OVERLAY_UNIQUE_CONTRACTS, "overlay contract limit exceeded");
                let exp_s: String = r.get(0)?;
                let strike_mills: i64 = r.get(1)?;
                let right: String = r.get(2)?;
                let opt_min: u16 = r.get(3)?;
                let close_s: Option<String> = r.get(4)?;
                let vol_i: i64 = r.get(5)?;
                let trades_i: i64 = r.get(6)?;
                let avail_ns: i64 = r.get(7)?;

                let opt_bar_close_ns =
                    session_midnight_ns + i64::from(opt_min.saturating_add(1)) * 60_000_000_000;
                let bar_ts_ns = opt_bar_close_ns.max(avail_ns);
                if bar_ts_ns > effective_close_ns {
                    excluded_future_quotes = excluded_future_quotes.saturating_add(1);
                    continue;
                }
                let Ok(expiry) = exp_s.parse::<NaiveDate>() else {
                    continue;
                };
                if expiry < q.session_date || !matches!(right.as_str(), "C" | "P") || strike_mills <= 0 {
                    continue;
                }
                let key = (expiry, strike_mills, right);
                if pairs_seeded.contains(&key) {
                    continue;
                }
                let entry = contracts_map.entry(key.clone()).or_default();
                if trades_i > 0 {
                    ensure!(vol_i>=trades_i,"invalid option bar count");
                    if strict{
                        entry.unpriced+=Decimal::from(vol_i);
                        entry.missing_prints=true;
                    }
                    entry.volume += Decimal::from(vol_i);
                    entry.trade_count = entry
                        .trade_count
                        .saturating_add(u64::try_from(trades_i).unwrap_or(0));
                    if entry.last_bar_minute.is_none_or(|prev| opt_min > prev) && let Some(c) = close_s.as_deref().and_then(|s| Decimal::from_str(s).ok()) {
                        entry.last_bar_minute = Some(opt_min);
                        entry.last_trade_price = Some(c);
                    }
                    entry.quote_ts_ns = Some(
                        entry
                            .quote_ts_ns
                            .map_or(bar_ts_ns, |prev| prev.max(bar_ts_ns)),
                    );
                }
            }
            pairs_seeded.clear();
        }

        // 3. Point-in-time Greeks / IV: strictly greek_ts_ns <= bar_close_ns!
        if read_store::has_table(&opt_db, "greeks")? {
            let mut stmt = opt_db.prepare(
                "SELECT ms, expiry, strike, right, body
                 FROM greeks
                 WHERE day = ?1 AND root = ?2 AND (?3 IS NULL OR expiry = ?3)",
            )?;
            let mut rows = stmt.query(params![day_str, q.symbol, expiry_filter])?;
            while let Some(r) = rows.next()? {
                count_overlay_row(&mut remaining)?;
                ensure!(contracts_map.len() <= MAX_OVERLAY_UNIQUE_CONTRACTS, "overlay contract limit exceeded");
                let ms: u32 = r.get(0)?;
                let exp_s: String = r.get(1)?;
                let strike_mills: i64 = r.get(2)?;
                let right: String = r.get(3)?;
                let body_raw: String = r.get(4)?;

                let val: serde_json::Value = serde_json::from_str(&body_raw)?;
                let greek_event_ns = session_midnight_ns + i64::from(ms) * 1_000_000;
                let greek_ts_ns = evidence_ns(&val, greek_event_ns, session_midnight_ns, "spot_ms")?;
                if greek_ts_ns > effective_close_ns {
                    excluded_future_quotes = excluded_future_quotes.saturating_add(1);
                    continue;
                }
                let Ok(expiry) = exp_s.parse::<NaiveDate>() else {
                    continue;
                };
                if expiry < q.session_date || !matches!(right.as_str(), "C" | "P") || strike_mills <= 0 {
                    continue;
                }
                let entry = contracts_map
                    .entry((expiry, strike_mills, right))
                    .or_default();
                if entry.greek_event_ns.is_none_or(|prev| greek_event_ns > prev) {
                    entry.greek_event_ns = Some(greek_event_ns);
                    entry.quote_ts_ns = Some(
                        entry
                            .quote_ts_ns
                            .map_or(greek_ts_ns, |prev| prev.max(greek_ts_ns)),
                    );
                    let mark = |key| val.get(key)
                        .and_then(serde_json::Value::as_str)
                        .filter(|s| EXACT_DECIMAL_RE.is_match(s))
                        .and_then(|s| Decimal::from_str_exact(s).ok());
                    entry.iv = mark("iv").filter(|v| *v > Decimal::ZERO);
                    entry.gamma = mark("gamma");
                    entry.greek_spot = mark("spot").filter(|v| *v > Decimal::ZERO);
                }
            }
        }

        // 4. Point-in-time Open Interest: strictly oi_available_ts_ns <= bar_close_ns (blocks T+1 OI lookahead!)
        if read_store::has_table(&opt_db, "contracts")? {
            let mut stmt = opt_db.prepare(
                "SELECT day, expiry, strike, right, oi, oi_ns
                 FROM contracts
                 WHERE root = ?1 AND day <= ?2 AND (?3 IS NULL OR expiry = ?3) AND expiry >= ?2",
            )?;
            let mut rows = stmt.query(params![q.symbol, day_str, expiry_filter])?;
            while let Some(r) = rows.next()? {
                count_overlay_row(&mut remaining)?;
                ensure!(contracts_map.len() <= MAX_OVERLAY_UNIQUE_CONTRACTS, "overlay contract limit exceeded");
                let row_day: NaiveDate = r.get::<_,String>(0)?.parse()?;
                let exp_s: String = r.get(1)?;
                let strike_mills: i64 = r.get(2)?;
                let right: String = r.get(3)?;
                let oi_val: Option<i64> = r.get(4)?;
                let oi_ns: Option<i64> = r.get(5)?;

                let Some(oi_num) = oi_val else {
                    continue;
                };
                let Some(avail_ns) = oi_ns else {
                    // Fail-closed: OI without verified publication timestamp cannot enter PIT overlay.
                    excluded_future_oi = excluded_future_oi.saturating_add(1);
                    continue;
                };
                if avail_ns > effective_close_ns {
                    // T+1 morning OI publication blocked!
                    excluded_future_oi = excluded_future_oi.saturating_add(1);
                    continue;
                }
                let Ok(expiry) = exp_s.parse::<NaiveDate>() else {
                    continue;
                };
                if expiry < q.session_date || !matches!(right.as_str(), "C" | "P") || strike_mills <= 0 || oi_num < 0 {
                    continue;
                }
                let entry = contracts_map
                    .entry((expiry, strike_mills, right))
                    .or_default();
                if entry.oi_day.is_none_or(|prev| row_day > prev) {
                    entry.oi_day = Some(row_day);
                    entry.visible_oi = Some(Decimal::from(oi_num));
                    entry.oi_available_ts_ns = Some(avail_ns);
                }
            }
        }

        ensure!(contracts_map.len() <= MAX_OVERLAY_UNIQUE_CONTRACTS, "overlay contract limit exceeded");
        for ((expiry,mills,right),acc) in &mut contracts_map{
            let native=format!("{}:{expiry}:{mills}:{right}",q.symbol);
            acc.version=evidence.as_mut().and_then(|r|r.at(&native,effective_close_ns)).map(|v|v.version);
            if strict{acc.native=Some(native);acc.listing_root=Some(q.symbol.clone());}
        }
        let reference_spot_dec=underlying_bar.as_ref().and_then(|b|Decimal::from_str(b.close.as_str()).ok()).or_else(||{
            if strict {return None;}
            // Only the labeled archive projection can show an indicative v1 Greek.
            let (_,spot)=contracts_map.values().filter_map(|a|Some((a.greek_event_ns?,a.greek_spot?))).max_by_key(|t|t.0)?;
            reference_source=Some("legacy_v1.indicative_greek".into());
            missing_reason=Some("no_visible_bar".into());
            Some(spot)
        });
        let (mut unpriced_calls,mut unpriced_puts)=(Decimal::ZERO,Decimal::ZERO);
        let missing_prints=contracts_map.values().any(|a|a.missing_prints);
        let mut call_vol = Decimal::ZERO;
        let mut put_vol = Decimal::ZERO;
        let mut call_oi = Decimal::ZERO;
        let mut put_oi = Decimal::ZERO;
        let mut call_prem = Decimal::ZERO;
        let mut put_prem = Decimal::ZERO;
        let mut net_signed = Decimal::ZERO;

        for ((_exp, _strike_m, right), acc) in &contracts_map {
            net_signed += acc.signed_volume;
            if right == "C" {
                call_vol += acc.volume;
                call_prem=call_prem.checked_add(acc.premium).context("premium overflow")?;
                unpriced_calls+=acc.unpriced;
                if let Some(oi) = acc.visible_oi {
                    call_oi += oi;
                }
            } else {
                put_vol += acc.volume;
                put_prem=put_prem.checked_add(acc.premium).context("premium overflow")?;
                unpriced_puts+=acc.unpriced;
                if let Some(oi) = acc.visible_oi {
                    put_oi += oi;
                }
            }
        }

        // Compute skew summary in exact Decimal (zero floats!)
        let (atm_iv, put_otm_iv, call_otm_iv, put_call_skew) =
            if let Some(spot) = reference_spot_dec {
                let mut best_atm: Option<(Decimal, Decimal)> = None;
                let mut best_put_otm: Option<(Decimal, Decimal)> = None;
                let mut best_call_otm: Option<(Decimal, Decimal)> = None;
                let target_put = spot * Decimal::new(95, 2); // 95% moneyness 25d proxy
                let target_call = spot * Decimal::new(105, 2); // 105% moneyness 25d proxy

                for ((_exp, strike_m, right), acc) in &contracts_map {
                    let Some(iv) = acc.iv else {
                        continue;
                    };
                    let strike_dec = Decimal::new(*strike_m, 3);
                    let dist_atm = (strike_dec - spot).abs();
                    if best_atm.is_none_or(|(best_d, _)| dist_atm < best_d) {
                        best_atm = Some((dist_atm, iv));
                    }
                    if right == "P" && strike_dec < spot {
                        let dist = (strike_dec - target_put).abs();
                        if best_put_otm.is_none_or(|(best_d, _)| dist < best_d) {
                            best_put_otm = Some((dist, iv));
                        }
                    } else if right == "C" && strike_dec > spot {
                        let dist = (strike_dec - target_call).abs();
                        if best_call_otm.is_none_or(|(best_d, _)| dist < best_d) {
                            best_call_otm = Some((dist, iv));
                        }
                    }
                }
                let p_iv = best_put_otm.map(|(_, v)| v);
                let c_iv = best_call_otm.map(|(_, v)| v);
                let skew = match (p_iv, c_iv) {
                    (Some(p), Some(c)) => Some(RadarDecimalText::from_decimal(p - c)),
                    _ => None,
                };
                (
                    best_atm.map(|(_, v)| RadarDecimalText::from_decimal(v)),
                    p_iv.map(RadarDecimalText::from_decimal),
                    c_iv.map(RadarDecimalText::from_decimal),
                    skew,
                )
            } else {
                (None, None, None, None)
            };

        let (term_structure, smile_points) = option_surface(&contracts_map, reference_spot_dec);
        let visible_contracts = u32::try_from(contracts_map.len()).unwrap_or(u32::MAX);
        let mut ordered_contracts: Vec<_> = contracts_map.into_iter().collect();
        if let Some(spot) = reference_spot_dec {
            ordered_contracts.sort_by(|(ka, _), (kb, _)| {
                let da = (Decimal::new(ka.1, 3) - spot).abs();
                let db = (Decimal::new(kb.1, 3) - spot).abs();
                ka.0.cmp(&kb.0)
                    .then_with(|| da.cmp(&db))
                    .then_with(|| ka.1.cmp(&kb.1))
                    .then_with(|| ka.2.cmp(&kb.2))
            });
        }
        ordered_contracts.truncate(max_contracts);
        ordered_contracts.sort_by(|(ka, _), (kb, _)| ka.cmp(kb));

        let two = Decimal::from(2);
        let chain = ordered_contracts
            .into_iter()
            .map(|((expiry, strike_mills, right), acc)| {
                let mid = match (acc.bid, acc.ask) {
                    (Some(b), Some(a)) if a >= b => {
                        b.checked_add(a).and_then(|s| s.checked_div(two))
                    }
                    _ => None,
                };
                OptionOverlayContractRow {
                    contract_id:acc.native,listing_root:acc.listing_root,spec_version:acc.version,
                    unpriced_contracts: Some(RadarDecimalText::from_decimal(acc.unpriced)),
                    known_premium:(acc.volume>acc.unpriced).then(|| RadarDecimalText::from_decimal(acc.premium)),
                    amount_reason:(!acc.unpriced.is_zero()).then(||if acc.missing_prints{"missing_prints".into()}else{"unknown_multiplier".into()}),
                    expiry,
                    strike: RadarDecimalText::from_decimal(Decimal::new(strike_mills, 3)),
                    right,
                    bid: acc.bid.map(RadarDecimalText::from_decimal),
                    ask: acc.ask.map(RadarDecimalText::from_decimal),
                    mid: mid.map(RadarDecimalText::from_decimal),
                    last_trade_price: acc.last_trade_price.map(RadarDecimalText::from_decimal),
                    quote_ts_ns: acc.quote_ts_ns,
                    cumulative_volume: RadarDecimalText::from_decimal(acc.volume),
                    trade_count: acc.trade_count,
                    visible_oi: acc.visible_oi.map(RadarDecimalText::from_decimal),
                    oi_available_ts_ns: acc.oi_available_ts_ns,
                    iv: acc.iv.map(RadarDecimalText::from_decimal),
                    gamma: acc.gamma.map(RadarDecimalText::from_decimal),
                }
            })
            .collect();

        let unpriced=unpriced_calls+unpriced_puts;
        let priced=call_vol+put_vol-unpriced;
        Ok(OptionOverlayResponse {
            underlying_id:identity.map(|id|id.underlying),
            listing_root:Some(q.symbol.clone()),asset_class,reference_source,reference_available_ns,missing_reason,
            underlying_access: ib_policy,
            options_access: theta_policy,
            symbol: q.symbol,
            session_date: q.session_date,
            bar_minute,
            bar_open_ns,
            bar_close_ns: effective_close_ns,
            underlying_bar,
            activity_summary: OptionOverlayActivitySummary {
                visible_contracts,
                call_volume: RadarDecimalText::from_decimal(call_vol),
                put_volume: RadarDecimalText::from_decimal(put_vol),
                total_volume: RadarDecimalText::from_decimal(call_vol + put_vol),
                put_call_volume_ratio: ratio_8dp(put_vol, call_vol),
                visible_call_oi: RadarDecimalText::from_decimal(call_oi),
                visible_put_oi: RadarDecimalText::from_decimal(put_oi),
                total_visible_oi: RadarDecimalText::from_decimal(call_oi + put_oi),
                put_call_oi_ratio: ratio_8dp(put_oi, call_oi),
                call_premium: unpriced_calls.is_zero().then(||RadarDecimalText::from_decimal(call_prem)),
                put_premium: unpriced_puts.is_zero().then(||RadarDecimalText::from_decimal(put_prem)),
                known_premium:(priced>Decimal::ZERO).then(||RadarDecimalText::from_decimal(call_prem+put_prem)),
                priced_contracts:Some(RadarDecimalText::from_decimal(priced)),
                unpriced_contracts:Some(RadarDecimalText::from_decimal(unpriced)),
                amount_reason:(!unpriced.is_zero()).then(||if missing_prints{"missing_prints".into()}else{"unknown_multiplier".into()}),
                net_signed_volume: RadarDecimalText::from_decimal(net_signed),
                excluded_future_quotes,
                excluded_future_oi,
            },
            skew_summary: OptionOverlaySkewSummary {
                reference_spot: reference_spot_dec.map(RadarDecimalText::from_decimal),
                atm_iv,
                put_25d_proxy_iv: put_otm_iv,
                call_25d_proxy_iv: call_otm_iv,
                put_call_iv_skew: put_call_skew,
            },
            chain,
            term_structure,
            smile_points,
        })
    })
    .await
    .map_err(|_| unavailable())?
    .map(Json)
    .map_err(|_| unavailable())
}

trait PolicyLicenseExt {
    fn access_license_str(&self) -> &str;
}

impl PolicyLicenseExt for ProductPolicy {
    fn access_license_str(&self) -> &str {
        self.license.as_str()
    }
}

pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/market/radar/watermarks", get(radar_watermarks))
        .route(
            "/api/v1/market/radar/option-overlay",
            get(overlay_reference::handler),
        )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::radar::tests::cfg;
    use std::{fs, os::unix::fs::PermissionsExt};

    #[test]
    fn overnight_limits_follow_cmes_open_and_skip_closed_days() {
        for (time, expected) in [
            ("2025-11-30T22:59:59Z", "2025-11-30"),
            ("2025-11-30T23:01:03Z", "2025-12-01"),
            ("2025-11-28T23:01:03Z", "2025-11-28"),
            ("2025-12-24T23:01:03Z", "2025-12-24"),
        ] {
            let now = Clock::at(time.parse().unwrap(), &cfg());
            assert_eq!(now.trade_date_limit(true).to_string(), expected);
            assert_eq!(now.trade_date_limit(false), now.day);
        }
    }

    #[test]
    fn verified_archive_requires_mapped_receipt_and_not_touches() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        read_store::private_directory(root, Path::new("history-v1"), true).unwrap();
        let path = root.join("history-v1/cache.sqlite3");
        let db = Connection::open(&path).unwrap();
        db.execute_batch(
            "CREATE TABLE cache(key,series,receipt,touched);
             CREATE TABLE history_series(identity,source,product,channel);
             INSERT INTO history_series VALUES ('1','thetadata','options','option.trade_quote'),
                  ('2','thetadata','options','option.1m'), ('3','ibkr','underlying','bars.1m');
             INSERT INTO cache VALUES ('a','1',CAST('{\"available\":10}' AS BLOB),100),
                 ('b','2',CAST('{\"available\":11}' AS BLOB),101), ('c','3',X'00',102);",
        )
        .unwrap();
        drop(db);
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
        let times = load_archive_cache_watermarks(root);
        assert_eq!(times.get(&WatermarkSource::Tape), Some(&10));
        assert_eq!(times.get(&WatermarkSource::Options), Some(&11));
        assert!(!times.contains_key(&WatermarkSource::Ib));
    }

    #[test]
    fn snapshot_evidence_is_scoped_to_current_dev_symbol_and_day() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        let path = root.join("publish_watermarks.sqlite3");
        let db = Connection::open(&path).unwrap();
        db.execute_batch(
            "CREATE TABLE publish_watermarks(kind,object_id,manifest_digest,visibility_partition,updated_at_ns,max_first_available_ts_ns);
             CREATE TABLE published_sessions(kind,object_id,manifest_digest,symbol,day);
             INSERT INTO publish_watermarks VALUES ('dataset_bars','bars','new','dev',10,11),
                   ('dataset_options','options','old','holdout',12,13);
             INSERT INTO published_sessions VALUES ('dataset_bars','bars','new','TEST','2025-11-26'),
                  ('dataset_bars','bars','old','TEST','2025-11-28'),
                  ('dataset_options','options','old','TEST','2025-11-26');"
        ).unwrap();
        drop(db);
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
        let state = load_research_snapshot_state(root, root);
        let day = "2025-11-26".parse().unwrap();
        assert!(state.covers_day(WatermarkSource::Ib, "TEST", day));
        assert!(!state.covers_day(WatermarkSource::Ib, "ALT", day));
        assert!(!state.covers_day(WatermarkSource::Ib, "TEST", "2025-11-28".parse().unwrap()));
        assert!(!state.covers_day(WatermarkSource::Options, "TEST", day));
    }

    #[test]
    fn option_tasks_keep_state_without_guessing_from_due_times() {
        let db = Connection::open_in_memory().unwrap();
        db.execute_batch(include_str!("../../../../sql/option-research.sql"))
            .unwrap();
        let day: NaiveDate = "2025-11-28".parse().unwrap();
        for (idx, state, reason) in [
            (1, "empty", None),
            (2, "done", None),
            (3, "waiting", None),
            (4, "paused", Some("other")),
            (5, "retry", Some("terminal")),
            (6, "blocked", Some("parameters")),
        ] {
            db.execute("INSERT INTO work(day,root,kind,lo,hi,state,reason,next_ns) VALUES ('2025-11-28','TEST','ohlc',?1,?1+1,?2,?3,?4)",
                params![idx,state,reason,if idx>3 {1200000000} else {0}]).unwrap();
            let (observed, rec) = option_receipt(&db, "TEST", day, false).unwrap();
            assert_eq!(observed, state);
            assert_eq!(rec.failure_cause.as_deref(), reason);
            assert_eq!(rec.settled_sparse, state == "empty");
        }
    }

    #[test]
    fn daily_watermarks_require_same_grant_and_include_pending_chain() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        read_store::private_directory(root, Path::new("market-radar"), true).unwrap();
        let path = root.join("market-radar/option-days-v1.sqlite");
        let db = Connection::open(&path).unwrap();
        db.execute_batch("CREATE TABLE owner(id,license); INSERT INTO owner VALUES(1,'synthetic');
            CREATE TABLE snapshots(day,root,state,chain_receipt,oi_receipt,chain_ns,oi_ns,next_ns);
            CREATE TABLE directory_retry(day,next_ns);
            INSERT INTO snapshots VALUES('2025-11-28','SPY','pending','old',NULL,1764340200000000000,NULL,1764543700000000000);").unwrap();
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
        let now = Clock::at("2025-11-30T23:01:03Z".parse().unwrap(), &cfg());
        let read = || {
            let mut parts = Vec::new();
            let result = summarize_options_source(
                root,
                &cfg(),
                now,
                None,
                &Default::default(),
                None,
                None,
                None,
                10,
                &mut parts,
            )
            .unwrap();
            (result, parts)
        };
        let (wm, parts) = read();
        let wm = wm.unwrap();
        assert_eq!((wm.pending, wm.archived, wm.completed), (1, 1, 0));
        assert_eq!(wm.next_retry_due_ms, Some(1764543700000));
        assert_eq!(wm.latest_data_at.unwrap().timestamp(), 1764340200);
        assert_eq!(wm.sample_gap_symbols, vec!["SPY"]);
        assert_eq!(parts[0].state, "pending");
        assert!(!parts[0].archive_replicas_verified);
        db.execute_batch(
            "UPDATE snapshots SET state='not_reported';
            INSERT INTO directory_retry VALUES('2025-11-28',1764543770000000000);",
        )
        .unwrap();
        let wm = read().0.unwrap();
        assert_eq!((wm.pending, wm.completed), (0, 1));
        assert_eq!(wm.next_retry_due_ms, Some(1764543770000));
        db.execute("UPDATE owner SET license='different'", [])
            .unwrap();
        assert!(read().0.is_none());
    }

    #[test]
    fn iv_grid_uses_observed_marks_only_and_a_separate_nearest_strike_per_expiry() {
        let mut quotes = VisibleContracts::new();
        for (expiry, strike, right, iv) in [
            ("2025-11-28", 101_000, "C", Some(20)),
            ("2025-11-28", 99_000, "P", Some(19)),
            ("2025-11-28", 99_000, "C", Some(18)),
            ("2025-11-28", 100_000, "C", None),
            ("2025-12-19", 105_000, "C", Some(16)),
            ("2026-01-30", 90_000, "C", Some(-3)),
        ] {
            quotes.insert(
                (expiry.parse().unwrap(), strike, right.to_owned()),
                ContractOverlayAcc {
                    iv: iv.map(|n| Decimal::new(n, 2)),
                    ..Default::default()
                },
            );
        }
        let (terms, smile) = option_surface(&quotes, Some(Decimal::from(100)));
        assert_eq!(terms.len(), 2);
        assert_eq!(terms[0].atm_strike.as_str(), "99");
        assert_eq!(terms[0].atm_iv.as_str(), "0.18");
        assert_eq!(terms[1].atm_iv.as_str(), "0.16");
        assert_eq!(smile.len(), 4);
        assert_eq!(smile[0].right, "C");
        assert_eq!(smile[1].right, "P");
        let (terms, smile) = option_surface(&quotes, None);
        assert!(terms.is_empty());
        assert_eq!(smile.len(), 4);
    }

    #[test]
    fn overlay_limit_does_not_accept_an_incomplete_result() {
        let mut remaining = 1;
        count_overlay_row(&mut remaining).unwrap();
        assert!(count_overlay_row(&mut remaining).is_err());
    }

    #[tokio::test]
    async fn dated_cme_gap_reaches_samples_and_filtered_partition_receipts() {
        let dir = tempfile::tempdir().unwrap();
        let root = dir.path();
        read_store::private_directory(root, Path::new("market-radar"), true).unwrap();
        let path = root.join("market-radar/minutes-v1.sqlite");
        let db = Connection::open(&path).unwrap();
        db.execute_batch(include_str!("../../../../sql/market-minutes.sql"))
            .unwrap();
        db.execute_batch(
            "INSERT INTO handoff VALUES(1,1,NULL,'synthetic','hash','2025-11-28','2025-11-28','2025-11-28','roster',0,1,'{}');
             INSERT INTO jobs(day,symbol,venue,asset,source,expected,state,cause,tries)
             VALUES ('2025-11-28','6E-20251215','CME','future','ibkr',1380,'retry','pacing',2);"
        ).unwrap();
        drop(db);
        fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
        let ctx = RadarReaderContext {
            root: root.into(),
            config: cfg(),
            limit: Arc::new(tokio::sync::Semaphore::new(1)),
        };
        let read = |source, symbol: &str| {
            radar_watermarks(
                State(AppState {
                    data_root: root.into(),
                    research_root: root.join("research"),
                }),
                Some(Extension(Some(ctx.clone()))),
                None,
                Ok(Query(RadarWatermarksQuery {
                    source,
                    symbol: Some(symbol.into()),
                    start: None,
                    end: None,
                    limit: None,
                })),
            )
        };
        for source in [Some(WatermarkSource::Ib), None] {
            let Json(response) = read(source, "6E-20251215")
                .await
                .map_err(|err| err.0)
                .unwrap();
            assert_eq!(response.sources[0].sample_gap_symbols, ["6E-20251215"]);
            assert_eq!(response.partitions.len(), 1);
            let row = &response.partitions[0];
            assert_eq!(row.symbol, "6E-20251215");
            assert_eq!(row.attempt_count, 2);
            assert_eq!(row.failure_cause.as_deref(), Some("pacing"));
        }
        for invalid in ["6E", "6E-20250230", "9X-20251215", "SYN.", "DU123"] {
            assert_eq!(
                read(None, invalid).await.unwrap_err().0,
                StatusCode::BAD_REQUEST
            );
        }
        for symbol in ["6E-20251215", "ES-20251219", "VXM-20251217"] {
            let query = OptionOverlayQuery {
                symbol: symbol.into(),
                session_date: "2025-11-28".parse().unwrap(),
                minute: None,
                bar_close_ns: None,
                expiry: None,
                max_contracts: None,
            };
            assert_eq!(
                radar_option_overlay(Some(Extension(Some(ctx.clone()))), None, Ok(Query(query)))
                    .await
                    .unwrap_err()
                    .0,
                StatusCode::BAD_REQUEST
            );
            for source in [WatermarkSource::Options, WatermarkSource::Tape] {
                assert_eq!(
                    read(Some(source), symbol).await.unwrap_err().0,
                    StatusCode::BAD_REQUEST
                );
            }
        }
    }
}
