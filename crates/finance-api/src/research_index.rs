//! Read-only HTTP contracts for published cross-sectional factor screening,
//! `ObjectRef` catalog & forward/reverse lineage reuse graphs, and Colab/24h-node compute capacity.

use crate::{ApiError, AppState, ErrorBody, error, read_store};
use axum::{
    Json, Router,
    extract::{Query, RawQuery, State, rejection::QueryRejection},
    http::StatusCode,
    routing::get,
};
use chrono::{DateTime, Duration, NaiveDate, Utc};
use regex::Regex;
pub mod correlations;
mod metrics;
mod sections;
use crate::read_values::display_text;
use crate::research_plans::runtime::{self, ActivePlanBinding};
use rust_decimal::Decimal;
pub use sections::HistogramBin;
use serde::{Deserialize, Deserializer, Serialize};
use std::{
    collections::{BTreeMap, BTreeSet, HashSet, VecDeque},
    io::{self, Read},
    path::Path,
    sync::LazyLock,
};
use utoipa::{IntoParams, ToSchema};

const SCREENER_SNAPSHOT_DATA_REL: &str = "finance-state/factor-research/screener-v1.json";
const SCREENER_SNAPSHOT_RESEARCH_REL: &str = "factor-research/screener-v1.json";
const MAX_INDEX_BYTES: u64 = 8 * 1024 * 1024;
const MAX_CAPACITY_BYTES: u64 = 1024 * 1024;
const MAX_SAFE_INT: u64 = (1 << 53) - 1;
const MIN_EPOCH_SECS: i64 = 946_684_800; // 2000-01-01T00:00:00Z

const DEFAULT_SCREENER_LIMIT: u16 = 50;
const MAX_SCREENER_LIMIT: u16 = 100;
const DEFAULT_CATALOG_LIMIT: u16 = 50;
const MAX_CATALOG_LIMIT: u16 = 200;

static EXACT_DECIMAL_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^-?(?:0|[1-9][0-9]{0,47})(?:\.[0-9]{1,32})?$").unwrap());
static OBJECT_ID_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(r"^[a-z0-9][a-z0-9_.-]{0,63}(?:/[a-z0-9][a-z0-9_.-]{0,63}){0,7}$").unwrap()
});
static SOURCE_SLUG_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[a-z0-9][a-z0-9_.-]{0,63}$").unwrap());
static PREFIXED_SHA256_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^sha256:[0-9a-f]{64}$").unwrap());
static STUDY_DIGEST_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^(?:sha256:)?[0-9a-f]{64}$").unwrap());
static POS_INT_VERSION_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[1-9][0-9]{0,9}$").unwrap());
static SEMVER_RE: LazyLock<Regex> = LazyLock::new(|| {
    Regex::new(
        r"^(?:0|[1-9][0-9]{0,8})\.(?:0|[1-9][0-9]{0,8})\.(?:0|[1-9][0-9]{0,8})(?:-[a-z0-9][a-z0-9.-]{0,31})?$",
    )
    .unwrap()
});
static REVISION_VERSION_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^(?:v|r|rev-)[1-9][0-9]{0,17}(?:\.[0-9]+){0,2}$").unwrap());
static OFFSET_CURSOR_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^offset:(?:0|[1-9][0-9]{0,8})$").unwrap());
static INSTRUMENT_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[A-Z][A-Z0-9._-]{0,31}$").unwrap());
static IB_ACCOUNT_RE: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"^(?:DU|U)[0-9]+$").unwrap());
static RELEASE_ID_RE: LazyLock<Regex> =
    LazyLock::new(|| Regex::new(r"^[a-z0-9][a-z0-9_.-]{0,95}$").unwrap());

const MUTABLE_VERSION_ALIASES: &[&str] = &[
    "latest", "current", "head", "main", "master", "trunk", "tip", "mutable", "draft", "unpinned",
    "default", "*",
];

/// Exact fixed-point Decimal string for research IC, returns, turnovers, weights, correlations, and CU budgets.
#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, ToSchema)]
#[serde(try_from = "String", into = "String")]
#[schema(
    value_type = String,
    pattern = r"^-?(?:0|[1-9][0-9]{0,47})(?:\.[0-9]{1,32})?$"
)]
pub struct ResearchDecimalText(String);

impl ResearchDecimalText {
    pub fn as_str(&self) -> &str {
        &self.0
    }

    pub fn to_decimal(&self) -> Option<Decimal> {
        Decimal::from_str_exact(&self.0).ok()
    }

    fn negative(&self) -> bool {
        self.0.starts_with('-') && self.0.bytes().any(|b| matches!(b, b'1'..=b'9'))
    }

    // The wire grammar is larger than rust_decimal. Compare the canonical
    // integer part and any non-zero fractional tail without narrowing.
    fn magnitude_exceeds(&self, limit: u8) -> bool {
        let text = self.0.trim_start_matches('-');
        let (whole, fraction) = text.split_once('.').unwrap_or((text, ""));
        let Ok(whole) = whole.parse::<u8>() else {
            return true;
        };
        whole > limit || (whole == limit && fraction.bytes().any(|b| b != b'0'))
    }
}

impl TryFrom<String> for ResearchDecimalText {
    type Error = &'static str;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        if !EXACT_DECIMAL_RE.is_match(&value) {
            return Err("expected canonical exact decimal string");
        }
        Ok(Self(value))
    }
}

impl From<ResearchDecimalText> for String {
    fn from(value: ResearchDecimalText) -> Self {
        value.0
    }
}

#[derive(
    Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize, ToSchema,
)]
#[serde(rename_all = "snake_case")]
pub enum ResearchLogicalCategory {
    Bars,
    Options,
    Macro,
    Library,
    Factors,
    Studies,
    Strategies,
}

pub fn category_for_kind(kind: &str) -> Option<ResearchLogicalCategory> {
    match kind {
        "dataset_bars" => Some(ResearchLogicalCategory::Bars),
        "dataset_options" => Some(ResearchLogicalCategory::Options),
        "dataset_macro" => Some(ResearchLogicalCategory::Macro),
        "library_card" | "library_source" => Some(ResearchLogicalCategory::Library),
        "factor_definition" | "factor_panel" | "factor_corr_matrix" => {
            Some(ResearchLogicalCategory::Factors)
        }
        "study_plan" | "study_run" | "model_artifact" => Some(ResearchLogicalCategory::Studies),
        "strategy_template" | "strategy_binding" | "backtest_report" => {
            Some(ResearchLogicalCategory::Strategies)
        }
        _ => None,
    }
}

pub fn is_mutable_version_alias(raw: &str) -> bool {
    let lowered = raw.trim().to_ascii_lowercase();
    MUTABLE_VERSION_ALIASES.contains(&lowered.as_str())
        || lowered.contains("latest")
        || lowered.contains('*')
        || lowered.contains('^')
        || lowered.contains('~')
}

pub fn valid_pinned_version(raw: &str) -> bool {
    if raw.is_empty() || is_mutable_version_alias(raw) {
        return false;
    }
    if POS_INT_VERSION_RE.is_match(raw) {
        return raw
            .parse::<u64>()
            .is_ok_and(|v| (1..=i32::MAX as u64).contains(&v));
    }
    if SEMVER_RE.is_match(raw) {
        return raw != "0.0.0";
    }
    REVISION_VERSION_RE.is_match(raw)
}

pub fn valid_object_id(raw: &str) -> bool {
    !raw.is_empty()
        && raw.len() <= 255
        && OBJECT_ID_RE.is_match(raw)
        && !raw.split('/').any(|seg| matches!(seg, "." | ".."))
}

fn valid_safe_relpath(raw: &str) -> bool {
    !raw.is_empty()
        && raw.len() <= 512
        && !raw.starts_with('/')
        && !raw.ends_with('/')
        && !raw.contains('\\')
        && !raw.split('/').any(|part| matches!(part, "" | "." | ".."))
        && !raw.chars().any(|ch| ch.is_control())
}

fn valid_public_instrument(symbol: &str) -> bool {
    INSTRUMENT_RE.is_match(symbol)
        && !symbol.ends_with(['.', '-'])
        && !symbol.contains("..")
        && !IB_ACCOUNT_RE.is_match(symbol)
}

fn deserialize_pinned_version<'de, D: Deserializer<'de>>(d: D) -> Result<String, D::Error> {
    #[derive(Deserialize)]
    #[serde(untagged)]
    enum RawVer {
        Int(i64),
        Str(String),
    }
    let text = match RawVer::deserialize(d)? {
        RawVer::Int(v) if (1..=i64::from(i32::MAX)).contains(&v) => v.to_string(),
        RawVer::Int(_) => return Err(serde::de::Error::custom("version int out of bounds")),
        RawVer::Str(s) => s,
    };
    if !valid_pinned_version(&text) {
        return Err(serde::de::Error::custom("invalid or mutable version"));
    }
    Ok(text)
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ResearchObjectRef {
    pub kind: String,
    pub id: String,
    #[serde(deserialize_with = "deserialize_pinned_version")]
    pub version: String,
    #[schema(pattern = "^sha256:[0-9a-f]{64}$")]
    pub digest: String,
}

impl ResearchObjectRef {
    pub fn valid(&self) -> bool {
        category_for_kind(&self.kind).is_some()
            && valid_object_id(&self.id)
            && valid_pinned_version(&self.version)
            && PREFIXED_SHA256_RE.is_match(&self.digest)
    }

    pub fn slot(&self) -> (String, String, String) {
        (self.kind.clone(), self.id.clone(), self.version.clone())
    }

    pub fn canonical_uri(&self) -> String {
        format!(
            "fertile://{}/{}@{}#{}",
            self.kind, self.id, self.version, self.digest
        )
    }
}

#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ResearchLicenseSummary {
    pub license_id: String,
    pub cross_device: bool,
    pub hosted_colab: bool,
    pub display_allowed: bool,
    pub derive_allowed: bool,
    #[serde(default)]
    pub expires_at_ns: Option<i64>,
    #[serde(default)]
    pub revoked: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revoked_reason: Option<String>,
}

impl ResearchLicenseSummary {
    fn valid(&self) -> bool {
        SOURCE_SLUG_RE.is_match(&self.license_id)
            && (!self.hosted_colab || self.cross_device)
            && self.expires_at_ns.is_none_or(|ts| ts > 0)
            && (self.revoked || self.revoked_reason.is_none())
    }

    fn is_active(&self, at_ns: i64) -> bool {
        !self.revoked && self.expires_at_ns.is_none_or(|exp| at_ns < exp)
    }

    fn compatible_downstream(&self, upstream: &Self) -> bool {
        upstream.derive_allowed
            && (!self.cross_device || upstream.cross_device)
            && (!self.hosted_colab || upstream.hosted_colab)
            && (!self.display_allowed || upstream.display_allowed)
            && upstream
                .expires_at_ns
                .is_none_or(|up_exp| self.expires_at_ns.is_some_and(|my_exp| my_exp <= up_exp))
            && !upstream.revoked
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum ResearchReviewState {
    Draft,
    AwaitingData,
    ResearchOnly,
    Candidate,
    Approved,
    Rejected,
    Archived,
    Revoked,
}

// ============================================================================
// 1. Published Cross-Sectional Factor Screener (`GET /api/v1/factors/screener`)
// ============================================================================

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum ScreenerFreshness {
    Fresh,
    Stale,
    Unknown,
}

#[derive(Clone, Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ScreenerDatasetWindow {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dataset_ref: Option<ResearchObjectRef>,
    pub start: NaiveDate,
    pub end: NaiveDate,
    pub as_of: DateTime<Utc>,
    pub bar_frequency: String,
}

#[derive(Clone, Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ScreenerApplicabilityBounds {
    pub asset_scope: Vec<String>,
    pub universe_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_liquidity_notional: Option<ResearchDecimalText>,
    pub horizon_bars: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_capacity_notional: Option<ResearchDecimalText>,
    #[serde(default)]
    pub regime_notes: Vec<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct FactorInstrumentRankRow {
    pub rank: u32,
    pub instrument: String,
    pub value: Option<ResearchDecimalText>,
    pub percentile: Option<ResearchDecimalText>,
    pub return_5d_percent: Option<ResearchDecimalText>,
    pub return_20d_percent: Option<ResearchDecimalText>,
    pub traded_value: Option<ResearchDecimalText>,
    pub freshness: ScreenerFreshness,
}

#[derive(Clone, Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct FactorUniverseScreener {
    pub id: String,
    pub label: String,
    pub traded_value_currency: Option<String>,
    pub rows: Vec<FactorInstrumentRankRow>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub histogram_bins: Vec<HistogramBin>,
    #[serde(default, skip_serializing)]
    #[schema(ignore)]
    section_sha256: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct FactorScreenerItem {
    pub rank: u32,
    pub object_ref: ResearchObjectRef,
    pub title: String,
    pub review_state: ResearchReviewState,
    pub tradable: bool,
    #[schema(pattern = "^(?:sha256:)?[0-9a-f]{64}$")]
    pub study_digest: String,
    pub access: ResearchLicenseSummary,
    pub rank_ic: ResearchDecimalText,
    pub icir: ResearchDecimalText,
    pub net_return: ResearchDecimalText,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gross_return: Option<ResearchDecimalText>,
    pub turnover: ResearchDecimalText,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_pairwise_corr: Option<ResearchDecimalText>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub coverage_ratio: Option<ResearchDecimalText>,
    pub dataset_window: ScreenerDatasetWindow,
    pub applicability_bounds: ScreenerApplicabilityBounds,
    #[serde(default)]
    pub universes: Vec<FactorUniverseScreener>,
}

impl FactorScreenerItem {
    fn valid(&self) -> bool {
        if self.rank == 0
            || !self.object_ref.valid()
            || !matches!(
                self.object_ref.kind.as_str(),
                "factor_definition" | "factor_panel"
            )
            || !display_text(&self.title, 160)
            || self.tradable
            || self.review_state == ResearchReviewState::Revoked
            || !STUDY_DIGEST_RE.is_match(&self.study_digest)
            || !self.access.valid()
            || !self.access.display_allowed
            || self.access.revoked
            || self.dataset_window.start > self.dataset_window.end
            || self
                .dataset_window
                .dataset_ref
                .as_ref()
                .is_some_and(|r| !r.valid())
            || !matches!(self.dataset_window.bar_frequency.as_str(), "1d" | "1m")
            || !SOURCE_SLUG_RE.is_match(&self.applicability_bounds.universe_id)
            || self.applicability_bounds.horizon_bars == 0
        {
            return false;
        }
        if self.turnover.negative()
            || self.rank_ic.magnitude_exceeds(1)
            || self
                .max_pairwise_corr
                .as_ref()
                .is_some_and(|corr| corr.magnitude_exceeds(1))
            || self
                .coverage_ratio
                .as_ref()
                .is_some_and(|ratio| ratio.negative() || ratio.magnitude_exceeds(1))
        {
            return false;
        }
        for uni in &self.universes {
            if !SOURCE_SLUG_RE.is_match(&uni.id) || !uni.valid_section() {
                return false;
            }
            let mut seen_inst = HashSet::new();
            for row in &uni.rows {
                if row.rank == 0
                    || !valid_public_instrument(&row.instrument)
                    || !seen_inst.insert(row.instrument.as_str())
                {
                    return false;
                }
                if let Some(pct) = &row.percentile
                    && (pct.negative() || pct.magnitude_exceeds(100))
                {
                    return false;
                }
                if let Some(tv) = &row.traded_value
                    && tv.negative()
                {
                    return false;
                }
            }
        }
        true
    }
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct ScreenerSnapshotFile {
    schema_version: u8,
    as_of: DateTime<Utc>,
    freshness: ScreenerFreshness,
    items: Vec<FactorScreenerItem>,
}

impl ScreenerSnapshotFile {
    fn valid(&self) -> bool {
        if self.schema_version != 1 {
            return false;
        }
        let mut seen_slots = BTreeSet::new();
        self.items
            .iter()
            .all(|item| item.valid() && seen_slots.insert(item.object_ref.slot()))
    }
}

#[derive(Clone, Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub struct FactorScreenerQuery {
    pub factor_id: Option<String>,
    pub version: Option<String>,
    pub review_state: Option<ResearchReviewState>,
    pub universe: Option<String>,
    pub after: Option<String>,
    #[param(minimum = 1, maximum = 100)]
    pub limit: Option<u16>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct FactorScreenerResponse {
    #[schema(minimum = 1, maximum = 1)]
    pub schema_version: u8,
    pub as_of: Option<DateTime<Utc>>,
    pub freshness: ScreenerFreshness,
    pub items: Vec<FactorScreenerItem>,
    pub next_cursor: Option<String>,
}

fn read_bounded_file(root: &Path, relative: &Path, max_bytes: u64) -> io::Result<Option<Vec<u8>>> {
    let Some(file) = read_store::open_file(root, relative)? else {
        return Ok(None);
    };
    let mut bytes = Vec::new();
    file.take(max_bytes + 1).read_to_end(&mut bytes)?;
    if bytes.len() as u64 > max_bytes {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "snapshot exceeds size bound",
        ));
    }
    Ok(Some(bytes))
}

fn load_screener_snapshot(
    query: &FactorScreenerQuery,
    data_root: &Path,
    research_root: &Path,
) -> Result<Option<ScreenerSnapshotFile>, ApiError> {
    let invalid_err = || {
        error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "factor_screener_invalid",
            "Invalid factor screener snapshot",
        )
    };
    let unreadable_err = || {
        error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "factor_screener_unreadable",
            "Cannot read factor screener snapshot",
        )
    };

    let mut found_bytes = None;
    for (root, rel) in [
        (data_root, Path::new(SCREENER_SNAPSHOT_DATA_REL)),
        (research_root, Path::new(SCREENER_SNAPSHOT_RESEARCH_REL)),
    ] {
        match read_bounded_file(root, rel, MAX_INDEX_BYTES) {
            Ok(Some(bytes)) => {
                found_bytes = Some((bytes, root, rel));
                break;
            }
            Ok(None) => continue,
            Err(e) if e.kind() == io::ErrorKind::InvalidData => return Err(invalid_err()),
            Err(_) => return Err(unreadable_err()),
        }
    }
    let Some((bytes, root, rel)) = found_bytes else {
        return Ok(None);
    };
    let mut snap: ScreenerSnapshotFile =
        serde_json::from_slice(&bytes).map_err(|_| invalid_err())?;
    sections::resolve(&mut snap, query, data_root, research_root, (root, rel))?;
    if !snap.valid() {
        return Err(invalid_err());
    }
    Ok(Some(snap))
}

#[utoipa::path(
    get,
    path = "/api/v1/factors/screener",
    operation_id = "factor_screener",
    params(FactorScreenerQuery),
    responses(
        (status = 200, body = FactorScreenerResponse),
        (status = 400, body = ErrorBody),
        (status = 403, body = ErrorBody),
        (status = 500, body = ErrorBody)
    )
)]
pub(crate) async fn factor_screener(
    State(app): State<AppState>,
    query: Result<Query<FactorScreenerQuery>, QueryRejection>,
) -> Result<Json<FactorScreenerResponse>, ApiError> {
    let invalid_q = || {
        error(
            StatusCode::BAD_REQUEST,
            "invalid_factor_screener_query",
            "Invalid factor screener filter, version, or pagination",
        )
    };
    let Query(q) = query.map_err(|_| invalid_q())?;
    if let Some(ver) = q.version.as_deref() {
        if is_mutable_version_alias(ver) {
            return Err(error(
                StatusCode::BAD_REQUEST,
                "mutable_version_forbidden",
                "Pinned factor version required; mutable aliases such as 'latest' are forbidden",
            ));
        }
        if !valid_pinned_version(ver) {
            return Err(invalid_q());
        }
    }
    let after = q
        .after
        .as_deref()
        .map(|cursor| {
            let mut fields = cursor.split('@');
            let rank = fields
                .next()
                .and_then(|s| s.parse::<u32>().ok())
                .ok_or_else(invalid_q)?;
            let id = fields.next().ok_or_else(invalid_q)?;
            let version = fields.next().ok_or_else(invalid_q)?;
            // A legacy cursor was exclusive across all kinds at this rank/id/version.
            let kind = fields.next().unwrap_or("factor_panel");
            if rank == 0
                || !valid_object_id(id)
                || !valid_pinned_version(version)
                || !matches!(kind, "factor_definition" | "factor_panel")
                || fields.next().is_some()
            {
                return Err(invalid_q());
            }
            Ok((rank, id, version, kind))
        })
        .transpose()?;
    let limit = usize::from(q.limit.unwrap_or(DEFAULT_SCREENER_LIMIT));
    if !(1..=usize::from(MAX_SCREENER_LIMIT)).contains(&limit)
        || q.factor_id
            .as_deref()
            .is_some_and(|id| !valid_object_id(id))
        || q.review_state == Some(ResearchReviewState::Revoked)
        || q.universe
            .as_deref()
            .is_some_and(|u| !SOURCE_SLUG_RE.is_match(u))
    {
        return Err(invalid_q());
    }

    let data_root = app.data_root.clone();
    let research_root = app.research_root.clone();
    let query = q.clone();
    let snapshot = tokio::task::spawn_blocking(move || {
        load_screener_snapshot(&query, &data_root, &research_root)
    })
    .await
    .map_err(|_| {
        error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "factor_screener_unreadable",
            "Cannot read factor screener snapshot",
        )
    })??;

    let Some(snap) = snapshot else {
        return Ok(Json(FactorScreenerResponse {
            schema_version: 1,
            as_of: None,
            freshness: ScreenerFreshness::Unknown,
            items: Vec::new(),
            next_cursor: None,
        }));
    };

    fn cursor_key(item: &FactorScreenerItem) -> (u32, &str, &str, &str) {
        let identity = &item.object_ref;
        (item.rank, &identity.id, &identity.version, &identity.kind)
    }

    let mut matched: Vec<_> = snap
        .items
        .into_iter()
        .filter(|item| {
            q.factor_id
                .as_ref()
                .is_none_or(|fid| &item.object_ref.id == fid)
                && q.version
                    .as_ref()
                    .is_none_or(|ver| &item.object_ref.version == ver)
                && q.review_state.is_none_or(|st| item.review_state == st)
                && q.universe.as_ref().is_none_or(|uni| {
                    &item.applicability_bounds.universe_id == uni
                        || item.universes.iter().any(|u| &u.id == uni)
                })
        })
        .map(|mut item| {
            if let Some(ref uni) = q.universe
                && !item.universes.is_empty()
            {
                item.universes.retain(|u| &u.id == uni);
            }
            item
        })
        .filter(|item| after.is_none_or(|start| cursor_key(item) > start))
        .collect();

    matched.sort_by(|a, b| cursor_key(a).cmp(&cursor_key(b)));
    let next_cursor = (matched.len() > limit).then(|| {
        let (rank, id, version, kind) = cursor_key(&matched[limit - 1]);
        format!("{rank}@{id}@{version}@{kind}")
    });
    matched.truncate(limit);

    Ok(Json(FactorScreenerResponse {
        schema_version: 1,
        as_of: Some(snap.as_of),
        freshness: snap.freshness,
        items: matched,
        next_cursor,
    }))
}

// ============================================================================
// 2. `ObjectRef` Catalog & Forward/Reverse Lineage Reuse Graph
//    (`GET /api/v1/research/catalog` & `GET /api/v1/research/lineage`)
// ============================================================================

#[derive(Clone, Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct FormulaDagSummary {
    pub expression: String,
    #[serde(default)]
    pub operators: Vec<String>,
    pub node_count: u32,
    pub lookback_bars: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub dag_digest: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct OriginalSourceReference {
    pub source_ref: String,
    pub source_kind: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub section: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub tab: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub cell_range: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub revision: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct SampleIntervalSummary {
    pub start_ns: i64,
    pub end_ns: i64,
    pub frequency: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub bar_count: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub calendar: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct DataGapSummary {
    pub gap_class: String,
    pub count: u64,
    #[serde(default)]
    pub affected_instruments: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub note: Option<String>,
}

#[derive(Clone, Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ValidationHoldoutSummary {
    pub validation_passed: bool,
    pub verification_mode: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub primary_metric: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub validation_score: Option<ResearchDecimalText>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub multiple_testing_deflated_score: Option<ResearchDecimalText>,
    pub holdout_revealed: bool,
    pub holdout_reveal_count: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holdout_revealed_at: Option<DateTime<Utc>>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub holdout_score: Option<ResearchDecimalText>,
}

#[derive(Clone, Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct CorrelationMatrixSummary {
    pub factor_count: u32,
    pub tile_size: u32,
    pub populated_tiles: u32,
    pub method: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_abs_corr: Option<ResearchDecimalText>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mean_abs_corr: Option<ResearchDecimalText>,
}

#[derive(Clone, Debug, Default, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ResearchArtifactMetadata {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub hypothesis: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub formula_dag_summary: Option<FormulaDagSummary>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub parameters: BTreeMap<String, String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub source_reference: Option<OriginalSourceReference>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub sample_interval: Option<SampleIntervalSummary>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub data_gaps: Vec<DataGapSummary>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub gap_spans: Vec<crate::read_values::GapSpan>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub validation_and_holdout: Option<ValidationHoldoutSummary>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub correlation_blocks: Option<CorrelationMatrixSummary>,
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub combination_weights: BTreeMap<String, ResearchDecimalText>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub applicability_limits: Vec<String>,
}

impl ResearchArtifactMetadata {
    fn valid(&self) -> bool {
        if !crate::read_values::valid_spans(&self.gap_spans)
            || self.title.as_deref().is_some_and(|t| !display_text(t, 256))
            || self
                .hypothesis
                .as_deref()
                .is_some_and(|t| !display_text(t, 2048))
        {
            return false;
        }
        if let Some(src) = &self.source_reference {
            // Never permit raw host filesystem paths in source_reference!
            if src.source_ref.starts_with('/')
                || src.source_ref.contains('\\')
                || src.source_ref.contains("..")
            {
                return false;
            }
        }
        if let Some(interval) = &self.sample_interval
            && (interval.start_ns < 0 || interval.end_ns < interval.start_ns)
        {
            return false;
        }
        if let Some(vh) = &self.validation_and_holdout {
            if vh
                .primary_metric
                .as_deref()
                .is_some_and(|t| !display_text(t, 96))
                || !vh.holdout_revealed
                    && (vh.holdout_score.is_some()
                        || vh.holdout_reveal_count > 0
                        || vh.holdout_revealed_at.is_some())
                || vh.holdout_revealed_at.is_some_and(|at| at > Utc::now())
            {
                return false;
            }
            if vh.holdout_revealed && vh.holdout_reveal_count == 0 {
                return false;
            }
        }
        self.data_gaps.iter().all(|g| {
            g.count <= MAX_SAFE_INT
                && g.affected_instruments
                    .iter()
                    .all(|inst| valid_public_instrument(inst))
        })
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, ToSchema)]
pub struct ResearchEnvelopeView {
    pub schema_version: String,
    pub object_ref: ResearchObjectRef,
    pub canonical_uri: String,
    pub category: ResearchLogicalCategory,
    pub source: String,
    pub created_at_ns: i64,
    pub as_of_ns: i64,
    pub license: ResearchLicenseSummary,
    pub visibility_partition: String,
    pub quality_status: String,
    pub review_state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_start_ns: Option<i64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub window_end_ns: Option<i64>,
    pub instruments: Vec<String>,
    pub topics: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub storage_relpath: Option<String>,
}

#[derive(Clone, Debug, Serialize, ToSchema)]
pub struct ResearchCatalogItem {
    pub envelope: ResearchEnvelopeView,
    pub dependencies: Vec<ResearchObjectRef>,
    pub outputs: Vec<ResearchObjectRef>,
    pub consumers: Vec<ResearchObjectRef>,
    pub legacy_aliases: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<ResearchArtifactMetadata>,
}

#[derive(Deserialize)]
struct RawEnvelopeRecord {
    schema_version: String,
    #[serde(rename = "ref")]
    object_ref: ResearchObjectRef,
    source: String,
    created_at_ns: i64,
    as_of_ns: i64,
    license: ResearchLicenseSummary,
    visibility_partition: String,
    quality_status: String,
    review_state: String,
    #[serde(default)]
    dependencies: Vec<ResearchObjectRef>,
    #[serde(default)]
    outputs: Vec<ResearchObjectRef>,
    #[serde(default)]
    window_start_ns: Option<i64>,
    #[serde(default)]
    window_end_ns: Option<i64>,
    #[serde(default)]
    instruments: Vec<String>,
    #[serde(default)]
    topics: Vec<String>,
    #[serde(default)]
    storage_relpath: Option<String>,
    #[serde(default)]
    metadata: Option<ResearchArtifactMetadata>,
}

type Slot = (String, String, String);

pub(crate) struct LoadedResearchGraph {
    active_release_id: Option<String>,
    manifest_digest: Option<String>,
    lineage_digest: Option<String>,
    by_slot: BTreeMap<
        Slot,
        (
            ResearchEnvelopeView,
            Vec<ResearchObjectRef>,
            Vec<ResearchObjectRef>,
        ),
    >,
    reverse_consumers: BTreeMap<Slot, Vec<ResearchObjectRef>>,
    legacy_aliases: BTreeMap<Slot, Vec<String>>,
    metadata_by_slot: BTreeMap<Slot, ResearchArtifactMetadata>,
    displayable: BTreeSet<Slot>,
}

impl LoadedResearchGraph {
    fn empty() -> Self {
        Self {
            active_release_id: None,
            manifest_digest: None,
            lineage_digest: None,
            by_slot: BTreeMap::new(),
            reverse_consumers: BTreeMap::new(),
            legacy_aliases: BTreeMap::new(),
            metadata_by_slot: BTreeMap::new(),
            displayable: BTreeSet::new(),
        }
    }

    fn item_for_slot(&self, slot: &Slot) -> Option<ResearchCatalogItem> {
        let (env, deps, outs) = self.by_slot.get(slot)?;
        let consumers = self
            .reverse_consumers
            .get(slot)
            .cloned()
            .unwrap_or_default();
        let legacy_aliases = self.legacy_aliases.get(slot).cloned().unwrap_or_default();
        let metadata = self.metadata_by_slot.get(slot).cloned();
        Some(ResearchCatalogItem {
            envelope: env.clone(),
            dependencies: deps.clone(),
            outputs: outs.clone(),
            consumers,
            legacy_aliases,
            metadata,
        })
    }

    fn dangling_refs_count(&self) -> u32 {
        let mut count: u32 = 0;
        for (_env, deps, outs) in self.by_slot.values() {
            for target in deps.iter().chain(outs.iter()) {
                let matched = self
                    .by_slot
                    .get(&target.slot())
                    .is_some_and(|(reg, _, _)| reg.object_ref.digest == target.digest);
                if !matched {
                    count = count.saturating_add(1);
                }
            }
        }
        count
    }

    fn has_cycles(&self) -> bool {
        let mut state: BTreeMap<Slot, u8> = BTreeMap::new();
        fn dfs(
            slot: &Slot,
            by_slot: &BTreeMap<
                Slot,
                (
                    ResearchEnvelopeView,
                    Vec<ResearchObjectRef>,
                    Vec<ResearchObjectRef>,
                ),
            >,
            state: &mut BTreeMap<Slot, u8>,
        ) -> bool {
            state.insert(slot.clone(), 1);
            if let Some((_, deps, _)) = by_slot.get(slot) {
                for dep in deps {
                    let dep_slot = dep.slot();
                    let Some((dep_env, _, _)) = by_slot.get(&dep_slot) else {
                        continue;
                    };
                    if dep_env.object_ref.digest != dep.digest {
                        continue;
                    }
                    match state.get(&dep_slot).copied().unwrap_or(0) {
                        0 => {
                            if dfs(&dep_slot, by_slot, state) {
                                return true;
                            }
                        }
                        1 => return true,
                        _ => {}
                    }
                }
            }
            state.insert(slot.clone(), 2);
            false
        }

        for slot in self.by_slot.keys() {
            if state.get(slot).copied().unwrap_or(0) == 0 && dfs(slot, &self.by_slot, &mut state) {
                return true;
            }
        }
        false
    }

    fn holdout_leak_detected(&self) -> bool {
        for (env, deps, _) in self.by_slot.values() {
            if env.visibility_partition != "dev" {
                continue;
            }
            for dep in deps {
                if let Some((dep_env, _, _)) = self.by_slot.get(&dep.slot())
                    && dep_env.object_ref.digest == dep.digest
                    && dep_env.visibility_partition == "holdout"
                {
                    return true;
                }
            }
        }
        false
    }

    fn tainted_license_slots(&self, now_ns: i64) -> BTreeSet<Slot> {
        let mut tainted = BTreeSet::new();
        for (slot, (env, deps, _)) in &self.by_slot {
            if !env.license.is_active(now_ns) || env.review_state == "revoked" {
                tainted.insert(slot.clone());
                continue;
            }
            for dep in deps {
                if let Some((dep_env, _, _)) = self.by_slot.get(&dep.slot())
                    && dep_env.object_ref.digest == dep.digest
                    && !env.license.compatible_downstream(&dep_env.license)
                {
                    tainted.insert(slot.clone());
                    break;
                }
            }
        }
        let mut queue: VecDeque<Slot> = tainted.iter().cloned().collect();
        while let Some(cur) = queue.pop_front() {
            if let Some(consumers) = self.reverse_consumers.get(&cur) {
                for consumer in consumers {
                    let c_slot = consumer.slot();
                    if tainted.insert(c_slot.clone()) {
                        queue.push_back(c_slot);
                    }
                }
            }
        }
        tainted
    }
}

fn parse_metadata_key_to_slot(key: &str) -> Option<Slot> {
    if let Some(rest) = key.strip_prefix("fertile://") {
        let without_hash = rest.split('#').next()?;
        let (kind_and_id, version) = without_hash.rsplit_once('@')?;
        let (kind, id) = kind_and_id.split_once('/')?;
        return Some((kind.to_owned(), id.to_owned(), version.to_owned()));
    }
    let (kind_and_id, version) = key.rsplit_once('@')?;
    let (kind, id) = kind_and_id.split_once('/')?;
    Some((kind.to_owned(), id.to_owned(), version.to_owned()))
}

fn synthesize_compat_metadata(
    base_root: &Path,
    release_prefix: Option<&Path>,
    object_ref: &ResearchObjectRef,
) -> Option<ResearchArtifactMetadata> {
    let dir = release_prefix
        .unwrap_or(Path::new(""))
        .join("objects")
        .join(&object_ref.kind);
    let record = |separator: &str| {
        let rel = dir
            .join(object_ref.id.replace('/', separator))
            .join(&object_ref.version)
            .join("compat-record.v1.json");
        read_bounded_file(base_root, &rel, MAX_CAPACITY_BYTES)
    };
    let bytes = match record("@").ok()? {
        Some(bytes) => bytes,
        None => record("__").ok()??,
    };
    let doc: serde_json::Value = serde_json::from_slice(&bytes).ok()?;
    if let Some(saved) = doc.get("new_ref")
        && serde_json::from_value::<ResearchObjectRef>(saved.clone())
            .ok()?
            .ne(object_ref)
    {
        return None;
    }
    if let Some(explicit_meta) = doc.get("metadata")
        && let Ok(parsed) =
            serde_json::from_value::<ResearchArtifactMetadata>(explicit_meta.clone())
        && parsed.valid()
    {
        return Some(parsed);
    }
    // Only map approved diagnostics, keeping explicit metadata and legacy details first.
    let details = doc.get("details").or_else(|| doc.get("diagnostics"));
    let title = details
        .and_then(|d| d.get("title"))
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned);
    let hypothesis = details
        .and_then(|d| d.get("hypothesis").or_else(|| d.get("summary")))
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned);
    let adapter_kind = doc
        .get("adapter_kind")
        .and_then(serde_json::Value::as_str)
        .unwrap_or("compat");
    let first_old_ref = doc
        .get("old_refs")
        .and_then(serde_json::Value::as_array)
        .and_then(|arr| arr.first())
        .and_then(serde_json::Value::as_str)
        .filter(|s| !s.starts_with('/') && !s.contains('\\') && !s.contains(".."))
        .map(str::to_owned);
    let source_reference = first_old_ref.map(|sref| OriginalSourceReference {
        source_ref: sref,
        source_kind: adapter_kind.to_owned(),
        section: details
            .and_then(|d| d.get("section"))
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned),
        tab: details
            .and_then(|d| d.get("sheet_title").or_else(|| d.get("tab")))
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned),
        cell_range: details
            .and_then(|d| d.get("cell_range"))
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned),
        revision: details
            .and_then(|d| d.get("observed_revision"))
            .map(|v| match v {
                serde_json::Value::String(s) => s.clone(),
                other => other.to_string(),
            }),
    });
    let meta = ResearchArtifactMetadata {
        title,
        hypothesis,
        source_reference,
        ..Default::default()
    };
    meta.valid().then_some(meta)
}

fn load_research_graph(
    data_root: &Path,
    research_root: &Path,
) -> Result<LoadedResearchGraph, ApiError> {
    load_graph(data_root, research_root, false)
}

/// Private SDK catalogs can substantiate an approved result. They are not
/// standalone editions of the published catalog or lineage endpoints.
pub(crate) fn load_study_graph(root: &Path) -> Result<LoadedResearchGraph, ApiError> {
    load_graph(root, root, true)
}

fn load_graph(
    data_root: &Path,
    research_root: &Path,
    include_sdk: bool,
) -> Result<LoadedResearchGraph, ApiError> {
    let invalid_err = || {
        error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "research_catalog_invalid",
            "Invalid research catalog or lineage index",
        )
    };
    let unreadable_err = || {
        error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "research_catalog_unreadable",
            "Cannot read research catalog or lineage index",
        )
    };

    let mut chosen_root: Option<&Path> = None;
    let mut release_prefix: Option<std::path::PathBuf> = None;
    let mut active_release_id: Option<String> = None;
    let mut raw_doc_bytes: Option<Vec<u8>> = None;

    let fallback_index_root = data_root.join("finance-state/research-index");
    for root in [research_root, fallback_index_root.as_path()] {
        // 1. Check active_pointer.v1.json from drive_library_migration.py!
        match read_bounded_file(
            root,
            Path::new("active_pointer.v1.json"),
            MAX_CAPACITY_BYTES,
        ) {
            Ok(Some(ptr_bytes)) => {
                let ptr_json: serde_json::Value =
                    serde_json::from_slice(&ptr_bytes).map_err(|_| invalid_err())?;
                if ptr_json
                    .get("schema_version")
                    .and_then(serde_json::Value::as_str)
                    != Some("drive-library-active-pointer.v1")
                {
                    return Err(invalid_err());
                }
                if let Some(rel_id) = ptr_json
                    .get("active_release_id")
                    .and_then(serde_json::Value::as_str)
                {
                    if !RELEASE_ID_RE.is_match(rel_id) {
                        return Err(invalid_err());
                    }
                    let rel_dir = Path::new("releases").join(rel_id);
                    let lineage_rel = rel_dir.join("catalog/lineage-index.v1.json");
                    match read_bounded_file(root, &lineage_rel, MAX_INDEX_BYTES) {
                        Ok(Some(bytes)) => {
                            chosen_root = Some(root);
                            release_prefix = Some(rel_dir);
                            active_release_id = Some(rel_id.to_owned());
                            raw_doc_bytes = Some(bytes);
                            break;
                        }
                        Ok(None) => return Err(invalid_err()),
                        Err(e) if e.kind() == io::ErrorKind::InvalidData => {
                            return Err(invalid_err());
                        }
                        Err(_) => return Err(unreadable_err()),
                    }
                }
            }
            Ok(None) => {}
            Err(e) if e.kind() == io::ErrorKind::InvalidData => return Err(invalid_err()),
            Err(_) => return Err(unreadable_err()),
        }

        // 2. Check standalone lineage-index.v1.json / object-catalog.v1.json
        for rel in [
            Path::new("catalog/lineage-index.v1.json"),
            Path::new("lineage-index.v1.json"),
            Path::new("catalog/object-catalog.v1.json"),
            Path::new("object-catalog.v1.json"),
        ]
        .into_iter()
        .chain(include_sdk.then_some(Path::new("catalog/object_catalog.v1.json")))
        {
            match read_bounded_file(root, rel, MAX_INDEX_BYTES) {
                Ok(Some(bytes)) => {
                    chosen_root = Some(root);
                    raw_doc_bytes = Some(bytes);
                    break;
                }
                Ok(None) => continue,
                Err(e) if e.kind() == io::ErrorKind::InvalidData => return Err(invalid_err()),
                Err(_) => return Err(unreadable_err()),
            }
        }
        if raw_doc_bytes.is_some() {
            break;
        }
    }

    let (Some(base_root), Some(bytes)) = (chosen_root, raw_doc_bytes) else {
        return Ok(LoadedResearchGraph::empty());
    };

    let root_val: serde_json::Value = serde_json::from_slice(&bytes).map_err(|_| invalid_err())?;
    let schema_ver = root_val
        .get("schema_version")
        .and_then(serde_json::Value::as_str)
        .ok_or_else(invalid_err)?;

    let (catalog_obj, lineage_digest, old_to_new_opt, inline_meta_opt) = match schema_ver {
        "lineage-index.v1" => {
            let ld = root_val
                .get("lineage_digest")
                .and_then(serde_json::Value::as_str)
                .ok_or_else(invalid_err)?;
            if !PREFIXED_SHA256_RE.is_match(ld) {
                return Err(invalid_err());
            }
            let cat = root_val.get("catalog_manifest").ok_or_else(invalid_err)?;
            (
                cat,
                Some(ld.to_owned()),
                root_val.get("old_to_new_map"),
                root_val.get("object_metadata"),
            )
        }
        "object-catalog.v1" => (&root_val, None, None, root_val.get("object_metadata")),
        _ => return Err(invalid_err()),
    };

    if catalog_obj
        .get("schema_version")
        .and_then(serde_json::Value::as_str)
        != Some("object-catalog.v1")
    {
        return Err(invalid_err());
    }
    let manifest_digest = catalog_obj
        .get("manifest_digest")
        .and_then(serde_json::Value::as_str)
        .map(str::to_owned);
    if let Some(ref md) = manifest_digest
        && !PREFIXED_SHA256_RE.is_match(md)
    {
        return Err(invalid_err());
    }

    let entries_val = catalog_obj
        .get("entries")
        .and_then(serde_json::Value::as_array)
        .ok_or_else(invalid_err)?;
    if let Some(declared_count) = catalog_obj.get("count").and_then(serde_json::Value::as_u64)
        && declared_count != entries_val.len() as u64
    {
        return Err(invalid_err());
    }

    let mut by_slot: BTreeMap<
        Slot,
        (
            ResearchEnvelopeView,
            Vec<ResearchObjectRef>,
            Vec<ResearchObjectRef>,
        ),
    > = BTreeMap::new();
    let mut reverse_slots: BTreeMap<Slot, BTreeSet<Slot>> = BTreeMap::new();
    let mut metadata_by_slot: BTreeMap<Slot, ResearchArtifactMetadata> = BTreeMap::new();

    for entry_val in entries_val {
        let raw: RawEnvelopeRecord =
            serde_json::from_value(entry_val.clone()).map_err(|_| invalid_err())?;
        if raw.schema_version != "object-ref.v1"
            || !raw.object_ref.valid()
            || !SOURCE_SLUG_RE.is_match(&raw.source)
            || raw.created_at_ns < 0
            || raw.as_of_ns < 0
            || raw.as_of_ns > raw.created_at_ns
            || !raw.license.valid()
            || !matches!(raw.visibility_partition.as_str(), "dev" | "holdout")
            || raw.window_start_ns.is_some() != raw.window_end_ns.is_some()
            || match (raw.window_start_ns, raw.window_end_ns) {
                (Some(s), Some(e)) => s < 0 || s > e || e > raw.as_of_ns,
                _ => false,
            }
            || raw
                .storage_relpath
                .as_deref()
                .is_some_and(|p| !valid_safe_relpath(p))
            || raw
                .instruments
                .iter()
                .any(|inst| !valid_public_instrument(inst))
            || raw.dependencies.iter().any(|d| !d.valid())
            || raw.outputs.iter().any(|o| !o.valid())
        {
            return Err(invalid_err());
        }
        let category = category_for_kind(&raw.object_ref.kind).ok_or_else(invalid_err)?;
        let slot = raw.object_ref.slot();
        if raw.dependencies.iter().any(|d| d.slot() == slot)
            || raw.outputs.iter().any(|o| o.slot() == slot)
        {
            return Err(invalid_err());
        }
        if by_slot.contains_key(&slot) {
            return Err(invalid_err());
        }

        for dep in &raw.dependencies {
            reverse_slots
                .entry(dep.slot())
                .or_default()
                .insert(slot.clone());
        }
        for out in &raw.outputs {
            reverse_slots
                .entry(slot.clone())
                .or_default()
                .insert(out.slot());
        }

        if let Some(meta) = raw.metadata {
            if !meta.valid() {
                return Err(invalid_err());
            }
            metadata_by_slot.insert(slot.clone(), meta);
        }

        let canonical_uri = raw.object_ref.canonical_uri();
        let view = ResearchEnvelopeView {
            schema_version: raw.schema_version,
            object_ref: raw.object_ref,
            canonical_uri,
            category,
            source: raw.source,
            created_at_ns: raw.created_at_ns,
            as_of_ns: raw.as_of_ns,
            license: raw.license,
            visibility_partition: raw.visibility_partition,
            quality_status: raw.quality_status,
            review_state: raw.review_state,
            window_start_ns: raw.window_start_ns,
            window_end_ns: raw.window_end_ns,
            instruments: raw.instruments,
            topics: raw.topics,
            storage_relpath: raw.storage_relpath,
        };
        by_slot.insert(slot, (view, raw.dependencies, raw.outputs));
    }

    // Load sidecar or inline object_metadata if present
    let mut sidecar_meta_docs: Vec<serde_json::Value> = Vec::new();
    if let Some(inline) = inline_meta_opt {
        sidecar_meta_docs.push(inline.clone());
    }
    for sidecar_rel in [
        release_prefix
            .as_ref()
            .map(|p| p.join("catalog/object-metadata.v1.json")),
        Some(Path::new("catalog/object-metadata.v1.json").to_path_buf()),
        Some(Path::new("object-metadata.v1.json").to_path_buf()),
    ]
    .into_iter()
    .flatten()
    {
        if let Ok(Some(m_bytes)) = read_bounded_file(base_root, &sidecar_rel, MAX_INDEX_BYTES) {
            let m_val: serde_json::Value =
                serde_json::from_slice(&m_bytes).map_err(|_| invalid_err())?;
            let map_obj = m_val.get("objects").unwrap_or(&m_val).clone();
            sidecar_meta_docs.push(map_obj);
            break;
        }
    }

    for doc in sidecar_meta_docs {
        if let Some(map) = doc.as_object() {
            for (k, v) in map {
                let Some(slot) = parse_metadata_key_to_slot(k) else {
                    continue;
                };
                let Some((env, _, _)) = by_slot.get(&slot) else {
                    continue;
                };
                if k.contains('#') && k != &env.canonical_uri {
                    return Err(invalid_err());
                }
                let meta: ResearchArtifactMetadata =
                    serde_json::from_value(v.clone()).map_err(|_| invalid_err())?;
                if !meta.valid() {
                    return Err(invalid_err());
                }
                metadata_by_slot.insert(slot, meta);
            }
        }
    }

    // Map old_to_new_map -> legacy_aliases per slot (sanitizing any filesystem path aliases)
    let mut legacy_aliases: BTreeMap<Slot, Vec<String>> = BTreeMap::new();
    if let Some(serde_json::Value::Object(old_map)) = old_to_new_opt {
        for (old_key, mapping_val) in old_map {
            if old_key.starts_with('/') || old_key.contains('\\') || old_key.contains("..") {
                continue;
            }
            if let Some(new_ref_val) = mapping_val.get("new_ref")
                && let Ok(parsed_ref) =
                    serde_json::from_value::<ResearchObjectRef>(new_ref_val.clone())
                && parsed_ref.valid()
            {
                legacy_aliases
                    .entry(parsed_ref.slot())
                    .or_default()
                    .push(old_key.clone());
            }
        }
        for list in legacy_aliases.values_mut() {
            list.sort();
            list.dedup();
        }
    }

    // Materialize exact digest-checked reverse consumers matching CatalogIndex.reverse_consumers()
    let mut reverse_consumers: BTreeMap<Slot, Vec<ResearchObjectRef>> = BTreeMap::new();
    for (slot, (parent_env, _, parent_outs)) in &by_slot {
        let mut consumers = Vec::new();
        if let Some(candidates) = reverse_slots.get(slot) {
            for cand_slot in candidates {
                let Some((cand_env, cand_deps, _)) = by_slot.get(cand_slot) else {
                    continue;
                };
                let dep_match = cand_deps
                    .iter()
                    .any(|d| &d.slot() == slot && d.digest == parent_env.object_ref.digest);
                let out_match = parent_outs.iter().any(|o| o == &cand_env.object_ref);
                if dep_match || out_match {
                    consumers.push(cand_env.object_ref.clone());
                }
            }
        }
        consumers.sort();
        consumers.dedup();
        reverse_consumers.insert(slot.clone(), consumers);
    }

    let mut graph = LoadedResearchGraph {
        active_release_id,
        manifest_digest,
        lineage_digest,
        by_slot,
        reverse_consumers,
        legacy_aliases,
        metadata_by_slot,
        displayable: BTreeSet::new(),
    };
    graph.resolve_permissions(Utc::now().timestamp_nanos_opt().ok_or_else(invalid_err)?);
    for (slot, (env, _, _)) in &graph.by_slot {
        if !graph.displayable.contains(slot) {
            continue;
        }
        if let Some(metadata) = graph.metadata_by_slot.get(slot) {
            if metadata.gap_spans.iter().any(|span| {
                span.end
                    .timestamp_nanos_opt()
                    .is_none_or(|end| end > env.as_of_ns)
            }) {
                return Err(invalid_err());
            }
        } else if let Some(meta) =
            synthesize_compat_metadata(base_root, release_prefix.as_deref(), &env.object_ref)
        {
            graph.metadata_by_slot.insert(slot.clone(), meta);
        }
    }
    Ok(graph)
}

fn parse_offset_cursor(cursor: Option<&str>) -> Option<usize> {
    let Some(c) = cursor else {
        return Some(0);
    };
    if !OFFSET_CURSOR_RE.is_match(c) {
        return None;
    }
    c.strip_prefix("offset:")?.parse::<usize>().ok()
}

#[derive(Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub struct ResearchCatalogQuery {
    pub kind: Option<String>,
    pub category: Option<ResearchLogicalCategory>,
    pub id: Option<String>,
    pub instrument: Option<String>,
    pub topic: Option<String>,
    pub quality_status: Option<String>,
    pub review_state: Option<String>,
    pub visibility_partition: Option<String>,
    pub start_ns: Option<i64>,
    pub end_ns: Option<i64>,
    pub cursor: Option<String>,
    #[param(minimum = 1, maximum = 200)]
    pub limit: Option<u16>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct ResearchCatalogPage {
    pub schema_version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub active_release_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub manifest_digest: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lineage_digest: Option<String>,
    pub total: u64,
    pub items: Vec<ResearchCatalogItem>,
    pub next_cursor: Option<String>,
}

#[utoipa::path(
    get,
    path = "/api/v1/research/catalog",
    operation_id = "research_catalog",
    params(ResearchCatalogQuery),
    responses(
        (status = 200, body = ResearchCatalogPage),
        (status = 400, body = ErrorBody),
        (status = 500, body = ErrorBody)
    )
)]
pub(crate) async fn research_catalog(
    State(app): State<AppState>,
    query: Result<Query<ResearchCatalogQuery>, QueryRejection>,
) -> Result<Json<ResearchCatalogPage>, ApiError> {
    let invalid_q = || {
        error(
            StatusCode::BAD_REQUEST,
            "invalid_research_catalog_query",
            "Invalid research catalog filter or cursor",
        )
    };
    let Query(q) = query.map_err(|_| invalid_q())?;
    let limit = usize::from(q.limit.unwrap_or(DEFAULT_CATALOG_LIMIT));
    let Some(offset) = parse_offset_cursor(q.cursor.as_deref()) else {
        return Err(invalid_q());
    };
    if !(1..=usize::from(MAX_CATALOG_LIMIT)).contains(&limit)
        || q.kind
            .as_deref()
            .is_some_and(|k| category_for_kind(k).is_none())
        || q.id.as_deref().is_some_and(|id| !valid_object_id(id))
        || q.instrument
            .as_deref()
            .is_some_and(|inst| !valid_public_instrument(&inst.to_ascii_uppercase()))
        || q.topic
            .as_deref()
            .is_some_and(|t| !SOURCE_SLUG_RE.is_match(t))
        || q.quality_status
            .as_deref()
            .is_some_and(|qs| !SOURCE_SLUG_RE.is_match(qs))
        || q.review_state
            .as_deref()
            .is_some_and(|rs| !SOURCE_SLUG_RE.is_match(rs))
        || q.visibility_partition
            .as_deref()
            .is_some_and(|vp| !matches!(vp, "dev" | "holdout"))
        || q.start_ns.is_some_and(|s| s < 0)
        || q.end_ns.is_some_and(|e| e < 0)
        || match (q.start_ns, q.end_ns) {
            (Some(s), Some(e)) => s > e,
            _ => false,
        }
    {
        return Err(invalid_q());
    }

    let data_root = app.data_root.clone();
    let research_root = app.research_root.clone();
    let graph =
        tokio::task::spawn_blocking(move || load_research_graph(&data_root, &research_root))
            .await
            .map_err(|_| {
                error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "research_catalog_unreadable",
                    "Cannot read research catalog",
                )
            })??;

    let matched_slots: Vec<Slot> = graph
        .by_slot
        .iter()
        .filter(|(_slot, (env, _, _))| {
            if let Some(ref k) = q.kind
                && &env.object_ref.kind != k
            {
                return false;
            }
            if let Some(cat) = q.category
                && env.category != cat
            {
                return false;
            }
            if let Some(ref id) = q.id
                && &env.object_ref.id != id
            {
                return false;
            }
            if let Some(ref qs) = q.quality_status
                && &env.quality_status != qs
            {
                return false;
            }
            if let Some(ref rs) = q.review_state
                && &env.review_state != rs
            {
                return false;
            }
            if let Some(ref vp) = q.visibility_partition
                && &env.visibility_partition != vp
            {
                return false;
            }
            if let Some(ref inst) = q.instrument {
                let upper = inst.to_ascii_uppercase();
                let lower = inst.to_ascii_lowercase();
                let in_list = env.instruments.iter().any(|i| i == &upper);
                let in_slug = env.object_ref.id.split('/').any(|seg| seg == lower);
                if !in_list && !in_slug {
                    return false;
                }
            }
            if let Some(ref topic) = q.topic
                && !env.topics.iter().any(|t| t == topic)
            {
                return false;
            }
            if q.start_ns.is_some() || q.end_ns.is_some() {
                let obj_start = env.window_start_ns.unwrap_or(env.as_of_ns);
                let obj_end = env.window_end_ns.unwrap_or(env.as_of_ns);
                if q.start_ns.is_some_and(|s| obj_end < s) {
                    return false;
                }
                if q.end_ns.is_some_and(|e| obj_start > e) {
                    return false;
                }
            }
            true
        })
        .map(|(slot, _)| slot.clone())
        .collect();

    let total = matched_slots.len();
    let page_items: Vec<ResearchCatalogItem> = matched_slots
        .into_iter()
        .skip(offset)
        .take(limit)
        .filter_map(|slot| graph.item_for_slot(&slot))
        .collect();
    let next_cursor = (offset + limit < total).then(|| format!("offset:{}", offset + limit));

    Ok(Json(ResearchCatalogPage {
        schema_version: "object-catalog.v1".to_owned(),
        active_release_id: graph.active_release_id,
        manifest_digest: graph.manifest_digest,
        lineage_digest: graph.lineage_digest,
        total: total as u64,
        items: page_items,
        next_cursor,
    }))
}

#[derive(Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub struct ResearchLineageQuery {
    pub kind: String,
    pub id: String,
    pub version: String,
    pub digest: Option<String>,
    pub transitive: Option<bool>,
    pub cursor: Option<String>,
    #[param(minimum = 1, maximum = 200)]
    pub limit: Option<u16>,
}

#[derive(Clone, Debug, Serialize, ToSchema)]
pub struct ResearchLineageNeighbor {
    pub object_ref: ResearchObjectRef,
    pub distance: u32,
    pub relation: String,
    pub tainted_license: bool,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub envelope: Option<ResearchEnvelopeView>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub metadata: Option<ResearchArtifactMetadata>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub combination_weight: Option<ResearchDecimalText>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub gap_count: Option<u64>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub deflated_score: Option<ResearchDecimalText>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub validation_score: Option<ResearchDecimalText>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub primary_metric: Option<String>,
}

#[derive(Clone, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, ToSchema)]
pub struct ResearchLineageEdge {
    pub edge_type: String,
    pub from: ResearchObjectRef,
    pub to: ResearchObjectRef,
}

#[derive(Clone, Debug, Serialize, ToSchema)]
pub struct ResearchLineageIntegrity {
    pub dangling_refs_count: u32,
    pub has_cycles: bool,
    pub holdout_leak_detected: bool,
    pub license_tainted: bool,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct ResearchLineageResponse {
    pub schema_version: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lineage_digest: Option<String>,
    pub root: ResearchCatalogItem,
    pub forward_dependencies: Vec<ResearchLineageNeighbor>,
    pub reverse_consumers: Vec<ResearchLineageNeighbor>,
    pub edges: Vec<ResearchLineageEdge>,
    pub integrity: ResearchLineageIntegrity,
    pub total_edges: u64,
    pub next_cursor: Option<String>,
}

#[utoipa::path(
    get,
    path = "/api/v1/research/lineage",
    operation_id = "research_lineage",
    params(ResearchLineageQuery),
    responses(
        (status = 200, body = ResearchLineageResponse),
        (status = 400, body = ErrorBody),
        (status = 404, body = ErrorBody),
        (status = 409, body = ErrorBody),
        (status = 500, body = ErrorBody)
    )
)]
pub(crate) async fn research_lineage(
    State(app): State<AppState>,
    query: Result<Query<ResearchLineageQuery>, QueryRejection>,
) -> Result<Json<ResearchLineageResponse>, ApiError> {
    let invalid_q = || {
        error(
            StatusCode::BAD_REQUEST,
            "invalid_research_lineage_query",
            "Invalid research lineage object reference or pagination",
        )
    };
    let Query(q) = query.map_err(|_| invalid_q())?;
    if is_mutable_version_alias(&q.version) {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "mutable_version_forbidden",
            "Pinned ObjectRef version is required; mutable aliases such as 'latest' are forbidden",
        ));
    }
    let limit = usize::from(q.limit.unwrap_or(DEFAULT_CATALOG_LIMIT));
    let Some(offset) = parse_offset_cursor(q.cursor.as_deref()) else {
        return Err(invalid_q());
    };
    if !(1..=usize::from(MAX_CATALOG_LIMIT)).contains(&limit)
        || category_for_kind(&q.kind).is_none()
        || !valid_object_id(&q.id)
        || !valid_pinned_version(&q.version)
        || q.digest
            .as_deref()
            .is_some_and(|d| !PREFIXED_SHA256_RE.is_match(d))
    {
        return Err(invalid_q());
    }

    let data_root = app.data_root.clone();
    let research_root = app.research_root.clone();
    let graph =
        tokio::task::spawn_blocking(move || load_research_graph(&data_root, &research_root))
            .await
            .map_err(|_| {
                error(
                    StatusCode::INTERNAL_SERVER_ERROR,
                    "research_catalog_unreadable",
                    "Cannot read research lineage index",
                )
            })??;

    let root_slot = (q.kind.clone(), q.id.clone(), q.version.clone());
    let Some(root_item) = graph.item_for_slot(&root_slot) else {
        return Err(error(
            StatusCode::NOT_FOUND,
            "research_object_not_found",
            "Requested ObjectRef is not registered in the catalog",
        ));
    };
    if let Some(ref expected_digest) = q.digest
        && &root_item.envelope.object_ref.digest != expected_digest
    {
        return Err(error(
            StatusCode::CONFLICT,
            "object_ref_digest_mismatch",
            "Registered ObjectRef digest does not match requested digest",
        ));
    }

    let transitive = q.transitive.unwrap_or(true);
    let now_ns = Utc::now().timestamp_nanos_opt().unwrap_or(0);
    let tainted_slots = graph.tainted_license_slots(now_ns);
    let mut edge_set: BTreeSet<ResearchLineageEdge> = BTreeSet::new();

    // Traverse forward dependencies (BFS)
    let mut forward_neighbors: Vec<ResearchLineageNeighbor> = Vec::new();
    {
        let mut visited = BTreeSet::from([root_item.envelope.object_ref.clone()]);
        let mut queue: VecDeque<(ResearchObjectRef, ResearchObjectRef, u32)> = VecDeque::new();
        for dep in &root_item.dependencies {
            queue.push_back((root_item.envelope.object_ref.clone(), dep.clone(), 1));
        }
        while let Some((from_ref, cur_ref, dist)) = queue.pop_front() {
            edge_set.insert(ResearchLineageEdge {
                edge_type: "depends_on".to_owned(),
                from: from_ref.clone(),
                to: cur_ref.clone(),
            });
            let cur_slot = cur_ref.slot();
            if !visited.insert(cur_ref.clone()) {
                continue;
            }
            let target_entry = graph
                .by_slot
                .get(&cur_slot)
                .filter(|(env, _, _)| env.object_ref.digest == cur_ref.digest);
            forward_neighbors.push(graph.neighbor(
                &cur_ref,
                &from_ref,
                dist,
                "depends_on",
                tainted_slots.contains(&cur_slot),
            ));
            if transitive && let Some((_env, next_deps, _)) = target_entry {
                for next_dep in next_deps {
                    queue.push_back((cur_ref.clone(), next_dep.clone(), dist.saturating_add(1)));
                }
            }
        }
    }
    forward_neighbors.sort_by(|a, b| {
        a.distance
            .cmp(&b.distance)
            .then_with(|| a.object_ref.cmp(&b.object_ref))
    });

    // Traverse reverse consumers (BFS)
    let mut reverse_neighbors: Vec<ResearchLineageNeighbor> = Vec::new();
    {
        let mut visited = BTreeSet::from([root_item.envelope.object_ref.clone()]);
        let mut queue: VecDeque<(ResearchObjectRef, ResearchObjectRef, u32)> = VecDeque::new();
        for consumer in &root_item.consumers {
            queue.push_back((root_item.envelope.object_ref.clone(), consumer.clone(), 1));
        }
        while let Some((upstream_ref, consumer_ref, dist)) = queue.pop_front() {
            let consumer_slot = consumer_ref.slot();
            let is_direct_output = graph
                .by_slot
                .get(&upstream_ref.slot())
                .is_some_and(|(_, _, outs)| outs.contains(&consumer_ref));
            let edge_type = if is_direct_output {
                "produces"
            } else {
                "depends_on"
            };
            let (edge_from, edge_to) = if is_direct_output {
                (upstream_ref.clone(), consumer_ref.clone())
            } else {
                (consumer_ref.clone(), upstream_ref.clone())
            };
            edge_set.insert(ResearchLineageEdge {
                edge_type: edge_type.to_owned(),
                from: edge_from,
                to: edge_to,
            });
            if !visited.insert(consumer_ref.clone()) {
                continue;
            }
            let target_entry = graph
                .by_slot
                .get(&consumer_slot)
                .filter(|(env, _, _)| env.object_ref.digest == consumer_ref.digest);
            reverse_neighbors.push(graph.neighbor(
                &consumer_ref,
                &upstream_ref,
                dist,
                if is_direct_output {
                    "produced_output"
                } else {
                    "consumed_by"
                },
                tainted_slots.contains(&consumer_slot),
            ));
            if transitive
                && target_entry.is_some()
                && let Some(next_consumers) = graph.reverse_consumers.get(&consumer_slot)
            {
                for nc in next_consumers {
                    queue.push_back((consumer_ref.clone(), nc.clone(), dist.saturating_add(1)));
                }
            }
        }
    }
    reverse_neighbors.sort_by(|a, b| {
        a.distance
            .cmp(&b.distance)
            .then_with(|| a.object_ref.cmp(&b.object_ref))
    });

    let all_edges: Vec<ResearchLineageEdge> = edge_set.into_iter().collect();
    let total_edges = all_edges.len();
    let paged_edges: Vec<ResearchLineageEdge> =
        all_edges.into_iter().skip(offset).take(limit).collect();
    let next_cursor = (offset + limit < total_edges).then(|| format!("offset:{}", offset + limit));

    let integrity = ResearchLineageIntegrity {
        dangling_refs_count: graph.dangling_refs_count(),
        has_cycles: graph.has_cycles(),
        holdout_leak_detected: graph.holdout_leak_detected(),
        license_tainted: tainted_slots.contains(&root_slot),
    };

    Ok(Json(ResearchLineageResponse {
        schema_version: "lineage-index.v1".to_owned(),
        lineage_digest: graph.lineage_digest,
        root: root_item,
        forward_dependencies: forward_neighbors,
        reverse_consumers: reverse_neighbors,
        edges: paged_edges,
        integrity,
        total_edges: total_edges as u64,
        next_cursor,
    }))
}

// ============================================================================
// 3. Read-Only Colab & 24h Research Node Compute Capacity
//    (`GET /api/v1/research/capacity`)
// ============================================================================

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum CapacitySnapshotState {
    Unconfigured,
    Current,
    Stale,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum DispatcherStatus {
    Unconfigured,
    Waiting,
    Starting,
    Running,
    Recovering,
    Attention,
    Retrying,
    Disabled,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, ToSchema)]
pub enum GpuTierName {
    T4,
    L4,
    A100,
    H100,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum ResearchNodeState {
    Offline,
    WaitingGrant,
    ReadyIdle,
    Running,
    Degraded,
    Error,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum NodeVerificationMode {
    HardwareVerified,
    SimulatedVerification,
}

#[derive(Clone, Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ColabDispatcherCapacityView {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub active_plans: Vec<ActivePlanBinding>,
    pub status: DispatcherStatus,
    pub active_colab_sessions: u32,
    pub max_colab_sessions: u32,
    pub available_tiers: Vec<GpuTierName>,
    pub remaining_daily_cu: Option<ResearchDecimalText>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub last_orphan_reap_at: Option<DateTime<Utc>>,
    pub reaped_orphans: u64,
    pub low_cu_alert: bool,
    pub online_research_nodes: u32,
}

impl ColabDispatcherCapacityView {
    fn unconfigured() -> Self {
        Self {
            status: DispatcherStatus::Unconfigured,
            active_plans: Vec::new(),
            active_colab_sessions: 0,
            max_colab_sessions: 0,
            available_tiers: Vec::new(),
            remaining_daily_cu: None,
            last_orphan_reap_at: None,
            reaped_orphans: 0,
            low_cu_alert: false,
            online_research_nodes: 0,
        }
    }
}

#[derive(Clone, Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ResearchNodeCapacityView {
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub active_plans: Vec<ActivePlanBinding>,
    pub node_id: String,
    pub state: ResearchNodeState,
    pub gpu_model: Option<String>,
    pub gpu_tier: String,
    pub vram_mb: u64,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub free_vram_mb: Option<u64>,
    pub cuda_version: Option<String>,
    pub verification_mode: NodeVerificationMode,
    pub verified_at: DateTime<Utc>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub expires_at: Option<DateTime<Utc>>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct ResearchCapacityResponse {
    pub state: CapacitySnapshotState,
    pub observed_at: Option<DateTime<Utc>>,
    pub dispatcher: ColabDispatcherCapacityView,
    pub nodes: Vec<ResearchNodeCapacityView>,
}

#[derive(Deserialize)]
struct RawCapacityFile {
    #[serde(default)]
    active_plans: Vec<ActivePlanBinding>,
    #[serde(default)]
    observed_at: Option<DateTime<Utc>>,
    #[serde(default)]
    status: Option<DispatcherStatus>,
    #[serde(default)]
    active_colab_sessions: Option<u32>,
    #[serde(default)]
    max_colab_sessions: Option<u32>,
    #[serde(default)]
    available_tiers: Option<Vec<GpuTierName>>,
    #[serde(default)]
    remaining_daily_cu: Option<ResearchDecimalText>,
    #[serde(default)]
    last_orphan_reap_at: Option<DateTime<Utc>>,
    #[serde(default)]
    reaped_orphans: Option<u64>,
    #[serde(default)]
    low_cu_alert: Option<bool>,
    #[serde(default)]
    online_research_nodes: Option<u32>,
    #[serde(default)]
    dispatcher: Option<RawDispatcherBlock>,
    #[serde(default)]
    nodes: Option<Vec<serde_json::Value>>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct RawDispatcherBlock {
    #[serde(default)]
    active_plans: Vec<ActivePlanBinding>,
    status: DispatcherStatus,
    active_colab_sessions: u32,
    max_colab_sessions: u32,
    #[serde(default)]
    available_tiers: Vec<GpuTierName>,
    #[serde(default)]
    remaining_daily_cu: Option<ResearchDecimalText>,
    #[serde(default)]
    last_orphan_reap_at: Option<DateTime<Utc>>,
    #[serde(default)]
    reaped_orphans: u64,
    #[serde(default)]
    low_cu_alert: bool,
    #[serde(default)]
    online_research_nodes: Option<u32>,
}

fn parse_node_entry(
    raw: &serde_json::Value,
    now: DateTime<Utc>,
) -> Result<ResearchNodeCapacityView, ()> {
    let min_dt = DateTime::<Utc>::from_timestamp(MIN_EPOCH_SECS, 0).ok_or(())?;
    let max_obs = now + Duration::seconds(5);

    // Support both gpu-capability-manifest.v1 (from gpu_capabilities.py) and direct node summary JSON!
    if raw.get("schema").and_then(serde_json::Value::as_str) == Some("gpu-capability-manifest.v1") {
        let node_id = raw
            .get("node_id")
            .and_then(serde_json::Value::as_str)
            .ok_or(())?;
        if !SOURCE_SLUG_RE.is_match(node_id) {
            return Err(());
        }
        let state: ResearchNodeState =
            serde_json::from_value(raw.get("status").cloned().ok_or(())?).map_err(|_| ())?;
        let verification_mode: NodeVerificationMode =
            serde_json::from_value(raw.get("verification_mode").cloned().ok_or(())?)
                .map_err(|_| ())?;
        let simulated = raw
            .get("simulated")
            .and_then(serde_json::Value::as_bool)
            .ok_or(())?;
        let gpu_present = raw
            .get("gpu_present")
            .and_then(serde_json::Value::as_bool)
            .ok_or(())?;
        if (simulated || !gpu_present)
            && verification_mode == NodeVerificationMode::HardwareVerified
        {
            return Err(());
        }
        let gpu_tier = raw
            .get("gpu_tier")
            .and_then(serde_json::Value::as_str)
            .unwrap_or("NONE")
            .to_owned();
        if !matches!(
            gpu_tier.as_str(),
            "T4" | "L4" | "A100" | "H100" | "OTHER_GPU" | "NONE"
        ) {
            return Err(());
        }
        let devices = raw
            .get("gpu_devices")
            .and_then(serde_json::Value::as_array)
            .ok_or(())?;
        if gpu_present != (!devices.is_empty()) {
            return Err(());
        }
        // Python's infer_gpu_tier selects the first maximum by total VRAM.
        // Rust's max_by_key returns the last maximum, so iterate backwards.
        let primary = devices.iter().rev().max_by_key(|device| {
            device
                .get("total_vram_mb")
                .and_then(serde_json::Value::as_u64)
        });
        let (gpu_model, vram_mb, free_vram_mb) = if let Some(first) = primary {
            let model = first
                .get("model_name")
                .and_then(serde_json::Value::as_str)
                .filter(|s| !s.trim().is_empty())
                .ok_or(())?
                .to_owned();
            let total_mb = first
                .get("total_vram_mb")
                .and_then(serde_json::Value::as_u64)
                .filter(|&v| v > 0 && v <= MAX_SAFE_INT)
                .ok_or(())?;
            let free_mb = first
                .get("free_vram_mb")
                .and_then(serde_json::Value::as_u64)
                .filter(|&f| f <= total_mb);
            (Some(model), total_mb, free_mb)
        } else {
            (None, 0, None)
        };
        let probed_secs = raw
            .get("probed_at")
            .and_then(serde_json::Value::as_i64)
            .ok_or(())?;
        let verified_at = DateTime::<Utc>::from_timestamp(probed_secs, 0).ok_or(())?;
        if verified_at < min_dt || verified_at > max_obs {
            return Err(());
        }
        let expires_at = raw.get("expires_at").and_then(|v| {
            if v.is_null() {
                None
            } else if let Some(secs) = v.as_i64() {
                DateTime::<Utc>::from_timestamp(secs, 0)
            } else {
                serde_json::from_value::<DateTime<Utc>>(v.clone()).ok()
            }
        });
        let cuda_version = raw
            .get("cuda_runtime_version")
            .and_then(serde_json::Value::as_str)
            .map(str::to_owned);
        return Ok(ResearchNodeCapacityView {
            active_plans: Vec::new(),
            node_id: node_id.to_owned(),
            state,
            gpu_model,
            gpu_tier,
            vram_mb,
            free_vram_mb,
            cuda_version,
            verification_mode,
            verified_at,
            expires_at,
        });
    }

    let simulated = raw
        .get("simulated")
        .and_then(serde_json::Value::as_bool)
        .unwrap_or(false);
    let mut copy = raw.clone();
    if let Some(obj) = copy.as_object_mut() {
        obj.remove("simulated");
        if !obj.contains_key("gpu_tier") {
            let inferred = obj
                .get("gpu_model")
                .and_then(serde_json::Value::as_str)
                .map(|m| {
                    let up = m.to_ascii_uppercase();
                    if up.contains("H100") {
                        "H100"
                    } else if up.contains("A100") {
                        "A100"
                    } else if up.contains("L4") && !up.contains("L40") {
                        "L4"
                    } else if up.contains("T4") {
                        "T4"
                    } else {
                        "OTHER_GPU"
                    }
                })
                .unwrap_or("NONE");
            obj.insert(
                "gpu_tier".into(),
                serde_json::Value::String(inferred.into()),
            );
        }
    }
    let view: ResearchNodeCapacityView = serde_json::from_value(copy).map_err(|_| ())?;
    if !SOURCE_SLUG_RE.is_match(&view.node_id)
        || view.vram_mb > MAX_SAFE_INT
        || view.free_vram_mb.is_some_and(|f| f > view.vram_mb)
        || view.verified_at < min_dt
        || view.verified_at > max_obs
        || !matches!(
            view.gpu_tier.as_str(),
            "T4" | "L4" | "A100" | "H100" | "OTHER_GPU" | "NONE"
        )
    {
        return Err(());
    }
    if (simulated || view.vram_mb == 0 || view.gpu_model.is_none())
        && view.verification_mode == NodeVerificationMode::HardwareVerified
    {
        return Err(());
    }
    Ok(view)
}

pub(crate) fn load_capacity_snapshot(
    data_root: &Path,
    research_root: &Path,
    now: DateTime<Utc>,
) -> Result<ResearchCapacityResponse, ApiError> {
    let invalid_err = || {
        error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "research_capacity_invalid",
            "Invalid research compute capacity snapshot",
        )
    };
    let unreadable_err = || {
        error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "research_capacity_unreadable",
            "Cannot read research compute capacity snapshot",
        )
    };

    let mut found_bytes: Option<Vec<u8>> = None;
    let mut found_root: Option<&Path> = None;
    let explicit = std::env::var_os(runtime::ROOT_ENV).is_some();
    let projection = runtime::location(research_root).ok_or_else(invalid_err)?;
    // With an explicitly isolated controller, never silently fall back to
    // the last observation of a different installation.
    let sources = [
        (
            projection.as_path(),
            Path::new("capacity/dispatcher.v1.json"),
        ),
        (research_root, Path::new("colab_dispatcher_status.json")),
        (research_root, Path::new("research_dispatcher.json")),
        (
            data_root,
            Path::new("finance-state/research-capacity/dispatcher.v1.json"),
        ),
    ];
    for (root, rel) in sources
        .into_iter()
        .take(if explicit { 1 } else { sources.len() })
    {
        if explicit {
            use std::os::unix::fs::MetadataExt;
            let Some(_dir) = read_store::private_directory(root, Path::new("capacity"), false)
                .map_err(|_| unreadable_err())?
            else {
                break;
            };
            let Some(file) = read_store::open_file(root, rel).map_err(|_| unreadable_err())? else {
                break;
            };
            let meta = file.metadata().map_err(|_| unreadable_err())?;
            if meta.uid() != rustix::process::geteuid().as_raw()
                || meta.mode() & 0o077 != 0
                || meta.nlink() != 1
                || meta.len() > MAX_CAPACITY_BYTES
            {
                return Err(invalid_err());
            }
            let mut bytes = Vec::new();
            file.take(MAX_CAPACITY_BYTES + 1)
                .read_to_end(&mut bytes)
                .map_err(|_| unreadable_err())?;
            if bytes.len() as u64 > MAX_CAPACITY_BYTES {
                return Err(invalid_err());
            }
            found_bytes = Some(bytes);
            break;
        }
        match read_bounded_file(root, rel, MAX_CAPACITY_BYTES) {
            Ok(Some(bytes)) => {
                found_bytes = Some(bytes);
                found_root = Some(root);
                break;
            }
            Ok(None) => continue,
            Err(e) if e.kind() == io::ErrorKind::InvalidData => return Err(invalid_err()),
            Err(_) => return Err(unreadable_err()),
        }
    }

    let mut extra_nodes_bytes: Option<Vec<u8>> = None;
    for (root, rel) in [
        (
            found_root.unwrap_or(research_root),
            Path::new("capacity/nodes.v1.json"),
        ),
        (research_root, Path::new("gpu-capability-manifest.v1.json")),
        (
            data_root,
            Path::new("finance-state/research-capacity/nodes.v1.json"),
        ),
    ] {
        match read_bounded_file(root, rel, MAX_CAPACITY_BYTES) {
            Ok(Some(bytes)) => {
                extra_nodes_bytes = Some(bytes);
                break;
            }
            Ok(None) => continue,
            Err(e) if e.kind() == io::ErrorKind::InvalidData => return Err(invalid_err()),
            Err(_) => return Err(unreadable_err()),
        }
    }

    if found_bytes.is_none() && extra_nodes_bytes.is_none() {
        return Ok(ResearchCapacityResponse {
            state: CapacitySnapshotState::Unconfigured,
            observed_at: None,
            dispatcher: ColabDispatcherCapacityView::unconfigured(),
            nodes: Vec::new(),
        });
    }

    let min_dt = DateTime::<Utc>::from_timestamp(MIN_EPOCH_SECS, 0).unwrap();
    let max_obs = now + Duration::seconds(5);

    let mut raw_nodes: Vec<serde_json::Value> = Vec::new();
    let (
        observed_at,
        disp_status,
        mut active_plans,
        active_sessions,
        max_sessions,
        mut tiers,
        remaining_cu,
        reap_at,
        reaped_orphans,
        low_cu_alert,
        declared_online,
    ) = if let Some(bytes) = found_bytes {
        let parsed: RawCapacityFile = serde_json::from_slice(&bytes).map_err(|_| invalid_err())?;
        if let Some(n_list) = parsed.nodes {
            raw_nodes.extend(n_list);
        }
        if let Some(d) = parsed.dispatcher {
            (
                parsed.observed_at,
                d.status,
                d.active_plans,
                d.active_colab_sessions,
                d.max_colab_sessions,
                d.available_tiers,
                d.remaining_daily_cu,
                d.last_orphan_reap_at,
                d.reaped_orphans,
                d.low_cu_alert,
                d.online_research_nodes,
            )
        } else {
            let st = parsed.status.ok_or_else(invalid_err)?;
            let act = parsed.active_colab_sessions.ok_or_else(invalid_err)?;
            let max_s = parsed.max_colab_sessions.ok_or_else(invalid_err)?;
            (
                parsed.observed_at,
                st,
                parsed.active_plans,
                act,
                max_s,
                parsed.available_tiers.unwrap_or_default(),
                parsed.remaining_daily_cu,
                parsed.last_orphan_reap_at,
                parsed.reaped_orphans.unwrap_or(0),
                parsed.low_cu_alert.unwrap_or(false),
                parsed.online_research_nodes,
            )
        }
    } else {
        (
            None,
            DispatcherStatus::Unconfigured,
            Vec::new(),
            0_u32,
            0_u32,
            Vec::new(),
            None,
            None,
            0_u64,
            false,
            None,
        )
    };

    if let Some(n_bytes) = extra_nodes_bytes {
        let n_val: serde_json::Value =
            serde_json::from_slice(&n_bytes).map_err(|_| invalid_err())?;
        if n_val.is_array() {
            raw_nodes.extend(n_val.as_array().unwrap().iter().cloned());
        } else if let Some(arr) = n_val.get("nodes").and_then(serde_json::Value::as_array) {
            raw_nodes.extend(arr.iter().cloned());
        } else if n_val.is_object() {
            raw_nodes.push(n_val);
        } else {
            return Err(invalid_err());
        }
    }

    if active_plans.len() > 1024
        || active_sessions > max_sessions
        || max_sessions > 1024
        || reaped_orphans > MAX_SAFE_INT
        || reap_at.is_some_and(|t| t < min_dt || t > max_obs)
        || observed_at.is_some_and(|t| t < min_dt || t > max_obs)
    {
        return Err(invalid_err());
    }
    if let Some(ref cu) = remaining_cu
        && cu.negative()
    {
        return Err(invalid_err());
    }
    tiers.sort();
    tiers.dedup();

    let mut nodes_by_id: BTreeMap<String, ResearchNodeCapacityView> = BTreeMap::new();
    for raw_node in &raw_nodes {
        let mut node = parse_node_entry(raw_node, now).map_err(|_| invalid_err())?;
        if !display_text(&node.node_id, 64)
            || node
                .gpu_model
                .as_ref()
                .is_some_and(|m| !display_text(m, 96))
            || node
                .cuda_version
                .as_ref()
                .is_some_and(|m| !display_text(m, 48))
            || node.active_plans.len() > 1024
        {
            return Err(invalid_err());
        }
        if node.state == ResearchNodeState::Running
            && node.verification_mode == NodeVerificationMode::HardwareVerified
            && node.expires_at.is_some_and(|e| e > now)
            && now - node.verified_at <= Duration::seconds(runtime::STALE_AFTER)
        {
            node.active_plans
                .retain(|b| b.active_venue_tier == node.gpu_tier);
            runtime::retain_current(
                &projection,
                &mut node.active_plans,
                Some(&node.node_id),
                now.timestamp(),
                observed_at.map(|t| t.timestamp()),
            );
        } else {
            node.active_plans.clear();
        }
        if nodes_by_id.insert(node.node_id.clone(), node).is_some() {
            return Err(invalid_err());
        }
    }
    let nodes: Vec<ResearchNodeCapacityView> = nodes_by_id.into_values().collect();
    if nodes.len() > 1024 {
        return Err(invalid_err());
    }

    let computed_online = nodes
        .iter()
        .filter(|n| {
            matches!(
                n.state,
                ResearchNodeState::ReadyIdle
                    | ResearchNodeState::Running
                    | ResearchNodeState::Degraded
            ) && n.expires_at.is_none_or(|exp| exp > now)
        })
        .count() as u32;
    let online_research_nodes = if nodes.is_empty() {
        let decl = declared_online.unwrap_or(0);
        if decl > 1024 {
            return Err(invalid_err());
        }
        decl
    } else {
        computed_online
    };

    let effective_observed = observed_at
        .or(reap_at)
        .or_else(|| nodes.iter().map(|n| n.verified_at).max());
    let snap_state = match effective_observed {
        Some(ts) if now - ts > Duration::seconds(300) => CapacitySnapshotState::Stale,
        Some(_) => CapacitySnapshotState::Current,
        None if disp_status == DispatcherStatus::Unconfigured && nodes.is_empty() => {
            CapacitySnapshotState::Unconfigured
        }
        None => CapacitySnapshotState::Current,
    };

    if snap_state == CapacitySnapshotState::Current
        && matches!(
            disp_status,
            DispatcherStatus::Running | DispatcherStatus::Attention
        )
        && active_sessions > 0
    {
        runtime::retain_current(
            &projection,
            &mut active_plans,
            None,
            now.timestamp(),
            observed_at.map(|t| t.timestamp()),
        );
        if active_plans
            .iter()
            .map(|b| u64::from(b.shard_count))
            .sum::<u64>()
            > u64::from(active_sessions)
        {
            active_plans.clear();
        }
    } else {
        active_plans.clear();
    }
    Ok(ResearchCapacityResponse {
        state: snap_state,
        observed_at: effective_observed,
        dispatcher: ColabDispatcherCapacityView {
            status: disp_status,
            active_plans,
            active_colab_sessions: active_sessions,
            max_colab_sessions: max_sessions,
            available_tiers: tiers,
            remaining_daily_cu: remaining_cu,
            last_orphan_reap_at: reap_at,
            reaped_orphans,
            low_cu_alert,
            online_research_nodes,
        },
        nodes,
    })
}

#[utoipa::path(
    get,
    path = "/api/v1/research/capacity",
    operation_id = "research_capacity",
    responses(
        (status = 200, body = ResearchCapacityResponse),
        (status = 400, body = ErrorBody),
        (status = 500, body = ErrorBody)
    )
)]
pub(crate) async fn research_capacity(
    State(app): State<AppState>,
    RawQuery(raw_query): RawQuery,
) -> Result<Json<ResearchCapacityResponse>, ApiError> {
    if raw_query.is_some() {
        return Err(error(
            StatusCode::BAD_REQUEST,
            "invalid_capacity_query",
            "This endpoint accepts no query parameters",
        ));
    }
    let data_root = app.data_root.clone();
    let research_root = app.research_root.clone();
    let now = Utc::now();
    let res = tokio::task::spawn_blocking(move || {
        load_capacity_snapshot(&data_root, &research_root, now)
    })
    .await
    .map_err(|_| {
        error(
            StatusCode::INTERNAL_SERVER_ERROR,
            "research_capacity_unreadable",
            "Cannot read research compute capacity snapshot",
        )
    })??;
    Ok(Json(res))
}

pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .route(
            "/api/v1/factors/correlations",
            get(correlations::factor_correlations),
        )
        .route("/api/v1/research/catalog", get(research_catalog))
        .route("/api/v1/research/lineage", get(research_lineage))
        .route("/api/v1/research/capacity", get(research_capacity))
}
