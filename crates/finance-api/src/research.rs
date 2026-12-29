use crate::{ApiError, AppState, ErrorBody, error};
use axum::{Json, extract::State, http::StatusCode};
use chrono::{Datelike, NaiveDate};
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs,
    io::{self, Read},
    path::{Path, PathBuf},
};
use utoipa::ToSchema;

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct Dataset {
    pub instrument: String,
    pub asset_type: String,
    pub source: String,
    pub source_sha256: String,
    pub data_kind: String,
    pub calendar: String,
    pub first_session: NaiveDate,
    pub last_session: NaiveDate,
    pub observations: u32,
    pub price_basis: String,
    pub corporate_actions: String,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct DatasetList {
    pub items: Vec<Dataset>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct Metrics {
    /// Percent, exact decimal text.
    pub return_pct: String,
    /// Positive peak-to-trough percent, exact decimal text.
    pub max_drawdown_pct: String,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct WindowMetrics {
    pub return_pct: String,
    pub max_drawdown_pct: String,
    pub cagr_pct: Option<String>,
    pub sharpe: Option<String>,
    pub volatility_pct: Option<String>,
    pub turnover_pct: Option<String>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum Coverage {
    Full,
    Insufficient,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct Window {
    /// Window identifier (50y, 10y, 5y, longest_sample).
    #[serde(skip_serializing_if = "Option::is_none")]
    pub window: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub label: Option<String>,
    pub requested_years: Option<u8>,
    pub requested_start: Option<NaiveDate>,
    pub actual_start: Option<NaiveDate>,
    pub actual_end: Option<NaiveDate>,
    pub actual_years: Option<String>,
    /// First supported date counted in the calendar totals.
    pub calendar_start: Option<NaiveDate>,
    /// Upper date bound used for the calendar totals.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub calendar_end: Option<NaiveDate>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub observations: Option<u32>,
    pub expected_sessions: Option<u32>,
    pub missing_sessions: Option<u32>,
    pub missing_pct: Option<String>,
    pub coverage: Coverage,
    /// Reason reported when the calendar cannot cover the requested dates.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub coverage_reason: Option<String>,
    /// Calendar name, attempted dates, and construction error when unavailable.
    #[serde(skip_serializing_if = "Option::is_none")]
    pub calendar_diagnostic: Option<String>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub rf_source: Option<String>,
    pub metrics: Option<WindowMetrics>,
}

#[cfg(test)]
mod tests {
    use super::{Window, immutable_lineage, instrument_valid, tradable_instrument};
    use serde_json::{Value, from_value, json, to_value};

    #[test]
    fn lineage_and_equity_checks_match_whole_tokens() {
        for label in [
            "feed:latest",
            "series#Current",
            "bars@LATEST",
            "x/current/v1",
            "data+LATEST%2F",
            "YFiNaNcE Daily",
        ] {
            assert!(!immutable_lineage(label), "{label}");
        }
        for label in [
            "CurrentCapital",
            "archive2024/Latest2",
            "Recurrent V2",
            "XSPX",
        ] {
            assert!(immutable_lineage(label), "{label}");
        }
        for symbol in crate::radar::REFERENCE_INDEX_ROOTS {
            let id = format!("{symbol}.XNYS");
            assert!(instrument_valid(&id)); // Archived review still accepts the old identifier.
            assert!(!tradable_instrument(&id));
            assert!(tradable_instrument(&format!("{symbol}A.XNYS")));
        }
    }

    #[test]
    fn dated_names_cannot_become_equity_jobs() {
        for name in [
            "ES-20270319",
            "HG-202702",
            "6J-20270319",
            "ALT-20270930",
            "VX-WEEK",
            "INDU",
        ] {
            let symbol = format!("{name}.XNYS");
            assert!(!tradable_instrument(&symbol), "{symbol}");
        }
        assert!(tradable_instrument("BRK-B.XNYS"));
    }

    #[test]
    fn window_json_supports_existing_jobs_and_new_decimal_metrics() {
        let previous = json!({
            "requested_years": 50,
            "requested_start": "1976-11-20",
            "actual_start": "2026-11-18",
            "actual_end": "2026-11-20",
            "actual_years": "0.0055",
            "calendar_start": "1976-11-20",
            "expected_sessions": 12604,
            "missing_sessions": 12601,
            "missing_pct": "99.9762",
            "coverage": "insufficient",
            "metrics": null
        });
        let legacy: Window = from_value(previous.clone()).unwrap();
        assert_eq!(to_value(legacy).unwrap(), previous);

        let mut longest = previous;
        longest["window"] = json!("longest_sample");
        longest["label"] = json!("longest_sample");
        longest["requested_years"] = Value::Null;
        longest["requested_start"] = json!("2026-11-18");
        longest["calendar_start"] = json!("2026-11-18");
        longest["observations"] = json!(3);
        longest["expected_sessions"] = json!(3);
        longest["missing_sessions"] = json!(0);
        longest["missing_pct"] = json!("0.0000");
        longest["coverage"] = json!("full");
        longest["rf_source"] = json!("rf=0");
        longest["metrics"] = json!({
            "return_pct": "1.2345",
            "max_drawdown_pct": "0.0000",
            "cagr_pct": "12.3456",
            "sharpe": "1.0000",
            "volatility_pct": "4.4321",
            "turnover_pct": null
        });
        let current: Window = from_value(longest.clone()).unwrap();
        assert_eq!(to_value(current).unwrap(), longest);
    }

    #[test]
    fn window_json_preserves_partial_calendar_bounds() {
        let report = json!({
            "requested_start": "1974-06-05",
            "calendar_start": "1990-12-03",
            "calendar_end": "2024-06-05",
            "expected_sessions": 8200,
            "missing_sessions": 5700,
            "coverage": "insufficient",
            "coverage_reason": "calendar_out_of_range",
            "metrics": null
        });
        let data: Window = from_value(report).unwrap();
        let serialized = to_value(data).unwrap();
        assert_eq!(serialized["calendar_start"], "1990-12-03");
        assert_eq!(serialized["calendar_end"], "2024-06-05");
        assert_eq!(serialized["coverage_reason"], "calendar_out_of_range");
        assert_eq!(serialized["metrics"], Value::Null);
    }

    #[test]
    fn window_json_preserves_unavailable_calendar_diagnostic_and_unknown_counts() {
        let report = json!({
            "window": "50y",
            "calendar_diagnostic": "XTAE 1976-01-16 to 2026-01-16: ValueError: Special dates are not sessions.",
            "coverage_reason": "calendar_unavailable",
            "coverage": "insufficient",
            "expected_sessions": null,
            "missing_sessions": null
        });
        let data: Window = from_value(report.clone()).unwrap();
        let serialized = to_value(data).unwrap();
        assert_eq!(
            serialized["calendar_diagnostic"],
            report["calendar_diagnostic"]
        );
        assert_eq!(serialized["coverage_reason"], "calendar_unavailable");
        assert_eq!(serialized["expected_sessions"], Value::Null);
        assert_eq!(serialized["missing_sessions"], Value::Null);
        assert_eq!(serialized["metrics"], Value::Null);
    }
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct Fill {
    pub order_id: String,
    pub signal_session: NaiveDate,
    pub execution_session: NaiveDate,
    pub executed_at: chrono::DateTime<chrono::Utc>,
    pub side: String,
    pub shares: u32,
    pub price: String,
    pub commission: String,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct BlockedOrder {
    pub signal_session: NaiveDate,
    pub execution_session: NaiveDate,
    pub bar_volume: String,
    pub requested_shares: u32,
    pub reason: String,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct ExecutionAudit {
    pub fills: u32,
    pub zero_volume_bars: u32,
    pub blocked_zero_volume: u32,
    pub blocked_insufficient_volume: u32,
    pub blocked_insufficient_cash: u32,
    pub recent_fills: Vec<Fill>,
    pub recent_blocked: Vec<BlockedOrder>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
pub struct ResearchReport {
    pub dataset: Dataset,
    pub requested_start: NaiveDate,
    pub requested_end: NaiveDate,
    pub actual_start: NaiveDate,
    pub actual_end: NaiveDate,
    pub observations: u32,
    pub warmup_sessions: u32,
    pub performance_start: NaiveDate,
    pub initial_equity: String,
    pub ending_equity: String,
    pub commission_per_order: String,
    pub slippage_bps: u32,
    pub risk_free_rate: String,
    pub execution: String,
    pub metrics: Option<Metrics>,
    pub windows: Vec<Window>,
    pub audit: ExecutionAudit,
}

pub fn instrument_valid(id: &str) -> bool {
    let Some(symbol) = id.strip_suffix(".XNYS") else {
        return false;
    };
    let mut bytes = symbol.bytes();
    (1..=16).contains(&symbol.len())
        && bytes.next().is_some_and(|b| b.is_ascii_uppercase())
        && bytes.all(|b| b.is_ascii_uppercase() || b.is_ascii_digit() || b == b'-')
}

// Historical reviews validate identifier syntax only. A new job must also
// reject known reference indices mislabeled as XNYS equities.
pub(crate) fn tradable_instrument(id: &str) -> bool {
    let ticker = id.trim_end_matches(".XNYS");
    instrument_valid(id)
        && !crate::radar::is_reference_index(ticker)
        && !finance_ib::market::dated_candidate(ticker)
}

fn catalog_error(err: impl std::fmt::Display) -> ApiError {
    eprintln!("research catalog: {err}");
    error(
        StatusCode::INTERNAL_SERVER_ERROR,
        "catalog_error",
        "Cannot read research catalog",
    )
}

// Keep the public Dataset representation for historical reports. New jobs
// require private provenance, reviewed close availability and active rights.
#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
struct LocalLicense {
    license_id: String,
    derive_allowed: bool,
    display_allowed: bool,
    hosted_colab: bool,
    cross_device: bool,
    revoked: bool,
    revoked_reason: Option<String>,
    expires_at_ns: Option<i64>,
}

#[derive(Deserialize)]
struct Publication {
    #[serde(flatten)]
    dataset: Dataset,
    recorded_ns: i64,
    partition_sha256: String,
    availability: String,
    license: LocalLicense,
    #[serde(default)]
    review_bars_allowed: bool,
}

fn sha256_valid(digest: &str) -> bool {
    digest.len() == 64
        && digest
            .bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}

pub(crate) fn immutable_lineage(label: &str) -> bool {
    let label = label.to_ascii_lowercase();
    !label.contains("yahoo")
        && !label.contains("yfinance")
        && !label
            .split(|c: char| !c.is_ascii_alphanumeric())
            .any(|token| matches!(token, "current" | "latest"))
}

fn valid_source(label: &str) -> bool {
    (1..=120).contains(&label.len())
        && label.as_bytes()[0].is_ascii_alphanumeric()
        && label
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b" ._()/-".contains(&b))
        && immutable_lineage(label)
}

fn valid_license(policy: &LocalLicense, now: i64, review: bool) -> bool {
    let name = &policy.license_id;
    (1..=64).contains(&name.len())
        && name.as_bytes()[0].is_ascii_alphanumeric()
        && name
            .bytes()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b"_.-".contains(&b))
        && policy.derive_allowed
        && !policy.revoked
        && policy.revoked_reason.is_none()
        && policy.display_allowed == review
        && (!policy.hosted_colab || policy.cross_device)
        && policy.expires_at_ns.is_none_or(|expires| now < expires)
}

fn publication(root: &Path, id: &str) -> Result<Option<(Publication, Vec<u8>)>, ApiError> {
    debug_assert!(tradable_instrument(id));
    let path = Path::new(id).join("dataset.json");
    let Some(file) = crate::read_store::open_file(root, &path).map_err(catalog_error)? else {
        return Ok(None);
    };
    let mut raw = Vec::new();
    file.take(65537)
        .read_to_end(&mut raw)
        .map_err(catalog_error)?;
    if raw.len() > 65536 {
        return Err(catalog_error("daily manifest too large"));
    }
    let published: Publication = serde_json::from_slice(&raw).map_err(catalog_error)?;
    let metadata = &published.dataset;
    let now = chrono::Utc::now()
        .timestamp_nanos_opt()
        .ok_or_else(|| catalog_error("invalid clock"))?;
    if metadata.instrument != id
        || !matches!(metadata.asset_type.as_str(), "stock" | "etf")
        || !matches!(metadata.data_kind.as_str(), "historical" | "fixture")
        || metadata.calendar != "XNYS"
        || metadata.first_session > metadata.last_session
        || metadata.first_session.year() < 1970
        || metadata.last_session.year() > 2100
        || metadata.price_basis != "raw_unadjusted"
        || metadata.corporate_actions != "cash_dividends_excluded_split_free_reviewed"
        || !sha256_valid(&metadata.source_sha256)
        || !sha256_valid(&published.partition_sha256)
        || !valid_source(&metadata.source)
        || !valid_license(&published.license, now, published.review_bars_allowed)
        || !(1..=now).contains(&published.recorded_ns)
        || published.availability != "reviewed_at_close"
        || metadata.observations == 0
    {
        return Err(catalog_error("dataset metadata is invalid"));
    }
    Ok(Some((published, raw)))
}

// Identical to research_catalog._partition_digest. Hash the relative names
// and exact file bytes, so relabeling or replacing a partition cannot pass.
fn partition_digest(root: &Path, id: &str) -> io::Result<String> {
    let dataset = Path::new(id);
    let mut dirs = vec![PathBuf::new()];
    let mut files = Vec::new();
    let mut count = 0;
    while let Some(dir) = dirs.pop() {
        for entry in fs::read_dir(root.join(dataset).join(&dir))? {
            count += 1;
            if count > 512 {
                return Err(io::Error::other("too many catalog entries"));
            }
            let entry = entry?;
            let relative = dir.join(entry.file_name());
            let kind = entry.file_type()?;
            if kind.is_dir() {
                dirs.push(relative);
            } else if kind.is_file() && relative.extension().is_some_and(|ext| ext == "parquet") {
                files.push(relative);
            } else if !kind.is_file() || relative != Path::new("dataset.json") {
                return Err(io::Error::other("unexpected catalog file"));
            }
        }
    }
    if files.is_empty() || files.len() > 256 {
        return Err(io::Error::other("invalid daily partition count"));
    }
    files.sort_by(|a, b| a.as_os_str().cmp(b.as_os_str()));
    let mut digest = Sha256::new();
    let mut remaining = 32 * 1024 * 1024usize;
    for relative in files {
        let file = crate::read_store::open_file(root, &dataset.join(&relative))?
            .ok_or_else(|| io::Error::other("missing catalog file"))?;
        let mut bytes = Vec::new();
        file.take(remaining as u64 + 1).read_to_end(&mut bytes)?;
        remaining = remaining
            .checked_sub(bytes.len())
            .ok_or_else(|| io::Error::other("daily catalog too large"))?;
        digest.update(relative.as_os_str().as_encoded_bytes());
        digest.update([0]);
        digest.update(Sha256::digest(&bytes));
    }
    Ok(format!("{:x}", digest.finalize()))
}

pub(super) fn pin(
    root: &Path,
    id: &str,
    start: NaiveDate,
    end: NaiveDate,
    warmup: u16,
) -> Result<Value, ApiError> {
    let Some((published, raw)) = publication(root, id)?
        .filter(|(p, _)| start <= p.dataset.last_session && end >= p.dataset.first_session)
    else {
        return Err(error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "no_data",
            "No configured dataset overlaps the requested dates",
        ));
    };
    if partition_digest(root, id).map_err(catalog_error)? != published.partition_sha256 {
        return Err(catalog_error("changed catalog partition"));
    }
    let metadata: Value = serde_json::from_slice(&raw).map_err(catalog_error)?;
    Ok(json!({
        "schema":"fertile.finance/catalog-binding/v1", "role":"asset", "channel":"bars", "timeframe":"1d",
        "visibility":"public", "start":start, "end":end, "warmup_sessions":warmup,
        "manifest_sha256":format!("{:x}",Sha256::digest(&raw)), "dataset":metadata,
        "frozen_ns":chrono::Utc::now().timestamp_nanos_opt().ok_or_else(||catalog_error("invalid clock"))?,
    }))
}

#[utoipa::path(get, path = "/api/v1/backtests/datasets",
    responses((status=200, body=DatasetList),(status=500,body=ErrorBody)))]
pub async fn datasets(State(state): State<AppState>) -> Result<Json<DatasetList>, ApiError> {
    tokio::task::spawn_blocking(move || {
        let dirs = match fs::read_dir(&state.research_root) {
            Ok(dirs) => dirs,
            Err(err) if err.kind() == io::ErrorKind::NotFound => {
                return Ok(Json(DatasetList { items: vec![] }));
            }
            Err(err) => return Err(catalog_error(err)),
        };
        let mut result = Vec::new();
        for entry in dirs {
            let entry = entry.map_err(catalog_error)?;
            let name = entry.file_name();
            if let Some(name) = name.to_str().filter(|name| tradable_instrument(name))
                && let Some((item, _)) = publication(&state.research_root, name)?
            {
                result.push(item.dataset);
            }
        }
        result.sort_by(|a, b| a.instrument.cmp(&b.instrument));
        Ok(Json(DatasetList { items: result }))
    })
    .await
    .map_err(catalog_error)?
}
