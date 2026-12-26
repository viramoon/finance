//! A private, local outbox of immutable requests. No executor, Drive credential or
//! trading dependency in the API. The CLI and HTTP accept exactly the same bytes.
mod evidence;
mod registry;
pub mod v4;

use crate::{ApiError, AppState, ErrorBody, error};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, State, rejection::JsonRejection},
    http::StatusCode,
    routing::{get, post},
};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use serde_json::value::RawValue;
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, io::Read, path::Path};
use utoipa::ToSchema;

const MAX_BYTES: usize = 16384;
const MAX_DOC_BYTES: usize = v4::MAX_V4_BYTES + 4096;

#[derive(Deserialize, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct StudyDocument {
    /// Strict JSON, never a program or an executable archive.
    pub content: String,
}

// Keep this contract flat. Neither nested positional structs nor externally
// tagged enums are accepted as alternatives to named JSON fields.
#[derive(Deserialize, Serialize)]
#[serde(deny_unknown_fields)]
struct Request {
    schema: String,
    research_id: String,
    version: u32,
    template: String,
    snapshot: String,
    seed: u32,
    train: u32,
    validation: u32,
    lookbacks: Vec<u32>,
    cost_bps: String,
    method: String,
    trials: u32,
    batch_size: u32,
    retries: u32,
    priority: u32,
    compute: String,
    cpu_fallback: bool,
    budget: String,
    expires_at: i64,
    card_digest: Option<String>,
    as_of_ns: Option<String>,
    visibility: Option<String>,
    category: Option<String>,
    source_id: Option<String>,
    instrument: Option<String>,
    verification: Option<String>,
    window_ns: Option<String>,
    latency_ns: Option<String>,
    timezone: Option<String>,
    baseline: Option<String>,
}

#[derive(Deserialize, Serialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct StudyControl {
    pub digest: String,
    pub expected_revision: u32,
    /// pause, resume, cancel, priority or lower_budget
    pub action: String,
    /// Zero for state changes. A budget change can only reduce total attempts.
    pub value: u32,
}

#[derive(Serialize, ToSchema)]
pub struct StudyPreview {
    pub research_id: String,
    pub version: u32,
    pub digest: String,
    pub canonical: String,
    pub max_attempts: u32,
    pub rounds: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub schema_version: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_type: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle_stage: Option<String>,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct StudySession {
    pub session: String,
    pub capability: String,
    pub availability: String,
    pub attempts: u32,
    pub accepted: u32,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct StudyFinding {
    pub chosen_lag: u32,
    pub at_boundary: bool,
    pub tied: u32,
    /// Decimal strings retain the precision of the research context.
    pub rank_ic: Option<String>,
    pub net_return: String,
    pub benchmark: String,
    pub drawdown: String,
    pub turnover: String,
}

#[derive(Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct StudyProgress {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub finding: Option<StudyFinding>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_finding: Option<evidence::EventFinding>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub event_gaps: Option<evidence::EventGaps>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub matrix_finding: Option<v4::MatrixFinding>,
    pub revision: u32,
    pub synced_at: i64,
    pub status: String,
    pub reason: String,
    pub accepted: Vec<u32>,
    pub pending: Vec<u32>,
    pub attempts: u32,
    pub failures: u32,
    pub duplicates: u32,
    pub conflicts: u32,
    pub sessions: Vec<StudySession>,
    pub permission: String,
    pub report: String,
    pub verdict: String,
    pub resource_trend: String,
    pub coverage: String,
    pub paper: String,
}

#[derive(Serialize, ToSchema)]
pub struct StudyAction {
    pub revision: u32,
    pub action: String,
    pub value: u32,
    pub created: i64,
}

#[derive(Serialize, ToSchema)]
pub struct StudyEntry {
    pub plan: StudyPreview,
    pub revision: u32,
    pub state: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub lifecycle_stage: Option<String>,
    pub priority: u32,
    pub attempt_limit: u32,
    pub actions: Vec<StudyAction>,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub progress: Option<StudyProgress>,
}

#[derive(Serialize, ToSchema)]
pub struct StudyIndex {
    pub items: Vec<StudyEntry>,
}

#[derive(Debug, PartialEq)]
enum Problem {
    Invalid,
    Missing,
    Conflict,
    Unavailable,
}
impl Problem {
    fn api(self) -> ApiError {
        match self {
            Self::Invalid => error(
                StatusCode::UNPROCESSABLE_ENTITY,
                "invalid_study",
                "Invalid or expired study request",
            ),
            Self::Missing => error(StatusCode::NOT_FOUND, "study_missing", "Unknown study"),
            Self::Conflict => error(
                StatusCode::CONFLICT,
                "study_conflict",
                "Version, revision or budget conflict. Read current state",
            ),
            Self::Unavailable => error(
                StatusCode::SERVICE_UNAVAILABLE,
                "study_unavailable",
                "Cannot verify the local research registry",
            ),
        }
    }
}
impl From<rusqlite::Error> for Problem {
    fn from(_: rusqlite::Error) -> Self {
        Self::Unavailable
    }
}
type Result<T> = std::result::Result<T, Problem>;

fn hash_ok(s: &str) -> bool {
    s.len() == 64
        && s.bytes()
            .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
}
fn object_bounded<'a, T: Deserialize<'a>>(s: &'a str, limit: usize) -> Result<T> {
    if s.len() > limit || !s.trim_start().starts_with('{') {
        return Err(Problem::Invalid);
    }
    serde_json::from_str(s).map_err(|_| Problem::Invalid)
}
fn object<'a, T: Deserialize<'a>>(s: &'a str) -> Result<T> {
    object_bounded(s, MAX_BYTES)
}

enum CompiledRequest {
    Legacy(Box<Request>),
    V4(Box<v4::V4Request>),
}
impl CompiledRequest {
    fn expires_at(&self) -> i64 {
        match self {
            Self::Legacy(r) => r.expires_at,
            Self::V4(r) => r.budget.expires_at,
        }
    }
    fn priority(&self) -> u32 {
        match self {
            Self::Legacy(r) => r.priority,
            Self::V4(r) => r.budget.priority,
        }
    }
    fn is_v4(&self) -> bool {
        matches!(self, Self::V4(_))
    }
}

fn compile(s: &str) -> Result<(Request, StudyPreview)> {
    let request: Request = object(s)?;
    let r = &request;
    let last = r.lookbacks.last().copied().ok_or(Problem::Invalid)?;
    let id = r.research_id.as_bytes();
    let (whole, fraction) = r.cost_bps.split_once('.').unwrap_or((&r.cost_bps, ""));
    if !(1..=48).contains(&id.len())
        || !id[0].is_ascii_lowercase()
        || !id
            .iter()
            .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'-')
        || !(1..=1_000_000).contains(&r.version)
        || !(r.snapshot == "synthetic" || hash_ok(&r.snapshot))
        || r.seed > i32::MAX as u32
        || !(5..=12000).contains(&r.train)
        || !(3..=12000).contains(&r.validation)
        || (r.snapshot == "synthetic" && r.train + r.validation > 117)
        || r.lookbacks.len() > 12
        || r.lookbacks[0] < 2
        || last > 252
        || !r.lookbacks.windows(2).all(|pair| pair[0] < pair[1])
        || r.train < last + 3
        || whole.is_empty()
        || whole.len() > 4
        || (whole.len() > 1 && whole.starts_with('0'))
        || !whole
            .bytes()
            .chain(fraction.bytes())
            .all(|b| b.is_ascii_digit())
        || fraction.len() > 16
        || r.cost_bps.ends_with('.')
        || !Decimal::from_str_exact(&r.cost_bps).is_ok_and(|v| v <= Decimal::from(1000))
        || !matches!(r.method.as_str(), "grid" | "random" | "sobol" | "bayes")
        || !(1..=r.lookbacks.len() as u32).contains(&r.trials)
        || !(1..=r.trials).contains(&r.batch_size)
        || r.retries > 4
        || r.priority > 9
        || !matches!(
            r.compute.as_str(),
            "cpu" | "prefer_gpu" | "gpu_only" | "data_local"
        )
        || (r.cpu_fallback && r.compute != "prefer_gpu")
        || !matches!(r.budget.as_str(), "bounded" | "exclusive")
        || !(1..=1_i64 << 40).contains(&r.expires_at)
    {
        return Err(Problem::Invalid);
    }
    // All keys and string values are constrained to ASCII. Serialize in sorted
    // order even if another crate enables serde_json's preserve_order feature.
    let sorted: BTreeMap<String, serde_json::Value> = object(s)?;
    if !evidence::allowed(r, sorted.len()) {
        return Err(Problem::Invalid);
    }
    let canonical = serde_json::to_string(&sorted).map_err(|_| Problem::Invalid)?;
    let plan = StudyPreview {
        research_id: r.research_id.clone(),
        version: r.version,
        digest: format!("{:x}", Sha256::digest(canonical.as_bytes())),
        canonical,
        max_attempts: r.trials + 1 + r.retries,
        rounds: r.trials.div_ceil(r.batch_size),
        schema_version: None,
        task_type: None,
        request_id: None,
        lifecycle_stage: None,
    };
    Ok((request, plan))
}

fn compile_any(s: &str) -> Result<(CompiledRequest, StudyPreview)> {
    if v4::is_v4_candidate(s) {
        let (r, p) = v4::compile(s)?;
        Ok((CompiledRequest::V4(Box::new(r)), p))
    } else {
        let (r, p) = compile(s)?;
        Ok((CompiledRequest::Legacy(Box::new(r)), p))
    }
}

fn preview_inner(body: &str) -> Result<StudyPreview> {
    let doc: StudyDocument = object_bounded(body, MAX_DOC_BYTES)?;
    let (r, p) = compile_any(&doc.content)?;
    if r.expires_at() <= chrono::Utc::now().timestamp() {
        return Err(Problem::Invalid);
    }
    Ok(p)
}

type Body = std::result::Result<Json<Box<RawValue>>, JsonRejection>;
fn raw(body: Body) -> std::result::Result<String, ApiError> {
    body.map(|Json(b)| b.get().to_owned())
        .map_err(|_| Problem::Invalid.api())
}
async fn blocking<T: Send + 'static>(
    op: impl FnOnce() -> Result<T> + Send + 'static,
) -> std::result::Result<Json<T>, ApiError> {
    tokio::task::spawn_blocking(op)
        .await
        .map_err(|_| Problem::Unavailable.api())?
        .map(Json)
        .map_err(Problem::api)
}

#[utoipa::path(post,path="/api/v1/research/plans/preview",operation_id="preview_study",
 request_body=StudyDocument,responses((status=200,body=StudyPreview),(status=422,body=ErrorBody)))]
pub(crate) async fn preview(body: Body) -> std::result::Result<Json<StudyPreview>, ApiError> {
    preview_inner(&raw(body)?).map(Json).map_err(Problem::api)
}
#[utoipa::path(post,path="/api/v1/research/plans",operation_id="register_study",
 request_body=StudyDocument,responses((status=200,body=StudyEntry),(status=409,body=ErrorBody),(status=422,body=ErrorBody),(status=503,body=ErrorBody)))]
pub(crate) async fn register(
    State(s): State<AppState>,
    body: Body,
) -> std::result::Result<Json<StudyEntry>, ApiError> {
    let data = raw(body)?;
    blocking(move || registry::register(&s.research_root, &data)).await
}
#[utoipa::path(get,path="/api/v1/research/plans",operation_id="list_studies",
 responses((status=200,body=StudyIndex),(status=503,body=ErrorBody)))]
pub(crate) async fn index(
    State(s): State<AppState>,
) -> std::result::Result<Json<StudyIndex>, ApiError> {
    blocking(move || registry::list(&s.research_root)).await
}
#[utoipa::path(post,path="/api/v1/research/plans/control",operation_id="control_study",
 request_body=StudyControl,responses((status=200,body=StudyEntry),(status=404,body=ErrorBody),(status=409,body=ErrorBody),(status=422,body=ErrorBody),(status=503,body=ErrorBody)))]
pub(crate) async fn control(
    State(s): State<AppState>,
    body: Body,
) -> std::result::Result<Json<StudyEntry>, ApiError> {
    let data = raw(body)?;
    blocking(move || registry::control(&s.research_root, object(&data)?)).await
}

pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/research/plans", get(index).post(register))
        .route("/api/v1/research/plans/preview", post(preview))
        .route("/api/v1/research/plans/control", post(control))
        .layer(DefaultBodyLimit::max(MAX_DOC_BYTES))
}

/// The agent and local tool use the same parser, transactions and response types.
pub fn cli(operation: &str, root: &Path) -> std::result::Result<(), &'static str> {
    let run = || -> Result<serde_json::Value> {
        let mut body = String::new();
        if operation != "list" {
            std::io::stdin()
                .take(MAX_DOC_BYTES as u64 + 1)
                .read_to_string(&mut body)
                .map_err(|_| Problem::Invalid)?;
        }
        let value = match operation {
            "preview" => serde_json::to_value(preview_inner(&body)?),
            "register" => serde_json::to_value(registry::register(root, &body)?),
            "list" => serde_json::to_value(registry::list(root)?),
            "control" => serde_json::to_value(registry::control(root, object(&body)?)?),
            _ => return Err(Problem::Invalid),
        };
        value.map_err(|_| Problem::Unavailable)
    };
    let result = run().map_err(|e| match e {
        Problem::Invalid => "invalid_study",
        Problem::Conflict => "study_conflict",
        Problem::Missing => "study_missing",
        Problem::Unavailable => "study_unavailable",
    })?;
    println!("{result}");
    Ok(())
}
