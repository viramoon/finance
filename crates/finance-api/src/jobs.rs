//! Durable, single-host submission. SQLite's write transaction serializes the
//! idempotency lookup, capacity check and insertion across API processes.
use crate::{
    ApiError, AppState, BacktestSummary, ErrorBody,
    backtest_review::{REVIEW_SCHEMA_VERSION, ReviewSchema},
    bundle_jobs::{self, BundleRequestView, BundleSubmission, QueuedBundle},
    error, read_store, research,
    strategy_bundle::legacy_sma_parameters_valid,
};
use axum::{
    Json, Router,
    body::{Body, to_bytes},
    extract::{FromRequest, Path, Query, Request, State},
    http::{HeaderMap, StatusCode},
    routing::{get, post},
};
use chrono::{DateTime, NaiveDate, NaiveTime, Utc};
use rusqlite::{Connection, OptionalExtension, TransactionBehavior, params};
use serde::{Deserialize, Serialize};
use std::path::Path as FsPath;
use utoipa::ToSchema;

pub(crate) const QUEUE_PATH: &str = "finance-state/backtests/jobs.sqlite3";
const SCHEMA_READY: &str = include_str!("../../../sql/backtest-queue-ready.sql");
const SCHEMA: &str = include_str!("../../../sql/backtest-queue.sql");
const CANCELLED_ERROR: &str = "job_cancelled";
const CAPACITY: i64 = 128;
const LEGACY_REQUEST_BYTES: usize = 8192;
// Each UTF-8 source byte can expand to at most six bytes in a JSON string.
const STRATEGY_REQUEST_BYTES: usize = 6 * crate::strategy_bundle::MAX_BYTES + 4096;
const SAMPLE_FIRST: i64 = 1704150060;
const SAMPLE_LAST: i64 = SAMPLE_FIRST + 8 * 60;
const FIRST_RESEARCH_DAY: NaiveDate = DateTime::<Utc>::UNIX_EPOCH.naive_utc().date();
const LAST_BUNDLE_ENDPOINT: NaiveDate = NaiveDate::from_ymd_opt(2101, 1, 1).unwrap();
const LAST_RESEARCH_DAY: NaiveDate = LAST_BUNDLE_ENDPOINT.pred_opt().unwrap();

#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct StrategyParams {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub fast_period: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub slow_period: Option<u16>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub shares: Option<u16>,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct JobRequest {
    pub strategy: String,
    pub instrument: String,
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub params: StrategyParams,
}

impl JobRequest {
    fn validate(&self) -> Result<(), ApiError> {
        if self.start >= self.end {
            return Err(invalid("Start must precede end"));
        }
        let params = (
            self.params.fast_period,
            self.params.slow_period,
            self.params.shares,
        );
        match self.strategy.as_str() {
            "DemoStrategy"
                if self.instrument == "6EH4.XCME"
                    && params == (None, None, None)
                    && [self.start, self.end].iter().all(|t| {
                        (SAMPLE_FIRST..=SAMPLE_LAST).contains(&t.timestamp())
                            && t.timestamp() % 60 == 0
                            && t.timestamp_subsec_nanos() == 0
                    }) =>
            {
                Ok(())
            }
            "DemoStrategy" => Err(invalid(
                "Invalid DemoStrategy instrument, minutes or parameters",
            )),
            "SmaCrossover" => {
                if !research::instrument_valid(&self.instrument) {
                    return Err(invalid("Choose a catalog XNYS stock or ETF"));
                }
                validate_daily_dates(self.start, self.end, LAST_RESEARCH_DAY)?;
                if !matches!(params, (Some(fast), Some(slow), Some(shares))
                    if legacy_sma_parameters_valid(fast, slow, shares))
                {
                    return Err(invalid(
                        "Require 2 <= fast_period < slow_period <= 250 and 1..1000 shares",
                    ));
                }
                Ok(())
            }
            _ => Err(invalid("Unsupported strategy")),
        }
    }
}

fn validate_daily_dates(
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    last_endpoint: NaiveDate,
) -> Result<(), ApiError> {
    if start >= end {
        return Err(invalid("Start must precede end"));
    }
    if ![start, end].iter().all(|t| {
        (FIRST_RESEARCH_DAY..=last_endpoint).contains(&t.date_naive()) && t.time() == NaiveTime::MIN
    }) {
        return Err(invalid(&format!(
            "Use dates from {FIRST_RESEARCH_DAY} through {last_endpoint} at UTC midnight"
        )));
    }
    Ok(())
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(untagged)]
pub enum SubmitRequest {
    Legacy(JobRequest),
    Bundle(BundleSubmission),
}

#[derive(Debug, Serialize, ToSchema)]
#[serde(untagged)]
pub enum JobRequestView {
    Legacy(JobRequest),
    Bundle(BundleRequestView),
}

#[derive(Deserialize)]
#[serde(untagged)]
enum QueuedRequest {
    Legacy(JobRequest),
    Catalog(QueuedCatalog),
    Bundle(QueuedBundle),
}

// Only internal queue records can carry a catalog binding. Do not accept
// client-provided permissions or expose private provenance in JobRequestView.
#[derive(Serialize, Deserialize)]
struct QueuedCatalog {
    #[serde(flatten)]
    request: JobRequest,
    catalog_binding: serde_json::Value,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum JobStatus {
    Queued,
    Running,
    Succeeded,
    Failed,
    TimedOut,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct Job {
    pub id: i64,
    pub status: JobStatus,
    pub request: JobRequestView,
    pub attempt: u8,
    pub created_at: DateTime<Utc>,
    pub summary: Option<BacktestSummary>,
    pub error: Option<String>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct Accepted {
    pub id: i64,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub struct Pagination {
    limit: Option<u32>,
    cursor: Option<i64>,
    visibility: Option<BacktestVisibility>,
    include_summary: Option<bool>,
}

#[derive(Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub(crate) enum BacktestVisibility {
    Legacy,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct Page {
    pub items: Vec<Job>,
    pub next_cursor: Option<i64>,
}

pub fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/backtests", get(list).post(submit))
        .route("/api/v1/backtests/{id}", get(detail))
        .route("/api/v1/backtests/by-key", get(by_key))
        .route("/api/v1/strategies", post(bundle_jobs::register))
}

pub(crate) fn contract_routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/backtests/{id}/cancel", post(cancel))
        .route("/api/v1/backtests/worker-status", get(worker_status))
}
pub(super) fn invalid(message: &str) -> ApiError {
    error(StatusCode::UNPROCESSABLE_ENTITY, "invalid_request", message)
}
pub(super) fn storage_error(err: impl std::fmt::Display) -> ApiError {
    eprintln!("backtest queue: {err}");
    error(
        StatusCode::INTERNAL_SERVER_ERROR,
        "queue_error",
        "Cannot access job queue",
    )
}

pub(super) fn key_conflict() -> ApiError {
    error(
        StatusCode::CONFLICT,
        "key_conflict",
        "Key already used for another request",
    )
}

fn check_capacity(conn: &Connection) -> Result<(), ApiError> {
    let count: i64 = conn
        .query_row(
            "SELECT count(*) FROM jobs WHERE status IN ('queued','running')",
            [],
            |row| row.get(0),
        )
        .map_err(storage_error)?;
    if count >= CAPACITY {
        return Err(error(
            StatusCode::TOO_MANY_REQUESTS,
            "queue_full",
            "Backtest queue full",
        ));
    }
    Ok(())
}
fn submission_key(headers: &HeaderMap) -> Result<String, ApiError> {
    let mut keys = headers.get_all("Idempotency-Key").iter();
    keys.next()
        .and_then(|v| v.to_str().ok())
        .filter(|v| {
            (1..=128).contains(&v.len())
                && v.bytes().all(|c| c.is_ascii_graphic())
                && keys.next().is_none()
        })
        .map(str::to_owned)
        .ok_or_else(|| {
            invalid("One Idempotency-Key with 1..128 visible ASCII characters is required")
        })
}
pub(super) async fn db<T: Send + 'static>(
    state: AppState,
    op: impl FnOnce(&mut Connection) -> Result<T, ApiError> + Send + 'static,
) -> Result<T, ApiError> {
    tokio::task::spawn_blocking(move || {
        let mut conn = read_store::open_queue(&state.data_root, FsPath::new(QUEUE_PATH))
            .map_err(storage_error)?;
        if !conn
            .query_row(SCHEMA_READY, [], |row| row.get::<_, bool>(0))
            .map_err(storage_error)?
        {
            conn.execute_batch(SCHEMA).map_err(storage_error)?;
        }
        op(&mut conn)
    })
    .await
    .map_err(storage_error)?
}
fn existing_job(conn: &Connection, key: &str) -> Result<Option<(i64, String)>, ApiError> {
    conn.query_row("SELECT id,request FROM jobs WHERE idem=?1", [key], |row| {
        Ok((row.get(0)?, row.get(1)?))
    })
    .optional()
    .map_err(storage_error)
}

fn retry_job(
    conn: &Connection,
    root: &FsPath,
    request: SubmitRequest,
    (id, stored): (i64, String),
) -> Result<i64, ApiError> {
    match request {
        SubmitRequest::Legacy(req) => {
            let previous =
                match serde_json::from_str::<QueuedRequest>(&stored).map_err(storage_error)? {
                    QueuedRequest::Legacy(job) => job,
                    QueuedRequest::Catalog(job) => job.request,
                    QueuedRequest::Bundle(_) => return Err(key_conflict()),
                };
            if serde_json::to_string(&req).map_err(storage_error)?
                != serde_json::to_string(&previous).map_err(storage_error)?
            {
                return Err(key_conflict());
            }
        }
        SubmitRequest::Bundle(req) => {
            let parsed: QueuedRequest = serde_json::from_str(&stored).map_err(storage_error)?;
            let QueuedRequest::Bundle(previous) = parsed else {
                return Err(key_conflict());
            };
            bundle_jobs::check_retry(conn, root, req, &previous)?;
        }
    }
    Ok(id)
}

#[utoipa::path(post, path = "/api/v1/backtests", params(("Idempotency-Key" = String, Header, description="Stable submission key, 1–128 visible ASCII characters")), request_body = SubmitRequest, responses(
    (status=202,body=Accepted),(status=404,body=ErrorBody),(status=409,body=ErrorBody),(status=422,body=ErrorBody),(status=429,body=ErrorBody),(status=500,body=ErrorBody)))]
pub async fn submit(
    State(state): State<AppState>,
    headers: HeaderMap,
    request: Request,
) -> Result<(StatusCode, Json<Accepted>), ApiError> {
    let key = submission_key(&headers)?;
    let (parts, body) = request.into_parts();
    let bytes = to_bytes(body, STRATEGY_REQUEST_BYTES)
        .await
        .map_err(|_| invalid("Invalid job request or parameters"))?;
    let size = bytes.len();
    let request =
        Json::<SubmitRequest>::from_request(Request::from_parts(parts, Body::from(bytes)), &state)
            .await
            .map_err(|_| invalid("Invalid job request or parameters"))?
            .0;
    match &request {
        SubmitRequest::Legacy(req) => {
            if size > LEGACY_REQUEST_BYTES {
                return Err(invalid("Invalid job request or parameters"));
            }
            req.validate()?;
        }
        SubmitRequest::Bundle(req) => {
            validate_daily_dates(req.start, req.end, LAST_BUNDLE_ENDPOINT)?
        }
    }
    let research_root = state.research_root.clone();
    let data_root = state.data_root.clone();
    let id = db(state, move |conn| {
        // Job identities, accepted requests and registered versions are immutable.
        // Retrying a committed request must not contend with a worker for a write lock.
        if let Some(existing) = existing_job(conn, &key)? {
            return retry_job(conn, &data_root, request, existing);
        }
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(storage_error)?;
        // A concurrent submitter may have committed between the read and BEGIN.
        if let Some(existing) = existing_job(&tx, &key)? {
            tx.rollback().map_err(storage_error)?;
            return retry_job(conn, &data_root, request, existing);
        }
        let request = match request {
            SubmitRequest::Legacy(req) => {
                // Older jobs may have used a reference index as an equity.
                // Apply today's admission rules only after both retry lookups.
                let daily = req.strategy == "SmaCrossover";
                if daily && !research::tradable_instrument(&req.instrument) {
                    return Err(invalid("Choose a catalog XNYS stock or ETF"));
                }
                check_capacity(&tx)?;
                if daily {
                    let catalog_binding = research::pin(
                        &research_root,
                        &req.instrument,
                        req.start.date_naive(),
                        req.end.date_naive(),
                        req.params.slow_period.expect("validated daily parameters"),
                    )?;
                    serde_json::to_string(&QueuedCatalog {
                        request: req,
                        catalog_binding,
                    })
                    .map_err(storage_error)?
                } else {
                    serde_json::to_string(&req).map_err(storage_error)?
                }
            }
            SubmitRequest::Bundle(req) => {
                let queued = bundle_jobs::admit(&tx, &data_root, req, check_capacity)?;
                serde_json::to_string(&queued).map_err(storage_error)?
            }
        };
        tx.execute(
            "INSERT INTO jobs(idem,request) VALUES (?1,?2)",
            params![key, request],
        )
        .map_err(storage_error)?;
        let id = tx.last_insert_rowid();
        tx.commit().map_err(storage_error)?;
        Ok(id)
    })
    .await?;
    Ok((StatusCode::ACCEPTED, Json(Accepted { id })))
}

#[utoipa::path(get, path = "/api/v1/backtests/by-key",
    params(("Idempotency-Key" = String, Header, description="Exact key from the attempted submission")),
    responses((status=200,body=Accepted),(status=404,body=ErrorBody),(status=422,body=ErrorBody),(status=500,body=ErrorBody)))]
pub async fn by_key(
    State(state): State<AppState>,
    headers: HeaderMap,
) -> Result<Json<Accepted>, ApiError> {
    let key = submission_key(&headers)?;
    let id = db(state, move |conn| {
        conn.query_row("SELECT id FROM jobs WHERE idem=?1", [key], |row| row.get(0))
            .optional()
            .map_err(storage_error)?
            .ok_or_else(|| {
                error(
                    StatusCode::NOT_FOUND,
                    "job_not_found",
                    "No job for this key",
                )
            })
    })
    .await?;
    Ok(Json(Accepted { id }))
}

const COLUMNS: &str = "id,status,request,attempt,created_at,summary,error,review.schema";
// The queue schema is initialized before job reads. Read the version alongside
// the summary from the same snapshot while keeping the stored summary rollback-compatible.
const REVIEW_JOIN: &str =
    "LEFT JOIN backtest_reviews review ON review.job_id=jobs.id AND jobs.status='succeeded'";
fn parse<T: serde::de::DeserializeOwned>(value: &str, idx: usize) -> rusqlite::Result<T> {
    serde_json::from_str(value).map_err(|e| text_error(idx, e))
}
fn text_error(idx: usize, error: serde_json::Error) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(idx, rusqlite::types::Type::Text, Box::new(error))
}
fn row(r: &rusqlite::Row<'_>) -> rusqlite::Result<Job> {
    let status: String = r.get(1)?;
    let status = match status.as_str() {
        "queued" => JobStatus::Queued,
        "running" => JobStatus::Running,
        "succeeded" => JobStatus::Succeeded,
        "failed" => JobStatus::Failed,
        "timed_out" => JobStatus::TimedOut,
        _ => return Err(rusqlite::Error::InvalidQuery),
    };
    let created_at: String = r.get(4)?;
    let request = match parse::<QueuedRequest>(&r.get::<_, String>(2)?, 2)? {
        QueuedRequest::Legacy(request) => JobRequestView::Legacy(request),
        QueuedRequest::Catalog(daily) => JobRequestView::Legacy(daily.request),
        QueuedRequest::Bundle(bundle) => {
            JobRequestView::Bundle(bundle.view().map_err(|e| text_error(2, e))?)
        }
    };
    // Older workers could publish a partial result. Isolate that job on read
    // without rewriting history or hiding unrelated request/storage errors.
    let (status, mut summary, error) = match r.get::<_, Option<String>>(5)? {
        Some(raw) => match serde_json::from_str::<BacktestSummary>(&raw) {
            Ok(summary) if summary.valid() => (status, Some(summary), r.get(6)?),
            _ => (JobStatus::Failed, None, Some("invalid_result".to_owned())),
        },
        None => (status, None, r.get(6)?),
    };
    if let Some(summary) = &mut summary {
        summary.review_schema = (r.get::<_, Option<String>>(7)?.as_deref()
            == Some(REVIEW_SCHEMA_VERSION))
        .then_some(ReviewSchema::V1);
        // Keep the stored input manifest intact. API clocks are decimal text
        // because a JSON number cannot round-trip UTC nanoseconds in browsers.
        if let Some(clock) = summary
            .run_manifest
            .as_mut()
            .and_then(|manifest| manifest.get_mut("data"))
            .and_then(|data| data.pointer_mut("/input_manifest/frozen_ns"))
            && let Some(ns) = clock.as_i64()
        {
            *clock = serde_json::Value::String(ns.to_string());
        }
    }
    Ok(Job {
        id: r.get(0)?,
        status,
        request,
        attempt: r.get(3)?,
        created_at: created_at.parse().map_err(|e| {
            rusqlite::Error::FromSqlConversionFailure(4, rusqlite::types::Type::Text, Box::new(e))
        })?,
        summary,
        error,
    })
}

#[utoipa::path(get, path = "/api/v1/backtests/{id}", params(("id" = i64, Path)), responses((status=200,body=Job),(status=404,body=ErrorBody),(status=422,body=ErrorBody),(status=500,body=ErrorBody)))]
pub async fn detail(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Job>, ApiError> {
    let id = job_id(&id)?;
    db(state, move |conn| read_job(conn, id).map(Json)).await
}

pub(super) fn job_id(id: &str) -> Result<i64, ApiError> {
    id.parse::<i64>()
        .ok()
        .filter(|i| *i > 0)
        .ok_or_else(|| invalid("Invalid job id"))
}

fn read_job(conn: &Connection, id: i64) -> Result<Job, ApiError> {
    conn.query_row(
        &format!("SELECT {COLUMNS} FROM jobs {REVIEW_JOIN} WHERE id=?1"),
        [id],
        row,
    )
    .optional()
    .map_err(storage_error)?
    .ok_or_else(|| error(StatusCode::NOT_FOUND, "job_not_found", "No such job"))
}

/// Cancel a queued or running backtest. Cancellations use the legacy failed
/// status with a distinct error code so older clients can still decode jobs.
#[utoipa::path(post, path = "/api/v1/backtests/{id}/cancel", operation_id = "cancel_backtest",
    params(("id" = i64, Path)), responses(
    (status=200,body=Job),(status=404,body=ErrorBody),(status=409,body=ErrorBody),
    (status=422,body=ErrorBody),(status=500,body=ErrorBody)))]
pub(crate) async fn cancel(
    State(state): State<AppState>,
    Path(id): Path<String>,
) -> Result<Json<Job>, ApiError> {
    let id = job_id(&id)?;
    db(state, move |conn| {
        let tx = conn
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(storage_error)?;
        // Running jobs keep their lease until the worker cleans up. Recovery
        // also checks older running jobs that were never given a lease.
        tx.execute(
            "DELETE FROM job_leases WHERE job_id=?1
             AND EXISTS (SELECT 1 FROM jobs WHERE id=?1 AND status='queued')",
            [id],
        )
        .map_err(storage_error)?;
        tx.execute(
            "UPDATE jobs SET status='failed',summary=NULL,error=?2
             WHERE id=?1 AND status IN ('queued','running')",
            params![id, CANCELLED_ERROR],
        )
        .map_err(storage_error)?;
        let job = read_job(&tx, id)?;
        if !matches!(job.status, JobStatus::Failed) || job.error.as_deref() != Some(CANCELLED_ERROR)
        {
            return Err(error(
                StatusCode::CONFLICT,
                "job_already_finished",
                "Job already finished",
            ));
        }
        tx.commit().map_err(storage_error)?;
        Ok(Json(job))
    })
    .await
}

#[derive(Default, Serialize, ToSchema)]
pub(crate) struct WorkerStatus {
    /// Whether the queue has been initialized.
    queue_present: bool,
    queued: u32,
    running: u32,
    /// Running jobs with a lease whose expiry is after as_of.
    leased_running: u32,
    /// Running jobs with missing or expired leases. Recovery may still be fenced by a lock.
    unleased_running: u32,
    as_of: DateTime<Utc>,
}

/// Read queue and lease counts. These counts do not report process liveness.
#[utoipa::path(get, path = "/api/v1/backtests/worker-status", operation_id = "backtest_worker_status",
    responses((status=200,body=WorkerStatus),(status=500,body=ErrorBody)))]
pub(crate) async fn worker_status(
    State(state): State<AppState>,
) -> Result<Json<WorkerStatus>, ApiError> {
    tokio::task::spawn_blocking(move || {
        let mut status = WorkerStatus { as_of: Utc::now(), ..WorkerStatus::default() };
        let Some(mut conn) = read_store::open(&state.data_root, FsPath::new(QUEUE_PATH)).map_err(storage_error)? else {
            return Ok(Json(status));
        };
        let tx = conn.transaction().map_err(storage_error)?;
        if !read_store::has_table(&tx, "jobs").map_err(storage_error)? {
            return Ok(Json(status));
        }
        status.queue_present = true;
        let leases = if read_store::has_table(&tx, "job_leases").map_err(storage_error)? {
            "job_leases"
        } else {
            "(SELECT NULL AS job_id, NULL AS expires_at_ms WHERE 0)"
        };
        status.as_of = Utc::now();
        (status.queued, status.running, status.leased_running) = tx
            .query_row(
                &format!(
                    "SELECT count(*) FILTER (WHERE status='queued'), count(*) FILTER (WHERE status='running'),
                            count(*) FILTER (WHERE status='running' AND expires_at_ms>?1)
                     FROM jobs LEFT JOIN {leases} ON job_id=id WHERE status IN ('queued','running')"
                ),
                [status.as_of.timestamp_millis()],
                |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
            )
            .map_err(storage_error)?;
        status.unleased_running = status.running - status.leased_running;
        Ok(Json(status))
    })
    .await
    .map_err(storage_error)?
}

fn list_sql(visibility: Option<BacktestVisibility>, include_summary: bool) -> String {
    let (columns, review_join) = if include_summary {
        (COLUMNS, REVIEW_JOIN)
    } else {
        (
            "id,status,request,attempt,created_at,NULL AS summary,error,NULL AS schema",
            "",
        )
    };
    match visibility {
        None => {
            format!("SELECT {columns} FROM jobs {review_join} WHERE id>?1 ORDER BY id LIMIT ?2")
        }
        // SQLite must see the same predicate as in backtest-queue.sql to
        // seek in the partial index and read only legacy rows.
        Some(BacktestVisibility::Legacy) => format!(
            "SELECT {columns} FROM jobs INDEXED BY jobs_legacy_id {review_join} WHERE id>?1
             AND CASE WHEN json_valid(request)
               THEN json_extract(request, '$.strategy') IN ('DemoStrategy', 'SmaCrossover') END
             ORDER BY id LIMIT ?2"
        ),
    }
}

#[utoipa::path(get, path = "/api/v1/backtests", params(
    ("limit" = Option<u32>, Query, description = "1..100, default 20"),
    ("cursor" = Option<i64>, Query, description = "Exclusive last id in ascending order"),
    ("visibility" = Option<BacktestVisibility>, Query, description = "Use legacy for public DemoStrategy and SmaCrossover jobs. Omit for the full queue."),
    ("include_summary" = Option<bool>, Query, description = "Defaults to true. Set false to return null summaries without loading reports.")
), responses((status=200,body=Page),(status=422,body=ErrorBody),(status=500,body=ErrorBody)))]
pub async fn list(
    State(state): State<AppState>,
    query: Result<Query<Pagination>, axum::extract::rejection::QueryRejection>,
) -> Result<Json<Page>, ApiError> {
    let pagination = query.map_err(|_| invalid("Invalid pagination"))?.0;
    let limit = pagination.limit.unwrap_or(20);
    let cursor = pagination.cursor.unwrap_or(0);
    if !(1..=100).contains(&limit) || cursor < 0 {
        return Err(invalid("Invalid pagination"));
    }
    db(state, move |conn| {
        let mut stmt = conn
            .prepare(&list_sql(
                pagination.visibility,
                pagination.include_summary.unwrap_or(true),
            ))
            .map_err(storage_error)?;
        let mut items = stmt
            .query_map(params![cursor, limit + 1], row)
            .map_err(storage_error)?
            .collect::<rusqlite::Result<Vec<_>>>()
            .map_err(storage_error)?;
        let next_cursor = if items.len() > limit as usize {
            items.pop();
            items.last().map(|job| job.id)
        } else {
            None
        };
        Ok(Json(Page { items, next_cursor }))
    })
    .await
}

#[cfg(test)]
mod tests {
    use super::*;
    use rusqlite::StatementStatus;

    #[test]
    fn queue_probe_requires_each_explicit_table_and_index() {
        let db = Connection::open_in_memory().unwrap();
        let ready = || {
            db.query_row(SCHEMA_READY, [], |row| row.get::<_, bool>(0))
                .unwrap()
        };
        assert!(!ready());
        db.execute_batch(SCHEMA).unwrap();
        db.execute_batch("CREATE TABLE unrelated(id INTEGER)")
            .unwrap();
        assert!(ready());
        let objects = db
            .prepare(
                "SELECT type, name FROM sqlite_schema
             WHERE sql IS NOT NULL AND name NOT LIKE 'sqlite_%' AND name != 'unrelated'
             ORDER BY type, name",
            )
            .unwrap()
            .query_map([], |row| {
                Ok((row.get::<_, String>(0)?, row.get::<_, String>(1)?))
            })
            .unwrap()
            .collect::<Result<Vec<_>, _>>()
            .unwrap();
        for (kind, name) in objects {
            db.execute_batch(&format!("DROP {kind} {name}")).unwrap();
            assert!(!ready(), "missing {kind} {name} must trigger migration");
            db.execute_batch(SCHEMA).unwrap();
            assert!(ready(), "failed to restore {kind} {name}");
        }
    }

    #[test]
    fn legacy_list_seeks_and_bounds_sqlite_work() {
        let db = Connection::open_in_memory().unwrap();
        // Build the index over synthetic history to exercise the migration as well.
        db.execute_batch(
            "CREATE TABLE jobs(
                id INTEGER PRIMARY KEY, status TEXT, request TEXT, attempt INTEGER,
                created_at TEXT, summary TEXT, error TEXT
             );
             INSERT INTO jobs(id,request) VALUES (1, '{\"strategy\":\"DemoStrategy\"}'),
                (10002, '{\"strategy\":\"SmaCrossover\"}'), (10003, 'malformed');
             WITH RECURSIVE ids(id) AS (VALUES(2) UNION ALL SELECT id+1 FROM ids WHERE id<10001)
             INSERT INTO jobs(id,request) SELECT id, '{\"strategy\":\"StrategyBundle\"}' FROM ids;",
        )
        .unwrap();
        db.execute_batch(include_str!("../../../sql/backtest-queue.sql"))
            .unwrap();
        db.execute_batch("ANALYZE").unwrap();

        let sql = list_sql(Some(BacktestVisibility::Legacy), false);
        let plan: String = db
            .query_row(&format!("EXPLAIN QUERY PLAN {sql}"), [1, 2], |row| {
                row.get(3)
            })
            .unwrap();
        assert!(
            plan.contains("SEARCH") && plan.contains("jobs_legacy_id") && plan.contains("id>?"),
            "{plan}"
        );
        let mut stmt = db.prepare(&sql).unwrap();
        let rows = stmt
            .query_map([1, 2], |row| row.get(0))
            .unwrap()
            .collect::<rusqlite::Result<Vec<i64>>>()
            .unwrap();
        assert_eq!(rows, [10002]);
        assert_eq!(stmt.get_status(StatementStatus::Sort), 0);
        assert!(stmt.get_status(StatementStatus::VmStep) < 200);
    }
}
