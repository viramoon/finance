//! Read-only review of immutable, audited backtest results committed by the worker.
use crate::{
    ApiError, AppState, ErrorBody, error,
    jobs::{self, BacktestVisibility, QUEUE_PATH},
    read_store, research,
};
use axum::{
    Json, Router,
    extract::{Path, Query, State, rejection::QueryRejection},
    http::StatusCode,
    routing::get,
};
use chrono::{DateTime, NaiveDate, Utc};
use rusqlite::{Connection, OptionalExtension, params};
use serde::{Deserialize, Serialize, de::DeserializeOwned};
use std::{collections::BTreeMap, path::Path as FsPath};
use utoipa::ToSchema;

pub(crate) const REVIEW_SCHEMA_VERSION: &str = "fertile.finance/backtest-review/v1";

#[derive(Debug, PartialEq, Eq, Deserialize, Serialize, ToSchema)]
pub enum ReviewSchema {
    #[serde(rename = "fertile.finance/backtest-review/v1")]
    V1,
}

#[derive(Debug, Deserialize, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
enum ReviewState {
    Available,
    Unavailable,
}

#[derive(Debug, Deserialize, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
enum ReviewUnavailable {
    LegacyJob,
    JobNotSucceeded,
    SourceNotAllowed,
    NoBars,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
enum BenchmarkUnavailable {
    NotConfigured,
}

#[derive(Debug, Clone, Copy, Deserialize, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
enum ReviewAccountKind {
    Cash,
    Margin,
}

// Percentages from the Python research context can have 34 significant digits.
// Preserve the stored lexeme without converting to a fixed-size Rust Decimal.
#[derive(Debug, Deserialize, Serialize, ToSchema)]
#[serde(try_from = "String")]
#[schema(value_type = String, pattern = r"^-?[0-9]+(\.[0-9]+)?$")]
struct ReviewDecimal(String);

impl TryFrom<String> for ReviewDecimal {
    type Error = &'static str;

    fn try_from(text: String) -> Result<Self, Self::Error> {
        let digits = text.strip_prefix('-').unwrap_or(&text);
        if digits
            .split('.')
            .try_fold(0, |count, part| {
                (!part.is_empty() && part.bytes().all(|byte| byte.is_ascii_digit()))
                    .then_some(count + 1)
            })
            .is_some_and(|count| count <= 2)
        {
            Ok(Self(text))
        } else {
            Err("expected plain decimal text")
        }
    }
}

#[derive(Debug, Deserialize, Serialize, ToSchema)]
struct ReviewEquityPoint {
    session: NaiveDate,
    net_equity: Option<ReviewDecimal>,
    /// Underwater percentage relative to the running peak. Unmarked sessions are null.
    drawdown_pct: Option<ReviewDecimal>,
    benchmark_equity: Option<ReviewDecimal>,
}

#[derive(Debug, Deserialize, Serialize, ToSchema)]
pub(crate) struct BacktestReview {
    state: ReviewState,
    reason: Option<ReviewUnavailable>,
    account_kind: Option<ReviewAccountKind>,
    price_basis: Option<String>,
    equity: Vec<ReviewEquityPoint>,
    benchmark_title: Option<String>,
    benchmark_reason: Option<BenchmarkUnavailable>,
}

#[derive(Debug, Deserialize)]
struct StoredSeries {
    account_kind: ReviewAccountKind,
    price_basis: String,
    equity: Vec<ReviewEquityPoint>,
    benchmark_title: Option<String>,
    benchmark_reason: Option<BenchmarkUnavailable>,
}

#[derive(Debug, Deserialize, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
enum ReviewSide {
    Buy,
    Sell,
}

#[derive(Debug, Deserialize, Serialize, ToSchema)]
struct ReviewClaim {
    recipe: String,
    signal_session: Option<NaiveDate>,
    signal_at: Option<DateTime<Utc>>,
    signal_close_price: Option<ReviewDecimal>,
    target_quantity: Option<ReviewDecimal>,
    requested_quantity: Option<ReviewDecimal>,
    filled_quantity: Option<ReviewDecimal>,
    reason: Option<String>,
    #[schema(value_type = Option<BTreeMap<String, Option<String>>>)]
    indicators: Option<BTreeMap<String, Option<ReviewDecimal>>>,
    factor_rank: Option<ReviewDecimal>,
}

#[derive(Debug, Deserialize, Serialize, ToSchema)]
struct ReviewDecision {
    signal_session: Option<NaiveDate>,
    signal_at: Option<DateTime<Utc>>,
    signal_close_price: Option<ReviewDecimal>,
    /// Close of the execution session, before simulated slippage.
    close_price: Option<ReviewDecimal>,
    execution_price: Option<ReviewDecimal>,
    commission: Option<ReviewDecimal>,
    slippage_cost: Option<ReviewDecimal>,
    target_quantity: Option<ReviewDecimal>,
    target_weight: Option<ReviewDecimal>,
    requested_quantity: Option<ReviewDecimal>,
    filled_quantity: Option<ReviewDecimal>,
    reason: Option<String>,
    #[schema(value_type = Option<BTreeMap<String, Option<String>>>)]
    indicators: Option<BTreeMap<String, Option<ReviewDecimal>>>,
    factor_rank: Option<ReviewDecimal>,
    /// Recorded recipe contributions to an aggregated external fill.
    #[serde(default)]
    claims: Vec<ReviewClaim>,
}

#[derive(Debug, Deserialize, Serialize, ToSchema)]
struct ReviewFill {
    sequence: i64,
    instrument_id: String,
    order_id: String,
    execution_session: NaiveDate,
    executed_at: Option<DateTime<Utc>>,
    side: ReviewSide,
    quantity: ReviewDecimal,
    price: ReviewDecimal,
    commission: ReviewDecimal,
    slippage_cost: Option<ReviewDecimal>,
    decision: ReviewDecision,
}

#[derive(Debug, Deserialize, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
enum ReviewOrderStatus {
    Blocked,
    Reduced,
}

#[derive(Debug, Deserialize, Serialize, ToSchema)]
struct ReviewBlockedOrder {
    sequence: i64,
    instrument_id: String,
    signal_session: Option<NaiveDate>,
    execution_session: Option<NaiveDate>,
    reason: String,
    status: ReviewOrderStatus,
    requested_quantity: Option<ReviewDecimal>,
    filled_quantity: Option<ReviewDecimal>,
    available_volume: Option<ReviewDecimal>,
    cash_shortfall: Option<ReviewDecimal>,
}

#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct BacktestReviewFills {
    state: ReviewState,
    reason: Option<ReviewUnavailable>,
    items: Vec<ReviewFill>,
    next_cursor: Option<i64>,
}

#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct BacktestReviewBlocked {
    state: ReviewState,
    reason: Option<ReviewUnavailable>,
    items: Vec<ReviewBlockedOrder>,
    next_cursor: Option<i64>,
}

#[derive(Debug, Deserialize, Serialize, ToSchema)]
struct ReviewBar {
    session: NaiveDate,
    open: ReviewDecimal,
    high: ReviewDecimal,
    low: ReviewDecimal,
    close: ReviewDecimal,
    volume: ReviewDecimal,
}

#[derive(Debug, Serialize, ToSchema)]
pub(crate) struct BacktestReviewBars {
    state: ReviewState,
    reason: Option<ReviewUnavailable>,
    instrument_id: String,
    bars: Vec<ReviewBar>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct SeriesQuery {
    visibility: Option<BacktestVisibility>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct FillsQuery {
    cursor: Option<i64>,
    limit: Option<u32>,
    instrument_id: Option<String>,
    start: Option<NaiveDate>,
    end: Option<NaiveDate>,
    visibility: Option<BacktestVisibility>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BlockedQuery {
    cursor: Option<i64>,
    limit: Option<u32>,
    reason: Option<String>,
    visibility: Option<BacktestVisibility>,
}

#[derive(Deserialize)]
#[serde(deny_unknown_fields)]
pub(crate) struct BarsQuery {
    instrument_id: String,
    start: Option<NaiveDate>,
    end: Option<NaiveDate>,
    padding: Option<u32>,
    visibility: Option<BacktestVisibility>,
}

pub(crate) fn routes() -> Router<AppState> {
    Router::new()
        .route("/api/v1/backtests/{id}/review", get(backtest_review))
        .route(
            "/api/v1/backtests/{id}/review/fills",
            get(backtest_review_fills),
        )
        .route(
            "/api/v1/backtests/{id}/review/blocked",
            get(backtest_review_blocked),
        )
        .route(
            "/api/v1/backtests/{id}/review/bars",
            get(backtest_review_bars),
        )
}

fn review_storage_error(err: impl std::fmt::Display) -> ApiError {
    eprintln!("backtest review: {err}");
    error(
        StatusCode::INTERNAL_SERVER_ERROR,
        "backtest_review_storage_error",
        "Cannot access backtest review",
    )
}

fn missing_job() -> ApiError {
    error(StatusCode::NOT_FOUND, "job_not_found", "No such job")
}

fn query<T>(result: Result<Query<T>, QueryRejection>) -> Result<T, ApiError> {
    result
        .map(|Query(query)| query)
        .map_err(|_| jobs::invalid("Invalid review query"))
}

fn paging(cursor: Option<i64>, limit: Option<u32>) -> Result<(i64, u32), ApiError> {
    let (cursor, limit) = (cursor.unwrap_or(0), limit.unwrap_or(100));
    if cursor < 0 || !(1..=500).contains(&limit) {
        return Err(jobs::invalid(
            "Use a nonnegative cursor and a limit between 1 and 500",
        ));
    }
    Ok((cursor, limit))
}

fn state(reason: &Option<ReviewUnavailable>) -> ReviewState {
    if reason.is_some() {
        ReviewState::Unavailable
    } else {
        ReviewState::Available
    }
}

struct StoredReview {
    bars_reason: Option<ReviewUnavailable>,
}

type ReviewAccess = Result<StoredReview, ReviewUnavailable>;

async fn read<T: Send + 'static>(
    state: AppState,
    id: i64,
    visibility: Option<BacktestVisibility>,
    op: impl FnOnce(&Connection, ReviewAccess) -> Result<T, ApiError> + Send + 'static,
) -> Result<Json<T>, ApiError> {
    tokio::task::spawn_blocking(move || {
        let conn = read_store::open(&state.data_root, FsPath::new(QUEUE_PATH))
            .map_err(review_storage_error)?
            .ok_or_else(missing_job)?;
        let access = access(&conn, id, visibility)?;
        op(&conn, access).map(Json)
    })
    .await
    .map_err(review_storage_error)?
}

fn access(
    conn: &Connection,
    id: i64,
    visibility: Option<BacktestVisibility>,
) -> Result<ReviewAccess, ApiError> {
    if !read_store::has_table(conn, "jobs").map_err(review_storage_error)? {
        return Err(missing_job());
    }
    let status: String = conn
        .query_row(
            "SELECT status FROM jobs WHERE id=?1 AND (NOT ?2 OR CASE WHEN json_valid(request)
                 THEN json_extract(request, '$.strategy') IN ('DemoStrategy', 'SmaCrossover') END)",
            params![id, visibility.is_some()],
            |row| row.get(0),
        )
        .optional()
        .map_err(review_storage_error)?
        .ok_or_else(missing_job)?;
    if status != "succeeded" {
        return Ok(Err(ReviewUnavailable::JobNotSucceeded));
    }
    if !read_store::has_table(conn, "backtest_reviews").map_err(review_storage_error)? {
        return Ok(Err(ReviewUnavailable::LegacyJob));
    }
    let review: Option<(String, Option<String>)> = conn
        .query_row(
            "SELECT schema,bars_reason FROM backtest_reviews WHERE job_id=?1",
            [id],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()
        .map_err(review_storage_error)?;
    let Some((schema, reason)) = review else {
        return Ok(Err(ReviewUnavailable::LegacyJob));
    };
    if schema != REVIEW_SCHEMA_VERSION {
        return Err(review_storage_error("unsupported artifact schema"));
    }
    let bars_reason = match reason.as_deref() {
        None => None,
        Some("source_not_allowed") => Some(ReviewUnavailable::SourceNotAllowed),
        Some("no_bars") => Some(ReviewUnavailable::NoBars),
        _ => return Err(review_storage_error("unknown bars availability")),
    };
    Ok(Ok(StoredReview { bars_reason }))
}

#[utoipa::path(get, path = "/api/v1/backtests/{id}/review", operation_id = "backtest_review",
    params(("id" = i64, Path), ("visibility" = Option<BacktestVisibility>, Query)), responses(
        (status=200,body=BacktestReview),(status=404,body=ErrorBody),
        (status=422,body=ErrorBody),(status=500,body=ErrorBody)))]
pub(crate) async fn backtest_review(
    State(app): State<AppState>,
    Path(id): Path<String>,
    input: Result<Query<SeriesQuery>, QueryRejection>,
) -> Result<Json<BacktestReview>, ApiError> {
    let id = jobs::job_id(&id)?;
    let input = query(input)?;
    read(app, id, input.visibility, move |conn, access| {
        let (series, reason) = match access {
            Ok(_) => {
                let detail: String = conn
                    .query_row(
                        "SELECT series FROM backtest_reviews WHERE job_id=?1",
                        [id],
                        |row| row.get(0),
                    )
                    .map_err(review_storage_error)?;
                (Some(decode::<StoredSeries>(&detail)?), None)
            }
            Err(reason) => (None, Some(reason)),
        };
        Ok(BacktestReview {
            state: state(&reason),
            reason,
            account_kind: series.as_ref().map(|item| item.account_kind),
            price_basis: series.as_ref().map(|item| item.price_basis.clone()),
            benchmark_title: series
                .as_ref()
                .and_then(|item| item.benchmark_title.clone()),
            benchmark_reason: series.as_ref().and_then(|item| item.benchmark_reason),
            equity: series.map(|item| item.equity).unwrap_or_default(),
        })
    })
    .await
}

fn decode<T: DeserializeOwned>(data: &str) -> Result<T, ApiError> {
    serde_json::from_str(data).map_err(review_storage_error)
}

fn order_page<T: DeserializeOwned>(
    conn: &Connection,
    sql: &str,
    args: impl rusqlite::Params,
    limit: u32,
) -> Result<(Vec<T>, Option<i64>), ApiError> {
    let mut stmt = conn.prepare(sql).map_err(review_storage_error)?;
    let mut rows = stmt.query(args).map_err(review_storage_error)?;
    let mut items = Vec::new();
    let mut last = None;
    while let Some(row) = rows.next().map_err(review_storage_error)? {
        if items.len() == limit as usize {
            return Ok((items, last));
        }
        last = Some(row.get(0).map_err(review_storage_error)?);
        let detail: String = row.get(1).map_err(review_storage_error)?;
        items.push(decode(&detail)?);
    }
    Ok((items, None))
}

#[utoipa::path(get, path = "/api/v1/backtests/{id}/review/fills", operation_id = "backtest_review_fills",
    params(("id" = i64, Path), ("cursor" = Option<i64>, Query), ("limit" = Option<u32>, Query),
        ("instrument_id" = Option<String>, Query), ("start" = Option<NaiveDate>, Query),
        ("end" = Option<NaiveDate>, Query), ("visibility" = Option<BacktestVisibility>, Query)), responses(
        (status=200,body=BacktestReviewFills),(status=404,body=ErrorBody),
        (status=422,body=ErrorBody),(status=500,body=ErrorBody)))]
pub(crate) async fn backtest_review_fills(
    State(app): State<AppState>,
    Path(id): Path<String>,
    input: Result<Query<FillsQuery>, QueryRejection>,
) -> Result<Json<BacktestReviewFills>, ApiError> {
    let id = jobs::job_id(&id)?;
    let input = query(input)?;
    let (cursor, limit) = paging(input.cursor, input.limit)?;
    if input
        .start
        .zip(input.end)
        .is_some_and(|(start, end)| start > end)
        || input
            .instrument_id
            .as_deref()
            .is_some_and(|id| !research::instrument_valid(id))
    {
        return Err(jobs::invalid("Invalid fill range or XNYS instrument"));
    }
    read(app, id, input.visibility, move |conn, access| {
        let reason = access.err();
        let (items, next_cursor) = if reason.is_none() {
            order_page(conn,
                "SELECT sequence,detail FROM backtest_review_orders WHERE job_id=?1 AND kind='fill' AND sequence>?2
                 AND (?3 IS NULL OR instrument_id=?3) AND (?4 IS NULL OR session>=?4) AND (?5 IS NULL OR session<=?5)
                 ORDER BY sequence LIMIT ?6",
                params![id, cursor, input.instrument_id, input.start.map(|day| day.to_string()),
                    input.end.map(|day| day.to_string()), limit + 1],
                limit,
            )?
        } else {
            (Vec::new(), None)
        };
        Ok(BacktestReviewFills { state: state(&reason), reason, items, next_cursor })
    })
    .await
}

#[utoipa::path(get, path = "/api/v1/backtests/{id}/review/blocked", operation_id = "backtest_review_blocked",
    params(("id" = i64, Path), ("cursor" = Option<i64>, Query), ("limit" = Option<u32>, Query),
        ("reason" = Option<String>, Query), ("visibility" = Option<BacktestVisibility>, Query)), responses(
        (status=200,body=BacktestReviewBlocked),(status=404,body=ErrorBody),
        (status=422,body=ErrorBody),(status=500,body=ErrorBody)))]
pub(crate) async fn backtest_review_blocked(
    State(app): State<AppState>,
    Path(id): Path<String>,
    input: Result<Query<BlockedQuery>, QueryRejection>,
) -> Result<Json<BacktestReviewBlocked>, ApiError> {
    let id = jobs::job_id(&id)?;
    let input = query(input)?;
    let (cursor, limit) = paging(input.cursor, input.limit)?;
    if input.reason.as_deref().is_some_and(|reason| {
        !(1..=128).contains(&reason.len())
            || !reason
                .bytes()
                .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'_')
    }) {
        return Err(jobs::invalid("Invalid blocked order reason"));
    }
    read(app, id, input.visibility, move |conn, access| {
        let reason = access.err();
        let (items, next_cursor) = if reason.is_none() {
            order_page(conn,
                "SELECT sequence,detail FROM backtest_review_orders WHERE job_id=?1 AND kind='blocked' AND sequence>?2
                 AND (?3 IS NULL OR reason=?3) ORDER BY sequence LIMIT ?4",
                params![id, cursor, input.reason, limit + 1],
                limit,
            )?
        } else {
            (Vec::new(), None)
        };
        Ok(BacktestReviewBlocked { state: state(&reason), reason, items, next_cursor })
    })
    .await
}

#[utoipa::path(get, path = "/api/v1/backtests/{id}/review/bars", operation_id = "backtest_review_bars",
    params(("id" = i64, Path), ("instrument_id" = String, Query), ("start" = Option<NaiveDate>, Query),
        ("end" = Option<NaiveDate>, Query), ("padding" = Option<u32>, Query),
        ("visibility" = Option<BacktestVisibility>, Query)), responses(
        (status=200,body=BacktestReviewBars),(status=404,body=ErrorBody),
        (status=422,body=ErrorBody),(status=500,body=ErrorBody)))]
pub(crate) async fn backtest_review_bars(
    State(app): State<AppState>,
    Path(id): Path<String>,
    input: Result<Query<BarsQuery>, QueryRejection>,
) -> Result<Json<BacktestReviewBars>, ApiError> {
    let id = jobs::job_id(&id)?;
    let input = query(input)?;
    let padding = input.padding.unwrap_or(0);
    let range = input.start.zip(input.end);
    if !research::instrument_valid(&input.instrument_id)
        || padding > 20
        || input.start.is_some() != input.end.is_some()
        || (range.is_none() && padding != 0)
        || range.is_some_and(|(start, end)| start > end)
    {
        return Err(jobs::invalid(
            "Use an XNYS instrument and optional ordered start/end dates with 0–20 padding bars",
        ));
    }
    read(app, id, input.visibility, move |conn, access| {
        let reason = match access {
            Ok(review) => review.bars_reason,
            Err(reason) => Some(reason),
        };
        let instrument_id = input.instrument_id;
        let bars = if reason.is_none() {
            read_bars(conn, id, &instrument_id, range, padding)?
        } else {
            Vec::new()
        };
        let reason = reason.or_else(|| bars.is_empty().then_some(ReviewUnavailable::NoBars));
        Ok(BacktestReviewBars {
            state: state(&reason),
            reason,
            instrument_id,
            bars,
        })
    })
    .await
}

fn read_bars(
    conn: &Connection,
    id: i64,
    instrument: &str,
    range: Option<(NaiveDate, NaiveDate)>,
    padding: u32,
) -> Result<Vec<ReviewBar>, ApiError> {
    let mut bars = Vec::new();
    let mut collect = |sql, args: &[&dyn rusqlite::ToSql]| -> Result<(), ApiError> {
        let mut stmt = conn.prepare(sql).map_err(review_storage_error)?;
        let mut rows = stmt.query(args).map_err(review_storage_error)?;
        while let Some(row) = rows.next().map_err(review_storage_error)? {
            let value: String = row.get(0).map_err(review_storage_error)?;
            bars.push(decode(&value)?);
        }
        Ok(())
    };
    if let Some((start, end)) = range {
        let start = start.to_string();
        let end = end.to_string();
        let covers_range: bool = conn.query_row(
            "SELECT EXISTS(SELECT 1 FROM backtest_review_bars WHERE job_id=?1 AND instrument_id=?2 AND session BETWEEN ?3 AND ?4)",
            params![id, instrument, start, end], |row| row.get(0),
        ).map_err(review_storage_error)?;
        if covers_range {
            collect(
                "WITH before AS (
                    SELECT session,detail FROM backtest_review_bars WHERE job_id=?1 AND instrument_id=?2 AND session<?3
                    ORDER BY session DESC LIMIT ?5
                 ), after AS (
                    SELECT session,detail FROM backtest_review_bars WHERE job_id=?1 AND instrument_id=?2 AND session>?4
                    ORDER BY session ASC LIMIT ?5
                 )
                 SELECT detail FROM (
                    SELECT * FROM before UNION ALL
                    SELECT session,detail FROM backtest_review_bars WHERE job_id=?1 AND instrument_id=?2 AND session BETWEEN ?3 AND ?4
                    UNION ALL SELECT * FROM after
                 ) ORDER BY session",
                &[&id, &instrument, &start, &end, &padding],
            )?;
        }
    } else {
        collect(
            "SELECT detail FROM backtest_review_bars WHERE job_id=?1 AND instrument_id=?2 ORDER BY session",
            &[&id, &instrument],
        )?;
    }
    Ok(bars)
}
