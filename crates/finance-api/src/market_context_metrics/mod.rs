//! Point-in-time market metrics over explicitly supplied research inputs.

mod breadth;
mod derivatives;
mod liquidity;
mod math;
mod options;
mod relative;

pub use breadth::{BreadthBar, BreadthFrame, BreadthInput, BreadthMember, BreadthResult};
pub use derivatives::{
    BasisInput, BasisResult, FundingInput, OpenInterestResult, PerpetualInput, PerpetualResult,
};
pub use liquidity::{LiquidityInput, LiquidityObservation, LiquidityResult};
pub use options::{
    DatedOptionValue, ImpliedVolatilityInput, ImpliedVolatilityResult, IvHistoryResult, IvLeg,
    IvSkewInput, IvSkewResult, OptionChainInput, OptionChainResult, OptionContract, OptionRight,
    PutCallResult,
};
pub use relative::{RelativeInput, RelativeResult};

use crate::{ApiError, ErrorBody, error};
use axum::{
    Json, Router,
    extract::{DefaultBodyLimit, rejection::JsonRejection},
    http::StatusCode,
    routing::post,
};
use chrono::{DateTime, Utc};
use finance_market_protocol::{DecimalText, InstrumentId, Token};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

const MODEL_VERSION: &str = "market-context-v1";
const MAX_OBSERVATIONS: usize = 2_521;
const MAX_REQUEST_BYTES: usize = 8 * 1024 * 1024;

/// Identifies the caller's normalized source and value convention.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct SeriesIdentity {
    pub instrument_id: InstrumentId,
    pub source: Token,
    pub product: Token,
    pub unit: Token,
    pub basis: Token,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ObservationTime {
    pub observed_at: DateTime<Utc>,
    pub first_available_ts: DateTime<Utc>,
}

impl ObservationTime {
    fn validate(self, as_of: DateTime<Utc>) -> Result<(), MetricError> {
        require(
            self.observed_at <= self.first_available_ts && self.first_available_ts <= as_of,
            "observation or publication time is after the permitted cutoff",
        )
    }
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ValueObservation {
    pub time: ObservationTime,
    pub value: DecimalText,
}

#[derive(Debug, Clone, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ReferenceValue {
    pub series: SeriesIdentity,
    pub observation: ValueObservation,
}

#[derive(Debug, Clone, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ValueSeries {
    pub series: SeriesIdentity,
    pub observations: Vec<ValueObservation>,
}

impl ValueSeries {
    fn validate(&self, as_of: DateTime<Utc>) -> Result<(), MetricError> {
        validate_times(
            self.observations.iter().map(|observation| observation.time),
            as_of,
        )
    }
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ContextRequest {
    pub as_of: DateTime<Utc>,
    pub input: MetricInput,
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(
    tag = "metric",
    content = "data",
    rename_all = "snake_case",
    deny_unknown_fields
)]
pub enum MetricInput {
    Perpetual(PerpetualInput),
    Breadth(BreadthInput),
    Relative(RelativeInput),
    OptionChain(OptionChainInput),
    ImpliedVolatility(ImpliedVolatilityInput),
    Liquidity(LiquidityInput),
}

#[derive(Debug, Serialize, ToSchema)]
pub struct ContextResponse {
    pub as_of: DateTime<Utc>,
    pub model_version: &'static str,
    pub result: MetricOutput,
}

#[derive(Debug, Serialize, ToSchema)]
#[serde(tag = "metric", content = "data", rename_all = "snake_case")]
pub enum MetricOutput {
    Perpetual(PerpetualResult),
    Breadth(BreadthResult),
    Relative(RelativeResult),
    OptionChain(OptionChainResult),
    ImpliedVolatility(ImpliedVolatilityResult),
    Liquidity(LiquidityResult),
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MetricError {
    InvalidInput(&'static str),
    NumericOverflow,
}

impl std::fmt::Display for MetricError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::InvalidInput(message) => f.write_str(message),
            Self::NumericOverflow => f.write_str("result exceeds the exact decimal output domain"),
        }
    }
}

impl std::error::Error for MetricError {}

fn require(condition: bool, message: &'static str) -> Result<(), MetricError> {
    if condition {
        Ok(())
    } else {
        Err(MetricError::InvalidInput(message))
    }
}

fn validate_times(
    times: impl ExactSizeIterator<Item = ObservationTime>,
    as_of: DateTime<Utc>,
) -> Result<(), MetricError> {
    require(
        (1..=MAX_OBSERVATIONS).contains(&times.len()),
        "series must contain between 1 and 2521 observations",
    )?;
    let mut previous = None;
    for time in times {
        time.validate(as_of)?;
        require(
            previous.is_none_or(|previous| previous < time.observed_at),
            "observation times must be unique and strictly increasing",
        )?;
        previous = Some(time.observed_at);
    }
    Ok(())
}

/// Compute metrics over revision-resolved observations already authorized by the caller.
pub fn evaluate(request: ContextRequest) -> Result<ContextResponse, MetricError> {
    let as_of = request.as_of;
    let result = match request.input {
        MetricInput::Perpetual(input) => {
            MetricOutput::Perpetual(derivatives::calculate(input, as_of)?)
        }
        MetricInput::Breadth(input) => MetricOutput::Breadth(breadth::calculate(input, as_of)?),
        MetricInput::Relative(input) => MetricOutput::Relative(relative::calculate(input, as_of)?),
        MetricInput::OptionChain(input) => MetricOutput::OptionChain(options::chain(input, as_of)?),
        MetricInput::ImpliedVolatility(input) => {
            MetricOutput::ImpliedVolatility(options::implied_volatility(input, as_of)?)
        }
        MetricInput::Liquidity(input) => {
            MetricOutput::Liquidity(liquidity::calculate(input, as_of)?)
        }
    };
    Ok(ContextResponse {
        as_of,
        model_version: MODEL_VERSION,
        result,
    })
}

pub(crate) fn routes<S: Clone + Send + Sync + 'static>() -> Router<S> {
    Router::new()
        .route("/api/v1/research/market-metrics", post(calculate))
        .layer(DefaultBodyLimit::max(MAX_REQUEST_BYTES))
}

#[utoipa::path(
    post, path = "/api/v1/research/market-metrics", request_body = ContextRequest,
    responses(
        (status = 200, body = ContextResponse),
        (status = 400, body = ErrorBody),
        (status = 413, body = ErrorBody),
        (status = 415, body = ErrorBody),
        (status = 422, body = ErrorBody),
        (status = 500, body = ErrorBody)
    )
)]
pub(crate) async fn calculate(
    input: Result<Json<ContextRequest>, JsonRejection>,
) -> Result<Json<ContextResponse>, ApiError> {
    let Json(request) = input.map_err(|rejection| {
        error(
            rejection.status(),
            "invalid_market_metric_request",
            "Invalid market metric request",
        )
    })?;
    let result = tokio::task::spawn_blocking(move || evaluate(request))
        .await
        .map_err(|_| {
            error(
                StatusCode::INTERNAL_SERVER_ERROR,
                "market_metric_failed",
                "Market metric calculation failed",
            )
        })?;
    result.map(Json).map_err(|failure| match failure {
        MetricError::InvalidInput(message) => error(
            StatusCode::BAD_REQUEST,
            "invalid_market_metric_input",
            message,
        ),
        MetricError::NumericOverflow => error(
            StatusCode::UNPROCESSABLE_ENTITY,
            "market_metric_overflow",
            "Market metric exceeds the decimal output domain",
        ),
    })
}
