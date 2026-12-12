//! Point-in-time market analytics over a bounded, authorized F3 WAL range.

mod book;
mod precision;
mod trades;

use std::{collections::HashMap, path::Path};

use axum::{
    Json, Router,
    extract::{Query, State, rejection::QueryRejection},
    http::StatusCode,
    routing::get,
};
use chrono::Utc;
use finance_collector::{
    market_ingress::{ProductPolicy, recording_policy, wal_root},
    market_wal::{MAX_REPLAY_RECORDS, WalReader},
};
use finance_market_protocol::{
    DecimalText, Event, InstrumentId, MarketMessage, Message, Token, U64Text,
};
use num_bigint_dig::BigInt;
use num_traits::Signed;
use serde::{Deserialize, Serialize};
use utoipa::{IntoParams, ToSchema};

use crate::{ApiError, AppState, ErrorBody, error};

const MAX_WAL_RANGE: u64 = 32768;
const MAX_BUCKETS: u64 = 1024;
const MAX_BOOK_LEVELS_READ: usize = 500_000;
const SECOND_NS: u64 = 1_000_000_000;

#[derive(Deserialize, IntoParams)]
#[serde(deny_unknown_fields)]
#[into_params(parameter_in = Query)]
pub(crate) struct AnalyticsQuery {
    #[param(inline)]
    source: Token,
    #[param(inline)]
    product: Token,
    #[param(inline)]
    instrument_id: InstrumentId,
    /// Inclusive window start, UTC Unix nanoseconds.
    #[param(inline)]
    start: U64Text,
    /// Exclusive window end, UTC Unix nanoseconds.
    #[param(inline)]
    end: U64Text,
    /// Exclusive WAL cursor. Include any preceding snapshot needed to seed the book.
    #[param(inline)]
    after: Option<U64Text>,
    /// Inclusive durable WAL cursor. Defaults to the cutoff observed at request time.
    #[param(inline)]
    through: Option<U64Text>,
    /// Inclusive point-in-time availability cutoff, UTC Unix nanoseconds.
    #[param(inline)]
    as_of: Option<U64Text>,
    /// Time bucket width in nanoseconds. Defaults to the entire window.
    #[param(inline)]
    bucket_ns: Option<U64Text>,
    /// Optional price bucket width. The grid is anchored at zero.
    #[param(inline)]
    price_step: Option<DecimalText>,
    #[param(default = 70, minimum = 1, maximum = 100)]
    value_area_percent: Option<u8>,
    /// Trade stream channel. Defaults to trades.
    #[param(inline)]
    trade_channel: Option<Token>,
    /// Order book channel. Defaults to depth for Binance and book otherwise.
    #[param(inline)]
    book_channel: Option<Token>,
    /// Hypothetical sweep size in source quantity units on each side.
    #[param(inline)]
    sweep_quantity: Option<DecimalText>,
    /// Midpoint impact horizon in nanoseconds. Defaults to one second.
    #[param(inline)]
    impact_horizon_ns: Option<U64Text>,
    /// Maximum quote age in nanoseconds. Defaults to five seconds.
    #[param(inline)]
    max_quote_age_ns: Option<U64Text>,
    #[param(default = 10, minimum = 1, maximum = 10000)]
    depth_bps: Option<u16>,
    #[param(default = 5, minimum = 1, maximum = 100)]
    book_levels: Option<u16>,
}

struct AnalyticsWindow {
    start: u64,
    end: u64,
    as_of: u64,
    bucket_ns: u64,
    price_step: Option<BigInt>,
    value_area_percent: u8,
    trade_channel: Token,
    book_channel: Token,
    sweep_quantity: Option<BigInt>,
    impact_horizon_ns: u64,
    max_quote_age_ns: u64,
    depth_bps: u16,
    book_levels: usize,
}

impl AnalyticsWindow {
    fn contains(&self, ts: u64) -> bool {
        (self.start..self.end).contains(&ts)
    }

    fn from_query(query: &AnalyticsQuery, now: u64) -> Result<Self, ApiError> {
        let (start, end) = (query.start.get(), query.end.get());
        let as_of = query.as_of.map_or(now, U64Text::get);
        if start >= end || end > as_of || as_of > now {
            return Err(bad_query("Require start < end <= as_of <= server time"));
        }
        let duration = end - start;
        let bucket_ns = query.bucket_ns.map_or(duration, U64Text::get);
        if bucket_ns == 0 || duration.div_ceil(bucket_ns) > MAX_BUCKETS {
            return Err(bad_query(
                "Require a positive bucket width and at most 1024 time buckets",
            ));
        }
        let price_step = query.price_step.as_ref().map(precision::amount);
        let sweep_quantity = query.sweep_quantity.as_ref().map(precision::amount);
        if price_step
            .iter()
            .chain(&sweep_quantity)
            .any(|value| !value.is_positive())
        {
            return Err(bad_query("Price step and sweep quantity must be positive"));
        }
        let trade_channel = query
            .trade_channel
            .clone()
            .unwrap_or_else(|| "trades".parse().expect("valid channel"));
        let book_channel = query.book_channel.clone().unwrap_or_else(|| {
            let channel = if query.source.as_str() == "binance" {
                "depth"
            } else {
                "book"
            };
            channel.parse().expect("valid channel")
        });
        if trade_channel == book_channel {
            return Err(bad_query("Trade and book channels must be distinct"));
        }
        let impact_horizon_ns = query.impact_horizon_ns.map_or(SECOND_NS, U64Text::get);
        let max_quote_age_ns = query.max_quote_age_ns.map_or(5 * SECOND_NS, U64Text::get);
        let value_area_percent = query.value_area_percent.unwrap_or(70);
        let depth_bps = query.depth_bps.unwrap_or(10);
        let book_levels = query.book_levels.unwrap_or(5);
        if !(1..=100).contains(&value_area_percent)
            || !(1..=10000).contains(&depth_bps)
            || !(1..=100).contains(&book_levels)
            || impact_horizon_ns == 0
            || max_quote_age_ns == 0
        {
            return Err(bad_query("Analytics parameters are out of range"));
        }
        Ok(Self {
            start,
            end,
            as_of,
            bucket_ns,
            price_step,
            value_area_percent,
            trade_channel,
            book_channel,
            sweep_quantity,
            impact_horizon_ns,
            max_quote_age_ns,
            depth_bps,
            book_levels: usize::from(book_levels),
        })
    }
}

#[derive(Serialize, ToSchema)]
struct CoverageGap {
    #[schema(inline)]
    channel: Token,
    #[schema(inline)]
    from: U64Text,
    #[schema(inline)]
    to: U64Text,
    reason: String,
}

#[derive(Serialize, ToSchema)]
struct AnalyticsCoverage {
    /// Replayed cursor range did not start at the beginning of the durable history.
    prior_wal_omitted: bool,
    gaps: Vec<CoverageGap>,
    /// Breaks in observed sequence within the selected WAL range and availability cutoff.
    #[schema(inline)]
    broken_successors: U64Text,
    /// Corrections for which the selected and available WAL range did not include the target.
    #[schema(inline)]
    unmatched_corrections: U64Text,
}

#[derive(Serialize, ToSchema)]
pub(crate) struct MarketAnalytics {
    access: ProductPolicy,
    #[schema(inline)]
    instrument_id: InstrumentId,
    #[schema(inline)]
    trade_channel: Token,
    #[schema(inline)]
    book_channel: Token,
    #[schema(inline)]
    start: U64Text,
    #[schema(inline)]
    end: U64Text,
    #[schema(inline)]
    as_of: U64Text,
    #[schema(inline)]
    after: U64Text,
    #[schema(inline)]
    through: U64Text,
    #[schema(inline)]
    durable_through: U64Text,
    coverage: AnalyticsCoverage,
    #[schema(required = true)]
    trades: Option<trades::TradeAnalytics>,
    #[schema(required = true)]
    book: Option<book::BookAnalytics>,
}

struct Observed {
    event: Event,
    break_before: bool,
}

struct WindowTooLarge;

fn bad_query(message: &str) -> ApiError {
    error(
        StatusCode::BAD_REQUEST,
        "market_analytics_query_invalid",
        message,
    )
}

fn missing_product() -> ApiError {
    error(
        StatusCode::NOT_FOUND,
        "market_product_not_found",
        "No recorded market product authorized for derived analytics",
    )
}

fn storage_error() -> ApiError {
    error(
        StatusCode::INTERNAL_SERVER_ERROR,
        "market_storage_error",
        "Cannot read committed market data",
    )
}

fn too_large() -> ApiError {
    error(
        StatusCode::UNPROCESSABLE_ENTITY,
        "market_analytics_window_too_large",
        "Narrow the WAL or time window, or increase the price step",
    )
}

fn message_book_levels(message: &Message) -> usize {
    match message {
        Message::Snapshot(book) => book.bids.len() + book.asks.len(),
        Message::Delta(delta) => delta.updates.len(),
        Message::Correction(correction) => match &correction.replacement {
            MarketMessage::Snapshot(book) => book.bids.len() + book.asks.len(),
            MarketMessage::Delta(delta) => delta.updates.len(),
            _ => 0,
        },
        _ => 0,
    }
}

fn observed_events(
    reader: &WalReader,
    access: &ProductPolicy,
    id: &InstrumentId,
    window: &AnalyticsWindow,
    after: u64,
    through: u64,
) -> Result<(Vec<Observed>, AnalyticsCoverage), ApiError> {
    let mut cursor = after;
    let mut result = Vec::<Observed>::new();
    let mut locations = HashMap::<_, usize>::new();
    let mut corrections = Vec::new();
    let mut previous = HashMap::<Token, usize>::new();
    let mut coverage = AnalyticsCoverage {
        prior_wal_omitted: after > 0,
        gaps: Vec::new(),
        broken_successors: 0.into(),
        unmatched_corrections: 0.into(),
    };
    let mut broken = 0;
    let mut unmatched = 0;
    let mut book_levels = 0;
    while cursor < through {
        let limit = (through - cursor).min(MAX_REPLAY_RECORDS as u64) as usize;
        let records = reader
            .read_after(cursor, limit)
            .map_err(|_| storage_error())?;
        if records.is_empty() {
            return Err(storage_error());
        }
        for record in records {
            if record.position.get() != cursor + 1 || record.event.license != access.license {
                return Err(storage_error());
            }
            cursor = record.position.get();
            let mut event = record.event;
            if event.first_available_ts.get() > window.as_of
                || &event.instrument_id != id
                || (event.channel != window.trade_channel && event.channel != window.book_channel)
            {
                continue;
            }
            // The reader and filters already pin source, product and instrument.
            // As in the projector, only the receipt clock may change on redelivery.
            let position = (event.channel.clone(), event.epoch, event.seq);
            if let Some(&index) = locations.get(&position) {
                let original = &result[index].event;
                event.receive_ts = original.receive_ts;
                if event != *original {
                    return Err(error(
                        StatusCode::INTERNAL_SERVER_ERROR,
                        "market_storage_error",
                        "Conflicting market events at the same stream position",
                    ));
                }
                continue;
            }
            let broken_before = previous
                .get(&event.channel)
                .is_some_and(|&index| event.validate_successor(&result[index].event).is_err());
            broken += u64::from(broken_before);
            previous.insert(event.channel.clone(), result.len());
            book_levels += message_book_levels(&event.message);
            if book_levels > MAX_BOOK_LEVELS_READ {
                return Err(too_large());
            }
            if let Message::Gap(gap) = &event.message
                && gap.to_ts.get() >= window.start
                && gap.from_ts.get() < window.end
            {
                coverage.gaps.push(CoverageGap {
                    channel: event.channel.clone(),
                    from: gap.from_ts,
                    to: gap.to_ts,
                    reason: gap.reason.as_str().into(),
                });
            }
            if let Message::Correction(correction) = &event.message {
                let key = (
                    event.channel.clone(),
                    correction.target_epoch,
                    correction.target_seq,
                );
                if let Some(&index) = locations.get(&key)
                    && !matches!(result[index].event.message, Message::Correction(_))
                {
                    corrections.push((index, result.len()));
                } else {
                    unmatched += 1;
                }
            }
            locations.insert(position, result.len());
            result.push(Observed {
                event,
                break_before: broken_before,
            });
        }
    }
    // Preserve original envelopes for retry comparison across the entire WAL
    // range, then apply unique corrections in delivery order.
    for (index, update) in corrections {
        let (prior, rest) = result.split_at_mut(update);
        let target = &mut prior[index].event;
        let event = &rest[0].event;
        let Message::Correction(correction) = &event.message else {
            unreachable!("only correction positions are queued")
        };
        let replacement: Message = correction.replacement.clone().into();
        if std::mem::discriminant(&target.message) != std::mem::discriminant(&replacement)
            || target.revision >= event.revision
        {
            return Err(storage_error());
        }
        target.message = replacement;
        target.exchange_ts = event.exchange_ts;
        target.first_available_ts = event.first_available_ts;
        target.revision = event.revision;
    }
    coverage.broken_successors = broken.into();
    coverage.unmatched_corrections = unmatched.into();
    Ok((result, coverage))
}

fn calculate(
    root: &Path,
    query: AnalyticsQuery,
    window: AnalyticsWindow,
) -> Result<MarketAnalytics, ApiError> {
    let access = recording_policy(root, &query.source, &query.product)
        .map_err(|_| storage_error())?
        .filter(|policy| policy.derive_non_display)
        .ok_or_else(missing_product)?;
    let reader = WalReader::open(
        &wal_root(root),
        query.source.as_str(),
        query.product.as_str(),
    )
    .map_err(|_| storage_error())?;
    let durable = reader.durable_position();
    let through = query.through.map_or(durable, U64Text::get);
    let after = query.after.map_or(0, U64Text::get);
    if after > through || through > durable {
        return Err(bad_query("Require after <= through <= durable_through"));
    }
    if through - after > MAX_WAL_RANGE {
        return Err(too_large());
    }
    let (events, coverage) = observed_events(
        &reader,
        &access,
        &query.instrument_id,
        &window,
        after,
        through,
    )?;
    let trades = trades::summarize(&events, &window).map_err(|_| too_large())?;
    let book = book::summarize(&events, &window);
    Ok(MarketAnalytics {
        access,
        instrument_id: query.instrument_id,
        trade_channel: window.trade_channel,
        book_channel: window.book_channel,
        start: window.start.into(),
        end: window.end.into(),
        as_of: window.as_of.into(),
        after: after.into(),
        through: through.into(),
        durable_through: durable.into(),
        coverage,
        trades,
        book,
    })
}

pub(crate) fn routes() -> Router<AppState> {
    Router::new().route("/api/v1/market/analytics", get(analytics))
}

#[utoipa::path(
    get,
    path = "/api/v1/market/analytics",
    params(AnalyticsQuery),
    responses(
        (status = 200, body = MarketAnalytics),
        (status = 400, body = ErrorBody),
        (status = 404, body = ErrorBody),
        (status = 422, body = ErrorBody),
        (status = 500, body = ErrorBody)
    )
)]
pub(crate) async fn analytics(
    State(state): State<AppState>,
    query: Result<Query<AnalyticsQuery>, QueryRejection>,
) -> Result<Json<MarketAnalytics>, ApiError> {
    let Query(query) =
        query.map_err(|_| bad_query("Missing or invalid market analytics parameters"))?;
    let now = Utc::now()
        .timestamp_nanos_opt()
        .and_then(|ts| u64::try_from(ts).ok())
        .ok_or_else(storage_error)?;
    let window = AnalyticsWindow::from_query(&query, now)?;
    tokio::task::spawn_blocking(move || calculate(&state.data_root, query, window))
        .await
        .map_err(|_| storage_error())?
        .map(Json)
}
