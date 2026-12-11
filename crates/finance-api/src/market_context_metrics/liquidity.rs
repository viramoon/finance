use chrono::{DateTime, Utc};
use finance_market_protocol::DecimalText;
use num_bigint_dig::BigInt;
use num_traits::{Signed, Zero};
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use super::{
    MetricError, ObservationTime, ReferenceValue, SeriesIdentity,
    math::{coefficient, optional_ratio, scaled_ratio},
    require, validate_times,
};
use crate::indicators::math::{internal_mantissa, rounded_quotient};

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct LiquidityObservation {
    pub time: ObservationTime,
    pub quantity: DecimalText,
    pub quote_notional: Option<DecimalText>,
    pub return_ratio: Option<DecimalText>,
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct LiquidityInput {
    /// Source for closed, non-overlapping sessions.
    pub series: SeriesIdentity,
    pub quote_notional_unit: finance_market_protocol::Token,
    pub sessions: Vec<LiquidityObservation>,
    /// Latest float known when the most recent session became available, in the quantity unit.
    pub free_float: Option<ReferenceValue>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct LiquidityResult {
    pub series: SeriesIdentity,
    pub quote_notional_unit: finance_market_protocol::Token,
    pub end: ObservationTime,
    pub traded_quantity: DecimalText,
    pub traded_quote_notional: Option<DecimalText>,
    pub average_daily_volume: DecimalText,
    pub average_daily_quote_notional: Option<DecimalText>,
    pub share_turnover_ratio: Option<DecimalText>,
    pub amihud: Option<DecimalText>,
    pub sessions: usize,
    pub quote_notional_sessions: usize,
    pub amihud_sessions: usize,
    pub free_float: Option<ReferenceValue>,
}

pub(super) fn calculate(
    input: LiquidityInput,
    as_of: DateTime<Utc>,
) -> Result<LiquidityResult, MetricError> {
    validate_times(input.sessions.iter().map(|session| session.time), as_of)?;
    let last = &input.sessions[input.sessions.len() - 1];
    let mut total_quantity = BigInt::zero();
    let mut total_notional = BigInt::zero();
    let mut total_illiquidity = BigInt::zero();
    let mut quote_notional_sessions = 0;
    let mut amihud_sessions = 0;
    let internal_unit = internal_mantissa(Decimal::ONE);
    for session in &input.sessions {
        require(
            session.quantity.value() >= Decimal::ZERO
                && session
                    .quote_notional
                    .as_ref()
                    .is_none_or(|value| value.value() >= Decimal::ZERO),
            "volume and quote notional cannot be negative",
        )?;
        total_quantity += coefficient(&session.quantity);
        if let Some(notional) = &session.quote_notional {
            let notional = coefficient(notional);
            total_notional += &notional;
            quote_notional_sessions += 1;
            if let Some(return_ratio) = &session.return_ratio
                && !notional.is_zero()
            {
                total_illiquidity += rounded_quotient(
                    &(coefficient(return_ratio).abs() * &internal_unit),
                    &notional,
                );
                amihud_sessions += 1;
            }
        }
    }
    let share_turnover_ratio = if let Some(free_float) = &input.free_float {
        free_float
            .observation
            .time
            .validate(last.time.first_available_ts)?;
        require(
            free_float.observation.time.observed_at <= last.time.observed_at
                && free_float.series.instrument_id == input.series.instrument_id
                && free_float.series.unit == input.series.unit
                && free_float.observation.value.value() >= Decimal::ZERO,
            "float must be known for the latest session and in the same share unit",
        )?;
        optional_ratio(
            &coefficient(&last.quantity),
            &coefficient(&free_float.observation.value),
        )?
    } else {
        None
    };
    let sessions = input.sessions.len();
    let average_daily_quote_notional = (quote_notional_sessions > 0)
        .then(|| scaled_ratio(&total_notional, &BigInt::from(quote_notional_sessions)))
        .transpose()?;
    let amihud = if amihud_sessions == 0 {
        None
    } else {
        optional_ratio(&total_illiquidity, &(internal_unit * amihud_sessions))?
    };
    Ok(LiquidityResult {
        series: input.series,
        quote_notional_unit: input.quote_notional_unit,
        end: last.time,
        traded_quantity: last.quantity.clone(),
        traded_quote_notional: last.quote_notional.clone(),
        average_daily_volume: scaled_ratio(&total_quantity, &BigInt::from(sessions))?,
        average_daily_quote_notional,
        share_turnover_ratio,
        amihud,
        sessions,
        quote_notional_sessions,
        amihud_sessions,
        free_float: input.free_float,
    })
}
