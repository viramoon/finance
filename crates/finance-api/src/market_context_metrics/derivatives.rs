use chrono::{DateTime, Utc};
use finance_market_protocol::{DecimalText, InstrumentId};
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use super::{
    MetricError, ObservationTime, ReferenceValue, SeriesIdentity, ValueSeries,
    math::{amount, coefficient, optional_ratio, ratio},
    require,
};

#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct FundingInput {
    pub rate: ReferenceValue,
    pub interval_seconds: u32,
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct BasisInput {
    pub derivative: ReferenceValue,
    pub reference: ReferenceValue,
    /// Maximum difference between the two measurement clocks.
    pub max_skew_ms: u32,
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct PerpetualInput {
    pub instrument_id: InstrumentId,
    pub open_interest: Option<ValueSeries>,
    pub funding: Option<FundingInput>,
    pub basis: Option<BasisInput>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct OpenInterestResult {
    pub series: SeriesIdentity,
    pub time: ObservationTime,
    pub quantity: DecimalText,
    pub previous_time: Option<ObservationTime>,
    pub change: Option<DecimalText>,
    pub change_ratio: Option<DecimalText>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct BasisResult {
    pub derivative: ReferenceValue,
    pub reference: ReferenceValue,
    pub difference: DecimalText,
    pub ratio: DecimalText,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct PerpetualResult {
    pub instrument_id: InstrumentId,
    pub open_interest: Option<OpenInterestResult>,
    pub funding: Option<FundingInput>,
    pub basis: Option<BasisResult>,
}

pub(super) fn calculate(
    input: PerpetualInput,
    as_of: DateTime<Utc>,
) -> Result<PerpetualResult, MetricError> {
    require(
        input.open_interest.is_some() || input.funding.is_some() || input.basis.is_some(),
        "provide open interest, funding, or basis inputs",
    )?;
    let open_interest = input
        .open_interest
        .map(|series| {
            require(
                series.series.instrument_id == input.instrument_id,
                "open interest must refer to the requested contract",
            )?;
            series.validate(as_of)?;
            require(
                series
                    .observations
                    .iter()
                    .all(|point| point.value.value() >= rust_decimal::Decimal::ZERO),
                "open interest cannot be negative",
            )?;
            let window = &series.observations;
            let latest = &window[window.len() - 1];
            let previous = window.len().checked_sub(2).map(|index| &window[index]);
            let (change, change_ratio) = if let Some(previous) = previous {
                let previous = coefficient(&previous.value);
                let difference = coefficient(&latest.value) - &previous;
                (
                    Some(amount(&difference)?),
                    optional_ratio(&difference, &previous)?,
                )
            } else {
                (None, None)
            };
            Ok(OpenInterestResult {
                series: series.series,
                time: latest.time,
                quantity: latest.value.clone(),
                previous_time: previous.map(|value| value.time),
                change,
                change_ratio,
            })
        })
        .transpose()?;
    if let Some(funding) = &input.funding {
        funding.rate.observation.time.validate(as_of)?;
        require(
            funding.rate.series.instrument_id == input.instrument_id
                && funding.interval_seconds > 0
                && funding.rate.series.unit.as_str() == "ratio",
            "funding requires the requested contract and a signed ratio per positive interval",
        )?;
    }
    let basis = input
        .basis
        .map(|basis| evaluate_basis(basis, &input.instrument_id, as_of))
        .transpose()?;
    Ok(PerpetualResult {
        instrument_id: input.instrument_id,
        open_interest,
        funding: input.funding,
        basis,
    })
}

fn evaluate_basis(
    input: BasisInput,
    instrument_id: &InstrumentId,
    as_of: DateTime<Utc>,
) -> Result<BasisResult, MetricError> {
    let derivative_time = input.derivative.observation.time;
    let reference_time = input.reference.observation.time;
    derivative_time.validate(as_of)?;
    reference_time.validate(as_of)?;
    let skew = (derivative_time.observed_at - reference_time.observed_at).abs();
    require(
        input.derivative.series.instrument_id == *instrument_id
            && input.derivative.series != input.reference.series
            && input.derivative.series.unit == input.reference.series.unit
            && skew <= chrono::TimeDelta::milliseconds(i64::from(input.max_skew_ms)),
        "basis requires distinct comparable derivative and reference prices within the time tolerance",
    )?;
    require(
        input.derivative.observation.value.value() > rust_decimal::Decimal::ZERO
            && input.reference.observation.value.value() > rust_decimal::Decimal::ZERO,
        "basis inputs must be positive prices",
    )?;
    let reference = coefficient(&input.reference.observation.value);
    let difference = coefficient(&input.derivative.observation.value) - &reference;
    Ok(BasisResult {
        derivative: input.derivative,
        reference: input.reference,
        difference: amount(&difference)?,
        ratio: ratio(&difference, &reference)?,
    })
}
