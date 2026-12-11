use chrono::{DateTime, Utc};
use finance_market_protocol::DecimalText;
use num_bigint_dig::BigInt;
use num_traits::Zero;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use super::{
    MetricError, SeriesIdentity, ValueSeries,
    math::{coefficient, correlation, internal_return, optional_ratio, ratio},
    require,
};

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct RelativeInput {
    pub instrument: ValueSeries,
    pub benchmark: ValueSeries,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct RelativeResult {
    pub instrument: SeriesIdentity,
    pub benchmark: SeriesIdentity,
    pub start: DateTime<Utc>,
    pub end: DateTime<Utc>,
    pub price_ratio: DecimalText,
    /// Relative wealth from equal initial values. One denotes equal performance.
    pub relative_wealth: DecimalText,
    pub return_difference: DecimalText,
    pub paired_returns: usize,
    pub correlation: Option<DecimalText>,
    pub beta: Option<DecimalText>,
}

#[derive(Default)]
struct Moments {
    instrument_sum: BigInt,
    benchmark_sum: BigInt,
    instrument_squares: BigInt,
    benchmark_squares: BigInt,
    products: BigInt,
}

impl Moments {
    fn add(&mut self, instrument: BigInt, benchmark: BigInt) {
        self.instrument_squares += &instrument * &instrument;
        self.benchmark_squares += &benchmark * &benchmark;
        self.products += &instrument * &benchmark;
        self.instrument_sum += instrument;
        self.benchmark_sum += benchmark;
    }
}

pub(super) fn calculate(
    input: RelativeInput,
    as_of: DateTime<Utc>,
) -> Result<RelativeResult, MetricError> {
    input.instrument.validate(as_of)?;
    input.benchmark.validate(as_of)?;
    let instrument = &input.instrument.observations;
    let benchmark = &input.benchmark.observations;
    require(
        input.instrument.series != input.benchmark.series
            && input.instrument.series.unit == input.benchmark.series.unit
            && input.instrument.series.basis == input.benchmark.series.basis,
        "relative metrics require distinct series with the same quote unit and price basis",
    )?;
    require(
        instrument.len() == benchmark.len()
            && instrument.iter().zip(benchmark).all(|(left, right)| {
                left.time.observed_at == right.time.observed_at
                    && left.value.value() > Decimal::ZERO
                    && right.value.value() > Decimal::ZERO
            }),
        "relative metrics require exactly aligned times and positive prices",
    )?;

    let mut moments = Moments::default();
    for (instrument, benchmark) in instrument.windows(2).zip(benchmark.windows(2)) {
        moments.add(
            internal_return(&instrument[1].value, &instrument[0].value),
            internal_return(&benchmark[1].value, &benchmark[0].value),
        );
    }
    let count = instrument.len() - 1;
    let covariance = moments.products * count - &moments.instrument_sum * &moments.benchmark_sum;
    let instrument_variance =
        moments.instrument_squares * count - &moments.instrument_sum * &moments.instrument_sum;
    let benchmark_variance =
        moments.benchmark_squares * count - &moments.benchmark_sum * &moments.benchmark_sum;
    let variance_product = instrument_variance * &benchmark_variance;
    let correlation = (!variance_product.is_zero())
        .then(|| correlation(&covariance, &variance_product))
        .transpose()?;

    let current = coefficient(&instrument[count].value);
    let initial = coefficient(&instrument[0].value);
    let current_benchmark = coefficient(&benchmark[count].value);
    let initial_benchmark = coefficient(&benchmark[0].value);
    let left = &current * &initial_benchmark;
    let right = &current_benchmark * &initial;
    Ok(RelativeResult {
        instrument: input.instrument.series,
        benchmark: input.benchmark.series,
        start: instrument[0].time.observed_at,
        end: instrument[count].time.observed_at,
        price_ratio: ratio(&current, &current_benchmark)?,
        relative_wealth: ratio(&left, &right)?,
        return_difference: ratio(&(left - right), &(initial * initial_benchmark))?,
        paired_returns: count,
        correlation,
        beta: optional_ratio(&covariance, &benchmark_variance)?,
    })
}
