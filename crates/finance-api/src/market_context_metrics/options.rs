use std::collections::HashSet;

use chrono::{DateTime, NaiveDate, Utc};
use finance_market_protocol::{DecimalText, InstrumentId};
use num_bigint_dig::BigInt;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use super::{
    MetricError, ObservationTime, ReferenceValue, SeriesIdentity, ValueSeries,
    math::{amount, coefficient, optional_ratio, ratio},
    require,
};

const MAX_CONTRACTS: usize = 5_000;

pub use finance_collector::option_exposure::OptionRight;

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct DatedOptionValue {
    pub date: NaiveDate,
    pub time: ObservationTime,
    pub value: DecimalText,
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct OptionContract {
    pub contract_id: InstrumentId,
    pub right: OptionRight,
    pub expiry: NaiveDate,
    pub strike: DecimalText,
    pub volume: Option<DatedOptionValue>,
    pub open_interest: Option<DatedOptionValue>,
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct OptionChainInput {
    /// Underlying and provenance of the option-chain observations.
    pub series: SeriesIdentity,
    pub snapshot_at: DateTime<Utc>,
    pub session_date: NaiveDate,
    pub open_interest_date: Option<NaiveDate>,
    /// If set, contracts must all match this expiry.
    pub expiry: Option<NaiveDate>,
    /// True when all candidate contracts in the requested expiry scope are listed.
    pub universe_complete: bool,
    pub contracts: Vec<OptionContract>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct PutCallResult {
    pub call_total: Option<DecimalText>,
    pub put_total: Option<DecimalText>,
    pub calls_observed: usize,
    pub puts_observed: usize,
    pub ratio: Option<DecimalText>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct OptionChainResult {
    pub series: SeriesIdentity,
    pub snapshot_at: DateTime<Utc>,
    pub session_date: NaiveDate,
    pub open_interest_date: Option<NaiveDate>,
    pub expiry: Option<NaiveDate>,
    pub universe_complete: bool,
    pub calls: usize,
    pub puts: usize,
    pub volume: PutCallResult,
    pub open_interest: PutCallResult,
}

#[derive(Default)]
struct SideTotal {
    amount: BigInt,
    observed: usize,
}

#[derive(Default)]
struct ChainTotals {
    calls: SideTotal,
    puts: SideTotal,
}

impl ChainTotals {
    fn add(
        &mut self,
        right: OptionRight,
        input: Option<DatedOptionValue>,
        scope_date: Option<NaiveDate>,
        snapshot_at: DateTime<Utc>,
        as_of: DateTime<Utc>,
    ) -> Result<(), MetricError> {
        let Some(input) = input else { return Ok(()) };
        input.time.validate(as_of)?;
        require(
            scope_date == Some(input.date)
                && input.time.observed_at <= snapshot_at
                && input.value.value() >= Decimal::ZERO,
            "option observations require the requested business date and a nonnegative quantity observed by the snapshot",
        )?;
        let side = match right {
            OptionRight::Call => &mut self.calls,
            OptionRight::Put => &mut self.puts,
        };
        side.amount += coefficient(&input.value);
        side.observed += 1;
        Ok(())
    }

    fn summarize(
        self,
        calls: usize,
        puts: usize,
        complete: bool,
    ) -> Result<PutCallResult, MetricError> {
        let ratio = if complete && self.calls.observed == calls && self.puts.observed == puts {
            optional_ratio(&self.puts.amount, &self.calls.amount)?
        } else {
            None
        };
        Ok(PutCallResult {
            call_total: (self.calls.observed > 0 || (complete && calls == 0))
                .then(|| amount(&self.calls.amount))
                .transpose()?,
            put_total: (self.puts.observed > 0 || (complete && puts == 0))
                .then(|| amount(&self.puts.amount))
                .transpose()?,
            calls_observed: self.calls.observed,
            puts_observed: self.puts.observed,
            ratio,
        })
    }
}

pub(super) fn chain(
    input: OptionChainInput,
    as_of: DateTime<Utc>,
) -> Result<OptionChainResult, MetricError> {
    require(
        (1..=MAX_CONTRACTS).contains(&input.contracts.len())
            && input.snapshot_at <= as_of
            && input
                .open_interest_date
                .is_none_or(|date| date <= input.session_date),
        "option chain requires one to 5000 contracts with a visible snapshot and matching business dates",
    )?;
    let mut seen = HashSet::with_capacity(input.contracts.len());
    let mut volume = ChainTotals::default();
    let mut open_interest = ChainTotals::default();
    let mut calls = 0;
    let mut puts = 0;
    for contract in input.contracts {
        require(
            seen.insert(contract.contract_id)
                && contract.expiry >= input.session_date
                && input.expiry.is_none_or(|date| date == contract.expiry)
                && contract.strike.value() > Decimal::ZERO,
            "option contracts require unique IDs, valid strikes, and matching nonexpired expiries",
        )?;
        match contract.right {
            OptionRight::Call => calls += 1,
            OptionRight::Put => puts += 1,
        }
        volume.add(
            contract.right,
            contract.volume,
            Some(input.session_date),
            input.snapshot_at,
            as_of,
        )?;
        open_interest.add(
            contract.right,
            contract.open_interest,
            input.open_interest_date,
            input.snapshot_at,
            as_of,
        )?;
    }
    Ok(OptionChainResult {
        series: input.series,
        snapshot_at: input.snapshot_at,
        session_date: input.session_date,
        open_interest_date: input.open_interest_date,
        expiry: input.expiry,
        universe_complete: input.universe_complete,
        calls,
        puts,
        volume: volume.summarize(calls, puts, input.universe_complete)?,
        open_interest: open_interest.summarize(calls, puts, input.universe_complete)?,
    })
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct IvLeg {
    pub underlying_id: InstrumentId,
    pub expiry: NaiveDate,
    pub right: OptionRight,
    pub strike: DecimalText,
    pub delta: Option<DecimalText>,
    pub volatility: ReferenceValue,
}

#[derive(Debug, Serialize, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct IvSkewInput {
    pub left: IvLeg,
    pub right: IvLeg,
    pub max_skew_ms: u32,
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct ImpliedVolatilityInput {
    pub history: Option<ValueSeries>,
    pub skew: Option<IvSkewInput>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct IvHistoryResult {
    pub series: SeriesIdentity,
    pub current_time: ObservationTime,
    pub current_iv: DecimalText,
    pub historical_observations: usize,
    pub rank: Option<DecimalText>,
    pub percentile: Option<DecimalText>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct IvSkewResult {
    pub legs: IvSkewInput,
    pub left_minus_right: DecimalText,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct ImpliedVolatilityResult {
    pub history: Option<IvHistoryResult>,
    pub skew: Option<IvSkewResult>,
}

pub(super) fn implied_volatility(
    input: ImpliedVolatilityInput,
    as_of: DateTime<Utc>,
) -> Result<ImpliedVolatilityResult, MetricError> {
    require(
        input.history.is_some() || input.skew.is_some(),
        "provide an implied volatility history or skew pair",
    )?;
    Ok(ImpliedVolatilityResult {
        history: input
            .history
            .map(|history| iv_history(history, as_of))
            .transpose()?,
        skew: input.skew.map(|skew| iv_skew(skew, as_of)).transpose()?,
    })
}

fn iv_history(history: ValueSeries, as_of: DateTime<Utc>) -> Result<IvHistoryResult, MetricError> {
    history.validate(as_of)?;
    require(
        history.series.unit.as_str() == "ratio"
            && history
                .observations
                .iter()
                .all(|point| point.value.value() >= Decimal::ZERO),
        "implied volatility must be supplied as nonnegative ratios",
    )?;
    let (current, previous) = history.observations.split_last().expect("validated series");
    let mut minimum = &current.value;
    let mut maximum = &current.value;
    let mut lower_count = 0;
    for observation in previous {
        if observation.value.value() < current.value.value() {
            lower_count += 1;
        }
        if observation.value.value() < minimum.value() {
            minimum = &observation.value;
        }
        if observation.value.value() > maximum.value() {
            maximum = &observation.value;
        }
    }
    let min = coefficient(minimum);
    let rank = optional_ratio(
        &((coefficient(&current.value) - &min) * 100_u8),
        &(coefficient(maximum) - &min),
    )?;
    let percentile = (!previous.is_empty())
        .then(|| {
            ratio(
                &(BigInt::from(lower_count) * 100_u8),
                &BigInt::from(previous.len()),
            )
        })
        .transpose()?;
    Ok(IvHistoryResult {
        series: history.series,
        current_time: current.time,
        current_iv: current.value.clone(),
        historical_observations: previous.len(),
        rank,
        percentile,
    })
}

fn iv_skew(input: IvSkewInput, as_of: DateTime<Utc>) -> Result<IvSkewResult, MetricError> {
    for leg in [&input.left, &input.right] {
        leg.volatility.observation.time.validate(as_of)?;
        require(
            leg.strike.value() > Decimal::ZERO
                && leg.volatility.series.unit.as_str() == "ratio"
                && leg.volatility.observation.value.value() >= Decimal::ZERO
                && leg.delta.as_ref().is_none_or(|delta| {
                    let delta = delta.value();
                    match leg.right {
                        OptionRight::Put => {
                            (Decimal::NEGATIVE_ONE..=Decimal::ZERO).contains(&delta)
                        }
                        OptionRight::Call => (Decimal::ZERO..=Decimal::ONE).contains(&delta),
                    }
                }),
            "skew legs require positive strikes, nonnegative IV ratios and deltas consistent with option rights",
        )?;
    }
    let left = &input.left.volatility;
    let right = &input.right.volatility;
    let difference = (left.observation.time.observed_at - right.observation.time.observed_at).abs();
    require(
        input.left.underlying_id == input.right.underlying_id
            && input.left.expiry == input.right.expiry
            && left.series.instrument_id != right.series.instrument_id
            && left.series.basis == right.series.basis
            && left.series.source == right.series.source
            && left.series.product == right.series.product
            && difference <= chrono::TimeDelta::milliseconds(i64::from(input.max_skew_ms)),
        "skew requires distinct comparable IV quotes on the same underlying and expiry within the time tolerance",
    )?;
    let skew = coefficient(&left.observation.value) - coefficient(&right.observation.value);
    Ok(IvSkewResult {
        legs: input,
        left_minus_right: amount(&skew)?,
    })
}
