use std::{collections::VecDeque, sync::LazyLock};

use num_bigint_dig::BigInt;
use num_traits::{Signed, Zero};
use rust_decimal::Decimal;

use super::{
    Bar, IndicatorDefinition, IndicatorSpec,
    algorithm::{Observation, Output},
    math::{Numeric, internal_mantissa, internal_output, rounded_quotient},
    registry::{COMMON, Kind},
    statistics::floor_sqrt,
};

mod averages;
mod momentum;
mod trend;
mod volatility;

pub(super) const DEFINITION_GROUPS: &[&[IndicatorDefinition]] = &[
    momentum::DEFINITIONS,
    averages::DEFINITIONS,
    trend::DEFINITIONS,
    volatility::DEFINITIONS,
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum PriceKind {
    Momentum(momentum::MomentumKind),
    Averages(averages::AveragesKind),
    Trend(trend::TrendKind),
    Volatility(volatility::VolatilityKind),
}

impl PriceKind {
    pub(super) fn history_limit(self, spec: &IndicatorSpec) -> usize {
        match self {
            Self::Momentum(kind) => kind.history_limit(spec),
            Self::Averages(kind) => kind.history_limit(spec),
            Self::Trend(kind) => kind.history_limit(spec),
            Self::Volatility(kind) => kind.history_limit(spec),
        }
    }

    pub(super) fn prior_bars(self, spec: &IndicatorSpec) -> usize {
        match self {
            Self::Momentum(kind) => kind.prior_bars(spec),
            Self::Averages(kind) => kind.prior_bars(spec),
            Self::Trend(kind) => kind.prior_bars(spec),
            Self::Volatility(kind) => kind.prior_bars(spec),
        }
    }

    pub(super) fn observations_per_update(self, spec: &IndicatorSpec) -> usize {
        match self {
            Self::Momentum(kind) => kind.observations_per_update(spec),
            Self::Averages(kind) => kind.observations_per_update(spec),
            Self::Trend(kind) => kind.observations_per_update(spec),
            Self::Volatility(kind) => kind.observations_per_update(spec),
        }
    }
}

#[derive(Debug, Clone)]
pub(super) enum PriceState {
    Momentum(Box<momentum::MomentumState>),
    Averages(averages::AveragesState),
    Trend(trend::TrendState),
    Volatility(volatility::VolatilityState),
}

impl PriceState {
    pub(super) fn new(kind: PriceKind) -> Self {
        match kind {
            PriceKind::Momentum(kind) => {
                Self::Momentum(Box::new(momentum::MomentumState::new(kind)))
            }
            PriceKind::Averages(kind) => Self::Averages(averages::AveragesState::new(kind)),
            PriceKind::Trend(kind) => Self::Trend(trend::TrendState::new(kind)),
            PriceKind::Volatility(kind) => Self::Volatility(volatility::VolatilityState::new(kind)),
        }
    }

    pub(super) fn update(
        &mut self,
        spec: &IndicatorSpec,
        next: &Observation,
        history: &VecDeque<Observation>,
    ) -> Numeric<Output> {
        match self {
            Self::Momentum(state) => state.update(spec, next, history),
            Self::Averages(state) => state.update(spec, next, history),
            Self::Trend(state) => state.update(spec, next, history),
            Self::Volatility(state) => state.update(spec, next, history),
        }
    }
}

pub(super) const fn price_definition(
    id: &'static str,
    description: &'static str,
    kind: PriceKind,
) -> IndicatorDefinition {
    IndicatorDefinition {
        id,
        description,
        kind: Kind::Price(kind),
        ..COMMON
    }
}

fn units() -> &'static BigInt {
    static ONE: LazyLock<BigInt> = LazyLock::new(|| internal_mantissa(Decimal::ONE));
    &ONE
}

fn scalar(value: &BigInt) -> Numeric<Output> {
    internal_output(value).map(Output::Scalar)
}

fn fields<const N: usize>(values: [(&'static str, BigInt); N]) -> Numeric<Output> {
    values
        .iter()
        .map(|(field, value)| Ok((*field, internal_output(value)?)))
        .collect::<Numeric<Vec<_>>>()
        .map(Output::Fields)
}

/// Divide preserving the numerator's scale. The denominator must be nonzero.
fn divide(numerator: &BigInt, denominator: &BigInt) -> BigInt {
    if denominator.is_negative() {
        rounded_quotient(&-numerator, &-denominator)
    } else {
        rounded_quotient(numerator, denominator)
    }
}

/// Divide same-scale values, returning a value expressed in the internal scale.
fn ratio(numerator: &BigInt, denominator: &BigInt) -> BigInt {
    divide(&(numerator * units()), denominator)
}

fn fixed_product(left: &BigInt, right: &BigInt) -> BigInt {
    divide(&(left * right), units())
}

fn window<'a>(
    history: &'a VecDeque<Observation>,
    next: &'a Observation,
    period: usize,
) -> impl Iterator<Item = &'a Bar> + Clone {
    history
        .iter()
        .skip(history.len().saturating_sub(period.saturating_sub(1)))
        .chain(std::iter::once(next))
        .map(|row| &row.bar)
}

fn extremes(bars: impl Iterator<Item = impl std::borrow::Borrow<Bar>>) -> (Decimal, Decimal) {
    bars.map(|bar| {
        let bar = bar.borrow();
        (bar.high, bar.low)
    })
    .reduce(|(high, low), (next_high, next_low)| (high.max(next_high), low.min(next_low)))
    .expect("an indicator window always contains the current bar")
}

fn true_range(bar: &Bar, previous_close: Option<Decimal>) -> BigInt {
    let high = bar.high.max(previous_close.unwrap_or(bar.high));
    let low = bar.low.min(previous_close.unwrap_or(bar.low));
    internal_mantissa(high) - internal_mantissa(low)
}

/// Natural logarithm of two positive equal-scale values, in internal units.
/// Normalize the ratio to [1, 2) to bound the atanh series argument by 1/3.
fn log_ratio(numerator: &BigInt, denominator: &BigInt) -> BigInt {
    if numerator == denominator {
        return BigInt::zero();
    }
    let mut numerator = numerator.clone();
    let mut denominator = denominator.clone();
    let mut exponent = 0i32;
    while numerator < denominator {
        numerator <<= 1;
        exponent -= 1;
    }
    while numerator >= (&denominator << 1) {
        denominator <<= 1;
        exponent += 1;
    }
    static LOG_TWO: LazyLock<BigInt> = LazyLock::new(|| log_series(ratio(&1.into(), &3.into())));
    let argument = ratio(&(&numerator - &denominator), &(&numerator + &denominator));
    log_series(argument) + &*LOG_TWO * exponent
}

fn log_series(argument: BigInt) -> BigInt {
    let square = fixed_product(&argument, &argument);
    let mut term = argument;
    let mut sum = term.clone();
    let mut divisor = 3u32;
    loop {
        term = fixed_product(&term, &square);
        let addend = divide(&term, &BigInt::from(divisor));
        if addend.is_zero() {
            return sum * 2u8;
        }
        sum += addend;
        divisor += 2;
    }
}
