use finance_market_protocol::DecimalText;
use num_bigint_dig::BigInt;
use num_integer::Integer;
use num_traits::{Signed, Zero};
use rust_decimal::Decimal;

use crate::indicators::{
    math::{
        internal_mantissa, output_from_coefficient, rounded_quotient, rounded_ratio,
        rounded_scaled_ratio, scaled_mantissa,
    },
    statistics::floor_sqrt,
};

use super::MetricError;

pub(super) fn coefficient(value: &DecimalText) -> BigInt {
    scaled_mantissa(value.value())
}

fn wire(value: Decimal) -> Result<DecimalText, MetricError> {
    DecimalText::try_from(value.normalize().to_string()).map_err(|_| MetricError::NumericOverflow)
}

pub(super) fn ratio(numerator: &BigInt, denominator: &BigInt) -> Result<DecimalText, MetricError> {
    wire(rounded_ratio(numerator, denominator).map_err(|_| MetricError::NumericOverflow)?)
}

pub(super) fn scaled_ratio(
    numerator: &BigInt,
    denominator: &BigInt,
) -> Result<DecimalText, MetricError> {
    wire(rounded_scaled_ratio(numerator, denominator).map_err(|_| MetricError::NumericOverflow)?)
}

pub(super) fn amount(numerator: &BigInt) -> Result<DecimalText, MetricError> {
    scaled_ratio(numerator, &BigInt::from(1))
}

pub(super) fn optional_ratio(
    numerator: &BigInt,
    denominator: &BigInt,
) -> Result<Option<DecimalText>, MetricError> {
    (!denominator.is_zero())
        .then(|| ratio(numerator, denominator))
        .transpose()
}

pub(super) fn internal_return(current: &DecimalText, previous: &DecimalText) -> BigInt {
    let previous = coefficient(previous);
    let difference = coefficient(current) - &previous;
    rounded_quotient(&(difference * internal_mantissa(Decimal::ONE)), &previous)
}

/// Compute |covariance|/sqrt(variance_product) and round only the final ratio.
/// Compare squares at the rounding midpoint to preserve ties-to-even.
pub(super) fn correlation(
    covariance: &BigInt,
    variance_product: &BigInt,
) -> Result<DecimalText, MetricError> {
    let magnitude = covariance.abs() * 10_u64.pow(crate::indicators::OUTPUT_DECIMAL_PLACES);
    let numerator = &magnitude * &magnitude;
    let floor = floor_sqrt(&(&numerator / variance_product));
    let doubled_midpoint = &floor * 2_u8 + 1_u8;
    let midpoint_squared = &doubled_midpoint * &doubled_midpoint * variance_product;
    let numerator_squared = numerator * 4_u8;
    let rounded = if numerator_squared > midpoint_squared
        || (numerator_squared == midpoint_squared && floor.is_odd())
    {
        floor + 1_u8
    } else {
        floor
    };
    let signed = if covariance.is_negative() {
        -rounded
    } else {
        rounded
    };
    wire(output_from_coefficient(signed).map_err(|_| MetricError::NumericOverflow)?)
}
