use std::collections::VecDeque;

use num_bigint_dig::BigInt;
use num_traits::Zero;
use rust_decimal::Decimal;

use crate::indicators::{
    Bar, IndicatorDefinition, IndicatorSpec,
    algorithm::{Observation, Output},
    math::{Average, Numeric, internal_mantissa},
    registry::period,
};

use super::{
    PriceKind, divide, fixed_product, floor_sqrt, log_ratio, price_definition, ratio, scalar,
    true_range, units, window,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::indicators) enum VolatilityKind {
    BollingerPercentB,
    BollingerBandwidth,
    AtrPercent,
    Parkinson,
    GarmanKlass,
    RogersSatchell,
    YangZhang,
}

const HLC: &[&str] = &["high", "low", "close"];
const OHLC: &[&str] = &["open", "high", "low", "close"];

pub(super) const DEFINITIONS: &[IndicatorDefinition] = &[
    IndicatorDefinition {
        unit: "ratio",
        ddof: Some(0),
        ..base(
            "indicator.bollinger_percent_b@1.0.0",
            "Close minus lower two-population-standard-deviation band, divided by full band width.",
            VolatilityKind::BollingerPercentB,
        )
    },
    IndicatorDefinition {
        unit: "ratio",
        ddof: Some(0),
        ..base(
            "indicator.bollinger_bandwidth@1.0.0",
            "Width of the two-population-standard-deviation Bollinger bands divided by middle band.",
            VolatilityKind::BollingerBandwidth,
        )
    },
    IndicatorDefinition {
        inputs: HLC,
        unit: "percent",
        seed: Some("Arithmetic mean of the first period true ranges, then alpha 1/period."),
        ..base(
            "indicator.atr_percent@1.0.0",
            "Wilder ATR as a percentage of close, defined for strictly positive closes.",
            VolatilityKind::AtrPercent,
        )
    },
    IndicatorDefinition {
        inputs: &["high", "low"],
        unit: "return_ratio",
        ..base(
            "indicator.parkinson_volatility@1.0.0",
            "Unannualized Parkinson volatility, using squared log(high/low) divided by 4 * log(2).",
            VolatilityKind::Parkinson,
        )
    },
    IndicatorDefinition {
        inputs: OHLC,
        unit: "return_ratio",
        ..base(
            "indicator.garman_klass_volatility@1.0.0",
            "Unannualized Garman-Klass volatility from log high-low and open-close ranges.",
            VolatilityKind::GarmanKlass,
        )
    },
    IndicatorDefinition {
        inputs: OHLC,
        unit: "return_ratio",
        ..base(
            "indicator.rogers_satchell_volatility@1.0.0",
            "Unannualized Rogers-Satchell volatility, using intrabar price ratios and allowing drift.",
            VolatilityKind::RogersSatchell,
        )
    },
    IndicatorDefinition {
        inputs: OHLC,
        parameters: &[period("period", 2)],
        warmup: "period",
        unit: "return_ratio",
        ddof: Some(1),
        ..base(
            "indicator.yang_zhang_volatility@1.0.0",
            "Unannualized Yang-Zhang volatility. Uses overnight variance, open-to-close variance and Rogers-Satchell variance.",
            VolatilityKind::YangZhang,
        )
    },
];

const fn base(
    id: &'static str,
    description: &'static str,
    kind: VolatilityKind,
) -> IndicatorDefinition {
    price_definition(id, description, PriceKind::Volatility(kind))
}

impl VolatilityKind {
    pub(super) fn history_limit(self, spec: &IndicatorSpec) -> usize {
        match self {
            Self::BollingerPercentB | Self::BollingerBandwidth => spec.period - 1,
            Self::AtrPercent => 1,
            Self::YangZhang => spec.period + 1,
            _ => spec.period,
        }
    }

    pub(super) fn prior_bars(self, spec: &IndicatorSpec) -> usize {
        if self == Self::YangZhang {
            spec.period
        } else {
            spec.period - 1
        }
    }

    pub(super) fn observations_per_update(self, spec: &IndicatorSpec) -> usize {
        match self {
            Self::BollingerPercentB | Self::BollingerBandwidth => spec.period,
            Self::AtrPercent => 1,
            _ => 2,
        }
    }
}

#[derive(Debug, Clone)]
pub(in crate::indicators) struct VolatilityState {
    kind: VolatilityKind,
    atr: Average,
    ranges: RangeVariance,
}

impl VolatilityState {
    pub(super) fn new(kind: VolatilityKind) -> Self {
        Self {
            kind,
            atr: Average::default(),
            ranges: RangeVariance::default(),
        }
    }

    pub(super) fn update(
        &mut self,
        spec: &IndicatorSpec,
        next: &Observation,
        history: &VecDeque<Observation>,
    ) -> Numeric<Output> {
        match self.kind {
            VolatilityKind::BollingerPercentB | VolatilityKind::BollingerBandwidth => {
                bollinger_measure(self.kind, spec.period, next, history)
            }
            VolatilityKind::AtrPercent => {
                let tr = true_range(&next.bar, history.back().map(|row| row.bar.close));
                let Some(atr) = self.atr.wilder(&tr, spec.period) else {
                    return Ok(Output::Warmup);
                };
                if next.bar.close <= Decimal::ZERO {
                    return Ok(Output::Undefined);
                }
                scalar(&ratio(&(atr * 100u8), &internal_mantissa(next.bar.close)))
            }
            _ => self.ranges.update(self.kind, spec.period, next, history),
        }
    }
}

fn bollinger_measure(
    kind: VolatilityKind,
    period: usize,
    next: &Observation,
    history: &VecDeque<Observation>,
) -> Numeric<Output> {
    if history.len() + 1 < period {
        return Ok(Output::Warmup);
    }
    let mut sum = BigInt::zero();
    let mut squares = BigInt::zero();
    for bar in window(history, next, period) {
        let close = internal_mantissa(bar.close);
        sum += &close;
        squares += &close * &close;
    }
    let width_times_period = floor_sqrt(&(squares * period - &sum * &sum)) * 4u8;
    if kind == VolatilityKind::BollingerBandwidth {
        if sum <= BigInt::zero() {
            return Ok(Output::Undefined);
        }
        return scalar(&ratio(&width_times_period, &sum));
    }
    if width_times_period.is_zero() {
        return Ok(Output::Undefined);
    }
    let close_centered = internal_mantissa(next.bar.close) * period - sum;
    scalar(&(ratio(&close_centered, &width_times_period) + units() / 2u8))
}

#[derive(Debug, Clone, Default)]
struct RangeVariance {
    observed: usize,
    unknown: usize,
    sums: [BigInt; 3],
    squares: [BigInt; 2],
}

impl RangeVariance {
    fn update(
        &mut self,
        kind: VolatilityKind,
        period: usize,
        next: &Observation,
        history: &VecDeque<Observation>,
    ) -> Numeric<Output> {
        let previous = history.back().map(|row| row.bar.close);
        if kind == VolatilityKind::YangZhang && previous.is_none() {
            return Ok(Output::Warmup);
        }

        if self.observed == period {
            let index = history.len() - period;
            let previous_close = index.checked_sub(1).map(|i| history[i].bar.close);
            self.adjust(
                range_sample(kind, &history[index].bar, previous_close),
                false,
            );
        } else {
            self.observed += 1;
        }
        self.adjust(range_sample(kind, &next.bar, previous), true);

        if self.observed < period {
            return Ok(Output::Warmup);
        }
        if self.unknown != 0 {
            return Ok(Output::Undefined);
        }
        let variance = if kind == VolatilityKind::YangZhang {
            self.yang_zhang(period)
        } else {
            divide(&self.sums[2], &BigInt::from(period))
        };
        scalar(&floor_sqrt(&(variance.max(BigInt::zero()) * units())))
    }

    fn adjust(&mut self, sample: Option<[BigInt; 3]>, adding: bool) {
        let Some(sample) = sample else {
            if adding {
                self.unknown += 1;
            } else {
                self.unknown -= 1;
            }
            return;
        };
        for (index, value) in sample.into_iter().enumerate() {
            if index < 2 {
                let squared = &value * &value;
                if adding {
                    self.squares[index] += squared;
                } else {
                    self.squares[index] -= squared;
                }
            }
            if adding {
                self.sums[index] += value;
            } else {
                self.sums[index] -= value;
            }
        }
    }

    fn yang_zhang(&self, period: usize) -> BigInt {
        let divisor = units() * (period * (period - 1));
        let variance = |index: usize| {
            divide(
                &(&self.squares[index] * period - &self.sums[index] * &self.sums[index]),
                &divisor,
            )
        };
        let k = ratio(
            &BigInt::from(34 * (period - 1)),
            &BigInt::from(134 * (period - 1) + 100 * (period + 1)),
        );
        let rs = divide(&self.sums[2], &BigInt::from(period));
        variance(0) + fixed_product(&k, &variance(1)) + fixed_product(&(units() - k), &rs)
    }
}

fn range_sample(kind: VolatilityKind, bar: &Bar, previous: Option<Decimal>) -> Option<[BigInt; 3]> {
    if bar.low <= Decimal::ZERO {
        return None;
    }
    let h = internal_mantissa(bar.high);
    let l = internal_mantissa(bar.low);
    let open = internal_mantissa(bar.open);
    let close = internal_mantissa(bar.close);
    let log_two = || log_ratio(&2u8.into(), &1u8.into());
    let square = |value: &BigInt| fixed_product(value, value);
    let variance = match kind {
        VolatilityKind::Parkinson => {
            let log_range = log_ratio(&h, &l);
            ratio(&square(&log_range), &(log_two() * 4u8))
        }
        VolatilityKind::GarmanKlass => {
            let log_range = log_ratio(&h, &l);
            let intraday = log_ratio(&close, &open);
            let coefficient = log_two() * 2u8 - units();
            divide(&square(&log_range), &2u8.into())
                - fixed_product(&coefficient, &square(&intraday))
        }
        VolatilityKind::RogersSatchell | VolatilityKind::YangZhang => {
            let rs = fixed_product(&log_ratio(&h, &close), &log_ratio(&h, &open))
                + fixed_product(&log_ratio(&l, &close), &log_ratio(&l, &open));
            if kind == VolatilityKind::YangZhang {
                let previous = previous.filter(|price| *price > Decimal::ZERO)?;
                let overnight = log_ratio(&open, &internal_mantissa(previous));
                return Some([overnight, log_ratio(&close, &open), rs]);
            }
            rs
        }
        _ => unreachable!("only log-range estimators consume variance samples"),
    };
    Some([BigInt::zero(), BigInt::zero(), variance])
}
