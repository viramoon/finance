use std::collections::VecDeque;

use num_bigint_dig::BigInt;
use num_traits::{Signed, Zero};

use crate::indicators::{
    IndicatorDefinition, IndicatorSpec,
    algorithm::{Observation, Output},
    math::{Average, Numeric, internal_mantissa},
};

use super::{PriceKind, divide, fixed_product, price_definition, ratio, scalar, units, window};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::indicators) enum AveragesKind {
    Wma,
    Rma,
    Dema,
    Tema,
    Hma,
    Kama,
}

pub(super) const DEFINITIONS: &[IndicatorDefinition] = &[
    price_definition(
        "indicator.wma@1.0.0",
        "Linearly weighted mean of the latest closes, most recent weight is period.",
        PriceKind::Averages(AveragesKind::Wma),
    ),
    IndicatorDefinition {
        seed: Some("Arithmetic mean of the first period closes."),
        ..price_definition(
            "indicator.rma@1.0.0",
            "Wilder moving average of closes, with alpha 1/period.",
            PriceKind::Averages(AveragesKind::Rma),
        )
    },
    IndicatorDefinition {
        warmup: "2 * (period - 1)",
        seed: Some("Each EMA starts with a complete window arithmetic mean."),
        ..price_definition(
            "indicator.dema@1.0.0",
            "Double exponential moving average, 2 * EMA1 - EMA2.",
            PriceKind::Averages(AveragesKind::Dema),
        )
    },
    IndicatorDefinition {
        warmup: "3 * (period - 1)",
        seed: Some("Each EMA starts with a complete window arithmetic mean."),
        ..price_definition(
            "indicator.tema@1.0.0",
            "Triple exponential moving average, 3 * EMA1 - 3 * EMA2 + EMA3.",
            PriceKind::Averages(AveragesKind::Tema),
        )
    },
    IndicatorDefinition {
        warmup: "period + floor(sqrt(period)) - 2",
        ..price_definition(
            "indicator.hma@1.0.0",
            "Hull average. WMA of 2 * half-period WMA minus full-period WMA. Half and square-root lengths round down with a minimum of one.",
            PriceKind::Averages(AveragesKind::Hma),
        )
    },
    IndicatorDefinition {
        warmup: "period",
        seed: Some("Previous close on the first update after period observed price changes."),
        ..price_definition(
            "indicator.kama@1.0.0",
            "Kaufman adaptive moving average, using efficiency ratio, fast length 2 and slow length 30.",
            PriceKind::Averages(AveragesKind::Kama),
        )
    },
];

impl AveragesKind {
    pub(super) fn history_limit(self, spec: &IndicatorSpec) -> usize {
        match self {
            Self::Wma | Self::Hma => spec.period - 1,
            Self::Kama => spec.period,
            _ => 1,
        }
    }

    pub(super) fn prior_bars(self, spec: &IndicatorSpec) -> usize {
        match self {
            Self::Wma | Self::Rma => spec.period - 1,
            Self::Dema => 2 * (spec.period - 1),
            Self::Tema => 3 * (spec.period - 1),
            Self::Hma => spec.period + spec.period.isqrt() - 2,
            Self::Kama => spec.period,
        }
    }

    pub(super) fn observations_per_update(self, spec: &IndicatorSpec) -> usize {
        match self {
            Self::Wma => spec.period,
            Self::Hma => spec.period + (spec.period / 2).max(1) + spec.period.isqrt(),
            Self::Kama => spec.period + 1,
            _ => 1,
        }
    }
}

#[derive(Debug, Clone)]
pub(in crate::indicators) struct AveragesState {
    kind: AveragesKind,
    ema: [Average; 3],
    hull_samples: VecDeque<BigInt>,
    kama: Option<BigInt>,
}

impl AveragesState {
    pub(super) fn new(kind: AveragesKind) -> Self {
        Self {
            kind,
            ema: Default::default(),
            hull_samples: VecDeque::new(),
            kama: None,
        }
    }

    pub(super) fn update(
        &mut self,
        spec: &IndicatorSpec,
        next: &Observation,
        history: &VecDeque<Observation>,
    ) -> Numeric<Output> {
        let period = spec.period;
        match self.kind {
            AveragesKind::Wma if history.len() + 1 >= period => {
                scalar(&close_wma(history, next, period))
            }
            AveragesKind::Wma => Ok(Output::Warmup),
            AveragesKind::Rma => {
                match self.ema[0].wilder(&internal_mantissa(next.bar.close), period) {
                    Some(value) => scalar(value),
                    None => Ok(Output::Warmup),
                }
            }
            AveragesKind::Dema | AveragesKind::Tema => self.exponential(next, period),
            AveragesKind::Hma => self.hull(history, next, period),
            AveragesKind::Kama => self.adaptive(history, next, period),
        }
    }

    fn exponential(&mut self, next: &Observation, period: usize) -> Numeric<Output> {
        let [first, second, third] = &mut self.ema;
        let Some(first) = first.ema(&internal_mantissa(next.bar.close), period) else {
            return Ok(Output::Warmup);
        };
        let Some(second) = second.ema(first, period) else {
            return Ok(Output::Warmup);
        };
        if self.kind == AveragesKind::Dema {
            scalar(&(first * 2u8 - second))
        } else if let Some(third) = third.ema(second, period) {
            scalar(&((first - second) * 3u8 + third))
        } else {
            Ok(Output::Warmup)
        }
    }

    fn hull(
        &mut self,
        history: &VecDeque<Observation>,
        next: &Observation,
        period: usize,
    ) -> Numeric<Output> {
        if history.len() + 1 < period {
            return Ok(Output::Warmup);
        }
        let half_period = (period / 2).max(1);
        let root_period = period.isqrt();
        let difference =
            close_wma(history, next, half_period) * 2u8 - close_wma(history, next, period);
        if self.hull_samples.len() == root_period {
            self.hull_samples.pop_front();
        }
        self.hull_samples.push_back(difference);
        if self.hull_samples.len() < root_period {
            return Ok(Output::Warmup);
        }
        scalar(&weighted_mean(
            self.hull_samples.iter().cloned(),
            root_period,
        ))
    }

    fn adaptive(
        &mut self,
        history: &VecDeque<Observation>,
        next: &Observation,
        period: usize,
    ) -> Numeric<Output> {
        if history.len() < period {
            return Ok(Output::Warmup);
        }
        let mut closes = window(history, next, period + 1).map(|bar| internal_mantissa(bar.close));
        let first = closes.next().expect("full KAMA window");
        let mut previous = first.clone();
        let mut path = BigInt::zero();
        let mut prior_close = first.clone();
        for close in closes {
            path += (&close - &previous).abs();
            prior_close = std::mem::replace(&mut previous, close);
        }
        let close = previous;
        let efficiency = if path.is_zero() {
            BigInt::zero()
        } else {
            ratio(&(&close - first).abs(), &path)
        };
        let fast = ratio(&2u8.into(), &3u8.into());
        let slow = ratio(&2u8.into(), &31u8.into());
        let alpha = fixed_product(&efficiency, &(fast - &slow)) + slow;
        let alpha_squared = fixed_product(&alpha, &alpha);
        let previous = self.kama.as_ref().unwrap_or(&prior_close);
        let weighted = divide(
            &(previous * (units() - &alpha_squared) + close * alpha_squared),
            units(),
        );
        let output = scalar(&weighted)?;
        self.kama = Some(weighted);
        Ok(output)
    }
}

fn close_wma(history: &VecDeque<Observation>, next: &Observation, period: usize) -> BigInt {
    weighted_mean(
        window(history, next, period).map(|bar| internal_mantissa(bar.close)),
        period,
    )
}

fn weighted_mean(samples: impl Iterator<Item = BigInt>, period: usize) -> BigInt {
    let weighted = samples
        .enumerate()
        .map(|(index, sample)| sample * (index + 1))
        .sum();
    divide(&weighted, &BigInt::from(period * (period + 1) / 2))
}
