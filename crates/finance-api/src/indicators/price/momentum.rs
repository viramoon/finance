use std::{collections::VecDeque, iter};

use num_bigint_dig::BigInt;
use num_traits::{Signed, Zero};

use crate::indicators::{
    IndicatorDefinition, IndicatorSpec,
    algorithm::{Observation, Output},
    math::{Average, Numeric, internal_mantissa},
    registry::{PERIOD, period},
};

use super::{
    PriceKind, divide, extremes, fields, price_definition, ratio, scalar, true_range, units, window,
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::indicators) enum MomentumKind {
    Smi,
    Tsi,
    SmiErgodic,
    Stochastic,
    Kdj,
    WilliamsR,
    StochRsi,
    Roc,
    Momentum,
    Ppo,
    MacdV,
    Cci,
    Cmo,
    Ultimate,
    Trix,
    Kst,
}

const HLC: &[&str] = &["high", "low", "close"];
const POINTS: &str = "oscillator_points";
const PERCENT: &str = "percent";
const EMA_SEED: Option<&str> =
    Some("Each EMA starts with the mean of its first full valid window.");
const SMOOTHED: &[crate::indicators::IndicatorParameter] = &[
    period("period", 1),
    period("fast_period", 1),
    period("signal_period", 1),
];
const TWO_SPEEDS: &[crate::indicators::IndicatorParameter] = &[
    period("slow_period", 2),
    period("fast_period", 1),
    period("signal_period", 1),
];

pub(super) const DEFINITIONS: &[IndicatorDefinition] = &[
    IndicatorDefinition {
        parameters: SMOOTHED,
        inputs: HLC,
        outputs: &["smi", "signal"],
        unit: POINTS,
        warmup: "period + 2 * (fast_period - 1) + signal_period - 2",
        seed: EMA_SEED,
        ..base(
            "indicator.smi@1.0.0",
            "Blau stochastic momentum index. Double EMA of close minus range midpoint divided by double EMA of high-low range, times 200.",
            MomentumKind::Smi,
        )
    },
    IndicatorDefinition {
        parameters: TWO_SPEEDS,
        outputs: &["tsi", "signal", "histogram"],
        unit: POINTS,
        warmup: "slow_period + fast_period + signal_period - 2",
        seed: EMA_SEED,
        ..base(
            "indicator.tsi@1.0.0",
            "True Strength Index uses the ratio of double-EMA close change to double-EMA absolute change, times 100.",
            MomentumKind::Tsi,
        )
    },
    IndicatorDefinition {
        parameters: TWO_SPEEDS,
        outputs: &["tsi", "signal", "histogram"],
        unit: POINTS,
        warmup: "slow_period + fast_period + signal_period - 2",
        seed: EMA_SEED,
        ..base(
            "indicator.smi_ergodic@1.0.0",
            "Blau Ergodic oscillator. TSI with its EMA signal and main-minus-signal histogram.",
            MomentumKind::SmiErgodic,
        )
    },
    IndicatorDefinition {
        parameters: SMOOTHED,
        inputs: HLC,
        outputs: &["k", "d"],
        unit: POINTS,
        warmup: "period + fast_period + signal_period - 3",
        ..base(
            "indicator.stochastic@1.0.0",
            "Slow stochastic. SMA of close location in the recent range and the SMA of that K line.",
            MomentumKind::Stochastic,
        )
    },
    IndicatorDefinition {
        parameters: SMOOTHED,
        inputs: HLC,
        outputs: &["k", "d", "j"],
        unit: POINTS,
        seed: Some(
            "K and D start at 50. Each update uses one over the associated smoothing period.",
        ),
        ..base(
            "indicator.kdj@1.0.0",
            "KDJ from recursively smoothed close position. J equals 3K minus 2D.",
            MomentumKind::Kdj,
        )
    },
    IndicatorDefinition {
        inputs: HLC,
        unit: POINTS,
        ..base(
            "indicator.williams_r@1.0.0",
            "Williams percent range equals 100 times close minus highest high divided by range.",
            MomentumKind::WilliamsR,
        )
    },
    IndicatorDefinition {
        parameters: &[
            period("period", 2),
            period("fast_period", 1),
            period("smooth_period", 1),
            period("signal_period", 1),
        ],
        outputs: &["k", "d"],
        unit: POINTS,
        warmup: "period + fast_period + smooth_period + signal_period - 3",
        seed: Some("Wilder RSI uses simple means of the first period gains and losses."),
        ..base(
            "indicator.stoch_rsi@1.0.0",
            "Stochastic position of Wilder RSI inside its fast_period range, followed by K and D simple smoothing.",
            MomentumKind::StochRsi,
        )
    },
    IndicatorDefinition {
        unit: PERCENT,
        warmup: "period",
        ..base(
            "indicator.roc@1.0.0",
            "Percentage change from the close period bars earlier.",
            MomentumKind::Roc,
        )
    },
    IndicatorDefinition {
        warmup: "period",
        ..base(
            "indicator.momentum@1.0.0",
            "Current close minus the close period bars earlier.",
            MomentumKind::Momentum,
        )
    },
    IndicatorDefinition {
        parameters: TWO_SPEEDS,
        outputs: &["ppo", "signal", "histogram"],
        unit: PERCENT,
        warmup: "slow_period + signal_period - 2",
        seed: EMA_SEED,
        ..base(
            "indicator.ppo@1.0.0",
            "Percentage Price Oscillator. Fast EMA minus slow EMA as a percentage of slow EMA, with EMA signal and histogram.",
            MomentumKind::Ppo,
        )
    },
    IndicatorDefinition {
        parameters: TWO_SPEEDS,
        inputs: HLC,
        outputs: &["macd_v", "signal", "histogram"],
        unit: PERCENT,
        warmup: "slow_period + signal_period - 2",
        seed: Some("Complete-window arithmetic seeds. ATR uses Wilder smoothing with slow_period."),
        ..base(
            "indicator.macd_v@1.0.0",
            "Fast EMA minus slow EMA normalized by slow-period ATR, times 100.",
            MomentumKind::MacdV,
        )
    },
    IndicatorDefinition {
        inputs: HLC,
        unit: POINTS,
        ..base(
            "indicator.cci@1.0.0",
            "Typical price minus its rolling mean divided by 0.015 times the rolling mean absolute deviation.",
            MomentumKind::Cci,
        )
    },
    IndicatorDefinition {
        unit: POINTS,
        warmup: "period",
        ..base(
            "indicator.cmo@1.0.0",
            "Chande momentum oscillator. Sum of gains minus sum of losses divided by their sum, times 100.",
            MomentumKind::Cmo,
        )
    },
    IndicatorDefinition {
        inputs: HLC,
        parameters: &[],
        unit: POINTS,
        warmup: "28",
        ..base(
            "indicator.ultimate_oscillator@1.0.0",
            "Weights the 7-, 14- and 28-change buying-pressure to true-range ratios by 4, 2 and 1.",
            MomentumKind::Ultimate,
        )
    },
    IndicatorDefinition {
        parameters: PERIOD,
        unit: PERCENT,
        warmup: "3 * (period - 1) + 1",
        seed: EMA_SEED,
        ..base(
            "indicator.trix@1.0.0",
            "One-bar percentage change of the triple EMA of closes.",
            MomentumKind::Trix,
        )
    },
    IndicatorDefinition {
        parameters: &[period("signal_period", 1)],
        outputs: &["kst", "signal"],
        unit: POINTS,
        warmup: "43 + signal_period",
        ..base(
            "indicator.kst@1.0.0",
            "Know Sure Thing. ROC periods 10/15/20/30, SMA windows 10/10/10/15, weights 1/2/3/4 and an SMA signal.",
            MomentumKind::Kst,
        )
    },
];

const fn base(
    id: &'static str,
    description: &'static str,
    kind: MomentumKind,
) -> IndicatorDefinition {
    price_definition(id, description, PriceKind::Momentum(kind))
}

impl MomentumKind {
    pub(super) fn history_limit(self, spec: &IndicatorSpec) -> usize {
        match self {
            Self::Smi | Self::Stochastic | Self::Kdj | Self::WilliamsR | Self::Cci => {
                spec.period - 1
            }
            Self::Roc | Self::Momentum | Self::Cmo => spec.period,
            Self::Ultimate => 28,
            Self::Kst => 30,
            _ => 1,
        }
    }

    pub(super) fn prior_bars(self, spec: &IndicatorSpec) -> usize {
        let p = spec.period;
        let fast = spec.fast_period;
        let signal = spec.signal_period;
        match self {
            Self::Smi => (p - 1) + 2 * (fast - 1) + (signal - 1),
            Self::Tsi | Self::SmiErgodic => p + fast + signal - 2,
            Self::Stochastic => p + fast + signal - 3,
            Self::Kdj | Self::WilliamsR | Self::Cci => p - 1,
            Self::StochRsi => p + fast + spec.smooth_period + signal - 3,
            Self::Roc | Self::Momentum | Self::Cmo => p,
            Self::Ppo | Self::MacdV => p + signal - 2,
            Self::Ultimate => 28,
            Self::Trix => 3 * (p - 1) + 1,
            Self::Kst => 43 + signal,
        }
    }

    pub(super) fn observations_per_update(self, spec: &IndicatorSpec) -> usize {
        match self {
            Self::Stochastic => spec.period + spec.fast_period + spec.signal_period,
            Self::StochRsi => spec.fast_period + spec.smooth_period + spec.signal_period,
            Self::Cci => 2 * spec.period,
            Self::Kst => 45 + spec.signal_period,
            Self::Roc | Self::Momentum => 1,
            _ => self.history_limit(spec) + 1,
        }
    }
}

#[derive(Debug, Default, Clone)]
struct Mean {
    sum: BigInt,
    samples: VecDeque<BigInt>,
}

impl Mean {
    fn update(&mut self, value: BigInt, length: usize) -> Option<BigInt> {
        if self.samples.len() == length {
            self.sum -= self.samples.pop_front().expect("full mean window");
        }
        self.sum += &value;
        self.samples.push_back(value);
        (self.samples.len() == length).then(|| divide(&self.sum, &BigInt::from(length)))
    }
}

#[derive(Debug, Clone)]
pub(in crate::indicators) struct MomentumState {
    kind: MomentumKind,
    observed: usize,
    averages: [Average; 5],
    means: [Mean; 5],
    previous: Option<BigInt>,
    kdj: Option<(BigInt, BigInt)>,
    rsi_window: VecDeque<BigInt>,
}

impl MomentumState {
    pub(super) fn new(kind: MomentumKind) -> Self {
        Self {
            kind,
            observed: 0,
            averages: Default::default(),
            means: Default::default(),
            previous: None,
            kdj: None,
            rsi_window: VecDeque::new(),
        }
    }

    pub(super) fn update(
        &mut self,
        spec: &IndicatorSpec,
        next: &Observation,
        history: &VecDeque<Observation>,
    ) -> Numeric<Output> {
        let prior = self.observed;
        self.observed = self.observed.saturating_add(1);
        let output = match self.kind {
            MomentumKind::Smi => self.smi(spec, next, history),
            MomentumKind::Tsi | MomentumKind::SmiErgodic => self.tsi(spec, next, history),
            MomentumKind::Ppo | MomentumKind::MacdV => self.price_oscillator(spec, next, history),
            MomentumKind::Stochastic | MomentumKind::Kdj | MomentumKind::WilliamsR => {
                self.stochastics(spec, next, history)
            }
            MomentumKind::StochRsi => self.stoch_rsi(spec, next, history),
            MomentumKind::Roc | MomentumKind::Momentum => change(self.kind, spec, next, history),
            MomentumKind::Cci => cci(spec, next, history),
            MomentumKind::Cmo => cmo(spec, next, history),
            MomentumKind::Ultimate => ultimate(next, history),
            MomentumKind::Trix => self.trix(spec, next),
            MomentumKind::Kst => self.kst(spec, next, history),
        }?;
        if prior < self.kind.prior_bars(spec) {
            Ok(Output::Warmup)
        } else if matches!(output, Output::Warmup) {
            // Inputs with zero denominators can defer subsequent smoothing seeds.
            Ok(Output::Undefined)
        } else {
            Ok(output)
        }
    }

    fn smi(
        &mut self,
        spec: &IndicatorSpec,
        next: &Observation,
        history: &VecDeque<Observation>,
    ) -> Numeric<Output> {
        if history.len() + 1 < spec.period {
            return Ok(Output::Warmup);
        }
        let (high, low) = extremes(window(history, next, spec.period));
        let high = internal_mantissa(high);
        let low = internal_mantissa(low);
        let relative_twice = internal_mantissa(next.bar.close) * 2u8 - &high - &low;
        let range = high - low;
        self.smoothed_ratio(RatioSample {
            numerator: relative_twice,
            denominator: range,
            first_period: spec.fast_period,
            second_period: spec.fast_period,
            signal_period: spec.signal_period,
            name: "smi",
            histogram: false,
        })
    }

    fn tsi(
        &mut self,
        spec: &IndicatorSpec,
        next: &Observation,
        history: &VecDeque<Observation>,
    ) -> Numeric<Output> {
        let Some(previous) = history.back() else {
            return Ok(Output::Warmup);
        };
        let change = internal_mantissa(next.bar.close) - internal_mantissa(previous.bar.close);
        let magnitude = change.abs();
        self.smoothed_ratio(RatioSample {
            numerator: change,
            denominator: magnitude,
            first_period: spec.period,
            second_period: spec.fast_period,
            signal_period: spec.signal_period,
            name: "tsi",
            histogram: true,
        })
    }

    fn smoothed_ratio(&mut self, sample: RatioSample) -> Numeric<Output> {
        let [n_first, n_second, d_first, d_second, signal] = &mut self.averages;
        let (Some(numerator), Some(denominator)) = (
            n_first
                .ema(&sample.numerator, sample.first_period)
                .and_then(|value| n_second.ema(value, sample.second_period)),
            d_first
                .ema(&sample.denominator, sample.first_period)
                .and_then(|value| d_second.ema(value, sample.second_period)),
        ) else {
            return Ok(Output::Warmup);
        };
        if denominator.is_zero() {
            return Ok(Output::Undefined);
        }
        let value = percent(numerator, denominator);
        ema_signal(
            signal,
            sample.signal_period,
            sample.name,
            value,
            sample.histogram,
        )
    }

    fn price_oscillator(
        &mut self,
        spec: &IndicatorSpec,
        next: &Observation,
        history: &VecDeque<Observation>,
    ) -> Numeric<Output> {
        let close = internal_mantissa(next.bar.close);
        let [fast, slow, atr, signal, _] = &mut self.averages;
        let denominator = if self.kind == MomentumKind::MacdV {
            let range = true_range(&next.bar, history.back().map(|row| row.bar.close));
            atr.wilder(&range, spec.period)
        } else {
            None
        };
        let (Some(fast), Some(slow)) = (
            fast.ema(&close, spec.fast_period),
            slow.ema(&close, spec.period),
        ) else {
            return Ok(Output::Warmup);
        };
        let (denominator, name) = if self.kind == MomentumKind::MacdV {
            (
                denominator.expect("ATR and slow EMA have equal warmup"),
                "macd_v",
            )
        } else {
            (slow, "ppo")
        };
        if denominator.is_zero() {
            return Ok(Output::Undefined);
        }
        ema_signal(
            signal,
            spec.signal_period,
            name,
            percent(&(fast - slow), denominator),
            true,
        )
    }

    fn stochastics(
        &mut self,
        spec: &IndicatorSpec,
        next: &Observation,
        history: &VecDeque<Observation>,
    ) -> Numeric<Output> {
        if history.len() + 1 < spec.period {
            return Ok(Output::Warmup);
        }
        let (high, low) = extremes(window(history, next, spec.period));
        let high = internal_mantissa(high);
        let low = internal_mantissa(low);
        let range = &high - &low;
        let close = internal_mantissa(next.bar.close);
        if self.kind == MomentumKind::WilliamsR {
            return if range.is_zero() {
                Ok(Output::Undefined)
            } else {
                scalar(&percent(&(close - high), &range))
            };
        }
        // A completely flat range has no location. Preserve only prior good
        // smoothing state and expose the current undefined observation.
        if range.is_zero() {
            return Ok(Output::Undefined);
        }
        let raw = percent(&(close - low), &range);
        if self.kind == MomentumKind::Stochastic {
            return self.simple_stochastic(raw, spec.fast_period, spec.signal_period);
        }
        let midpoint = units() * 50u8;
        let (previous_k, previous_d) = self
            .kdj
            .as_ref()
            .map_or((&midpoint, &midpoint), |(k, d)| (k, d));
        let k = recursive_smooth(previous_k, &raw, spec.fast_period);
        let d = recursive_smooth(previous_d, &k, spec.signal_period);
        let j = &k * 3u8 - &d * 2u8;
        let output = fields([("k", k.clone()), ("d", d.clone()), ("j", j)]);
        self.kdj = Some((k, d));
        output
    }

    fn stoch_rsi(
        &mut self,
        spec: &IndicatorSpec,
        next: &Observation,
        history: &VecDeque<Observation>,
    ) -> Numeric<Output> {
        let Some(previous) = history.back() else {
            return Ok(Output::Warmup);
        };
        let change = internal_mantissa(next.bar.close) - internal_mantissa(previous.bar.close);
        let flat = change.is_zero();
        let [gains, losses, ..] = &mut self.averages;
        let zero = BigInt::zero();
        let (Some(gain), Some(loss)) = (
            gains.wilder(std::cmp::max(&change, &zero), spec.period),
            losses.wilder(std::cmp::max(&-&change, &zero), spec.period),
        ) else {
            return Ok(Output::Warmup);
        };
        let total = gain + loss;
        let rsi = match self.previous.as_ref() {
            Some(previous) if flat => previous.clone(),
            _ if total.is_zero() => return Ok(Output::Undefined),
            _ => percent(gain, &total),
        };
        self.previous = Some(rsi.clone());
        if self.rsi_window.len() == spec.fast_period {
            self.rsi_window.pop_front();
        }
        self.rsi_window.push_back(rsi.clone());
        if self.rsi_window.len() < spec.fast_period {
            return Ok(Output::Warmup);
        }
        let high = self.rsi_window.iter().max().expect("full RSI window");
        let low = self.rsi_window.iter().min().expect("full RSI window");
        let range = high - low;
        if range.is_zero() {
            return Ok(Output::Undefined);
        }
        self.simple_stochastic(
            percent(&(rsi - low), &range),
            spec.smooth_period,
            spec.signal_period,
        )
    }

    fn simple_stochastic(
        &mut self,
        raw: BigInt,
        k_period: usize,
        d_period: usize,
    ) -> Numeric<Output> {
        let [k, d, ..] = &mut self.means;
        let Some(k) = k.update(raw, k_period) else {
            return Ok(Output::Warmup);
        };
        let Some(d) = d.update(k.clone(), d_period) else {
            return Ok(Output::Warmup);
        };
        fields([("k", k), ("d", d)])
    }

    fn trix(&mut self, spec: &IndicatorSpec, next: &Observation) -> Numeric<Output> {
        let [first, second, third, ..] = &mut self.averages;
        let Some(value) = first
            .ema(&internal_mantissa(next.bar.close), spec.period)
            .and_then(|value| second.ema(value, spec.period))
            .and_then(|value| third.ema(value, spec.period))
        else {
            return Ok(Output::Warmup);
        };
        let Some(previous) = self.previous.replace(value.clone()) else {
            return Ok(Output::Warmup);
        };
        ratio_output(&(value - &previous), &previous)
    }

    fn kst(
        &mut self,
        spec: &IndicatorSpec,
        next: &Observation,
        history: &VecDeque<Observation>,
    ) -> Numeric<Output> {
        let [first, second, third, fourth, signal] = &mut self.means;
        let lengths = [(10, 10), (15, 10), (20, 10), (30, 15)];
        let close = internal_mantissa(next.bar.close);
        let mut kst = BigInt::zero();
        let mut complete = true;
        for (index, ((lag, smooth), mean)) in lengths
            .into_iter()
            .zip([first, second, third, fourth])
            .enumerate()
        {
            let value = lagged(history, lag).and_then(|base| {
                let base = internal_mantissa(base.close);
                (!base.is_zero()).then(|| percent(&(&close - &base), &base))
            });
            if let Some(value) = value {
                if let Some(smoothed) = mean.update(value, smooth) {
                    kst += smoothed * (index + 1);
                } else {
                    complete = false;
                }
            } else {
                *mean = Mean::default();
                complete = false;
            }
        }
        if !complete {
            *signal = Mean::default();
            return Ok(Output::Warmup);
        }
        let Some(signal) = signal.update(kst.clone(), spec.signal_period) else {
            return Ok(Output::Warmup);
        };
        fields([("kst", kst), ("signal", signal)])
    }
}

struct RatioSample {
    numerator: BigInt,
    denominator: BigInt,
    first_period: usize,
    second_period: usize,
    signal_period: usize,
    name: &'static str,
    histogram: bool,
}

fn recursive_smooth(previous: &BigInt, value: &BigInt, period: usize) -> BigInt {
    divide(&(previous * (period - 1) + value), &BigInt::from(period))
}

fn ema_signal(
    state: &mut Average,
    period: usize,
    name: &'static str,
    value: BigInt,
    histogram: bool,
) -> Numeric<Output> {
    let Some(signal) = state.ema(&value, period).cloned() else {
        return Ok(Output::Warmup);
    };
    if histogram {
        let difference = &value - &signal;
        fields([(name, value), ("signal", signal), ("histogram", difference)])
    } else {
        fields([(name, value), ("signal", signal)])
    }
}

fn lagged(history: &VecDeque<Observation>, lag: usize) -> Option<&crate::indicators::Bar> {
    history
        .len()
        .checked_sub(lag)
        .map(|index| &history[index].bar)
}

fn percent(numerator: &BigInt, denominator: &BigInt) -> BigInt {
    ratio(&(numerator * 100u8), denominator)
}

fn ratio_output(numerator: &BigInt, denominator: &BigInt) -> Numeric<Output> {
    if denominator.is_zero() {
        Ok(Output::Undefined)
    } else {
        scalar(&percent(numerator, denominator))
    }
}

fn change(
    kind: MomentumKind,
    spec: &IndicatorSpec,
    next: &Observation,
    history: &VecDeque<Observation>,
) -> Numeric<Output> {
    let Some(base) = lagged(history, spec.period) else {
        return Ok(Output::Warmup);
    };
    let base = internal_mantissa(base.close);
    let difference = internal_mantissa(next.bar.close) - &base;
    if kind == MomentumKind::Roc {
        ratio_output(&difference, &base)
    } else {
        scalar(&difference)
    }
}

fn cci(
    spec: &IndicatorSpec,
    next: &Observation,
    history: &VecDeque<Observation>,
) -> Numeric<Output> {
    if history.len() + 1 < spec.period {
        return Ok(Output::Warmup);
    }
    let typical_times_three = |bar: &crate::indicators::Bar| {
        internal_mantissa(bar.high) + internal_mantissa(bar.low) + internal_mantissa(bar.close)
    };
    let samples = window(history, next, spec.period).map(typical_times_three);
    let sum: BigInt = samples.clone().sum();
    let total_abs_deviation: BigInt = samples
        .map(|value| (value * spec.period - &sum).abs())
        .sum();
    if total_abs_deviation.is_zero() {
        return Ok(Output::Undefined);
    }
    let latest_deviation = typical_times_three(&next.bar) * spec.period - sum;
    scalar(&ratio(
        &(latest_deviation * spec.period * 200u32),
        &(total_abs_deviation * 3u8),
    ))
}

fn cmo(
    spec: &IndicatorSpec,
    next: &Observation,
    history: &VecDeque<Observation>,
) -> Numeric<Output> {
    if history.len() < spec.period {
        return Ok(Output::Warmup);
    }
    let mut closes = window(history, next, spec.period + 1).map(|bar| internal_mantissa(bar.close));
    let first = closes.next().expect("full CMO window");
    let mut left = first.clone();
    let mut total = BigInt::zero();
    for right in closes {
        total += (&right - left).abs();
        left = right;
    }
    ratio_output(&(left - first), &total)
}

fn ultimate(next: &Observation, history: &VecDeque<Observation>) -> Numeric<Output> {
    const PERIODS: [usize; 3] = [7, 14, 28];
    if history.len() < PERIODS[2] {
        return Ok(Output::Warmup);
    }
    let mut pressure = [BigInt::zero(), BigInt::zero(), BigInt::zero()];
    let mut range = [BigInt::zero(), BigInt::zero(), BigInt::zero()];
    let bars = history
        .iter()
        .skip(history.len() - PERIODS[2])
        .chain(iter::once(next));
    for (index, (previous, row)) in bars.clone().zip(bars.skip(1)).enumerate() {
        let previous_close = previous.bar.close;
        let low = row.bar.low.min(previous_close);
        let bp = internal_mantissa(row.bar.close) - internal_mantissa(low);
        let tr = true_range(&row.bar, Some(previous_close));
        let age = PERIODS[2] - index;
        for (period, (pressure, range)) in PERIODS
            .into_iter()
            .zip(pressure.iter_mut().zip(range.iter_mut()))
        {
            if age <= period {
                *pressure += &bp;
                *range += &tr;
            }
        }
    }
    if range.iter().any(BigInt::is_zero) {
        return Ok(Output::Undefined);
    }
    let mix = ratio(&pressure[0], &range[0]) * 4u8
        + ratio(&pressure[1], &range[1]) * 2u8
        + ratio(&pressure[2], &range[2]);
    scalar(&divide(&(mix * 100u8), &7u8.into()))
}
