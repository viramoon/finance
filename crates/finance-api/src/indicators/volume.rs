//! Volume and OHLCV indicators. All recursive state uses the common 64-place grid.

mod session;

use std::{cmp::Ordering, collections::VecDeque, iter, sync::LazyLock};

use num_bigint_dig::BigInt;
use num_integer::Integer;
use num_traits::{Signed, Zero};
use rust_decimal::Decimal;

use super::{
    Bar, IndicatorSpec, OUTPUT_DECIMAL_PLACES,
    algorithm::{Observation, Output},
    math::{
        Average, Numeric, internal_mantissa, internal_output, output_from_coefficient,
        rounded_quotient, rounded_ratio, rounded_scaled_ratio, scaled_mantissa,
    },
    registry::{COMMON, IndicatorDefinition, IndicatorParameter, Kind, ParameterRule, period},
    statistics::floor_sqrt,
};
use session::{DailyAverage, SessionRvol};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum VolumeKind {
    Relative,
    RelativeAtTime,
    RelativeCumulativeAtTime,
    ZScore,
    Percentile,
    RateOfChange,
    PercentageOscillator,
    Obv,
    Adl,
    MoneyFlow,
    ChaikinOscillator,
    MoneyFlowIndex,
    PriceVolumeTrend,
    ForceIndex,
    EaseOfMovement,
    Klinger,
    NegativeIndex,
    PositiveIndex,
    UpDownVolume,
    VolumeRatio,
    EstimatedTurnover,
    AverageDailyVolume,
    EstimatedAverageDailyTurnover,
    Amihud,
}

const V: &[&str] = &["volume"];
const CV: &[&str] = &["close", "volume"];
const HLV: &[&str] = &["high", "low", "volume"];
const HLCV: &[&str] = &["high", "low", "close", "volume"];
const SESSIONS: &[&str] = &["volume", "trading_day", "open_ts", "end_ts"];
const HLCV_SESSION: &[&str] = &[
    "high",
    "low",
    "close",
    "volume",
    "trading_day",
    "open_ts",
    "end_ts",
];
const FLOW: &[&str] = &["oscillator", "signal", "histogram"];
const QTY: &str = "base_quantity";
const RATIO: &str = "ratio";
const PERCENT: &str = "percent";
const NOTIONAL: &str = "quote_currency";
const FAST_SLOW: &[IndicatorParameter] = &[period("fast_period", 1), period("slow_period", 2)];
const SIGNAL: &[IndicatorParameter] = &[
    period("fast_period", 1),
    period("slow_period", 2),
    period("signal_period", 1),
];
const SESSION_PERIOD: &[IndicatorParameter] = &[IndicatorParameter {
    name: "period",
    rule: ParameterRule::Period { min: 1, max: 31 },
}];
const TWO_OR_MORE: &[IndicatorParameter] = &[period("period", 2)];

macro_rules! definition {
    ($id:literal, $kind:ident, $description:literal, $inputs:expr, $unit:expr, $warmup:literal $(, $field:ident = $value:expr)* $(,)?) => {
        IndicatorDefinition {
            id: concat!("indicator.", $id, "@1.0.0"),
            kind: Kind::Volume(VolumeKind::$kind),
            description: $description,
            inputs: $inputs,
            unit: $unit,
            warmup: $warmup,
            $($field: $value,)*
            ..COMMON
        }
    };
}

pub(super) const DEFINITIONS: &[IndicatorDefinition] = &[
    definition!(
        "rvol",
        Relative,
        "Current volume divided by mean volume of the prior period bars.",
        V,
        RATIO,
        "period"
    ),
    definition!(
        "rvol_at_time",
        RelativeAtTime,
        "Current volume divided by the mean for the same UTC clock slot and bar duration in the prior period observed sessions.",
        SESSIONS,
        RATIO,
        "period prior observed trading days",
        parameters = SESSION_PERIOD,
        missing_bar = "After warmup, every previous trading day in the comparison window must have the same UTC slot and bar duration."
    ),
    definition!(
        "rvol_cumulative_at_time",
        RelativeCumulativeAtTime,
        "Current cumulative session volume divided by the mean of comparable contiguous prior session prefixes at the same UTC slot.",
        SESSIONS,
        RATIO,
        "period prior comparable trading days after the first observed day",
        parameters = SESSION_PERIOD,
        missing_bar = "A missing slot, incompatible session start, or observed gap in a contributing session prefix makes the value undefined.",
        reset = Some(
            "The cumulative quantity resets each trading day; a gap makes that day's remaining prefixes unavailable."
        )
    ),
    definition!(
        "volume_zscore",
        ZScore,
        "Current volume minus the prior period mean, divided by their population standard deviation.",
        V,
        "standard_deviations",
        "period",
        parameters = TWO_OR_MORE,
        ddof = Some(0)
    ),
    definition!(
        "volume_percentile",
        Percentile,
        "Fraction of the prior period volumes below the current volume, with half weight for ties.",
        V,
        RATIO,
        "period"
    ),
    definition!(
        "vroc",
        RateOfChange,
        "Percentage change in volume from period earlier observed bars.",
        V,
        PERCENT,
        "period"
    ),
    definition!(
        "pvo",
        PercentageOscillator,
        "Fast minus slow EMA of volume, as a percentage of the slow EMA.",
        V,
        PERCENT,
        "slow_period + signal_period - 2",
        parameters = SIGNAL,
        outputs = FLOW,
        seed = Some("Each EMA seeds with its first full arithmetic mean.")
    ),
    definition!(
        "obv",
        Obv,
        "Cumulative volume signed by the change from the preceding close.",
        CV,
        QTY,
        "0",
        parameters = &[],
        seed = Some("The first bar's value is zero.")
    ),
    definition!(
        "adl",
        Adl,
        "Cumulative bar volume multiplied by the signed close location within the high-low range.",
        HLCV,
        QTY,
        "0",
        parameters = &[],
        seed = Some("Starts at zero before the first bar. A flat price range contributes zero.")
    ),
    definition!(
        "cmf",
        MoneyFlow,
        "Rolling sum of signed close-location volume divided by rolling total volume.",
        HLCV,
        RATIO,
        "period - 1"
    ),
    definition!(
        "chaikin_oscillator",
        ChaikinOscillator,
        "Fast minus slow EMA of the accumulation/distribution line.",
        HLCV,
        QTY,
        "slow_period - 1",
        parameters = FAST_SLOW,
        seed = Some(
            "Each EMA seeds with its first full arithmetic mean; flat price ranges add zero to the ADL."
        )
    ),
    definition!(
        "mfi",
        MoneyFlowIndex,
        "Typical price times volume, grouped by rising or falling typical price and expressed as positive flow's percentage of both groups.",
        HLCV,
        "mfi_points_0_to_100",
        "period"
    ),
    definition!(
        "pvt",
        PriceVolumeTrend,
        "Cumulative volume weighted by the simple change from the preceding close.",
        CV,
        QTY,
        "0",
        parameters = &[],
        seed = Some("Starts at zero on the first bar.")
    ),
    definition!(
        "force_index",
        ForceIndex,
        "EMA of the close change multiplied by current volume.",
        CV,
        NOTIONAL,
        "period",
        seed = Some(
            "EMA of price-times-quantity changes, seeded with their first full arithmetic mean."
        )
    ),
    definition!(
        "ease_of_movement",
        EaseOfMovement,
        "Mean of midpoint changes multiplied by their current high-low range and divided by volume.",
        HLV,
        "price_squared_per_base_unit",
        "period"
    ),
    definition!(
        "klinger_volume_oscillator",
        Klinger,
        "Fast minus slow EMA of signed, range-adjusted volume force, its signal EMA, and their difference.",
        HLCV,
        QTY,
        "slow_period + signal_period - 1",
        parameters = SIGNAL,
        outputs = FLOW,
        seed = Some(
            "Each EMA seeds with its first full arithmetic mean; directional volume force begins on the second bar."
        )
    ),
    definition!(
        "nvi",
        NegativeIndex,
        "Index updated by the close return only when current volume is below the prior volume.",
        CV,
        "index_points",
        "0",
        parameters = &[],
        seed = Some("Starts at 1000.")
    ),
    definition!(
        "pvi",
        PositiveIndex,
        "Index updated by the close return only when current volume exceeds the prior volume.",
        CV,
        "index_points",
        "0",
        parameters = &[],
        seed = Some("Starts at 1000.")
    ),
    definition!(
        "up_down_volume",
        UpDownVolume,
        "Rolling sums of volume on up, down and flat closes compared to their preceding closes.",
        CV,
        QTY,
        "period",
        outputs = &["up", "down", "flat"]
    ),
    definition!(
        "volume_ratio",
        VolumeRatio,
        "Up volume plus half the flat volume, divided by down volume plus half the flat volume and multiplied by 100.",
        CV,
        PERCENT,
        "period"
    ),
    definition!(
        "estimated_turnover",
        EstimatedTurnover,
        "Absolute bar typical price multiplied by bar volume, an estimate of turnover.",
        HLCV,
        NOTIONAL,
        "0",
        parameters = &[]
    ),
    definition!(
        "average_daily_volume",
        AverageDailyVolume,
        "Mean daily volume of completed contiguous observed trading sessions.",
        SESSIONS,
        QTY,
        "period completed comparable trading days after the first observed day"
    ),
    definition!(
        "estimated_average_daily_turnover",
        EstimatedAverageDailyTurnover,
        "Mean daily bar-estimated turnover of completed contiguous observed trading sessions.",
        HLCV_SESSION,
        NOTIONAL,
        "period completed comparable trading days after the first observed day"
    ),
    definition!(
        "amihud",
        Amihud,
        "Mean absolute simple close return divided by estimated bar turnover.",
        HLCV,
        "inverse_quote_currency",
        "period"
    ),
];

impl VolumeKind {
    pub(super) fn prior_bars(self, spec: &IndicatorSpec) -> usize {
        match self {
            Self::Relative
            | Self::RelativeAtTime
            | Self::ZScore
            | Self::Percentile
            | Self::RateOfChange
            | Self::MoneyFlowIndex
            | Self::ForceIndex
            | Self::EaseOfMovement
            | Self::UpDownVolume
            | Self::VolumeRatio
            | Self::Amihud => spec.period,
            Self::RelativeCumulativeAtTime
            | Self::AverageDailyVolume
            | Self::EstimatedAverageDailyTurnover => spec.period + 1,
            Self::MoneyFlow | Self::ChaikinOscillator => spec.period - 1,
            Self::PercentageOscillator => spec.period + spec.signal_period - 2,
            Self::Klinger => spec.period + spec.signal_period - 1,
            _ => 0,
        }
    }

    pub(super) fn observations_per_update(self, spec: &IndicatorSpec) -> usize {
        match self {
            // The current mutable page is bounded. Charge fixed bookkeeping
            // plus one lookup and accumulation for each prior session.
            Self::RelativeAtTime | Self::RelativeCumulativeAtTime => spec.period + 16,
            Self::AverageDailyVolume | Self::EstimatedAverageDailyTurnover => spec.period + 1,
            Self::Relative
            | Self::ZScore
            | Self::Percentile
            | Self::MoneyFlow
            | Self::MoneyFlowIndex
            | Self::EaseOfMovement
            | Self::UpDownVolume
            | Self::VolumeRatio
            | Self::Amihud => spec.period,
            _ => 1,
        }
    }

    pub(super) fn history_limit(self, spec: &IndicatorSpec) -> usize {
        match self {
            Self::Relative
            | Self::ZScore
            | Self::Percentile
            | Self::RateOfChange
            | Self::MoneyFlowIndex
            | Self::EaseOfMovement
            | Self::UpDownVolume
            | Self::VolumeRatio
            | Self::Amihud => spec.period,
            Self::MoneyFlow => spec.period - 1,
            _ => 1,
        }
    }
}

#[derive(Debug, Clone)]
pub(super) struct Volume(State);

#[derive(Debug, Clone)]
enum State {
    Window,
    Cumulative(BigInt),
    Force(Average),
    Oscillator(Oscillator),
    Klinger(Klinger),
    Session(SessionRvol),
    Daily(DailyAverage),
}

impl Volume {
    pub(super) fn new(kind: VolumeKind) -> Self {
        Self(match kind {
            VolumeKind::Obv | VolumeKind::Adl | VolumeKind::PriceVolumeTrend => {
                State::Cumulative(BigInt::zero())
            }
            VolumeKind::NegativeIndex | VolumeKind::PositiveIndex => {
                State::Cumulative(internal_mantissa(Decimal::from(1000)))
            }
            VolumeKind::ForceIndex => State::Force(Average::default()),
            VolumeKind::PercentageOscillator | VolumeKind::ChaikinOscillator => {
                State::Oscillator(Oscillator::default())
            }
            VolumeKind::Klinger => State::Klinger(Klinger::default()),
            VolumeKind::RelativeAtTime | VolumeKind::RelativeCumulativeAtTime => {
                State::Session(SessionRvol::default())
            }
            VolumeKind::AverageDailyVolume | VolumeKind::EstimatedAverageDailyTurnover => {
                State::Daily(DailyAverage::default())
            }
            _ => State::Window,
        })
    }

    pub(super) fn update(
        &mut self,
        spec: &IndicatorSpec,
        next: &Observation,
        history: &VecDeque<Observation>,
    ) -> Numeric<Output> {
        let Kind::Volume(kind) = spec.kind() else {
            unreachable!("volume state requires a volume indicator");
        };
        let bar = &next.bar;
        let previous = history.back().map(|observation| &observation.bar);
        match &mut self.0 {
            State::Window => window(kind, bar, history, spec.period),
            State::Cumulative(total) => cumulative(kind, total, bar, previous),
            State::Force(average) => {
                let Some(previous) = previous else {
                    return Ok(Output::Warmup);
                };
                let sample = multiply(
                    &(internal_mantissa(bar.close) - internal_mantissa(previous.close)),
                    &internal_mantissa(bar.volume),
                );
                average
                    .ema(&sample, spec.period)
                    .map_or(Ok(Output::Warmup), output)
            }
            State::Oscillator(state) => state.update(kind, bar, spec),
            State::Klinger(state) => state.update(bar, previous, spec),
            State::Session(state) => state.update(
                bar,
                spec.period,
                kind == VolumeKind::RelativeCumulativeAtTime,
            ),
            State::Daily(state) => state.update(
                bar,
                spec.period,
                kind == VolumeKind::EstimatedAverageDailyTurnover,
            ),
        }
    }
}

fn window(
    kind: VolumeKind,
    bar: &Bar,
    history: &VecDeque<Observation>,
    period: usize,
) -> Numeric<Output> {
    if kind == VolumeKind::EstimatedTurnover {
        return output(&estimated_turnover(bar));
    }

    let lookback = if kind == VolumeKind::MoneyFlow {
        period - 1
    } else {
        period
    };
    if history.len() < lookback {
        return Ok(Output::Warmup);
    }
    let prior = history
        .iter()
        .skip(history.len() - lookback)
        .map(|row| &row.bar);
    let samples = prior.clone().chain(iter::once(bar));
    let pairs = samples.clone().zip(samples.skip(1));
    match kind {
        VolumeKind::Relative => ratio(
            &(scaled_mantissa(bar.volume) * period),
            &prior.map(|row| scaled_mantissa(row.volume)).sum(),
        ),
        VolumeKind::ZScore => zscore(bar.volume, prior.map(|row| row.volume), period),
        VolumeKind::Percentile => {
            let rank: usize = prior
                .map(|row| match row.volume.cmp(&bar.volume) {
                    Ordering::Less => 2,
                    Ordering::Equal => 1,
                    Ordering::Greater => 0,
                })
                .sum();
            ratio(&rank.into(), &(2 * period).into())
        }
        VolumeKind::RateOfChange => {
            let baseline = scaled_mantissa(history[history.len() - period].bar.volume);
            let numerator = (scaled_mantissa(bar.volume) - &baseline) * 100_u8;
            ratio(&numerator, &baseline)
        }
        VolumeKind::MoneyFlow => {
            let mut flow = BigInt::zero();
            let mut volume = BigInt::zero();
            for sample in prior.chain(iter::once(bar)) {
                flow += adl(sample);
                volume += internal_mantissa(sample.volume);
            }
            ratio(&flow, &volume)
        }
        VolumeKind::MoneyFlowIndex => money_flow_index(pairs),
        VolumeKind::EaseOfMovement => paired_mean(pairs, period, |previous, current| {
            let midpoint_movement = (internal_mantissa(current.high)
                + internal_mantissa(current.low))
                - (internal_mantissa(previous.high) + internal_mantissa(previous.low));
            let width = internal_mantissa(current.high) - internal_mantissa(current.low);
            let denominator = internal_mantissa(current.volume) * 2_u8;
            if denominator.is_zero() {
                return None;
            }
            Some(rounded_quotient(&(midpoint_movement * width), &denominator))
        }),
        VolumeKind::UpDownVolume | VolumeKind::VolumeRatio => {
            let (mut up, mut down, mut flat) = (BigInt::zero(), BigInt::zero(), BigInt::zero());
            for (previous, current) in pairs {
                let bucket = match current.close.cmp(&previous.close) {
                    Ordering::Greater => &mut up,
                    Ordering::Less => &mut down,
                    Ordering::Equal => &mut flat,
                };
                *bucket += scaled_mantissa(current.volume);
            }
            if kind == VolumeKind::VolumeRatio {
                return ratio(&((up * 2_u8 + &flat) * 100_u8), &(down * 2_u8 + flat));
            }
            Ok(Output::Channels([
                ("up", rounded_scaled_ratio(&up, &1.into())?),
                ("down", rounded_scaled_ratio(&down, &1.into())?),
                ("flat", rounded_scaled_ratio(&flat, &1.into())?),
            ]))
        }
        VolumeKind::Amihud => paired_mean(pairs, period, |previous, current| {
            static NUMERATOR_SCALE: LazyLock<BigInt> = LazyLock::new(|| {
                let unit = internal_one();
                &unit * &unit * unit * 3_u8
            });
            let base = internal_mantissa(previous.close);
            let turnover_numerator =
                signed_typical_sum(current).abs() * internal_mantissa(current.volume);
            let denominator = base.abs() * turnover_numerator;
            if denominator.is_zero() {
                return None;
            }
            let change = (internal_mantissa(current.close) - base).abs();
            let numerator = change * &*NUMERATOR_SCALE;
            Some(rounded_quotient(&numerator, &denominator))
        }),
        _ => unreachable!("volume state and kind disagree"),
    }
}

fn paired_mean<'a>(
    pairs: impl Iterator<Item = (&'a Bar, &'a Bar)>,
    period: usize,
    measure: impl Fn(&Bar, &Bar) -> Option<BigInt>,
) -> Numeric<Output> {
    let mut sum = BigInt::zero();
    for (previous, current) in pairs {
        let Some(value) = measure(previous, current) else {
            return Ok(Output::Undefined);
        };
        sum += value;
    }
    output(&rounded_quotient(&sum, &period.into()))
}

fn zscore(sample: Decimal, prior: impl Iterator<Item = Decimal>, period: usize) -> Numeric<Output> {
    let (mut sum, mut sum_squares) = (BigInt::zero(), BigInt::zero());
    for sample in prior.map(scaled_mantissa) {
        sum += &sample;
        sum_squares += &sample * &sample;
    }
    let radicand = sum_squares * period - &sum * &sum;
    if radicand.is_zero() {
        return Ok(Output::Undefined);
    }
    let centered = scaled_mantissa(sample) * period - sum;
    let scaled = centered.abs() * 10_u64.pow(OUTPUT_DECIMAL_PLACES);
    let numerator_squared = &scaled * &scaled;
    let floor = floor_sqrt(&(&numerator_squared / &radicand));
    let midpoint = &floor * 2_u8 + 1_u8;
    let side = (numerator_squared * 4_u8).cmp(&(&midpoint * &midpoint * &radicand));
    let coeff = if side == Ordering::Greater || (side == Ordering::Equal && floor.is_odd()) {
        floor + 1_u8
    } else {
        floor
    };
    output_from_coefficient(if centered.is_negative() {
        -coeff
    } else {
        coeff
    })
    .map(Output::Scalar)
}

fn money_flow_index<'a>(pairs: impl Iterator<Item = (&'a Bar, &'a Bar)>) -> Numeric<Output> {
    let mut positive = BigInt::zero();
    let mut negative = BigInt::zero();
    for (previous, current) in pairs {
        let previous_typical_sum = signed_typical_sum(previous);
        let typical_sum = signed_typical_sum(current);
        if typical_sum.is_negative() || previous_typical_sum.is_negative() {
            return Ok(Output::Undefined);
        }
        let bucket = match typical_sum.cmp(&previous_typical_sum) {
            Ordering::Greater => &mut positive,
            Ordering::Less => &mut negative,
            Ordering::Equal => continue,
        };
        // The common divisor of three and the price-quantity scale cancel in the ratio.
        *bucket += typical_sum * internal_mantissa(current.volume);
    }
    ratio(&(&positive * 100_u8), &(positive + negative))
}

fn cumulative(
    kind: VolumeKind,
    total: &mut BigInt,
    bar: &Bar,
    previous: Option<&Bar>,
) -> Numeric<Output> {
    match kind {
        VolumeKind::Adl => *total += adl(bar),
        VolumeKind::Obv => {
            if let Some(previous) = previous {
                match bar.close.cmp(&previous.close) {
                    Ordering::Greater => *total += internal_mantissa(bar.volume),
                    Ordering::Less => *total -= internal_mantissa(bar.volume),
                    Ordering::Equal => {}
                }
            }
        }
        VolumeKind::PriceVolumeTrend | VolumeKind::NegativeIndex | VolumeKind::PositiveIndex => {
            if let Some(previous) = previous {
                let active = kind == VolumeKind::PriceVolumeTrend
                    || (kind == VolumeKind::NegativeIndex && bar.volume < previous.volume)
                    || (kind == VolumeKind::PositiveIndex && bar.volume > previous.volume);
                if active {
                    let base = internal_mantissa(previous.close);
                    if base.is_zero() {
                        return Ok(Output::Undefined);
                    }
                    let multiplier = if kind == VolumeKind::PriceVolumeTrend {
                        internal_mantissa(bar.volume)
                    } else {
                        total.clone()
                    };
                    let change = internal_mantissa(bar.close) - &base;
                    *total += signed_quotient(&(change * multiplier), &base);
                }
            }
        }
        _ => unreachable!("volume state and kind disagree"),
    }
    output(total)
}

#[derive(Debug, Clone, Default)]
struct Oscillator {
    seen: usize,
    fast: Average,
    slow: Average,
    signal: Average,
    line: BigInt,
}

impl Oscillator {
    fn update(&mut self, kind: VolumeKind, bar: &Bar, spec: &IndicatorSpec) -> Numeric<Output> {
        let sample = if kind == VolumeKind::ChaikinOscillator {
            self.line += adl(bar);
            self.line.clone()
        } else {
            internal_mantissa(bar.volume)
        };
        let normalize = kind == VolumeKind::PercentageOscillator;
        let output = self.evaluate(&sample, spec, normalize)?;
        if !normalize {
            return Ok(output);
        }
        let prior = self.seen;
        self.seen = prior.saturating_add(1);
        if prior < kind.prior_bars(spec) {
            Ok(Output::Warmup)
        } else if matches!(output, Output::Warmup) {
            // Zero slow EMA can leave the signal waiting for usable seeds.
            Ok(Output::Undefined)
        } else {
            Ok(output)
        }
    }

    fn evaluate(
        &mut self,
        sample: &BigInt,
        spec: &IndicatorSpec,
        normalize: bool,
    ) -> Numeric<Output> {
        let (Some(fast), Some(slow)) = (
            self.fast.ema(sample, spec.fast_period),
            self.slow.ema(sample, spec.period),
        ) else {
            return Ok(Output::Warmup);
        };
        let difference = fast - slow;
        let line = if normalize {
            if slow.is_zero() {
                return Ok(Output::Undefined);
            }
            rounded_quotient(&(difference * internal_one() * 100_u8), slow)
        } else {
            difference
        };
        if spec.signal_period == 0 {
            return output(&line);
        }
        let Some(signal) = self.signal.ema(&line, spec.signal_period) else {
            return Ok(Output::Warmup);
        };
        Ok(Output::Channels([
            ("oscillator", internal_output(&line)?),
            ("signal", internal_output(signal)?),
            ("histogram", internal_output(&(&line - signal))?),
        ]))
    }
}

#[derive(Debug, Clone, Default)]
struct Klinger {
    trend: i8,
    cumulative_width: BigInt,
    oscillator: Oscillator,
}

impl Klinger {
    fn update(
        &mut self,
        bar: &Bar,
        previous: Option<&Bar>,
        spec: &IndicatorSpec,
    ) -> Numeric<Output> {
        let width = internal_mantissa(bar.high) - internal_mantissa(bar.low);
        let Some(previous) = previous else {
            self.cumulative_width = width;
            return Ok(Output::Warmup);
        };
        let trend = match signed_typical_sum(bar).cmp(&signed_typical_sum(previous)) {
            Ordering::Greater => 1,
            Ordering::Less => -1,
            Ordering::Equal => self.trend,
        };
        if trend != self.trend {
            self.cumulative_width =
                internal_mantissa(previous.high) - internal_mantissa(previous.low);
        }
        self.trend = trend;
        self.cumulative_width += &width;
        let force = if self.cumulative_width.is_zero() {
            BigInt::zero()
        } else {
            let range_adjustment = (&self.cumulative_width - width) * 200_u16;
            rounded_quotient(
                &(internal_mantissa(bar.volume) * range_adjustment * self.trend),
                &self.cumulative_width,
            )
        };
        self.oscillator.evaluate(&force, spec, false)
    }
}

fn adl(bar: &Bar) -> BigInt {
    let high = internal_mantissa(bar.high);
    let low = internal_mantissa(bar.low);
    let range = &high - &low;
    if range.is_zero() {
        return BigInt::zero();
    }
    let location = internal_mantissa(bar.close) * 2_u8 - high - low;
    rounded_quotient(&(location * internal_mantissa(bar.volume)), &range)
}

fn signed_typical_sum(bar: &Bar) -> BigInt {
    internal_mantissa(bar.high) + internal_mantissa(bar.low) + internal_mantissa(bar.close)
}

fn estimated_turnover(bar: &Bar) -> BigInt {
    rounded_quotient(
        &(signed_typical_sum(bar).abs() * internal_mantissa(bar.volume)),
        &(internal_one() * 3_u8),
    )
}

fn internal_one() -> BigInt {
    internal_mantissa(Decimal::ONE)
}

fn multiply(left: &BigInt, right: &BigInt) -> BigInt {
    rounded_quotient(&(left * right), &internal_one())
}

fn signed_quotient(numerator: &BigInt, denominator: &BigInt) -> BigInt {
    if denominator.is_negative() {
        rounded_quotient(&-numerator, &-denominator)
    } else {
        rounded_quotient(numerator, denominator)
    }
}

fn output(value: &BigInt) -> Numeric<Output> {
    internal_output(value).map(Output::Scalar)
}

fn ratio(numerator: &BigInt, denominator: &BigInt) -> Numeric<Output> {
    if denominator.is_zero() {
        return Ok(Output::Undefined);
    }
    rounded_ratio(numerator, denominator).map(Output::Scalar)
}
