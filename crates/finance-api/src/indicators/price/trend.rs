use std::collections::VecDeque;

use chrono::NaiveDate;
use num_bigint_dig::BigInt;
use num_traits::{Signed, Zero};
use rust_decimal::Decimal;

use super::{
    PriceKind, divide, extremes, fields, floor_sqrt, log_ratio, price_definition, ratio, scalar,
    true_range, window,
};
use crate::indicators::{
    Bar, IndicatorDefinition, IndicatorSpec,
    algorithm::{Observation, Output},
    math::{Average, Numeric, internal_mantissa},
    registry::period,
};

const HLC: &[&str] = &["high", "low", "close"];
const HL: &[&str] = &["high", "low"];
const CHANNEL: &[&str] = &["middle", "upper", "lower"];
const MIN_TWO: &[crate::indicators::IndicatorParameter] = &[period("period", 2)];
const TENKAN_BARS: usize = 9;
const KIJUN_BARS: usize = 26;
const SENKOU_B_BARS: usize = 52;
const SAR_STEP_PERCENT: u8 = 2;
const SAR_MAX_PERCENT: u8 = 20;

pub(super) const DEFINITIONS: &[IndicatorDefinition] = &[
    IndicatorDefinition {
        inputs: HLC,
        outputs: &["plus_di", "minus_di", "adx"],
        unit: "percent",
        warmup: "2 * period - 1",
        seed: Some("Wilder seed means for directional movement, true range and DX."),
        ..price_definition(
            "indicator.dmi_adx@1.0.0",
            "Wilder directional movement and strength. Equal directional extensions count as zero. A flat denominator yields zero.",
            PriceKind::Trend(TrendKind::DmiAdx),
        )
    },
    IndicatorDefinition {
        inputs: HL,
        outputs: CHANNEL,
        ..price_definition(
            "indicator.donchian@1.0.0",
            "Highest high and lowest low of the trailing window including the current bar, and their midpoint.",
            PriceKind::Trend(TrendKind::Donchian),
        )
    },
    IndicatorDefinition {
        inputs: HLC,
        outputs: CHANNEL,
        seed: Some("Arithmetic means of the first full windows of closes and true ranges."),
        ..price_definition(
            "indicator.keltner@1.0.0",
            "Close EMA plus and minus two Wilder ATRs, using the same period for EMA and ATR.",
            PriceKind::Trend(TrendKind::Keltner),
        )
    },
    IndicatorDefinition {
        inputs: HLC,
        seed: Some("Wilder ATR seed mean. The first active line is the upper band."),
        ..price_definition(
            "indicator.supertrend@1.0.0",
            "Trailing bands around the high-low midpoint at three Wilder ATRs. A close beyond the active band switches the active side.",
            PriceKind::Trend(TrendKind::Supertrend),
        )
    },
    IndicatorDefinition {
        inputs: HLC,
        outputs: &["long", "short"],
        seed: Some("Arithmetic mean of the first full window of true ranges."),
        ..price_definition(
            "indicator.chandelier_exit@1.0.0",
            "Window high minus three Wilder ATRs and window low plus three Wilder ATRs.",
            PriceKind::Trend(TrendKind::ChandelierExit),
        )
    },
    IndicatorDefinition {
        parameters: &[],
        inputs: HLC,
        warmup: "1",
        seed: Some(
            "The first two closes establish direction. The initial stop and extreme are the corresponding two-bar extremes.",
        ),
        ..price_definition(
            "indicator.parabolic_sar@1.0.0",
            "The stop trails the directional extreme with acceleration starting and increasing at 0.02, capped at 0.20. The two prior extremes constrain each update.",
            PriceKind::Trend(TrendKind::ParabolicSar),
        )
    },
    IndicatorDefinition {
        inputs: HL,
        outputs: &["up", "down"],
        unit: "percent",
        warmup: "period",
        ..price_definition(
            "indicator.aroon@1.0.0",
            "Each output is 100 times one minus the age of its most recent window extreme divided by period, based on period plus one bars.",
            PriceKind::Trend(TrendKind::Aroon),
        )
    },
    IndicatorDefinition {
        inputs: HLC,
        outputs: &["plus", "minus"],
        unit: "ratio",
        warmup: "period",
        ..price_definition(
            "indicator.vortex@1.0.0",
            "Window sums of absolute current-high to prior-low and current-low to prior-high differences divided by window true range.",
            PriceKind::Trend(TrendKind::Vortex),
        )
    },
    IndicatorDefinition {
        parameters: MIN_TWO,
        inputs: HLC,
        unit: "percent",
        ..price_definition(
            "indicator.choppiness@1.0.0",
            "100 times the log of total window true range divided by its high-low span, normalized by the log of period.",
            PriceKind::Trend(TrendKind::Choppiness),
        )
    },
    IndicatorDefinition {
        parameters: &[],
        inputs: HLC,
        outputs: &["tenkan", "kijun", "senkou_a", "senkou_b", "chikou"],
        warmup: "51",
        ..price_definition(
            "indicator.ichimoku@1.0.0",
            "Midpoints of the 9-, 26- and 52-bar ranges. Senkou A averages the first two. Chikou is the current close. Values use their observation time before any chart offsets.",
            PriceKind::Trend(TrendKind::Ichimoku),
        )
    },
    IndicatorDefinition {
        parameters: &[],
        inputs: &["high", "low", "close", "trading_day"],
        outputs: &["pivot", "r1", "s1", "r2", "s2", "r3", "s3"],
        warmup: "first bar after the first observed trading day",
        reset: Some("On a trading-day transition use the preceding observed day's aggregate."),
        ..price_definition(
            "indicator.pivot_points@1.0.0",
            "Classic pivot, three resistance and three support levels from the prior trading day's high, low and final close.",
            PriceKind::Trend(TrendKind::PivotPoints),
        )
    },
    IndicatorDefinition {
        parameters: MIN_TWO,
        outputs: CHANNEL,
        ddof: Some(0),
        ..price_definition(
            "indicator.linear_regression_channel@1.0.0",
            "Current endpoint of an ordinary least squares fit to the trailing closes, plus and minus two population residual standard deviations.",
            PriceKind::Trend(TrendKind::LinearRegressionChannel),
        )
    },
];

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::indicators) enum TrendKind {
    DmiAdx,
    Donchian,
    Keltner,
    Supertrend,
    ChandelierExit,
    ParabolicSar,
    Aroon,
    Vortex,
    Choppiness,
    Ichimoku,
    PivotPoints,
    LinearRegressionChannel,
}

impl TrendKind {
    pub(super) fn history_limit(self, spec: &IndicatorSpec) -> usize {
        match self {
            Self::Donchian | Self::ChandelierExit | Self::LinearRegressionChannel => {
                spec.period - 1
            }
            Self::Aroon | Self::Vortex | Self::Choppiness => spec.period,
            Self::Ichimoku => SENKOU_B_BARS - 1,
            Self::ParabolicSar => 2,
            _ => 1,
        }
    }

    pub(super) fn prior_bars(self, spec: &IndicatorSpec) -> usize {
        match self {
            Self::DmiAdx => 2 * spec.period - 1,
            Self::Aroon | Self::Vortex => spec.period,
            Self::ParabolicSar | Self::PivotPoints => 1,
            Self::Ichimoku => SENKOU_B_BARS - 1,
            _ => spec.period - 1,
        }
    }

    pub(super) fn observations_per_update(self, spec: &IndicatorSpec) -> usize {
        match self {
            Self::Donchian | Self::ChandelierExit | Self::LinearRegressionChannel => spec.period,
            Self::Aroon | Self::Vortex | Self::Choppiness => spec.period + 1,
            Self::Ichimoku => TENKAN_BARS + KIJUN_BARS + SENKOU_B_BARS,
            Self::ParabolicSar => 3,
            _ => 2,
        }
    }
}

#[derive(Debug, Clone)]
pub(in crate::indicators) struct TrendState(TrendAlgorithm);

#[derive(Debug, Clone)]
enum TrendAlgorithm {
    DmiAdx(Box<DirectionalMovement>),
    Keltner {
        center: Average,
        atr: Average,
    },
    Supertrend {
        atr: Average,
        bands: Option<TrendBands>,
    },
    ChandelierExit(Average),
    ParabolicSar(Option<Sar>),
    PivotPoints(Pivots),
    Window(TrendKind),
}

impl TrendState {
    pub(super) fn new(kind: TrendKind) -> Self {
        Self(match kind {
            TrendKind::DmiAdx => TrendAlgorithm::DmiAdx(Box::default()),
            TrendKind::Keltner => TrendAlgorithm::Keltner {
                center: Average::default(),
                atr: Average::default(),
            },
            TrendKind::Supertrend => TrendAlgorithm::Supertrend {
                atr: Average::default(),
                bands: None,
            },
            TrendKind::ChandelierExit => TrendAlgorithm::ChandelierExit(Average::default()),
            TrendKind::ParabolicSar => TrendAlgorithm::ParabolicSar(None),
            TrendKind::PivotPoints => TrendAlgorithm::PivotPoints(Pivots::default()),
            _ => TrendAlgorithm::Window(kind),
        })
    }

    pub(super) fn update(
        &mut self,
        spec: &IndicatorSpec,
        next: &Observation,
        history: &VecDeque<Observation>,
    ) -> Numeric<Output> {
        let bar = &next.bar;
        let previous = history.back().map(|row| &row.bar);
        let previous_close = previous.map(|bar| bar.close);
        let period = spec.period;
        match &mut self.0 {
            TrendAlgorithm::DmiAdx(dmi) => match previous {
                Some(prior) => dmi.update(bar, prior, period),
                None => Ok(Output::Warmup),
            },
            TrendAlgorithm::Keltner { center, atr } => {
                let (Some(center), Some(atr)) = (
                    center.ema(&internal_mantissa(bar.close), period),
                    atr.wilder(&true_range(bar, previous_close), period),
                ) else {
                    return Ok(Output::Warmup);
                };
                channel(center.clone(), center + atr * 2_u8, center - atr * 2_u8)
            }
            TrendAlgorithm::Supertrend { atr, bands } => {
                let Some(atr) = atr.wilder(&true_range(bar, previous_close), period) else {
                    return Ok(Output::Warmup);
                };
                let updated = TrendBands::update(bands.as_ref(), atr, bar, previous_close);
                let value = scalar(if updated.rising {
                    &updated.lower
                } else {
                    &updated.upper
                })?;
                *bands = Some(updated);
                Ok(value)
            }
            TrendAlgorithm::ChandelierExit(atr) => {
                let Some(atr) = atr.wilder(&true_range(bar, previous_close), period) else {
                    return Ok(Output::Warmup);
                };
                let (high, low) = extremes(window(history, next, period));
                fields([
                    ("long", internal_mantissa(high) - atr * 3_u8),
                    ("short", internal_mantissa(low) + atr * 3_u8),
                ])
            }
            TrendAlgorithm::ParabolicSar(state) => {
                let Some(previous) = previous else {
                    return Ok(Output::Warmup);
                };
                let older = history.iter().rev().nth(1).map(|row| &row.bar);
                let updated = match state {
                    Some(state) => state.update(bar, previous, older.unwrap_or(previous)),
                    None => Sar::first(bar, previous),
                };
                let value = scalar(&updated.stop)?;
                *state = Some(updated);
                Ok(value)
            }
            TrendAlgorithm::PivotPoints(pivots) => pivots.update(bar),
            TrendAlgorithm::Window(kind) => {
                if history.len() < kind.prior_bars(spec) {
                    return Ok(Output::Warmup);
                }
                match kind {
                    TrendKind::Donchian => {
                        let (high, low) = extremes(window(history, next, period));
                        channel(
                            midpoint(high, low),
                            internal_mantissa(high),
                            internal_mantissa(low),
                        )
                    }
                    TrendKind::Aroon => aroon(history, next, period),
                    TrendKind::Vortex => vortex(history, next, period),
                    TrendKind::Choppiness => choppiness(history, next, period),
                    TrendKind::Ichimoku => ichimoku(history, next),
                    TrendKind::LinearRegressionChannel => regression(history, next, period),
                    _ => unreachable!("recursive trends always have a dedicated state"),
                }
            }
        }
    }
}

#[derive(Debug, Default, Clone)]
struct DirectionalMovement {
    plus: Average,
    minus: Average,
    range: Average,
    dx: Average,
}

impl DirectionalMovement {
    fn update(&mut self, current: &Bar, previous: &Bar, period: usize) -> Numeric<Output> {
        let up = internal_mantissa(current.high) - internal_mantissa(previous.high);
        let down = internal_mantissa(previous.low) - internal_mantissa(current.low);
        let zero = BigInt::zero();
        let up_move = if up > down && up.is_positive() {
            &up
        } else {
            &zero
        };
        let down_move = if down > up && down.is_positive() {
            &down
        } else {
            &zero
        };
        let (Some(plus), Some(minus), Some(range)) = (
            self.plus.wilder(up_move, period),
            self.minus.wilder(down_move, period),
            self.range
                .wilder(&true_range(current, Some(previous.close)), period),
        ) else {
            return Ok(Output::Warmup);
        };
        let movement = plus + minus;
        let dx = if movement.is_zero() {
            BigInt::zero()
        } else {
            ratio(&((plus - minus).abs() * 100_u8), &movement)
        };
        let Some(adx) = self.dx.wilder(&dx, period) else {
            return Ok(Output::Warmup);
        };
        let (plus_di, minus_di) = if range.is_zero() {
            (BigInt::zero(), BigInt::zero())
        } else {
            (
                ratio(&(plus * 100_u8), range),
                ratio(&(minus * 100_u8), range),
            )
        };
        fields([
            ("plus_di", plus_di),
            ("minus_di", minus_di),
            ("adx", adx.clone()),
        ])
    }
}

#[derive(Debug, Clone)]
struct TrendBands {
    upper: BigInt,
    lower: BigInt,
    rising: bool,
}

impl TrendBands {
    fn update(
        previous: Option<&Self>,
        atr: &BigInt,
        bar: &Bar,
        previous_close: Option<Decimal>,
    ) -> Self {
        let middle = midpoint(bar.high, bar.low);
        let distance = atr * 3_u8;
        let mut upper = &middle + &distance;
        let mut lower = &middle - &distance;
        let Some(previous) = previous else {
            return Self {
                upper,
                lower,
                rising: false,
            };
        };
        let previous_close = internal_mantissa(previous_close.expect("bands require a prior bar"));
        if upper >= previous.upper && previous_close <= previous.upper {
            upper.clone_from(&previous.upper);
        }
        if lower <= previous.lower && previous_close >= previous.lower {
            lower.clone_from(&previous.lower);
        }
        let close = internal_mantissa(bar.close);
        let rising = if previous.rising {
            close >= lower
        } else {
            close > upper
        };
        Self {
            upper,
            lower,
            rising,
        }
    }
}

#[derive(Debug, Clone)]
struct Sar {
    rising: bool,
    stop: BigInt,
    extreme: BigInt,
    acceleration: u8,
}

impl Sar {
    fn first(current: &Bar, previous: &Bar) -> Self {
        let rising = current.close >= previous.close;
        let (high, low) = extremes([previous, current].into_iter());
        let (stop, extreme) = if rising { (low, high) } else { (high, low) };
        Self {
            rising,
            stop: internal_mantissa(stop),
            extreme: internal_mantissa(extreme),
            acceleration: SAR_STEP_PERCENT,
        }
    }

    fn update(&self, current: &Bar, previous: &Bar, older: &Bar) -> Self {
        let delta = (&self.extreme - &self.stop) * self.acceleration;
        let provisional = &self.stop + divide(&delta, &BigInt::from(100_u8));
        let high = internal_mantissa(current.high);
        let low = internal_mantissa(current.low);
        let (stop, extended_extreme, reversed) = if self.rising {
            let stop = provisional.min(internal_mantissa(previous.low.min(older.low)));
            let reversed = low < stop;
            (
                stop,
                (high > self.extreme).then_some(high.clone()),
                reversed,
            )
        } else {
            let stop = provisional.max(internal_mantissa(previous.high.max(older.high)));
            let reversed = high > stop;
            (stop, (low < self.extreme).then_some(low.clone()), reversed)
        };
        if reversed {
            let (stop, extreme) = if self.rising {
                (self.extreme.clone().max(high), low)
            } else {
                (self.extreme.clone().min(low), high)
            };
            Self {
                rising: !self.rising,
                stop,
                extreme,
                acceleration: SAR_STEP_PERCENT,
            }
        } else {
            let (extreme, acceleration) = match extended_extreme {
                Some(extreme) => (
                    extreme,
                    (self.acceleration + SAR_STEP_PERCENT).min(SAR_MAX_PERCENT),
                ),
                None => (self.extreme.clone(), self.acceleration),
            };
            Self {
                rising: self.rising,
                stop,
                extreme,
                acceleration,
            }
        }
    }
}

#[derive(Debug, Clone, Default)]
struct Pivots {
    day: Option<Day>,
    previous: Option<Day>,
}

impl Pivots {
    fn update(&mut self, bar: &Bar) -> Numeric<Output> {
        match &mut self.day {
            Some(day) if day.date == bar.trading_day => {
                day.high = day.high.max(bar.high);
                day.low = day.low.min(bar.low);
                day.close = bar.close;
            }
            _ => {
                self.previous = self.day.replace(Day {
                    date: bar.trading_day,
                    high: bar.high,
                    low: bar.low,
                    close: bar.close,
                });
            }
        }
        let Some(day) = self.previous else {
            return Ok(Output::Warmup);
        };
        let high = internal_mantissa(day.high);
        let low = internal_mantissa(day.low);
        let span = &high - &low;
        let pivot = divide(
            &(&high + &low + internal_mantissa(day.close)),
            &BigInt::from(3_u8),
        );
        fields([
            ("r1", &pivot * 2_u8 - &low),
            ("s1", &pivot * 2_u8 - &high),
            ("r2", &pivot + &span),
            ("s2", &pivot - &span),
            ("r3", &high + (&pivot - &low) * 2_u8),
            ("s3", &low - (&high - &pivot) * 2_u8),
            ("pivot", pivot),
        ])
    }
}

#[derive(Debug, Clone, Copy)]
struct Day {
    date: NaiveDate,
    high: Decimal,
    low: Decimal,
    close: Decimal,
}

fn aroon(history: &VecDeque<Observation>, next: &Observation, period: usize) -> Numeric<Output> {
    let (mut high, mut low) = (Decimal::MIN, Decimal::MAX);
    let (mut high_idx, mut low_idx) = (0, 0);
    for (index, bar) in window(history, next, period + 1).enumerate() {
        if bar.high >= high {
            high = bar.high;
            high_idx = index;
        }
        if bar.low <= low {
            low = bar.low;
            low_idx = index;
        }
    }
    let period = BigInt::from(period);
    fields([
        ("up", ratio(&BigInt::from(high_idx * 100), &period)),
        ("down", ratio(&BigInt::from(low_idx * 100), &period)),
    ])
}

fn vortex(history: &VecDeque<Observation>, next: &Observation, period: usize) -> Numeric<Output> {
    let mut bars = window(history, next, period + 1);
    let mut previous = bars.next().expect("ready Vortex has period plus one bars");
    let (mut range, mut up, mut down) = (BigInt::zero(), BigInt::zero(), BigInt::zero());
    for bar in bars {
        up += (internal_mantissa(bar.high) - internal_mantissa(previous.low)).abs();
        down += (internal_mantissa(bar.low) - internal_mantissa(previous.high)).abs();
        range += true_range(bar, Some(previous.close));
        previous = bar;
    }
    if range.is_zero() {
        return Ok(Output::Undefined);
    }
    fields([
        ("plus", ratio(&up, &range)),
        ("minus", ratio(&down, &range)),
    ])
}

fn choppiness(
    history: &VecDeque<Observation>,
    next: &Observation,
    period: usize,
) -> Numeric<Output> {
    let mut previous = history
        .len()
        .checked_sub(period)
        .map(|index| history[index].bar.close);
    let (mut high, mut low) = (Decimal::MIN, Decimal::MAX);
    let mut total = BigInt::zero();
    for bar in window(history, next, period) {
        high = high.max(bar.high);
        low = low.min(bar.low);
        total += true_range(bar, previous);
        previous = Some(bar.close);
    }
    let span = internal_mantissa(high) - internal_mantissa(low);
    if span.is_zero() {
        return Ok(Output::Undefined);
    }
    let scaled = ratio(
        &(log_ratio(&total, &span) * 100_u8),
        &log_ratio(&BigInt::from(period), &BigInt::from(1_u8)),
    );
    scalar(&scaled)
}

fn ichimoku(history: &VecDeque<Observation>, next: &Observation) -> Numeric<Output> {
    let centered_range = |period| {
        let (high, low) = extremes(window(history, next, period));
        midpoint(high, low)
    };
    let tenkan = centered_range(TENKAN_BARS);
    let kijun = centered_range(KIJUN_BARS);
    let senkou_a = divide(&(&tenkan + &kijun), &BigInt::from(2_u8));
    fields([
        ("tenkan", tenkan),
        ("kijun", kijun),
        ("senkou_a", senkou_a),
        ("senkou_b", centered_range(SENKOU_B_BARS)),
        ("chikou", internal_mantissa(next.bar.close)),
    ])
}

fn regression(
    history: &VecDeque<Observation>,
    next: &Observation,
    period: usize,
) -> Numeric<Output> {
    let last_index = period as i32 - 1;
    let (mut sum_y, mut sum_yy, mut sum_zy, mut sum_zz) = (
        BigInt::zero(),
        BigInt::zero(),
        BigInt::zero(),
        BigInt::zero(),
    );
    for (index, bar) in window(history, next, period).enumerate() {
        // Doubling and centering each index makes the intercept and residual
        // variance exact without storing or rounding individual fitted values.
        let z = 2 * index as i32 - last_index;
        let y = internal_mantissa(bar.close);
        sum_y += &y;
        sum_yy += &y * &y;
        sum_zy += y * z;
        sum_zz += z * z;
    }
    let count = BigInt::from(period);
    let scale = &count * &sum_zz;
    let projected = divide(&(&sum_y * &sum_zz + &sum_zy * &count * last_index), &scale);
    let variance_numerator =
        (sum_yy * &count - &sum_y * &sum_y) * &sum_zz - &sum_zy * &sum_zy * &count;
    let width = floor_sqrt(&(variance_numerator * 4_u8 / (scale * count)));
    channel(projected.clone(), &projected + &width, &projected - &width)
}

fn midpoint(high: Decimal, low: Decimal) -> BigInt {
    divide(
        &(internal_mantissa(high) + internal_mantissa(low)),
        &BigInt::from(2_u8),
    )
}

fn channel(middle: BigInt, upper: BigInt, lower: BigInt) -> Numeric<Output> {
    fields([("middle", middle), ("upper", upper), ("lower", lower)])
}
