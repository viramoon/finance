use std::collections::{HashSet, VecDeque};

use chrono::{DateTime, Utc};
use finance_market_protocol::{DecimalText, Token};
use num_bigint_dig::BigInt;
use num_traits::Zero;
use rust_decimal::Decimal;
use serde::{Deserialize, Serialize};
use utoipa::ToSchema;

use super::{
    MAX_OBSERVATIONS, MetricError, ObservationTime, SeriesIdentity,
    math::{coefficient, ratio},
    require, validate_times,
};

const MAX_MEMBERS: usize = 1_000;
const MAX_MEMBER_BARS: usize = 32_000;

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct BreadthBar {
    pub time: ObservationTime,
    pub high: DecimalText,
    pub low: DecimalText,
    pub close: DecimalText,
    /// Omit when same-unit traded volume is unavailable.
    pub volume: Option<DecimalText>,
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct BreadthMember {
    pub series: SeriesIdentity,
    pub volume_unit: Token,
    pub bars: Vec<BreadthBar>,
}

#[derive(Debug, Deserialize, ToSchema)]
#[serde(deny_unknown_fields)]
pub struct BreadthInput {
    pub universe: Token,
    pub roster_available_at: DateTime<Utc>,
    pub sessions: Vec<DateTime<Utc>>,
    pub high_low_period: usize,
    pub moving_average_period: usize,
    pub members: Vec<BreadthMember>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct BreadthFrame {
    pub session: DateTime<Utc>,
    /// Latest publication time of any supplied input contributing to this prefix.
    pub inputs_available_through: DateTime<Utc>,
    pub observed: usize,
    pub prior_close_covered: usize,
    pub advances: usize,
    pub declines: usize,
    pub unchanged: usize,
    pub net_advances: i64,
    pub advance_decline_line: i64,
    pub advance_decline_history_complete: bool,
    pub recent_extrema_covered: usize,
    pub new_highs: usize,
    pub new_lows: usize,
    pub net_new_highs: i64,
    pub moving_average_covered: usize,
    pub above_moving_average: usize,
    pub above_moving_average_ratio: Option<DecimalText>,
    pub volume_covered: usize,
    pub advancing_volume_covered: usize,
    pub declining_volume_covered: usize,
    pub trin: Option<DecimalText>,
}

#[derive(Debug, Serialize, ToSchema)]
pub struct BreadthResult {
    pub universe: Token,
    pub roster_available_at: DateTime<Utc>,
    pub volume_unit: Token,
    pub high_low_period: usize,
    pub moving_average_period: usize,
    pub members: Vec<SeriesIdentity>,
    pub frames: Vec<BreadthFrame>,
}

#[derive(Default)]
struct Totals {
    available_through: Option<DateTime<Utc>>,
    observed: usize,
    advance: usize,
    decline: usize,
    unchanged: usize,
    high_low_covered: usize,
    new_high: usize,
    new_low: usize,
    above_average: usize,
    average_covered: usize,
    with_volume: usize,
    advance_with_volume: usize,
    decline_with_volume: usize,
    advancing_volume: BigInt,
    declining_volume: BigInt,
}

impl Totals {
    fn direction(&mut self, bar: &BreadthBar, previous: Decimal) {
        let direction = bar.close.value().cmp(&previous);
        match direction {
            std::cmp::Ordering::Greater => self.advance += 1,
            std::cmp::Ordering::Less => self.decline += 1,
            std::cmp::Ordering::Equal => self.unchanged += 1,
        }
        let Some(volume) = &bar.volume else { return };
        self.with_volume += 1;
        match direction {
            std::cmp::Ordering::Greater => {
                self.advance_with_volume += 1;
                self.advancing_volume += coefficient(volume);
            }
            std::cmp::Ordering::Less => {
                self.decline_with_volume += 1;
                self.declining_volume += coefficient(volume);
            }
            std::cmp::Ordering::Equal => {}
        }
    }

    fn frame(
        self,
        session: DateTime<Utc>,
        line: &mut i64,
        available_through: &mut DateTime<Utc>,
        complete: &mut bool,
        member_count: usize,
        first: bool,
    ) -> Result<BreadthFrame, MetricError> {
        *available_through = (*available_through)
            .max(session)
            .max(self.available_through.unwrap_or(session));
        let prior_close_covered = self.advance + self.decline + self.unchanged;
        let net_advances = self.advance as i64 - self.decline as i64;
        *line += net_advances;
        *complete &= first || prior_close_covered == member_count;
        let above_moving_average_ratio = (self.average_covered > 0)
            .then(|| {
                ratio(
                    &BigInt::from(self.above_average),
                    &BigInt::from(self.average_covered),
                )
            })
            .transpose()?;
        let trin = (!self.advancing_volume.is_zero() && !self.declining_volume.is_zero())
            .then(|| {
                ratio(
                    &(self.declining_volume * self.advance_with_volume),
                    &(self.advancing_volume * self.decline_with_volume),
                )
            })
            .transpose()?;
        Ok(BreadthFrame {
            session,
            inputs_available_through: *available_through,
            observed: self.observed,
            prior_close_covered,
            advances: self.advance,
            declines: self.decline,
            unchanged: self.unchanged,
            net_advances,
            advance_decline_line: *line,
            advance_decline_history_complete: *complete,
            recent_extrema_covered: self.high_low_covered,
            new_highs: self.new_high,
            new_lows: self.new_low,
            net_new_highs: self.new_high as i64 - self.new_low as i64,
            moving_average_covered: self.average_covered,
            above_moving_average: self.above_average,
            above_moving_average_ratio,
            volume_covered: self.with_volume,
            advancing_volume_covered: self.advance_with_volume,
            declining_volume_covered: self.decline_with_volume,
            trin,
        })
    }
}

#[derive(Default)]
struct Window {
    previous: Option<(usize, Decimal)>,
    consecutive: usize,
    highs: VecDeque<(usize, Decimal)>,
    lows: VecDeque<(usize, Decimal)>,
    closes: VecDeque<BigInt>,
    close_sum: BigInt,
}

impl Window {
    fn add(
        &mut self,
        bar: &BreadthBar,
        index: usize,
        high_low_period: usize,
        moving_average_period: usize,
        totals: &mut Totals,
    ) {
        totals.observed += 1;
        let publication = bar.time.first_available_ts;
        totals.available_through = Some(
            totals
                .available_through
                .unwrap_or(publication)
                .max(publication),
        );
        if let Some((prior_index, close)) = self.previous {
            if prior_index + 1 == index {
                totals.direction(bar, close);
            } else {
                *self = Self::default();
            }
        }

        let earliest = index.saturating_sub(high_low_period);
        while self.highs.front().is_some_and(|(i, _)| *i < earliest) {
            self.highs.pop_front();
        }
        while self.lows.front().is_some_and(|(i, _)| *i < earliest) {
            self.lows.pop_front();
        }
        let high = bar.high.value();
        let low = bar.low.value();
        if self.consecutive >= high_low_period
            && let (Some((_, prior_high)), Some((_, prior_low))) =
                (self.highs.front(), self.lows.front())
        {
            totals.high_low_covered += 1;
            totals.new_high += usize::from(high > *prior_high);
            totals.new_low += usize::from(low < *prior_low);
        }
        while self.highs.back().is_some_and(|(_, value)| *value <= high) {
            self.highs.pop_back();
        }
        while self.lows.back().is_some_and(|(_, value)| *value >= low) {
            self.lows.pop_back();
        }
        self.highs.push_back((index, high));
        self.lows.push_back((index, low));

        let close = coefficient(&bar.close);
        self.close_sum += &close;
        let scaled_close = &close * moving_average_period;
        self.closes.push_back(close);
        if self.closes.len() > moving_average_period
            && let Some(old) = self.closes.pop_front()
        {
            self.close_sum -= old;
        }
        if self.closes.len() == moving_average_period {
            totals.average_covered += 1;
            totals.above_average += usize::from(scaled_close > self.close_sum);
        }
        self.previous = Some((index, bar.close.value()));
        self.consecutive += 1;
    }
}

pub(super) fn calculate(
    input: BreadthInput,
    as_of: DateTime<Utc>,
) -> Result<BreadthResult, MetricError> {
    require(
        (1..=MAX_OBSERVATIONS).contains(&input.sessions.len())
            && (1..MAX_OBSERVATIONS).contains(&input.high_low_period)
            && (1..MAX_OBSERVATIONS).contains(&input.moving_average_period)
            && input.sessions.windows(2).all(|pair| pair[0] < pair[1])
            && input.sessions[0] >= input.roster_available_at
            && input.sessions[input.sessions.len() - 1] <= as_of,
        "breadth requires visible increasing session clocks and a roster known by the first session",
    )?;
    require(
        (1..=MAX_MEMBERS).contains(&input.members.len())
            && input
                .members
                .iter()
                .map(|member| member.bars.len())
                .sum::<usize>()
                <= MAX_MEMBER_BARS,
        "breadth allows up to 1000 members and 32000 member bars",
    )?;
    let volume_unit = input.members[0].volume_unit.clone();
    let anchor = input.members[0].series.clone();
    let official = anchor.source.as_str() == "databento";
    let summary = anchor.product.as_str() == "equs.summary";
    if official || summary || anchor.product.as_str() == "equs.mini" {
        require(
            official && matches!(anchor.product.as_str(), "equs.summary" | "equs.mini"),
            "equity breadth requires its original Databento product",
        )?;
    }
    let mut members = Vec::with_capacity(input.members.len());
    let mut seen = HashSet::with_capacity(input.members.len());
    let mut totals: Vec<Totals> = input.sessions.iter().map(|_| Totals::default()).collect();
    for member in input.members {
        require(
            seen.insert(member.series.instrument_id.clone())
                && member.volume_unit == volume_unit
                && member.series.source == anchor.source
                && member.series.product == anchor.product
                && member.series.basis == anchor.basis
                && member.series.unit == anchor.unit,
            "breadth members require unique IDs, common source, product, adjustment basis and units",
        )?;
        if !member.bars.is_empty() {
            validate_times(member.bars.iter().map(|bar| bar.time), as_of)?;
        }
        let mut window = Window::default();
        for bar in &member.bars {
            if summary {
                let date = |t| {
                    finance_ib::market::option_market_date(t)
                        .map_err(|_| MetricError::InvalidInput("invalid Eastern session date"))
                };
                require(
                    date(bar.time.first_available_ts)? > date(bar.time.observed_at)?,
                    "SUMMARY breadth requires a T+1 publication clock",
                )?;
            }
            let close = bar.close.value();
            require(
                bar.low.value() <= close
                    && close <= bar.high.value()
                    && bar
                        .volume
                        .as_ref()
                        .is_none_or(|volume| volume.value() >= Decimal::ZERO),
                "breadth bars require low <= close <= high and nonnegative volume",
            )?;
            let index = input
                .sessions
                .binary_search(&bar.time.observed_at)
                .map_err(|_| {
                    MetricError::InvalidInput("breadth bar is outside the supplied session clock")
                })?;
            window.add(
                bar,
                index,
                input.high_low_period,
                input.moving_average_period,
                &mut totals[index],
            );
        }
        members.push(member.series);
    }
    let mut line = 0;
    let mut complete = true;
    let mut available_through = input.roster_available_at;
    let frames = input
        .sessions
        .into_iter()
        .zip(totals)
        .enumerate()
        .map(|(index, (session, values))| {
            values.frame(
                session,
                &mut line,
                &mut available_through,
                &mut complete,
                members.len(),
                index == 0,
            )
        })
        .collect::<Result<_, _>>()?;
    Ok(BreadthResult {
        universe: input.universe,
        roster_available_at: input.roster_available_at,
        volume_unit,
        high_low_period: input.high_low_period,
        moving_average_period: input.moving_average_period,
        members,
        frames,
    })
}
