use std::{collections::VecDeque, sync::Arc};

use chrono::{DateTime, NaiveDate, TimeDelta, Utc};
use num_bigint_dig::BigInt;
use num_traits::Zero;
use rust_decimal::Decimal;

use super::{
    super::{
        Bar,
        algorithm::Output,
        math::{Numeric, internal_mantissa, scaled_mantissa},
    },
    estimated_turnover, output, ratio, rounded_quotient,
};

// The bars API's finest supported timeframe is one second. Keep at most one
// day's worth of those slots for an observed session, independently of its feed.
const MAX_SESSION_BARS: usize = 86_400;
const PAGE_CAPACITY: usize = 64;

#[derive(Debug, Clone, Default)]
pub(super) struct SessionRvol {
    current: Option<Session>,
    completed: Arc<VecDeque<Arc<Archive>>>,
    saw_session_transition: bool,
}

impl SessionRvol {
    pub(super) fn update(&mut self, bar: &Bar, period: usize, cumulative: bool) -> Numeric<Output> {
        let slot = Slot::from(bar);
        if self
            .current
            .as_ref()
            .is_none_or(|day| day.date != bar.trading_day)
        {
            if let Some(previous) = self.current.take() {
                // A historical prefix can start mid-session. Earlier bars in the
                // first observed day can still serve as UTC slot-only references.
                if !cumulative || self.saw_session_transition {
                    let completed = Arc::make_mut(&mut self.completed);
                    if completed.len() == period {
                        completed.pop_front();
                    }
                    completed.push_back(Arc::new(previous.archive()));
                }
                self.saw_session_transition = true;
            }
            self.current = Some(Session::new(bar, slot.offset, cumulative));
        }
        let current = self.current.as_mut().expect("session established");
        let sample = current.observe(bar, slot);
        if self.completed.len() < period {
            return Ok(Output::Warmup);
        }
        let Some(numerator) = sample.measure(cumulative) else {
            return Ok(Output::Undefined);
        };
        let mut baseline = BigInt::zero();
        for day in &*self.completed {
            if cumulative && day.start != current.start {
                return Ok(Output::Undefined);
            }
            let candidate = day
                .samples
                .binary_search_by_key(&slot.offset, |sample| sample.slot.offset)
                .ok()
                .and_then(|index| day.samples.get(index))
                .filter(|sample| sample.slot.duration == slot.duration)
                .and_then(|sample| sample.measure(cumulative));
            let Some(value) = candidate else {
                return Ok(Output::Undefined);
            };
            baseline += value;
        }
        ratio(&(numerator * period), &baseline)
    }
}

#[derive(Debug, Clone, Copy)]
struct Slot {
    // Include the UTC date's offset from the exchange label, so an overnight
    // session crossing UTC midnight remains ordered and can be matched.
    offset: TimeDelta,
    duration: TimeDelta,
}

impl From<&Bar> for Slot {
    fn from(bar: &Bar) -> Self {
        let midnight = bar
            .trading_day
            .and_hms_opt(0, 0, 0)
            .expect("valid midnight")
            .and_utc();
        Self {
            offset: bar.open_ts - midnight,
            duration: bar.end_ts - bar.open_ts,
        }
    }
}

#[derive(Debug, Clone)]
struct Sample {
    slot: Slot,
    volume: Decimal,
    cumulative: Option<BigInt>,
}

impl Sample {
    fn measure(&self, cumulative: bool) -> Option<BigInt> {
        if cumulative {
            self.cumulative.clone()
        } else {
            Some(scaled_mantissa(self.volume))
        }
    }
}

#[derive(Debug)]
struct Archive {
    start: TimeDelta,
    samples: Vec<Sample>,
}

#[derive(Debug, Clone)]
struct SamplePage {
    previous: Option<Arc<SamplePage>>,
    slots: Vec<Sample>,
}

#[derive(Debug, Clone)]
struct Session {
    date: NaiveDate,
    start: TimeDelta,
    end: DateTime<Utc>,
    cumulative: Option<BigInt>,
    samples: Option<Arc<SamplePage>>,
    count: usize,
}

impl Session {
    fn new(bar: &Bar, start: TimeDelta, cumulative: bool) -> Self {
        Self {
            date: bar.trading_day,
            start,
            end: bar.open_ts,
            cumulative: cumulative.then(BigInt::zero),
            samples: None,
            count: 0,
        }
    }

    fn observe(&mut self, bar: &Bar, slot: Slot) -> Sample {
        if bar.open_ts != self.end {
            self.cumulative = None;
        }
        self.end = bar.end_ts;
        if let Some(total) = &mut self.cumulative {
            *total += scaled_mantissa(bar.volume);
        }
        let sample = Sample {
            slot,
            volume: bar.volume,
            cumulative: self.cumulative.clone(),
        };
        if self.count < MAX_SESSION_BARS {
            if let Some(page) = &mut self.samples
                && page.slots.len() < PAGE_CAPACITY
            {
                // The engine clones uncommitted state for preview and rollback.
                // A changed page copies at most PAGE_CAPACITY observations.
                Arc::make_mut(page).slots.push(sample.clone());
            } else {
                self.samples = Some(Arc::new(SamplePage {
                    previous: self.samples.take(),
                    slots: vec![sample.clone()],
                }));
            }
            self.count += 1;
        }
        sample
    }

    fn archive(self) -> Archive {
        let mut pages = Vec::new();
        let mut next = self.samples.as_deref();
        while let Some(page) = next {
            pages.push(page);
            next = page.previous.as_deref();
        }
        let mut samples = Vec::with_capacity(self.count);
        for page in pages.into_iter().rev() {
            samples.extend_from_slice(&page.slots);
        }
        Archive {
            start: self.start,
            samples,
        }
    }
}

#[derive(Debug, Clone, Default)]
pub(super) struct DailyAverage {
    current: Option<DailyTotal>,
    completed: Arc<VecDeque<Option<BigInt>>>,
    sum: BigInt,
    incomplete_days: usize,
    saw_session_transition: bool,
}

#[derive(Debug, Clone)]
struct DailyTotal {
    date: NaiveDate,
    end: DateTime<Utc>,
    amount: Option<BigInt>,
}

impl DailyAverage {
    pub(super) fn update(&mut self, bar: &Bar, period: usize, turnover: bool) -> Numeric<Output> {
        if self
            .current
            .as_ref()
            .is_none_or(|day| day.date != bar.trading_day)
        {
            if let Some(previous) = self.current.take() {
                if self.saw_session_transition {
                    let completed = Arc::make_mut(&mut self.completed);
                    if completed.len() == period {
                        match completed.pop_front().expect("completed period") {
                            Some(amount) => self.sum -= amount,
                            None => self.incomplete_days -= 1,
                        }
                    }
                    match &previous.amount {
                        Some(amount) => self.sum += amount,
                        None => self.incomplete_days += 1,
                    }
                    completed.push_back(previous.amount);
                }
                self.saw_session_transition = true;
            }
            self.current = Some(DailyTotal {
                date: bar.trading_day,
                end: bar.open_ts,
                amount: Some(BigInt::zero()),
            });
        }
        let current = self.current.as_mut().expect("session established");
        if bar.open_ts != current.end {
            current.amount = None;
        }
        current.end = bar.end_ts;
        if let Some(total) = &mut current.amount {
            *total += if turnover {
                estimated_turnover(bar)
            } else {
                internal_mantissa(bar.volume)
            };
        }
        if self.completed.len() < period {
            return Ok(Output::Warmup);
        }
        if self.incomplete_days != 0 {
            return Ok(Output::Undefined);
        }
        output(&rounded_quotient(&self.sum, &period.into()))
    }
}
