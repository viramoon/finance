//! Receipt-time OPRA view. Lives with the line owner across reconnects, never in the WAL.
mod exposure;
mod projection;
#[cfg(test)]
mod tests;

use std::{collections::BTreeMap, sync::Arc};

use chrono::{DateTime, Days, NaiveDate, Timelike, Utc};
use finance_ib::market::{
    ConfirmedContract, ContractKind, OptionRight, option_market_date, option_market_time,
};
use finance_market_protocol::DecimalText;
use serde::Serialize;
use utoipa::ToSchema;

use super::{LineHandle, SchedulerPhase};

pub use projection::{
    InterestChange, InterestContract, InterestDay, InterestMark, InterestPoint, InterestWindow,
};

// Seven Eastern dates cover the usual weekend and a long holiday weekend. Cap both
// sparse chain metadata and actual observations. Never silently rotate a partial series.
const RETENTION_DAYS: u64 = 7;
const MAX_CONTRACTS_PER_DAY: usize = 100_000;
const MAX_CONTRACTS_PER_EXPIRY: usize = 2_048;
const MAX_SAMPLES_PER_DAY: usize = 180_000;
const BUCKET_MINUTES: u16 = 5;

#[derive(Clone, Debug, Default)]
pub struct InterestRequest {
    pub underlying_con_id: Option<i32>,
    pub symbol: Option<String>,
    pub expiry: Option<NaiveDate>,
    pub session_date: Option<NaiveDate>,
    pub compare_date: Option<NaiveDate>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
pub enum InterestError {
    Unavailable,
    InvalidQuery,
    Clock,
}

#[derive(Clone, Serialize, ToSchema)]
pub struct InterestUnderlying {
    pub con_id: i32,
    pub symbol: String,
    pub instrument_id: Option<finance_market_protocol::InstrumentId>,
}

#[derive(Clone, Copy, Debug, Eq, PartialEq, Serialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum InterestRight {
    Call,
    Put,
}

impl From<OptionRight> for InterestRight {
    fn from(right: OptionRight) -> Self {
        match right {
            OptionRight::Call => Self::Call,
            OptionRight::Put => Self::Put,
        }
    }
}

#[derive(Clone, Copy)]
struct Sample {
    bucket: u16,
    at: DateTime<Utc>,
    value: u128,
}

#[derive(Clone)]
struct Contract {
    right: InterestRight,
    strike: DecimalText,
    multiplier: DecimalText,
    samples: Vec<Sample>,
}

impl Contract {
    // DecimalText also preserves the wire spelling. Reconfirmation may change
    // that spelling without changing the economic identity of the contract.
    fn agrees_with(&self, option: &finance_ib::market::OptionContract) -> bool {
        self.right == option.right.into()
            && self.strike.value() == option.strike.value()
            && self.multiplier.value() == option.multiplier.value()
    }
}

type Series = BTreeMap<i32, Contract>;
type Key = (i32, NaiveDate);

#[derive(Default)]
struct Ledger {
    series: BTreeMap<Key, Arc<Series>>,
    contracts: usize,
    samples: usize,
    truncated: bool,
    discovery_complete: bool,
}

#[derive(Default)]
pub(super) struct InterestBook {
    underlyings: BTreeMap<i32, InterestUnderlying>,
    days: BTreeMap<NaiveDate, Ledger>,
}

fn retained_from(today: NaiveDate) -> NaiveDate {
    today
        .checked_sub_days(Days::new(RETENTION_DAYS - 1))
        .unwrap_or(NaiveDate::MIN)
}

impl InterestBook {
    pub(super) fn equity(&mut self, stock: &ConfirmedContract) {
        let instrument_id = stock.primary_exchange.as_deref().and_then(|venue| {
            let venue = if venue == "ISLAND" { "NASDAQ" } else { venue };
            format!("{}.{venue}", stock.symbol).parse().ok()
        });
        self.underlyings.insert(
            stock.con_id,
            InterestUnderlying {
                con_id: stock.con_id,
                symbol: stock.symbol.clone(),
                instrument_id,
            },
        );
    }

    pub(super) fn prune(&mut self, today: NaiveDate) {
        let first = retained_from(today);
        while self
            .days
            .first_key_value()
            .is_some_and(|(day, _)| *day < first)
        {
            self.days.pop_first();
        }
    }

    pub(super) fn discovery(&mut self, day: NaiveDate, complete: bool) {
        self.prune(day);
        self.days.entry(day).or_default().discovery_complete = complete;
    }

    pub(super) fn confirm(&mut self, day: NaiveDate, contract: &ConfirmedContract) {
        let ContractKind::Option(option) = &contract.kind else {
            return;
        };
        if contract.con_id <= 0 || option.underlying_con_id <= 0 || option.expiry < day {
            return;
        }
        let ledger = self.days.entry(day).or_default();
        let key = (option.underlying_con_id, option.expiry);
        if let Some(row) = ledger
            .series
            .get(&key)
            .and_then(|rows| rows.get(&contract.con_id))
        {
            if !row.agrees_with(option) {
                ledger.truncated = true;
            }
            return;
        }
        if ledger.contracts >= MAX_CONTRACTS_PER_DAY {
            ledger.truncated = true;
            return;
        }
        let rows = ledger.series.entry(key).or_default();
        if rows.len() >= MAX_CONTRACTS_PER_EXPIRY {
            ledger.truncated = true;
            return;
        }
        Arc::make_mut(rows).insert(
            contract.con_id,
            Contract {
                right: option.right.into(),
                strike: option.strike.clone(),
                multiplier: option.multiplier.clone(),
                samples: Vec::new(),
            },
        );
        ledger.contracts += 1;
    }

    /// Called only on the live, OI-enabled line. Missing or invalid ticks must
    /// neither erase an earlier reading nor satisfy the rotation's sample gate.
    /// A valid receipt still counts for rotation when history is at capacity.
    pub(super) fn record(
        &mut self,
        contract: &ConfirmedContract,
        right: OptionRight,
        value: &DecimalText,
        at: DateTime<Utc>,
        now: DateTime<Utc>,
    ) -> bool {
        let ContractKind::Option(option) = &contract.kind else {
            return false;
        };
        let value = value.value().normalize();
        if option.right != right
            || contract.con_id <= 0
            || option.underlying_con_id <= 0
            || value.is_sign_negative()
            || value.scale() != 0
            || at - now > chrono::TimeDelta::seconds(1)
        {
            return false;
        }
        // IB timestamps callbacks with the host clock, while the scheduler
        // advances a monotonic clock. Bound small drift by the snapshot clock.
        let at = at.min(now);
        let Ok(local) = option_market_time(at) else {
            return false;
        };
        let day = local.date();
        if day > option.expiry || option_market_date(now) != Ok(day) {
            return false;
        }
        let key = (option.underlying_con_id, option.expiry);
        self.prune(day);
        self.confirm(day, contract);
        let Some(ledger) = self.days.get_mut(&day) else {
            return false;
        };
        let Some(rows) = ledger.series.get_mut(&key) else {
            return ledger.truncated;
        };
        let Some(row) = Arc::make_mut(rows).get_mut(&contract.con_id) else {
            return ledger.truncated;
        };
        if !row.agrees_with(option) {
            return false;
        }
        let sample = Sample {
            bucket: (local.hour() * 60 + local.minute()) as u16 / BUCKET_MINUTES,
            at,
            value: value.mantissa().unsigned_abs(),
        };
        if let Some(last) = row.samples.last_mut() {
            if at < last.at || sample.bucket < last.bucket {
                return false;
            }
            if last.bucket == sample.bucket {
                *last = sample;
                return true;
            }
        }
        if ledger.samples >= MAX_SAMPLES_PER_DAY {
            ledger.truncated = true;
            return true;
        }
        row.samples.push(sample);
        ledger.samples += 1;
        true
    }
}

struct Snapshot {
    date: NaiveDate,
    series: Arc<Series>,
    discovery_complete: bool,
    truncated: bool,
}

impl InterestBook {
    fn snapshot(&self, key: Option<Key>, date: NaiveDate, first: NaiveDate) -> Snapshot {
        let ledger = self.days.get(&date).filter(|_| date >= first);
        Snapshot {
            date,
            series: ledger
                .and_then(|day| day.series.get(&key?))
                .cloned()
                .unwrap_or_default(),
            discovery_complete: ledger.is_some_and(|day| day.discovery_complete),
            truncated: ledger.is_some_and(|day| day.truncated),
        }
    }
}

impl LineHandle {
    /// Copy two immutable series references under the scheduler lock. All
    /// per-contract and cross-day calculations happen after releasing it.
    pub fn option_interest(
        &self,
        request: &InterestRequest,
    ) -> Result<InterestWindow, InterestError> {
        let state = self.0.state.lock().expect("line state");
        let as_of = self.0.now();
        let today = option_market_date(as_of).map_err(|_| InterestError::Clock)?;
        let first = retained_from(today);
        let date = request
            .session_date
            .unwrap_or_else(|| request.expiry.unwrap_or(today).min(today));
        let expiry = request.expiry.unwrap_or(date);
        if request.underlying_con_id.is_some_and(|id| id <= 0)
            || (request.symbol.is_some() && request.underlying_con_id.is_some())
            || request.symbol.as_ref().is_some_and(|symbol| {
                symbol.is_empty()
                    || symbol.len() > 32
                    || !symbol
                        .bytes()
                        .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, b'.' | b'-'))
            })
            || date > today
            || expiry < date
            || request.compare_date.is_some_and(|other| other >= date)
        {
            return Err(InterestError::InvalidQuery);
        }
        let book = &state.interest;
        let mut underlyings: Vec<_> = book.underlyings.values().cloned().collect();
        underlyings.sort_by(|a, b| a.symbol.cmp(&b.symbol));
        let underlying_con_id = request.underlying_con_id.or_else(|| {
            let preferred = request.symbol.as_deref().unwrap_or("SPY");
            underlyings
                .iter()
                .find(|item| item.symbol.eq_ignore_ascii_case(preferred))
                .or_else(|| underlyings.first().filter(|_| request.symbol.is_none()))
                .map(|item| item.con_id)
        });
        let key = underlying_con_id.map(|id| (id, expiry));
        let mut available_expiries = std::collections::BTreeSet::new();
        let mut available_dates = Vec::new();
        for (&day, ledger) in book.days.range(first..=today) {
            if let Some(id) = underlying_con_id {
                available_expiries.extend(
                    ledger
                        .series
                        .range((id, NaiveDate::MIN)..=(id, NaiveDate::MAX))
                        .map(|((_, expiry), _)| *expiry),
                );
                if ledger
                    .series
                    .get(&(id, expiry))
                    .is_some_and(|rows| rows.values().any(|row| !row.samples.is_empty()))
                {
                    available_dates.push(day);
                }
            }
        }
        let prior = request.compare_date.or_else(|| {
            available_dates
                .iter()
                .rev()
                .copied()
                .find(|day| *day < date)
        });
        let mut current = book.snapshot(key, date, first);
        if date == today {
            current.discovery_complete &= state.discovery_complete;
        }
        let previous = prior.map(|day| book.snapshot(key, day, first));
        let phase = state.phase;
        drop(state);

        let mut window = InterestWindow {
            as_of,
            started_at: self.0.start,
            market_date: today,
            retained_from: first,
            bucket_minutes: BUCKET_MINUTES,
            phase,
            underlyings,
            underlying_con_id,
            expiry,
            available_expiries: available_expiries.into_iter().collect(),
            available_dates,
            current: InterestDay::from(&current),
            previous: previous.as_ref().map(InterestDay::from),
            latest_change: None,
            contracts: Vec::new(),
        };
        window.project(
            &current.series,
            previous.as_ref().map(|day| day.series.as_ref()),
        );
        Ok(window)
    }
}
