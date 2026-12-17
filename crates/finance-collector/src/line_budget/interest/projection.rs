//! A level replaces the previous observation for that contract. Each day starts
//! empty. Only emit buckets with receipts; match identities before differencing.
use std::collections::{BTreeMap, BTreeSet};

use chrono::{DateTime, NaiveDate, Utc};
use finance_market_protocol::DecimalText;
use serde::Serialize;
use utoipa::ToSchema;

use super::{
    Contract, InterestRight, InterestUnderlying, Sample, SchedulerPhase, Series, Snapshot,
};

#[derive(Serialize, ToSchema)]
pub struct InterestWindow {
    pub as_of: DateTime<Utc>,
    pub started_at: DateTime<Utc>,
    pub market_date: NaiveDate,
    pub retained_from: NaiveDate,
    pub bucket_minutes: u16,
    pub phase: SchedulerPhase,
    pub underlyings: Vec<InterestUnderlying>,
    pub underlying_con_id: Option<i32>,
    pub expiry: NaiveDate,
    pub available_expiries: Vec<NaiveDate>,
    /// Eastern receipt dates for this exact underlying and expiry.
    pub available_dates: Vec<NaiveDate>,
    pub current: InterestDay,
    pub previous: Option<InterestDay>,
    /// Difference of each day's last readings on the common contract set.
    pub latest_change: Option<InterestChange>,
    pub contracts: Vec<InterestContract>,
}

#[derive(Serialize, ToSchema)]
pub struct InterestDay {
    pub session_date: NaiveDate,
    /// IBKR ticks do not confirm the OI settlement date.
    pub business_date: Option<NaiveDate>,
    pub candidate_contracts: usize,
    pub discovery_complete: bool,
    pub truncated: bool,
    pub points: Vec<InterestPoint>,
}

impl From<&Snapshot> for InterestDay {
    fn from(snapshot: &Snapshot) -> Self {
        Self {
            session_date: snapshot.date,
            business_date: None,
            candidate_contracts: snapshot.series.len(),
            discovery_complete: snapshot.discovery_complete,
            truncated: snapshot.truncated,
            points: Vec::new(),
        }
    }
}

#[derive(Serialize, ToSchema)]
pub struct InterestPoint {
    /// Start of the bucket in minutes from Eastern midnight.
    pub minute: u16,
    /// Last receipt in this bucket, not an exchange timestamp.
    pub observed_at: DateTime<Utc>,
    pub observed_contracts: usize,
    /// Latest observed level on each side so far today. Missing sides stay null.
    pub calls: Option<String>,
    pub puts: Option<String>,
    /// Present on the later day only when both buckets have receipts and overlap.
    pub change: Option<InterestChange>,
}

#[derive(Serialize, ToSchema)]
pub struct InterestChange {
    pub matched_contracts: usize,
    pub calls: Option<String>,
    pub puts: Option<String>,
}

#[derive(Serialize, ToSchema)]
pub struct InterestContract {
    pub con_id: i32,
    pub strike: DecimalText,
    pub multiplier: DecimalText,
    pub right: InterestRight,
    pub current: Option<InterestMark>,
    pub previous: Option<InterestMark>,
}

#[derive(Serialize, ToSchema)]
pub struct InterestMark {
    pub observed_at: DateTime<Utc>,
    pub value: String,
}

impl Contract {
    fn matches(&self, other: &Self) -> bool {
        self.strike.value() == other.strike.value()
            && self.right == other.right
            && self.multiplier.value() == other.multiplier.value()
    }

    fn latest(&self) -> Option<InterestMark> {
        self.samples.last().map(|sample| InterestMark {
            observed_at: sample.at,
            value: sample.value.to_string(),
        })
    }
}

#[derive(Default)]
struct Bucket {
    current: Vec<(i32, Sample)>,
    previous: Vec<(i32, Sample)>,
}

// Decimal has a 96-bit mantissa. Even the full 2048-contract cap and
// subtraction of two sides fit comfortably in a signed 128-bit integer.
#[derive(Default)]
struct Levels {
    values: BTreeMap<i32, u128>,
    calls: Option<u128>,
    puts: Option<u128>,
}

impl Levels {
    fn apply(
        &mut self,
        series: &Series,
        bucket: u16,
        updates: &[(i32, Sample)],
    ) -> Option<InterestPoint> {
        let observed_at = updates.iter().map(|(_, sample)| sample.at).max()?;
        for &(id, sample) in updates {
            let sum = match series[&id].right {
                InterestRight::Call => &mut self.calls,
                InterestRight::Put => &mut self.puts,
            };
            let old = self.values.insert(id, sample.value).unwrap_or(0);
            let level = sum.get_or_insert(0);
            *level = *level - old + sample.value;
        }
        Some(InterestPoint {
            minute: bucket * super::BUCKET_MINUTES,
            observed_at,
            observed_contracts: self.values.len(),
            calls: self.calls.map(|sum| sum.to_string()),
            puts: self.puts.map(|sum| sum.to_string()),
            change: None,
        })
    }

    fn change(&self, previous: &Self, common: &[(i32, InterestRight)]) -> Option<InterestChange> {
        let (mut calls, mut puts) = (None, None);
        let mut matched_contracts = 0;
        for &(id, right) in common {
            if let (Some(&value), Some(&prior)) = (self.values.get(&id), previous.values.get(&id)) {
                let side = match right {
                    InterestRight::Call => &mut calls,
                    InterestRight::Put => &mut puts,
                };
                *side.get_or_insert(0_i128) += value as i128 - prior as i128;
                matched_contracts += 1;
            }
        }
        (matched_contracts > 0).then(|| InterestChange {
            matched_contracts,
            calls: calls.map(|sum| sum.to_string()),
            puts: puts.map(|sum| sum.to_string()),
        })
    }
}

impl InterestWindow {
    pub(super) fn project(&mut self, current: &Series, previous: Option<&Series>) {
        let empty = BTreeMap::new();
        let previous = previous.unwrap_or(&empty);
        let mut buckets: BTreeMap<u16, Bucket> = BTreeMap::new();
        let mut common = Vec::new();
        let ids: BTreeSet<_> = current.keys().chain(previous.keys()).copied().collect();
        for id in ids {
            let now = current.get(&id);
            let prior = previous.get(&id);
            let row = now.or(prior).expect("union of contract ids");
            if let Some(contract) = now {
                for sample in &contract.samples {
                    buckets
                        .entry(sample.bucket)
                        .or_default()
                        .current
                        .push((id, *sample));
                }
                if prior.is_some_and(|old| old.matches(contract)) {
                    common.push((id, row.right));
                }
            }
            if let Some(contract) = prior {
                for sample in &contract.samples {
                    buckets
                        .entry(sample.bucket)
                        .or_default()
                        .previous
                        .push((id, *sample));
                }
            }
            self.contracts.push(InterestContract {
                con_id: id,
                right: row.right,
                strike: row.strike.clone(),
                multiplier: row.multiplier.clone(),
                current: now.and_then(Contract::latest),
                previous: prior
                    .filter(|old| old.matches(row))
                    .and_then(Contract::latest),
            });
        }

        let (mut today, mut earlier) = (Levels::default(), Levels::default());
        for (bucket, updates) in buckets {
            if let Some(point) = earlier.apply(previous, bucket, &updates.previous)
                && let Some(day) = &mut self.previous
            {
                day.points.push(point);
            }
            if let Some(mut point) = today.apply(current, bucket, &updates.current) {
                if !updates.previous.is_empty() {
                    point.change = today.change(&earlier, &common);
                }
                self.current.points.push(point);
            }
        }
        self.latest_change = today.change(&earlier, &common);
    }
}
