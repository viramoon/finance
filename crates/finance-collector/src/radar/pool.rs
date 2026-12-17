//! Pure admission policy. Quotas are preferences for filling a single
//! account budget. Slots can be lent; the reserve is never available.
use super::{bars::DailyScreen, flow::Pulse, valid_root};
use anyhow::{Result, ensure};
use serde::{Deserialize, Serialize};
use std::collections::{BTreeMap, BTreeSet, HashMap};
use utoipa::ToSchema;

#[derive(Debug, Clone, Deserialize, Serialize, ToSchema)]
#[serde(default, deny_unknown_fields)]
pub struct RadarBudget {
    pub lines: u16,
    pub reserve: u16,
    pub core: u16,
    pub locked: u16,
    pub premarket: u16,
    pub expiring: u16,
    pub flow: u16,
    #[serde(skip_serializing_if = "Option::is_none")]
    pub scanner: Option<u16>,
    pub hold_minutes: u16,
    pub replacement_margin: u16,
}
impl Default for RadarBudget {
    fn default() -> Self {
        Self {
            lines: 100,
            reserve: 5,
            core: 20,
            locked: 10,
            premarket: 30,
            expiring: 15,
            flow: 20,
            scanner: None,
            hold_minutes: 15,
            replacement_margin: 10,
        }
    }
}
impl RadarBudget {
    pub fn validate(&self) -> Result<()> {
        ensure!(
            self.lines > self.reserve
                && self.lines <= 2000
                && self
                    .scanner
                    .is_none_or(|n| usize::from(n) <= self.available())
                && self.hold_minutes <= 390
                && self.replacement_margin <= 100,
            "invalid radar capacity or hysteresis"
        );
        Ok(())
    }
    pub fn available(&self) -> usize {
        usize::from(self.lines.saturating_sub(self.reserve))
    }
    fn quota(&self, group: RadarGroup) -> usize {
        usize::from(match group {
            RadarGroup::Core => self.core,
            RadarGroup::Locked => self.locked,
            RadarGroup::Premarket => self.premarket,
            RadarGroup::Expiring => self.expiring,
            RadarGroup::Flow => self.flow,
            RadarGroup::Scanner => self.scanner.unwrap_or(0),
        })
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize, ToSchema)]
#[serde(rename_all = "snake_case")]
pub enum RadarGroup {
    Locked,
    Core,
    Flow,
    Scanner,
    Expiring,
    Premarket,
}

#[derive(Default, Clone, Debug)]
pub struct Candidate {
    pub core: bool,
    pub locked: bool,
    pub held: bool,
    pub expiring: bool,
    pub premarket: Option<DailyScreen>,
    pub flow: Pulse,
    pub manual: bool,
    /// Current board score only. A retired board does not extend a hold.
    pub scanner: u16,
}

#[derive(Clone, Copy, Debug)]
pub struct Rank {
    pub group: RadarGroup,
    pub score: u16,
    pub priority: bool,
}
impl Candidate {
    pub fn independent_source(&self) -> bool {
        self.core
            || self.locked
            || self.held
            || self.manual
            || self.expiring
            || self.premarket.is_some()
            || self.flow.trades > 0
    }
    pub fn rank(&self, now_ms: u32) -> Option<Rank> {
        let alpha = self.premarket.as_ref().map_or(0, |d| d.priority);
        let age = self
            .flow
            .catalyst_ms
            .and_then(|last| now_ms.checked_sub(last));
        let strength = match age {
            Some(0..=899_999) => self.flow.strength,
            Some(900_000..=1_799_999) => self.flow.strength / 2,
            _ => 0,
        };
        let activity = if self.expiring {
            30 + self
                .flow
                .eligible_zero_volume
                .checked_ilog2()
                .unwrap_or(0)
                .min(30) as u16
        } else {
            0
        };
        let group = if self.held || self.locked {
            RadarGroup::Locked
        } else if self.core {
            RadarGroup::Core
        } else if strength > 0 {
            RadarGroup::Flow
        } else if self.expiring {
            RadarGroup::Expiring
        } else if self.scanner > 0 {
            RadarGroup::Scanner
        } else if alpha > 0 || self.manual {
            RadarGroup::Premarket
        } else {
            return None;
        };
        let priority = matches!(group, RadarGroup::Locked | RadarGroup::Core);
        let score = alpha
            + activity
            + strength
            + self.scanner.min(100)
            + u16::from(self.manual) * 40
            + u16::from(self.held) * 500
            + u16::from(self.locked) * 300
            + u16::from(self.core) * 200;
        Some(Rank {
            score,
            group,
            priority,
        })
    }
}

#[derive(Debug, Clone, Copy)]
pub struct Admission {
    pub admitted_by: RadarGroup,
    pub since_ms: u32,
    pub group: RadarGroup,
}

#[derive(Clone, Copy, Default, PartialEq, Eq)]
pub enum ScannerPhase {
    #[default]
    Normal,
    Settling,
    Closing,
}

#[derive(Default)]
pub struct Pool {
    pub scanner_phase: ScannerPhase,
    pub slots: BTreeMap<String, Admission>,
    pub blocked_until: HashMap<String, u32>,
}

#[derive(Debug)]
pub struct Decision {
    pub ranked: Vec<(String, Rank)>,
    pub added: Vec<String>,
    pub removed: Vec<String>,
    pub protected_overflow: usize,
}

impl Pool {
    pub fn allocate(
        &mut self,
        universe: &HashMap<String, Candidate>,
        now: u32,
        budget: &RadarBudget,
    ) -> Decision {
        self.blocked_until.retain(|_, until| *until > now);
        let hold_ms = u32::from(budget.hold_minutes) * 60_000;
        let cap = budget.available();
        let holding = |s: &str| {
            self.slots
                .get(s)
                .is_some_and(|a| match (a.group, self.scanner_phase) {
                    (RadarGroup::Scanner, ScannerPhase::Settling) => false,
                    (RadarGroup::Scanner, ScannerPhase::Closing) => true,
                    _ => now.saturating_sub(a.since_ms) < hold_ms,
                })
        };
        let mut ranked: Vec<_> = universe
            .iter()
            .filter_map(|(s, c)| {
                if !valid_root(s) {
                    return None;
                }
                let mut r = c.rank(now).or_else(|| {
                    let old = self.slots.get(s)?;
                    ((old.group != RadarGroup::Scanner
                        || self.scanner_phase == ScannerPhase::Closing)
                        && holding(s))
                    .then_some(Rank {
                        group: old.group,
                        priority: false,
                        score: 0,
                    })
                })?;
                // A secondary daily score must not erase the closing grace
                // period after the first post-close allocation.
                if self.scanner_phase == ScannerPhase::Closing
                    && !r.priority
                    && self
                        .slots
                        .get(s)
                        .is_some_and(|a| a.group == RadarGroup::Scanner)
                {
                    r.group = RadarGroup::Scanner;
                }
                Some((s.clone(), r))
            })
            .collect();
        let boosted = |s: &str, r: Rank| {
            r.score
                + if self.slots.contains_key(s)
                    && !r.priority
                    && !(r.group == RadarGroup::Scanner
                        && self.scanner_phase == ScannerPhase::Settling)
                {
                    budget.replacement_margin
                } else {
                    0
                }
        };
        ranked.sort_unstable_by(|(s, a), (t, b)| {
            (
                universe[t].held,
                universe[t].locked,
                b.priority,
                holding(t) && !b.priority,
                boosted(t, *b),
                self.slots.contains_key(t),
            )
                .cmp(&(
                    universe[s].held,
                    universe[s].locked,
                    a.priority,
                    holding(s) && !a.priority,
                    boosted(s, *a),
                    self.slots.contains_key(s),
                ))
                .then(s.cmp(t))
        });
        // While the scanner has claims, unprotected groups can keep their
        // own held seats first. Borrowed seats compete again after quotas.
        let reclaim = self.scanner_phase != ScannerPhase::Closing
            && budget.scanner.is_some_and(|n| n > 0)
            && ranked.iter().any(|(s, r)| {
                r.group == RadarGroup::Scanner && !self.blocked_until.contains_key(s)
            });
        let mut next = BTreeMap::new();
        let mut counts = BTreeMap::new();
        for pass in 0..3 {
            for (s, r) in &ranked {
                if next.len() >= cap {
                    break;
                }
                if self.blocked_until.contains_key(s) || next.contains_key(s) {
                    continue;
                }
                let count = counts.entry(r.group).or_insert(0usize);
                if (pass == 0
                    && !r.priority
                    && (!holding(s) || (reclaim && *count >= budget.quota(r.group))))
                    || (pass == 1 && *count >= budget.quota(r.group))
                {
                    continue;
                }
                *count += 1;
                next.insert(
                    s.clone(),
                    Admission {
                        since_ms: self.slots.get(s).map_or(now, |a| a.since_ms),
                        admitted_by: self.slots.get(s).map_or(r.group, |a| a.admitted_by),
                        group: r.group,
                    },
                );
            }
        }
        let protected_overflow = ranked
            .iter()
            .filter(|(s, r)| r.priority && !next.contains_key(s))
            .count();
        let before: BTreeSet<_> = self.slots.keys().cloned().collect();
        let after: BTreeSet<_> = next.keys().cloned().collect();
        self.slots = next;
        Decision {
            ranked,
            protected_overflow,
            removed: before.difference(&after).cloned().collect(),
            added: after.difference(&before).cloned().collect(),
        }
    }
}
