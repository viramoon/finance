//! Day-local discovery. A complete, current ranking is the only source of
//! active hits. Historical membership is only used for the review universe.
use super::{config::Scanner, model::*, session::Clock, store::Journal};
use chrono::NaiveDate;
use finance_collector::radar::{
    pool::{Candidate, ScannerPhase},
    underlying, valid_root,
};
use finance_ib::market::{ScannerCode, ScannerListing};
use rust_decimal::{Decimal, RoundingStrategy};
use serde::{Deserialize, Serialize};
use std::collections::{HashMap, HashSet};

pub(super) const TTL_MS: u32 = 180_000;

#[derive(Serialize, Deserialize)]
struct Best {
    rank: u16,
    at: u32,
    code: ScannerCode,
    id: i32,
}
struct Board {
    code: ScannerCode,
    state: BoardState,
    at: Option<u32>,
    rows: HashMap<String, (i32, RadarHit)>,
}
impl Board {
    fn reset(&mut self, state: BoardState) {
        self.state = state;
        self.rows.clear();
    }
    fn state_at(&self, now: Clock, ib: FeedState) -> BoardState {
        if !now.regular() {
            BoardState::Paused
        } else if ib != FeedState::Connected {
            match ib {
                FeedState::Refused => BoardState::Refused,
                FeedState::Offline => BoardState::Offline,
                _ => BoardState::Connecting,
            }
        } else if self.state == BoardState::Paused {
            BoardState::Connecting
        } else if self.state == BoardState::Active && !self.fresh(now.ms) {
            BoardState::Stale
        } else {
            self.state
        }
    }
    fn fresh(&self, ms: u32) -> bool {
        self.state == BoardState::Active
            && self
                .at
                .and_then(|at| ms.checked_sub(at))
                .is_some_and(|age| age < TTL_MS)
    }
}

#[derive(Default)]
pub(super) struct Book {
    boards: Vec<Board>,
    limit: u16,
    active: HashMap<String, Vec<RadarHit>>,
    confirmed: HashMap<String, i32>,
    seen: HashMap<String, Best>,
    changed: bool,
    first_batch_ms: Option<u32>,
}
impl Book {
    pub fn load(
        cfg: Option<&Scanner>,
        day: NaiveDate,
        journal: &Journal,
        universe: &mut HashMap<String, Candidate>,
    ) -> anyhow::Result<Self> {
        let seen = journal.entries(day, "scanner_best")?;
        for name in seen.keys() {
            universe.entry(name.clone()).or_default();
        }
        Ok(Self {
            limit: cfg.map_or(0, |c| c.rows),
            boards: cfg
                .into_iter()
                .flat_map(|c| &c.codes)
                .map(|&code| Board {
                    code,
                    state: BoardState::Paused,
                    at: None,
                    rows: HashMap::new(),
                })
                .collect(),
            active: HashMap::new(),
            seen,
            changed: false,
            first_batch_ms: None,
            confirmed: HashMap::new(),
        })
    }
    pub fn phase(&self, now: Clock) -> ScannerPhase {
        if now.monitor() && now.after() {
            return ScannerPhase::Closing;
        }
        if self
            .first_batch_ms
            .is_some_and(|start| now.ms.saturating_sub(start) < 30_000)
        {
            return ScannerPhase::Settling;
        }
        ScannerPhase::Normal
    }
    pub fn status(&mut self, code: ScannerCode, state: BoardState) {
        if let Some(b) = self.boards.iter_mut().find(|b| b.code == code) {
            b.reset(state);
            self.changed = true;
        }
    }
    pub fn confirmed(&mut self, s: String, id: i32) {
        if !self.boards.is_empty()
            && self.confirmed.insert(s.clone(), id) != Some(id)
            && self.active.contains_key(&s)
        {
            self.changed = true;
        }
    }
    pub fn replace(&mut self, now: Clock, code: ScannerCode, ms: u32, batch: Vec<ScannerListing>) {
        let Some(b) = self.boards.iter_mut().find(|b| b.code == code) else {
            return;
        };
        if !now.regular()
            || ms < 570 * 60_000
            || !now.ms.checked_sub(ms).is_some_and(|age| age < TTL_MS)
            || b.at.is_some_and(|t| t >= ms)
        {
            return;
        }
        let mut next = HashMap::<String, (i32, RadarHit)>::new();
        let mut ranks = HashSet::new();
        self.changed = true;
        for ScannerListing {
            symbol,
            con_id,
            rank,
        } in batch
        {
            if !(1..=self.limit).contains(&rank) || !ranks.insert(rank) {
                b.reset(BoardState::Offline);
                return;
            }
            if !valid_root(&symbol) || con_id <= 0 || underlying(&symbol) != symbol {
                continue;
            }
            if let Some((id, hit)) = next.get(&symbol) {
                if *id != con_id {
                    b.reset(BoardState::Offline);
                    return;
                }
                if hit.rank <= rank {
                    continue;
                }
            }
            let prev = b
                .rows
                .get(&symbol)
                .filter(|(id, _)| *id == con_id && b.fresh(ms))
                .map(|(_, hit)| hit);
            next.insert(
                symbol,
                (
                    con_id,
                    RadarHit {
                        code,
                        rank,
                        previous_rank: prev.map(|v| v.rank),
                        streak: prev.map_or(1, |v| v.streak.saturating_add(1)),
                    },
                ),
            );
        }
        self.first_batch_ms.get_or_insert(ms);
        b.rows = next;
        b.at = Some(ms);
        b.state = BoardState::Active;
    }
    pub fn refresh(
        &mut self,
        now: Clock,
        ib: FeedState,
        universe: &mut HashMap<String, Candidate>,
        journal: &Journal,
    ) -> anyhow::Result<bool> {
        if !now.regular() || ib != FeedState::Connected {
            self.first_batch_ms = None;
        }
        for b in &mut self.boards {
            let state = b.state_at(now, ib);
            if state != b.state {
                b.reset(state);
                self.changed = true;
            }
        }
        if !std::mem::take(&mut self.changed) {
            return Ok(false);
        }
        for (s, _) in self.active.drain() {
            if let Some(c) = universe.get_mut(&s) {
                c.scanner = 0;
            }
        }
        let mut names = HashMap::new();
        let mut ids = HashMap::new();
        let mut conflicts = HashSet::new();
        for b in &self.boards {
            for (s, (id, _)) in &b.rows {
                if names.insert(s, *id).is_some_and(|v| v != *id)
                    || self.confirmed.get(s).is_some_and(|v| *v != *id)
                {
                    conflicts.insert(s);
                }
                if let Some(other) = ids.insert(*id, s)
                    && other != s
                {
                    conflicts.extend([other, s]);
                }
            }
        }
        let mut dirty = HashSet::new();
        for b in &self.boards {
            for (s, (id, h)) in &b.rows {
                if conflicts.contains(s) {
                    continue;
                }
                self.active.entry(s.clone()).or_default().push(h.clone());
                if self
                    .seen
                    .get(s)
                    .is_none_or(|old| old.id != *id || h.rank < old.rank)
                {
                    self.seen.insert(
                        s.clone(),
                        Best {
                            rank: h.rank,
                            at: b.at.unwrap(),
                            code: h.code,
                            id: *id,
                        },
                    );
                    dirty.insert(s);
                }
            }
        }
        for (name, hits) in &mut self.active {
            hits.sort_unstable_by_key(|h| (h.rank, h.code));
            universe.entry(name.clone()).or_default().scanner = score(hits);
        }
        if !dirty.is_empty() {
            journal.write_entries(
                now.day,
                "scanner_best",
                dirty.into_iter().map(|s| (s, &self.seen[s])),
            )?;
        }
        Ok(true)
    }
    pub fn hits(&self, name: &str) -> &[RadarHit] {
        self.active.get(name).map_or(&[], Vec::as_slice)
    }
    pub fn identity(&self, s: &str) -> Option<i32> {
        self.seen.get(s).map(|v| v.id)
    }
    pub fn backfill_order(&self) -> Vec<String> {
        let mut ranked = self.seen.iter().collect::<Vec<_>>();
        ranked.sort_unstable_by_key(|(s, best)| (best.rank, best.at, *s));
        ranked.into_iter().map(|(s, _)| s.clone()).collect()
    }
    // Between ticks a read can only hide expired hits. It must never resurrect
    // a conflicting symbol or change the plan because a dashboard is open.
    pub fn current_hits(
        &self,
        now: Clock,
        ib: FeedState,
        name: &str,
    ) -> std::borrow::Cow<'_, [RadarHit]> {
        let hits = self.hits(name);
        let fresh = |h: &RadarHit| {
            self.boards
                .iter()
                .any(|b| b.code == h.code && b.state_at(now, ib) == BoardState::Active)
        };
        if hits.iter().all(fresh) {
            std::borrow::Cow::Borrowed(hits)
        } else {
            std::borrow::Cow::Owned(hits.iter().filter(|h| fresh(h)).cloned().collect())
        }
    }
    pub fn summary(
        &self,
        now: Clock,
        ib: FeedState,
        status: impl Fn(&str) -> (bool, bool),
    ) -> Option<RadarScanner> {
        if self.boards.is_empty() {
            return None;
        }
        let mut out = RadarScanner {
            rows_per_board: self.limit,
            seen: self.seen.len(),
            matched: 0,
            selected: 0,
            live: 0,
            multiple: 0,
            boards: self
                .boards
                .iter()
                .map(|b| RadarBoard {
                    code: b.code,
                    state: b.state_at(now, ib),
                    updated_ms: b.at,
                    matched: 0,
                    selected: 0,
                    live: 0,
                })
                .collect(),
        };
        for s in self.active.keys() {
            let hits = self.current_hits(now, ib, s);
            if hits.is_empty() {
                continue;
            }
            out.matched += 1;
            let (selected, live) = status(s);
            out.multiple += u16::from(hits.len() > 1);
            out.selected += u16::from(selected);
            out.live += u16::from(live);
            for hit in hits.iter() {
                let b = out.boards.iter_mut().find(|b| b.code == hit.code).unwrap();
                b.matched += 1;
                b.selected += u16::from(selected);
                b.live += u16::from(live);
            }
        }
        Some(out)
    }
}

pub(super) fn score(hits: &[RadarHit]) -> u16 {
    let Some(first) = hits.first() else { return 0 };
    let climb = first
        .previous_rank
        .unwrap_or(first.rank)
        .saturating_sub(first.rank);
    51 - first.rank
        + 12 * (hits.len() as u16 - 1).min(2)
        + 3 * first.streak.saturating_sub(1).min(4)
        + climb.min(10)
}

/// A close-to-close move needs four consecutive, settled minute closes.
/// Only a fresh, separately verified live line is eligible for this list.
pub(super) fn move_pct(now: Clock, bars: &Minutes) -> Option<Decimal> {
    let (&end, last) = bars.last_key_value()?;
    if !now.regular()
        || end < 574
        || end > now.settled()
        || now.ms.checked_sub(u32::from(end) * 60_000)? > 90_000
        || !bars.contains_key(&(end - 1))
        || !bars.contains_key(&(end - 2))
    {
        return None;
    }
    let start = bars.get(&(end - 3))?.close;
    let pct = ((last.close - start) * Decimal::ONE_HUNDRED).checked_div(start)?;
    Some(pct.round_dp_with_strategy(6, RoundingStrategy::ToZero))
}
pub(super) fn include(q: &RadarQuery, hits: &[RadarHit], pct: Option<Decimal>) -> bool {
    q.board
        .is_none_or(|code| hits.iter().any(|h| h.code == code))
        && match q.focus {
            None => true,
            Some(RadarFocus::Scanned) => !hits.is_empty(),
            Some(RadarFocus::Multiple) => hits.len() >= 2,
            Some(RadarFocus::RapidUp) => pct.is_some_and(|p| p >= Decimal::ONE),
            Some(RadarFocus::RapidDown) => pct.is_some_and(|p| p <= -Decimal::ONE),
        }
}
