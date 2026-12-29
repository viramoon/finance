//! Daily, symbol-free evidence for a multi-week paper trial.
//! Ticks sample availability. Rule/alert counts come from the actual event paths.
use super::*;
use crate::radar::session::{self, Clock};
use anyhow::ensure;
use chrono::{Datelike, Days, Utc};
use finance_collector::radar::{bars::Signal, flow::PrintKind};
use finance_ib::market::ScannerCode;
use serde::{Deserialize, Serialize};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{collections::BTreeMap, path::Path};

#[derive(Default, Serialize, Deserialize)]
struct Rule {
    live_checks: usize,
    emitted: usize,
    replay_checks: usize,
    detected: usize,
    captured: usize,
}

#[derive(Default, Serialize, Deserialize)]
struct Board {
    active: u16,
    nonempty: u16,
    live: u16,
}

#[derive(Default, Serialize, Deserialize)]
struct Sample {
    observed: u16,
    last: Option<u16>,
    largest_gap: u16,
    ib: u16,
    live: u16,
    ready: u16,
    selected_slots: usize,
    live_slots: usize,
    ready_slots: usize,
    core_slots: usize,
    live_core_slots: usize,
    blocked: u16,
    overflow: u16,
    boards: BTreeMap<ScannerCode, Board>,
    motion: RadarMotion,
    theta: u16,
    flow_fresh: u16,
    expiring: u16,
    directory: u16,
    history: u16,
    daily_ready: u16,
    #[serde(default)]
    universe_slots: usize,
    #[serde(default)]
    daily_ready_slots: usize,
    positions: u16,
}

#[derive(Default, Serialize, Deserialize)]
struct Totals {
    universe: usize,
    complete: usize,
    partial: usize,
    unknown: usize,
    via_scanner: usize,
    via_flow: usize,
    via_premarket: usize,
}

#[derive(Default, Serialize, Deserialize)]
struct Evidence {
    minutes: Sample,
    rules: BTreeMap<Signal, Rule>,
    observed_universe: usize,
    review: Option<Totals>,
    trades: u64,
    eligible_trades: u64,
    fresh_books: u64,
    signed_trades: u64,
    zero_volume: u64,
    coverage: RadarFlowCoverage,
    invalid: u64,
    corrections: u64,
    backfilled: usize,
    backfill_errors: usize,
}

#[derive(Serialize, Deserialize)]
pub(super) struct Record {
    config: [u8; 32],
    changed: bool,
    // The runtime mode is deliberately absent from the private profile fingerprint.
    #[serde(default)]
    references_only: Option<bool>,
    data: Evidence,
    #[serde(skip)]
    pub(super) dirty: bool,
}

fn fingerprint(cfg: &Config) -> Result<[u8; 32]> {
    Ok(Sha256::digest(serde_json::to_vec(cfg)?).into())
}

impl Record {
    pub(super) fn load(journal: &Journal, day: NaiveDate, cfg: &Config) -> Result<Self> {
        let config = fingerprint(cfg)?;
        let mut saved = journal
            .recent::<Option<Self>>(day, "trial")?
            .unwrap_or(Self {
                config,
                changed: false,
                references_only: Some(cfg.references_only),
                data: Evidence::default(),
                dirty: false,
            });
        // Do not combine an old denominator with a new one on a same-day restart.
        saved.changed |= saved.config != config
            || saved
                .references_only
                .is_some_and(|mode| mode != cfg.references_only)
            || (saved.references_only.is_none()
                && cfg.references_only
                && saved.data.minutes.observed != 0);
        saved.dirty = saved.changed;
        Ok(saved)
    }
    pub(super) fn evaluated(&mut self, signal: Signal) {
        self.data.rules.entry(signal).or_default().live_checks += 1;
        self.dirty = true;
    }
    pub(super) fn emitted(&mut self, signal: Signal) {
        self.data.rules.entry(signal).or_default().emitted += 1;
        self.dirty = true;
    }
    pub(super) fn review(
        &mut self,
        r: &RadarReview,
        scans: &HashMap<String, Scan>,
        ledger: &Ledger,
    ) {
        // Rebuild after a late correction. Never sum snapshots or the paged UI.
        let mut rules = BTreeMap::<Signal, Rule>::new();
        for (&signal, counts) in &self.data.rules {
            rules.entry(signal).or_default().live_checks = counts.live_checks;
        }
        for (_, _, signal) in ledger.keys() {
            rules.entry(*signal).or_default().emitted += 1;
        }
        for (symbol, scan) in scans {
            for (&signal, &n) in &scan.evaluated {
                rules.entry(signal).or_default().replay_checks += usize::from(n);
            }
            for &(minute, signal) in &scan.signals {
                let rule = rules.entry(signal).or_default();
                rule.detected += 1;
                rule.captured +=
                    usize::from(ledger.contains_key(&(symbol.clone(), minute, signal)));
            }
        }
        self.data.rules = rules;
        // A restarted directory reader may not yet have returned names.
        // Keep the highest observed denominator across snapshots/restarts.
        self.data.observed_universe = self.data.observed_universe.max(r.universe);
        self.data.review = Some(Totals {
            universe: self.data.observed_universe,
            complete: r.complete,
            partial: r.partial,
            unknown: self
                .data
                .observed_universe
                .saturating_sub(r.complete + r.partial),
            via_scanner: r.via_scanner,
            via_flow: r.via_flow,
            via_premarket: r.via_premarket,
        });
        self.dirty = true;
    }
}

impl RadarMotion {
    pub(super) fn record(&mut self, pct: rust_decimal::Decimal) {
        self.measured += 1;
        self.up += usize::from(pct >= rust_decimal::Decimal::ONE);
        self.down += usize::from(pct <= -rust_decimal::Decimal::ONE);
    }
}

impl State {
    pub(super) fn sample_trial(&mut self, now: Clock) -> Result<()> {
        if !now.regular()
            || now.ms % 60_000 < 15_000
            || self
                .trial
                .data
                .minutes
                .last
                .is_some_and(|last| last >= now.minute())
        {
            return Ok(());
        }
        let boards = self.book.summary(now, self.ib, |s| {
            (
                self.pool.slots.contains_key(s),
                self.status(now, s) == LineState::Live,
            )
        });
        let mut live = 0usize;
        let mut ready = 0usize;
        let mut live_core = 0usize;
        let mut motion = RadarMotion::default();
        let eligible = |s: &str| !self.cfg.references_only || self.cfg.live_reference(s, self.day);
        for s in self.pool.slots.keys() {
            if self.ib != FeedState::Connected || self.status(now, s) != LineState::Live {
                continue;
            }
            live += 1;
            live_core += usize::from(self.cfg.core.contains(s) && eligible(s));
            ready += usize::from(
                self.scanned
                    .get(s)
                    .and_then(|scan| scan.latest.as_ref())
                    .is_some_and(|b| {
                        b.rsi_1m.is_some()
                            && now.ms.saturating_sub(u32::from(b.end_minute) * 60_000) <= 90_000
                    }),
            );
            if let Some(pct) = self.minutes.get(s).and_then(|b| scanner::move_pct(now, b)) {
                motion.record(pct);
            }
        }
        let sample = &mut self.trial.data.minutes;
        let next = sample.last.map_or(bars::OPEN, |v| v + 1);
        sample.largest_gap = sample.largest_gap.max(now.minute().saturating_sub(next));
        sample.last = Some(now.minute());
        sample.observed += 1;
        sample.ib += u16::from(self.ib == FeedState::Connected);
        sample.live += u16::from(live > 0);
        sample.ready += u16::from(ready > 0);
        sample.selected_slots += self.pool.slots.len();
        sample.live_slots += live;
        sample.ready_slots += ready;
        sample.core_slots += self.cfg.core.iter().filter(|s| eligible(s)).count();
        sample.live_core_slots += live_core;
        sample.blocked += u16::from(!self.pool.blocked_until.is_empty());
        sample.overflow += u16::from(self.overflow > 0);
        if self.ib == FeedState::Connected {
            sample.motion.measured += motion.measured;
            sample.motion.up += motion.up;
            sample.motion.down += motion.down;
        }
        if let Some(scanner) = boards {
            for b in scanner.boards {
                let board = sample.boards.entry(b.code).or_default();
                if b.state == BoardState::Active {
                    board.active += 1;
                    board.nonempty += u16::from(b.matched > 0);
                    board.live += u16::from(b.live > 0);
                }
            }
        }
        sample.theta += u16::from(self.theta == FeedState::Connected);
        sample.flow_fresh += u16::from(
            self.theta == FeedState::Connected
                && self
                    .coverage
                    .last_ms
                    .is_some_and(|last| now.ms.checked_sub(last).is_some_and(|age| age <= 90_000)),
        );
        sample.expiring += u16::from(!self.series.is_empty());
        sample.directory += u16::from(self.expirations == FeedState::Connected);
        sample.history += u16::from(self.history == FeedState::Connected);
        let daily_ready = self
            .universe
            .values()
            .filter(|c| {
                c.premarket
                    .as_ref()
                    .is_some_and(|screen| screen.rsi.is_some())
            })
            .count();
        sample.daily_ready += u16::from(daily_ready > 0);
        sample.universe_slots += self.universe.len();
        sample.daily_ready_slots += daily_ready;
        sample.positions += u16::from(self.positions == FeedState::Connected);
        self.trial.dirty = true;
        self.save_trial()
    }

    pub(super) fn save_trial(&mut self) -> Result<()> {
        if !self.trial.dirty {
            return Ok(());
        }
        let data = &mut self.trial.data;
        data.observed_universe = data.observed_universe.max(self.universe.len());
        data.trades = 0;
        data.eligible_trades = 0;
        data.fresh_books = 0;
        data.signed_trades = 0;
        data.zero_volume = 0;
        for candidate in self.universe.values() {
            data.trades = data.trades.saturating_add(candidate.flow.trades);
            data.eligible_trades = data
                .eligible_trades
                .saturating_add(candidate.flow.eligible_trades);
            data.fresh_books = data.fresh_books.saturating_add(candidate.flow.fresh_books);
            data.signed_trades = data
                .signed_trades
                .saturating_add(candidate.flow.signed_trades);
            data.zero_volume = data
                .zero_volume
                .saturating_add(candidate.flow.eligible_zero_volume);
        }
        data.coverage = self.coverage.clone();
        data.invalid = self.invalid;
        data.corrections = self.corrections;
        // Count only jobs with a durable reservation. Incomplete or interrupted
        // jobs stay unresolved until repaired, including across a restart.
        data.backfilled = 0;
        data.backfill_errors = 0;
        for (symbol, attempt) in &self.attempts {
            if attempt.count > 0 {
                if self.filled.contains(symbol) {
                    data.backfilled += 1;
                } else {
                    data.backfill_errors += 1;
                }
            }
        }
        self.journal
            .persist(self.day, "trial", "recent", &self.trial)?;
        self.trial.dirty = false;
        Ok(())
    }
}

/// Private, read-only CLI. Includes expected days with no journal activity.
/// Use typed counters only, never return the configuration, names or raw data.
pub fn evidence(cfg: &Config, root: &Path, from: NaiveDate, through: NaiveDate) -> Result<Value> {
    ensure!(
        from <= through
            && (through - from).num_days() < 62
            && from.year() >= 2000
            && through <= Clock::at(Utc::now(), cfg).day,
        "expected one to 62 non-future New York dates"
    );
    cfg.validate()?;
    crate::read_store::private_directory(root, Path::new("market-radar"), false)?;
    let journal = Journal::reader(root, cfg)?;
    let config = fingerprint(cfg)?;
    let tx = journal.0.unchecked_transaction()?;
    let mut sessions = Vec::new();
    let mut modes = std::collections::BTreeSet::new();
    for i in 0..=(through - from).num_days() {
        let day = from + Days::new(i as u64);
        let close = session::close(day, cfg);
        if close == 0 {
            continue;
        }
        let saved = journal.recent::<Option<Record>>(day, "trial")?;
        let matched = saved
            .as_ref()
            .is_some_and(|s| s.config == config && !s.changed);
        let references_only = saved.as_ref().and_then(|s| s.references_only);
        if matched {
            modes.insert(references_only);
        }
        let prints: BTreeMap<PrintKind, u64> = journal.recent(day, "trial_prints")?;
        sessions.push(
            json!({"day": day, "close_minute": close, "same_config": matched,
            "references_only":references_only,
            "evidence": saved.map(|s| s.data), "prints": prints}),
        );
    }
    tx.commit()?;
    // An archived legacy report keeps its original profile and counters.
    // A missing day has no evidence from which to infer a historical mode.
    let mut effective = cfg.clone().for_owner();
    if let Some(mode) = modes.first().filter(|_| modes.len() == 1) {
        effective.references_only = mode.unwrap_or(false);
    }
    let cfg = &effective;
    Ok(json!({
        "references_only":cfg.references_only, "mixed_modes":modes.len()>1,
        "version": 1, "from": from, "through": through, "ib": cfg.ib.is_some(),
        "history":cfg.local_history_enabled(), "positions":cfg.positions_enabled(),
        "theta": cfg.theta_stream().is_some(), "boards": cfg.scanner().map(|s| &s.codes).cloned().unwrap_or_default(),
        "sessions": sessions,
    }))
}
