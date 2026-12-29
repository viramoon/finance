pub(super) mod trial;
use super::{
    Config,
    alerts::RadarFlowCoverage,
    model::*,
    review::{Ledger, Review},
    scanner::{self, Book},
    session::{Clock, prior},
    store::{Archive, Journal},
};
use anyhow::{Context, Result};
use chrono::NaiveDate;
use finance_collector::radar::{
    bars::{self, Scan},
    exact,
    flow::{Batch, RadarAlert},
    pool::{Admission, Candidate, Pool, RadarGroup, Rank},
    underlying, valid_root,
};
use finance_ib::market::{QuoteField, breadth_components};
use finance_market_protocol::DecimalText;
use std::{
    collections::{BTreeSet, HashMap, HashSet, VecDeque},
    sync::Arc,
};
use tokio::sync::watch;

#[derive(Default)]
struct Line {
    open_ms: u32,
    last: Option<(u32, String)>,
    delayed: bool,
    l1: Option<RadarL1>,
    volume_baseline: Option<(NaiveDate, rust_decimal::Decimal)>,
}
impl Line {
    fn fresh(&self, now: Clock) -> bool {
        !self.delayed
            && self.l1.as_ref().is_some_and(|l1| {
                now.ms
                    .checked_sub(l1.updated_ms)
                    .is_some_and(|age| age <= 90_000)
            })
    }

    fn last_fresh(&self, now: Clock) -> bool {
        !self.delayed
            && self
                .last
                .as_ref()
                .is_some_and(|(at, _)| now.ms.checked_sub(*at).is_some_and(|age| age <= 90_000))
    }

    fn quote(
        &mut self,
        s: &str,
        day: NaiveDate,
        ms: u32,
        field: QuoteField,
        value: Option<DecimalText>,
    ) {
        use QuoteField::*;
        if self.l1.is_none() && value.is_none() {
            return;
        }
        let l1 = self.l1.get_or_insert_default();
        if value.is_some() {
            if self.delayed {
                self.open_ms = ms;
            }
            self.delayed = false;
            l1.updated_ms = ms;
        }
        let text = value.as_ref().map(|v| v.as_str().to_owned());
        match field {
            BidPrice if breadth_components(s) => l1.advancing = text,
            AskPrice if breadth_components(s) => l1.declining = text,
            BidSize if breadth_components(s) => l1.unchanged = text,
            BidPrice => l1.bid = text,
            AskPrice => l1.ask = text,
            BidSize => l1.bid_size = text,
            AskSize => l1.ask_size = text,
            LastPrice => {
                self.last = text.clone().map(|p| (ms, p));
                l1.last = text;
            }
            LastSize => l1.last_size = text,
            CumulativeVolume => {
                // First observation, decrease (session reset), missing value,
                // delayed feed and reconnect all start a fresh baseline.
                let session =
                    if ms >= 18 * 3_600_000 && finance_ib::market::future_spec(s).is_some() {
                        day.succ_opt().unwrap_or(day)
                    } else {
                        day
                    };
                let next = value.map(|v| (session, v.value()));
                l1.volume_delta = self
                    .volume_baseline
                    .zip(next)
                    .filter(|((previous, _), _)| *previous == session)
                    .and_then(|((_, old), (_, new))| new.checked_sub(old))
                    .filter(|delta| !delta.is_sign_negative())
                    .map(exact);
                self.volume_baseline = next;
                l1.cumulative_volume = text;
            }
        }
    }
}
#[derive(Default, serde::Serialize, serde::Deserialize)]
struct Attempt {
    count: u8,
    last_ms: u32,
    stopped: bool,
}
impl Attempt {
    fn available(&self, now: Clock) -> bool {
        !self.stopped
            && self.count < 3
            && (self.count == 0 || now.ms.saturating_sub(self.last_ms) >= 60_000)
    }
}

pub(super) struct State {
    pub day: NaiveDate,
    pub cfg: Arc<Config>,
    pub journal: Journal,
    paper_lease: Option<std::fs::File>,
    trial: trial::Record,
    universe: HashMap<String, Candidate>,
    pool: Pool,
    book: Book,
    ranked: Vec<(String, Rank)>,
    overflow: usize,
    lines: HashMap<String, Line>,
    minutes: HashMap<String, Minutes>,
    scanned: HashMap<String, Scan>,
    ledger: Ledger,
    review: Review,
    previous: Option<RadarReview>,
    review_started: bool,
    review_dirty: bool,
    alerts: Vec<RadarAlert>,
    series: HashMap<String, Vec<RadarExpiry>>,
    startup_ms: u32,
    plan_refresh: bool,
    backfill_plan: Vec<String>,
    attempts: HashMap<String, Attempt>,
    fetching: HashSet<String>,
    changes: VecDeque<RadarMove>,
    signals: Vec<RadarSignal>,
    ib: FeedState,
    theta: FeedState,
    expirations: FeedState,
    history: FeedState,
    positions: FeedState,
    bars: FeedState,
    coverage: RadarFlowCoverage,
    coverage_dirty: bool,
    invalid: u64,
    corrections: u64,
    filled: HashSet<String>,
    failed: HashSet<String>,
    targets: watch::Sender<Targets>,
    zero: watch::Sender<Arc<Expiring>>,
    dirty: HashSet<String>,

    limit: Option<(usize, u32)>,
}
impl State {
    pub fn new(
        now: Clock,
        cfg: Arc<Config>,
        journal: Journal,
        targets: watch::Sender<Targets>,
        zero: watch::Sender<Arc<Expiring>>,
    ) -> Result<Self> {
        let day = now.day;
        journal.prune(day)?;
        let mut universe = HashMap::<String, Candidate>::new();
        for s in &cfg.core {
            if cfg.references_only && !cfg.live_reference(s, day) {
                continue;
            }
            universe.entry(s.clone()).or_default().core = true;
        }
        for s in &cfg.locked {
            if cfg.references_only && !cfg.live_reference(s, day) {
                continue;
            }
            universe.entry(s.clone()).or_default().locked = true;
        }
        if !cfg.references_only {
            for s in &cfg.watch {
                universe.entry(s.clone()).or_default().manual = true;
            }
        }
        for (s, pulse) in journal.entries(day, "pulse")? {
            universe.entry(s).or_default().flow = pulse;
        }
        if !cfg.references_only {
            for (s, bars) in journal.series(day)? {
                universe.entry(s).or_default().premarket = super::store::screen(bars, day, &cfg);
            }
        }
        let book = if cfg.references_only {
            Book::default()
        } else {
            Book::load(cfg.scanner(), day, &journal, &mut universe)?
        };
        let mut minutes = journal.minutes(now)?;
        if cfg.references_only && cfg.ib.is_some() {
            minutes.retain(|symbol, _| cfg.live_reference(symbol, day));
        }
        let scanned = minutes
            .iter()
            .map(|(s, b)| {
                universe.entry(s.clone()).or_default();
                (s.clone(), bars::scan(b, now.settled()))
            })
            .collect();
        let signals: Vec<RadarSignal> = journal.recent(day, "signals")?;
        let ledger = signals
            .iter()
            .map(|v| ((v.symbol.clone(), v.minute, v.signal), v.clone()))
            .collect();
        let known: Expiring = journal.recent(day, "series")?;
        let changes = journal.recent(day, "changes")?;
        let previous = prior(day, &cfg)
            .map(|d| journal.recent(d, "review"))
            .transpose()?
            .flatten();
        let (invalid, corrections) = journal.recent(day, "counters")?;
        let coverage = journal.recent(day, "coverage")?;
        let init = |enabled: bool| {
            if enabled {
                FeedState::Connecting
            } else {
                FeedState::Disabled
            }
        };
        let ib = init(cfg.ib.is_some());
        let theta = init(cfg.theta_stream().is_some());
        let positions = init(cfg.positions_enabled());
        let history = init(cfg.local_history_enabled());
        let bars = init(cfg.ib.is_some() || cfg.local.is_some());
        let backfill_plan = journal.recent(day, "backfill")?;
        let attempts = journal.entries::<Attempt>(day, "attempt")?;
        let (filled, failed) = attempts
            .iter()
            .filter(|(_, a)| a.count > 0)
            .map(|(s, _)| s.clone())
            .partition(|s| {
                minutes
                    .get(s)
                    .and_then(|m| bars::session_bar(m, now.close))
                    .is_some()
            });
        let trial = trial::Record::load(&journal, day, &cfg)?;
        let mut state = Self {
            paper_lease: super::paper::activate(&journal, &cfg)?,
            trial,
            day,
            cfg,
            journal,
            universe,
            pool: Pool::default(),
            book,
            ranked: vec![],
            overflow: 0,
            lines: HashMap::new(),
            minutes,
            scanned,
            ledger,
            previous,
            review: Review::default(),
            review_started: false,
            review_dirty: false,
            alerts: Vec::new(),
            series: HashMap::new(),
            startup_ms: now.ms,
            plan_refresh: true,
            backfill_plan,
            attempts,
            fetching: HashSet::new(),
            changes,
            signals,
            ib,
            theta,
            expirations: theta,
            history,
            positions,
            bars,
            coverage,
            coverage_dirty: false,
            invalid,
            corrections,
            filled,
            failed,
            targets,
            zero,
            dirty: HashSet::new(),

            limit: None,
        };
        state.set_series(known);
        state.handle(now, Event::Tick)?;
        Ok(state)
    }
    pub fn roll(mut self, now: Clock) -> Result<Self> {
        // A suspended host can miss every post-close event. Finalize with
        // the old session's calendar (it may have been an early close).
        if now.day > self.day && !self.review_started {
            self.start_review(super::session::close(self.day, &self.cfg))?;
        }
        self.flush()?;
        drop(self.paper_lease.take());
        let mut next = Self::new(now, self.cfg, self.journal, self.targets, self.zero)?;
        next.theta_status(self.theta);
        next.ib = self.ib;
        // The civil-day journal changes at midnight, the Globex trading day
        // does not. Carry only an active line and its matching volume baseline.
        if next.cfg.references_only && self.ib == FeedState::Connected {
            for (s, line) in self.lines {
                if next.cfg.live_reference(&s, now.day) {
                    next.lines.insert(
                        s,
                        Line {
                            delayed: line.delayed,
                            volume_baseline: line
                                .volume_baseline
                                .filter(|(session, _)| *session == now.day),
                            ..Default::default()
                        },
                    );
                }
            }
        }
        Ok(next)
    }
    fn apply_archive(&mut self, now: Clock, archive: Option<Archive>) -> Result<()> {
        self.review_dirty = true;
        let Some(archive) = archive else {
            self.history = FeedState::Refused;
            if now.after() {
                self.bars = FeedState::Refused;
            }
            return Ok(());
        };
        for c in self.universe.values_mut() {
            c.premarket = None;
        }
        self.plan_refresh |= self.history != FeedState::Connected && archive.daily.is_some();
        self.history = if archive.daily.is_some() {
            FeedState::Connected
        } else {
            FeedState::Offline
        };
        {
            let mut daily = archive.daily.unwrap_or_default();
            for (s, history) in self.journal.series(self.day)? {
                let target = daily.entry(s).or_default();
                for (d, b) in history {
                    target.entry(d).or_insert(b);
                }
            }
            for (symbol, history) in daily {
                self.universe.entry(symbol).or_default().premarket =
                    super::store::screen(history, self.day, &self.cfg);
            }
        }
        if let Some(data) = archive.minutes {
            for (s, bars) in data {
                self.update_bars(now, &s, bars, false)?;
            }
            self.bars = FeedState::Connected;
        } else if now.after() && self.cfg.ib.is_none() {
            self.bars = FeedState::Offline;
        }
        Ok(())
    }
    fn set_series(&mut self, set: Expiring) {
        for c in self.universe.values_mut() {
            c.expiring = false;
        }
        self.series.clear();
        for (root, expiry) in &set {
            let s = underlying(root);
            self.universe.entry(s.into()).or_default().expiring = true;
            self.series
                .entry(s.to_string())
                .or_default()
                .push(RadarExpiry {
                    root: root.clone(),
                    expiry: *expiry,
                });
        }
        for list in self.series.values_mut() {
            list.sort_by(|a, b| (a.expiry, &a.root).cmp(&(b.expiry, &b.root)));
        }
        self.zero.send_replace(Arc::new(set));
        self.review_dirty = true;
    }
    fn theta_status(&mut self, status: FeedState) {
        if (self.theta == FeedState::Connected) != (status == FeedState::Connected) {
            let count = if status == FeedState::Connected {
                &mut self.coverage.connections
            } else {
                &mut self.coverage.interruptions
            };
            *count = count.saturating_add(1);
            self.coverage_dirty = true;
            self.trial.dirty |= self.review_started;
        }
        self.theta = status;
    }
    fn update_trades(&mut self, batch: Batch) -> Result<()> {
        self.trial.dirty |= self.review_started;
        if let Some(first) = batch.first_ms {
            self.coverage.first_ms = Some(self.coverage.first_ms.unwrap_or(first).min(first));
            self.coverage.last_ms = self.coverage.last_ms.max(batch.last_ms);
        }
        self.coverage.late = self.coverage.late.saturating_add(batch.late);
        self.coverage_dirty |= batch.first_ms.is_some() || batch.late > 0;
        if !batch.expiring.is_empty() && !batch.expiring.is_subset(&self.zero.borrow()) {
            let mut set = self.zero.borrow().as_ref().clone();
            set.extend(batch.expiring);
            self.journal.persist(self.day, "series", "recent", &set)?;
            self.set_series(set);
        }
        self.invalid = self.invalid.saturating_add(batch.invalid);
        self.corrections = self.corrections.saturating_add(batch.corrections);
        for (s, p) in batch.pulses {
            let c = self.universe.entry(s.clone()).or_default();
            let f = &mut c.flow;
            f.trades = f.trades.saturating_add(p.trades);
            f.eligible_trades = f.eligible_trades.saturating_add(p.eligible_trades);
            f.fresh_books = f.fresh_books.saturating_add(p.fresh_books);
            f.signed_trades = f.signed_trades.saturating_add(p.signed_trades);
            f.zero_volume = f.zero_volume.saturating_add(p.zero_volume);
            f.eligible_zero_volume = f
                .eligible_zero_volume
                .saturating_add(p.eligible_zero_volume);
            f.gross = f
                .gross
                .checked_add(p.gross)
                .context("option premium overflow")?;
            f.priced_contracts = f.priced_contracts.saturating_add(p.priced_contracts);
            f.unpriced_contracts = f.unpriced_contracts.saturating_add(p.unpriced_contracts);
            f.last_ms = f.last_ms.max(p.last_ms);
            f.alert_count = f.alert_count.saturating_add(p.alert_count);
            if p.catalyst_ms.is_some() && p.catalyst_ms >= f.catalyst_ms {
                f.strength = p.strength;
                f.catalyst_ms = p.catalyst_ms;
            }
            self.dirty.insert(s);
        }
        self.alerts.extend(batch.alerts);
        if self.alerts.len() >= 1000 {
            self.save_alerts()?;
        }
        Ok(())
    }
    fn save_alerts(&mut self) -> Result<()> {
        if self.coverage_dirty {
            self.journal
                .persist(self.day, "coverage", "recent", &self.coverage)?;
            self.coverage_dirty = false;
        }
        self.journal.append_alerts(self.day, &self.alerts)?;
        self.alerts.clear();
        Ok(())
    }
    pub fn flush(&mut self) -> Result<()> {
        if !self.dirty.is_empty() {
            self.journal.write_entries(
                self.day,
                "pulse",
                self.dirty.iter().map(|s| (s, &self.universe[s].flow)),
            )?;
            self.dirty.clear();
        }
        self.save_alerts()?;
        if self.invalid > 0 || self.corrections > 0 {
            self.journal.persist(
                self.day,
                "counters",
                "recent",
                &(self.invalid, self.corrections),
            )?;
        }
        if self.review_started && self.review_dirty {
            let summary = self
                .review
                .summary(self.day, self.universe.len(), &self.ledger, None);
            self.journal
                .persist(self.day, "review", "recent", &summary)?;
            self.trial.review(&summary, &self.scanned, &self.ledger);
            self.review_dirty = false;
        }
        self.save_trial()
    }
    fn line(&mut self, now: Clock, s: String, e: LineEvent) -> Result<()> {
        if self.paper_lease.is_some()
            && !matches!(e, LineEvent::Last { .. } | LineEvent::Quote { .. })
        {
            super::paper::invalidate(&self.journal, Some(&s))?;
        }
        match e {
            LineEvent::Open => {
                self.lines.insert(
                    s,
                    Line {
                        open_ms: now.ms,
                        ..Default::default()
                    },
                );
            }
            LineEvent::Last { ms, price } => {
                if let Some(line) = self.lines.get_mut(&s) {
                    line.quote(
                        &s,
                        self.day,
                        ms,
                        QuoteField::LastPrice,
                        Some(price.parse()?),
                    );
                }
            }
            LineEvent::Quote { ms, field, value } => {
                if let Some(line) = self.lines.get_mut(&s) {
                    line.quote(&s, self.day, ms, field, value);
                }
            }
            LineEvent::Delayed => {
                if let Some(l) = self.lines.get_mut(&s) {
                    l.delayed = true;
                    l.last = None;
                    l.l1 = None;
                    l.volume_baseline = None;
                }
            }
            LineEvent::Denied => {
                self.lines.remove(&s);
                self.pool.blocked_until.insert(s, now.ms + 15 * 60000);
            }
            LineEvent::Closed => {
                self.lines.remove(&s);
            }
        }
        Ok(())
    }
    fn start_review(&mut self, close: u16) -> Result<()> {
        if self.cfg.references_only || close == 0 || self.review_started {
            return Ok(());
        }
        for s in self.minutes.keys().cloned().collect::<Vec<_>>() {
            self.replay(close, &s)?;
        }
        self.review_started = true;
        self.review_dirty = true;
        Ok(())
    }
    fn replay(&mut self, close: u16, s: &str) -> Result<()> {
        let bars = &self.minutes[s];
        if let Some(bar) = bars::session_bar(bars, close) {
            self.journal.persist(self.day, "daily", s, &bar)?;
            if self.failed.remove(s) || self.attempts.get(s).is_some_and(|a| a.count > 0) {
                self.filled.insert(s.to_owned());
            }
        }
        self.review_dirty = true;
        self.review
            .replay(close, s, bars, &self.scanned[s], &self.ledger);
        self.journal
            .persist(self.day, "outcomes", s, &self.review.recent(s))?;
        Ok(())
    }
    fn update_bars(&mut self, now: Clock, s: &str, mut data: Minutes, live: bool) -> Result<()> {
        self.universe.entry(s.into()).or_default();
        let series = self.minutes.entry(s.into()).or_default();
        data.retain(|m, bar| *m > bars::OPEN && *m <= now.settled() && series.get(m) != Some(bar));
        if data.is_empty() {
            return Ok(());
        }
        // Only the forward edge is eligible. Revisions, filled gaps and a later
        // fresh quote must not turn an old, missed event into a live alert.
        let previous_end = series.last_key_value().map_or(0, |(t, _)| *t);
        self.journal.write_bars(now.day, s, &data)?;
        series.append(&mut data);
        let scan;
        // A warm-up, an archived bar or a late correction cannot create a
        // retrospective live alert. Both membership and a real quote are required.
        if live
            && self.ib == FeedState::Connected
            && let Some(a) = self.pool.slots.get(s)
            && let Some(l) = self.lines.get(s).filter(|l| l.last_fresh(now))
        {
            let eligible = |m| {
                let end = u32::from(m) * 60000;
                m > previous_end
                    && now.ms <= end + 90_000
                    && a.since_ms.max(l.open_ms) <= end - 60000
            };
            // Only a genuinely observed forward edge can be a Paper reference.
            // Rehydration, archive imports and revisions do not mint receipts.
            if self.paper_lease.is_some()
                && super::is_reference_index(s)
                && !self.attempts.get(s).is_some_and(|a| a.stopped)
                && (self.cfg.core.contains(s) || self.cfg.locked.contains(s))
                && let Some((&m, bar)) = series.last_key_value()
                && eligible(m)
            {
                super::paper::record(&self.journal, &self.cfg, now, s, m, bar)?;
            }
            scan = bars::scan_observing(series, now.settled(), |m, signal| {
                if eligible(m) {
                    self.trial.evaluated(signal);
                }
            });
            for &(m, signal) in &scan.signals {
                if !eligible(m) {
                    continue;
                }
                let key = (s.to_string(), m, signal);
                if self.ledger.contains_key(&key) {
                    continue;
                }
                let event = RadarSignal {
                    symbol: s.to_string(),
                    minute: m,
                    signal,
                    group: a.admitted_by,
                    emitted_ms: now.ms,
                };
                self.ledger.insert(key, event.clone());
                self.signals.push(event);
                self.trial.emitted(signal);
                let tx = self.journal.0.unchecked_transaction()?;
                self.journal
                    .persist(self.day, "signals", "recent", &self.signals)?;
                self.journal
                    .persist(self.day, "trial", "recent", &self.trial)?;
                tx.commit()?;
            }
        } else {
            scan = bars::scan(series, now.settled());
        }
        self.scanned.insert(s.into(), scan);
        if now.after() {
            self.replay(now.close, s)?;
        }
        Ok(())
    }
    // Account for attempts durably before any contract lookup or history
    // request. An interrupted job counts against today's cap after a restart.
    fn reserve(&mut self, now: Clock, symbol: &str) -> Result<bool> {
        if !now.after()
            || now.minute() < now.close + 3
            || now.minute() >= 1200
            || self.fetching.contains(symbol)
            || self.filled.contains(symbol)
            || !self
                .backfill_plan
                .iter()
                .take(self.cfg.ib.as_ref().map_or(0, |b| b.backfill))
                .any(|s| s == symbol)
            || self
                .minutes
                .get(symbol)
                .and_then(|m| bars::session_bar(m, now.close))
                .is_some()
        {
            return Ok(false);
        }
        let a = self.attempts.entry(symbol.to_owned()).or_default();
        if !a.available(now) {
            return Ok(false);
        }
        a.count += 1;
        a.last_ms = now.ms;
        self.journal.persist(self.day, "attempt", symbol, a)?;
        self.fetching.insert(symbol.to_owned());
        self.trial.dirty = true;
        Ok(true)
    }
    pub fn handle(&mut self, now: Clock, event: Event) -> Result<()> {
        // The first event after close can be a read or shutdown before a tick.
        if now.after() {
            self.start_review(now.close)?;
        }
        let known = self.universe.len();
        // Completed bars can precede the next allocation tick.
        if matches!(event, Event::Bars { .. })
            && self
                .book
                .refresh(now, self.ib, &mut self.universe, &self.journal)?
        {
            self.tick(now)?;
        }
        match event {
            Event::Tick => self.tick(now)?,
            Event::Stop => {
                if self.paper_lease.take().is_some() {
                    super::paper::invalidate(&self.journal, None)?;
                }
                self.trial.dirty = true;
            }
            Event::Read(q, reply) => {
                self.save_alerts()?;
                let _ = reply.send(self.view(now, q)?);
            }
            Event::Theta(status) => self.theta_status(status),
            Event::Limit(d, n) if d == self.day => {
                self.limit = Some((n, now.ms + 60000));
                self.tick(now)?;
            }
            Event::Confirmed(d, s, id) if d == self.day => {
                let conflict = self
                    .book
                    .identity(&s)
                    .is_some_and(|expected| expected != id);
                self.book.confirmed(s.clone(), id);
                if conflict {
                    // A separately eligible name may immediately re-enter on
                    // its own merits, never on the unverified admission.
                    if self
                        .pool
                        .slots
                        .get(&s)
                        .is_some_and(|a| a.admitted_by == RadarGroup::Scanner)
                    {
                        self.pool.slots.remove(&s);
                        self.changes.push_front(RadarMove {
                            symbol: s,
                            minute: now.minute(),
                            joined: false,
                            group: RadarGroup::Scanner,
                            scan_hit: None,
                        });
                        self.changes.truncate(500);
                        self.journal
                            .persist(self.day, "changes", "recent", &self.changes)?;
                    }
                    self.tick(now)?;
                }
            }
            Event::Board(d, code, status)
                if d == self.day && now.regular() && self.ib == FeedState::Connected =>
            {
                self.book.status(code, status);
                self.tick(now)?;
            }
            Event::Rankings(d, code, ms, listings)
                if d == self.day && self.ib == FeedState::Connected =>
            {
                self.book.replace(now, code, ms, listings);
                // Keep even the final pre-close batch if the next event is
                // a withdrawal, a disconnect, shutdown or a new trading day.
                self.tick(now)?;
            }
            Event::Broker(status) => {
                self.ib = status;
                if status != FeedState::Connected {
                    if self.paper_lease.is_some() {
                        super::paper::invalidate(&self.journal, None)?;
                    }
                    self.lines.clear();
                    if self
                        .book
                        .refresh(now, self.ib, &mut self.universe, &self.journal)?
                    {
                        self.tick(now)?;
                    }
                    for s in self.fetching.drain() {
                        if !self.filled.contains(&s) {
                            self.failed.insert(s);
                        }
                    }
                }
            }
            Event::Archive(d, archive) if d == self.day => self.apply_archive(now, archive)?,
            Event::Trades(d, batch) if d == self.day => self.update_trades(batch)?,
            Event::Expirations(d, zero) if d == self.day => {
                if let Some(mut set) = zero {
                    set.extend(self.zero.borrow().iter().cloned());
                    self.journal.persist(self.day, "series", "recent", &set)?;
                    self.set_series(set);
                    self.plan_refresh |= self.expirations != FeedState::Connected;
                    self.expirations = FeedState::Connected;
                } else {
                    self.expirations = FeedState::Offline;
                }
            }
            Event::Held(d, held) if d == self.day => {
                if let Some(names) = held {
                    for c in self.universe.values_mut() {
                        c.held = false;
                    }
                    for s in names.iter().filter(|s| valid_root(s)) {
                        self.universe.entry(underlying(s).into()).or_default().held = true;
                    }
                    self.plan_refresh |= self.positions != FeedState::Connected;
                    self.positions = FeedState::Connected;
                } else {
                    self.positions = FeedState::Offline;
                }
            }
            Event::Line(d, s, e) if d == self.day => self.line(now, s, e)?,
            Event::ReserveBackfill(day, symbol, reply) => {
                let allowed =
                    !self.cfg.references_only && day == self.day && self.reserve(now, &symbol)?;
                let _ = reply.send(allowed);
            }
            Event::StopBackfill(day, symbol) if day == self.day => {
                // A terminal history rejection can precede (or replace) an L1
                // denial. Revoke this symbol even if the quote remains live.
                if self.paper_lease.is_some() {
                    super::paper::invalidate(&self.journal, Some(&symbol))?;
                }
                // A zero-count entry is not an after-hours attempt.
                let a = self.attempts.entry(symbol.clone()).or_default();
                a.stopped = true;
                self.journal.persist(self.day, "attempt", &symbol, a)?;
            }
            Event::Bars {
                day,
                symbol,
                bars,
                backfill,
            } if day == self.day => {
                if backfill {
                    self.fetching.remove(&symbol);
                    self.trial.dirty = true;
                }
                if let Some(bars) = bars.filter(|v| !v.is_empty()) {
                    self.update_bars(now, &symbol, bars, !backfill)?;
                    if backfill {
                        if self
                            .minutes
                            .get(&symbol)
                            .and_then(|m| bars::session_bar(m, now.close))
                            .is_some()
                        {
                            self.failed.remove(&symbol);
                            self.filled.insert(symbol);
                        } else {
                            self.failed.insert(symbol);
                        }
                    }
                    self.bars = FeedState::Connected;
                } else {
                    if backfill && !self.filled.contains(&symbol) {
                        self.failed.insert(symbol);
                    }
                    self.bars = FeedState::Offline;
                }
            }
            _ => {}
        }
        // Late non-expiring prints and protected symbols also change the
        // denominator, even when no new minute evidence arrived.
        self.review_dirty |= self.universe.len() != known;
        Ok(())
    }
    fn tick(&mut self, now: Clock) -> Result<()> {
        self.flush()?;
        let mut budget = self.cfg.capacity();
        if let Some((mut cap, retry)) = self.limit {
            if now.ms >= retry {
                cap += 1;
                self.limit = (cap < budget.available()).then_some((cap, now.ms + 60000));
            }
            budget.lines = budget.reserve + cap.min(budget.available()) as u16;
        }
        if self.cfg.references_only {
            return self.static_tick(now, budget.available());
        }
        self.book
            .refresh(now, self.ib, &mut self.universe, &self.journal)?;
        self.pool.scanner_phase = self.book.phase(now);
        let old = self.pool.slots.clone();
        // Initial directories arrive independently. Do not let a partial
        // projection claim a 15-minute hold on every unfilled group.
        let starting = now.ms.saturating_sub(self.startup_ms) < 45000
            && [self.expirations, self.history, self.positions].contains(&FeedState::Connecting);
        if self.plan_refresh || starting || !now.monitor() {
            budget.hold_minutes = 0;
            budget.replacement_margin = 0;
        }
        self.plan_refresh = starting;
        let result = self.pool.allocate(&self.universe, now.ms, &budget);
        if self.paper_lease.is_some() {
            for symbol in &result.removed {
                super::paper::invalidate(&self.journal, Some(symbol))?;
            }
        }
        self.ranked = result.ranked;
        self.overflow = result.protected_overflow;
        // Admission may retain an expired catalyst for its holding period.
        // Even on forced eviction it is already present in this cycle's rank.
        let ranked: HashSet<_> = self.ranked.iter().map(|(s, _)| s.as_str()).collect();
        let mut inactive: Vec<_> = self
            .universe
            .iter()
            .filter(|(s, c)| c.flow.alert_count > 0 && !ranked.contains(s.as_str()))
            .map(|(s, c)| (s.clone(), c.flow.last_ms))
            .collect();
        inactive.sort_unstable_by(|a, b| b.1.cmp(&a.1).then(a.0.cmp(&b.0)));
        self.ranked.extend(inactive.into_iter().map(|(s, _)| {
            (
                s,
                Rank {
                    score: 0,
                    priority: false,
                    group: finance_collector::radar::pool::RadarGroup::Flow,
                },
            )
        }));
        if now.monitor() && (!result.removed.is_empty() || !result.added.is_empty()) {
            for (symbols, joined, slots) in [
                (result.removed, false, &old),
                (result.added, true, &self.pool.slots),
            ] {
                for s in symbols {
                    self.changes.push_front(RadarMove {
                        group: slots[&s].group,
                        scan_hit: if joined {
                            self.book.hits(&s).first().cloned()
                        } else {
                            None
                        },
                        symbol: s,
                        minute: now.minute(),
                        joined,
                    });
                }
            }
            self.changes.truncate(500);
            self.journal
                .persist(self.day, "changes", "recent", &self.changes)?;
        }
        let count = self.cfg.ib.as_ref().map_or(0, |b| b.backfill);
        let backfill =
            now.after() && now.minute() >= now.close + 3 && now.minute() < 1200 && count > 0;
        let mut target = Targets {
            line_limited: self.limit.is_some(),
            day: self.day,
            run: now.monitor() || backfill,
            scan: now.regular() && self.cfg.scanner().is_some(),
            ..Default::default()
        };
        if now.monitor() {
            target.history_stopped = self
                .attempts
                .iter()
                .filter(|(_, a)| a.stopped)
                .map(|(s, _)| s.clone())
                .collect();
            target.lines = self
                .ranked
                .iter()
                .filter(|(s, _)| self.pool.slots.contains_key(s))
                .map(|(s, _)| s.clone())
                .collect();
        }
        if backfill && !starting && self.backfill_plan.len() < count {
            let existing = self.backfill_plan.iter().cloned().collect::<HashSet<_>>();
            let mut remaining: BTreeSet<_> = self.universe.keys().cloned().collect();
            let mut names = self
                .ranked
                .iter()
                .map(|(s, _)| s.clone())
                .collect::<Vec<_>>();
            for name in &names {
                remaining.remove(name);
            }
            names.extend(
                self.book
                    .backfill_order()
                    .into_iter()
                    .filter(|s| remaining.remove(s)),
            );
            let add: Vec<_> = names
                .into_iter()
                .chain(remaining)
                .filter(|s| {
                    !existing.contains(s) && !self.attempts.get(s).is_some_and(|a| a.stopped)
                })
                .filter(|s| {
                    self.minutes
                        .get(s)
                        .is_none_or(|b| b.len() < usize::from(now.close - bars::OPEN))
                })
                .take(count - existing.len())
                .collect();
            if !add.is_empty() {
                self.backfill_plan.extend(add);
                self.journal
                    .persist(self.day, "backfill", "recent", &self.backfill_plan)?;
            }
        }
        if backfill {
            target.backfill = self
                .backfill_plan
                .iter()
                .take(count)
                .filter(|s| {
                    !self.filled.contains(*s)
                        && !self.fetching.contains(*s)
                        && self.attempts.get(*s).is_none_or(|a| a.available(now))
                        && self
                            .minutes
                            .get(*s)
                            .is_none_or(|b| b.len() < usize::from(now.close - bars::OPEN))
                })
                .cloned()
                .collect();
            target.run = !target.backfill.is_empty() || !self.fetching.is_empty();
        }
        for s in target.lines.iter().chain(&target.backfill) {
            let by_scanner = if backfill {
                !self
                    .universe
                    .get(s)
                    .is_some_and(Candidate::independent_source)
            } else {
                self.pool
                    .slots
                    .get(s)
                    .is_some_and(|a| a.group == RadarGroup::Scanner)
            };
            if by_scanner && let Some(id) = self.book.identity(s) {
                target.scanner_ids.insert(s.clone(), id);
            }
        }
        self.targets.send_if_modified(|current| {
            if *current != target {
                *current = target;
                true
            } else {
                false
            }
        });
        self.sample_trial(now)
    }
    // Deliberately separate the display universe (including Theta prints) from
    // IB subscriptions. No score, held position or persisted scanner row can
    // introduce a line, evict a reference, or authorize a historical request.
    fn static_tick(&mut self, now: Clock, capacity: usize) -> Result<()> {
        self.pool.blocked_until.retain(|_, until| *until > now.ms);
        let mut target = Targets {
            day: self.day,
            line_limited: self.limit.is_some(),
            ..Default::default()
        };
        let mut slots = std::collections::BTreeMap::new();
        self.overflow = 0;
        self.ranked.clear();
        target.managed =
            super::managed::current(&self.cfg, now.utc.timestamp_nanos_opt().unwrap_or(i64::MAX));
        let mut limit = capacity;
        let symbols: Vec<_> = if let Some(plan) = &target.managed {
            if self.limit.is_none() {
                limit = plan.ceiling;
            }
            plan.lines.iter().map(|b| b.name.clone()).collect()
        } else {
            self.cfg
                .locked
                .iter()
                .chain(self.cfg.core.difference(&self.cfg.locked))
                .filter(|symbol| self.cfg.live_reference(symbol, self.day))
                .cloned()
                .collect()
        };
        for symbol in &symbols {
            let locked = target.managed.is_none() && self.cfg.locked.contains(symbol);
            let group = if locked {
                RadarGroup::Locked
            } else {
                RadarGroup::Core
            };
            self.ranked.push((
                symbol.clone(),
                Rank {
                    group,
                    score: 0,
                    priority: true,
                },
            ));
            if self.pool.blocked_until.contains_key(symbol) {
                continue;
            }
            if slots.len() >= limit {
                self.overflow += 1;
                continue;
            }
            let prior = self.pool.slots.get(symbol).copied();
            slots.insert(
                symbol.clone(),
                prior.unwrap_or(Admission {
                    admitted_by: group,
                    since_ms: now.ms,
                    group,
                }),
            );
            target.lines.push(symbol.clone());
            if self.attempts.get(symbol).is_some_and(|a| a.stopped) {
                target.history_stopped.insert(symbol.clone());
            }
        }
        if self.paper_lease.is_some() {
            for removed in self.pool.slots.keys().filter(|s| !slots.contains_key(*s)) {
                super::paper::invalidate(&self.journal, Some(removed))?;
            }
        }
        self.pool.slots = slots;
        target.run = !target.lines.is_empty()
            || target.managed.as_ref().is_some_and(|p| !p.roots.is_empty());
        let mut others = self
            .universe
            .iter()
            .filter(|(s, c)| !symbols.contains(s) && (c.expiring || c.flow.alert_count > 0))
            .map(|(s, c)| {
                (
                    s.clone(),
                    Rank {
                        group: if c.expiring {
                            RadarGroup::Expiring
                        } else {
                            RadarGroup::Flow
                        },
                        priority: false,
                        score: 0,
                    },
                )
            })
            .collect::<Vec<_>>();
        others.sort_unstable_by(|a, b| a.0.cmp(&b.0));
        self.ranked.extend(others);
        self.targets.send_if_modified(|current| {
            if *current == target {
                return false;
            }
            *current = target;
            true
        });
        self.sample_trial(now)
    }

    fn status(&self, now: Clock, s: &str) -> LineState {
        if self.pool.blocked_until.contains_key(s) {
            return LineState::Blocked;
        }
        if !self.pool.slots.contains_key(s) {
            return LineState::Waiting;
        }
        if !self.cfg.references_only && !now.monitor() {
            return LineState::Closed;
        }
        let Some(line) = self.lines.get(s) else {
            return LineState::Pending;
        };
        if line.delayed {
            LineState::Delayed
        } else if line.l1.is_none() {
            LineState::Subscribed
        } else if line.fresh(now) {
            LineState::Live
        } else {
            LineState::Stale
        }
    }
    fn view(&self, now: Clock, q: RadarQuery) -> Result<RadarResponse> {
        let mut totals = RadarTotals {
            universe: self.universe.len(),
            candidates: self.ranked.len(),
            selected: self.pool.slots.len(),
            subscribed: self.lines.len(),
            effective_capacity: self.limit.map_or(self.cfg.budget.available(), |(n, _)| n),
            blocked: self.pool.blocked_until.len(),
            protected_overflow: self.overflow,
            invalid: self.invalid.to_string(),
            corrections: self.corrections.to_string(),
            backfilled: self.filled.len(),
            backfill_errors: self.failed.len(),
            ..Default::default()
        };
        let mut trades = 0u64;
        for c in self.universe.values() {
            totals.daily_ready +=
                usize::from(c.premarket.as_ref().is_some_and(|d| d.rsi.is_some()));
            totals.alerts = totals.alerts.saturating_add(c.flow.alert_count);
            trades = trades.saturating_add(c.flow.trades);
        }
        totals.trades = trades.to_string();
        let matches = |s: &str| q.symbol.as_ref().is_none_or(|v| v == s);
        let (offset, limit) = (q.offset.unwrap_or(0), q.limit.unwrap_or(50));
        let mut matched = 0;
        let mut rows = Vec::new();
        let scanner = self.book.summary(now, self.ib, |s| {
            (
                self.pool.slots.contains_key(s),
                self.status(now, s) == LineState::Live,
            )
        });
        let mut motion = self.cfg.ib.as_ref().map(|_| RadarMotion::default());
        let mut ordered: Vec<_> = self.ranked.iter().collect();
        if let Some(code) = q.board {
            // Preserve absolute board order across all pages and filters.
            ordered.sort_by_cached_key(|(s, _)| {
                self.book
                    .hits(s)
                    .iter()
                    .find(|h| h.code == code)
                    .map_or(u16::MAX, |h| h.rank)
            });
        }
        for (s, r) in ordered {
            let c = &self.universe[s];
            let state = self.status(now, s);
            let live = state == LineState::Live;
            let selected = self.pool.slots.get(s);
            let scan = self.scanned.get(s);
            let latest = scan.and_then(|a| a.latest.as_ref());
            let ready = live
                && now.regular()
                && latest.is_some_and(|b| {
                    b.rsi_1m.is_some()
                        && now.ms.saturating_sub(u32::from(b.end_minute) * 60000) <= 90_000
                });
            let pre = c.premarket.as_ref().is_some_and(|p| p.priority > 0) || c.manual;
            totals.ready += usize::from(ready);
            totals.live += usize::from(live);
            totals.expiring += usize::from(c.expiring);
            totals.premarket += usize::from(pre);
            let hits = self.book.current_hits(now, self.ib, s);
            let pct = if live {
                self.minutes.get(s).and_then(|b| scanner::move_pct(now, b))
            } else {
                None
            };
            if let (Some(summary), Some(p)) = (&mut motion, pct) {
                summary.record(p);
            }
            if !matches(s)
                || !scanner::include(&q, &hits, pct)
                || !match q.scope.unwrap_or_default() {
                    RadarScope::All => true,
                    RadarScope::Selected => selected.is_some(),
                    RadarScope::Live => live,
                    RadarScope::Expiring => c.expiring,
                    RadarScope::Flow => c.flow.alert_count > 0,
                    RadarScope::Premarket => pre,
                    RadarScope::Waiting => selected.is_none(),
                }
            {
                continue;
            }
            matched += 1;
            if matched <= offset || rows.len() >= limit {
                continue;
            }
            let quote = self.lines.get(s).and_then(|l| l.last.as_ref());
            rows.push(RadarRow {
                symbol: s.clone(),
                group: r.group,
                score: r.score.saturating_sub(c.scanner) + scanner::score(&hits),
                core: c.core,
                locked: c.locked || c.held,
                watched: c.manual,
                expiring: c.expiring,
                series: self.series.get(s).cloned().unwrap_or_default(),
                premarket: c.premarket.clone(),
                flow_at: c.flow.last_ms,
                alert_count: c.flow.alert_count,
                zero_volume: c.flow.zero_volume.to_string(),
                gross_premium: if c.flow.unpriced_contracts == 0 {
                    exact(c.flow.gross)
                } else {
                    String::new()
                },
                known_premium: (c.flow.priced_contracts > 0).then(|| exact(c.flow.gross)),
                priced_contracts: c.flow.priced_contracts.to_string(),
                unpriced_contracts: c.flow.unpriced_contracts.to_string(),
                amount_reason: (c.flow.unpriced_contracts > 0).then(|| "unknown_multiplier".into()),
                selected_since: selected.map(|a| a.since_ms),
                state,
                price: quote.map(|v| v.1.clone()),
                quote_ms: quote.map(|v| v.0),
                l1: self.lines.get(s).and_then(|line| line.l1.clone()),
                latest: latest.cloned(),
                ready,
                consecutive: scan.map_or(0, |a| a.contiguous),
                history_stopped: self.attempts.get(s).is_some_and(|a| a.stopped),
                scan_hits: (!hits.is_empty()).then(|| hits.to_vec()),
                move_3m_pct: pct.map(exact),
            });
        }
        let review = if now.after() && !self.cfg.references_only {
            Some(self.review.summary(
                self.day,
                self.universe.len(),
                &self.ledger,
                q.symbol.as_deref(),
            ))
        } else {
            let mut previous = self.previous.clone();
            if let (Some(r), Some(symbol)) = (&mut previous, q.symbol.as_deref()) {
                r.outcomes = self.journal.prior_outcomes(r.session, symbol)?;
            }
            previous
        };
        Ok(RadarResponse {
            access: self.cfg.policies(),
            generated_at: now.utc,
            session: self.day,
            minute: now.minute(),
            close_minute: now.close,
            regular: now.regular(),
            budget: self.cfg.capacity(),
            scanner,
            motion,
            ib: self.ib,
            theta: self.theta,
            expirations: self.expirations,
            history: self.history,
            minutes: self.bars,
            positions: self.positions,
            totals,
            matched,
            offset,
            rows,
            alerts: self.journal.alerts(self.day, q.symbol.as_deref())?,
            changes: self
                .changes
                .iter()
                .filter(|e| matches(&e.symbol))
                .take(100)
                .cloned()
                .collect(),
            signals: self
                .signals
                .iter()
                .rev()
                .filter(|e| matches(&e.symbol))
                .take(100)
                .cloned()
                .collect(),
            review,
        })
    }
}
