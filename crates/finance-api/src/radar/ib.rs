//! Dedicated verified, read-only IB session. The admission plan is a target,
//! never evidence of connectivity, entitlements, or an active line.
mod scans;
use super::managed;
use super::minute_sync::{self, Command, Identity, Job, Queue};
use super::{Config, model::*, session::Clock};
use chrono::{DateTime, NaiveDate, Timelike, Utc};
use finance_collector::radar::{bars::Bar, positive_price};
use finance_ib::{
    ConnectionManager, IbTransport,
    market::{
        MarketDataType, MarketError, MarketEvent, MarketNotice, MarketSubscription, PaperMarket,
        QuoteField, RadarContract, breadth_components, option_market_time, signed_reference,
    },
    observations::{self, Outcome, Source},
};
use std::{
    collections::{BTreeMap, BTreeSet},
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::Duration,
};
use tokio::{
    sync::{oneshot, watch},
    task::{JoinHandle, JoinSet},
    time::{Instant, MissedTickBehavior, interval, sleep},
};

type Result<T> = std::result::Result<T, MarketError>;
fn fatal(e: &MarketError) -> bool {
    matches!(
        e,
        MarketError::UnsafeAccount | MarketError::WritableApi | MarketError::InvalidConfiguration
    )
}
#[derive(Debug, PartialEq, Eq)]
enum Release {
    Closed,
    Limit,
    Paced,
}

// Do not expel a silent index just as its first market opens.
fn silent_timeout(second: u32) -> bool {
    second >= 573 * 60
}
async fn listen(
    mut line: impl MarketSubscription,
    day: NaiveDate,
    s: String,
    tx: Sender,
    mut cancel: oneshot::Receiver<()>,
    started: std::time::Instant,
    proof: watch::Sender<managed::Proof>,
) -> Result<Release> {
    let send = |e| {
        let local = finance_ib::market::option_market_date(Utc::now()).unwrap_or(day);
        tx.send(Event::Line(local, s.clone(), e))
    };
    let mut pending = Some(started);
    let mut silent = false;
    let mut real = false;
    let mut denied = false;
    let mut delayed = false;
    let mut release = Release::Closed;
    let mut stale_at = Instant::now() + Duration::from_secs(180);
    let _ = send(LineEvent::Open).await;
    let result = loop {
        let next = tokio::select! {
            biased;
            _=&mut cancel=>break Ok(()),
            _=tokio::time::sleep_until(stale_at)=>{
                // An index may remain entirely silent until the opening bell.
                if delayed||(!real && option_market_time(Utc::now()).is_ok_and(|t|
                    silent_timeout(t.num_seconds_from_midnight()) && t.num_seconds_from_midnight() < 16*3600)){
                    silent=true;
                    denied=true;
                    break Ok(())
                }
                stale_at=Instant::now()+Duration::from_secs(180);
                continue
            }
            message=line.next()=>message,
        };
        let mut observed_day = None;
        let action = match next {
            Ok(Some(MarketEvent::DataType(ty))) => {
                real = ty == Some(MarketDataType::Realtime);
                if real && let Some(start) = pending.take() {
                    observations::emit(
                        Source::IbkrSubscription,
                        Outcome::Success,
                        Some(start),
                        Default::default(),
                    );
                }
                managed::update(
                    &proof,
                    if real { "confirmed" } else { "delayed" },
                    managed::now(),
                );
                delayed = !real;
                if real {
                    stale_at = Instant::now() + Duration::from_secs(180);
                } else {
                    stale_at = stale_at.min(Instant::now() + Duration::from_secs(10));
                }
                (!real).then_some(LineEvent::Delayed)
            }
            Ok(Some(MarketEvent::Quote { delayed: true, .. })) => {
                managed::update(&proof, "delayed", managed::now());
                real = false;
                delayed = true;
                stale_at = stale_at.min(Instant::now() + Duration::from_secs(10));
                Some(LineEvent::Delayed)
            }
            Ok(Some(MarketEvent::Quote {
                field,
                value,
                received_at,
                delayed: false,
            })) if real => {
                let Ok(t) = option_market_time(received_at) else {
                    continue;
                };
                observed_day = Some(t.date());
                if breadth_components(&s)
                    && !matches!(
                        field,
                        QuoteField::BidPrice | QuoteField::AskPrice | QuoteField::BidSize
                    )
                {
                    continue;
                }
                let ms = t.num_seconds_from_midnight() * 1000 + t.nanosecond() / 1_000_000;
                let value = value.filter(|v| match field {
                    QuoteField::LastPrice if signed_reference(&s) => true,
                    QuoteField::BidPrice | QuoteField::AskPrice if breadth_components(&s) => {
                        v.value() >= 0.into()
                    }
                    QuoteField::LastPrice | QuoteField::BidPrice | QuoteField::AskPrice => {
                        positive_price(v.as_str()).is_some()
                    }
                    _ => v.value() >= 0.into(),
                });
                if value.is_some()
                    && matches!(
                        field,
                        QuoteField::LastPrice | QuoteField::BidPrice | QuoteField::AskPrice
                    )
                    && let Some(ns) = received_at.timestamp_nanos_opt()
                {
                    managed::update(&proof, "realtime", ns);
                }
                if value.is_some() {
                    stale_at = Instant::now() + Duration::from_secs(180);
                }
                match (field, value) {
                    (QuoteField::LastPrice, Some(price)) => Some(LineEvent::Last {
                        ms,
                        price: price.as_str().to_owned(),
                    }),
                    (field, value) => Some(LineEvent::Quote { ms, field, value }),
                }
            }
            Ok(Some(MarketEvent::Notice(MarketNotice::Pacing))) => {
                release = if line.capacity_exhausted() {
                    Release::Limit
                } else {
                    Release::Paced
                };
                break Ok(());
            }
            Ok(Some(MarketEvent::Notice(
                MarketNotice::NotEntitled
                | MarketNotice::CompetingSession
                | MarketNotice::DelayedAvailable,
            )))
            | Err(MarketError::NotEntitled) => {
                denied = true;
                break Ok(());
            }
            Ok(None) => break Err(MarketError::Disconnected),
            Err(error) => break Err(error),
            _ => None,
        };
        if let Some(e) = action {
            let forward = match observed_day {
                Some(date) => tx.send(Event::Line(date, s.clone(), e)).await,
                None => send(e).await,
            };
            if forward.is_err() {
                break Ok(());
            }
        }
    };
    // A successful SDK write alone cannot establish entitlement. A cancelled
    // pending subscription with no response remains unknown.
    if let Some(start) = pending {
        let outcome = if silent {
            Some(Outcome::Timeout)
        } else if denied {
            Some(Outcome::Permission)
        } else if release != Release::Closed {
            Some(Outcome::RateLimit)
        } else {
            result.as_ref().err().map(Outcome::from)
        };
        if let Some(outcome) = outcome {
            observations::emit(
                Source::IbkrSubscription,
                outcome,
                Some(start),
                Default::default(),
            );
        }
    }
    if matches!(result, Err(MarketError::Disconnected)) {
        observations::emit(
            Source::IbkrSubscription,
            Outcome::Disconnect,
            None,
            Default::default(),
        );
    }
    managed::update(
        &proof,
        if silent {
            "silent"
        } else if denied {
            "denied"
        } else {
            "releasing"
        },
        managed::now(),
    );
    let cancelled = line.cancel().await;
    let _ = send(if denied {
        LineEvent::Denied
    } else {
        LineEvent::Closed
    })
    .await;
    cancelled.and(result).map(|()| release)
}
struct Active {
    proof: watch::Receiver<managed::Proof>,
    contract: RadarContract,
    cancel: oneshot::Sender<()>,
    task: JoinHandle<Result<Release>>,
}
impl Active {
    async fn close(self) -> Result<Release> {
        let _ = self.cancel.send(());
        self.task.await.map_err(|_| MarketError::Transport)?
    }
}
async fn history(
    market: &PaperMarket,
    target: &RadarContract,
    symbol: &str,
    now: Clock,
    retry: bool,
) -> Result<Minutes> {
    let started = std::time::Instant::now();
    let result = market
        .radar_minutes(target, now.utc - chrono::Duration::seconds(2))
        .await;
    observations::request(Source::IbkrHistory, started, &result, Some(retry));
    let rows = result?;
    let mut out = Minutes::new();
    for item in rows {
        let stamp = i64::try_from(item.close_ts.get()).map_err(|_| MarketError::Transport)?;
        let Some(end) = minute_sync::minute_at(symbol, now, DateTime::from_timestamp_nanos(stamp))
        else {
            continue;
        };
        let b = item.data;
        let bar = Bar::parse_for_symbol(
            symbol,
            b.open.as_str(),
            b.high.as_str(),
            b.low.as_str(),
            b.close.as_str(),
            b.volume.as_str(),
        )
        .ok_or(MarketError::Transport)?;
        if out.insert(end, bar).is_some_and(|v| v != bar) {
            return Err(MarketError::Transport);
        }
    }
    Ok(out)
}
type Page = (
    String,
    bool,
    Option<Identity>,
    Result<Option<Minutes>>,
    Option<Instant>,
);
type Fetch = (Job, Result<Option<minute_sync::Page>>);

/// Contract lookups have variable latency. Pace the actual historical calls
/// as well as dispatch, without sleeping under a lock in front of live work.
#[derive(Clone)]
struct Gate(Arc<tokio::sync::Mutex<(Instant, Instant)>>);
impl Gate {
    fn new() -> Self {
        Self(Arc::new(tokio::sync::Mutex::new((
            Instant::now(),
            Instant::now(),
        ))))
    }
    async fn wait(&self, background: Option<Duration>) {
        loop {
            let mut times = self.0.lock().await;
            let at = if background.is_some() {
                times.0.max(times.1)
            } else {
                times.0
            };
            let now = Instant::now();
            if at <= now {
                times.0 = now + Duration::from_millis(400);
                if let Some(period) = background {
                    times.1 = now + period
                }
                return;
            }
            drop(times);
            tokio::time::sleep_until(at).await;
        }
    }
    async fn pause(&self) {
        self.0.lock().await.0 = Instant::now() + Duration::from_secs(60);
    }
    async fn admit(
        &self,
        queue: Option<&Queue>,
        request: minute_sync::Request,
        period: Option<Duration>,
    ) -> Result<()> {
        if let Some(queue) = queue {
            loop {
                let delay = if request.attempt.is_none() {
                    queue.foreground(request.clone()).await?
                } else {
                    let (reply, rx) = oneshot::channel();
                    queue
                        .tx
                        .send(Command::Admit(request.clone(), reply))
                        .await
                        .map_err(|_| MarketError::Transport)?;
                    rx.await.map_err(|_| MarketError::Transport)??
                };
                if delay == 0 {
                    break;
                }
                sleep(Duration::from_millis(delay as u64)).await;
            }
        }
        self.wait(period).await;
        if period.is_none()
            && let Some(queue) = queue
        {
            queue.offer(Command::Started(Utc::now().timestamp_millis()));
        }
        Ok(())
    }
}

fn spare(monitor: bool, confirming: bool, live: usize, background: usize, limit: usize) -> bool {
    !confirming && live + background < 3 && background < limit.min(if monitor { 2 } else { 3 })
}

fn background_slots(monitor: bool, max_in_flight: usize) -> usize {
    max_in_flight.min(if monitor { 1 } else { 3 })
}

fn pressure(plan: &Targets, lines: usize, available: usize, confirming: bool) -> bool {
    plan.line_limited || lines > available || confirming
}

async fn fetch(
    peer: Arc<PaperMarket>,
    job: Job,
    gate: Gate,
    queue: Queue,
    period: Duration,
    busy: Arc<AtomicBool>,
    managed_page: Option<managed::Page>,
) -> Fetch {
    let result = async {
        if busy.load(Ordering::Acquire) || !queue.background_ready() {
            return Ok(None);
        }
        if minute_sync::reference_kind(&job.symbol).is_none() {
            return Err(MarketError::InvalidRequest);
        }
        let target = {
            let Some(_slot) = queue.try_slot().await else {
                return Ok(None);
            };
            if let Some(page) = &managed_page {
                peer.selected_reference(&page.binding, page.expired).await?
            } else {
                peer.radar_history_contract(&job.symbol, &job.venue).await?
            }
        };
        let identity = Identity::confirmed(&target).ok_or(MarketError::UnconfirmedContract)?;
        if !identity.matches(&job.venue, job.con_id) {
            return Err(MarketError::UnconfirmedContract);
        }
        gate.admit(Some(&queue), job.request(identity.clone()), Some(period))
            .await?;
        // Confirmation or the wire gate may have taken seconds. Yield the
        // lease without charging a failed attempt if pressure changed.
        let Some(_slot) = queue.try_slot().await else {
            return Ok(None);
        };
        if busy.load(Ordering::Acquire) || !queue.background_ready() {
            return Ok(None);
        }
        if peer
            .pacing_notices()
            .borrow()
            .is_some_and(|t| t.elapsed() < Duration::from_secs(60))
        {
            return Err(MarketError::Pacing);
        }
        let minutes = history(&peer, &target, &job.symbol, job.clock, job.is_retry()).await?;
        Ok(Some(minute_sync::Page {
            day: job.day,
            symbol: job.symbol.clone(),
            identity,
            minutes,
        }))
    }
    .await;
    (job, result)
}

/// The daily cap counts distinct symbols, including failed attempts. A lost
/// session or throttling leaves the name retryable after the cooldown.
#[derive(Default)]
struct Backfill {
    // Finite intraday requests outlive any one socket and its L1 handles.
    requested: BTreeMap<String, Instant>,
    started: BTreeMap<String, (u8, Instant)>,
    finished: BTreeSet<String>,
}
impl Backfill {
    fn due(&self, symbol: &str, now: Instant) -> bool {
        !self.finished.contains(symbol)
            && self
                .requested
                .get(symbol)
                .is_none_or(|t| now.duration_since(*t) >= Duration::from_secs(60))
    }
    fn sent(&mut self, symbol: &str, backfill: bool, at: Instant) {
        self.requested.insert(symbol.to_owned(), at);
        if backfill && let Some((_, when)) = self.started.get_mut(symbol) {
            *when = at;
        }
    }
    #[cfg(test)]
    fn take(&mut self, candidates: &[String], cap: usize, now: Instant) -> Option<String> {
        self.take_excluding(candidates, cap, now, &BTreeSet::new())
    }
    fn take_excluding(
        &mut self,
        candidates: &[String],
        cap: usize,
        now: Instant,
        current: &BTreeSet<String>,
    ) -> Option<String> {
        let retry = self
            .started
            .iter()
            .find(|(s, (tries, at))| {
                !self.finished.contains(*s)
                    && !current.contains(*s)
                    && *tries < 3
                    && now.duration_since(*at) >= Duration::from_secs(60)
                    && candidates.contains(s)
            })
            .map(|(s, _)| s.clone());
        let symbol = retry.or_else(|| {
            if self.started.len() >= cap {
                return None;
            }
            candidates
                .iter()
                .find(|s| {
                    !current.contains(*s)
                        && !self.started.contains_key(*s)
                        && !self.finished.contains(*s)
                })
                .cloned()
        })?;
        let (tries, at) = self.started.entry(symbol.clone()).or_insert((0, now));
        *at = now;
        *tries += 1;
        Some(symbol)
    }
    fn received(&mut self, s: &str, result: &Result<Minutes>, close: u16) {
        // A partial or empty response may be retried after cooldown. If it
        // fills the remaining holes the owner removes it from the next plan.
        if result
            .as_ref()
            .is_ok_and(|bars| finance_collector::radar::bars::session_bar(bars, close).is_none())
        {
            return;
        }
        self.complete(s, result);
    }
    fn complete(&mut self, s: &str, result: &Result<Minutes>) {
        if matches!(
            result,
            Ok(_)
                | Err(MarketError::UnconfirmedContract
                    | MarketError::NotEntitled
                    | MarketError::ExpiredContract
                    | MarketError::InvalidRequest)
        ) {
            self.finished.insert(s.to_string());
        }
    }
}
struct HistoryLane {
    queue: Option<Queue>,
    gate: Gate,
}
async fn session(
    market: Arc<PaperMarket>,
    cfg: &Arc<Config>,
    tx: &Sender,
    plans: &mut watch::Receiver<Targets>,
    stop: &mut watch::Receiver<bool>,
    attempted: &mut Backfill,
    lane: &HistoryLane,
) -> Result<()> {
    let queue = lane.queue.as_ref();
    let signal = super::config::BackfillHealth::from_env();
    let gate = &lane.gate;
    let options = cfg.ib.as_ref().unwrap();
    let mut day = plans.borrow().day;
    let mut poller = managed::Poller::new();
    let mut refusals = BTreeMap::new();
    let mut lines = BTreeMap::<String, Active>::new();
    let mut pages = JoinSet::<Page>::new();
    let mut background = JoinSet::<Fetch>::new();
    let mut current = BTreeSet::<String>::new();
    let mut pending: Option<oneshot::Receiver<Option<Job>>> = None;
    let mut scanning = JoinSet::new();
    let mut scanner_started = false;
    let (stop_scan, scan_stop) = watch::channel(false);
    let mut confirming = JoinSet::<(String, Result<RadarContract>)>::new();
    let mut blocked = BTreeMap::<String, Instant>::new();

    let mut pace = interval(Duration::from_millis(200));
    let mut page_at = Instant::now();
    let mut resume = Instant::now();
    let mut limited_until = resume;
    let busy = Arc::new(AtomicBool::new(true));
    let mut notices = market.pacing_notices();
    if notices
        .borrow_and_update()
        .is_some_and(|t| t.elapsed() < Duration::from_secs(60))
    {
        gate.pause().await;
        if let Some(q) = queue {
            q.paced().await;
        }
    }
    pace.set_missed_tick_behavior(MissedTickBehavior::Skip);
    let outcome: Result<()> = async {
        loop{
            tokio::select!{
                biased;
                _=stop.changed()=>return Ok(()),
                error=market.disconnected()=>return Err(error),
                Some(done)=scanning.join_next(),if !scanning.is_empty()=>{
                    done.map_err(|_|MarketError::Transport)??;
                }
                Some(done)=pages.join_next(),if !pages.is_empty()=>{
                    let (symbol,backfill,identity,result,sent)=done.map_err(|_|MarketError::Transport)?;
                    if let Some(at)=sent{attempted.sent(&symbol,backfill,at);}
                    current.remove(&symbol);
                    let Some(result) = result.transpose() else {
                        // Only an actual request starts the per-symbol cooldown.
                        attempted.requested.remove(&symbol);
                        page_at=Instant::now()+Duration::from_secs(2);
                        continue;
                    };
                    if let (Some(q),Some(contract),Err(error))=(queue,identity.as_ref(),&result)
                        && matches!(error,MarketError::NotEntitled|MarketError::UnconfirmedContract|MarketError::InvalidRequest|MarketError::ExpiredContract){
                        let _=q.tx.send(Command::Denied(day,symbol.clone(),contract.clone(),*error)).await;
                    }
                    if let (Some(q),Some(identity),Ok(minutes))=(queue,identity,&result)
                        && !minutes.is_empty(){
                        // If the recorder is busy the durable job remains due.
                        // The foreground feed never waits for a disk flush.
                        q.offer(Command::Observed(minute_sync::Page{day,symbol:symbol.clone(),identity,minutes:minutes.clone()},Utc::now()));
                    }
                    if backfill{
                        attempted.received(&symbol,&result,super::session::close(day,cfg));
                    } else if result.is_err() {
                        attempted.complete(&symbol,&result);
                    }
                    if result.is_err() && attempted.finished.contains(&symbol) {
                        let _=tx.send(Event::StopBackfill(day,symbol.clone())).await;
                    }
                    if let Err(e)=&result{
                        if fatal(e)||matches!(e,MarketError::Disconnected){return result.map(|_|())}
                        if matches!(e,MarketError::Pacing){
                            gate.pause().await;
                            if let Some(q)=queue{q.paced().await;}
                            page_at=Instant::now()+Duration::from_secs(60);
                        }
                    }
                    let _=tx.send(Event::Bars{day,symbol,backfill,bars:result.ok()}).await;
                    continue
                }
                Some(done)=background.join_next(),if !background.is_empty()=>{
                    let (job,result)=done.map_err(|_|MarketError::Transport)?;
                    if job.day==day {current.remove(&job.symbol);}
                    let error=result.as_ref().err().copied();
                    if matches!(error,Some(MarketError::Pacing)){
                        gate.pause().await;
                        page_at=Instant::now()+Duration::from_secs(60);
                    }
                    if let Some(q)=queue{
                        match result.transpose() {
                            Some(outcome) => q.finish(job,outcome).await,
                            None => {let _=q.tx.send(Command::Defer(job)).await;}
                        }
                    }
                    if let Some(e)=error && (fatal(&e)||matches!(e,MarketError::Disconnected)){
                        return Err(e)
                    }
                }
                _=pace.tick()=>{}
            }
            let mut plan=plans.borrow_and_update().clone();
            let mut budget=cfg.budget.available();
            let mut slots=3;
            if let Some(managed)=&plan.managed {
                let ns=managed::now();
                budget=managed.ceiling;
                slots=managed.history_slots;
                if managed.expires<=ns {
                    plan.lines.clear();
                    slots=0;
                }else {
                    plan.lines.retain(|s|managed.live(s).is_some_and(|b|b.valid(ns)));
                    refusals.retain(|s,_|blocked.contains_key(s)&& !lines.contains_key(s));
                    poller.tick(market.clone(),managed,|session|{
                        lines.values().filter_map(|line|
                            line.contract.binding().map(|b|managed::observed(b,*line.proof.borrow(),session)))
                        .chain(refusals.values().map(|(b,status)|managed::observed(b,*status,session))).collect()
                    });
                }
            }
            let idle=!plan.run && background.is_empty() && pending.is_none()
                && !queue.is_some_and(|q|q.ready(60_000));
            if *stop.borrow()||tx.is_closed()||idle{return Ok(())}
            if plan.day!=day {
                // Never tear down every live future just to roll the NY journal.
                // Only regular-session foreground pages are day-relative.
                if !pages.is_empty() { return Ok(()); }
                day=plan.day;
                *attempted=Backfill::default();
                current.clear();
            }
            // Old journals and replay plans have no authority on this peer.
            if plan.scan || !plan.backfill.is_empty() || !plan.scanner_ids.is_empty()
                || plan.managed.is_none() && plan.lines.iter().any(|s| !cfg.live_reference(s, day)) {
                return Err(MarketError::InvalidConfiguration);
            }
            if scanner_started && !plan.scan {
                stop_scan.send_replace(true);
            }
            if plan.scan && !scanner_started && let Some(scan)=&options.scanner {
                scanner_started=true;
                scanning.spawn(scans::run(market.clone(),day,scan.clone(),tx.clone(),scan_stop.clone()));
            }
            // Wait for the previous request to be cancelled before reusing a slot.
            if let Some(s)=lines.iter().find(|(s,l)| !plan.lines.contains(*s)||l.task.is_finished()||
                    l.contract.binding()!=plan.managed.as_ref().and_then(|p|p.live(s))).map(|(s,_)|s.clone()){
                let active=lines.remove(&s).unwrap();
                if active.task.is_finished(){
                    if let Some(b)=active.contract.binding(){
                        refusals.insert(s.clone(),(b.clone(),*active.proof.borrow()));
                    }
                    blocked.insert(s,Instant::now());
                }
                match active.close().await?{
                    Release::Limit=>{
                        busy.store(true,Ordering::Release);
                        limited_until=Instant::now()+Duration::from_secs(60);
                        let _=tx.send(Event::Limit(day,lines.len())).await;
                        resume=Instant::now()+Duration::from_secs(2);
                    }
                    Release::Paced=>{
                        gate.pause().await;
                        if let Some(q)=queue{q.paced().await;}
                        resume=Instant::now()+Duration::from_secs(60);
                    }
                    Release::Closed=>{}
                }
                continue
            }
            if notices.has_changed().unwrap_or(false) && notices.borrow_and_update().is_some_and(|t|t.elapsed()<Duration::from_secs(60)){
                gate.pause().await;
                if let Some(q)=queue{q.paced().await;}
            }
            if Instant::now()<resume||notices.borrow().is_some_and(|t|t.elapsed()<Duration::from_secs(60)){continue}
            blocked.retain(|_,t|t.elapsed()<Duration::from_secs(30));
            if let Some(done)=confirming.try_join_next(){
                let (s,result)=done.map_err(|_|MarketError::Transport)?;
                if result.as_ref().is_err_and(fatal){return result.map(|_|())}
                if plan.lines.contains(&s)&&lines.len()<plan.lines.len(){
                    if plan.scan && let Ok(target)=&result{
                        let _=tx.send(Event::Confirmed(day,s.clone(),target.con_id())).await;
                        if plan.scanner_ids.get(&s).is_some_and(|id|*id!=target.con_id()){
                            // Discard the scanner attribution and let the next plan
                            // reconsider any independent source for this symbol.
                            blocked.insert(s,Instant::now());
                            continue
                        }
                    }
                    let admission=async{
                        let target=result?;
                        if target.binding()!=plan.managed.as_ref().and_then(|p|p.live(&s)) ||
                            lines.values().any(|v|v.contract.con_id()==target.con_id()){
                            return Err(MarketError::UnconfirmedContract);
                        }
                        let started=std::time::Instant::now();
                        let subscription=market.radar_subscribe(&target).await.inspect_err(|error|{
                            observations::emit(Source::IbkrSubscription,Outcome::from(error),Some(started),Default::default());
                        })?;
                        let (cancel,rx)=oneshot::channel();
                        let (publish,proof)=watch::channel(managed::Proof("confirmed",managed::now()));
                        let task=tokio::spawn(listen(subscription,day,s.clone(),tx.clone(),rx,started,publish));
                        Ok(Active{contract:target,cancel,task,proof})
                    }.await;
                    match admission {
                        Ok(active)=>{lines.insert(s.clone(),active);}
                        Err(MarketError::NotEntitled|MarketError::UnconfirmedContract|MarketError::InvalidRequest|MarketError::Timeout|MarketError::ExpiredContract)=>{
                            blocked.insert(s.clone(),Instant::now());
                            if let Some(b)=plan.managed.as_ref().and_then(|p|p.live(&s)){
                                refusals.insert(s.clone(),(b.clone(),managed::Proof("denied",managed::now())));
                            }
                            let _=tx.send(Event::Line(day,s,LineEvent::Denied)).await;
                        }
                        Err(e)=>return Err(e),
                    }
                }
            }
            // Contract metadata is independent of finite history. No failed
            // lookup or backlog can starve already subscribed instruments.
            if confirming.is_empty()&&let Some(s)=plan.lines.iter().find(|s|!lines.contains_key(*s)&&!blocked.contains_key(*s)){
                if lines.len()>=budget{return Err(MarketError::InvalidConfiguration)}
                let peer=market.clone();
                let venue=options.venues.get(s).cloned();
                let symbol=s.clone();
                busy.store(true,Ordering::Release);
                let bound=plan.managed.as_ref().and_then(|p|p.live(&symbol)).cloned();
                confirming.spawn(async move{
                    let result=if let Some(binding)=bound{
                        peer.selected_reference(&binding,false).await
                    }else{
                        peer.radar_contract(&symbol,venue.as_deref()).await
                    };
                    (symbol,result)
                });
            }
            let hold=Instant::now()<limited_until || pressure(&plan,lines.len(),budget,!confirming.is_empty());
            busy.store(hold,Ordering::Release);
            let now=Clock::at(Utc::now(),cfg);
            if now.day!=day||pages.len()+background.len()>=slots||Instant::now()<page_at||queue.is_some_and(|q|!q.can_dispatch()){continue}
            let at=Instant::now();
            let due=lines.iter()
                .filter(|(s,_)|now.monitor() && now.settled()>570 && plan.managed.is_none() && finance_ib::market::REFERENCE_INDEX_ROOTS.contains(&s.as_str()) && !current.contains(*s) && !plan.history_stopped.contains(*s) && attempted.due(s,at))
                .min_by_key(|(s,_)|attempted.requested.get(*s).copied());
            let (name,target,backfill)=if let Some((s,active))=due{
                attempted.requested.insert(s.clone(),at);
                (s.clone(),Some(active.contract.clone()),false)
            }else if let Some(s)=attempted.take_excluding(&plan.backfill,options.backfill,Instant::now(),&current){
                let (reply,rx)=oneshot::channel();
                if tx.send(Event::ReserveBackfill(day,s.clone(),reply)).await.is_err(){return Ok(())}
                if !rx.await.unwrap_or(false){continue}
                (s,None,true)
            }else{
                // No live bar refresh, subscription or legacy review is due.
                let (Some(q),Some(opts))=(queue,options.full_market.as_ref()) else {continue};
                if !q.background_ready() || !spare(now.monitor(),hold,pages.len(),background.len(),background_slots(now.monitor(),opts.max_in_flight)){continue}
                if let Some(rx)=pending.as_mut(){
                    match rx.try_recv(){
                        Err(oneshot::error::TryRecvError::Empty)=>continue,
                        Ok(Some(job))=>{
                            let binding=plan.managed.as_ref().and_then(|p|p.page(&job.symbol,job.day)).cloned();
                            if plan.managed.is_some() && binding.is_none() || job.day==day && !current.insert(job.symbol.clone()) {
                                let _=q.tx.send(Command::Defer(job)).await;
                            } else {
                                page_at=Instant::now()+Duration::from_millis(400);
                                background.spawn(fetch(market.clone(),job,gate.clone(),q.clone(),Duration::from_millis(opts.interval_ms as u64),busy.clone(),binding));
                            }
                        }
                        _=>{}
                    }
                    pending=None;
                }else if q.ready(0) {
                    let (reply,rx)=oneshot::channel();
                    if q.offer(Command::Reserve(reply)){pending=Some(rx);}
                }
                continue
            };
            page_at=Instant::now()+Duration::from_millis(400);
            let peer=market.clone();
            let venue=options.venues.get(&name).cloned();
            let expected=plan.scanner_ids.get(&name).copied();
            let gate=gate.clone();
            current.insert(name.clone());
            let admission=queue.cloned();
            let calendar=cfg.clone();
            let health=signal.clone();
            let pressure=busy.clone();
            pages.spawn(async move{
                let mut identity=None;
                let mut sent=None;
                let result=async{
                    let contract=match target{Some(v)=>v,None=>peer.radar_contract(&name,venue.as_deref()).await?};
                    if backfill && expected.is_some_and(|id|id!=contract.con_id()){return Err(MarketError::UnconfirmedContract);}
                    identity=Identity::confirmed(&contract);
                    gate.admit(admission.as_ref(),minute_sync::Request{day,symbol:name.clone(),identity:identity.clone(),attempt:None},None).await?;
                    if peer.pacing_notices().borrow().is_some_and(|t|t.elapsed()<Duration::from_secs(60)){return Err(MarketError::Pacing)}
                    // The live index line is independent. Reconstructing its
                    // closed minutes is replayable, even during market hours.
                    let Some(_slot) = health.acquire().await else {return Ok(None)};
                    if pressure.load(Ordering::Acquire) || admission.as_ref().is_some_and(|q| !q.can_dispatch()) {
                        return Ok(None)
                    }
                    let actual=Clock::at(Utc::now(),&calendar);
                    if actual.day!=day {return Err(MarketError::Timeout)}
                    sent=Some(Instant::now());
                    history(&peer,&contract,&name,actual,false).await.map(Some)
                }.await;
                (name,backfill,identity,result,sent)
            });
        }
    }.await;
    stop_scan.send_replace(true);
    confirming.shutdown().await;
    pages.shutdown().await;
    background.shutdown().await;
    let mut failed = None;
    while let Some(done) = scanning.join_next().await {
        if let Err(error) = done.unwrap_or(Err(MarketError::Transport)) {
            failed = Some(error);
        }
    }
    for (_, active) in lines {
        if let Err(e) = active.close().await {
            failed = Some(e);
        }
    }
    outcome.and(failed.map_or(Ok(()), Err))
}

pub(super) async fn run(
    manager: ConnectionManager<IbTransport>,
    cfg: Arc<Config>,
    tx: Sender,
    mut plans: watch::Receiver<Targets>,
    mut stop: watch::Receiver<bool>,
    queue: Option<Queue>,
) {
    let lane = HistoryLane {
        gate: Gate::new(),
        queue,
    };
    let queue = &lane.queue;
    let (notices, _) = watch::channel(None);
    let mut attempted = Backfill::default();
    let mut retry = false;
    let mut day = NaiveDate::default();
    loop {
        if *stop.borrow() || tx.is_closed() {
            return;
        }
        if !plans.borrow().run && !queue.as_ref().is_some_and(|q| q.ready(0)) {
            let _ = tx.send(Event::Broker(FeedState::Paused)).await;
            tokio::select! {
                _=stop.changed()=>return,
                result=plans.changed()=>if result.is_err(){return},
                _=sleep(Duration::from_secs(2)),if queue.is_some()=>{},
            }
            continue;
        }
        if day != plans.borrow().day {
            day = plans.borrow().day;
            attempted = Backfill::default();
        }
        let _ = tx.send(Event::Broker(FeedState::Connecting)).await;
        let start = std::time::Instant::now();
        let opened = manager.open_market_with_pacing(&notices).await;
        observations::request(Source::IbkrGateway, start, &opened, Some(retry));
        let result = match opened {
            Err(e) => Err(e),
            Ok(m) => {
                let peer = Arc::new(m);
                let _ = tx.send(Event::Broker(FeedState::Connected)).await;
                let r = session(
                    peer.clone(),
                    &cfg,
                    &tx,
                    &mut plans,
                    &mut stop,
                    &mut attempted,
                    &lane,
                )
                .await;
                if r.is_err() {
                    observations::emit(
                        Source::IbkrGateway,
                        Outcome::Disconnect,
                        None,
                        Default::default(),
                    );
                }
                let closed = peer.close_read_only().await;
                if closed.as_ref().is_err_and(fatal) {
                    closed
                } else {
                    r.and(closed)
                }
            }
        };
        if *stop.borrow() || tx.is_closed() {
            return;
        }
        retry = result.is_err();
        if let Err(error) = result {
            if matches!(error, MarketError::Pacing)
                || notices
                    .borrow()
                    .is_some_and(|t| t.elapsed() < Duration::from_secs(60))
            {
                lane.gate.pause().await;
                if let Some(q) = queue {
                    q.paced().await;
                }
            }
            if fatal(&error) {
                let _ = tx.send(Event::Broker(FeedState::Refused)).await;
                return;
            }
            let _ = tx.send(Event::Broker(FeedState::Offline)).await;
            let wait = if matches!(error, MarketError::Pacing | MarketError::HandshakeFailed)
                || notices
                    .borrow()
                    .is_some_and(|t| t.elapsed() < Duration::from_secs(60))
            {
                60
            } else {
                15
            };
            tokio::select! {_=stop.changed()=>return,_=sleep(Duration::from_secs(wait))=>{}}
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn background_never_occupies_the_last_live_slot() {
        let mut plan = Targets::default();
        assert_eq!(background_slots(true, 3), 1);
        assert_eq!(background_slots(false, 3), 3);
        assert_eq!(background_slots(false, 2), 2);
        assert!(!pressure(&plan, 90, 90, false));
        assert!(pressure(&plan, 91, 90, false));
        assert!(pressure(&plan, 0, 90, true));
        plan.line_limited = true;
        assert!(pressure(&plan, 0, 90, false));
        assert!(spare(false, false, 0, 2, 3));
        assert!(!spare(true, false, 0, 2, 3));
        assert!(spare(true, false, 1, 1, 3));
        assert!(!spare(false, true, 0, 0, 3));
        assert!(!spare(false, false, 1, 2, 3));
        assert!(!spare(true, false, 0, 1, 1));
    }
    #[tokio::test(start_paused = true)]
    async fn actual_history_starts_share_pacing_and_background_cannot_reserve_the_gate() {
        let gate = Gate::new();
        let period = Some(Duration::from_millis(1500));
        let start = Instant::now();
        gate.wait(period).await;
        let waiter = gate.clone();
        let slow = tokio::spawn(async move {
            waiter.wait(period).await;
            Instant::now()
        });
        tokio::task::yield_now().await;
        gate.wait(None).await;
        assert_eq!(start.elapsed(), Duration::from_millis(400));
        assert_eq!(slow.await.unwrap() - start, Duration::from_millis(1500));
        gate.pause().await;
        gate.wait(None).await;
        assert_eq!(start.elapsed(), Duration::from_millis(61500));
    }
    #[test]
    fn reconnect_keeps_each_contracts_minute_cooldown() {
        let mut jobs = Backfill::default();
        let now = Instant::now();
        jobs.requested.insert("ALPHA".into(), now);
        assert!(!jobs.due("ALPHA", now + Duration::from_secs(17)));
        assert!(jobs.due("BETA", now + Duration::from_secs(17)));
        assert!(jobs.due("ALPHA", now + Duration::from_secs(60)));
        jobs.complete("ALPHA", &Err(MarketError::NotEntitled));
        assert!(!jobs.due("ALPHA", now + Duration::from_secs(120)));
    }

    #[test]
    fn backfill_cooldown_uses_the_send_after_pacing_and_skips_inflight_symbols() {
        let mut jobs = Backfill::default();
        let now = Instant::now();
        let names = ["SYN".to_owned()];
        let inflight = BTreeSet::from(names.clone());
        assert!(jobs.take_excluding(&names, 1, now, &inflight).is_none());
        assert!(jobs.started.is_empty());
        assert_eq!(jobs.take(&names, 1, now).as_deref(), Some("SYN"));
        let sent = now + Duration::from_secs(48);
        jobs.sent("SYN", true, sent);
        assert!(!jobs.due("SYN", now + Duration::from_secs(61)));
        assert!(
            jobs.take(&names, 1, now + Duration::from_secs(61))
                .is_none()
        );
        let due = sent + Duration::from_secs(60);
        assert!(jobs.take_excluding(&names, 1, due, &inflight).is_none());
        assert_eq!(jobs.take(&names, 1, due).as_deref(), Some("SYN"));
    }
    #[test]
    fn index_has_the_full_opening_grace_period() {
        assert!(!silent_timeout(570 * 60 + 1));
        assert!(!silent_timeout(573 * 60 - 1));
        assert!(silent_timeout(573 * 60));
    }
    #[test]
    fn incomplete_pages_retry_only_while_missing_from_the_merged_session() {
        let mut jobs = Backfill::default();
        let names = ["PART".to_owned()];
        let now = Instant::now();
        for attempt in 0..3 {
            let at = now + Duration::from_secs(61 * attempt);
            assert_eq!(jobs.take(&[], 1, at), None);
            assert_eq!(jobs.take(&names, 1, at).as_deref(), Some("PART"));
            jobs.received("PART", &Ok(Minutes::new()), 960);
        }
        assert_eq!(jobs.take(&names, 1, now + Duration::from_secs(240)), None);
    }
    #[test]
    fn retries_are_bounded_and_count_distinct_names() {
        let mut jobs = Backfill::default();
        let names = ["A".into(), "B".into()];
        let now = Instant::now();
        assert_eq!(jobs.take(&names, 1, now).as_deref(), Some("A"));
        jobs.complete("A", &Err(MarketError::Pacing));
        assert_eq!(jobs.take(&names, 1, now), None);
        assert_eq!(
            jobs.take(&names, 1, now + Duration::from_secs(61))
                .as_deref(),
            Some("A")
        );
        jobs.complete("A", &Ok(Minutes::new()));
        assert_eq!(jobs.take(&names, 1, now + Duration::from_secs(122)), None);
    }
}
