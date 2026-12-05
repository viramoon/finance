//! Read-only IB market data. Session recovery queues the live stream before the collector
//! reads its durable watermarks and publishes recovered files.
use crate::source::{Bar, BarSource, SourceStatus, now_ns};
use anyhow::{Context, Result, anyhow, bail, ensure};
use async_trait::async_trait;
use finance_ib::{
    ConnectionManager, Error as SessionError, IbAccountMode, IbConfig, IbTransport, PaperPeer,
    Recovery, RecoveryStage,
    historical::{MinuteBar, StockMinuteContract, StockMinuteError, StockMinuteUpdate},
    market::MarketDataType,
};
use std::{collections::BTreeMap, sync::Arc, time::Duration};
use time::OffsetDateTime;
use tokio::{
    sync::{Mutex, mpsc, oneshot, watch},
    task::{JoinHandle, JoinSet},
    time::{Instant, sleep_until, timeout},
};

const MINUTE: i64 = 60_000_000_000;
const DELAY_NS: i64 = 20 * MINUTE;
const CHUNK: i64 = 3_600_000_000_000;
const REQUEST_TIMEOUT: Duration = Duration::from_secs(45);

fn collector_bar(bar: MinuteBar) -> Bar {
    Bar {
        instrument: bar.instrument,
        ts_ns: bar.ts_ns,
        open: bar.open,
        high: bar.high,
        low: bar.low,
        close: bar.close,
        volume: bar.volume,
    }
}

#[derive(Clone)]
struct Pacer(Arc<Mutex<Instant>>);
impl Pacer {
    fn new() -> Self {
        Self(Arc::new(Mutex::new(Instant::now())))
    }
    async fn reserve(&self) {
        loop {
            let mut next = self.0.lock().await;
            if *next <= Instant::now() {
                // Shared across all clients of this source. Even identical bulk/stream
                // requests after a reconnect stay outside IB’s 15-second window.
                *next = Instant::now() + Duration::from_secs(16);
                return;
            }
            let deadline = *next;
            drop(next);
            sleep_until(deadline).await;
        }
    }
    async fn penalize(&self, attempt: u32) {
        let mut next = self.0.lock().await;
        *next = (*next).max(Instant::now() + Duration::from_secs(16u64 << attempt.min(4)));
    }
}
async fn paced<T, F, Fut>(pacer: &Pacer, mut request: F) -> Result<T>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, StockMinuteError>>,
{
    for attempt in 0..=3 {
        pacer.reserve().await;
        let result = timeout(REQUEST_TIMEOUT, request())
            .await
            .context("IB market data read timeout")?;
        match result {
            Err(e) if e.is_pacing() => {
                pacer.penalize(attempt).await;
                if attempt == 3 {
                    return Err(e.into());
                }
            }
            other => return Ok(other?),
        }
    }
    unreachable!()
}
fn market_error(error: StockMinuteError) -> anyhow::Error {
    match error {
        StockMinuteError::WritableApi => SessionError::WritableApi.into(),
        error => error.into(),
    }
}
type Batch = BTreeMap<i64, Bar>;
fn insert_bar(batch: &mut Batch, b: Bar, from: i64, to: i64) -> Result<()> {
    if b.ts_ns > from && b.ts_ns <= to {
        if let Some(existing) = batch.get(&b.ts_ns) {
            ensure!(
                *existing == b,
                "conflicting IB historical bars at {}",
                b.ts_ns
            );
        } else {
            batch.insert(b.ts_ns, b);
        }
    }
    Ok(())
}
#[async_trait]
trait History: Send + Sync {
    async fn fetch(&self, id: &str, from: i64, to: i64) -> Result<Vec<Bar>>;
}
struct IbHistory {
    peer: Arc<PaperPeer>,
    pacer: Pacer,
}
#[async_trait]
impl History for IbHistory {
    async fn fetch(&self, id: &str, from: i64, to: i64) -> Result<Vec<Bar>> {
        let contract = StockMinuteContract::parse(id)?;
        let end = OffsetDateTime::from_unix_timestamp_nanos(i128::from(to))?;
        // Allow for API timestamps being start-of-bar and trim inclusively by close time.
        let seconds = i32::try_from((to - from) / 1_000_000_000 + 120)?;
        let response = paced(&self.pacer, || {
            self.peer.fetch_stock_minutes(&contract, end, seconds)
        })
        .await;
        match response {
            Ok(bars) => Ok(bars.into_iter().map(collector_bar).collect()),
            Err(e) => match e.downcast::<StockMinuteError>() {
                Ok(error) if error.is_no_data() => Ok(Vec::new()),
                Ok(error) => Err(market_error(error)),
                Err(error) => Err(error),
            },
        }
    }
}
async fn backfill_range(history: &impl History, id: &str, from: i64, to: i64) -> Result<Vec<Bar>> {
    let mut result = Batch::new();
    let mut start = from;
    while start < to {
        let end = to.min(start.saturating_add(CHUNK));
        for b in history.fetch(id, start, end).await? {
            insert_bar(&mut result, b, start, end)?;
        }
        start = end;
    }
    Ok(result.into_values().collect())
}

// KeepUpToDate delivers repeated updates for the open minute. Only a later
// timestamp finalizes it. Initial history is reconciled independently by watermarks.
fn update(last: &mut Option<Bar>, bar: Bar) -> Result<Option<Bar>> {
    if let Some(prev) = last.as_ref() {
        ensure!(bar.ts_ns >= prev.ts_ns, "out of order IB update");
        if prev.ts_ns == bar.ts_ns {
            *last = Some(bar);
            return Ok(None);
        }
    }
    Ok(last.replace(bar))
}
type MarketItem = Result<Bar>;
struct Generation {
    peer: Arc<PaperPeer>,
    bars: mpsc::Receiver<MarketItem>,
    disconnected: watch::Receiver<bool>,
    recovered: Option<oneshot::Sender<()>>,
}
struct Hooks {
    ids: Vec<String>,
    pacer: Pacer,
    delayed: bool,
    plans: mpsc::Sender<Generation>,
    tasks: JoinSet<()>,
    disconnected: Option<watch::Sender<bool>>,
    waiting: Option<oneshot::Receiver<()>>,
}
// HMDS only: ask for closed bars at least twenty minutes old. IB delayed
// permissions differ by exchange, so an entitlement error has to stay an error.
async fn delayed_stream(
    id: &str,
    history: &IbHistory,
    tx: &mpsc::Sender<MarketItem>,
    mut cursor: i64,
) -> Result<()> {
    loop {
        let cutoff = now_ns() - DELAY_NS;
        for bar in backfill_range(history, id, cursor, cutoff).await? {
            tx.send(Ok(bar))
                .await
                .context("closed collector generation")?;
        }
        cursor = cutoff;
        tokio::time::sleep(Duration::from_secs(60)).await;
    }
}
fn market_update(current: &mut Option<Bar>, msg: StockMinuteUpdate) -> Result<Option<Bar>> {
    match msg {
        StockMinuteUpdate::Snapshot(latest) => {
            if let Some(bar) = latest {
                *current = Some(collector_bar(bar));
            }
            Ok(None)
        }
        StockMinuteUpdate::Update(bar) => update(current, collector_bar(bar)),
        // HistoricalDataEnd delimits the initial snapshot. keepUpToDate sends
        // HistoricalDataUpdate on this same subscription after the marker.
        StockMinuteUpdate::SnapshotEnd => Ok(None),
    }
}
impl Hooks {
    async fn subscriptions(&mut self, peer: Arc<PaperPeer>) -> Result<()> {
        self.tasks.shutdown().await;
        let mode = if self.delayed {
            MarketDataType::Delayed
        } else {
            MarketDataType::Realtime
        };
        timeout(REQUEST_TIMEOUT, peer.switch_market_data_type(mode)).await??;
        let (sender, bars) = mpsc::channel::<MarketItem>(256);
        for id in &self.ids {
            let id = id.clone();
            let tx = sender.clone();
            let contract = StockMinuteContract::parse(&id)?;
            if self.delayed {
                let hist = IbHistory {
                    peer: peer.clone(),
                    pacer: self.pacer.clone(),
                };
                let cursor = now_ns() - DELAY_NS - MINUTE;
                self.tasks.spawn(async move {
                    if let Err(e) = delayed_stream(&id, &hist, &tx, cursor).await {
                        let _ = tx.send(Err(e)).await;
                    }
                });
                continue;
            }
            let mut stream = paced(&self.pacer, || peer.stream_stock_minutes(&contract, 300))
                .await
                .map_err(|error| match error.downcast::<StockMinuteError>() {
                    Ok(error) => market_error(error),
                    Err(error) => error,
                })?;
            let first = timeout(REQUEST_TIMEOUT, stream.next())
                .await
                .context("initial IB market snapshot timed out")?
                .context("subscription closed before snapshot")?;
            let first = match first {
                Err(e) if e.is_pacing() => {
                    self.pacer.penalize(0).await;
                    return Err(market_error(e));
                }
                other => other.map_err(market_error)?,
            };
            let mut current = None;
            market_update(&mut current, first)?;
            let pacer = self.pacer.clone();
            self.tasks.spawn(async move {
                let result: Result<()> = async {
                    while let Some(item) = stream.next().await {
                        if let Err(e) = &item
                            && e.is_pacing()
                        {
                            pacer.penalize(0).await;
                        }
                        if let Some(bar) = market_update(&mut current, item.map_err(market_error)?)?
                        {
                            tx.send(Ok(bar))
                                .await
                                .context("closed collector generation")?;
                        }
                    }
                    bail!("IB data stream closed")
                }
                .await;
                if let Err(e) = result {
                    let _ = tx.send(Err(e)).await;
                }
            });
        }
        let (done, waiting) = oneshot::channel();
        let (disconnected, signal) = watch::channel(false);
        self.disconnected = Some(disconnected);
        self.plans
            .send(Generation {
                peer,
                bars,
                recovered: Some(done),
                disconnected: signal,
            })
            .await
            .context("collector stopped")?;
        self.waiting = Some(waiting);
        Ok(())
    }
}
#[async_trait]
impl Recovery<PaperPeer> for Hooks {
    async fn restore(
        &mut self,
        stage: RecoveryStage,
        peer: Arc<PaperPeer>,
    ) -> finance_ib::Result<()> {
        let result: Result<()> = async {
            match stage {
                RecoveryStage::Subscriptions => self.subscriptions(peer).await?,
                RecoveryStage::Backfill => self
                    .waiting
                    .take()
                    .context("no recovery barrier")?
                    .await
                    .context("collector abandoned historical recovery")?,
                RecoveryStage::Reconciliation => {} // read-only collector has no orders/positions
            }
            Ok(())
        }
        .await;
        result.map_err(|e| SessionError::Recovery(format!("{e:#}")))
    }
    async fn check(&mut self) -> finance_ib::Result<()> {
        if self.tasks.try_join_next().is_some() {
            return Err(SessionError::Recovery("market subscription ended".into()));
        }
        Ok(())
    }
    async fn offline(&mut self) {
        if let Some(ended) = self.disconnected.take() {
            ended.send_replace(true);
        }
        self.tasks.shutdown().await;
        self.waiting = None;
    }
}
pub struct IbBarSource {
    config: IbConfig,
    delayed: bool,
    pacer: Pacer,
    manager: Option<JoinHandle<finance_ib::Result<()>>>,
    plans: Option<mpsc::Receiver<Generation>>,
    generation: Option<Generation>,
}
impl IbBarSource {
    pub fn new(delayed: bool) -> Result<Self> {
        Ok(Self {
            config: IbConfig::load()?,
            delayed,
            pacer: Pacer::new(),
            manager: None,
            plans: None,
            generation: None,
        })
    }
}
impl Drop for IbBarSource {
    fn drop(&mut self) {
        if let Some(m) = self.manager.take() {
            m.abort();
        }
    }
}
#[async_trait]
impl BarSource for IbBarSource {
    async fn subscribe(&mut self, ids: &[String]) -> Result<()> {
        self.generation = None;
        ensure!(
            !ids.is_empty() && ids.len() <= 3,
            "IB source supports 1..=3 instruments"
        );
        if self.manager.is_none() {
            let (plans, rx) = mpsc::channel(1);
            self.plans = Some(rx);
            let mut hooks = Hooks {
                ids: ids.to_vec(),
                delayed: self.delayed,
                pacer: self.pacer.clone(),
                plans,
                tasks: JoinSet::new(),
                disconnected: None,
                waiting: None,
            };
            let manager = ConnectionManager::new(self.config.clone(), IbTransport)?;
            self.manager = Some(tokio::spawn(async move { manager.run(&mut hooks).await }));
        }
        let rx = self.plans.as_mut().context("no IB session")?;
        let generation = timeout(Duration::from_secs(2), rx.recv())
            .await
            .context("IB connection/subscription pending")?;
        let Some(generation) = generation else {
            if let Some(manager) = self.manager.take() {
                manager.await??;
            }
            bail!("IB connection manager stopped");
        };
        self.generation = Some(generation);
        Ok(())
    }
    async fn backfill(&mut self, id: &str, from: i64, to: i64) -> Result<Vec<Bar>> {
        let generation = self.generation.as_mut().context("no verified IB session")?;
        let history = IbHistory {
            peer: generation.peer.clone(),
            pacer: self.pacer.clone(),
        };
        let cutoff = if self.delayed {
            to.min(now_ns() - DELAY_NS)
        } else {
            to
        };
        tokio::select! {
            biased;
            _ = generation.disconnected.changed() => bail!("IB session lost during historical recovery"),
            data = backfill_range(&history, id, from, cutoff) => {
                let bars = data?;
                tracing::info!(instrument=id, from_exclusive=from, to_inclusive=cutoff, bars=bars.len(), "IB historical recovery");
                Ok(bars)
            }
        }
    }
    async fn next_bar(&mut self) -> Result<Option<Bar>> {
        let gen_ = self
            .generation
            .as_mut()
            .context("no IB session generation")?;
        if let Some(done) = gen_.recovered.take() {
            done.send(())
                .map_err(|_| anyhow!("IB session lost during backfill"))?;
        }
        let item = tokio::select! {
            biased;
            _ = gen_.disconnected.changed() => bail!("IB session lost; repair from durable watermarks"),
            item = gen_.bars.recv() => item,
        };
        match item {
            Some(item) => item.map(Some),
            None => bail!("IB session invalidated; resubscribe and repair from durable watermarks"),
        }
    }
    fn status(&self) -> SourceStatus {
        SourceStatus {
            connected: self.generation.is_some(),
            mode: if self.delayed {
                "ib-delayed"
            } else {
                "ib-realtime"
            }
            .into(),
            detail: match self.config.account_mode {
                IbAccountMode::Paper => "paper; one-minute TRADES",
                IbAccountMode::Live => "live; one-minute TRADES",
            }
            .into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::Mutex as StdMutex;

    fn input(start_minute: i64, close: &str) -> MinuteBar {
        MinuteBar {
            instrument: "SPY.ARCA".into(),
            ts_ns: (start_minute + 1) * MINUTE,
            open: "123.1".into(),
            high: "124".into(),
            low: "122.88".into(),
            close: close.into(),
            volume: "10.125".into(),
        }
    }
    fn bar(start: i64) -> Bar {
        collector_bar(input(start, "123.98"))
    }
    #[test]
    fn updates_finalize_once_after_snapshot_end_in_decimal() {
        let mut current = None;
        let msg = |t, v| StockMinuteUpdate::Update(input(t, v));
        assert_eq!(market_update(&mut current, msg(0, "123.1")).unwrap(), None);
        assert_eq!(
            market_update(&mut current, StockMinuteUpdate::SnapshotEnd).unwrap(),
            None
        );
        assert_eq!(market_update(&mut current, msg(0, "123.98")).unwrap(), None);
        let complete = market_update(&mut current, msg(1, "124")).unwrap().unwrap();
        assert_eq!(complete, bar(0));
        assert_eq!(
            (
                complete.ts_ns,
                complete.close.as_str(),
                complete.volume.as_str()
            ),
            (MINUTE, "123.98", "10.125")
        );
        assert!(market_update(&mut current, msg(0, "123.98")).is_err());
    }

    #[derive(Default)]
    struct OverlappingHistory(StdMutex<Vec<(i64, i64)>>);
    #[async_trait]
    impl History for OverlappingHistory {
        async fn fetch(&self, _: &str, from: i64, to: i64) -> Result<Vec<Bar>> {
            self.0.lock().unwrap().push((from, to));
            // HMDS may return out-of-range bars and repeat boundary bars.
            let mut rows = Vec::new();
            for i in (from / MINUTE - 1)..=(to / MINUTE) {
                rows.extend([bar(i), bar(i)]);
            }
            rows.reverse();
            Ok(rows)
        }
    }
    #[tokio::test]
    async fn resumed_watermark_chunks_deduplicate_without_a_gap() {
        let history = OverlappingHistory::default();
        let durable = 2 * MINUTE;
        let end = durable + 2 * CHUNK + MINUTE;
        let rows = backfill_range(&history, "SPY.ARCA", durable, end)
            .await
            .unwrap();
        assert_eq!(
            rows.iter().map(|b| b.ts_ns).collect::<Vec<_>>(),
            ((durable / MINUTE + 1)..=end / MINUTE)
                .map(|t| t * MINUTE)
                .collect::<Vec<_>>()
        );
        assert_eq!(
            *history.0.lock().unwrap(),
            vec![
                (durable, durable + CHUNK),
                (durable + CHUNK, durable + 2 * CHUNK),
                (durable + 2 * CHUNK, end)
            ]
        );
        let mut batch = Batch::new();
        insert_bar(&mut batch, bar(3), durable, end).unwrap();
        let mut conflict = bar(3);
        conflict.close = "0.01".into();
        assert!(insert_bar(&mut batch, conflict, durable, end).is_err());
    }
    fn notice(code: i32, pacing: bool) -> StockMinuteError {
        StockMinuteError::Notice {
            code,
            pacing,
            no_data: false,
        }
    }
    #[tokio::test(start_paused = true)]
    async fn pacing_retries_back_off_across_instruments_and_cap_attempts() {
        let pacer = Pacer::new();
        let started = Instant::now();
        let times = StdMutex::new(Vec::new());
        let retry = || {
            let mut calls = times.lock().unwrap();
            calls.push(started.elapsed().as_secs());
            std::future::ready(if calls.len() <= 2 {
                Err(notice(162, true))
            } else {
                Ok(7)
            })
        };
        assert_eq!(paced(&pacer, retry).await.unwrap(), 7);
        assert_eq!(*times.lock().unwrap(), vec![0, 16, 48]);
        let sibling = pacer.clone();
        assert!(
            paced(&sibling, || async { Err::<(), _>(notice(354, false)) })
                .await
                .is_err()
        );
        assert_eq!(started.elapsed().as_secs(), 64);
        let mut attempts = 0;
        assert!(
            paced(&pacer, || {
                attempts += 1;
                std::future::ready(Err::<(), _>(notice(420, true)))
            })
            .await
            .is_err()
        );
        assert_eq!(attempts, 4);
    }
}
