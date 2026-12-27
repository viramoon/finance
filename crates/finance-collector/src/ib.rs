//! Compatibility boundary for the retired stock collector (ADR-0298).
use crate::source::{Bar, BarSource, SourceStatus};
use anyhow::{Result, bail};
use async_trait::async_trait;

pub(crate) const DISABLED: &str = "disabled collector source: IBKR equity collection is retired. Use replay here or authorized Databento EQUS via serve-radar.";

/// Preserve the former constructor and trait for downstream callers. No live adapter is installed.
pub struct IbBarSource {
    _private: (),
}

impl IbBarSource {
    pub fn new(_delayed: bool) -> Result<Self> {
        bail!(DISABLED)
    }
}

#[async_trait]
impl BarSource for IbBarSource {
    async fn subscribe(&mut self, _: &[String]) -> Result<()> {
        bail!(DISABLED)
    }
    async fn backfill(&mut self, _: &str, _: i64, _: i64) -> Result<Vec<Bar>> {
        bail!(DISABLED)
    }
    async fn next_bar(&mut self) -> Result<Option<Bar>> {
        bail!(DISABLED)
    }
    fn status(&self) -> SourceStatus {
        SourceStatus {
            connected: false,
            mode: "disabled".into(),
            detail: DISABLED.into(),
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use anyhow::{Context, ensure};
    use finance_ib::historical::{MinuteBar, StockMinuteError, StockMinuteUpdate};
    use std::{
        collections::BTreeMap,
        sync::{Arc, Mutex as StdMutex},
        time::Duration,
    };
    use tokio::{
        sync::Mutex,
        time::{Instant, sleep_until, timeout},
    };

    // Historical wire and watermark fixtures. No Gateway or live subscriptions.
    const MINUTE: i64 = 60_000_000_000;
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
    async fn backfill_range(
        history: &impl History,
        id: &str,
        from: i64,
        to: i64,
    ) -> Result<Vec<Bar>> {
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
