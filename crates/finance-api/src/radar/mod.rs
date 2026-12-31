//! Opt-in, private, read-only market radar.
pub(crate) mod alerts;
mod config;
pub(crate) mod coverage;
mod ib;
pub(crate) mod interest;
mod managed;
mod mini;
mod minute_sync;
mod model;
mod option_terms;
pub(crate) mod options;
mod paper;
pub use paper::paper_index;
mod quote_stream;
mod review;
mod scanner;
mod session;
mod state;
mod store;
mod tape;
mod theta;
pub(crate) mod watermarks;
pub use config::Config;
pub(crate) use model::{RadarFocus, RadarScope};
pub use state::trial::evidence;

#[cfg(test)]
pub(crate) use finance_ib::market::REFERENCE_INDEX_ROOTS;

pub(crate) fn is_reference_index(symbol: &str) -> bool {
    finance_ib::market::index_venue(symbol).is_some()
}

use crate::{
    ApiError, ErrorBody,
    market_options::{MarketReadSources, ReadSources, invalid, parse, unavailable},
};
use axum::{
    Extension, Json,
    extract::{Query, rejection::QueryRejection},
};
use chrono::Utc;
use finance_collector::radar::valid_root;
use finance_ib::{ConnectionManager, IbConfig, IbTransport};
use model::*;
use session::Clock;
use state::State;
use std::{error::Error, path::PathBuf, sync::Arc, time::Duration};
use store::{Archive, Journal};
use tokio::{
    sync::{mpsc, oneshot, watch},
    time::{sleep, timeout},
};

pub struct Handle {
    options: options::Reader,
    config: Arc<Config>,
    interest: interest::Interest,
    alerts: Option<Arc<std::sync::Mutex<Journal>>>,
    tx: Sender,
}

impl Handle {
    pub(crate) fn reader_context(&self) -> watermarks::RadarReaderContext {
        watermarks::RadarReaderContext {
            root: self.options.root.clone(),
            limit: self.options.limit.clone(),
            config: self.config.clone(),
        }
    }
}

/// Called only from the blocking SQLite owners. Retain the same command
/// across lock contention with a roster refresh or an archive release.
/// An exclusive lock must not prevent bounded process shutdown.
fn retry_busy<T>(
    stop: &watch::Receiver<bool>,
    mut work: impl FnMut() -> anyhow::Result<T>,
) -> anyhow::Result<T> {
    let mut stopping = None;
    loop {
        match work() {
            Err(error)
                if error.downcast_ref::<rusqlite::Error>().is_some_and(|e| {
                    matches!(
                        e.sqlite_error_code(),
                        Some(
                            rusqlite::ErrorCode::DatabaseBusy | rusqlite::ErrorCode::DatabaseLocked
                        )
                    )
                }) =>
            {
                if (*stop.borrow() || stop.has_changed().is_err())
                    && stopping
                        .get_or_insert_with(std::time::Instant::now)
                        .elapsed()
                        >= Duration::from_secs(10)
                {
                    return Err(error);
                }
                std::thread::sleep(Duration::from_millis(75));
            }
            result => return result,
        }
    }
}
pub struct Owner {
    lease: std::fs::File,
    root: PathBuf,
    cfg: Arc<Config>,
    manager: Option<ConnectionManager<IbTransport>>,
    tx: Sender,
    rx: mpsc::Receiver<Event>,
    journal: Journal,
    minute_store: Option<minute_sync::Store>,
    tape_store: Option<tape::Store>,
}
impl Owner {
    fn manager(
        cfg: &Config,
        load: impl FnOnce() -> finance_ib::Result<IbConfig>,
    ) -> Result<Option<ConnectionManager<IbTransport>>, Box<dyn Error>> {
        cfg.validate()?;
        if let Some(b) = &cfg.ib {
            let mut settings = load()?;
            if [
                settings.probe_client_id,
                settings.collector_client_id,
                settings.trader_client_id,
            ]
            .contains(&b.client_id)
            {
                return Err("radar requires a dedicated IB client ID".into());
            }
            settings.probe_client_id = b.client_id;
            Ok(Some(ConnectionManager::new(settings, IbTransport)?))
        } else {
            Ok(None)
        }
    }

    /// Validate the production settings with no writer lock, database, socket
    /// or market subscription. Safe while the incumbent owns the directory.
    pub fn check(
        cfg: &Config,
        root: &std::path::Path,
        load: impl FnOnce() -> finance_ib::Result<IbConfig>,
    ) -> Result<(), Box<dyn Error>> {
        Self::manager(cfg, load)?;
        if !root.is_dir() {
            return Err("market radar data root unavailable".into());
        }
        crate::read_store::private_directory(root, std::path::Path::new("market-radar"), false)?;
        minute_sync::Store::check(root, cfg)?;
        tape::Store::check(root, cfg)?;
        Ok(())
    }

    pub fn attach(
        sources: &mut MarketReadSources,
        config: Option<Config>,
        root: PathBuf,
        load: impl FnOnce() -> finance_ib::Result<IbConfig>,
    ) -> Result<Option<Self>, Box<dyn Error>> {
        let Some(cfg) = config else { return Ok(None) };
        if cfg.ib.is_some() && sources.option_lines.is_some() {
            return Err("competing IB market owners".into());
        }
        let manager = Self::manager(&cfg, load)?;
        let mut cfg = cfg.for_owner();
        // Never request retired breadth, Micro or XSP lines on a real peer.
        // Their original identifiers remain readable for historical journals.
        if cfg.ib.is_some() {
            let approved = |s: &String| {
                finance_ib::market::resident_index(s) || finance_ib::market::resident_future(s)
            };
            cfg.core.retain(approved);
            cfg.locked.retain(approved);
        }
        if let Some(theta) = &mut cfg.theta {
            theta.quote_dir = Some(root.join("market-radar"));
        }
        // Different grants use separate journals but the Terminal connection
        // and IB line budget still belong to a single owner per installation.
        let lease = crate::read_store::lock_directory(&root, std::path::Path::new("market-radar"))
            .map_err(|_| "market radar requires an available, user-owned 0700 directory and a single writer")?;
        let journal = Journal::open(&root, &cfg)?;
        let minute_store = minute_sync::Store::open(&root, Arc::new(cfg.clone()))?;
        let tape_store = tape::Store::open(&root, &cfg)?;
        let (tx, rx) = mpsc::channel(1024);
        sources.radar = Some(Handle {
            options: options::Reader::new(root.clone()),
            tx: tx.clone(),
            config: Arc::new(cfg.clone()),
            interest: Default::default(),
            alerts: cfg
                .theta
                .as_ref()
                .map(|_| Journal::reader(&root, &cfg))
                .transpose()?
                .map(|reader| Arc::new(std::sync::Mutex::new(reader))),
        });
        Ok(Some(Self {
            lease,
            root,
            cfg: Arc::new(cfg),
            manager,
            tx,
            rx,
            journal,
            minute_store,
            tape_store,
        }))
    }
    pub async fn run(self, mut stop: watch::Receiver<bool>) {
        let Self {
            lease: _lease,
            root,
            cfg,
            manager,
            tx,
            mut rx,
            journal,
            minute_store,
            tape_store,
        } = self;
        let (targets, plans) = watch::channel(Targets::default());
        let (zero, expiring) = watch::channel(Arc::default());
        let config = cfg.clone();
        let mut worker = tokio::task::spawn_blocking(move || -> anyhow::Result<()> {
            let now = Clock::at(Utc::now(), &config);
            let mut state = State::new(now, config.clone(), journal, targets, zero)?;
            while let Some(event) = rx.blocking_recv() {
                let now = Clock::at(Utc::now(), &config);
                if now.day != state.day {
                    state = state.roll(now)?;
                }
                let stop = matches!(event, Event::Stop);
                state.handle(now, event)?;
                if stop {
                    break;
                }
            }
            state.flush()
        });
        let (done, shutdown) = watch::channel(false);
        let (mut queue, mut minute_task) = minute_store
            .map(|s| minute_sync::Queue::start(s, shutdown.clone()))
            .unzip();
        let broker = manager.map(|m| {
            tokio::spawn(ib::run(
                m,
                cfg.clone(),
                tx.clone(),
                plans,
                shutdown.clone(),
                queue.clone(),
            ))
        });
        let stream = cfg.theta_stream().map(|_| match tape_store {
            Some(store) => tokio::spawn(theta::record(
                cfg.clone(),
                tx.clone(),
                expiring,
                shutdown,
                store,
            )),
            None => tokio::spawn(theta::stream(cfg.clone(), tx.clone(), expiring, shutdown)),
        });
        let dates = cfg
            .theta_stream()
            .map(|_| tokio::spawn(theta::expirations(cfg.clone(), tx.clone())));
        let held = cfg
            .ib
            .as_ref()
            .filter(|b| !cfg.references_only && b.protect_positions)
            .map(|_| tokio::spawn(protected_symbols(root.clone(), cfg.clone(), tx.clone())));
        let archives = cfg
            .local
            .as_ref()
            .filter(|_| !cfg.references_only || cfg.ib.is_none())
            .map(|_| tokio::spawn(load_archive(root, cfg.clone(), tx.clone())));
        let mut tick = tokio::time::interval(Duration::from_secs(2));
        tick.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Skip);
        let failed = loop {
            tokio::select! {
                _=&mut worker=>break true,
                _=stop.changed()=>break false,
                _=tick.tick()=>{
                    let _=tx.try_send(Event::Tick);
                    if let Some(sync)=&queue {
                        if sync.tx.is_closed() {
                            eprintln!("Market history paused: minute store unavailable");
                            queue=None;
                        } else {
                            sync.offer(minute_sync::Command::Poll);
                        }
                    }
                }
            }
        };
        done.send_replace(true);
        for task in [dates, archives, held].into_iter().flatten() {
            task.abort();
        }
        for task in [stream, broker].into_iter().flatten() {
            let _ = task.await;
        }
        drop(queue);
        if let Some(task) = minute_task.take()
            && !matches!(task.await, Ok(Ok(())))
        {
            eprintln!("Market history writer stopped before a clean shutdown");
        }
        if !failed {
            let _ = tx.send(Event::Stop).await;
            if matches!(worker.await, Ok(Ok(()))) {
                return;
            }
        }
        eprintln!("Market radar stopped: local projection unavailable");
    }
}

async fn load_archive(root: PathBuf, cfg: Arc<Config>, tx: Sender) {
    let mut last = None;
    loop {
        let now = Clock::at(Utc::now(), &cfg);
        let key = (
            now.day,
            if now.minute() < 570 || now.after() {
                now.minute() / 15
            } else {
                38
            },
            now.after(),
        );
        if last != Some(key) {
            let dir = root.clone();
            let archive = tokio::task::spawn_blocking(move || Archive::load(&dir, now))
                .await
                .ok()
                .and_then(Result::ok);
            if archive.is_some() {
                last = Some(key);
            }
            if tx.send(Event::Archive(now.day, archive)).await.is_err() {
                return;
            }
        }
        sleep(Duration::from_secs(30)).await;
    }
}
#[utoipa::path(
    get,path="/api/v1/market/radar",params(RadarQuery),
    responses((status=200,body=RadarResponse),(status=400,body=ErrorBody),(status=503,body=ErrorBody))
)]
pub(crate) async fn market_radar(
    Extension(sources): ReadSources,
    query: Result<Query<RadarQuery>, QueryRejection>,
) -> Result<Json<RadarResponse>, ApiError> {
    let q = parse(query)?;
    if q.symbol.as_ref().is_some_and(|s| !valid_root(s))
        || q.offset.unwrap_or(0) > 100000
        || !(1..=100).contains(&q.limit.unwrap_or(50))
    {
        return Err(invalid());
    }
    let handle = sources.radar.as_ref().ok_or_else(unavailable)?;
    let (reply, rx) = oneshot::channel();
    handle
        .tx
        .try_send(Event::Read(q, reply))
        .map_err(|_| unavailable())?;
    let result = timeout(Duration::from_secs(4), rx)
        .await
        .map_err(|_| unavailable())?
        .map_err(|_| unavailable())?;
    Ok(Json(result))
}

#[cfg(test)]
mod tests;

// The verified IB transport permits market data only. Accept roots, never
// sensitive position records, from a user-maintained local list.
async fn protected_symbols(root: PathBuf, cfg: Arc<Config>, tx: Sender) {
    loop {
        let now = Clock::at(Utc::now(), &cfg);
        let dir = root.clone();
        let roots = tokio::task::spawn_blocking(move || store::protected(&dir))
            .await
            .ok()
            .and_then(Result::ok);
        if tx.send(Event::Held(now.day, roots)).await.is_err() {
            break;
        }
        sleep(Duration::from_secs(30)).await;
    }
}
