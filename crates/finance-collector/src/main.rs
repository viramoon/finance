use anyhow::{Context, Result, bail, ensure};
use axum::{Json, Router, routing::get};
use finance_collector::{
    config::Settings,
    health::{HealthState, Progress, atomic_json, ready, status},
    source::{Bar, BarSource, ReplaySource, SourceStatus, now_ns},
    store::Store,
};
use std::{
    env, fs,
    path::{Path, PathBuf},
    sync::{Arc, RwLock},
    time::Duration,
};
use tokio::{
    sync::watch,
    time::{Instant, MissedTickBehavior, interval, timeout_at},
};

fn replay_origin(state: &Path) -> Result<i64> {
    let path = state.join("replay-origin.json");
    match fs::read(&path) {
        Ok(bytes) => Ok(serde_json::from_slice(&bytes)?),
        Err(e) if e.kind() == std::io::ErrorKind::NotFound => {
            let start = now_ns();
            atomic_json(&path, &start)?;
            Ok(start)
        }
        Err(e) => Err(e.into()),
    }
}
fn make_source(cfg: &Settings, state: &Path) -> Result<(Box<dyn BarSource>, i64)> {
    if matches!(cfg.source.as_str(), "ib" | "ib-delayed") {
        ensure!(
            cfg.bar_spec == "1-MINUTE-LAST",
            "IB source supports only 1-MINUTE-LAST"
        );
        let delayed = cfg.source == "ib-delayed";
        let horizon = if delayed { 22 } else { 2 };
        return Ok((
            Box::new(finance_collector::ib::IbBarSource::new(delayed)?),
            now_ns() - horizon * 60_000_000_000,
        ));
    }
    ensure!(
        cfg.source == "replay",
        "unsupported collector source '{}'",
        cfg.source
    );
    let replay = cfg.replay.as_ref().context("missing replay settings")?;
    let origin = replay_origin(state)?;
    Ok((
        Box::new(ReplaySource::new(
            &replay.fixture,
            origin,
            replay.interval_ms,
            replay.limit,
        )?),
        origin - 1,
    ))
}
#[derive(Debug)]
struct CatalogWrite;

impl std::fmt::Display for CatalogWrite {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("catalog write was not acknowledged")
    }
}

async fn flush(store: &mut Store, bars: &mut Vec<Bar>, health: &HealthState) -> Result<()> {
    store.flush(bars).await.context(CatalogWrite)?;
    let mut p = health.live.write().expect("progress lock");
    p.marks = store.marks.clone();
    p.buffered = 0;
    Ok(())
}
struct Collector<'a> {
    cfg: &'a Settings,
    health: HealthState,
    store: Store,
    source: Box<dyn BarSource>,
    initial_from: i64,
}
impl Collector<'_> {
    async fn session(&mut self, stop: &mut watch::Receiver<bool>) -> Result<()> {
        tokio::select! {
            _ = stop.changed() => return Ok(()),
            result = self.source.subscribe(&self.cfg.instruments) => result?,
        }
        // Subscribe BEFORE choosing cutoff so the streaming source queues simultaneous arrivals.
        let cutoff = now_ns();
        self.health
            .live
            .write()
            .expect("progress lock")
            .subscribed(self.source.status(), cutoff);
        for instrument in &self.cfg.instruments {
            let mut from = self
                .store
                .marks
                .get(instrument)
                .copied()
                .unwrap_or(self.initial_from);
            while from < cutoff {
                if *stop.borrow() {
                    return Ok(());
                }
                let to = cutoff.min(
                    from.saturating_add(i64::from(self.cfg.history_chunk_seconds) * 1_000_000_000),
                );
                let mut bars = tokio::select! {
                    _=stop.changed()=>return Ok(()),
                    result=self.source.backfill(instrument,from,to)=>result?,
                };
                ensure!(
                    bars.iter()
                        .all(|b| b.instrument == *instrument && b.ts_ns > from && b.ts_ns <= to),
                    "source returned bars outside requested range"
                );
                flush(&mut self.store, &mut bars, &self.health).await?;
                from = to;
            }
        }
        self.health.go_live();
        let mut timer = interval(Duration::from_millis(self.cfg.flush_ms.into()));
        timer.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut bars = Vec::new();
        let mut exhausted = false;
        loop {
            if *stop.borrow() {
                break;
            }
            tokio::select! {
                _=stop.changed()=>break,
                _=timer.tick()=>flush(&mut self.store,&mut bars,&self.health).await?,
                result=self.source.next_bar(),if !exhausted=>{
                    match result {
                        Ok(Some(bar))=>{
                            bars.push(bar);
                            self.health.live.write().expect("progress lock").buffered=bars.len();
                            if bars.len()>=4096 {flush(&mut self.store,&mut bars,&self.health).await?;}
                        }
                        Ok(None)=>{exhausted=true;flush(&mut self.store,&mut bars,&self.health).await?;}
                        Err(e)=>{
                            self.health.live.write().expect("progress lock").recovering();
                            flush(&mut self.store,&mut bars,&self.health).await?;
                            return Err(e);
                        }
                    }
                }
            }
        }
        flush(&mut self.store, &mut bars, &self.health).await
    }
    async fn run(mut self, mut stop: watch::Receiver<bool>) -> Result<()> {
        while !*stop.borrow() {
            self.health
                .live
                .write()
                .expect("progress lock")
                .recovering();
            if let Err(e) = self.session(&mut stop).await {
                // A new subscription cannot repair an interrupted writer protocol.
                if e.is::<CatalogWrite>()
                    || matches!(
                        e.downcast_ref::<finance_ib::Error>(),
                        Some(finance_ib::Error::UnsafeAccount | finance_ib::Error::WritableApi)
                    )
                {
                    return Err(e);
                }
                eprintln!("collector recovery: {e:#}");
                let mut progress = self.health.live.write().expect("progress lock");
                progress.source.connected = false;
                progress.recovering();
            }
            if !*stop.borrow() {
                tokio::select! {_=stop.changed()=>{},_=tokio::time::sleep(Duration::from_secs(1))=>{}}
            }
        }
        Ok(())
    }
}
#[tokio::main]
async fn main() -> Result<()> {
    tracing_subscriber::fmt()
        .json()
        .with_writer(std::io::stderr)
        .init();
    let cfg = Settings::load()?;
    let data = env::var_os("FERTILE_DATA_ROOT")
        .map(PathBuf::from)
        .unwrap_or_else(|| "/home/box/fertile/data".into());
    ensure!(data.is_absolute(), "data root must be absolute");
    ensure!(
        fs::metadata(&data).is_ok_and(|m| m.is_dir()),
        "data root must be an existing mounted directory: {}",
        data.display()
    );
    let state = data.join("finance-state/collector");
    let catalog = cfg.catalog(&data);
    fs::create_dir_all(&state)?;
    // The process owns status.json from before the writer handshake until
    // after the writer has exited. The writer's own locks cover less time.
    let owner = fs::File::open(&state)?;
    owner.try_lock().context("collector state already in use")?;
    fs::create_dir_all(&catalog)?;
    let health = HealthState {
        instruments: cfg.instruments.clone().into(),
        max_age_seconds: cfg.max_age_seconds,
        live: Arc::new(RwLock::new(Progress {
            source: SourceStatus {
                connected: false,
                mode: cfg.source.clone(),
                detail: "starting".into(),
            },
            phase: "starting",
            marks: Default::default(),
            writable: false,
            buffered: 0,
            heartbeat: Default::default(),
        })),
        publish_now: Default::default(),
    };
    let status_file = state.join("status.json");
    health.publish(&status_file)?;
    let result = run(&cfg, &state, catalog, &health, status_file.clone()).await;
    {
        let mut progress = health.live.write().expect("progress lock");
        progress.phase = if result.is_ok() {
            "stopped"
        } else {
            "degraded"
        };
        progress.source.connected = false;
        progress.writable = false;
    }
    if let Err(error) = health.publish(&status_file) {
        result.context(format!("cannot publish terminal status: {error:#}"))?;
        return Err(error);
    }
    result
}

async fn run(
    cfg: &Settings,
    state: &Path,
    catalog: PathBuf,
    health: &HealthState,
    heartbeat_path: PathBuf,
) -> Result<()> {
    let mut term = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::terminate())?;
    let mut interrupt = tokio::signal::unix::signal(tokio::signal::unix::SignalKind::interrupt())?;
    let signal = async {
        tokio::select! { _ = term.recv() => {}, _ = interrupt.recv() => {} }
    };
    tokio::pin!(signal);
    let writer_timeout = Duration::from_secs(cfg.writer_timeout_seconds.into());
    let (store, writer) = tokio::select! {
        // No source or pending writes until the initial watermark handshake.
        _ = &mut signal => return Ok(()),
        result = Store::start(&catalog, state, &cfg.bar_spec, &cfg.source, writer_timeout) =>
            result.context("open collector store")?,
    };
    health.live.write().expect("progress lock").marks = store.marks.clone();
    let (source, initial_from) = make_source(cfg, state)?;
    let app = Router::new()
        .route(
            "/healthz/live",
            get(|| async { Json(serde_json::json!({"status":"ok"})) }),
        )
        .route("/healthz/ready", get(ready))
        .route("/status", get(status))
        .with_state(health.clone());
    let listener = tokio::net::TcpListener::bind(cfg.bind).await?;
    let (shutdown, stop) = watch::channel(false);
    let mut listener_stop = stop.clone();
    let mut server = tokio::spawn(async move {
        axum::serve(listener, app)
            .with_graceful_shutdown(async move {
                let _ = listener_stop.changed().await;
            })
            .await
    });
    let mut heartbeat_stop = stop.clone();
    let heartbeat_state = health.clone();
    let mut heartbeat = tokio::spawn(async move {
        let mut timer = interval(Duration::from_secs(1));
        loop {
            tokio::select! {
                _=heartbeat_stop.changed()=>break,
                _=timer.tick()=>{},
                _=heartbeat_state.publish_now.notified()=>timer.reset(),
            }
            let writable = tempfile::NamedTempFile::new_in(&catalog).is_ok();
            heartbeat_state
                .live
                .write()
                .expect("progress lock")
                .writable = writable;
            heartbeat_state.publish(&heartbeat_path)?;
        }
        Ok::<_, anyhow::Error>(())
    });
    let collector = Collector {
        cfg,
        health: health.clone(),
        store,
        source,
        initial_from,
    };
    let mut task = Box::pin(writer.supervise(collector.run(stop)));
    let completed = tokio::select! {
        _ = signal => None,
        result = &mut task => Some(result),
        result = &mut server => Some(result.context("health server task")
            .and_then(|r| r.context("serve collector health"))
            .and_then(|_| Err(anyhow::anyhow!("health server stopped")))),
        result = &mut heartbeat => { result??; bail!("collector heartbeat stopped"); }
    };
    shutdown.send_replace(true);
    let deadline = Instant::now() + Duration::from_secs(cfg.shutdown_seconds.into());
    // Finish the last in-flight file sync before publishing a terminal state.
    heartbeat.await??;
    match completed {
        Some(result) => return result,
        None => timeout_at(deadline, task)
            .await
            .context("collector shutdown timed out")??,
    }
    timeout_at(deadline, server)
        .await
        .context("health server shutdown timed out")???;
    Ok(())
}
