//! One scanner task per active IB session. Its subscriptions share the
//! verified peer, but have a separate limit and never call the L1 allocator.
use super::*;
use crate::radar::{config::Scanner, scanner::TTL_MS};
use finance_ib::market::{ScannerCode, ScannerStream};

async fn paused(stop: &mut watch::Receiver<bool>, interval: Duration) -> bool {
    if *stop.borrow() {
        return true;
    }
    tokio::select! {
        biased;
        _=stop.changed()=>true,
        _=sleep(interval)=>false,
    }
}

fn cooldown(notices: &watch::Receiver<Option<Instant>>) -> Option<Duration> {
    notices
        .borrow()
        .and_then(|t| Duration::from_secs(60).checked_sub(t.elapsed()))
        .filter(|d| !d.is_zero())
}

async fn listen(
    stream: &mut ScannerStream,
    day: NaiveDate,
    code: ScannerCode,
    tx: &Sender,
    stop: &mut watch::Receiver<bool>,
) -> Result<()> {
    loop {
        if *stop.borrow() {
            return Ok(());
        }
        let rows = tokio::select! {
            biased;
            _=stop.changed()=>return Ok(()),
            result=tokio::time::timeout(Duration::from_millis(u64::from(TTL_MS)),stream.batch())=>
                result.map_err(|_|MarketError::Timeout)??,
        };
        let at = option_market_time(Utc::now())?;
        if day != at.date() {
            return Ok(());
        }
        let ms = at.num_seconds_from_midnight() * 1000 + at.nanosecond() / 1_000_000;
        if tx.send(Event::Rankings(day, code, ms, rows)).await.is_err() {
            return Ok(());
        }
    }
}

fn failure(error: &MarketError) -> BoardState {
    match error {
        MarketError::Pacing => BoardState::Paced,
        MarketError::NotEntitled | MarketError::InvalidRequest => BoardState::Refused,
        MarketError::Timeout => BoardState::Stale,
        _ => BoardState::Offline,
    }
}

async fn board(
    market: Arc<PaperMarket>,
    day: NaiveDate,
    code: ScannerCode,
    rows: u16,
    tx: Sender,
    mut stop: watch::Receiver<bool>,
    delay: Duration,
) -> Result<()> {
    if paused(&mut stop, delay).await {
        return Ok(());
    }
    let notices = market.pacing_notices();
    loop {
        if *stop.borrow() || tx.is_closed() {
            return Ok(());
        }
        if let Some(remaining) = cooldown(&notices) {
            let _ = tx.send(Event::Board(day, code, BoardState::Paced)).await;
            if paused(&mut stop, remaining).await {
                return Ok(());
            }
            continue;
        }
        let _ = tx
            .send(Event::Board(day, code, BoardState::Connecting))
            .await;
        // Never cancel the creation future mid-write. A failed cancel cannot
        // safely return a scanner seat, so it closes this peer.
        let mut stream = market.radar_scanner(code, rows).await?;
        let result = listen(&mut stream, day, code, &tx, &mut stop).await;
        stream.cancel().await?;
        let Err(e) = result else { return Ok(()) };
        if fatal(&e) || matches!(e, MarketError::Disconnected) {
            return Err(e);
        }
        let state = failure(&e);
        let _ = tx.send(Event::Board(day, code, state)).await;
        if state == BoardState::Refused || paused(&mut stop, Duration::from_secs(60)).await {
            return Ok(());
        }
    }
}

pub(super) async fn run(
    market: Arc<PaperMarket>,
    day: NaiveDate,
    scan: Scanner,
    tx: Sender,
    mut stop: watch::Receiver<bool>,
) -> Result<()> {
    let notices = market.pacing_notices();
    let supported = loop {
        if *stop.borrow() || tx.is_closed() {
            return Ok(());
        }
        if let Some(remaining) = cooldown(&notices) {
            for code in &scan.codes {
                let _ = tx.send(Event::Board(day, *code, BoardState::Paced)).await;
            }
            if paused(&mut stop, remaining).await {
                return Ok(());
            }
            continue;
        }
        match market.scanner_codes(&scan.codes).await {
            Ok(codes) => break codes,
            Err(e) if fatal(&e) || matches!(e, MarketError::Disconnected) => return Err(e),
            Err(e) => {
                for c in &scan.codes {
                    let _ = tx.send(Event::Board(day, *c, failure(&e))).await;
                }
                if paused(&mut stop, Duration::from_secs(60)).await {
                    return Ok(());
                }
            }
        }
    };
    let mut tasks = JoinSet::new();
    for (index, code) in scan.codes.into_iter().enumerate() {
        if !supported.contains(&code) {
            let _ = tx
                .send(Event::Board(day, code, BoardState::Unsupported))
                .await;
            continue;
        }
        tasks.spawn(board(
            market.clone(),
            day,
            code,
            scan.rows,
            tx.clone(),
            stop.clone(),
            Duration::from_millis(300 * index as u64),
        ));
    }
    while let Some(done) = tasks.join_next().await {
        done.map_err(|_| MarketError::Transport)??;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    #[tokio::test(start_paused = true)]
    async fn global_pacing_before_catalog_and_board_requests_is_interruptible() {
        let (pace, notices) = watch::channel(None);
        assert!(cooldown(&notices).is_none());
        pace.send_replace(Some(Instant::now()));
        tokio::time::advance(Duration::from_secs(42)).await;
        let remaining = cooldown(&notices).unwrap();
        assert_eq!(remaining, Duration::from_secs(18));
        let (stop, mut rx) = watch::channel(false);
        stop.send_replace(true);
        assert!(paused(&mut rx, remaining).await);
        tokio::time::advance(remaining).await;
        assert!(cooldown(&notices).is_none());
    }
}
