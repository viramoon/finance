//! A single local Theta Terminal connection. The optional full tape writer
//! drains independently from the short-lived alert projection.
use super::tape::{Channel, Edge, Store};
use super::{
    Config,
    model::*,
    session::{Clock, expires},
};
use anyhow::{Result, ensure};
use chrono::{NaiveDate, Utc};
use finance_collector::radar::{
    flow::{Batch, FlowRules, FrameState, Tape},
    positive_price, valid_root,
};
use finance_ib::observations::{Facts, Outcome, Source, emit};
use futures_util::{SinkExt, StreamExt};
use http_body_util::{BodyExt, Empty, Limited};
use hyper::{Request, body::Bytes};
use hyper_util::{client::legacy::Client, rt::TokioExecutor};
use serde::Deserialize;
use std::{sync::Arc, time::Duration};
use tokio::{
    sync::watch,
    time::{Instant, MissedTickBehavior, interval, sleep, timeout},
};
use tokio_tungstenite::{
    connect_async_with_config,
    tungstenite::{Message, protocol::WebSocketConfig},
};

pub(super) async fn csv(port: u16, uri: &str, max: usize) -> Result<Bytes> {
    let started = std::time::Instant::now();
    let mut status = None;
    let result = timeout(Duration::from_secs(45), async {
        let client = Client::builder(TokioExecutor::new()).build_http::<Empty<Bytes>>();
        let request = Request::get(format!("http://127.0.0.1:{port}{uri}"))
            .header("Connection", "close")
            .body(Empty::<Bytes>::new())?;
        let response = client.request(request).await?;
        status = Some(response.status().as_u16());
        if response.status().as_u16() == 472 && uri.starts_with("/v3/option/history/open_interest?")
        {
            return Ok(Bytes::new());
        }
        ensure!(response.status().is_success(), "terminal rejected request");
        let body = Limited::new(response.into_body(), max)
            .collect()
            .await
            .map_err(|_| anyhow::anyhow!("invalid terminal response"))?
            .to_bytes();

        Ok(body)
    })
    .await;
    let outcome = match (&result, status) {
        (Err(_), _) => Outcome::Timeout,
        (_, Some(401 | 402 | 403 | 471)) => Outcome::Permission,
        (_, Some(404 | 472)) => Outcome::NotFound,
        (_, Some(429)) => Outcome::RateLimit,
        (_, Some(500..)) => Outcome::Service,
        (_, Some(400..)) => Outcome::Rejected,
        (Ok(Ok(_)), _) => Outcome::Success,
        (_, None) => Outcome::Network,
        _ => Outcome::Format,
    };
    emit(
        Source::Thetadata,
        outcome,
        Some(started),
        Facts {
            download_bytes: result
                .as_ref()
                .ok()
                .and_then(|r| r.as_ref().ok())
                .map(Bytes::len),
            ..Default::default()
        },
    );
    result?
}
pub(super) fn date(v: &str) -> Option<NaiveDate> {
    v.parse()
        .ok()
        .or_else(|| NaiveDate::parse_from_str(v, "%Y%m%d").ok())
}
#[derive(Deserialize)]
struct Expiration {
    symbol: String,
    expiration: String,
}
fn list(body: &[u8], day: NaiveDate, cfg: &Config) -> Result<Expiring> {
    let mut out = Expiring::new();
    let mut reader = csv::ReaderBuilder::new()
        .trim(csv::Trim::All)
        .from_reader(body);
    let mut valid = false;
    for r in reader.deserialize::<Expiration>() {
        let record = r?;
        let Some(exp) = date(&record.expiration) else {
            anyhow::bail!("invalid expiration")
        };
        if !valid_root(&record.symbol) {
            continue;
        }
        valid = true;
        if exp >= day && (exp - day).num_days() <= 10 && expires(&record.symbol, exp, day, cfg) {
            out.insert((record.symbol, exp));
        }
    }
    ensure!(valid, "no expiration records");
    Ok(out)
}
pub(super) async fn expirations(config: Arc<Config>, tx: Sender) {
    let port = config.theta.as_ref().unwrap().http_port;
    let mut last = None;
    loop {
        let now = Clock::at(Utc::now(), &config);
        let bucket = (now.day, now.minute() / 180);
        if last != Some(bucket) {
            let data = csv(
                port,
                "/v3/option/list/expirations?symbol=*&format=csv",
                128 * 1024 * 1024,
            )
            .await;
            let cfg = config.clone();
            let set = tokio::task::spawn_blocking(move || list(&data?, now.day, &cfg))
                .await
                .ok()
                .and_then(Result::ok);
            if set.is_some() {
                last = Some(bucket);
            }
            if tx.send(Event::Expirations(now.day, set)).await.is_err() {
                return;
            }
        }
        sleep(Duration::from_secs(60)).await;
    }
}
fn request(id: u32, add: bool) -> Message {
    Message::Text(
        serde_json::json!({"msg_type":"STREAM_BULK","sec_type":"OPTION",
        "req_type":"TRADE","add":add,"id":id})
        .to_string()
        .into(),
    )
}
async fn flush(tx: &Sender, day: NaiveDate, batch: &mut Batch) -> bool {
    (batch.pulses.is_empty() && batch.invalid == 0 && batch.corrections == 0 && batch.late == 0)
        || tx
            .send(Event::Trades(day, std::mem::take(batch)))
            .await
            .is_ok()
}
pub(super) async fn stream(
    cfg: Arc<Config>,
    tx: Sender,
    zero: watch::Receiver<Arc<Expiring>>,
    stop: watch::Receiver<bool>,
) {
    listen(cfg, tx, zero, stop, None).await
}
pub(super) async fn record(
    cfg: Arc<Config>,
    tx: Sender,
    zero: watch::Receiver<Arc<Expiring>>,
    stop: watch::Receiver<bool>,
    store: Store,
) {
    let (channel, writer) = Channel::start(store, stop.clone());
    listen(cfg, tx.clone(), zero, stop, Some(channel)).await;
    if !matches!(writer.await, Ok(Ok(()))) {
        let _ = tx.send(Event::Theta(FeedState::Offline)).await;
        eprintln!("Option capture stopped: private tape unavailable");
    }
}

async fn listen(
    cfg: Arc<Config>,
    tx: Sender,
    zero: watch::Receiver<Arc<Expiring>>,
    mut stop: watch::Receiver<bool>,
    mut recording: Option<Channel>,
) {
    let options = cfg.theta.as_ref().unwrap();
    let url = format!("ws://127.0.0.1:{}/v1/events", options.stream_port);
    let threshold = positive_price(&options.premium).expect("validated premium");
    let mut tape = Tape::default();
    let root = options.quote_dir.as_deref().and_then(|dir| dir.parent());
    let mut terms = root.and_then(super::option_terms::Reader::open);
    let mut checked = Instant::now();
    let mut quotes = match super::quote_stream::Stream::open(&cfg) {
        Ok(quotes) => quotes,
        Err(_) => {
            eprintln!("Private option quote service unavailable");
            None
        }
    };
    let mut id = 0u32;
    let mut attempts = 0;
    loop {
        if *stop.borrow() || tx.is_closed() {
            return;
        }
        if attempts > 0 {
            tokio::select! {
                _=stop.changed()=>return,
                _=sleep(Duration::from_secs(1<<attempts.min(6)))=>{}
            }
        }
        attempts += 1;
        tape.disconnected();
        let _ = tx.send(Event::Theta(FeedState::Connecting)).await;
        let ws_config = WebSocketConfig::default()
            .max_message_size(Some(65_536))
            .max_frame_size(Some(65_536));
        let started = std::time::Instant::now();
        let facts = Facts {
            retry: Some(attempts > 1),
            ..Default::default()
        };
        let connection = tokio::select! {
            _=stop.changed()=>return,
            v=timeout(Duration::from_secs(8),connect_async_with_config(&url,Some(ws_config),true))=>v,
        };
        let Ok(Ok((mut socket, _))) = connection else {
            emit(
                Source::Thetadata,
                if connection.is_err() {
                    Outcome::Timeout
                } else {
                    Outcome::Network
                },
                Some(started),
                facts,
            );
            let _ = tx.send(Event::Theta(FeedState::Offline)).await;
            continue;
        };
        id = id.wrapping_add(1);
        let trade_id = id;
        if let Some(q) = &mut quotes {
            q.reset();
        }
        if socket.send(request(id, true)).await.is_err() {
            emit(Source::Thetadata, Outcome::Network, Some(started), facts);
            continue;
        }
        let mut now = Clock::at(Utc::now(), &cfg);
        let mut day = now.day;
        let mut next_session = super::session::next(day, &cfg);
        let mut exp = zero.borrow().clone();
        let mut batch = Batch::default();
        let mut clock = interval(Duration::from_millis(100));
        clock.set_missed_tick_behavior(MissedTickBehavior::Skip);
        let mut subscribed = false;
        let mut last = Instant::now();
        let mut stopping = false;
        let mut status = FeedState::Offline;
        'connection: loop {
            tokio::select! {
                biased;
                _=stop.changed()=>{stopping=true;break}
                _=clock.tick()=>{
                    if last.elapsed()>Duration::from_secs(10){break}
                    if checked.elapsed()>=Duration::from_secs(1) {
                        if !terms.as_mut().is_some_and(|r|r.refresh().is_ok()){
                            terms=root.and_then(super::option_terms::Reader::open);
                        }
                        checked=Instant::now();
                    }
                    if subscribed && let Some(r)=&mut recording && !r.send(day,Edge::Batch).await{return}
                    if subscribed && !flush(&tx,day,&mut batch).await{return}
                    now=Clock::at(Utc::now(),&cfg);
                    if day!=now.day{
                        if subscribed && let Some(r)=&mut recording
                            && (!r.send(day,Edge::Midnight).await||!r.send(now.day,Edge::Connected).await){return}
                        day=now.day;next_session=super::session::next(day,&cfg);
                    }
                    exp=zero.borrow().clone();
                    if subscribed && let Some(q)=&mut quotes {
                        for message in q.poll(now,&cfg,&mut id) {
                            if !matches!(timeout(Duration::from_millis(100),socket.send(message)).await, Ok(Ok(()))) {
                                break 'connection;
                            }
                        }
                    }
                }
                message=socket.next()=>{
                    let Some(Ok(message))=message else{break};
                    if message.is_close(){break}
                    if !(message.is_text()||message.is_binary()){continue}
                    let rules=FlowRules{day,now_ms:now.ms,threshold,multipliers:&options.multipliers,zero:&exp,next_session};
                    let bytes=message.into_data();
                    if subscribed && let Some(q)=&mut quotes
                        && bytes.windows(12).any(|v|v==b"REQ_RESPONSE")
                        && q.response(&bytes,Clock::at(Utc::now(),&cfg)){continue;}
                    let before=recording.as_ref().map(|r|(r.recorder.rejected,r.recorder.prints.len()));
                    let state=if subscribed {
                        let sink=recording.as_mut().map(|r|(&mut r.recorder,Utc::now().timestamp_nanos_opt().expect("current time")));
                        tape.ingest_verified(&bytes,&rules,&mut batch,sink,|name,ms|{
                            let midnight=super::watermarks::eastern_minute_utc(day,0).ok()?.timestamp_nanos_opt()?;
                            let term=terms.as_mut()?.at(name,midnight.checked_add(i64::from(ms)*1_000_000)?)?;
                            Some((term.multiplier,term.version))
                        })
                    }else{Tape::handshake(&bytes)};
                    if subscribed && let Some(r)=&mut recording{
                        if state==FrameState::Invalid && let Some((rejected,prints))=before {
                            // Alert-only rejections, e.g. a zero-size print,
                            // do not invalidate an unrelated contract's NBBO.
                            if r.recorder.prints.len()==prints {
                                r.recorder.rejected=rejected+1;
                                r.recorder.invalidate(&bytes,&rules);
                            }
                        }
                        if r.recorder.prints.len()>=1024 && !r.send(day,Edge::Batch).await{return}
                    }
                    match state{
                        FrameState::Disconnected if !subscribed=>continue,
                        FrameState::Disconnected=>break,
                        FrameState::Refused=>{status=FeedState::Refused;attempts=6;break}
                        FrameState::Quote => {
                            if let Some(q)=&mut quotes {q.observe(&bytes,Clock::at(Utc::now(),&cfg));}
                        }
                        FrameState::Subscribed(n) if n==trade_id && !subscribed=>{
                            emit(Source::Thetadata,Outcome::Success,Some(started),Facts{retry: facts.retry,..Default::default()});
                            subscribed=true;
                            attempts=0;
                            if let Some(r)=&mut recording && !r.send(day,Edge::Connected).await{return}
                            if tx.send(Event::Theta(FeedState::Connected)).await.is_err(){return}
                        }
                        FrameState::Invalid=>continue,
                        _=>{}
                    }
                    if !subscribed{continue}
                    last=Instant::now();
                    if batch.alerts.len()>=1000&&!flush(&tx,day,&mut batch).await{return}
                }
            }
        }
        if let Some(q) = &mut quotes {
            q.reset();
        }
        if !stopping {
            if subscribed {
                emit(
                    Source::Thetadata,
                    Outcome::Disconnect,
                    None,
                    Default::default(),
                );
            } else {
                let outcome = if status == FeedState::Refused {
                    Outcome::Rejected
                } else if last.elapsed() > Duration::from_secs(10) {
                    Outcome::Timeout
                } else {
                    Outcome::Network
                };
                emit(Source::Thetadata, outcome, Some(started), facts);
            }
        }
        if subscribed {
            if let Some(r) = &mut recording
                && !r
                    .send(
                        day,
                        if stopping {
                            Edge::Stopped
                        } else {
                            Edge::Interrupted
                        },
                    )
                    .await
            {
                return;
            }
            let _ = flush(&tx, day, &mut batch).await;
        }
        let _ = tx.send(Event::Theta(status)).await;
        let _ = timeout(Duration::from_secs(2), async {
            id = id.wrapping_add(1);
            let _ = socket.send(request(id, false)).await;
            let _ = socket.close(None).await;
        })
        .await;
        if stopping {
            return;
        }
    }
}
