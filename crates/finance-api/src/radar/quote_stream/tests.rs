use super::super::{
    model::{Event, FeedState},
    tests::cfg,
    theta,
};
use super::*;
use chrono::{TimeZone, Utc};
use futures_util::{SinkExt, StreamExt};
use std::{
    fs,
    os::unix::fs::{MetadataExt, PermissionsExt},
    sync::Arc,
};
use tempfile::TempDir;
use tokio::{
    io::{AsyncReadExt, AsyncWriteExt},
    net::{TcpListener, UnixStream},
    sync::{mpsc, watch},
    time::timeout,
};
use tokio_tungstenite::accept_async;

fn key(root: &str) -> Contract {
    Contract {
        root: root.into(),
        expiration: "2099-11-27".parse().unwrap(),
        strike: "123.125".into(),
        right: "C".into(),
    }
}
fn env() -> (TempDir, Config) {
    let dir = tempfile::tempdir().unwrap();
    fs::set_permissions(dir.path(), fs::Permissions::from_mode(0o700)).unwrap();
    let mut config = (*cfg()).clone();
    let theta = config.theta.as_mut().unwrap();
    theta.quote_dir = Some(dir.path().to_path_buf());
    theta.quotes = Some(
        serde_json::from_value(
            json!({"non_display":true,"limit":3,"positions":[key("TEST")],"orders":[key("ORDER")]}),
        )
        .unwrap(),
    );
    config.validate().unwrap();
    (dir, config)
}
fn response(id: u32, result: &str) -> Vec<u8> {
    serde_json::to_vec(&json!({"header":{"type":"REQ_RESPONSE","req_id":id,"status":"CONNECTED","response":result}})).unwrap()
}

fn now(cfg: &Config) -> Clock {
    Clock::at(Utc.with_ymd_and_hms(2026, 12, 16, 15, 2, 0).unwrap(), cfg)
}

fn quote(clock: Clock) -> Vec<u8> {
    serde_json::to_vec(&json!({
        "header":{"type":"QUOTE","status":"CONNECTED"},
        "contract":{"security_type":"OPTION","root":"TEST","expiration":20991127,"strike":123125,"right":"C"},
        "quote":{"date":clock.day.format("%Y%m%d").to_string().parse::<u32>().unwrap(),"ms_of_day":clock.ms,
        "bid":serde_json::from_str::<Value>("1.000000001").unwrap(),"ask":2,"bid_size":3,"ask_size":2,
        "bid_condition":1,"ask_condition":2,"bid_exchange":3,"ask_exchange":4}
    })).unwrap()
}

#[tokio::test(start_paused = true)]
async fn capacity_priority_ttl_acks_and_retirement() {
    let (_dir, cfg) = env();
    let mut q = Stream::open(&cfg).unwrap().unwrap();
    let mut id = 1;
    let t = now(&cfg);
    let candidate = |root| Query::Candidate {
        contract: key(root),
        ttl_seconds: 2,
    };
    assert_eq!(q.query(candidate("EXTRA"), t, &cfg)["accepted"], true);
    assert_eq!(
        q.query(candidate("OVER"), t, &cfg)["error"],
        "quote_capacity"
    );
    let mut bad = key("TEST");
    bad.strike = "0.0001".into();
    assert_eq!(
        q.query(
            Query::Candidate {
                contract: bad,
                ttl_seconds: 1
            },
            t,
            &cfg
        )["error"],
        "invalid_candidate"
    );
    q.reset();
    let add = q.poll(t, &cfg, &mut id);
    assert_eq!(add.len(), 3);
    let first: Value = serde_json::from_slice(&add[0].clone().into_data()).unwrap();
    assert_eq!(first["contract"]["root"], "TEST");
    assert_eq!(first["contract"]["strike"], 123125);
    let latest = |root| Query::Latest {
        contract: key(root),
    };
    q.observe(&quote(t), t);
    assert_eq!(
        q.query(latest("TEST"), t, &cfg)["error"],
        "quote_unavailable"
    );
    assert!(q.response(&response(2, "SUBSCRIBED"), t));
    assert!(q.response(&response(3, "INVALID_PERMS"), t));
    assert!(q.response(&response(4, "SUBSCRIBED"), t));
    assert_eq!(
        q.query(latest("ORDER"), t, &cfg)["error"],
        "subscription_rejected"
    );
    assert_eq!(
        q.query(latest("TEST"), t, &cfg)["error"],
        "quote_unavailable"
    );
    q.observe(&quote(t), t);
    assert_eq!(
        q.query(latest("TEST"), t, &cfg)["quote"]["bid"],
        "1.000000001"
    );
    let later = Clock::at(t.utc + chrono::Duration::seconds(4), &cfg);
    assert_eq!(
        q.query(latest("TEST"), later, &cfg)["error"],
        "quote_unavailable"
    );
    tokio::time::advance(Duration::from_secs(3)).await;
    let unsubscribe = q.poll(later, &cfg, &mut id);
    assert_eq!(unsubscribe.len(), 1);
    let msg: Value = serde_json::from_slice(&unsubscribe[0].clone().into_data()).unwrap();
    assert_eq!(msg["add"], false);
    assert_eq!(msg["contract"]["root"], "EXTRA");
    assert!(q.response(&response(5, "UNSUBSCRIBED"), later));
    let old = q.generation.clone();
    q.reset();
    assert_ne!(old, q.generation);
    assert_eq!(q.poll(later, &cfg, &mut id).len(), 2);
    assert_eq!(
        q.query(latest("TEST"), later, &cfg)["error"],
        "quote_unavailable"
    );
    let expired = Clock::at(Utc.with_ymd_and_hms(2099, 11, 28, 15, 2, 0).unwrap(), &cfg);
    q.poll(expired, &cfg, &mut id);
    assert!(q.wanted().is_empty());
}

async fn socket_request(dir: &TempDir, req: Value) -> Value {
    let path = dir.path().join("theta-l1.sock");
    assert_eq!(path.metadata().unwrap().mode() & 0o777, 0o600);
    let mut stream = UnixStream::connect(path).await.unwrap();
    stream
        .write_all(format!("{req}\n").as_bytes())
        .await
        .unwrap();
    let mut data = Vec::new();
    stream.read_to_end(&mut data).await.unwrap();
    serde_json::from_slice(&data).unwrap()
}

#[tokio::test]
async fn one_socket_bulk_quotes_reject_reconnect_and_resubscribe() {
    let (dir, mut cfg) = env();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    cfg.theta.as_mut().unwrap().stream_port = listener.local_addr().unwrap().port();
    let (tx, mut rx) = mpsc::channel(32);
    let (stop, shutdown) = watch::channel(false);
    let zero = watch::channel(Arc::default()).1;
    let cfg = Arc::new(cfg);
    let task = tokio::spawn(theta::stream(cfg.clone(), tx, zero, shutdown));
    let mut last = 0;
    let mut generation = Value::Null;
    timeout(Duration::from_secs(12), async {
        for _ in 0..2 {
            let (io, _) = listener.accept().await.unwrap();
            let mut ws = accept_async(io).await.unwrap();
            let latest = json!({"op":"latest","contract":key("TEST")});
            for expected in ["TRADE", "QUOTE", "QUOTE"] {
                let msg: Value =
                    serde_json::from_slice(&ws.next().await.unwrap().unwrap().into_data()).unwrap();
                let id = msg["id"].as_u64().unwrap() as u32;
                assert!(id > last);
                last = id;
                assert_eq!(msg["req_type"], expected);
                if msg["contract"]["root"] == "TEST" {
                    ws.send(Message::Binary(quote(Clock::at(Utc::now(), &cfg)).into()))
                        .await
                        .unwrap();
                    assert_eq!(
                        socket_request(&dir, latest.clone()).await["error"],
                        "quote_unavailable"
                    );
                }
                let ok = if msg["contract"]["root"] == "ORDER" {
                    "MAX_STREAMS_REACHED"
                } else {
                    "SUBSCRIBED"
                };
                ws.send(Message::Binary(response(id, ok).into()))
                    .await
                    .unwrap();
            }
            assert_eq!(
                socket_request(&dir, json!({"op":"latest","contract":key("ORDER")})).await["error"],
                "subscription_rejected"
            );
            ws.send(Message::Binary(quote(Clock::at(Utc::now(), &cfg)).into()))
                .await
                .unwrap();
            let read = socket_request(&dir, latest).await;
            assert_eq!(read["quote"]["ask_size"], "2");
            assert_ne!(read["generation"], generation);
            generation = read["generation"].clone();
            if socket_request(
                &dir,
                json!({"op":"candidate","contract":key("ADD"),"ttl_seconds":1}),
            )
            .await["accepted"]
                == true
            {
                let req: Value =
                    serde_json::from_slice(&ws.next().await.unwrap().unwrap().into_data()).unwrap();
                assert_eq!(req["contract"]["root"], "ADD");
                ws.send(Message::Binary(
                    response(req["id"].as_u64().unwrap() as u32, "SUBSCRIBED").into(),
                ))
                .await
                .unwrap();
                let remove: Value =
                    serde_json::from_slice(&ws.next().await.unwrap().unwrap().into_data()).unwrap();
                assert_eq!(remove["add"], false);
                ws.send(Message::Binary(
                    response(remove["id"].as_u64().unwrap() as u32, "UNSUBSCRIBED").into(),
                ))
                .await
                .unwrap();
            } else {
                panic!("candidate not accepted")
            }
            ws.close(None).await.unwrap();
            while !matches!(rx.recv().await.unwrap(), Event::Theta(FeedState::Offline)) {}
        }
        stop.send_replace(true);
        task.await.unwrap();
    })
    .await
    .unwrap();
    assert!(!dir.path().join("theta-l1.sock").exists());
}

#[tokio::test]
async fn updates_do_not_displace_reserved_contracts_or_queue_trade_records() {
    use super::super::tape;
    use crate::read_store;
    use std::path::Path;
    let dir = tempfile::tempdir().unwrap();
    let (_unused, mut cfg) = env();
    read_store::private_directory(dir.path(), Path::new("market-radar"), true).unwrap();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    let settings = cfg.theta.as_mut().unwrap();
    settings.stream_port = listener.local_addr().unwrap().port();
    settings.quote_dir = Some(dir.path().join("market-radar"));
    settings.capture_trades = true;
    let store = tape::Store::open(dir.path(), &cfg).unwrap().unwrap();
    let (tx, mut rx) = mpsc::channel(64);
    let (stop, shutdown) = watch::channel(false);
    let cfg = Arc::new(cfg);
    let task = tokio::spawn(theta::record(
        cfg.clone(),
        tx,
        watch::channel(Arc::default()).1,
        shutdown,
        store,
    ));
    timeout(Duration::from_secs(15), async {
        let (io, _) = listener.accept().await.unwrap();
        let mut ws = accept_async(io).await.unwrap();
        for _ in 0..3 {
            let request: Value =
                serde_json::from_slice(&ws.next().await.unwrap().unwrap().into_data()).unwrap();
            ws.send(Message::Binary(
                response(request["id"].as_u64().unwrap() as u32, "SUBSCRIBED").into(),
            ))
            .await
            .unwrap();
        }
        let clock = Clock::at(Utc::now(), &cfg);
        let update = quote(clock);
        let mut trade: Value = serde_json::from_slice(&update).unwrap();
        trade["header"]["type"] = json!("TRADE");
        trade["trade"] = json!({"ms_of_day":clock.ms,"date":trade["quote"]["date"],"condition":18,
            "exchange":3,"price":2,"size":1});
        trade.as_object_mut().unwrap().remove("quote");
        for seq in 1..=32 {
            for _ in 0..64 {
                ws.send(Message::Binary(update.clone().into()))
                    .await
                    .unwrap();
            }
            trade["trade"]["sequence"] = json!(seq);
            ws.send(Message::Binary(serde_json::to_vec(&trade).unwrap().into()))
                .await
                .unwrap();
        }
        ws.close(None).await.unwrap();
        loop {
            match rx.recv().await.unwrap() {
                Event::Theta(FeedState::Offline) => break,
                Event::Trades(_, batch) => assert!(batch.alerts.is_empty()),
                _ => {}
            }
        }
        stop.send_replace(true);
        task.await.unwrap();
    })
    .await
    .unwrap();
    let db = read_store::open(dir.path(), Path::new("market-radar/tape-v1.sqlite"))
        .unwrap()
        .unwrap();
    let count: i64 = db
        .query_row("SELECT count(*) FROM prints", [], |r| r.get(0))
        .unwrap();
    assert_eq!(count, 32);
}

#[tokio::test]
async fn portfolio_preempts_candidates_and_rejects_over_limit_update_atomically() {
    let (_dir, mut cfg) = env();
    cfg.theta
        .as_mut()
        .unwrap()
        .quotes
        .as_mut()
        .unwrap()
        .watch
        .insert(key("WATCH"));
    let mut stream = Stream::open(&cfg).unwrap().unwrap();
    let t = now(&cfg);
    let change = |count| Query::Portfolio {
        positions: [key("TEST"), key("NEW"), key("EXCESS")]
            .into_iter()
            .take(count)
            .collect(),
        orders: [key("ORDER")].into_iter().collect(),
    };
    assert_eq!(stream.query(change(2), t, &cfg)["accepted"], true);
    let protected = stream.wanted();
    assert_eq!(protected, vec![key("NEW"), key("TEST"), key("ORDER")]);
    assert_eq!(
        stream.query(change(3), t, &cfg)["error"],
        "protected_capacity"
    );
    assert_eq!(protected, stream.wanted());
}

#[tokio::test(start_paused = true)]
async fn late_and_duplicate_quote_responses_are_isolated_to_this_connection() {
    let (_dir, cfg) = env();
    let mut stream = Stream::open(&cfg).unwrap().unwrap();
    let mut id = 1;
    let t = now(&cfg);
    stream.reset();
    stream.query(
        Query::Candidate {
            contract: key("EXTRA"),
            ttl_seconds: 2,
        },
        t,
        &cfg,
    );
    assert_eq!(stream.poll(t, &cfg, &mut id).len(), 3);
    assert!(stream.response(&response(2, "SUBSCRIBED"), t));
    assert!(stream.response(&response(4, "SUBSCRIBED"), t));
    tokio::time::advance(Duration::from_secs(11)).await;
    assert_eq!(stream.poll(t, &cfg, &mut id).len(), 1);
    assert_eq!(id, 5);
    assert!(stream.response(&response(3, "INVALID_PERMS"), t));
    assert!(stream.response(&response(3, "INVALID_PERMS"), t));
    assert!(stream.response(&response(2, "SUBSCRIBED"), t));
    assert!(!stream.response(&response(1, "INVALID_PERMS"), t));
    assert_eq!(
        stream.query(
            Query::Latest {
                contract: key("ORDER")
            },
            t,
            &cfg
        )["error"],
        "subscription_rejected"
    );
    tokio::time::advance(Duration::from_secs(11)).await;
    stream.poll(t, &cfg, &mut id);
    assert!(stream.active.contains_key(&key("EXTRA")));
    assert!(stream.response(&response(5, "UNSUBSCRIBED"), t));
    assert!(!stream.active.contains_key(&key("EXTRA")));
    assert!(stream.response(&response(5, "UNSUBSCRIBED"), t));
    stream.reset();
    assert!(!stream.response(&response(5, "UNSUBSCRIBED"), t));
}
