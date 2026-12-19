//! Synthetic OPRA protocol frames and an isolated loopback Terminal.
use super::*;
use crate::radar::{
    model::{Event, FeedState},
    tests::cfg,
    theta,
};
use finance_collector::radar::flow::{Batch, FlowRules, Tape};
use futures_util::{SinkExt, StreamExt};
use std::sync::Arc;
use tokio::{
    net::TcpListener,
    sync::watch,
    time::{Duration, timeout},
};
use tokio_tungstenite::{accept_async, tungstenite::Message};

fn settings() -> Config {
    let mut c = (*cfg()).clone();
    c.theta.as_mut().unwrap().capture_trades = true;
    c
}
fn frame(date: &str, ms: u32, kind: &str, sequence: i64, condition: u16) -> Vec<u8> {
    let expiry = date;
    let field = if kind == "QUOTE" {
        format!(
            r#""quote":{{"ms_of_day":{ms},"date":{date},"bid":1.000001,"ask":1.000009,"bid_size":4,"ask_size":7,"bid_exchange":5,"ask_exchange":6,"bid_condition":20,"ask_condition":21}}"#
        )
    } else {
        format!(
            r#""trade":{{"ms_of_day":{ms},"date":{date},"sequence":{sequence},"condition":{condition},"exchange":3,"price":1.000007,"size":1}}"#
        )
    };
    format!(r#"{{"header":{{"type":"{kind}","status":"CONNECTED"}},"contract":{{"security_type":"OPTION","root":"TEST","expiration":{expiry},"right":"C","strike":125000}},{field}}}"#).into_bytes()
}
fn block(edge: Edge, rows: Vec<Print>) -> Block {
    Block {
        day: "2025-11-28".parse().unwrap(),
        ns: 1_800_000_000_000_000_000,
        edge,
        invalid: 0,
        rows,
    }
}
fn records() -> Vec<Print> {
    let mut tape = Tape::default();
    let mut recorder = Recorder::default();
    let mut batch = Batch::default();
    let rules = FlowRules {
        day: "2025-11-28".parse().unwrap(),
        now_ms: 36_000_000,
        threshold: rust_decimal::Decimal::from(100_000),
        multipliers: &Default::default(),
        zero: &Default::default(),
        next_session: None,
    };
    for (ms, kind, seq, cond) in [
        (35_999_600, "QUOTE", 0, 0),
        (35_999_900, "TRADE", -44, 18),
        (35_999_960, "QUOTE", 0, 0),
        (35_999_940, "TRADE", -45, 18),
        (35_999_975, "TRADE", -46, 40),
        (35_000_000, "TRADE", -47, 18),
    ] {
        tape.ingest_recording(
            &frame("20251128", ms, kind, seq, cond),
            &rules,
            &mut batch,
            Some((&mut recorder, 1_800_000_000_000_000_000)),
        );
    }
    assert!(batch.alerts.is_empty());
    assert_eq!(batch.corrections, 1);
    assert_eq!(batch.late, 1);
    assert_eq!(recorder.prints.len(), 4);
    recorder.reset_quotes();
    tape.disconnected();
    tape.ingest_recording(
        &frame("20251128", 35_999_999, "TRADE", -48, 18),
        &rules,
        &mut batch,
        Some((&mut recorder, 1_800_000_000_000_000_000)),
    );
    recorder.prints
}

#[test]
fn exact_quotes_late_corrections_and_reconnect_do_not_depend_on_alerts() {
    let rows = records();
    let q = rows[0].quote.as_ref().unwrap();
    assert_eq!(q.bid, "1.000001");
    assert_eq!(q.ask_size, Some(7));
    assert_eq!(q.ask_condition, Some(21));
    assert_eq!(q.quote_order, 1);
    assert_eq!(rows[0].trade_order, 2);
    assert_eq!(rows[4].trade_order, 1);
    assert_eq!(rows[0].sequence, -44);
    assert_eq!(rows[0].price, "1.000007");
    assert!(rows[1].quote.is_none());
    assert!(rows[2].correction());
    assert!(rows[3].quote.is_none());
    assert!(rows[4].quote.is_none());
}
#[test]
fn reopen_keeps_expired_records_and_counts_exact_replays_and_conflicts() {
    let dir = tempfile::tempdir().unwrap();
    let config = settings();
    read_store::private_directory(dir.path(), Path::new("market-radar"), true).unwrap();
    assert!(Store::open(dir.path(), &cfg()).unwrap().is_none());
    {
        let mut first = Store::open(dir.path(), &config).unwrap().unwrap();
        first.save(block(Edge::Connected, records())).unwrap();
    }
    let mut store = Store::open(dir.path(), &config).unwrap().unwrap();
    store.save(block(Edge::Connected, records())).unwrap();
    let mut conflict = records().remove(0);
    conflict.price = "2.001".into();
    store
        .save(block(Edge::Interrupted, vec![conflict]))
        .unwrap();
    assert_eq!(
        store
            .0
            .query_row(
                "SELECT trades,unpaired,corrections FROM tape_series",
                [],
                |r| Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, i64>(2)?
                ))
            )
            .unwrap(),
        (5, 3, 1)
    );
    assert_eq!(
        store
            .0
            .query_row(
                "SELECT duplicates,conflicts,interruptions FROM tape_days",
                [],
                |r| Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, i64>(2)?
                ))
            )
            .unwrap(),
        (5, 1, 2)
    );
    assert_eq!(
        store
            .0
            .query_row("SELECT COUNT(*) FROM prints", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        5
    );
    assert_eq!(
        store
            .0
            .query_row("SELECT COUNT(*) FROM print_conflicts", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        1
    );
    let mut changed = config.clone();
    assert_eq!(
        store
            .0
            .query_row("SELECT SUM(revision) FROM tape_minutes", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        5
    );
    changed.theta.as_mut().unwrap().access.license =
        serde_json::from_str(r#""unrelated""#).unwrap();
    assert!(Store::check(dir.path(), &changed).is_err());
}

#[tokio::test]
async fn loopback_full_tape_records_only_after_ack_and_drains_shutdown() {
    let dir = tempfile::tempdir().unwrap();
    let mut config = settings();
    let listener = TcpListener::bind("127.0.0.1:0").await.unwrap();
    config.theta.as_mut().unwrap().stream_port = listener.local_addr().unwrap().port();
    read_store::private_directory(dir.path(), Path::new("market-radar"), true).unwrap();
    let store = Store::open(dir.path(), &config).unwrap().unwrap();
    let (tx, mut rx) = mpsc::channel(8);
    let (stop, shutdown) = watch::channel(false);
    let zero = watch::channel(Arc::default()).1;
    let task = tokio::spawn(theta::record(Arc::new(config), tx, zero, shutdown, store));
    timeout(Duration::from_secs(8),async{
        let (socket,_)=listener.accept().await.unwrap();
        let mut ws=accept_async(socket).await.unwrap();
        let request:serde_json::Value=serde_json::from_slice(&ws.next().await.unwrap().unwrap().into_data()).unwrap();
        assert_eq!(request["msg_type"],"STREAM_BULK");
        let day=finance_ib::market::option_market_date(Utc::now()).unwrap().format("%Y%m%d").to_string();
        let response=serde_json::json!({"header":{"type":"REQ_RESPONSE","status":"CONNECTED","response":"SUBSCRIBED","req_id":request["id"]}});
        ws.send(Message::Binary(frame(&day,0,"TRADE",7,18).into())).await.unwrap();
        ws.send(Message::Text(response.to_string().into())).await.unwrap();
        assert!(matches!(rx.recv().await,Some(Event::Theta(FeedState::Connecting))));
        assert!(matches!(rx.recv().await,Some(Event::Theta(FeedState::Connected))));
        ws.send(Message::Binary(frame(&day,0,"QUOTE",0,0).into())).await.unwrap();
        ws.send(Message::Binary(frame(&day,0,"TRADE",8,18).into())).await.unwrap();
        ws.send(Message::Binary(frame(&day,0,"TRADE",8,18).into())).await.unwrap();
        // A clean close must flush even a batch smaller than the periodic batch.
        ws.close(None).await.unwrap();
        while !matches!(rx.recv().await.unwrap(),Event::Theta(FeedState::Offline)){}
        stop.send_replace(true);
        task.await.unwrap();
    }).await.unwrap();
    let db = read_store::open(dir.path(), Path::new(DB))
        .unwrap()
        .unwrap();
    let got = db
        .query_row(
            "SELECT count(*),min(seq),min(json_extract(payload,'$.quote.ask')) FROM prints",
            [],
            |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, String>(2)?,
                ))
            },
        )
        .unwrap();
    assert_eq!(got, (1, 8, "1.000009".to_string()));
    assert_eq!(
        db.query_row("SELECT duplicates FROM tape_days", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        1
    );
}

#[test]
fn a_burst_of_fresh_contracts_keeps_the_new_book_and_refreshed_older_contract() {
    let mut tape = Tape::default();
    let mut recorder = Recorder::default();
    let mut batch = Batch::default();
    let rules = FlowRules {
        day: "2025-11-28".parse().unwrap(),
        now_ms: 36_000_000,
        threshold: rust_decimal::Decimal::from(100_000),
        multipliers: &Default::default(),
        zero: &Default::default(),
        next_session: None,
    };
    let mut ingest = |strike: u64, kind: &str, ms: u32| {
        let msg = String::from_utf8(frame("20251128", ms, kind, 3, 18))
            .unwrap()
            .replace("\"strike\":125000", &format!("\"strike\":{strike}"));
        tape.ingest_recording(
            msg.as_bytes(),
            &rules,
            &mut batch,
            Some((&mut recorder, 1_800_000_000_000_000_000)),
        );
    };
    for strike in 100_000..200_000 {
        ingest(strike, "QUOTE", 35_999_950);
    }
    ingest(100_000, "QUOTE", 35_999_970);
    ingest(200_000, "QUOTE", 35_999_970);
    for strike in [200_000, 100_000, 100_001] {
        ingest(strike, "TRADE", 35_999_990);
    }
    assert_eq!(recorder.prints.len(), 3);
    assert_eq!(
        recorder.prints[0].quote.as_ref().unwrap().ms_of_day,
        35_999_970
    );
    assert_eq!(
        recorder.prints[1].quote.as_ref().unwrap().ms_of_day,
        35_999_970
    );
    assert!(recorder.prints[2].quote.is_none());
}

#[tokio::test]
async fn locked_release_retains_the_original_batch_and_drains_in_order() {
    let dir = tempfile::tempdir().unwrap();
    let config = settings();
    read_store::private_directory(dir.path(), Path::new("market-radar"), true).unwrap();
    let store = Store::open(dir.path(), &config).unwrap().unwrap();
    store.0.busy_timeout(Duration::from_millis(5)).unwrap();
    let db = Connection::open(dir.path().join(DB)).unwrap();
    db.execute_batch("BEGIN IMMEDIATE").unwrap();
    let (_stop, shutdown) = watch::channel(false);
    let (mut channel, writer) = Channel::start(store, shutdown);
    let day = "2025-11-28".parse().unwrap();
    channel.recorder.prints = records();
    assert!(channel.send(day, Edge::Connected).await);
    tokio::time::sleep(Duration::from_millis(165)).await;
    assert!(!writer.is_finished());
    db.execute_batch("COMMIT").unwrap();
    assert!(channel.send(day, Edge::Stopped).await);
    drop(channel);
    writer.await.unwrap().unwrap();
    let got = db
        .query_row(
            "SELECT active,interruptions,duplicates,(SELECT count(*) FROM prints) FROM tape_days",
            [],
            |r| {
                Ok((
                    r.get::<_, i64>(0)?,
                    r.get::<_, i64>(1)?,
                    r.get::<_, i64>(2)?,
                    r.get::<_, i64>(3)?,
                ))
            },
        )
        .unwrap();
    assert_eq!(got, (0, 0, 0, 5));
    assert_eq!(
        db.query_row("SELECT SUM(revision) FROM tape_minutes", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        5
    );
}

#[test]
fn reject_only_the_bad_contract_and_pair_an_explicit_delayed_quote() {
    let mut tape = Tape::default();
    let mut recorder = Recorder::default();
    let mut batch = Batch::default();
    let rules = FlowRules {
        day: "2025-11-28".parse().unwrap(),
        now_ms: 36_000_000,
        threshold: rust_decimal::Decimal::from(100_000),
        multipliers: &Default::default(),
        zero: &Default::default(),
        next_session: None,
    };
    let mut ingest = |kind, ms, seq| {
        let raw = frame("20251128", ms, kind, seq, 18);
        tape.ingest_recording(
            &raw,
            &rules,
            &mut batch,
            Some((&mut recorder, 1_800_000_000_000_000_000)),
        );
    };
    ingest("QUOTE", 35_999_990, 0);
    ingest("QUOTE", 35_999_910, 0);
    ingest("QUOTE", 35_999_900, 0);
    ingest("TRADE", 35_999_920, 1);
    ingest("TRADE", 35_999_999, 2);
    assert_eq!(recorder.prints[0].quote.as_ref().unwrap().quote_order, 2);
    assert_eq!(recorder.prints[0].trade_order, 4);
    assert_eq!(recorder.prints[1].quote.as_ref().unwrap().quote_order, 1);
    assert_eq!(recorder.prints[1].trade_order, 5);
    assert_eq!(
        recorder.prints[0].quote.as_ref().unwrap().ms_of_day,
        35_999_910
    );
    assert_eq!(
        recorder.prints[1].quote.as_ref().unwrap().ms_of_day,
        35_999_990
    );
    let invalid = String::from_utf8(frame("20251128", 35_999_999, "QUOTE", 0, 18)).unwrap();
    recorder.invalidate(invalid.replace("TEST", "OTHER").as_bytes(), &rules);
    recorder.invalidate(&frame("20251128", 35_999_999, "TRADE", 3, 18), &rules);
    let bad_contract = String::from_utf8(frame("20251128", 35_999_999, "TRADE", 3, 18))
        .unwrap()
        .replace("125000", r#""bad""#);
    recorder.invalidate(bad_contract.as_bytes(), &rules);
    let mut trade = |r: &mut Recorder, seq| {
        tape.ingest_recording(
            &frame("20251128", 35_999_999, "TRADE", seq, 18),
            &rules,
            &mut batch,
            Some((r, 1_800_000_000_000_000_000)),
        );
    };
    trade(&mut recorder, 4);
    assert!(recorder.prints[2].quote.is_some());
    assert_eq!(recorder.prints[2].trade_order, 7);
    recorder.invalidate(invalid.as_bytes(), &rules);
    trade(&mut recorder, 5);
    assert!(recorder.prints[3].quote.is_none());
    assert_eq!(recorder.prints[3].trade_order, 9);
    recorder.reset_quotes();
    let raw = String::from_utf8(frame("20251128", 35_999_910, "QUOTE", 0, 18)).unwrap();
    let tombstone = raw.replace("1.000001", "null").into_bytes();
    for raw in [
        frame("20251128", 35_999_990, "QUOTE", 0, 18),
        tombstone,
        frame("20251128", 35_999_900, "QUOTE", 0, 18),
        frame("20251128", 35_999_920, "TRADE", 6, 18),
        frame("20251128", 35_999_999, "TRADE", 7, 18),
    ] {
        tape.ingest_recording(
            &raw,
            &rules,
            &mut batch,
            Some((&mut recorder, 1_800_000_000_000_000_000)),
        );
    }
    assert!(recorder.prints[4].quote.is_none());
    assert_eq!(
        recorder.prints[5].quote.as_ref().unwrap().ms_of_day,
        35_999_990
    );
    for bad in [
        raw.replace(r#""bid":1.000001,"#, ""),
        raw.replace(r#""ask":1.000009,"#, ""),
        raw.replace(r#""bid_size":4"#, r#""bid_size":"bad""#),
    ] {
        recorder.reset_quotes();
        for event in [
            frame("20251128", 35_999_990, "QUOTE", 0, 18),
            bad.into_bytes(),
            frame("20251128", 35_999_900, "QUOTE", 0, 18),
            frame("20251128", 35_999_920, "TRADE", 8, 18),
            frame("20251128", 35_999_999, "TRADE", 9, 18),
        ] {
            let state = tape.ingest_recording(
                &event,
                &rules,
                &mut batch,
                Some((&mut recorder, 1_800_000_000_000_000_000)),
            );
            if state == finance_collector::radar::flow::FrameState::Invalid {
                recorder.invalidate(&event, &rules);
            }
        }
        let tail = &recorder.prints[recorder.prints.len() - 2..];
        assert!(tail[0].quote.is_none());
        assert_eq!(tail[1].quote.as_ref().unwrap().ms_of_day, 35_999_990);
    }
}

#[test]
fn advancing_books_keep_delayed_invalidations_and_a_gap_at_overwritten_heads() {
    let mut tape = Tape::default();
    let mut batch = Batch::default();
    let rules = FlowRules {
        day: "2025-11-28".parse().unwrap(),
        now_ms: 36_000_000,
        threshold: rust_decimal::Decimal::from(100_000),
        multipliers: &Default::default(),
        zero: &Default::default(),
        next_session: None,
    };
    let quote = |ms: u32| frame("20251128", 35_999_000 + ms, "QUOTE", 0, 18);
    let trade = |ms: u32, seq| frame("20251128", 35_999_000 + ms, "TRADE", seq, 18);
    let raw = String::from_utf8(quote(140)).unwrap();
    for (update, paired) in [
        (raw.replace(r#""ask":1.000009,"#, ""), false),
        (raw.replace(r#""bid":1.000001"#, r#""bid":null"#), false),
        (raw.replace(r#""bid_size":4"#, r#""bid_size":"bad""#), false),
        (raw.replace(r#""bid_size":4,"#, ""), true),
        (raw.clone(), true),
    ] {
        let mut recorder = Recorder::default();
        for event in [
            quote(180),
            update.into_bytes(),
            quote(180),
            quote(185),
            quote(120),
            trade(130, 1),
            trade(160, 2),
            trade(181, 3),
            trade(186, 4),
        ] {
            let state = tape.ingest_recording(
                &event,
                &rules,
                &mut batch,
                Some((&mut recorder, 1_800_000_000_000_000_000)),
            );
            if state == finance_collector::radar::flow::FrameState::Invalid {
                recorder.invalidate(&event, &rules);
            }
        }
        let rows = recorder.prints;
        assert_eq!(rows.len(), 4);
        assert_eq!(rows[0].quote.as_ref().unwrap().quote_order, 5);
        assert_eq!(
            rows[1].quote.as_ref().map(|q| q.quote_order),
            paired.then_some(2)
        );
        assert!(rows[2].quote.is_none());
        assert_eq!(rows[3].quote.as_ref().unwrap().quote_order, 4);
    }
}
