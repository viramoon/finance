//! Synthetic fixtures only. Time, feed connectivity and coverage are independent.
mod reference_cases;
mod scanner_cases;
mod trial_cases;
use super::*;
use axum::{
    body::Body,
    http::{Request, StatusCode},
};
use chrono::NaiveDate;
use finance_collector::radar::{
    bars::{Bar, Signal},
    flow::{Batch, Pulse},
};
use futures_util::{SinkExt, StreamExt};
use model::Event::*;
use std::{collections::HashMap, path::Path};
use tempfile::tempdir;
use tokio_tungstenite::{accept_async, tungstenite::Message};
use tower::ServiceExt;

pub(super) fn cfg() -> Arc<Config> {
    let cfg: Config = serde_yaml::from_str(
        r#"
core: [ALPHA]
watch: [BETA]
budget: {lines: 7, reserve: 5}
local:
  source: local
  product: ohlcv
  license: synthetic
  display_live: true
  record_local: true
  derive_non_display: true
  backup_personal_drive: false
theta:
  access:
    source: thetadata
    product: options
    license: synthetic
    display_live: true
    record_local: true
    derive_non_display: true
    backup_personal_drive: false
ib:
  client_id: 98
  backfill: 10
  access:
    source: ibkr
    product: underlying
    license: synthetic
    display_live: true
    record_local: true
    derive_non_display: true
    backup_personal_drive: false
"#,
    )
    .unwrap();
    cfg.validate().unwrap();
    Arc::new(cfg)
}
fn at(hms: &str) -> Clock {
    Clock::at(format!("2026-12-16T{hms}Z").parse().unwrap(), &cfg())
}
fn state(root: &Path, now: Clock) -> State {
    let cfg = cfg();
    let journal = Journal::open(root, &cfg).unwrap();
    State::new(
        now,
        cfg,
        journal,
        watch::channel(Targets::default()).0,
        watch::channel(Arc::default()).0,
    )
    .unwrap()
}
fn view(s: &mut State, now: Clock, q: RadarQuery) -> RadarResponse {
    let (tx, mut rx) = oneshot::channel();
    s.handle(now, Read(q, tx)).unwrap();
    rx.try_recv().unwrap()
}
fn bars(end: u16) -> Minutes {
    (571..=end)
        .map(|minute| {
            let p = if minute >= 586 { "90" } else { "100" };
            (minute, Bar::parse(p, p, p, p, "2").unwrap())
        })
        .collect()
}
#[test]
fn eastern_clock_dst_and_settlement_are_explicit() {
    let cfg = cfg();
    let d = |s: &str| s.parse::<NaiveDate>().unwrap();
    assert_eq!(session::close(d("2026-11-27"), &cfg), 780);
    assert_eq!(session::close(d("2026-04-03"), &cfg), 0);
    assert_eq!(session::prior(d("2026-04-06"), &cfg), Some(d("2026-04-02")));
    assert!(session::expires(
        "VIXW",
        d("2026-12-16"),
        d("2026-12-15"),
        &cfg
    ));
    assert!(!session::expires(
        "VIX",
        d("2026-12-16"),
        d("2026-12-16"),
        &cfg
    ));
    assert!(session::expires(
        "SPXW",
        d("2026-12-16"),
        d("2026-12-16"),
        &cfg
    ));
    let summer = Clock::at("2026-06-16T13:30:00Z".parse().unwrap(), &cfg);
    assert_eq!(summer.minute(), at("14:30:00").minute());
    assert_eq!(at("14:30:00.987").ms, 570 * 60000 + 987);
    assert_eq!(
        Clock::at("2026-06-16T13:30:00.123Z".parse().unwrap(), &cfg).ms,
        570 * 60000 + 123
    );
    assert!(!at("14:29:59").regular());
    assert!(at("14:30:00").regular());
    assert!(!at("21:00:00").regular());
}
#[test]
fn authorization_and_storage_bind_to_source_grants() {
    let mut config = (*cfg()).clone();
    let dir = tempdir().unwrap();
    let journal = Journal::open(dir.path(), &config).unwrap();
    let d = at("14:30:00").day;
    journal.persist(d, "test", "recent", &"A").unwrap();
    config.ib.as_mut().unwrap().access.license = "other".parse().unwrap();
    let other = Journal::open(dir.path(), &config).unwrap();
    assert_eq!(other.recent::<String>(d, "test").unwrap(), "");
    config.ib.as_mut().unwrap().access.backup_personal_drive = true;
    assert!(config.validate().is_err());
    assert!(serde_yaml::from_str::<Config>("unknown_setting: true").is_err());
    config = (*cfg()).clone();
    config.theta.as_mut().unwrap().access.derive_non_display = false;
    assert!(config.validate().is_err());
}
#[test]
fn candidates_subscriptions_and_fresh_data_are_distinct() {
    let dir = tempdir().unwrap();
    let now = at("14:30:00");
    let mut s = state(dir.path(), now);
    let zero = [("SPXW".into(), now.day), ("SYNTH".into(), now.day)]
        .into_iter()
        .collect();
    s.handle(now, Expirations(now.day, Some(zero))).unwrap();
    s.handle(now, Tick).unwrap();
    let response = view(
        &mut s,
        now,
        RadarQuery {
            scope: Some(RadarScope::Expiring),
            limit: Some(1),
            ..Default::default()
        },
    );
    assert_eq!(response.matched, 2);
    assert_eq!(response.rows.len(), 1);
    assert_eq!(response.totals.selected, 2);
    assert_eq!(response.totals.live, 0);
    s.handle(now, Broker(FeedState::Connected)).unwrap();
    s.handle(now, Line(now.day, "ALPHA".into(), LineEvent::Open))
        .unwrap();
    assert_eq!(view(&mut s, now, Default::default()).totals.subscribed, 1);
    s.handle(
        now,
        Line(
            now.day,
            "ALPHA".into(),
            LineEvent::Last {
                ms: now.ms,
                price: "123".into(),
            },
        ),
    )
    .unwrap();
    let r = view(&mut s, now, Default::default());
    assert_eq!((r.totals.live, r.totals.ready), (1, 0));
    assert_eq!(
        view(&mut s, at("14:31:31"), Default::default()).totals.live,
        0
    );
    s.handle(now, Line(now.day, "ALPHA".into(), LineEvent::Delayed))
        .unwrap();
    let r = view(&mut s, now, Default::default());
    assert_eq!(r.rows[0].state, LineState::Delayed);
    assert_eq!(r.rows[0].price, None);
    s.handle(now, Broker(FeedState::Offline)).unwrap();
    assert_eq!(view(&mut s, now, Default::default()).totals.subscribed, 0);
}
#[test]
fn replay_only_credits_actual_live_emissions_not_late_warmup_or_backfill() {
    let dir = tempdir().unwrap();
    let early = at("14:31:00");
    let mut s = state(dir.path(), early);
    let day = early.day;
    s.handle(early, Broker(FeedState::Connected)).unwrap();
    s.handle(early, Line(day, "ALPHA".into(), LineEvent::Open))
        .unwrap();
    let now = at("14:46:05");
    s.handle(now, Line(day, "BETA".into(), LineEvent::Open))
        .unwrap();
    for symbol in ["ALPHA", "BETA"] {
        s.handle(
            now,
            Line(
                day,
                symbol.into(),
                LineEvent::Last {
                    ms: now.ms,
                    price: "90".into(),
                },
            ),
        )
        .unwrap();
        for _ in 0..2 {
            s.handle(
                now,
                Bars {
                    day,
                    symbol: symbol.into(),
                    bars: Some(bars(601)),
                    backfill: false,
                },
            )
            .unwrap();
        }
    }
    let intraday = view(&mut s, now, Default::default());
    assert_eq!(intraday.totals.ready, 2);
    assert_eq!(intraday.signals.len(), 1);
    assert_eq!(intraday.signals[0].symbol, "ALPHA");
    assert_eq!(intraday.signals[0].signal, Signal::Rsi1m);
    assert_eq!(intraday.rows[0].latest.as_ref().unwrap().end_minute, 586);
    let after = at("21:04:00");
    s.handle(after, Tick).unwrap();
    for symbol in ["ALPHA", "BETA", "OUTSIDE"] {
        s.handle(
            after,
            Bars {
                day,
                symbol: symbol.into(),
                bars: Some(bars(960)),
                backfill: true,
            },
        )
        .unwrap();
    }
    let result = view(&mut s, after, Default::default()).review.unwrap();
    assert_eq!((result.detected, result.captured, result.missed), (3, 1, 2));
    assert_eq!(result.complete, 3);
    assert!(
        result
            .outcomes
            .iter()
            .all(|r| r.return_15m_pct.as_deref() == Some("0"))
    );
    drop(s);
    let mut restored = state(dir.path(), after);
    let restored = view(&mut restored, after, Default::default())
        .review
        .unwrap();
    assert_eq!(restored.detected, 3);
    assert_eq!(restored.captured, 1);
    assert_eq!(restored.via_flow, 0);
}
#[test]
fn after_close_unknown_and_partial_are_not_fabricated_zeroes() {
    let dir = tempdir().unwrap();
    let now = at("21:15:00");
    let mut s = state(dir.path(), now);
    s.handle(
        now,
        Bars {
            day: now.day,
            symbol: "BETA".into(),
            bars: Some(bars(586)),
            backfill: true,
        },
    )
    .unwrap();
    let review = view(&mut s, now, Default::default()).review.unwrap();
    assert_eq!((review.unknown, review.partial, review.complete), (1, 1, 0));
    assert_eq!(review.outcomes[0].return_15m_pct, None);
    assert_eq!(review.missed, 1);
    let next = Clock::at("2026-12-17T12:00:00Z".parse().unwrap(), &cfg());
    let mut s = s.roll(next).unwrap();
    assert!(view(&mut s, next, Default::default()).signals.is_empty());
}
#[test]
fn final_review_includes_late_non_expiring_roots_held_and_bars_without_another_tick() {
    for restart in [false, true] {
        let dir = tempdir().unwrap();
        let now = at("21:15:00");
        let mut s = state(dir.path(), now);
        let pulse = Pulse {
            trades: 1,
            last_ms: Some(now.ms),
            ..Default::default()
        };
        s.handle(
            now,
            Trades(
                now.day,
                Batch {
                    pulses: HashMap::from([("OUTSIDE".into(), pulse)]),
                    ..Default::default()
                },
            ),
        )
        .unwrap();
        s.handle(now, Tick).unwrap();
        let stored: RadarReview = s.journal.recent(now.day, "review").unwrap();
        assert_eq!((stored.universe, stored.unknown), (3, 3));
        s.handle(now, Held(now.day, Some(["NEW".into()].into())))
            .unwrap();
        s.handle(now, Tick).unwrap();
        let stored: RadarReview = s.journal.recent(now.day, "review").unwrap();
        assert_eq!((stored.universe, stored.unknown), (4, 4));
        s.handle(
            now,
            Bars {
                day: now.day,
                symbol: "BETA".into(),
                bars: Some(bars(586)),
                backfill: true,
            },
        )
        .unwrap();
        let next = Clock::at("2026-12-17T12:00:00Z".parse().unwrap(), &cfg());
        let mut s = if restart {
            s.handle(now, Stop).unwrap();
            s.flush().unwrap();
            drop(s);
            state(dir.path(), next)
        } else {
            s.roll(next).unwrap()
        };
        let review = view(&mut s, next, Default::default()).review.unwrap();
        assert_eq!(review.session, now.day);
        assert_eq!((review.universe, review.unknown, review.partial), (4, 3, 1));
        assert_eq!((review.missed, review.captured), (1, 0));
    }
}
#[test]
fn first_event_after_close_can_be_shutdown() {
    let dir = tempdir().unwrap();
    let before = at("20:59:30");
    let mut s = state(dir.path(), before);
    s.handle(
        before,
        Bars {
            day: before.day,
            symbol: "ALPHA".into(),
            bars: Some(bars(586)),
            backfill: false,
        },
    )
    .unwrap();
    s.flush().unwrap();
    assert!(
        s.journal
            .recent::<Option<RadarReview>>(before.day, "review")
            .unwrap()
            .is_none()
    );
    s.handle(at("21:00:01"), Stop).unwrap();
    s.flush().unwrap();
    let stored: RadarReview = s.journal.recent(before.day, "review").unwrap();
    assert_eq!((stored.partial, stored.unknown, stored.missed), (1, 1, 1));
}
#[test]
fn resume_next_session_finalizes_only_observed_evidence_even_on_a_half_day() {
    let dir = tempdir().unwrap();
    let before = Clock::at("2026-11-27T17:59:30Z".parse().unwrap(), &cfg());
    let mut s = state(dir.path(), before);
    assert_eq!(before.close, 780);
    s.handle(
        before,
        Bars {
            day: before.day,
            symbol: "ALPHA".into(),
            bars: Some(bars(779)),
            backfill: false,
        },
    )
    .unwrap();
    // Resume over the weekend before the first post-close tick.
    let next = Clock::at("2026-11-30T13:00:00Z".parse().unwrap(), &cfg());
    let mut s = s.roll(next).unwrap();
    let r = view(&mut s, next, Default::default());
    let review = r.review.unwrap();
    assert_eq!(review.session, before.day);
    assert_eq!((review.partial, review.complete, review.missed), (1, 0, 1));
    assert!(r.rows.iter().all(|row| row.latest.is_none()));
}
#[test]
fn merge_exact_flow_and_sort_outside_watchlist() {
    let dir = tempdir().unwrap();
    let start = at("14:30:00");
    let mut s = state(dir.path(), start);
    let now = at("14:50:00");
    for _ in 0..2 {
        let pulses = HashMap::from([(
            "FAR".to_owned(),
            Pulse {
                trades: 1,
                alert_count: 1,
                catalyst_ms: Some(now.ms),
                strength: 80,
                gross: "9007199254740993.123".parse().unwrap(),
                ..Default::default()
            },
        )]);
        s.handle(
            now,
            Trades(
                now.day,
                Batch {
                    pulses,
                    ..Default::default()
                },
            ),
        )
        .unwrap();
    }
    s.handle(now, Tick).unwrap();
    let response = view(
        &mut s,
        now,
        RadarQuery {
            symbol: Some("FAR".into()),
            ..Default::default()
        },
    );
    assert_eq!(response.rows[0].gross_premium, "18014398509481986.246");
    assert_eq!(response.rows[0].alert_count, 2);
    assert!(response.rows[0].selected_since.is_some());
    assert_eq!(response.totals.live, 0);
}
#[test]
fn archive_handles_databento_start_time_and_rejects_conflicts_and_linked_files() {
    let dir = tempdir().unwrap();
    let root = dir.path();
    let folder = root.join("market-radar/minutes");
    std::fs::create_dir_all(&folder).unwrap();
    let daily = root.join("market-radar/daily.csv");
    std::fs::write(&daily,"symbol,ts_event,open,high,low,close,volume\nSYNTH,2026-12-15T00:00:00Z,1,2,1,2,99\nSYNTH,2026-12-16T00:00:00Z,3,4,3,4,44\n").unwrap();
    let file = folder.join("2026-12-16.csv");
    std::fs::write(
        &file,
        "symbol,ts_event,open,high,low,close,volume\nSYNTH,2026-12-16T14:30:00Z,1,2,1,2,99\n",
    )
    .unwrap();
    let archive = store::Archive::load(root, at("21:02:00")).unwrap();
    assert_eq!(archive.daily.unwrap()["SYNTH"].len(), 1);
    assert!(archive.minutes.unwrap()["SYNTH"].contains_key(&571));
    std::fs::write(
        &file,
        "symbol,minute,open,high,low,close,volume\nSYNTH,571,1,2,1,2,99\nSYNTH,571,1,2,1,1,99\n",
    )
    .unwrap();
    assert!(store::Archive::load(root, at("21:02:00")).is_err());
    std::fs::remove_file(&file).unwrap();
    std::os::unix::fs::symlink(&daily, &file).unwrap();
    assert!(store::Archive::load(root, at("21:02:00")).is_err());
}
#[tokio::test]
async fn optional_private_route_rejects_unsupported_scope_or_missing_owner() {
    let dir = tempdir().unwrap();
    let app = crate::router(crate::AppState {
        data_root: dir.path().into(),
        research_root: dir.path().into(),
    });
    for (query, status) in [
        ("limit=0", 400),
        ("scope=everything", 400),
        ("symbol=%2F", 400),
        ("unknown=x", 400),
        ("offset=100001", 400),
        ("limit=10", 503),
    ] {
        let request = Request::builder()
            .uri(format!("/api/v1/market/radar?{query}"))
            .body(Body::empty())
            .unwrap();
        let result = app.clone().oneshot(request).await.unwrap();
        assert_eq!(result.status(), StatusCode::from_u16(status).unwrap());
    }
}
#[tokio::test]
async fn local_terminal_subscription_ack_then_clean_unsubscribe() {
    let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await.unwrap();
    let mut cfg = (*cfg()).clone();
    cfg.theta.as_mut().unwrap().stream_port = listener.local_addr().unwrap().port();
    let (tx, mut rx) = mpsc::channel(16);
    let (stop, shutdown) = watch::channel(false);
    let zero = watch::channel(Arc::default()).1;
    let task = tokio::spawn(theta::stream(Arc::new(cfg), tx, zero, shutdown));
    timeout(Duration::from_secs(5),async{
        let (socket,_)=listener.accept().await.unwrap();
        let mut ws=accept_async(socket).await.unwrap();
        let message=ws.next().await.unwrap().unwrap();
        let request:serde_json::Value=serde_json::from_slice(&message.into_data()).unwrap();
        assert_eq!(request["msg_type"],"STREAM_BULK");
        assert_eq!(request["sec_type"],"OPTION");
        assert_eq!(request["add"],true);
        let response=serde_json::json!({"header":{"type":"REQ_RESPONSE","status":"CONNECTED","response":"SUBSCRIBED","req_id":request["id"]}});
        ws.send(Message::Text(response.to_string().into())).await.unwrap();
        assert!(matches!(rx.recv().await,Some(Theta(FeedState::Connecting))));
        assert!(matches!(rx.recv().await,Some(Theta(FeedState::Connected))));
        stop.send_replace(true);
        let msg=ws.next().await.unwrap().unwrap();
        let end:serde_json::Value=serde_json::from_slice(&msg.into_data()).unwrap();
        assert_eq!(end["add"],false);
        task.await.unwrap();
    }).await.unwrap();
}

#[test]
fn only_forward_bars_can_emit_after_a_feed_gap() {
    let dir = tempdir().unwrap();
    let start = at("14:31:00");
    let day = start.day;
    let mut s = state(dir.path(), start);
    s.handle(start, Broker(FeedState::Connected)).unwrap();
    s.handle(start, Line(day, "ALPHA".into(), LineEvent::Open))
        .unwrap();
    let now = at("14:46:05");
    s.handle(
        now,
        Bars {
            day,
            symbol: "ALPHA".into(),
            bars: Some(bars(586)),
            backfill: false,
        },
    )
    .unwrap();
    let next = at("14:47:03");
    s.handle(
        next,
        Line(
            day,
            "ALPHA".into(),
            LineEvent::Last {
                ms: next.ms,
                price: "90".into(),
            },
        ),
    )
    .unwrap();
    s.handle(
        next,
        Bars {
            day,
            symbol: "ALPHA".into(),
            bars: Some(bars(587)),
            backfill: false,
        },
    )
    .unwrap();
    assert!(view(&mut s, next, Default::default()).signals.is_empty());
}
#[test]
fn capacity_probe_is_gradual_and_does_not_clear_other_lines() {
    let dir = tempdir().unwrap();
    let now = at("14:30:00");
    let mut s = state(dir.path(), now);
    s.handle(now, Broker(FeedState::Connected)).unwrap();
    s.handle(now, Line(now.day, "ALPHA".into(), LineEvent::Open))
        .unwrap();
    s.handle(now, Limit(now.day, 1)).unwrap();
    let r = view(&mut s, now, Default::default());
    assert_eq!(
        (
            r.totals.effective_capacity,
            r.totals.selected,
            r.totals.subscribed
        ),
        (1, 1, 1)
    );
    let later = at("14:31:00");
    s.handle(later, Tick).unwrap();
    let r = view(&mut s, later, Default::default());
    assert_eq!(
        (
            r.totals.effective_capacity,
            r.totals.selected,
            r.totals.subscribed
        ),
        (2, 2, 1)
    );
}
#[test]
fn local_holdings_never_accept_account_records_and_are_highest_priority() {
    let dir = tempdir().unwrap();
    let now = at("14:30:00");
    let mut s = state(dir.path(), now);
    let path = dir.path().join("market-radar/held.txt");
    std::fs::write(&path, "ALPHA,100,55\n").unwrap();
    assert!(store::protected(dir.path()).is_err());
    for prefix in ["U", "DU"] {
        std::fs::write(&path, format!("{prefix}{}", 1234567)).unwrap();
        assert!(store::protected(dir.path()).is_err());
    }
    std::fs::write(&path, "OTHER\nSYNTH\n").unwrap();
    s.handle(
        now,
        Held(now.day, Some(store::protected(dir.path()).unwrap())),
    )
    .unwrap();
    s.handle(now, Tick).unwrap();
    let r = view(
        &mut s,
        now,
        RadarQuery {
            scope: Some(RadarScope::Selected),
            ..Default::default()
        },
    );
    assert!(r.rows.iter().all(|v| v.locked));
    assert_eq!(r.totals.protected_overflow, 1);
}
#[test]
fn calendar_gaps_cannot_stitch_an_old_initialization_to_yesterday() {
    let cfg = cfg();
    let now = at("14:31:00");
    let mut prices = std::collections::BTreeMap::new();
    let mut d = session::prior(now.day, &cfg).unwrap();
    let bar = Bar::parse("5", "6", "4", "5", "1").unwrap();
    for _ in 0..30 {
        prices.insert(d, bar);
        d = session::prior(d, &cfg).unwrap();
    }
    assert!(
        store::screen(prices.clone(), now.day, &cfg)
            .unwrap()
            .rsi
            .is_some()
    );
    prices.remove(&"2026-12-14".parse::<NaiveDate>().unwrap());
    let screen = store::screen(prices, now.day, &cfg).unwrap();
    assert!(screen.rsi.is_none() && screen.atr.is_none());
    assert_eq!(screen.priority, 0);
}
#[test]
fn live_connections_survive_midnight_but_day_data_does_not() {
    let dir = tempdir().unwrap();
    let now = at("20:31:00");
    let mut s = state(dir.path(), now);
    s.handle(now, Theta(FeedState::Connected)).unwrap();
    s.handle(now, Broker(FeedState::Refused)).unwrap();
    s.handle(
        now,
        Expirations(
            now.day,
            Some([("SPXW".into(), now.day)].into_iter().collect()),
        ),
    )
    .unwrap();
    s.handle(now, Tick).unwrap();
    let r = view(
        &mut s,
        now,
        RadarQuery {
            symbol: Some("SPX".into()),
            ..Default::default()
        },
    );
    assert_eq!(r.rows[0].series[0].root, "SPXW");
    let next = Clock::at("2026-12-17T10:00:00Z".parse().unwrap(), &cfg());
    let mut s = s.roll(next).unwrap();
    let r = view(&mut s, next, Default::default());
    assert_eq!(r.theta, FeedState::Connected);
    assert_eq!(r.ib, FeedState::Refused);
    assert_eq!(r.totals.expiring, 0);
}

#[test]
fn final_startup_source_gets_a_fresh_allocation_before_hold_applies() {
    let mut config = (*cfg()).clone();
    config.core.clear();
    config.watch.clear();
    let config = Arc::new(config);
    let first = at("14:30:00");
    let dir = tempdir().unwrap();
    let journal = Journal::open(dir.path(), &config).unwrap();
    let mut s = State::new(
        first,
        config.clone(),
        journal,
        watch::channel(Targets::default()).0,
        watch::channel(Arc::default()).0,
    )
    .unwrap();
    let zero = ["AA", "BB"]
        .into_iter()
        .map(|name| (name.to_string(), first.day))
        .collect();
    s.handle(first, Expirations(first.day, Some(zero))).unwrap();
    s.handle(first, Tick).unwrap();
    let mut history = std::collections::BTreeMap::new();
    let mut day = first.day;
    for i in 0..25 {
        day = session::prior(day, &config).unwrap();
        let p = (10 + i).to_string();
        history.insert(day, Bar::parse(&p, &p, &p, &p, "2").unwrap());
    }
    let last = at("14:30:05");
    let data = store::Archive {
        daily: Some(HashMap::from([("PRE".into(), history)])),
        minutes: None,
    };
    s.handle(last, Archive(first.day, Some(data))).unwrap();
    s.handle(last, Tick).unwrap();
    let response = view(
        &mut s,
        last,
        RadarQuery {
            scope: Some(RadarScope::Selected),
            ..Default::default()
        },
    );
    assert_eq!(response.rows.len(), 2);
    assert!(response.rows.iter().any(|r| r.symbol == "PRE"));
}
#[test]
fn after_close_distinct_symbol_cap_survives_restart() {
    let dir = tempdir().unwrap();
    let now = at("21:05:00");
    let mut config = (*cfg()).clone();
    config.local = None;
    config.theta = None;
    config.ib.as_mut().unwrap().backfill = 1;
    let open = || {
        let (tx, plans) = watch::channel(Targets::default());
        let journal = Journal::open(dir.path(), &config).unwrap();
        (
            State::new(
                now,
                Arc::new(config.clone()),
                journal,
                tx,
                watch::channel(Arc::default()).0,
            )
            .unwrap(),
            plans,
        )
    };
    let (mut s, plans) = open();
    assert_eq!(plans.borrow().backfill, ["ALPHA"]);
    s.handle(
        now,
        Bars {
            day: now.day,
            symbol: "ALPHA".into(),
            bars: Some(bars(960)),
            backfill: true,
        },
    )
    .unwrap();
    drop(s);
    let (_s, plans) = open();
    assert!(plans.borrow().backfill.is_empty());
}

#[test]
fn partial_backfill_needs_full_rth_and_feed_gaps_survive_restart() {
    let dir = tempdir().unwrap();
    let now = at("21:05:00");
    let mut s = state(dir.path(), now);
    for status in [
        FeedState::Connected,
        FeedState::Offline,
        FeedState::Offline,
        FeedState::Connected,
    ] {
        s.handle(now, Theta(status)).unwrap();
    }
    s.handle(
        now,
        Trades(
            now.day,
            Batch {
                first_ms: Some(35_000_001),
                last_ms: Some(35_000_002),
                late: 3,
                ..Default::default()
            },
        ),
    )
    .unwrap();
    let mut first = bars(960);
    let last = first.split_off(&960);
    for (part, expected) in [(first, (0, 1)), (last, (1, 0))] {
        s.handle(
            now,
            Bars {
                day: now.day,
                symbol: "ALPHA".into(),
                bars: Some(part),
                backfill: true,
            },
        )
        .unwrap();
        let totals = view(&mut s, now, RadarQuery::default()).totals;
        assert_eq!((totals.backfilled, totals.backfill_errors), expected);
    }
    s.flush().unwrap();
    drop(s);
    let file = Journal::reader(dir.path(), &cfg()).unwrap();
    let coverage: alerts::RadarFlowCoverage = file.recent(now.day, "coverage").unwrap();
    assert_eq!(
        (coverage.first_ms, coverage.last_ms),
        (Some(35_000_001), Some(35_000_002))
    );
    assert_eq!(
        (coverage.late, coverage.connections, coverage.interruptions),
        (3, 2, 1)
    );
}

#[test]
fn after_hours_attempts_survive_restarts_and_other_sources_repair_missing_bars() {
    let cfg = cfg();
    let root = tempdir().unwrap();
    let start = at("21:06:00");
    let make = |now: Clock| {
        let (tx, plans) = watch::channel(Targets::default());
        let mut s = State::new(
            now,
            cfg.clone(),
            Journal::open(root.path(), &cfg).unwrap(),
            tx,
            watch::channel(Arc::default()).0,
        )
        .unwrap();
        s.handle(
            now,
            Event::Archive(
                now.day,
                Some(store::Archive {
                    daily: Some(Default::default()),
                    minutes: None,
                }),
            ),
        )
        .unwrap();
        s.handle(now, Expirations(now.day, Some(Default::default())))
            .unwrap();
        s.handle(now, Tick).unwrap();
        (s, plans)
    };
    let reserve = |s: &mut State, now: Clock, symbol: &str| {
        let (tx, mut rx) = oneshot::channel();
        s.handle(now, ReserveBackfill(now.day, symbol.into(), tx))
            .unwrap();
        rx.try_recv().unwrap()
    };
    let (mut s, plans) = make(start);
    assert!(plans.borrow().backfill.contains(&"ALPHA".to_owned()));
    assert!(reserve(&mut s, start, "ALPHA"));
    assert!(!reserve(&mut s, start, "ALPHA"));
    s.handle(
        start,
        Bars {
            day: start.day,
            symbol: "ALPHA".into(),
            backfill: true,
            bars: Some(bars(959)),
        },
    )
    .unwrap();
    assert!(reserve(&mut s, start, "BETA"));
    s.handle(start, StopBackfill(start.day, "BETA".into()))
        .unwrap();
    s.handle(
        start,
        Bars {
            day: start.day,
            symbol: "BETA".into(),
            backfill: true,
            bars: None,
        },
    )
    .unwrap();
    drop(s);
    let (mut s, _) = make(start);
    assert!(!reserve(&mut s, start, "ALPHA"));
    let later = at("21:08:00");
    assert!(!reserve(&mut s, later, "BETA"));
    assert_eq!(
        view(&mut s, later, RadarQuery::default())
            .totals
            .backfill_errors,
        2
    );
    s.handle(
        later,
        Event::Archive(
            later.day,
            Some(store::Archive {
                daily: None,
                minutes: Some(HashMap::from([("ALPHA".into(), bars(960).split_off(&960))])),
            }),
        ),
    )
    .unwrap();
    let summary = view(&mut s, later, RadarQuery::default()).totals;
    assert_eq!((summary.backfilled, summary.backfill_errors), (1, 1));
    drop(s);
    let (mut s, _) = make(later);
    let summary = view(&mut s, later, RadarQuery::default()).totals;
    assert_eq!((summary.backfilled, summary.backfill_errors), (1, 1));
    assert!(!reserve(&mut s, later, "ALPHA"));
}
#[test]
fn interrupted_jobs_still_count_against_per_day_request_budget() {
    let dir = tempdir().unwrap();
    let mut c = (*cfg()).clone();
    c.local = None;
    c.theta = None;
    c.ib.as_mut().unwrap().backfill = 1;
    for (stamp, expected) in [
        ("21:05:00", true),
        ("21:05:59", false),
        ("21:06:01", true),
        ("21:07:02", true),
        ("21:09:30", false),
    ] {
        let now = at(stamp);
        let mut s = State::new(
            now,
            Arc::new(c.clone()),
            Journal::open(dir.path(), &c).unwrap(),
            watch::channel(Targets::default()).0,
            watch::channel(Arc::default()).0,
        )
        .unwrap();
        let (tx, mut rx) = oneshot::channel();
        s.handle(now, ReserveBackfill(now.day, "ALPHA".into(), tx))
            .unwrap();
        assert_eq!(rx.try_recv().unwrap(), expected);
    }
}

#[test]
fn private_radar_file_has_one_owner_and_cannot_override_the_release() {
    use crate::config::Settings;
    use std::{
        collections::BTreeMap,
        fs,
        os::unix::fs::{PermissionsExt, symlink},
    };

    let tmp = tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let write = |name: &str, text: &str| fs::write(root.join(name), text).unwrap();
    write(
        "base.yaml",
        "api: {bind_host: 127.0.0.1, port: 1234}\npaths: {data_root: /isolated}\n",
    );
    write("cloudbox.yaml", "{}\n");
    let path = root.join("radar.yaml");
    let key = "FINANCE_MARKET_RADAR_FILE".to_owned();
    let mut env = BTreeMap::from([(key.clone(), path.display().to_string())]);
    assert!(Settings::load(&root, &env).is_err());
    let local = "local: {source: local, product: ohlcv, license: fixture, display_live: true, record_local: true, derive_non_display: true, backup_personal_drive: false}";
    write("radar.yaml", local);
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(Settings::load(&root, &env).is_err());
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    let cfg = Settings::load(&root, &env)
        .unwrap()
        .api
        .market_radar
        .unwrap();
    let attach = || {
        Owner::attach(
            &mut MarketReadSources::default(),
            Some(cfg.clone()),
            root.clone(),
            || panic!("unexpected IB configuration"),
        )
    };
    let owner = attach().unwrap().unwrap();
    let data = root.join("market-radar");
    assert_eq!(
        fs::metadata(&data).unwrap().permissions().mode() & 0o777,
        0o700
    );
    assert!(attach().is_err());
    drop(owner);
    assert!(attach().unwrap().is_some());
    fs::set_permissions(&data, fs::Permissions::from_mode(0o750)).unwrap();
    assert!(attach().is_err());
    assert_eq!(
        fs::metadata(&data).unwrap().permissions().mode() & 0o777,
        0o750
    );
    write(
        "cloudbox.yaml",
        &format!("api:\n  market_radar:\n    {local}\n"),
    );
    assert!(Settings::load(&root, &env).is_err());
    write("cloudbox.yaml", "{}\n");
    write("radar.yaml", &format!("{local}\napi: {{port: 9999}}"));
    assert!(Settings::load(&root, &env).is_err());
    write(
        "radar.yaml",
        &format!(
            "{local}\nib:\n  client_id: 96\n  access: {{source: ibkr, product: underlying, license: fixture, display_live: true, record_local: true, derive_non_display: true, backup_personal_drive: false}}"
        ),
    );
    env.insert("FERTILE_MARKET_SOURCE".into(), "replay".into());
    assert!(Settings::load(&root, &env).is_err());
    env.insert("FERTILE_MARKET_SOURCE".into(), "ib".into());
    assert!(Settings::load(&root, &env).is_ok());
    symlink(&path, root.join("link.yaml")).unwrap();
    env.insert(key.clone(), root.join("link.yaml").display().to_string());
    assert!(Settings::load(&root, &env).is_err());
    env.insert(key, "radar.yaml".into());
    assert!(Settings::load(&root, &env).is_err());
}

#[test]
fn intraday_history_denial_survives_restart_without_blocking_l1_or_charging_backfill() {
    let root = tempdir().unwrap();
    let now = at("15:50:00");
    let mut s = state(root.path(), now);
    s.handle(now, StopBackfill(now.day, "ALPHA".into()))
        .unwrap();
    drop(s);
    let (tx, rx) = watch::channel(Targets::default());
    let mut s = State::new(
        now,
        cfg(),
        Journal::open(root.path(), &cfg()).unwrap(),
        tx,
        watch::channel(Arc::default()).0,
    )
    .unwrap();
    s.handle(now, Tick).unwrap();
    assert!(rx.borrow().lines.contains(&"ALPHA".to_string()));
    assert!(rx.borrow().history_stopped.contains("ALPHA"));
    let result = view(&mut s, now, RadarQuery::default());
    assert!(
        result
            .rows
            .iter()
            .any(|r| r.symbol == "ALPHA" && r.history_stopped)
    );
    assert_eq!(result.totals.backfill_errors, 0);
    let after = at("21:06:00");
    s.handle(after, Tick).unwrap();
    assert!(!rx.borrow().backfill.contains(&"ALPHA".to_string()));
    s.handle(
        after,
        Bars {
            day: now.day,
            symbol: "ALPHA".into(),
            bars: Some(bars(960)),
            backfill: false,
        },
    )
    .unwrap();
    assert_eq!(
        view(&mut s, after, RadarQuery::default()).totals.backfilled,
        0
    );
}

#[test]
fn forced_eviction_of_held_expired_catalyst_does_not_duplicate_a_candidate() {
    let mut config = (*cfg()).clone();
    config.budget.hold_minutes = 60;
    config.core.clear();
    config.watch.clear();
    let cfg = Arc::new(config);
    let dir = tempdir().unwrap();
    let start = at("15:00:00");
    let mut s = State::new(
        start,
        cfg.clone(),
        Journal::open(dir.path(), &cfg).unwrap(),
        watch::channel(Targets::default()).0,
        watch::channel(Arc::default()).0,
    )
    .unwrap();
    let pulses = HashMap::from([(
        "FAR".into(),
        Pulse {
            trades: 1,
            alert_count: 1,
            last_ms: Some(start.ms),
            catalyst_ms: Some(start.ms),
            strength: 80,
            ..Default::default()
        },
    )]);
    s.handle(
        start,
        Trades(
            start.day,
            Batch {
                pulses,
                ..Default::default()
            },
        ),
    )
    .unwrap();
    s.handle(start, Tick).unwrap();
    let ready = at("15:01:00");
    s.handle(ready, Tick).unwrap();
    assert_eq!(view(&mut s, ready, Default::default()).totals.selected, 1);
    let later = at("15:31:00");
    s.handle(later, Limit(later.day, 0)).unwrap();
    for _ in 0..2 {
        let p = view(&mut s, later, Default::default());
        assert_eq!(
            (
                p.totals.candidates,
                p.totals.universe,
                p.totals.selected,
                p.rows.len()
            ),
            (1, 1, 0, 1)
        );
        assert_eq!(p.rows[0].symbol, "FAR");
        s.handle(later, Tick).unwrap();
    }
}

#[test]
fn paper_index_requires_an_unchanged_observed_forward_minute_and_policy() {
    let dir = tempdir().unwrap();
    let start = at("14:31:00");
    let day = start.day;
    let mut config = cfg().as_ref().clone();
    config.core = ["VIX".to_string()].into_iter().collect();
    let bytes = serde_yaml::to_string(&config).unwrap();
    let mut radar = State::new(
        start,
        Arc::new(config.clone()),
        Journal::open(dir.path(), &config).unwrap(),
        watch::channel(Targets::default()).0,
        watch::channel(Arc::default()).0,
    )
    .unwrap();
    radar.handle(start, Broker(FeedState::Connected)).unwrap();
    radar
        .handle(start, Line(day, "VIX".into(), LineEvent::Open))
        .unwrap();
    let last = |now: Clock| {
        Line(
            day,
            "VIX".into(),
            LineEvent::Last {
                ms: now.ms,
                price: "90".into(),
            },
        )
    };
    let minute_event = |m, backfill| Bars {
        day,
        symbol: "VIX".into(),
        bars: Some(bars(m)),
        backfill,
    };
    let read = |hms| {
        paper_index(
            dir.path(),
            bytes.as_bytes(),
            "VIX",
            at(hms).utc.timestamp_nanos_opt().unwrap(),
        )
    };
    let warm = at("14:45:05");
    radar.handle(warm, last(warm)).unwrap();
    radar.handle(warm, minute_event(585, true)).unwrap();
    assert!(read("14:45:00").unwrap().is_none());
    let now = at("14:46:05");
    radar.handle(now, last(now)).unwrap();
    radar.handle(now, minute_event(586, false)).unwrap();
    let obs = read("14:46:00").unwrap().unwrap();
    assert_eq!(obs["instrument_id"], "VIX.INDEX");
    assert_eq!(obs["close"], "90");
    assert_eq!(obs["volume"], "0");
    assert_eq!(obs["license"], "synthetic");
    assert_eq!(
        obs["seen_ns"],
        now.utc.timestamp_nanos_opt().unwrap().to_string()
    );
    let end = at("14:46:00").utc.timestamp_nanos_opt().unwrap();
    assert!(paper_index(dir.path(), bytes.as_bytes(), "ALPHA", end).is_err());
    assert!(paper_index(dir.path(), bytes.as_bytes(), "VIX", end + 1).is_err());
    config.watch.clear();
    assert!(
        paper_index(
            dir.path(),
            serde_yaml::to_string(&config).unwrap().as_bytes(),
            "VIX",
            end
        )
        .is_err()
    );
    radar
        .handle(
            now,
            Bars {
                day,
                symbol: "VIX".into(),
                backfill: false,
                bars: Some(
                    [(586, Bar::parse("89", "89", "89", "89", "0").unwrap())]
                        .into_iter()
                        .collect(),
                ),
            },
        )
        .unwrap();
    assert!(read("14:46:00").is_err());
    let late = at("14:47:05");
    radar
        .handle(late, Line(day, "VIX".into(), LineEvent::Delayed))
        .unwrap();
    radar.handle(late, minute_event(587, false)).unwrap();
    assert!(read("14:47:00").unwrap().is_none());
}

#[test]
fn omitting_core_never_creates_a_default_roster() {
    let mut config = serde_json::to_value(cfg().as_ref()).unwrap();
    config.as_object_mut().unwrap().remove("core");
    let parsed: Config = serde_json::from_value(config).unwrap();
    parsed.validate().unwrap();
    assert!(parsed.core.is_empty());
}

#[test]
fn no_index_receipts_after_disconnect_delayed_loss_of_owner_or_restart() {
    let start = at("14:31:00");
    let day = start.day;
    let mut settings = cfg().as_ref().clone();
    settings.core = ["VIX".to_string()].into_iter().collect();
    let bytes = serde_yaml::to_string(&settings).unwrap();
    for fault in [
        Line(day, "VIX".into(), LineEvent::Delayed),
        Line(day, "VIX".into(), LineEvent::Denied),
        Line(day, "VIX".into(), LineEvent::Closed),
        StopBackfill(day, "VIX".into()),
        Broker(FeedState::Offline),
        Stop,
    ] {
        let dir = tempdir().unwrap();
        let launch = || {
            State::new(
                start,
                Arc::new(settings.clone()),
                Journal::open(dir.path(), &settings).unwrap(),
                watch::channel(Targets::default()).0,
                watch::channel(Arc::default()).0,
            )
            .unwrap()
        };
        let mut radar = launch();
        radar.handle(start, Broker(FeedState::Connected)).unwrap();
        radar
            .handle(start, Line(day, "VIX".into(), LineEvent::Open))
            .unwrap();
        let publish = |s: &mut State, m, now: Clock| {
            s.handle(
                now,
                Line(
                    day,
                    "VIX".into(),
                    LineEvent::Last {
                        ms: now.ms,
                        price: "90".into(),
                    },
                ),
            )
            .unwrap();
            s.handle(
                now,
                Bars {
                    day,
                    symbol: "VIX".into(),
                    bars: Some(bars(m)),
                    backfill: false,
                },
            )
            .unwrap();
        };
        let read = |hms| {
            paper_index(
                dir.path(),
                bytes.as_bytes(),
                "VIX",
                at(hms).utc.timestamp_nanos_opt().unwrap(),
            )
        };
        let closed = at("14:46:05");
        publish(&mut radar, 586, closed);
        assert!(read("14:46:00").unwrap().is_some());
        let delayed = matches!(fault, Line(_, _, LineEvent::Delayed));
        let stop = matches!(fault, Stop);
        let rejected = matches!(fault, StopBackfill(_, _));
        radar.handle(closed, fault).unwrap();
        if stop {
            assert!(read("14:46:00").is_err());
        } else {
            assert!(read("14:46:00").unwrap().is_none());
        }
        if delayed {
            publish(&mut radar, 587, at("14:47:05"));
            assert!(read("14:47:00").unwrap().is_none());
            publish(&mut radar, 589, at("14:49:05"));
            assert!(read("14:49:00").unwrap().is_some());
        }
        if rejected {
            publish(&mut radar, 589, at("14:49:05"));
            assert!(read("14:49:00").unwrap().is_none());
        }
        drop(radar);
        assert!(read("14:49:00").is_err());
        let mut restarted = launch();
        assert!(read("14:49:00").unwrap().is_none());
        if rejected {
            let at_open = at("14:49:10");
            restarted
                .handle(at_open, Broker(FeedState::Connected))
                .unwrap();
            restarted
                .handle(at_open, Line(day, "VIX".into(), LineEvent::Open))
                .unwrap();
            publish(&mut restarted, 592, at("14:52:05"));
            assert!(read("14:52:00").unwrap().is_none());
        }
    }
}
