//! Offline writer policy using the same configuration transition as Owner.
use super::*;
use finance_ib::market::QuoteField::{self, *};

fn settings() -> Config {
    let mut config = (*cfg()).clone();
    config.ib.as_mut().unwrap().scanner = Some(config::Scanner::default());
    config.ib.as_mut().unwrap().protect_positions = true;
    config.core = ["SPY", "ES-20300315", "TICK-NYSE"].map(String::from).into();
    config.locked = ["QQQ", "VOL-NASD"].map(String::from).into();
    config.budget.lines = config.budget.reserve + 3;
    config.validate().unwrap();
    config.for_owner()
}

fn start(root: &Path, now: Clock) -> (State, watch::Receiver<Targets>) {
    let cfg = Arc::new(settings());
    let journal = Journal::open(root, &cfg).unwrap();
    let (tx, rx) = watch::channel(Targets::default());
    let mut state = State::new(now, cfg, journal, tx, watch::channel(Arc::default()).0).unwrap();
    state.handle(now, Broker(FeedState::Connected)).unwrap();
    (state, rx)
}

#[test]
fn static_lines_ignore_old_scanner_watch_positions_and_option_symbols_day_and_night() {
    let dir = tempdir().unwrap();
    let day = at("15:30:00").day;
    let (mut state, plans) = start(dir.path(), at("15:30:00"));
    state
        .handle(
            at("15:30:00"),
            Expirations(day, Some([("STOCK".into(), day)].into())),
        )
        .unwrap();
    state
        .handle(at("15:30:00"), Held(day, Some(["SYNTH".into()].into())))
        .unwrap();
    for now in [at("15:30:00"), at("21:05:00"), at("23:35:00")] {
        state.handle(now, Tick).unwrap();
        let plan = plans.borrow();
        assert!(plan.run && !plan.scan);
        assert!(plan.backfill.is_empty() && plan.scanner_ids.is_empty());
        assert_eq!(plan.lines, ["VOL-NASD", "ES-20300315", "TICK-NYSE"]);
        let page = view(&mut state, now, RadarQuery::default());
        assert_eq!(page.totals.selected, 3);
        assert_eq!(page.totals.expiring, 1);
        assert!(page.scanner.is_none() && page.budget.scanner.is_none());
        assert_eq!(
            page.budget.premarket + page.budget.expiring + page.budget.flow,
            0
        );
    }
    let (tx, mut rx) = oneshot::channel();
    state
        .handle(at("21:05:00"), ReserveBackfill(day, "SPY".into(), tx))
        .unwrap();
    assert!(!rx.try_recv().unwrap());
    let mut invalid = settings();
    invalid.budget.lines = 101;
    assert!(invalid.validate().is_err());
    invalid.budget.lines = invalid.budget.reserve + 1;
    assert!(invalid.validate().is_err());
}

fn quote(state: &mut State, now: Clock, s: &str, field: QuoteField, text: &str) {
    state
        .handle(
            now,
            Line(
                now.day,
                s.into(),
                LineEvent::Quote {
                    ms: now.ms,
                    field,
                    value: Some(text.parse().unwrap()),
                },
            ),
        )
        .unwrap();
}
fn row(state: &mut State, now: Clock, s: &str) -> RadarRow {
    view(
        state,
        now,
        RadarQuery {
            symbol: Some(s.into()),
            ..Default::default()
        },
    )
    .rows
    .remove(0)
}

#[test]
fn full_top_of_book_deltas_are_exact_and_session_scoped() {
    let dir = tempdir().unwrap();
    let now = at("23:40:00");
    let (mut state, _) = start(dir.path(), now);
    let s = "ES-20300315";
    let send =
        |state: &mut State, event| state.handle(now, Line(now.day, s.into(), event)).unwrap();
    send(&mut state, LineEvent::Open);
    for (field, text) in [
        (BidPrice, "12.25"),
        (BidSize, "2"),
        (AskPrice, "12.5"),
        (AskSize, "10"),
        (LastPrice, "12.25"),
        (LastSize, "1"),
        (CumulativeVolume, "9007199254740993"),
    ] {
        quote(&mut state, now, s, field, text);
    }
    let line = row(&mut state, now, s);
    assert_eq!(line.state, LineState::Live);
    let book = line.l1.unwrap();
    assert_eq!(book.bid.as_deref(), Some("12.25"));
    assert_eq!(book.bid_size.as_deref(), Some("2"));
    assert_eq!(book.ask.as_deref(), Some("12.5"));
    assert_eq!(book.ask_size.as_deref(), Some("10"));
    assert_eq!(book.last.as_deref(), Some("12.25"));
    assert_eq!(book.last_size.as_deref(), Some("1"));
    assert_eq!(book.cumulative_volume.as_deref(), Some("9007199254740993"));
    assert_eq!(book.volume_delta, None);
    for (volume, delta) in [
        ("9007199254740994", Some("1")),
        ("9007199254740994", Some("0")),
        ("3", None),
        ("5", Some("2")),
    ] {
        quote(&mut state, now, s, CumulativeVolume, volume);
        assert_eq!(
            row(&mut state, now, s).l1.unwrap().volume_delta.as_deref(),
            delta
        );
    }
    send(&mut state, LineEvent::Delayed);
    let delayed = row(&mut state, now, s);
    assert_eq!(delayed.state, LineState::Delayed);
    assert!(delayed.l1.is_none() && delayed.price.is_none());
    quote(&mut state, now, s, CumulativeVolume, "200");
    assert_eq!(row(&mut state, now, s).l1.unwrap().volume_delta, None);
    send(&mut state, LineEvent::Closed);
    send(&mut state, LineEvent::Open);
    quote(&mut state, now, s, CumulativeVolume, "301");
    let book = row(&mut state, now, s).l1.unwrap();
    assert!(book.volume_delta.is_none() && book.last.is_none() && book.bid.is_none());
}

#[test]
fn breadth_fields_are_live_without_inventing_a_last_trade() {
    let dir = tempdir().unwrap();
    let now = at("15:30:00");
    let (mut state, _) = start(dir.path(), now);
    for s in ["VOL-NASD", "TICK-NYSE"] {
        state
            .handle(now, Line(now.day, s.into(), LineEvent::Open))
            .unwrap();
    }
    for (field, value) in [(BidPrice, "120"), (AskPrice, "0"), (BidSize, "19")] {
        quote(&mut state, now, "VOL-NASD", field, value);
    }
    let line = row(&mut state, now, "VOL-NASD");
    assert_eq!(line.state, LineState::Live);
    assert!(line.price.is_none() && line.quote_ms.is_none());
    let book = line.l1.unwrap();
    assert_eq!(book.advancing.as_deref(), Some("120"));
    assert_eq!(book.declining.as_deref(), Some("0"));
    assert_eq!(book.unchanged.as_deref(), Some("19"));
    assert!(book.bid.is_none() && book.ask.is_none() && book.bid_size.is_none());
    for price in ["-451", "0"] {
        quote(&mut state, now, "TICK-NYSE", LastPrice, price);
        let tick = row(&mut state, now, "TICK-NYSE");
        assert_eq!(tick.state, LineState::Live);
        assert_eq!(tick.price.as_deref(), Some(price));
    }
}

#[test]
fn globex_midnight_keeps_its_line_and_baseline_but_new_session_starts_clean() {
    let dir = tempdir().unwrap();
    let now = at("23:40:00");
    let (mut state, plans) = start(dir.path(), now);
    let s = "ES-20300315";
    state
        .handle(now, Line(now.day, s.into(), LineEvent::Open))
        .unwrap();
    quote(&mut state, now, s, CumulativeVolume, "30");
    let next = Clock::at("2026-12-17T05:00:02Z".parse().unwrap(), &cfg());
    let mut state = state.roll(next).unwrap();
    assert!(plans.borrow().run);
    assert_eq!(row(&mut state, next, s).state, LineState::Subscribed);
    quote(&mut state, next, s, CumulativeVolume, "72");
    assert_eq!(
        row(&mut state, next, s).l1.unwrap().volume_delta.as_deref(),
        Some("42")
    );
    let evening = Clock::at("2026-12-17T23:00:01Z".parse().unwrap(), &cfg());
    quote(&mut state, evening, s, CumulativeVolume, "200");
    assert_eq!(row(&mut state, evening, s).l1.unwrap().volume_delta, None);
}

#[test]
fn trial_counts_only_approved_core_minutes_including_eligible_lines_without_quotes() {
    let dir = tempdir().unwrap();
    let now = Clock::at("2024-12-16T14:30:00Z".parse().unwrap(), &settings());
    let (mut state, _rx) = start(dir.path(), now);
    let symbols = ["ES-20300315", "TICK-NYSE", "VOL-NASD"];
    for symbol in symbols {
        state
            .handle(now, Line(now.day, symbol.into(), LineEvent::Open))
            .unwrap();
    }
    let raw: Config = serde_json::from_value(serde_json::to_value(settings()).unwrap()).unwrap();
    assert!(!raw.references_only);
    for i in 0..390 {
        let sample = Clock::at(now.utc + chrono::Duration::seconds(i * 60 + 20), &raw);
        for symbol in symbols {
            quote(&mut state, sample, symbol, LastPrice, "12.25");
        }
        state.handle(sample, Tick).unwrap();
    }
    state.flush().unwrap();
    let report = evidence(&raw, dir.path(), now.day, now.day).unwrap();
    assert_eq!(report["references_only"], true);
    assert_eq!(report["history"], false);
    assert_eq!(report["positions"], false);
    assert_eq!(report["boards"], serde_json::json!([]));
    let day = &report["sessions"][0];
    assert_eq!(day["same_config"], true);
    assert_eq!(day["references_only"], true);
    let counts = &day["evidence"]["minutes"];
    assert_eq!(counts["observed"], 390);
    assert_eq!(counts["core_slots"], 780);
    assert_eq!(counts["live_core_slots"], 780);
    assert_eq!(counts["live_slots"], 1170);

    let dir = tempdir().unwrap();
    let mut config = settings();
    config.core.insert("ES-20230317".to_owned());
    let journal = Journal::open(dir.path(), &config).unwrap();
    let mut state = State::new(
        now,
        Arc::new(config.clone()),
        journal,
        watch::channel(Targets::default()).0,
        watch::channel(Arc::default()).0,
    )
    .unwrap();
    state.handle(now, Broker(FeedState::Connected)).unwrap();
    let sample = Clock::at(now.utc + chrono::Duration::seconds(20), &config);
    state
        .handle(now, Line(now.day, "TICK-NYSE".to_owned(), LineEvent::Open))
        .unwrap();
    quote(&mut state, sample, "TICK-NYSE", LastPrice, "12.25");
    state.handle(sample, Tick).unwrap();
    state.flush().unwrap();
    let report = evidence(&config, dir.path(), now.day, now.day).unwrap();
    let counts = &report["sessions"][0]["evidence"]["minutes"];
    assert_eq!(counts["core_slots"], 2);
    assert_eq!(counts["live_core_slots"], 1);
}
