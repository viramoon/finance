//! Synthetic board ranks. No external data, credentials, sockets or prices.
use super::*;
use finance_collector::radar::pool::{RadarBudget, RadarGroup};
use finance_ib::market::{
    ScannerCode::{self, *},
    ScannerListing,
};

fn settings() -> Config {
    let mut config = (*cfg()).clone();
    config.ib.as_mut().unwrap().scanner = Some(config::Scanner {
        rows: 50,
        codes: vec![DayGain, HotVolume, IvGain],
    });
    config.budget.premarket = 0;
    config.budget.scanner = Some(1);
    config
}
fn open(root: &Path, now: Clock) -> (State, watch::Receiver<Targets>) {
    let cfg = Arc::new(settings());
    let journal = Journal::open(root, &cfg).unwrap();
    let (tx, rx) = watch::channel(Targets::default());
    let mut state = State::new(now, cfg, journal, tx, watch::channel(Arc::default()).0).unwrap();
    state.handle(now, Broker(FeedState::Connected)).unwrap();
    (state, rx)
}
fn batch(now: Clock, code: ScannerCode, rows: &[(&str, i32, u16)]) -> Event {
    Rankings(
        now.day,
        code,
        now.ms,
        rows.iter()
            .map(|&(symbol, con_id, rank)| ScannerListing {
                symbol: symbol.into(),
                con_id,
                rank,
            })
            .collect(),
    )
}
fn board(code: ScannerCode) -> RadarQuery {
    RadarQuery {
        board: Some(code),
        ..Default::default()
    }
}

#[test]
fn explicit_consent_count_rows_codes_and_budget_are_checked_offline() {
    assert!(cfg().scanner().is_none());
    assert!(cfg().capacity().scanner.is_none());
    let mut c = settings();
    c.budget = RadarBudget::default();
    let b = c.capacity();
    assert_eq!(
        (b.available(), b.scanner, b.premarket, b.flow),
        (95, Some(20), 15, 15)
    );
    for document in [
        "{codes: []}",
        "{codes: [TOP_PERC_GAIN, TOP_PERC_GAIN]}",
        "{rows: 0}",
        "{rows: 51}",
    ] {
        c.ib.as_mut().unwrap().scanner = Some(serde_yaml::from_str(document).unwrap());
        assert!(c.validate().is_err());
    }
    c.ib.as_mut().unwrap().scanner = Some(serde_yaml::from_str("{}").unwrap());
    assert_eq!(c.scanner().unwrap().codes, ScannerCode::DEFAULTS);
    c.validate().unwrap();
    c.ib.as_mut()
        .unwrap()
        .scanner
        .as_mut()
        .unwrap()
        .codes
        .push(Turnover);
    assert!(c.validate().is_err());
    for bad in ["{codes: [WHATEVER]}", "{location: OTC}", "{filters: []}"] {
        assert!(serde_yaml::from_str::<config::Scanner>(bad).is_err());
    }
    let mut c = settings();
    c.ib = None;
    assert!(c.validate().is_err());
    let mut c = settings();
    c.budget.scanner = Some(3);
    assert!(c.validate().is_err());
}
#[test]
fn boards_deduplicate_prioritize_and_filter_before_paging() {
    let dir = tempdir().unwrap();
    let early = at("14:15:00");
    let (mut s, plans) = open(dir.path(), early);
    assert!(!plans.borrow().scan);
    s.handle(early, batch(early, DayGain, &[("OLD", 10, 1)]))
        .unwrap();
    let now = at("14:30:01");
    s.handle(now, Tick).unwrap();
    assert!(plans.borrow().scan);
    s.handle(
        now,
        batch(
            now,
            DayGain,
            &[("ONES", 11, 5), ("TWOS", 12, 2), ("ALPHA", 13, 10)],
        ),
    )
    .unwrap();
    s.handle(now, batch(now, HotVolume, &[("ONES", 11, 1)]))
        .unwrap();
    s.handle(now, Board(now.day, IvGain, BoardState::Refused))
        .unwrap();
    let q = RadarQuery {
        limit: Some(1),
        offset: Some(1),
        ..board(DayGain)
    };
    let response = view(&mut s, now, q);
    assert_eq!(response.matched, 3);
    let scanner = response.scanner.unwrap();
    assert_eq!(
        (
            scanner.matched,
            scanner.selected,
            scanner.live,
            scanner.seen,
            scanner.multiple
        ),
        (3, 2, 0, 3, 1)
    );
    assert_eq!(scanner.boards[2].state, BoardState::Refused);
    assert_eq!(response.rows.len(), 1);
    let v = &response.rows[0];
    assert_eq!(v.symbol, "ONES");
    assert_eq!(v.group, RadarGroup::Scanner);
    assert_eq!(v.state, LineState::Pending);
    assert!(v.price.is_none());
    assert_eq!(v.scan_hits.as_ref().unwrap()[0].code, HotVolume);
    assert!(
        response
            .changes
            .iter()
            .any(|m| m.joined && m.symbol == "ONES" && m.scan_hit.as_ref().unwrap().rank == 1)
    );
    assert_eq!(plans.borrow().scanner_ids["ONES"], 11);
    let q = RadarQuery {
        scope: Some(RadarScope::Waiting),
        ..board(DayGain)
    };
    let v = view(&mut s, now, q);
    assert_eq!(v.matched, 1);
    assert_eq!(v.rows[0].symbol, "TWOS");
    let q = RadarQuery {
        focus: Some(RadarFocus::Multiple),
        ..board(DayGain)
    };
    assert_eq!(view(&mut s, now, q).matched, 1);
    let later = at("14:31:01");
    s.handle(later, batch(later, DayGain, &[("ONES", 11, 3)]))
        .unwrap();
    s.handle(later, batch(now, DayGain, &[("LATE", 14, 1)]))
        .unwrap();
    let v = view(&mut s, later, board(DayGain));
    let h = v.rows[0]
        .scan_hits
        .as_ref()
        .unwrap()
        .iter()
        .find(|h| h.code == DayGain)
        .unwrap();
    assert_eq!((h.rank, h.previous_rank, h.streak), (3, Some(5), 2));
    let final_time = at("14:32:01");
    for c in [HotVolume, DayGain] {
        s.handle(final_time, batch(final_time, c, &[])).unwrap();
    }
    let v = view(&mut s, final_time, board(DayGain));
    assert_eq!(v.matched, 0);
    assert_eq!(v.scanner.unwrap().boards[0].state, BoardState::Active);
    assert!(!plans.borrow().lines.contains(&"ONES".into()));
}

#[test]
fn stale_connection_conflicts_and_overnight_never_reconstitute_a_live_scan() {
    let dir = tempdir().unwrap();
    let now = at("15:00:00");
    let (mut s, _) = open(dir.path(), now);
    s.handle(now, batch(now, DayGain, &[("FRESH", 10, 1)]))
        .unwrap();
    assert_eq!(view(&mut s, now, board(DayGain)).matched, 1);
    let stale = at("15:03:00");
    let v = view(&mut s, stale, board(DayGain));
    assert_eq!(v.scanner.unwrap().boards[0].state, BoardState::Stale);
    assert_eq!(v.matched, 0);
    s.handle(stale, batch(stale, DayGain, &[("FRESH", 10, 2)]))
        .unwrap();
    let v = view(&mut s, stale, board(DayGain));
    assert_eq!(v.rows[0].scan_hits.as_ref().unwrap()[0].streak, 1);
    s.handle(stale, batch(stale, HotVolume, &[("FRESH", 11, 2)]))
        .unwrap();
    assert_eq!(view(&mut s, stale, board(DayGain)).matched, 0);
    s.handle(stale, Broker(FeedState::Offline)).unwrap();
    s.handle(stale, Broker(FeedState::Connected)).unwrap();
    assert_eq!(
        view(&mut s, stale, Default::default())
            .scanner
            .unwrap()
            .matched,
        0
    );
    let later = at("15:04:00");
    s.handle(later, batch(later, HotVolume, &[("FRESH", 10, 4)]))
        .unwrap();
    assert_eq!(view(&mut s, later, board(HotVolume)).matched, 1);
    s.handle(later, Confirmed(later.day, "FRESH".into(), 200))
        .unwrap();
    assert_eq!(view(&mut s, later, board(HotVolume)).matched, 0);
    drop(s);
    let (mut restored, plans) = open(dir.path(), later);
    let v = view(&mut restored, later, Default::default());
    let scan = v.scanner.unwrap();
    assert_eq!((scan.seen, scan.matched), (1, 0));
    assert!(v.totals.universe >= 3);
    let after = at("21:05:00");
    restored.handle(after, Tick).unwrap();
    assert!(!plans.borrow().scan);
    assert!(plans.borrow().backfill.contains(&"FRESH".into()));
    assert_eq!(plans.borrow().scanner_ids["FRESH"], 10);
    let next = Clock::at("2026-12-17T15:05:00Z".parse().unwrap(), &settings());
    let mut next_state = restored.roll(next).unwrap();
    next_state
        .handle(next, batch(later, HotVolume, &[("FRESH", 10, 4)]))
        .unwrap();
    let scan = view(&mut next_state, next, Default::default())
        .scanner
        .unwrap();
    assert_eq!((scan.seen, scan.matched), (0, 0));
}

#[test]
fn scanner_admission_is_attributed_to_the_emitted_signal_after_retirement() {
    let dir = tempdir().unwrap();
    let early = at("14:44:00");
    let (mut s, _) = open(dir.path(), early);
    let day = early.day;
    s.handle(early, batch(early, HotVolume, &[("MOVER", 33, 2)]))
        .unwrap();
    s.handle(early, Tick).unwrap();
    s.handle(early, Line(day, "MOVER".into(), LineEvent::Open))
        .unwrap();
    let now = at("14:46:05");
    s.handle(
        now,
        Line(
            day,
            "MOVER".into(),
            LineEvent::Last {
                price: "90".into(),
                ms: now.ms,
            },
        ),
    )
    .unwrap();
    s.handle(
        now,
        Bars {
            day,
            symbol: "MOVER".into(),
            bars: Some(bars(586)),
            backfill: false,
        },
    )
    .unwrap();
    let q = RadarQuery {
        focus: Some(RadarFocus::RapidDown),
        scope: Some(RadarScope::Live),
        ..board(HotVolume)
    };
    let v = view(&mut s, now, q);
    assert_eq!(v.scanner.unwrap().live, 1);
    assert_eq!(v.motion.unwrap().down, 1);
    assert_eq!(v.rows[0].move_3m_pct.as_deref(), Some("-10"));
    assert_eq!(v.signals[0].group, RadarGroup::Scanner);
    s.handle(now, Line(day, "MOVER".into(), LineEvent::Delayed))
        .unwrap();
    let v = view(&mut s, now, Default::default());
    assert_eq!(v.motion.unwrap().measured, 0);
    let after = at("21:04:00");
    s.handle(after, Tick).unwrap();
    let v = view(&mut s, after, Default::default());
    assert_eq!(v.scanner.unwrap().matched, 0);
    assert_eq!(v.review.unwrap().via_scanner, 1);
    drop(s);
    let (mut restored, _) = open(dir.path(), after);
    let v = view(&mut restored, after, Default::default());
    assert_eq!(v.review.unwrap().via_scanner, 1);
    assert!(
        v.changes
            .iter()
            .any(|m| m.scan_hit.as_ref().is_some_and(|h| h.rank == 2))
    );
}

#[test]
fn three_minute_monitor_requires_continuous_settled_fresh_closes() {
    let now = at("14:34:02");
    let mut b = bars(574);
    b.insert(574, Bar::parse("101", "101", "101", "101", "1").unwrap());
    let pct = scanner::move_pct(now, &b);
    assert_eq!(pct, Some(rust_decimal::Decimal::ONE));
    assert!(scanner::include(
        &RadarQuery {
            focus: Some(RadarFocus::RapidUp),
            ..Default::default()
        },
        &[],
        pct
    ));
    for stamp in ["14:34:01", "14:35:31", "21:00:00"] {
        assert_eq!(scanner::move_pct(at(stamp), &b), None);
    }
    b.remove(&573);
    assert_eq!(scanner::move_pct(now, &b), None);
}
#[test]
fn full_ten_boards_have_separate_line_budget_and_no_overflow() {
    let dir = tempdir().unwrap();
    let mut c = settings();
    c.ib.as_mut().unwrap().scanner = Some(Default::default());
    c.budget = RadarBudget::default();
    let now = at("15:30:00");
    let journal = Journal::open(dir.path(), &c).unwrap();
    let (tx, plans) = watch::channel(Targets::default());
    let mut s = State::new(
        now,
        Arc::new(c),
        journal,
        tx,
        watch::channel(Arc::default()).0,
    )
    .unwrap();
    s.handle(now, Broker(FeedState::Connected)).unwrap();
    for (j, code) in ScannerCode::DEFAULTS.into_iter().enumerate() {
        let rows = (1..=50u16)
            .map(|r| ScannerListing {
                symbol: format!("SYN{j}X{r}"),
                con_id: 100 * j as i32 + i32::from(r),
                rank: r,
            })
            .collect();
        s.handle(now, Rankings(now.day, code, now.ms, rows))
            .unwrap();
    }
    let v = view(
        &mut s,
        now,
        RadarQuery {
            focus: Some(RadarFocus::Scanned),
            limit: Some(100),
            ..Default::default()
        },
    );
    let counts = v.scanner.unwrap();
    assert_eq!(
        (counts.matched, counts.live, v.matched, v.rows.len()),
        (500, 0, 500, 100)
    );
    assert_eq!(v.totals.selected, 95);
    assert_eq!(plans.borrow().lines.len(), 95);
    assert!(plans.borrow().lines.contains(&"ALPHA".into()));
    assert!(
        counts
            .boards
            .iter()
            .all(|b| b.matched == 50 && b.state == BoardState::Active)
    );
}

#[test]
fn staggered_boards_get_a_short_settling_window_on_open_and_reconnect() {
    let dir = tempdir().unwrap();
    let (mut s, _) = open(dir.path(), at("14:15:00"));
    for (start, second) in [("14:30:00", "14:30:05"), ("15:31:00", "15:31:06")] {
        let first = at(start);
        s.handle(first, Broker(FeedState::Offline)).unwrap();
        s.handle(first, Broker(FeedState::Connected)).unwrap();
        s.handle(first, batch(first, DayGain, &[("FIRST", 1, 41)]))
            .unwrap();
        s.handle(first, Tick).unwrap();
        assert!(
            view(&mut s, first, board(DayGain)).rows[0]
                .selected_since
                .is_some()
        );
        let late = at(second);
        s.handle(late, batch(late, IvGain, &[("LATER", 2, 1)]))
            .unwrap();
        assert!(
            view(&mut s, late, board(IvGain)).rows[0]
                .selected_since
                .is_some()
        );
        assert!(
            view(&mut s, late, board(DayGain)).rows[0]
                .selected_since
                .is_none()
        );
        assert!(
            view(&mut s, late, Default::default())
                .rows
                .iter()
                .any(|r| r.core && r.selected_since.is_some())
        );
    }
}

#[test]
fn retire_rankings_at_close_but_finish_the_last_bar_and_then_release() {
    let dir = tempdir().unwrap();
    let t = at("20:58:20");
    let (mut s, plans) = open(dir.path(), t);
    let d = t.day;
    s.handle(t, batch(t, DayGain, &[("CLOSER", 2, 1)])).unwrap();
    s.handle(t, Tick).unwrap();
    s.handle(t, Line(d, "CLOSER".into(), LineEvent::Open))
        .unwrap();
    let before = at("20:59:59");
    s.handle(
        before,
        Line(
            d,
            "CLOSER".into(),
            LineEvent::Last {
                ms: before.ms,
                price: "90".into(),
            },
        ),
    )
    .unwrap();
    s.handle(before, batch(before, HotVolume, &[("LAST", 3, 1)]))
        .unwrap();
    let close = at("21:00:00");
    s.handle(close, Tick).unwrap();
    let v = view(&mut s, close, Default::default());
    let scanner = v.scanner.unwrap();
    assert_eq!((scanner.seen, scanner.matched), (2, 0));
    assert!(!plans.borrow().scan);
    assert!(plans.borrow().lines.contains(&"CLOSER".into()));
    assert!(!plans.borrow().lines.contains(&"LAST".into()));
    let mut data = bars(960);
    data.insert(960, Bar::parse("70", "70", "70", "70", "3").unwrap());
    // A flat warm-up keeps the final RSI crossing unambiguous.
    for b in data.values_mut().take(389) {
        *b = Bar::parse("100", "100", "100", "100", "1").unwrap();
    }
    let settled = at("21:00:05");
    s.handle(
        settled,
        Bars {
            day: d,
            symbol: "CLOSER".into(),
            bars: Some(data),
            backfill: false,
        },
    )
    .unwrap();
    let v = view(&mut s, settled, Default::default());
    assert!(
        v.signals.iter().any(|e| e.minute == 960
            && e.signal == Signal::Rsi1m
            && e.group == RadarGroup::Scanner)
    );
    s.handle(at("21:02:00"), Tick).unwrap();
    assert!(plans.borrow().lines.is_empty());
}

#[test]
fn wrong_scan_identity_does_not_poison_a_later_confirmation_or_independent_backfill() {
    let dir = tempdir().unwrap();
    let a = at("15:40:00");
    let (mut s, _) = open(dir.path(), a);
    s.handle(a, batch(a, DayGain, &[("ALPHA", 7, 1), ("BETA", 8, 2)]))
        .unwrap();
    s.handle(a, Confirmed(a.day, "ALPHA".into(), 10)).unwrap();
    s.handle(a, Confirmed(a.day, "BETA".into(), 20)).unwrap();
    assert_eq!(view(&mut s, a, board(DayGain)).matched, 0);
    let b = at("15:41:00");
    s.handle(b, batch(b, DayGain, &[("ALPHA", 10, 4)])).unwrap();
    assert_eq!(view(&mut s, b, board(DayGain)).rows[0].symbol, "ALPHA");
    drop(s);
    let (mut s, plans) = open(dir.path(), b);
    s.handle(at("21:08:00"), Tick).unwrap();
    assert!(!plans.borrow().scanner_ids.contains_key("BETA"));
    assert!(plans.borrow().backfill.contains(&"BETA".into()));
}

#[test]
fn last_rank_batch_survives_disconnect_and_daily_restart_without_becoming_live() {
    let dir = tempdir().unwrap();
    let t = at("20:59:59");
    let (mut s, _) = open(dir.path(), t);
    s.handle(t, batch(t, DayGain, &[("FINAL", 7, 1)])).unwrap();
    s.handle(t, Broker(FeedState::Offline)).unwrap();
    drop(s);
    let (mut s, _) = open(dir.path(), t);
    let scanner = view(&mut s, t, Default::default()).scanner.unwrap();
    assert_eq!((scanner.seen, scanner.matched), (1, 0));
}

#[test]
fn polling_between_batches_never_creates_a_different_allocation() {
    fn run(poll: bool) -> Targets {
        let dir = tempdir().unwrap();
        let first = at("15:00:00");
        let (mut s, mut plans) = open(dir.path(), first);
        s.handle(first, batch(first, HotVolume, &[])).unwrap();
        let later = at("15:01:00");
        s.handle(later, batch(later, DayGain, &[("LOW", 43, 50)]))
            .unwrap();
        plans.borrow_and_update();
        if poll {
            view(&mut s, later, board(DayGain));
            assert!(!plans.has_changed().unwrap());
        }
        s.handle(later, batch(later, IvGain, &[("HIGH", 42, 1)]))
            .unwrap();
        s.handle(later, Tick).unwrap();
        plans.borrow().clone()
    }
    assert_eq!(run(true), run(false));
}

#[test]
fn scanner_group_checks_identity_even_with_other_data_and_can_readmit_independently() {
    let dir = tempdir().unwrap();
    let t = at("15:01:00");
    let mut c = settings();
    c.watch.insert("BEFORE".into());
    let journal = Journal::open(dir.path(), &c).unwrap();
    let (tx, plans) = watch::channel(Targets::default());
    let mut s = State::new(
        t,
        Arc::new(c),
        journal,
        tx,
        watch::channel(Arc::default()).0,
    )
    .unwrap();
    s.handle(t, Broker(FeedState::Connected)).unwrap();
    assert!(!plans.borrow().lines.contains(&"BETA".into()));
    s.handle(t, batch(t, DayGain, &[("BETA", 5, 1)])).unwrap();
    assert_eq!(plans.borrow().scanner_ids.get("BETA"), Some(&5));
    s.handle(t, Confirmed(t.day, "BETA".into(), 99)).unwrap();
    let v = view(&mut s, t, Default::default());
    assert_eq!(v.scanner.unwrap().matched, 0);
    assert!(!plans.borrow().scanner_ids.contains_key("BETA"));
    assert!(v.changes.iter().any(|m| m.symbol == "BETA" && !m.joined));
    assert!(
        v.rows
            .iter()
            .any(|r| r.symbol == "BETA" && r.group == RadarGroup::Premarket)
    );
}

#[test]
fn a_read_can_hide_expired_hits_but_only_the_next_tick_releases_an_identity_conflict() {
    let dir = tempdir().unwrap();
    let a = at("15:00:00");
    let b = at("15:01:00");
    let expiry = at("15:03:00");
    let (mut s, mut plans) = open(dir.path(), a);
    s.handle(a, batch(a, DayGain, &[("CANDIDATE", 10, 1)]))
        .unwrap();
    s.handle(b, batch(b, HotVolume, &[("CANDIDATE", 20, 1)]))
        .unwrap();
    plans.borrow_and_update();
    let v = view(&mut s, expiry, board(HotVolume));
    assert_eq!(v.matched, 0);
    let scan = v.scanner.unwrap();
    assert_eq!(
        (scan.boards[0].state, scan.boards[1].matched),
        (BoardState::Stale, 0)
    );
    assert!(!plans.has_changed().unwrap());
    s.handle(expiry, Tick).unwrap();
    let v = view(&mut s, expiry, board(HotVolume));
    assert_eq!(v.matched, 1);
    assert_eq!(v.scanner.unwrap().boards[1].matched, 1);
}
