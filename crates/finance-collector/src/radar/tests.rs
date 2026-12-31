//! Synthetic, deterministic exchange events. No socket or captured data.
use super::{bars::*, flow::*, pool::*, *};
use chrono::{Days, NaiveDate};
use rust_decimal::Decimal as D;
use std::collections::{BTreeMap, HashMap, HashSet};

#[test]
fn scanner_reclaims_borrowed_seats_without_churning_protected_or_reserved_lines() {
    let mut plan = budget(4);
    plan.premarket = 1;
    plan.scanner = Some(1);
    let mut names = HashMap::from([
        (
            "KEEP".into(),
            Candidate {
                held: true,
                ..Default::default()
            },
        ),
        (
            "CORE".into(),
            Candidate {
                core: true,
                ..Default::default()
            },
        ),
        ("BEST".into(), candidate(45)),
        ("LOAN".into(), candidate(30)),
    ]);
    let mut pool = Pool::default();
    assert_eq!(pool.allocate(&names, 100, &plan).added.len(), 4);
    names.insert(
        "BOARD".into(),
        Candidate {
            scanner: 1,
            ..Default::default()
        },
    );
    let update = pool.allocate(&names, 500, &plan);
    assert_eq!(update.added, ["BOARD"]);
    assert_eq!(update.removed, ["LOAN"]);
    assert_eq!(pool.slots.len(), 4);
    assert_eq!(pool.slots["BOARD"].admitted_by, RadarGroup::Scanner);
    names.get_mut("BOARD").unwrap().scanner = 0;
    assert_eq!(pool.allocate(&names, 750, &plan).removed, ["BOARD"]);
    assert_eq!(pool.slots["CORE"].since_ms, 100);
    assert_eq!(pool.slots["KEEP"].since_ms, 100);
}

fn day() -> NaiveDate {
    NaiveDate::from_ymd_opt(2026, 12, 16).unwrap()
}
fn bar(price: i32) -> Bar {
    let p = D::from(price);
    Bar {
        open: p,
        low: p - D::ONE,
        high: p + D::ONE,
        close: p,
        volume: D::from(100),
    }
}
#[test]
fn daily_excludes_same_day_and_future_and_uses_wilder_threshold() {
    let mut prices = BTreeMap::new();
    for n in 0..=20 {
        prices.insert(day() - Days::new(21 - n), bar(100 + (n % 2) as i32));
    }
    prices.insert(day(), bar(2));
    prices.insert(day() + Days::new(1), bar(3));
    let result = daily(&prices, day()).unwrap();
    assert_eq!(result.close, "100");
    assert_eq!(result.ma_20.as_deref(), Some("100.5"));
    assert_eq!(result.atr.as_deref(), Some("2"));
    let p = positive_price(&result.oversold_at.unwrap()).unwrap();
    let mut current = bar(100);
    current.close = p;
    prices.insert(day(), current);
    let rsi = daily(&prices, day() + Days::new(1)).unwrap().rsi.unwrap();
    assert!((D::from_str_exact(&rsi).unwrap() - D::from(30)).abs() <= D::new(1, 5));
    assert_eq!(daily(&prices, day() + Days::new(15)).unwrap().priority, 0);
}
#[test]
fn scan_cannot_see_partial_bars_or_bridge_absent_minutes() {
    let mut data: BTreeMap<_, _> = (571..=650).map(|t| (t, bar(100))).collect();
    data.insert(650, bar(80));
    let before = scan(&data, 649);
    assert!(before.signals.is_empty());
    let scan_all = scan(&data, 650);
    assert!(scan_all.signals.contains(&(650, Signal::Rsi5m)));
    assert!(scan_all.signals.contains(&(650, Signal::Rsi1m)));
    assert!(session_bar(&data, 650).is_some());
    data.remove(&640);
    let partial = scan(&data, 650);
    assert_eq!(partial.contiguous, 10);
    let last = partial.latest.unwrap();
    assert!(last.vwap_estimate.is_none() && last.rsi_1m.is_none() && last.rsi_5m.is_none());
    assert!(session_bar(&data, 650).is_none());
    assert!(scan(&data, 0).latest.is_none());
}
#[test]
fn breakout_and_vwap_are_crossings_not_levels() {
    let mut data: BTreeMap<_, _> = (571..=595).map(|t| (t, bar(100))).collect();
    data.insert(
        591,
        Bar {
            volume: D::from(201),
            ..bar(105)
        },
    );
    data.insert(592, bar(105));
    assert_eq!(
        scan(&data, 592).signals,
        [(591, Signal::Breakout), (591, Signal::VwapReclaim)]
    );
    for row in data.values_mut() {
        row.volume = D::ZERO;
    }
    assert!(scan(&data, 592).signals.is_empty());
}

fn candidate(score: u16) -> Candidate {
    Candidate {
        premarket: Some(DailyScreen {
            priority: score,
            ..Default::default()
        }),
        ..Default::default()
    }
}
fn budget(n: u16) -> RadarBudget {
    RadarBudget {
        lines: n + 5,
        ..Default::default()
    }
}
#[test]
fn lock_overrides_hold_and_reserve_is_never_lent() {
    let mut names = HashMap::from([
        ("ALPHA".into(), candidate(12)),
        ("BETA".into(), candidate(18)),
    ]);
    let mut pool = Pool::default();
    let mut plan = pool.allocate(&names, 0, &budget(2));
    assert_eq!(plan.added.len(), 2);
    names.insert(
        "GAMMA".into(),
        Candidate {
            core: true,
            ..Default::default()
        },
    );
    plan = pool.allocate(&names, 1, &budget(2));
    assert_eq!(plan.removed, ["ALPHA"]);
    names.get_mut("ALPHA").unwrap().held = true;
    names.get_mut("BETA").unwrap().locked = true;
    plan = pool.allocate(&names, 2, &budget(2));
    assert_eq!(plan.removed, ["GAMMA"]);
    assert_eq!(plan.protected_overflow, 1);
    assert_eq!(pool.slots.len(), 2);
    assert!(pool.slots.contains_key("ALPHA"));
}
#[test]
fn borrowed_capacity_obeys_minimum_hold_and_score_margin() {
    let mut names = HashMap::from([("FIRST".into(), candidate(40))]);
    let mut pool = Pool::default();
    pool.allocate(&names, 0, &budget(1));
    names.insert("SECOND".into(), candidate(45));
    assert!(pool.allocate(&names, 900_001, &budget(1)).added.is_empty());
    names.insert("SECOND".into(), candidate(51));
    assert_eq!(pool.allocate(&names, 900_002, &budget(1)).added, ["SECOND"]);
    names.insert(
        "FLOW".into(),
        Candidate {
            flow: Pulse {
                catalyst_ms: Some(900_003),
                strength: 80,
                ..Pulse::default()
            },
            ..Candidate::default()
        },
    );
    assert!(pool.allocate(&names, 900_003, &budget(1)).added.is_empty());
    names.get_mut("FLOW").unwrap().flow.catalyst_ms = Some(1_800_000);
    assert_eq!(pool.allocate(&names, 1_800_002, &budget(1)).added, ["FLOW"]);
    assert!(
        !pool
            .allocate(&names, 3_600_010, &budget(1))
            .ranked
            .iter()
            .any(|(s, _)| s == "FLOW")
    );
}
#[test]
fn quotas_lend_and_return_capacity_without_duplicates() {
    let mut names = HashMap::new();
    for i in 0..120 {
        names.insert(format!("SYM{i}"), candidate(40));
    }
    for i in 0..25 {
        names.insert(
            format!("EXP{i}"),
            Candidate {
                expiring: true,
                ..Default::default()
            },
        );
    }
    let mut pool = Pool::default();
    let result = pool.allocate(&names, 1, &RadarBudget::default());
    assert_eq!(result.ranked.len(), 145);
    assert_eq!(pool.slots.len(), 95);
    assert_eq!(
        pool.slots
            .values()
            .filter(|a| a.group == RadarGroup::Expiring)
            .count(),
        15
    );
    pool.blocked_until.insert("EXP0".into(), 30);
    assert_eq!(
        pool.allocate(&names, 2, &RadarBudget::default()).removed,
        ["EXP0"]
    );
    assert_eq!(pool.slots.len(), 95);
}

const CONTRACT: &str = r#""contract":{"security_type":"OPTION","root":"SYNTH","expiration":20270319,"strike":25000,"right":"C"}"#;
fn trade(ms: u32, seq: i64, venue: u16, condition: u16, price: &str) -> String {
    format!(
        r#"{{"header":{{"status":"CONNECTED","type":"TRADE"}},{CONTRACT},"trade":{{"ms_of_day":{ms},"date":20261216,"exchange":{venue},"condition":{condition},"price":{price},"size":250,"sequence":{seq}}}}}"#
    )
}
fn quote(ms: u32, bid: &str, ask: &str) -> String {
    format!(
        r#"{{"header":{{"type":"QUOTE","status":"CONNECTED"}},{CONTRACT},"quote":{{"date":20261216,"ms_of_day":{ms},"bid":{bid},"ask":{ask},"bid_size":4,"ask_size":7}}}}"#
    )
}
fn ingest(tape: &mut Tape, line: &str, out: &mut Batch) -> FrameState {
    tape.ingest(
        line.as_bytes(),
        &FlowRules {
            day: day(),
            now_ms: 36002000,
            threshold: D::from(100000),
            multipliers: &BTreeMap::new(),
            zero: &HashSet::new(),
            next_session: None,
        },
        out,
    )
}
#[test]
fn zero_dte_counts_distinct_conditions_and_ignores_retransmissions() {
    let mut tape = Tape::default();
    let mut out = Batch::default();
    let day = NaiveDate::from_ymd_opt(2025, 11, 28).unwrap();
    let rules = FlowRules {
        day,
        now_ms: 34_200_027,
        threshold: 100000.into(),
        multipliers: &BTreeMap::new(),
        zero: &HashSet::new(),
        next_session: Some(day + Days::new(3)),
    };
    for condition in [18, 95] {
        let frame = trade(34_200_022, -15, 4, condition, "2")
            .replace("20270319", "20251128")
            .replace("20261216", "20251128")
            .replace(r#""size":250"#, r#""size":900"#);
        for expected in [FrameState::Trade, FrameState::Ignored] {
            assert_eq!(tape.ingest(frame.as_bytes(), &rules, &mut out), expected);
        }
    }
    let pulse = &out.pulses["SYNTH"];
    assert_eq!((pulse.trades, pulse.eligible_trades), (2, 2));
    assert_eq!(
        (pulse.zero_volume, pulse.eligible_zero_volume),
        (1800, 1800)
    );
    assert_eq!(pulse.gross, D::from(360000));
    assert_eq!(out.alerts.len(), 2);
}

#[test]
fn distant_expiry_signed_sequence_and_pretrade_nbbo_only() {
    let mut tape = Tape::default();
    let mut b = Batch::default();
    ingest(&mut tape, &quote(36000000, "4.00", "4.10"), &mut b);
    let msg = trade(36000002, -123, 1, 18, "4.10");
    assert_eq!(ingest(&mut tape, &msg, &mut b), FrameState::Trade);
    assert_eq!(ingest(&mut tape, &msg, &mut b), FrameState::Ignored);
    let a = &b.alerts[0];
    assert_eq!(a.premium_estimate, "102500");
    assert_eq!(a.taker, TakerSide::Buy);
    assert_eq!(a.inferred_dealer_change.as_deref(), Some("-250"));
    assert_eq!(a.quote_age_ms, Some(2));
    assert_eq!(a.strike, "25");
    assert_eq!(b.pulses["SYNTH"].zero_volume, 0);
    ingest(&mut tape, &trade(36000001, 2, 1, 18, "4.05"), &mut b);
    assert_eq!(b.alerts[1].taker, TakerSide::Unknown);
    ingest(&mut tape, &trade(36000003, 3, 1, 18, "4.00"), &mut b);
    assert_eq!(b.alerts[2].taker, TakerSide::Sell);
    ingest(&mut tape, &trade(36002000, 4, 1, 18, "4.10"), &mut b);
    assert_eq!(b.alerts[3].taker, TakerSide::Unknown);
}
#[test]
fn multi_exchange_cluster_is_one_alert_and_complex_print_does_not_promote() {
    let mut tape = Tape::default();
    let mut b = Batch::default();
    ingest(&mut tape, &quote(36000000, "2.2", "2.3"), &mut b);
    ingest(&mut tape, &trade(36000010, 1, 1, 18, "2.3"), &mut b);
    ingest(&mut tape, &trade(36000210, 2, 2, 18, "2.3"), &mut b);
    ingest(&mut tape, &trade(36000250, 3, 3, 18, "2.3"), &mut b);
    assert_eq!(b.alerts.len(), 1);
    assert_eq!(b.alerts[0].kind, PrintKind::Cluster);
    assert_eq!(b.alerts[0].cluster_premium.as_deref(), Some("115000"));
    let mut b = Batch::default();
    ingest(&mut tape, &trade(36000300, 4, 1, 131, "7"), &mut b);
    assert_eq!(b.alerts[0].kind, PrintKind::Complex);
    assert!(b.pulses["SYNTH"].catalyst_ms.is_none());
    assert_eq!(
        ingest(&mut tape, &trade(36000304, 5, 1, 40, "7"), &mut b),
        FrameState::Correction
    );
    assert_eq!(b.corrections, 1);
}
#[test]
fn no_quote_inference_after_disconnect_bad_or_future_book() {
    let mut tape = Tape::default();
    let mut b = Batch::default();
    ingest(&mut tape, &quote(36000009, "4", "4.1"), &mut b);
    ingest(&mut tape, &trade(36000008, 1, 1, 18, "4.1"), &mut b);
    tape.disconnected();
    ingest(&mut tape, &trade(36000010, 2, 1, 18, "4.1"), &mut b);
    ingest(&mut tape, &quote(36000011, "4", "4.1"), &mut b);
    ingest(&mut tape, &quote(36000012, "4", "4"), &mut b);
    ingest(&mut tape, &trade(36000013, 3, 1, 18, "4.1"), &mut b);
    assert!(
        b.alerts
            .iter()
            .all(|a| a.bid.is_none() && a.inferred_dealer_change.is_none())
    );
    assert_eq!(ingest(&mut tape, "broken", &mut b), FrameState::Invalid);
    assert_eq!(
        ingest(
            &mut tape,
            r#"{"header":{"type":"REQ_RESPONSE","status":"CONNECTED","response":"INVALID_PERMS"}}"#,
            &mut b
        ),
        FrameState::Refused
    );
}

#[test]
fn later_flow_cannot_rewrite_the_original_admission() {
    let mut names = HashMap::from([("FIRST".into(), candidate(40))]);
    let mut pool = Pool::default();
    pool.allocate(&names, 0, &budget(1));
    names.get_mut("FIRST").unwrap().flow = Pulse {
        catalyst_ms: Some(40),
        strength: 80,
        ..Default::default()
    };
    pool.allocate(&names, 41, &budget(1));
    assert_eq!(pool.slots["FIRST"].group, RadarGroup::Flow);
    assert_eq!(pool.slots["FIRST"].admitted_by, RadarGroup::Premarket);
    let hot = names.get_mut("FIRST").unwrap();
    hot.core = true;
    hot.manual = true;
    hot.expiring = true;
    names.insert(
        "LOCKED".into(),
        Candidate {
            locked: true,
            ..Default::default()
        },
    );
    pool.allocate(&names, 42, &budget(1));
    assert!(pool.slots.contains_key("LOCKED"));
    names.get_mut("LOCKED").unwrap().core = true;
    names.insert(
        "HELD".into(),
        Candidate {
            held: true,
            ..Default::default()
        },
    );
    pool.allocate(&names, 43, &budget(1));
    assert!(pool.slots.contains_key("HELD"));
}
#[test]
fn prints_fill_catalog_gaps_but_complex_legs_do_not_boost_expiry_scores() {
    let mut tape = Tape::default();
    let mut out = Batch::default();
    let rules = FlowRules {
        day: day(),
        now_ms: 36002000,
        threshold: 100000.into(),
        multipliers: &BTreeMap::new(),
        zero: &HashSet::new(),
        next_session: day().succ_opt(),
    };
    for (n, symbol, exp) in [
        (1, "SPXW", "20261216"),
        (2, "VIXW", "20261217"),
        (3, "VIX", "20261216"),
    ] {
        let line = trade(36000001, n, 1, 131, "8")
            .replace("SYNTH", symbol)
            .replace("20270319", exp);
        tape.ingest(line.as_bytes(), &rules, &mut out);
    }
    assert_eq!(out.expiring.len(), 2);
    for symbol in ["SPX", "VIX"] {
        assert_eq!(out.pulses[symbol].zero_volume, 250);
        assert_eq!(out.pulses[symbol].eligible_zero_volume, 0);
    }
}

#[test]
fn coverage_and_aggressor_conflicts_are_visible_but_not_signed() {
    let mut tape = Tape::default();
    let mut b = Batch::default();
    ingest(&mut tape, &quote(36000000, "4", "4.1"), &mut b);
    for (i, condition, price) in [(1, 145, "4"), (2, 146, "4.1"), (3, 145, "4.1")] {
        ingest(
            &mut tape,
            &trade(36000000 + i, i.into(), 1, condition, price),
            &mut b,
        );
    }
    for a in &b.alerts[..2] {
        assert_eq!(a.taker, TakerSide::Unknown);
        assert_eq!(a.inferred_dealer_change, None);
    }
    assert_eq!(b.alerts[2].taker, TakerSide::Buy);
    assert_eq!(
        ingest(&mut tape, &trade(35000000, 5, 1, 18, "4.1"), &mut b),
        FrameState::Ignored
    );
    assert_eq!(
        (b.first_ms, b.last_ms, b.late),
        (Some(36000001), Some(36000003), 1)
    );
}

#[test]
fn same_side_sweeps_slide_across_first_print_boundary_and_consume_once() {
    let mut tape = Tape::default();
    let mut b = Batch::default();
    let start = 36_000_000;
    ingest(&mut tape, &quote(start, "2.2", "2.3"), &mut b);
    for (offset, venue, price) in [
        (10, 1, "2.3"),
        (460, 1, "2.3"),
        (500, 3, "2.2"),
        (560, 2, "2.3"),
    ] {
        ingest(
            &mut tape,
            &trade(start + offset, i64::from(offset), venue, 18, price),
            &mut b,
        );
    }
    assert_eq!(b.alerts.len(), 1);
    assert_eq!(b.alerts[0].ms, start + 560);
    assert_eq!(b.alerts[0].cluster_premium.as_deref(), Some("115000"));
    ingest(&mut tape, &trade(start + 590, 5, 1, 18, "2.3"), &mut b);
    assert_eq!(b.alerts.len(), 1);
    ingest(&mut tape, &trade(start + 1000, 6, 1, 18, "2.2"), &mut b);
    assert_eq!(b.alerts.len(), 2);
    assert_eq!(b.alerts[1].cluster_premium.as_deref(), Some("110000"));
    assert_eq!(b.alerts[1].taker, TakerSide::Sell);
    ingest(&mut tape, &trade(start + 1091, 7, 2, 18, "2.3"), &mut b);
    assert_eq!(b.alerts.len(), 2);
    ingest(&mut tape, &trade(start + 1090, 8, 1, 18, "2.3"), &mut b);
    assert_eq!(b.alerts.len(), 2);
    tape.disconnected();
    ingest(&mut tape, &quote(start + 1100, "2.2", "2.3"), &mut b);
    ingest(&mut tape, &trade(start + 1150, 9, 1, 18, "2.3"), &mut b);
    assert_eq!(b.alerts.len(), 2);
}

#[test]
fn out_of_order_quotes_cannot_flip_a_trade_or_revive_a_locked_book() {
    let mut tape = Tape::default();
    let mut b = Batch::default();
    let start = 36_000_000;
    ingest(&mut tape, &quote(start + 100, "4", "4.10"), &mut b);
    assert_eq!(
        ingest(&mut tape, &quote(start + 50, "4.10", "4.20"), &mut b),
        FrameState::Ignored
    );
    ingest(&mut tape, &trade(start + 110, 1, 1, 18, "4.10"), &mut b);
    assert_eq!(b.alerts[0].taker, TakerSide::Buy);
    assert_eq!(b.alerts[0].quote_age_ms, Some(10));
    ingest(&mut tape, &quote(start + 200, "4.10", "4.10"), &mut b);
    ingest(&mut tape, &quote(start + 150, "4", "4.10"), &mut b);
    ingest(&mut tape, &trade(start + 210, 2, 1, 18, "4.10"), &mut b);
    assert_eq!(b.alerts[1].taker, TakerSide::Unknown);
    assert!(b.alerts[1].bid.is_none());
}

#[test]
fn handshake_ignores_early_prints_and_reconnect_deduplication_stops_at_midnight() {
    let mut tape = Tape::default();
    let mut b = Batch::default();
    let print = trade(36_000_010, 55, 3, 18, "5");
    assert_eq!(Tape::handshake(print.as_bytes()), FrameState::Ignored);
    assert_eq!(Tape::handshake(br#"{"header":{"type":"REQ_RESPONSE","req_id":4,"status":"CONNECTED","response":"SUBSCRIBED"}}"#),FrameState::Subscribed(4));
    assert_eq!(ingest(&mut tape, &print, &mut b), FrameState::Trade);
    tape.disconnected();
    assert_eq!(ingest(&mut tape, &print, &mut b), FrameState::Ignored);
    let next = day().succ_opt().unwrap();
    let rules = FlowRules {
        day: next,
        now_ms: 36_000_020,
        threshold: D::from(100000),
        multipliers: &BTreeMap::new(),
        zero: &HashSet::new(),
        next_session: None,
    };
    let print = print.replace("20261216", "20261217");
    let mut fresh = Batch::default();
    assert_eq!(
        tape.ingest(print.as_bytes(), &rules, &mut fresh),
        FrameState::Trade
    );
    assert_eq!(fresh.alerts.len(), 1);
    assert_eq!(fresh.alerts[0].session, next);
}

#[test]
fn scanner_grace_survives_multiple_allocations_even_with_a_daily_score() {
    let mut plan = budget(2);
    plan.premarket = 0;
    plan.scanner = Some(1);
    let mut names = HashMap::from([
        (
            "CORE".into(),
            Candidate {
                core: true,
                ..Default::default()
            },
        ),
        (
            "SELECTED".into(),
            Candidate {
                scanner: 50,
                ..candidate(5)
            },
        ),
        ("WARM".into(), candidate(40)),
    ]);
    let mut pool = Pool::default();
    pool.allocate(&names, 0, &plan);
    assert_eq!(pool.slots["SELECTED"].group, RadarGroup::Scanner);
    names.get_mut("SELECTED").unwrap().scanner = 0;
    pool.scanner_phase = ScannerPhase::Closing;
    for ts in [1_200_000, 1_202_000, 1_210_000] {
        pool.allocate(&names, ts, &plan);
        assert_eq!(pool.slots["SELECTED"].group, RadarGroup::Scanner);
    }
    pool.scanner_phase = ScannerPhase::Normal;
    pool.allocate(&names, 1_320_000, &plan);
    assert!(pool.slots.contains_key("WARM"));
}

#[test]
fn direction_coverage_counts_small_prints_quiet_books_and_deduplicates() {
    let mut tape = Tape::default();
    let mut b = Batch::default();
    ingest(&mut tape, &quote(36000000, "1.00", "1.10"), &mut b);
    for (ms, seq, condition, price) in [
        (36000001, 1, 18, "1.05"),
        (36000002, 2, 18, "1.10"),
        (36000002, 2, 18, "1.10"),
        (36000003, 3, 35, "1.10"),
        (36002000, 4, 18, "1.00"),
    ] {
        ingest(&mut tape, &trade(ms, seq, 1, condition, price), &mut b);
    }
    let v = &b.pulses["SYNTH"];
    assert_eq!(
        (v.trades, v.eligible_trades, v.fresh_books, v.signed_trades),
        (4, 3, 2, 1)
    );
    assert!(b.alerts.is_empty());
}

#[test]
fn thin_and_nonfirm_updates_clear_the_book_without_losing_trades() {
    let valid = quote(36000000, "2.2", "2.3");
    for invalid in [
        valid.replace(r#""bid_size":4"#, r#""bid_size":0"#),
        valid.replace(r#""ask_size":7"#, r#""ask_size":0"#),
        valid.replace(r#""ask_size":7"#, r#""ask_condition":21,"ask_size":7"#),
        valid.replace(r#""bid_size":4"#, r#""bid_condition":20,"bid_size":4"#),
        valid.replace(r#","ask_size":7"#, ""),
        quote(36000000, "2.3", "2.3"),
        quote(36000000, "2.4", "2.3"),
    ] {
        let mut tape = Tape::default();
        let mut batch = Batch::default();
        ingest(&mut tape, &valid, &mut batch);
        ingest(&mut tape, &invalid, &mut batch);
        ingest(&mut tape, &quote(35999999, "2.2", "2.3"), &mut batch);
        ingest(&mut tape, &trade(36000010, 1, 1, 18, "2.3"), &mut batch);
        ingest(&mut tape, &trade(36000210, 2, 2, 18, "2.3"), &mut batch);
        assert!(batch.alerts.is_empty());
        let pulse = &batch.pulses["SYNTH"];
        assert_eq!(pulse.trades, 2);
        assert_eq!(pulse.fresh_books, 0);
        assert_eq!(pulse.signed_trades, 0);
    }
}

#[test]
fn verified_trade_preserves_unknown_volume_and_never_clusters_across_terms() {
    let mut tape = Tape::default();
    let mut batch = Batch::default();
    let rules = FlowRules {
        day: day(),
        now_ms: 36002000,
        threshold: D::from(100),
        multipliers: &BTreeMap::from([("QQQ1".to_owned(), 100)]),
        zero: &HashSet::new(),
        next_session: None,
    };
    for (seq, point) in [(1, None), (1, Some(100)), (2, Some(50))] {
        let raw = trade(36000001, seq, 1, 18, "1.25")
            .replace("SYNTH", "QQQ1")
            .replace("\"size\":250", "\"size\":2");
        tape.ingest_verified(raw.as_bytes(), &rules, &mut batch, None, |native, _| {
            assert_eq!(native, "QQQ1:2027-03-19:25000:C");
            point.map(|n| (n, "verified".into()))
        });
    }
    let pulse = &batch.pulses["QQQ1"];
    assert_eq!(
        (
            pulse.trades,
            pulse.priced_contracts,
            pulse.unpriced_contracts,
            pulse.gross
        ),
        (2, 2, 2, D::from(125))
    );
    assert_eq!(batch.alerts.len(), 1);
    assert_eq!(batch.alerts[0].premium_estimate, "125");
}
