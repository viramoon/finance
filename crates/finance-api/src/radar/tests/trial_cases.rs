//! Offline, fixed session, no market connection or subscription.
use super::*;
use chrono::Days;
use finance_collector::radar::{
    bars,
    flow::{PrintKind, RadarAlert, TakerSide},
};
use finance_ib::market::{ScannerCode, ScannerListing};
use serde_json::{Value, json};

fn past(hms: &str) -> Clock {
    Clock::at(format!("2024-12-16T{hms}Z").parse().unwrap(), &cfg())
}

fn snapshot(root: &Path) -> Value {
    let day = past("14:30:00").day;
    evidence(&cfg(), root, day, day).unwrap()["sessions"][0].clone()
}

#[test]
fn trial_only_requires_realtime_coverage_when_the_stream_is_enabled() {
    let dir = tempdir().unwrap();
    let now = past("14:30:10");
    drop(state(dir.path(), now));
    let mut c = (*cfg()).clone();
    for expected in [true, false] {
        c.theta.as_mut().unwrap().history_only = !expected;
        let report = evidence(&c, dir.path(), now.day, now.day).unwrap();
        assert_eq!(report["theta"], expected);
    }
    c.theta = None;
    drop(Journal::open(dir.path(), &c).unwrap());
    assert_eq!(
        evidence(&c, dir.path(), now.day, now.day).unwrap()["theta"],
        false
    );
}

#[test]
fn evidence_is_once_per_minute_even_across_restart_and_marks_missing_trading_days() {
    let dir = tempdir().unwrap();
    let now = past("14:30:10");
    let mut s = state(dir.path(), now);
    for t in ["14:30:14", "14:30:15", "14:30:17", "14:30:59"] {
        s.handle(past(t), Tick).unwrap();
    }
    drop(s);
    let mut restarted = state(dir.path(), past("14:30:59"));
    restarted.handle(past("14:33:20"), Tick).unwrap();
    restarted.handle(past("21:03:45"), Tick).unwrap();
    let data = snapshot(dir.path());
    assert_eq!(data["evidence"]["minutes"]["observed"], 2);
    assert_eq!(data["evidence"]["minutes"]["largest_gap"], 2);
    assert_eq!(data["evidence"]["minutes"]["live"], 0);
    assert_eq!(data["evidence"]["review"]["complete"], 0);
    assert_eq!(data["same_config"], true);
    assert!(!data.to_string().contains("ALPHA"));
    let mut changed = (*cfg()).clone();
    changed.core.insert("GAMMA".into());
    let end = NaiveDate::from_ymd_opt(2024, 12, 25).unwrap();
    let report = evidence(&changed, dir.path(), now.day, end).unwrap();
    let days = report["sessions"].as_array().unwrap();
    assert_eq!(days.len(), 7);
    assert_eq!(days[0]["same_config"], false);
    let last = days.last().unwrap();
    assert_eq!(last["close_minute"], 780);
    assert!(last["evidence"].is_null());
    assert!(evidence(&cfg(), dir.path(), now.day - Days::new(62), now.day).is_err());
    assert!(evidence(&cfg(), dir.path(), end, now.day).is_err());
}

#[test]
fn live_vs_replay_is_complete_not_paged_and_late_revisions_replace_counts() {
    let dir = tempdir().unwrap();
    let early = past("14:30:00");
    let mut s = state(dir.path(), early);
    let day = early.day;
    s.handle(early, Broker(FeedState::Connected)).unwrap();
    s.handle(early, Line(day, "ALPHA".into(), LineEvent::Open))
        .unwrap();
    let now = past("14:46:20");
    s.handle(
        now,
        Line(
            day,
            "ALPHA".into(),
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
                symbol: "ALPHA".into(),
                bars: Some(bars(586)),
                backfill: false,
            },
        )
        .unwrap();
        s.handle(now, Tick).unwrap();
    }
    let after = past("21:05:00");
    for n in 1..=110 {
        s.handle(
            after,
            Bars {
                day,
                symbol: format!("FIX{n}"),
                bars: Some(bars(586)),
                backfill: true,
            },
        )
        .unwrap();
    }
    s.flush().unwrap();
    let a = snapshot(dir.path());
    let observed = &a["evidence"];
    assert_eq!(observed["minutes"]["live"], 1);
    assert_eq!(observed["minutes"]["ready"], 1);
    assert_eq!(observed["minutes"]["live_slots"], 1);
    assert!(observed["minutes"]["universe_slots"].as_u64().unwrap() >= 2);
    assert_eq!(observed["minutes"]["daily_ready_slots"], 0);
    assert_eq!(observed["minutes"]["core_slots"], 1);
    assert_eq!(observed["minutes"]["live_core_slots"], 1);
    assert_eq!(observed["minutes"]["selected_slots"], 2);
    assert_eq!(observed["minutes"]["motion"]["down"], 1);
    assert_eq!(
        observed["rules"]["rsi1m"],
        json!({
            "live_checks":1,"emitted":1,"detected":111,"captured":1,"replay_checks":111
        })
    );
    let mut corrected = bars(585);
    corrected.insert(586, corrected[&585]);
    s.handle(
        after,
        Bars {
            day,
            symbol: "ALPHA".into(),
            bars: Some(corrected),
            backfill: true,
        },
    )
    .unwrap();
    s.flush().unwrap();
    let b = snapshot(dir.path());
    assert_eq!(
        b["evidence"]["rules"]["rsi1m"],
        json!({
            "live_checks":1,"emitted":1,"detected":110,"captured":0,"replay_checks":111
        })
    );
    drop(s);
    let _restarted = state(dir.path(), after);
    assert_eq!(snapshot(dir.path()), b);
}

#[test]
fn every_rule_has_positive_and_quiet_comparisons_and_gaps_block_vwap() {
    let mut series = bars(650);
    for (t, bar) in &mut series {
        let p = if *t <= 645 { "100" } else { "80" };
        *bar = Bar::parse(p, p, p, p, "2").unwrap();
    }
    series.insert(651, Bar::parse("125", "125", "125", "125", "10").unwrap());
    let scan = bars::scan(&series, 651);
    assert_eq!(scan.evaluated[&Signal::Rsi1m], 66);
    assert_eq!(scan.evaluated[&Signal::Rsi5m], 1);
    assert_eq!(scan.evaluated[&Signal::Breakout], 61);
    assert_eq!(scan.evaluated[&Signal::VwapReclaim], 80);
    for signal in [
        Signal::Rsi1m,
        Signal::Rsi5m,
        Signal::Breakout,
        Signal::VwapReclaim,
    ] {
        assert!(
            scan.signals.iter().any(|(_, kind)| *kind == signal),
            "{signal:?}"
        );
    }
    series.remove(&572);
    let revised = bars::scan(&series, 651);
    assert!(!revised.evaluated.contains_key(&Signal::VwapReclaim));
    assert!(!revised.evaluated.contains_key(&Signal::Rsi5m));
}

#[test]
fn board_state_is_distinct_from_hits_and_tradable_lines() {
    let dir = tempdir().unwrap();
    let start = past("14:31:00");
    let mut config = (*cfg()).clone();
    let code = ScannerCode::DayGain;
    config.ib.as_mut().unwrap().scanner = Some(config::Scanner {
        codes: vec![code],
        rows: 50,
    });
    config.budget.scanner = Some(1);
    config.budget.premarket = 0;
    let config = Arc::new(config);
    let mut s = State::new(
        start,
        config.clone(),
        Journal::open(dir.path(), &config).unwrap(),
        watch::channel(Targets::default()).0,
        watch::channel(Arc::default()).0,
    )
    .unwrap();
    s.handle(start, Broker(FeedState::Connected)).unwrap();
    s.handle(
        start,
        Rankings(
            start.day,
            code,
            start.ms,
            vec![ScannerListing {
                symbol: "FOO".into(),
                con_id: 50,
                rank: 1,
            }],
        ),
    )
    .unwrap();
    s.handle(past("14:31:30"), Tick).unwrap();
    s.handle(past("14:35:35"), Tick).unwrap();
    let report = evidence(&config, dir.path(), start.day, start.day).unwrap();
    let boards = &report["sessions"][0]["evidence"]["minutes"]["boards"];
    assert_eq!(
        boards[serde_json::to_value(code).unwrap().as_str().unwrap()],
        json!({
            "active":1,"nonempty":1,"live":0
        })
    );
    assert!(!report.to_string().contains("FOO"));
}

#[test]
fn unique_alert_counts_outlive_the_underlying_journal_but_expire_too() {
    let dir = tempdir().unwrap();
    let now = past("14:30:30");
    let day = now.day;
    let mut s = state(dir.path(), now);
    let a = RadarAlert {
        symbol: "TEST".into(),
        root: "TEST".into(),
        session: day,
        expiry: day,
        ms: now.ms,
        condition: 18,
        exchange: 1,
        sequence: "42".into(),
        strike: "1".into(),
        right: "C".into(),
        kind: PrintKind::Block,
        taker: TakerSide::Unknown,
        contracts: "50".into(),
        price: "1".into(),
        premium_estimate: "5000".into(),
        bid: None,
        ask: None,
        quote_age_ms: None,
        inferred_dealer_change: None,
        cluster_premium: None,
    };
    let b = RadarAlert {
        kind: PrintKind::Sweep,
        sequence: "43".into(),
        ..a.clone()
    };
    for _ in 0..2 {
        s.journal
            .append_alerts(day, &[a.clone(), a.clone(), b.clone()])
            .unwrap();
    }
    s.handle(past("21:00:15"), Tick).unwrap();
    s.journal.prune(day + Days::new(15)).unwrap();
    assert!(s.journal.alerts(day, None).unwrap().is_empty());
    let current = snapshot(dir.path());
    assert_eq!(current["prints"], json!({"block":1,"sweep":1}));
    assert!(current["evidence"]["review"].is_object());
    s.journal.prune(day + Days::new(63)).unwrap();
    let expired = snapshot(dir.path());
    assert!(expired["evidence"].is_null());
    assert_eq!(expired["prints"], json!({}));
}

#[test]
fn export_refuses_public_or_missing_ledger_without_creating_one() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempdir().unwrap();
    let now = past("14:31:30");
    let path = dir.path().join("market-radar");
    assert!(evidence(&cfg(), dir.path(), now.day, now.day).is_err());
    assert!(!path.exists());
    std::fs::create_dir(&path).unwrap();
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
    let _writer = state(dir.path(), now);
    assert!(evidence(&cfg(), dir.path(), now.day, now.day).is_ok());
    std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755)).unwrap();
    assert!(evidence(&cfg(), dir.path(), now.day, now.day).is_err());
}

#[test]
fn restart_cannot_drop_an_unobserved_name_from_the_review_denominator() {
    let dir = tempdir().unwrap();
    let now = past("21:25:00");
    let mut s = state(dir.path(), now);
    s.handle(
        now,
        Held(now.day, Some(["EXTRA".into()].into_iter().collect())),
    )
    .unwrap();
    s.flush().unwrap();
    let before = snapshot(dir.path());
    assert_eq!(before["evidence"]["review"]["unknown"], 3);
    drop(s);
    let _restart = state(dir.path(), now);
    assert_eq!(
        snapshot(dir.path())["evidence"]["review"],
        before["evidence"]["review"]
    );
}

#[test]
fn local_trial_keeps_history_and_reads_legacy_evidence_without_inventing_mode() {
    let dir = tempdir().unwrap();
    let now = past("14:30:20");
    let mut config = (*cfg()).clone();
    config.ib = None;
    config.theta.as_mut().unwrap().history_only = true;
    let journal = Journal::open(dir.path(), &config).unwrap();
    let mut state = State::new(
        now,
        Arc::new(config.clone().for_owner()),
        journal,
        watch::channel(Targets::default()).0,
        watch::channel(Arc::default()).0,
    )
    .unwrap();
    state.handle(now, Tick).unwrap();
    state.flush().unwrap();
    drop(state);
    let journal = Journal::open(dir.path(), &config).unwrap();
    let mut old: Value = journal.recent(now.day, "trial").unwrap();
    old.as_object_mut().unwrap().remove("references_only");
    journal.persist(now.day, "trial", "recent", &old).unwrap();
    drop(journal);
    let report = evidence(&config, dir.path(), now.day, now.day).unwrap();
    assert_eq!(report["history"], true);
    assert_eq!(report["theta"], false);
    assert_eq!(report["ib"], false);
    assert!(report["sessions"][0]["references_only"].is_null());
    assert_eq!(report["sessions"][0]["same_config"], true);
    assert_eq!(report["sessions"][0]["evidence"]["minutes"]["observed"], 1);
}
