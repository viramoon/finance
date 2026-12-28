//! Deterministic, synthetic US sessions. Never open a Gateway.
use super::*;
use crate::radar::tests::cfg;
use finance_collector::radar::bars::Bar;
use tempfile::tempdir;
const SCHEMA: &str = include_str!("../../../../../sql/market-minutes.sql");

fn clock(utc: &str) -> Clock {
    Clock::at(utc.parse().unwrap(), &cfg())
}

fn make(count: usize) -> (tempfile::TempDir, Store) {
    let dir = tempdir().unwrap();
    let mut config = (*cfg()).clone();
    config.ib.as_mut().unwrap().full_market = Some(Default::default());
    config.validate().unwrap();
    let config = Arc::new(config);
    assert!(Store::check(dir.path(), &config).is_err());
    read_store::private_directory(dir.path(), Path::new("market-radar"), true).unwrap();
    {
        let mut db = Connection::open(dir.path().join(DB)).unwrap();
        db.execute_batch(SCHEMA).unwrap();
        db.execute("INSERT INTO handoff VALUES(1,1,NULL,'synthetic','hash','2025-11-26','2025-11-26','2025-11-26','roster',0,1,'{}')",[]).unwrap();
        let tx = db.transaction().unwrap();
        {
            let mut stmt=tx.prepare("INSERT INTO listings(symbol,venue,asset,since,con_id) VALUES(?1,'NASDAQ',?2,'2025-11-26',?3)").unwrap();
            for i in 0..count {
                stmt.execute(params![
                    format!("SYN{i:05}"),
                    if i % 2 == 0 { "stock" } else { "etf" },
                    i as i32 + 1
                ])
                .unwrap();
            }
        }
        tx.commit().unwrap();
    }
    let store = Store::open(dir.path(), config).unwrap().unwrap();
    (dir, store)
}
fn page(job: &Job, start: u16, end: u16) -> Page {
    let bar = Bar::parse("12.125", "12.13", "12.1", "12.11", "7").unwrap();
    Page {
        day: job.day,
        symbol: job.symbol.clone(),
        identity: Identity {
            venue: "ISLAND".to_string(),
            con_id: job.con_id.unwrap(),
        },
        minutes: (start..=end).map(|m| (m, bar)).collect(),
    }
}

#[test]
fn today_is_ready_before_deep_history_without_advancing_the_contiguous_cursor() {
    let (dir, mut store) = make(1);
    let now = clock("2025-12-08T15:31:03Z");
    store.plan(now).unwrap();
    assert_eq!(store.planned.to_string(), "2025-11-28");
    let observed = Page {
        day: now.day,
        symbol: "SYN00000".into(),
        identity: Identity {
            venue: "NASDAQ".into(),
            con_id: 1,
        },
        minutes: Minutes::from([(571, Bar::parse("1", "2", "1", "2", "9").unwrap())]),
    };
    store.save(&observed, None, now.utc).unwrap();
    let cfg = store.cfg.clone();
    drop(store);
    let mut store = Store::open(dir.path(), cfg).unwrap().unwrap();
    for _ in 0..5 {
        store.plan(now).unwrap();
    }
    assert_eq!(store.planned, now.day);
    assert_eq!(
        store
            .db
            .query_row("SELECT actual FROM jobs WHERE day='2025-12-08'", [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap(),
        1
    );
    assert_eq!(
        store
            .db
            .query_row("SELECT count(*) FROM jobs", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        7
    );
}

#[test]
fn explicit_references_resume_without_changing_equity_membership() {
    let (dir, db) = make(1);
    let base = db.cfg.clone();
    let mut settings = (*base).clone();
    let first: NaiveDate = "2025-11-25".parse().unwrap();
    let refs = &mut settings
        .ib
        .as_mut()
        .unwrap()
        .full_market
        .as_mut()
        .unwrap()
        .references;
    refs.insert("VIX".into(), first);
    refs.insert("VX-20251126".into(), first);
    settings.validate().unwrap();
    let configured = Arc::new(settings.clone());
    drop(db);
    let mut db = Store::open(dir.path(), configured.clone())
        .unwrap()
        .unwrap();
    let count = |s: &Store, sql: &str| s.db.query_row(sql, [], |r| r.get::<_, u32>(0)).unwrap();
    let mut changed = settings.clone();
    changed
        .ib
        .as_mut()
        .unwrap()
        .venues
        .insert("VIX".into(), "NYSE".into());
    changed.validate().unwrap();
    assert!(Store::check(dir.path(), &changed).is_err());
    // Independent of the equity handoff on the 26th. No expired morning page.
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM jobs WHERE asset='future' AND venue='CFE'"
        ),
        1
    );
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM jobs WHERE asset='index' AND venue='CBOE'"
        ),
        2
    );
    assert_eq!(count(&db, "SELECT count(*) FROM listings"), 1);
    let now = clock("2025-11-28T15:31:03Z");
    db.plan(now).unwrap();
    assert_eq!(
        count(&db, "SELECT count(*) FROM jobs WHERE expected=210"),
        2
    );
    let job = db.reserve(now).unwrap().unwrap();
    assert_eq!(job.symbol, "VIX");
    db.failure(&job, &MarketError::NotEntitled, now.utc.timestamp_millis())
        .unwrap();
    drop(db);
    let mut db = Store::open(dir.path(), base).unwrap().unwrap();
    assert_eq!(
        count(
            &db,
            "SELECT count(*) FROM jobs WHERE cause='unselected' AND due_ms IS NULL"
        ),
        3
    );
    assert_eq!(
        count(&db, "SELECT count(*) FROM jobs WHERE due_ms IS NOT NULL"),
        1
    );
    let request = Request {
        day: now.day,
        symbol: "VIX".into(),
        identity: Some(Identity {
            venue: "CBOE".into(),
            con_id: 123,
        }),
        attempt: None,
    };
    assert!(
        Store::permission(&db.db, &request, now.utc.timestamp_millis())
            .unwrap()
            .is_ok()
    );
    db.db
        .execute(
            "UPDATE jobs SET state='retry',cause='reviewed',due_ms=0
        WHERE asset='index' AND day='2025-11-25'",
            [],
        )
        .unwrap();
    let ready = clock("2025-11-28T15:31:13Z");
    assert!(db.reserve(ready).unwrap().is_none());
    assert_eq!(db.reserve(ready).unwrap().unwrap().symbol, "SYN00000");
    drop(db);
    let db = Store::open(dir.path(), configured).unwrap().unwrap();
    assert_eq!(
        count(&db, "SELECT count(*) FROM jobs WHERE cause='not_entitled'"),
        1
    );
    assert_eq!(
        count(&db, "SELECT count(*) FROM jobs WHERE due_ms IS NOT NULL"),
        4
    );
    for name in ["VX-20251125", "VX-20250229", "VX-2025121", "IBM", "U888"] {
        settings
            .ib
            .as_mut()
            .unwrap()
            .full_market
            .as_mut()
            .unwrap()
            .references
            .insert(name.into(), first);
        assert!(settings.validate().is_err());
        settings
            .ib
            .as_mut()
            .unwrap()
            .full_market
            .as_mut()
            .unwrap()
            .references
            .remove(name);
    }
}

#[test]
fn independent_ten_thousand_names_exclude_the_holiday_and_use_actual_close() {
    let (_dir, mut db) = make(10_000);
    let before = clock("2025-11-28T17:59:59Z");
    db.plan(before).unwrap();
    assert!(db.reserve(before).unwrap().is_none());
    let count: i64 = db
        .db
        .query_row(
            "SELECT count(*) FROM jobs WHERE day='2025-11-28' AND expected=210",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 10000);
    assert_eq!(
        db.db
            .query_row("SELECT count(*) FROM jobs", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        count
    );
    let after = clock("2025-11-28T18:00:03Z");
    let job = db.reserve(after).unwrap().unwrap();
    assert_eq!(job.symbol, "SYN00000");
    assert_eq!(job.clock.settled(), 780);
    assert!(db.reserve(after).unwrap().is_none());
    assert!(db.reserve(clock("2025-11-28T18:00:04Z")).unwrap().is_none());
    assert_eq!(
        db.reserve(clock("2025-11-28T18:00:05Z"))
            .unwrap()
            .unwrap()
            .symbol,
        "SYN00001"
    );
    assert_eq!(
        cutoff("2025-07-02".parse().unwrap(), &cfg()).unwrap().utc,
        "2025-07-02T20:00:03Z".parse::<DateTime<Utc>>().unwrap()
    );
}

#[test]
fn restart_lease_partial_merge_and_late_results_do_not_mutate_completed_days() {
    let (_dir, mut db) = make(1);
    let at = clock("2025-11-29T05:10:00Z"); // after midnight NY, weekend
    db.plan(at).unwrap();
    let first = db.reserve(at).unwrap().unwrap();
    assert!(db.reserve(clock("2025-11-29T05:11:01Z")).unwrap().is_none());
    let second = db.reserve(clock("2025-11-29T05:13:01Z")).unwrap().unwrap();
    assert_eq!(second.attempt, 2);
    db.save(page(&first, 571, 780), Some(&first), at.utc)
        .unwrap();
    let received = clock("2025-11-29T05:13:04Z").utc;
    db.save(page(&second, 571, 691), Some(&second), received)
        .unwrap();
    let state = || "SELECT state,actual,cause FROM jobs";
    let row = db
        .db
        .query_row(state(), [], |r| {
            Ok((
                r.get::<_, String>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, String>(2)?,
            ))
        })
        .unwrap();
    assert_eq!(row, ("retry".into(), 121, "partial".into()));
    assert!(db.reserve(clock("2025-11-29T05:14:04Z")).unwrap().is_none());
    let later = clock("2025-11-29T05:18:05Z");
    let third = db.reserve(later).unwrap().unwrap();
    db.save(page(&third, 692, 780), Some(&third), later.utc)
        .unwrap();
    db.failure(
        &second,
        &MarketError::Disconnected,
        later.utc.timestamp_millis(),
    )
    .unwrap();
    let (data, daily): (Vec<u8>, String) = db
        .db
        .query_row(
            "SELECT bars,daily FROM jobs WHERE state='complete' AND due_ms IS NULL",
            [],
            |r| Ok((r.get(0)?, r.get(1)?)),
        )
        .unwrap();
    let bars: Minutes = serde_json::from_slice(&data).unwrap();
    assert_eq!(bars.len(), 210);
    assert_eq!(
        serde_json::from_str::<Bar>(&daily)
            .unwrap()
            .volume
            .to_string(),
        "1470"
    );
    assert_eq!(
        serde_json::from_slice::<serde_json::Value>(&data).unwrap()["571"]["open"],
        "12.125"
    );
    assert!(db.reserve(clock("2025-11-30T03:01:03Z")).unwrap().is_none());
}

#[test]
fn foreground_page_fills_only_the_verified_listing_and_never_invents_a_gap() {
    let (_dir, mut db) = make(1);
    let at = clock("2025-11-28T23:01:00Z");
    db.plan(at).unwrap();
    let job = db.reserve(at).unwrap().unwrap();
    let mut bad = page(&job, 571, 780);
    bad.identity.venue = "NYSE".into();
    db.save(bad, None, at.utc).unwrap();
    let mut gap = page(&job, 571, 780);
    gap.minutes.remove(&640);
    db.save(gap, None, at.utc).unwrap();
    assert_eq!(
        db.db
            .query_row("SELECT actual FROM jobs WHERE state='running'", [], |r| r
                .get::<_, i64>(
                0
            ))
            .unwrap(),
        209
    );
    db.save(page(&job, 640, 640), None, at.utc).unwrap();
    assert!(db.due().unwrap().is_none());
}

#[test]
fn permission_stop_and_shared_pacing_survive_worker_state_loss() {
    let (_dir, mut db) = make(2);
    let at = clock("2025-11-29T02:01:00Z"); // beyond old 20:00 cutoff
    db.plan(at).unwrap();
    let job = db.reserve(at).unwrap().unwrap();
    db.failure(&job, &MarketError::Pacing, at.utc.timestamp_millis())
        .unwrap();
    assert!(db.reserve(clock("2025-11-29T02:01:59Z")).unwrap().is_none());
    let now = clock("2025-11-29T02:02:01Z");
    let next = db.reserve(now).unwrap().unwrap();
    assert_ne!(job.symbol, next.symbol);
    db.failure(&next, &MarketError::NotEntitled, now.utc.timestamp_millis())
        .unwrap();
    assert_eq!(db.db.query_row("SELECT COUNT(*) FROM jobs WHERE state='blocked' AND cause='not_entitled' AND due_ms IS NULL",[],|r|r.get::<_,i64>(0)).unwrap(),1);
    assert_eq!(
        db.reserve(clock("2025-11-29T04:01:01Z"))
            .unwrap()
            .unwrap()
            .symbol,
        job.symbol
    );
}

#[test]
fn current_close_and_overdue_sessions_share_capacity_and_honor_membership() {
    let (_dir, mut db) = make(5);
    db.db
        .execute(
            "UPDATE listings SET until_day='2025-11-28' WHERE symbol='SYN00004'",
            [],
        )
        .unwrap();
    let at = clock("2025-12-02T02:00:00Z");
    db.plan(at).unwrap();
    db.plan(at).unwrap();
    assert_eq!(
        db.db
            .query_row("SELECT COUNT(*) FROM jobs", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        9
    );
    for i in 0..4 {
        let t = Clock::at(at.utc + Duration::seconds(i * 2), &cfg());
        let j = db.reserve(t).unwrap().unwrap();
        assert_eq!(
            j.day.to_string(),
            if i == 3 { "2025-11-28" } else { "2025-12-01" }
        );
    }
}

#[test]
fn intraday_uses_only_closed_minutes_and_keeps_the_full_close_retry_budget() {
    let (_dir, mut db) = make(1);
    let before = clock("2025-11-28T14:31:01Z");
    db.plan(before).unwrap();
    assert!(db.reserve(before).unwrap().is_none());
    for i in 0..6 {
        let now = Clock::at(
            clock("2025-11-28T14:31:03Z").utc + Duration::minutes(i * 15),
            &cfg(),
        );
        let j = db.reserve(now).unwrap().unwrap();
        assert_eq!(j.closed_attempt, 0);
        assert_eq!(j.clock.settled(), 571 + (i as u16) * 15);
        assert!(
            db.save(page(&j, 571, j.clock.settled() + 1), Some(&j), now.utc)
                .is_err()
        );
        db.save(page(&j, 571, j.clock.settled()), Some(&j), now.utc)
            .unwrap();
        assert!(
            db.reserve(Clock::at(now.utc + Duration::minutes(14), &cfg()))
                .unwrap()
                .is_none()
        );
    }
    let last = clock("2025-11-28T17:55:03Z");
    let j = db.reserve(last).unwrap().unwrap();
    db.save(page(&j, 571, 775), Some(&j), last.utc).unwrap();
    let end = clock("2025-11-28T18:00:03Z");
    let close = db.reserve(end).unwrap().unwrap();
    assert_eq!(close.attempt, 8);
    assert_eq!(close.closed_attempt, 1);
    db.save(page(&close, 776, 779), Some(&close), end.utc)
        .unwrap();
    assert!(db.reserve(clock("2025-11-28T18:01:02Z")).unwrap().is_none());
    let retry = clock("2025-11-28T18:01:04Z");
    let j = db.reserve(retry).unwrap().unwrap();
    assert_eq!(j.closed_attempt, 2);
    db.save(page(&j, 780, 780), Some(&j), retry.utc).unwrap();
    assert!(db.due().unwrap().is_none());
}

#[test]
fn an_observed_live_page_defers_history_except_at_close() {
    let (_dir, mut db) = make(2);
    let now = clock("2025-11-28T15:35:00Z");
    db.plan(now).unwrap();
    let live = Page {
        day: now.day,
        symbol: "SYN00000".into(),
        identity: Identity {
            venue: "NASDAQ".to_string(),
            con_id: 1,
        },
        minutes: [(571, Bar::parse("1", "2", "1", "1", "2").unwrap())]
            .into_iter()
            .collect(),
    };
    db.save(live, None, now.utc).unwrap();
    let j = db.reserve(now).unwrap().unwrap();
    assert_eq!(j.symbol, "SYN00001");
    db.failure(&j, &MarketError::Timeout, now.utc.timestamp_millis())
        .unwrap();
    assert!(db.reserve(clock("2025-11-28T15:39:00Z")).unwrap().is_none());
}

#[test]
fn handoff_and_archive_use_the_same_xnys_closes() {
    // Generated from history_partitions.sessions over the pinned XNYS calendar.
    // Hash input is one "YYYY-MM-DD,close_minute\n" per session, inclusive.
    use sha2::{Digest, Sha256};
    let config = Config {
        sessions: Default::default(),
        ..(*cfg()).clone()
    };
    let mut digest = Sha256::new();
    let mut day = NaiveDate::from_ymd_opt(2007, 1, 1).unwrap();
    while day <= NaiveDate::from_ymd_opt(2035, 12, 31).unwrap() {
        let minute = session::close(day, &config);
        if minute != 0 {
            digest.update(format!("{day},{minute}\n"));
        }
        day = day.succ_opt().unwrap();
    }
    assert_eq!(
        format!("{:x}", digest.finalize()),
        "100abfad44e12bbcb3ef34fd3634abb974a13dc7a17e6a58091508f38e3204eb"
    );
}

#[test]
fn revisions_and_different_retrieval_days_cannot_close_using_stale_bars() {
    for new_day in [true, false] {
        let (_dir, mut db) = make(1);
        let start = clock("2025-11-28T19:02:10Z");
        db.plan(start).unwrap();
        let first = db.reserve(start).unwrap().unwrap();
        db.save(page(&first, 571, 779), Some(&first), start.utc)
            .unwrap();
        let next = clock(if new_day {
            "2025-11-29T19:02:10Z"
        } else {
            "2025-11-28T19:03:11Z"
        });
        let job = db.reserve(next).unwrap().unwrap();
        let mut revision = page(&job, 572, 780);
        if !new_day {
            let changed = Bar::parse("6", "6.5", "6", "6.1", "14").unwrap();
            revision.minutes.values_mut().for_each(|v| *v = changed);
        }
        db.save(revision, Some(&job), next.utc).unwrap();
        let missing:i64=db.db.query_row(
            "SELECT expected-actual FROM jobs WHERE state='retry' AND cause='revision' AND daily IS NULL",
            [],|r|r.get(0)).unwrap();
        assert_eq!(missing, 1);
        db.save(page(&job, 571, 780), None, next.utc).unwrap();
        assert!(db.due().unwrap().is_none());
    }
}

#[test]
fn calendar_edits_isolate_old_days_and_resize_unobserved_sessions() {
    let (dir, mut db) = make(2);
    let at = clock("2025-11-28T18:00:05Z");
    db.plan(at).unwrap();
    let first = db.reserve(at).unwrap().unwrap();
    db.save(page(&first, 571, 660), Some(&first), at.utc)
        .unwrap();
    let cfg = db.cfg.clone();
    drop(db);
    let mut config = (*cfg).clone();
    config.sessions.insert(first.day, 0);
    let mut db = Store::open(dir.path(), Arc::new(config)).unwrap().unwrap();
    let weekend = clock("2025-11-29T18:03:00Z");
    assert!(db.reserve(weekend).unwrap().is_none());
    assert!(db.due().unwrap().is_none());
    let count: i64 = db
        .db
        .query_row(
            "SELECT count(*) FROM jobs WHERE cause='calendar' AND state='blocked'",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 2);
    let monday = clock("2025-12-01T21:03:00Z");
    db.plan(monday).unwrap();
    assert_eq!(db.reserve(monday).unwrap().unwrap().day, monday.day);
    let mut config = (*db.cfg).clone();
    config.sessions.insert(monday.day, 780);
    drop(db);
    let mut db = Store::open(dir.path(), Arc::new(config)).unwrap().unwrap();
    let later = clock("2025-12-01T21:06:10Z");
    assert!(db.reserve(later).unwrap().is_none());
    let next = db.reserve(later).unwrap().unwrap();
    assert_eq!(next.clock.settled(), 780);
    assert_eq!(
        db.db
            .query_row(
                "SELECT sum(actual) FROM jobs WHERE cause='calendar'",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        90
    );
}

#[test]
fn reviewed_short_session_restarts_cleanly_and_keeps_the_old_page() {
    let (_dir, mut db) = make(1);
    let mut now = clock("2025-11-28T21:02:00Z");
    Arc::make_mut(&mut db.cfg).sessions.insert(now.day, 960);
    now = Clock::at(now.utc, &db.cfg);
    db.plan(now).unwrap();
    let job = db.reserve(now).unwrap().unwrap();
    assert_eq!(job.clock.settled(), 960);
    db.save(page(&job, 571, 660), Some(&job), now.utc).unwrap();
    let live = Request {
        attempt: None,
        ..job.request(page(&job, 571, 571).identity)
    };
    Arc::make_mut(&mut db.cfg).sessions.insert(now.day, 780);
    let after = clock("2025-11-28T21:04:00Z");
    assert!(db.reserve(after).unwrap().is_none());
    assert_eq!(
        Store::permission(&db.db, &live, after.utc.timestamp_millis())
            .unwrap()
            .unwrap(),
        0
    );
    assert_eq!(db.db.execute("UPDATE jobs SET state='retry',cause='calendar_reviewed',due_ms=0 WHERE state='blocked' AND cause='calendar'",[]).unwrap(),1);
    assert!(db.reserve(after).unwrap().is_none());
    let new_job = db.reserve(after).unwrap().unwrap();
    assert_eq!(new_job.clock.settled(), 780);
    let old: Vec<u8> = db
        .db
        .query_row(
            "SELECT bars FROM retired_pages WHERE cause='calendar' AND actual=90 AND expected=390",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(
        serde_json::from_slice::<Minutes>(&old).unwrap(),
        page(&job, 571, 660).minutes
    );
    db.save(page(&new_job, 661, 780), Some(&new_job), after.utc)
        .unwrap();
    assert_eq!(
        db.db
            .query_row("SELECT actual FROM jobs WHERE state='retry'", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        120
    );
    db.save(page(&new_job, 571, 780), None, after.utc).unwrap();
    assert!(db.due().unwrap().is_none());
}

#[test]
fn malformed_or_inconsistent_prior_page_does_not_poison_other_jobs() {
    for damaged in [
        b"x".as_slice(),
        b"{}",
        br#"{"571":{"open":"3","close":"2","low":"1","high":"1","volume":"1"}}"#,
    ] {
        let (_dir, mut db) = make(2);
        let now = clock("2025-11-28T21:02:00Z");
        db.plan(now).unwrap();
        let job = db.reserve(now).unwrap().unwrap();
        db.db
            .execute(
                "UPDATE jobs SET bars=?1,actual=1 WHERE state='running'",
                [damaged],
            )
            .unwrap();
        db.save(page(&job, 572, 780), Some(&job), now.utc).unwrap();
        let old: Vec<u8> = db
            .db
            .query_row(
                "SELECT bars FROM retired_pages WHERE cause='damaged'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(old, damaged);
        let after = clock("2025-11-28T21:03:00Z");
        let other = db.reserve(after).unwrap().unwrap();
        assert_ne!(other.symbol, job.symbol);
        db.save(page(&other, 571, 780), Some(&other), after.utc)
            .unwrap();
        assert!(db.due().unwrap().is_none());
    }
}

#[test]
fn foreground_and_background_share_actual_start_pause_and_contract_stops() {
    let (dir, mut db) = make(2);
    let now = clock("2025-11-28T18:01:00Z");
    db.plan(now).unwrap();
    let job = db.reserve(now).unwrap().unwrap();
    let confirmed = page(&job, 571, 571).identity;
    let background = job.request(confirmed.clone());
    let live = Request {
        attempt: None,
        ..background.clone()
    };
    // Simulate a slow contract confirmation after dispatch.
    let start = now.utc.timestamp_millis() + 7_000;
    assert_eq!(db.admit(&background, || start).unwrap().unwrap(), 0);
    assert_eq!(db.admit(&live, || start + 300).unwrap().unwrap(), 100);
    assert_eq!(db.admit(&background, || start + 800).unwrap().unwrap(), 700);
    db.pause(start + 1_300).unwrap();
    let cfg = db.cfg.clone();
    drop(db);
    let mut db = Store::open(dir.path(), cfg).unwrap().unwrap();
    assert_eq!(db.admit(&live, || start + 6_300).unwrap().unwrap(), 55_000);
    assert_eq!(db.admit(&live, || start + 61_300).unwrap().unwrap(), 0);
    let mut other = confirmed.clone();
    other.con_id += 100;
    db.deny(job.day, &job.symbol, &other, MarketError::NotEntitled)
        .unwrap();
    assert!(db.admit(&live, || start + 62_000).unwrap().is_ok());
    db.deny(job.day, &job.symbol, &confirmed, MarketError::NotEntitled)
        .unwrap();
    for request in [&background, &live] {
        assert!(matches!(
            db.admit(request, || start + 65_000).unwrap(),
            Err(MarketError::NotEntitled)
        ));
    }
    db.save(page(&job, 571, 780), None, now.utc).unwrap();
    let count: i64 = db
        .db
        .query_row(
            "SELECT count(*) FROM jobs WHERE state='blocked' AND actual=0",
            [],
            |r| r.get(0),
        )
        .unwrap();
    assert_eq!(count, 1);
}

#[tokio::test]
async fn held_roster_write_does_not_terminate_the_minute_worker() {
    let (dir, mut db) = make(1);
    let now = clock("2025-11-28T18:01:00Z");
    db.plan(now).unwrap();
    let job = db.reserve(now).unwrap().unwrap();
    db.db
        .busy_timeout(std::time::Duration::from_millis(5))
        .unwrap();
    let locker = Connection::open(dir.path().join(DB)).unwrap();
    locker.execute_batch("BEGIN IMMEDIATE").unwrap();
    let (_stop, done) = watch::channel(false);
    let (queue, task) = Queue::start(db, done);
    let result = page(&job, 571, 780);
    let live = Request {
        attempt: None,
        ..job.request(result.identity.clone())
    };
    queue
        .tx
        .send(Command::Finish(job, Ok(result), now.utc))
        .await
        .unwrap();
    tokio::time::sleep(std::time::Duration::from_millis(160)).await;
    assert!(!task.is_finished());
    assert_eq!(
        tokio::time::timeout(std::time::Duration::from_secs(1), queue.foreground(live))
            .await
            .unwrap()
            .unwrap(),
        0
    );
    locker.execute_batch("COMMIT").unwrap();
    drop(queue);
    task.await.unwrap().unwrap();
    assert_eq!(
        locker
            .query_row("SELECT actual FROM jobs WHERE state='complete'", [], |r| {
                r.get::<_, i64>(0)
            })
            .unwrap(),
        210
    );
}

#[test]
fn foreground_denials_survive_restart_and_only_block_the_matching_listing_once_planned() {
    let (dir, db) = make(2);
    let now = clock("2025-12-01T21:10:00Z");
    let identity = Identity {
        venue: "ISLAND".into(),
        con_id: 1,
    };
    for symbol in ["SYN00000", "SYN00001"] {
        db.deny(now.day, symbol, &identity, MarketError::NotEntitled)
            .unwrap();
    }
    let live = Request {
        day: now.day,
        symbol: "SYN00000".to_owned(),
        identity: Some(identity),
        attempt: None,
    };
    let cfg = db.cfg.clone();
    drop(db);
    let mut db = Store::open(dir.path(), cfg).unwrap().unwrap();
    for _ in 0..3 {
        assert!(matches!(
            Store::permission(&db.db, &live, now.utc.timestamp_millis()).unwrap(),
            Err(MarketError::NotEntitled)
        ));
        db.plan(now).unwrap();
    }
    let states: Vec<String> = db
        .db
        .prepare("SELECT state FROM jobs WHERE day='2025-12-01' ORDER BY symbol")
        .unwrap()
        .query_map([], |r| r.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    assert_eq!(states, ["blocked", "waiting"]);
    assert_eq!(
        db.db
            .query_row("SELECT COUNT(*) FROM early_denials", [], |r| r
                .get::<_, i64>(0))
            .unwrap(),
        0
    );
}

#[tokio::test]
async fn wal_reader_observes_pending_denial_without_waiting_on_unrelated_writes() {
    let (dir, mut db) = make(2);
    let now = clock("2025-11-28T18:01:00Z");
    db.plan(now).unwrap();
    let job = db.reserve(now).unwrap().unwrap();
    let matching = Request {
        attempt: None,
        ..job.request(page(&job, 571, 571).identity)
    };
    let other = Request {
        symbol: "UNRELATED".to_owned(),
        ..matching.clone()
    };
    let different = Request {
        identity: Some(Identity {
            venue: "ISLAND".to_owned(),
            con_id: 333,
        }),
        ..matching.clone()
    };
    let writer = Connection::open(dir.path().join(DB)).unwrap();
    writer.execute_batch("BEGIN IMMEDIATE").unwrap();
    let (_stop, done) = watch::channel(false);
    let (q, task) = Queue::start(db, done);
    q.finish(job, Err(MarketError::NotEntitled)).await;
    for _ in 0..200 {
        q.offer(Command::Poll);
        q.paced().await;
    }
    assert!(q.can_dispatch());
    assert!(q.tx.capacity() >= 30);
    assert!(matches!(
        q.foreground(matching.clone()).await,
        Err(MarketError::NotEntitled)
    ));
    assert_eq!(q.foreground(other).await.unwrap(), 0);
    assert_eq!(q.foreground(different).await.unwrap(), 0);
    writer.execute_batch("COMMIT").unwrap();
    // A FIFO barrier confirms that the Store committed the refusal.
    let (reply, rx) = oneshot::channel();
    q.tx.send(Command::Admit(matching.clone(), reply))
        .await
        .unwrap();
    assert!(matches!(rx.await.unwrap(), Err(MarketError::NotEntitled)));
    assert!(q.denials.lock().unwrap().is_empty());
    assert!(matches!(
        q.foreground(matching).await,
        Err(MarketError::NotEntitled)
    ));
    drop(q);
    task.await.unwrap().unwrap();
}

#[test]
fn a_new_refusal_takes_precedence_over_a_calendar_or_damaged_stop() {
    for reason in ["calendar", "damaged"] {
        let (_dir, mut db) = make(1);
        let now = clock("2025-11-28T18:04:00Z");
        db.plan(now).unwrap();
        let job = db.reserve(now).unwrap().unwrap();
        let request = Request {
            attempt: None,
            ..job.request(page(&job, 571, 571).identity)
        };
        db.db
            .execute(
                "UPDATE jobs SET state='blocked',cause=?1,due_ms=NULL",
                [reason],
            )
            .unwrap();
        assert!(
            Store::permission(&db.db, &request, now.utc.timestamp_millis())
                .unwrap()
                .is_ok()
        );
        db.deny(
            now.day,
            &job.symbol,
            request.identity.as_ref().unwrap(),
            MarketError::NotEntitled,
        )
        .unwrap();
        assert!(matches!(
            Store::permission(&db.db, &request, now.utc.timestamp_millis()).unwrap(),
            Err(MarketError::NotEntitled)
        ));
        assert_eq!(
            db.db
                .execute(
                    "UPDATE jobs SET state='retry',due_ms=0 WHERE state='blocked' AND cause=?1",
                    [reason]
                )
                .unwrap(),
            0
        );
        assert!(db.due().unwrap().is_none());
    }
}

#[test]
fn task_priority_is_deterministic_without_consuming_regular_turns_or_leases() {
    let (dir, mut db) = make(7);
    let at = clock("2025-11-28T18:01:00Z");
    db.plan(at).unwrap();
    // Simulate an existing pre-upgrade ledger.
    db.db.execute_batch("DROP TABLE task_demands").unwrap();
    let cfg = db.cfg.clone();
    drop(db);
    let mut db = Store::open(dir.path(), cfg).unwrap().unwrap();
    for (symbol, hash, priority, created) in [
        ("SYN00005", "a", 900, 2),
        ("SYN00004", "a", 900, 2),
        ("SYN00004", "b", 600, 1),
        ("SYN00003", "c", 900, 2),
        ("SYN00006", "d", 900, 1),
        ("SYN00001", "e", 100, 1),
        ("SYN00002", "f", 1000, 1),
    ] {
        db.db
            .execute(
                "INSERT INTO task_demands VALUES('2025-11-28',?,?,?,?)",
                params![symbol, hash, priority, created],
            )
            .unwrap();
    }
    db.db
        .execute(
            "UPDATE jobs SET due_ms=due_ms+1 WHERE symbol='SYN00003'",
            [],
        )
        .unwrap();
    db.db
        .execute(
            "UPDATE jobs SET due_ms=? WHERE symbol='SYN00002'",
            [at.utc.timestamp_millis() + 60_000],
        )
        .unwrap();
    for (i, symbol) in [
        "SYN00006", "SYN00004", "SYN00005", "SYN00003", "SYN00001", "SYN00000",
    ]
    .iter()
    .enumerate()
    {
        let now = Clock::at(at.utc + Duration::seconds(i as i64 * 2), &db.cfg);
        let job = db.reserve(now).unwrap().unwrap();
        assert_eq!(&job.symbol, symbol);
        assert!(db.reserve(now).unwrap().is_none());
        assert_eq!(db.turn, u32::from(i == 5));
    }
    db.pause(at.utc.timestamp_millis() + 11_000).unwrap();
    assert!(db.reserve(clock("2025-11-28T18:02:10Z")).unwrap().is_none());
    assert_eq!(
        db.reserve(clock("2025-11-28T18:02:11Z"))
            .unwrap()
            .unwrap()
            .symbol,
        "SYN00002"
    );
}

#[test]
fn targeted_job_ahead_does_not_skip_the_roster_or_clear_a_denial() {
    let (dir, db) = make(2);
    let at = clock("2025-12-08T19:00:00Z");
    db.db
        .execute(
            "INSERT INTO jobs(day,symbol,venue,asset,con_id,source,expected,state,due_ms)
                VALUES('2025-12-08','SYN00001','NASDAQ','etf',2,'ibkr',390,'waiting',0)",
            [],
        )
        .unwrap();
    let cfg = db.cfg.clone();
    drop(db);
    let mut db = Store::open(dir.path(), cfg).unwrap().unwrap();
    db.deny(
        at.day,
        "SYN00001",
        &Identity {
            venue: "ISLAND".into(),
            con_id: 2,
        },
        MarketError::NotEntitled,
    )
    .unwrap();
    db.plan(at).unwrap();
    assert!(db.planned < at.day);
    assert_eq!(db.db.query_row("SELECT group_concat(state) FROM (SELECT state FROM jobs WHERE day='2025-12-08' ORDER BY symbol)",[],|r|r.get::<_,String>(0)).unwrap(),"waiting,blocked");
}

#[test]
fn bad_samples_suspend_only_background_and_recover_automatically() {
    use std::os::unix::fs::PermissionsExt;
    let (dir, mut db) = make(1);
    let at = clock("2025-11-28T18:01:00Z");
    db.plan(at).unwrap();
    let path = dir.path().join("sample");
    db.health = BackfillHealth(Some(path.clone()));
    let now = at.utc.timestamp();
    let sample = serde_json::json!({
        "schema":"production-backfill.v1","observed":now,"valid_until":now+30,
        "cpu_bps":7500,"load_bps":8500,"memory":1_u64<<30,"swap":1_u64<<29,
        "disk":1_u64<<31,"cache_disk":1_u64<<31,"io_ms":50,"clock_error":1,
        "ibkr_ready":true,"theta_ready":false
    });
    let write = |v: &serde_json::Value| {
        std::fs::write(&path, v.to_string()).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
    };
    assert!(db.reserve(at).unwrap().is_none());
    for (key, bad) in [
        ("cpu_bps", 7501),
        ("load_bps", 8501),
        ("memory", 1),
        ("swap", 1 << 30),
        ("disk", 1),
        ("cache_disk", 1),
        ("io_ms", 51),
        ("clock_error", 2),
        ("extra", 1),
        ("observed", now + 1),
        ("valid_until", now + 31),
        ("valid_until", now),
        ("ibkr_ready", 1),
    ] {
        let mut v = sample.clone();
        v[key] = bad.into();
        write(&v);
        assert!(db.reserve(at).unwrap().is_none(), "{key}");
    }
    let mut invalid = sample.clone();
    invalid["realtime_ready"] = serde_json::Value::Null;
    write(&invalid);
    assert!(!db.health.available(now));
    write(&sample);
    assert!(!db.health.available(now + 30));
    assert_eq!(db.reserve(at).unwrap().unwrap().attempt, 1);
}

#[test]
fn shared_slot_rechecks_published_health_after_pacing() {
    use std::os::unix::fs::PermissionsExt;
    let dir = tempdir().unwrap();
    std::fs::set_permissions(dir.path(), std::fs::Permissions::from_mode(0o700)).unwrap();
    let path = dir.path().join("backfill.json");
    let signal = BackfillHealth(Some(path.clone()));
    let now = clock("2025-11-28T16:00:00Z").utc.timestamp();
    let publish = |ready: bool, realtime: bool| {
        let data = serde_json::json!({
            "schema":"production-backfill.v2","observed":now,"valid_until":now+30,
            "cpu_bps":2500,"load_bps":3200,"memory":1_u64<<32,"swap":0,
            "disk":1_u64<<32,"cache_disk":1_u64<<32,"io_ms":2,"clock_error":1,
            "ibkr_ready":ready,"theta_ready":false,"databento_ready":false,
            "realtime_ready":realtime
        });
        let temp = dir.path().join("incoming");
        std::fs::write(&temp, data.to_string()).unwrap();
        std::fs::set_permissions(&temp, std::fs::Permissions::from_mode(0o600)).unwrap();
        std::fs::rename(temp, &path).unwrap();
    };
    assert!(!BackfillHealth(None).available(now));
    assert!(signal.try_slot(now).is_none());
    publish(true, true);
    let lease = signal.try_slot(now).unwrap();
    publish(true, true);
    assert!(signal.try_slot(now).is_none());
    drop(lease);
    // A successful lookup is not a ticket for a later request or retry.
    publish(true, false);
    assert!(signal.try_slot(now).is_none());
    publish(false, true);
    assert!(signal.try_slot(now).is_none());
    publish(true, true);
    assert!(signal.try_slot(now + 30).is_none());
    assert!(signal.try_slot(now + 29).is_some());
}
