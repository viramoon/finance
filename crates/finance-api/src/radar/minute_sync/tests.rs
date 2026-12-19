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
