//! Exercise the production queue boundary with synthetic sessions only.
use super::*;
use crate::radar::tests::cfg;
use finance_collector::radar::bars::Bar;
use tempfile::tempdir;

const SCHEMA: &str = include_str!("../../../../../sql/market-minutes.sql");

fn clock(raw: &str) -> Clock {
    Clock::at(raw.parse().unwrap(), &cfg())
}

fn reference_store(scope: &[(&str, &str)], legacy: bool) -> (tempfile::TempDir, Store) {
    let dir = tempdir().unwrap();
    read_store::private_directory(dir.path(), Path::new("market-radar"), true).unwrap();
    let db = Connection::open(dir.path().join(DB)).unwrap();
    if legacy {
        db.execute_batch(&SCHEMA.replace("CASE WHEN asset='future' THEN 1380 ELSE 390 END", "390"))
            .unwrap();
        db.execute_batch("INSERT INTO listings VALUES('SYN','NASDAQ','stock','2025-11-01',NULL,3);
            INSERT INTO jobs(day,symbol,venue,asset,source,expected,state,due_ms) VALUES
            ('2025-11-28','SYN','NASDAQ','stock','ibkr',210,'waiting',0);
            INSERT INTO task_demands VALUES('2025-11-28','SYN','replay',100,1);
            CREATE TABLE coverage_pending(seq INTEGER PRIMARY KEY,day TEXT,symbol TEXT,revision INTEGER DEFAULT 1,captured_ns INTEGER,UNIQUE(day,symbol));
            CREATE TRIGGER coverage_jobs_INSERT AFTER INSERT ON jobs BEGIN SELECT 1; END;
            CREATE TRIGGER coverage_jobs_UPDATE AFTER UPDATE ON jobs BEGIN SELECT 1; END;").unwrap();
    } else {
        db.execute_batch(SCHEMA).unwrap();
    }
    db.execute("INSERT INTO handoff VALUES(1,1,NULL,'synthetic','hash','2025-11-28','2025-11-28','2025-11-28','roster',0,1,'{}')",[]).unwrap();
    drop(db);
    let mut config = (*cfg()).clone();
    let mut market = crate::radar::config::FullMarket::default();
    for (symbol, day) in scope {
        market
            .references
            .insert((*symbol).into(), day.parse().unwrap());
    }
    config.ib.as_mut().unwrap().full_market = Some(market);
    config.validate().unwrap();
    let store = Store::open(dir.path(), Arc::new(config.for_owner()))
        .unwrap()
        .unwrap();
    (dir, store)
}

#[tokio::test]
async fn production_worker_never_dispatches_a_prior_stock_demand() {
    let (dir, store) = reference_store(&[("ES-20251219", "2025-11-28")], true);
    let (_stop, exit) = watch::channel(false);
    let (queue, worker) = Queue::start(store, exit);
    queue.tx.send(Command::Poll).await.unwrap();
    let (tx, rx) = oneshot::channel();
    queue.tx.send(Command::Reserve(tx)).await.unwrap();
    if let Some(job) = rx.await.unwrap() {
        assert_eq!(job.symbol, "ES-20251219");
    }
    drop(queue);
    worker.await.unwrap().unwrap();
    let db = Connection::open(dir.path().join(DB)).unwrap();
    assert_eq!(
        db.query_row(
            "SELECT count(*),sum(tries),sum(due_ms) FROM jobs WHERE asset='stock'",
            [],
            |r| Ok((
                r.get::<_, i64>(0)?,
                r.get::<_, i64>(1)?,
                r.get::<_, i64>(2)?
            ))
        )
        .unwrap(),
        (1, 0, 0)
    );
    assert_eq!(
        db.query_row(
            "SELECT expected FROM jobs WHERE symbol='ES-20251219' AND day='2025-11-28'",
            [],
            |r| r.get::<_, u16>(0)
        )
        .unwrap(),
        1140
    );
    db.execute(
        "UPDATE jobs SET tries=tries+1 WHERE symbol='ES-20251219'",
        [],
    )
    .unwrap();
    assert!(
        db.query_row(
            "SELECT EXISTS(SELECT 1 FROM coverage_pending WHERE symbol='ES-20251219')",
            [],
            |r| r.get::<_, bool>(0)
        )
        .unwrap()
    );
}

#[test]
fn empty_roster_globex_closes_and_rolls_by_distinct_contract() {
    let (_dir, mut db) = reference_store(
        &[("ES-20251219", "2025-12-01"), ("ES-20260320", "2025-12-01")],
        false,
    );
    let now = clock("2025-11-30T23:01:03Z");
    db.plan(now).unwrap();
    let job = db.reserve(now).unwrap().unwrap();
    assert_eq!(job.day.to_string(), "2025-12-01");
    assert_eq!(job.symbol, "ES-20251219");
    assert_eq!(job.clock.settled(), 571);
    let end = windows::end(job.day, &job.symbol, &db.cfg).unwrap();
    assert_eq!(end.settled(), 1950);
    for (timestamp, minute) in [
        ("2025-11-30T23:00:00Z", None),
        ("2025-11-30T23:01:00Z", Some(571)),
        ("2025-12-01T05:00:00Z", Some(930)),
        ("2025-12-01T22:00:00Z", Some(1950)),
        ("2025-12-01T22:01:00Z", None),
    ] {
        assert_eq!(
            minute_at(&job.symbol, end, timestamp.parse().unwrap()),
            minute
        );
    }
    db.defer(&job, now.utc.timestamp_millis()).unwrap();
    let next = db.reserve(end).unwrap().unwrap();
    assert_eq!(next.symbol, "ES-20260320");
    let bar = Bar::parse("1", "1", "1", "1", "3").unwrap();
    let page = Page {
        day: next.day,
        symbol: next.symbol.clone(),
        identity: Identity {
            venue: "CME".into(),
            con_id: 5,
        },
        minutes: (571..=1950).map(|m| (m, bar)).collect(),
    };
    db.save(page, Some(&next), end.utc).unwrap();
    assert_eq!(
        db.db
            .query_row(
                "SELECT count(*) FROM jobs WHERE state='complete' AND actual=1380",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        1
    );
    assert_eq!(
        db.db
            .query_row(
                "SELECT count(*) FROM jobs WHERE symbol='ES-20251219' AND actual=0",
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
        1
    );
}

#[test]
fn old_contract_blocks_before_lookup_and_signed_ticks_are_not_prices() {
    let (_dir, mut db) = reference_store(&[("VXM-20221130", "2022-11-29")], false);
    let now = clock("2025-11-28T20:01:03Z");
    assert!(db.reserve(now).unwrap().is_none());
    assert_eq!(
        db.db
            .query_row(
                "SELECT cause,tries FROM jobs WHERE asset='future'",
                [],
                |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
            )
            .unwrap(),
        ("outside_lifecycle".into(), 0)
    );
    assert!(!windows::too_old(
        "VX-20240229",
        "2026-02-28".parse().unwrap()
    ));
    assert!(windows::too_old(
        "VX-20240229",
        "2026-03-01".parse().unwrap()
    ));
    for symbol in [
        "TICK-NYSE",
        "TICK-NASD",
        "TRIN-NASD",
        "SPX",
        "CL-20261221",
        "SYN",
    ] {
        let signed = symbol.starts_with("TICK-");
        let bar = Bar::parse_for_symbol(symbol, "0", "1", "-17", "-15", "0");
        assert_eq!(bar.is_some(), signed);
        if let Some(b) = bar {
            let bars = Minutes::from([(571, b)]);
            let sparse = SettledSparse::for_symbol(symbol, &bars, 960, 2).unwrap();
            assert!(sparse.validate_for_symbol(symbol, 390, 1));
            assert!(sparse.matches_for_symbol(symbol, &bars));
            assert!(!sparse.validate(390, 1));
        }
    }
}

#[test]
fn overnight_session_precedes_old_pages_and_respects_first_close() {
    let (_dir, mut db) = reference_store(&[("ES-20251219", "2025-11-28")], false);
    let now = clock("2025-11-30T23:00:55Z");
    db.plan(now).unwrap();
    db.db
        .execute("UPDATE jobs SET due_ms=0 WHERE day='2025-12-01'", [])
        .unwrap();
    assert!(db.reserve(now).unwrap().is_none());
    let first = db.reserve(clock("2025-11-30T23:01:03Z")).unwrap().unwrap();
    assert_eq!(first.day.to_string(), "2025-12-01");
    assert_eq!(first.clock.settled(), 571);
    let old = db.reserve(clock("2025-11-30T23:01:05Z")).unwrap().unwrap();
    assert_eq!(old.day.to_string(), "2025-11-28");
}

#[test]
fn finite_demands_seed_the_exact_distant_day_and_recheck_ttl_before_reservation() {
    let (_dir, mut store) = reference_store(&[], false);
    let now = clock("2025-12-02T23:00:00Z");
    let ms = now.utc.timestamp_millis();
    let p = super::super::managed::Page {
        binding: finance_ib::market::Binding {
            identity: "ibkr.42".into(),
            version: "a".repeat(64),
            con_id: 42,
            name: "ES-20251219".into(),
            root: "ES".into(),
            symbol: "ES".into(),
            venue: "CME".into(),
            local: "ESZ5".into(),
            trading_class: "ES".into(),
            month: "202512".into(),
            expiration: "20251219".into(),
            ends_ns: i64::MAX,
        },
        since: "2025-01-01".parse().unwrap(),
        until: now.day,
        expired: false,
    };
    let pages = vec![p];
    references::window(
        &mut store.db,
        Arc::make_mut(&mut store.cfg),
        &pages,
        now.day,
    )
    .unwrap();
    store.managed = Some(pages);
    for (day, task, id, version, priority, expires) in [
        ("2025-11-24", "released", 42, "a", 1000, ms + 60_000),
        ("2025-11-25", "wrong", 43, "a", 1000, ms + 60_000),
        ("2025-11-26", "stale", 42, "b", 1000, ms + 60_000),
        ("2025-11-28", "expired", 42, "a", 1000, ms + 1),
        ("2025-12-01", "valid", 42, "a", 600, ms + 60_000),
        ("2025-12-01", "shared", 42, "a", 700, ms + 60_000),
    ] {
        store
            .db
            .execute(
                "INSERT INTO task_demands VALUES(?,'ES-20251219',?,?,1)",
                params![day, task, priority],
            )
            .unwrap();
        store
            .db
            .execute(
                "INSERT INTO reference_terms VALUES(?,'ES-20251219',?,?,?,?)",
                params![day, task, version.repeat(64), id, expires],
            )
            .unwrap();
    }
    store
        .db
        .execute(
            "DELETE FROM task_demands WHERE task_sha256 IN ('released','shared')",
            [],
        )
        .unwrap();
    references::promote(&mut store.db, &store.cfg, ms).unwrap();
    assert_eq!(store.db.query_row("SELECT group_concat(day) FROM (SELECT day FROM jobs WHERE day>='2025-11-24' ORDER BY day)",[],|r|r.get::<_,String>(0)).unwrap(),"2025-11-28,2025-12-01");
    let next = store
        .reserve(clock("2025-12-02T23:00:01Z"))
        .unwrap()
        .unwrap();
    assert_eq!(next.day.to_string(), "2025-12-01");
    references::promote(&mut store.db, &store.cfg, ms + 2_000).unwrap();
    assert_eq!(
        store
            .db
            .query_row("SELECT tries FROM jobs WHERE day='2025-12-01'", [], |r| r
                .get::<_, i64>(
                0
            ))
            .unwrap(),
        1
    );
}
