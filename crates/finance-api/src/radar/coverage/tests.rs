//! All prices, contracts and clocks in these ledgers are synthetic.
use super::*;
use crate::radar::tests::cfg;
use serde_json::json;

fn clock() -> Clock {
    Clock::at("2025-12-01T14:32:03Z".parse().unwrap(), &cfg())
}

fn query(option: bool) -> CoverageQuery {
    let mut q =
        json!({"symbol":"TEST","start":"2025-11-27","end":"2025-12-01","detail":"2025-11-28"});
    if option {
        q["expiry"] = json!("2025-12-19");
        q["strike"] = json!("101.500");
        q["right"] = json!("P");
    }
    serde_json::from_value(q).unwrap()
}

#[test]
fn require_exact_contract_and_bounded_dates() {
    assert!(query(true).valid(clock().day));
    assert!(query(false).valid(clock().day));
    for patch in [
        json!({"right":null}),
        json!({"right":"put"}),
        json!({"strike":"1.00001"}),
        json!({"symbol":"U009"}),
        json!({"start":"2006-12-31"}),
        json!({"end":"2025-12-02"}),
        json!({"detail":"2025-11-26"}),
        json!({"start":"2025-08-01"}),
    ] {
        let mut q = json!({"symbol":"TEST","start":"2025-11-27","end":"2025-12-01",
            "expiry":"2025-12-19","strike":"101.5","right":"P"});
        q.as_object_mut()
            .unwrap()
            .extend(patch.as_object().unwrap().clone());
        assert!(
            !serde_json::from_value::<CoverageQuery>(q)
                .unwrap()
                .valid(clock().day)
        );
    }
}

#[test]
fn option_evidence_is_contract_specific_and_cut_off_at_last_close() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(include_str!("../../../../../sql/option-research.sql"))
        .unwrap();
    db.execute_batch(
        r#"INSERT INTO option_owner VALUES(1,1,'synthetic','["100000",{},570,{"TEST":15},10]');
        INSERT INTO work(day,root,kind,lo,hi,state) VALUES
        ('2025-11-28','TEST','ohlc',34200000,47700000,'split'),
        ('2025-11-28','TEST','ohlc',34200000,34800000,'done'),
        ('2025-11-28','TEST','ohlc',34800000,47700000,'blocked'),
        ('2025-12-01','TEST','ohlc',34200000,58500000,'waiting'),
        ('2025-12-01','TEST','ohlc_live',34260000,34320000,'empty');
        INSERT INTO option_bars(day,root,expiry,strike,right,minute,open,high,low,close,volume,trades,available_ns,provisional,batch) VALUES
        ('2025-11-28','TEST','2025-12-19',101500,'P',570,'1.01','2','1','1.23456789',9,2,1,0,1),
        ('2025-11-28','TEST','2025-12-19',101500,'C',571,'1','2','1','1',7,1,1,0,1),
        ('2025-11-28','TEST','2025-12-19',101500,'P',572,NULL,NULL,NULL,NULL,0,0,1,0,1),
        ('2025-11-28','TEST','2025-12-19',101000,'P',573,NULL,NULL,NULL,NULL,0,0,1,0,1),
        ('2025-12-01','TEST','2025-12-19',101500,'P',570,'1','2','1','1',7,1,1,1,1),
        ('2025-12-01','TEST','2025-12-19',101500,'P',572,'1','2','1','1',7,1,1,1,1);"#,
    )
    .unwrap();
    let read = |q: CoverageQuery| {
        q.load(
            &db,
            &cfg(),
            clock(),
            cfg().theta.as_ref().unwrap().access.clone(),
        )
        .unwrap()
    };
    let v = read(query(true));
    assert_eq!(v.days.len(), 5);
    assert_eq!(v.days[0].state, "closed");
    assert_eq!(v.days[1].minutes.len(), 225);
    assert_eq!(&v.days[1].minutes[..12], "bnznnnnnnnxx");
    assert_eq!(v.days[1].state, "blocked");
    assert_eq!(v.bars.len(), 1);
    assert_eq!(v.bars[0].close, "1.23456789");
    assert_eq!(v.bars[0].trades.as_deref(), Some("2"));
    assert_eq!(&v.days[4].minutes[..4], "plff");
    let spans = serde_json::to_value(&v.gap_spans).unwrap();
    assert_eq!(
        spans[0],
        json!({"start":"2025-11-27T14:30:00Z","end":"2025-11-27T21:15:00Z","reason":"market_closed"})
    );
    assert_eq!(
        spans[1],
        json!({"start":"2025-11-28T14:31:00Z","end":"2025-11-28T14:32:00Z","reason":"settled_sparse"})
    );
    assert_eq!(
        spans[2],
        json!({"start":"2025-11-28T14:33:00Z","end":"2025-11-28T14:40:00Z","reason":"settled_sparse"})
    );
    assert_eq!(
        spans[3],
        json!({"start":"2025-11-28T18:15:00Z","end":"2025-11-28T21:15:00Z","reason":"market_closed"})
    );
    assert_eq!(
        spans.as_array().unwrap().last().unwrap(),
        &json!({"start":"2025-12-01T14:31:00Z","end":"2025-12-01T14:32:00Z","reason":"pending_backfill"})
    );
    db.execute("UPDATE work SET reason='denied' WHERE state='blocked'", [])
        .unwrap();
    let spans = serde_json::to_value(read(query(true)).gap_spans).unwrap();
    assert_eq!(
        spans[3],
        json!({"start":"2025-11-28T14:40:00Z","end":"2025-11-28T18:15:00Z","reason":"not_subscribed"})
    );
    let mut q = query(true);
    q.detail = Some(clock().day);
    assert_eq!(read(q).bars.len(), 1);
    let mut q = query(true);
    q.symbol = "VIX".into();
    q.expiry = Some(clock().day);
    assert_eq!(read(q).days[4].state, "outside");
    let mut custom = (*cfg()).clone();
    custom.sessions.insert(clock().day, 780);
    let result = query(true)
        .load(
            &db,
            &custom,
            clock(),
            cfg().theta.as_ref().unwrap().access.clone(),
        )
        .unwrap();
    assert_eq!(result.days[4].reason.as_deref(), Some("calendar"));
    assert_eq!(result.days[4].minutes.len(), 225);
    assert_eq!(result.bars.len(), 1);
    db.execute_batch("DROP TABLE option_bars").unwrap();
    let legacy = read(query(true));
    assert_eq!(legacy.days[1].state, "unplanned");
    assert!(legacy.bars.is_empty());
}

#[test]
fn partial_ib_page_uses_start_minutes_and_preserves_observed_bars_only() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(include_str!("../../../../../sql/market-minutes.sql"))
        .unwrap();
    db.execute_batch("INSERT INTO handoff VALUES(1,1,NULL,'synthetic','h','2025-11-25','2025-12-01','2025-11-25','r',0,1,'{}');
        INSERT INTO listings VALUES('TEST','NASDAQ','stock','2025-11-25',NULL,12);
        INSERT INTO jobs(day,symbol,asset,venue,source,state,cause,expected,actual,archive) VALUES
        ('2025-11-28','TEST','stock','NASDAQ','ibkr','retry','partial',210,2,NULL),
        ('2025-11-28','VIX','index','CBOE','ibkr','retry','partial',210,2,NULL),
        ('2025-12-01','TEST','stock','NASDAQ','ibkr','waiting',NULL,390,0,NULL),
        ('2025-11-26','TEST','stock','NASDAQ','ibkr','complete',NULL,390,390,'opaque'),
        ('2025-11-25','TEST','stock','NASDAQ','databento','complete',NULL,390,390,NULL)").unwrap();
    let bar = Bar::parse("12.01", "12.2", "12", "12.02", "3.5").unwrap();
    let raw = serde_json::to_vec(&crate::radar::model::Minutes::from([
        (571, bar),
        (573, bar),
    ]))
    .unwrap();
    db.execute("UPDATE jobs SET bars=? WHERE day='2025-11-28'", [raw])
        .unwrap();
    let read = |symbol: &str| {
        let mut q = query(false);
        q.start = "2025-11-24".parse().unwrap();
        q.symbol = symbol.into();
        q.load(
            &db,
            &cfg(),
            clock(),
            cfg().ib.as_ref().unwrap().access.clone(),
        )
    };
    let v = read("TEST").unwrap();
    assert_eq!(v.days[0].state, "unlisted");
    assert_eq!(v.days[1].state, "seed");
    assert_eq!(v.days[2].state, "archived");
    assert_eq!(v.days[3].minutes, "");
    assert_eq!(&v.days[4].minutes[..4], "bnbn");
    assert_eq!(&v.days[7].minutes[..4], "wwff");
    assert_eq!(v.bars[1].minute, 572);
    assert_eq!(v.bars[0].volume.as_deref(), Some("3.5"));
    assert!(read("VIX").unwrap().bars[0].volume.is_none());
    assert_eq!(read("VX-20251128").unwrap().days[4].state, "outside");
    db.execute_batch("UPDATE jobs SET bars=X'0001' WHERE day='2025-11-28'")
        .unwrap();
    assert_eq!(
        read("TEST").unwrap().days[4].reason.as_deref(),
        Some("damaged")
    );
    db.execute_batch("UPDATE handoff SET ib_license='other'")
        .unwrap();
    assert!(read("TEST").is_err());
}

#[test]
fn settled_sparse_ib_coverage_preserves_presence_bitmap_before_and_after_release() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(include_str!("../../../../../sql/market-minutes.sql"))
        .unwrap();
    let bar = Bar::parse("12.01", "12.2", "12", "12.02", "3.5").unwrap();
    let sparse_bars = crate::radar::model::Minutes::from([(571, bar), (573, bar)]);
    let sparse_meta = SettledSparse::from_session(&sparse_bars, 780, 2).unwrap();
    let empty_meta = SettledSparse::from_session(&Default::default(), 960, 2).unwrap();
    db.execute_batch(
        "INSERT INTO handoff VALUES(1,1,NULL,'synthetic','h','2025-11-25','2025-12-01','2025-11-25','r',0,1,'{}');
         INSERT INTO listings VALUES('TEST','NASDAQ','stock','2025-11-25',NULL,12);",
    )
    .unwrap();
    db.execute(
        "INSERT INTO jobs(day,symbol,asset,venue,source,state,cause,expected,actual,bars,daily,archive)
         VALUES('2025-11-28','TEST','stock','NASDAQ','ibkr','sparse','settled_sparse',210,2,?1,?2,NULL)",
        params![
            serde_json::to_vec(&sparse_bars).unwrap(),
            serde_json::to_string(&sparse_meta).unwrap()
        ],
    )
    .unwrap();
    db.execute(
        "INSERT INTO jobs(day,symbol,asset,venue,source,state,cause,expected,actual,bars,daily,archive)
         VALUES('2025-11-26','TEST','stock','NASDAQ','ibkr','sparse','no_trade_confirmed',390,0,?1,?2,NULL)",
        params![b"{}".as_slice(), serde_json::to_string(&empty_meta).unwrap()],
    )
    .unwrap();

    let load = |detail: Option<&str>| {
        let mut q = query(false);
        q.start = "2025-11-26".parse().unwrap();
        q.end = "2025-11-28".parse().unwrap();
        q.detail = detail.map(|d| d.parse().unwrap());
        q.load(
            &db,
            &cfg(),
            clock(),
            cfg().ib.as_ref().unwrap().access.clone(),
        )
        .unwrap()
    };

    let staged = load(Some("2025-11-28"));
    assert_eq!(staged.days[0].state, "settled_sparse");
    assert_eq!(staged.days[0].reason.as_deref(), Some("no_trade_confirmed"));
    assert_eq!(staged.days[0].gap_class(false), GapClass::SettledSparse);
    assert_eq!(
        staged.days[0].minute_gap_class(0),
        Some(GapClass::SettledSparse)
    );
    assert!(staged.days[0].minutes.bytes().all(|c| c == b'n'));
    assert_eq!(staged.days[1].gap_class(false), GapClass::MarketClosed);
    assert_eq!(staged.days[2].state, "settled_sparse");
    assert_eq!(staged.days[2].reason.as_deref(), Some("settled_sparse"));
    assert_eq!(&staged.days[2].minutes[..4], "bnbn");
    assert_eq!(
        staged.days[2].minute_gap_class(0),
        Some(GapClass::RegularBar)
    );
    assert_eq!(
        staged.days[2].minute_gap_class(1),
        Some(GapClass::SettledSparse)
    );
    assert_eq!(staged.bars.len(), 2);

    // Release local bars after dual-replica archival: presence bitmap stays exact
    db.execute_batch(
        "UPDATE jobs SET bars=NULL,archive='key:sha256' WHERE day IN ('2025-11-26','2025-11-28')",
    )
    .unwrap();
    let released = load(Some("2025-11-28"));
    assert_eq!(released.days[0].state, "settled_sparse");
    assert!(released.days[0].minutes.bytes().all(|c| c == b'n'));
    assert_eq!(released.days[2].state, "settled_sparse");
    assert_eq!(&released.days[2].minutes[..4], "anan");
    assert!(released.bars.is_empty());

    // Tampered bitmap metadata is immediately quarantined as damaged
    db.execute_batch("UPDATE jobs SET daily='{}' WHERE day='2025-11-28'")
        .unwrap();
    let damaged = load(None);
    assert_eq!(damaged.days[2].state, "blocked");
    assert_eq!(damaged.days[2].reason.as_deref(), Some("damaged"));
    assert_eq!(damaged.days[2].gap_class(false), GapClass::Isolated);
}

#[test]
fn option_owner_formats_preserve_session_bounds_without_repricing() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(include_str!("../../../../../sql/option-research.sql"))
        .unwrap();
    // Same persisted projection as Settings.projection_version after migration.
    let legacy = json!(["100000", {"TEST": 50}, 540, {"TEST": 15}, 10]).to_string();
    let current = json!(["terms.v2", legacy]).to_string();
    db.execute(
        "INSERT INTO option_owner VALUES(1,1,'synthetic',?)",
        [&legacy],
    )
    .unwrap();
    let read = |right: &str| {
        let mut q = query(true);
        q.right = Some(right.into());
        q.load(
            &db,
            &cfg(),
            clock(),
            cfg().theta.as_ref().unwrap().access.clone(),
        )
        .unwrap()
    };
    let old = read("P");
    assert!(options::study_session(&db, "TEST").unwrap().legacy);
    db.execute("UPDATE option_owner SET settings=?", [&current])
        .unwrap();
    db.execute_batch("PRAGMA query_only=ON").unwrap();
    assert!(!options::study_session(&db, "TEST").unwrap().legacy);
    assert_eq!(option::settings(&db, "OTHER").unwrap(), (540, 0, true));
    let page = read("P");
    assert_eq!(
        serde_json::to_value(page).unwrap(),
        serde_json::to_value(old).unwrap()
    );
    let calls = read("C");
    assert_eq!(calls.days[1].start_minute, 540);
    assert_eq!(calls.days[1].minutes.len(), 255);
    assert_eq!(calls.days[4].minutes.len(), 435);
    assert_eq!(calls.days[4].state, "unplanned");
    assert!(calls.bars.is_empty());
}

#[test]
fn option_owner_unknown_versions_or_invalid_bounds_cannot_supply_defaults() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(include_str!("../../../../../sql/option-research.sql"))
        .unwrap();
    let flat = json!(["100000", {}, 570, {}, 10]);
    let versioned = json!(["terms.v2", flat.to_string()]);
    for invalid in [
        json!(["terms.v3", flat.to_string()]),
        json!(["terms.v3", {}, 570, {}, 10]),
        json!(["100000", {"TEST":0}, 570, {}, 10]),
        json!(["100000", {}, 570, {}, 0]),
        json!(["100000", {}, 570, {"OTHER":480}, 10]),
        json!(["100000", {}, 570, {}, 1441]),
        json!(["0", {}, 570, {}, 10]),
        json!(["terms.v2"]),
        json!(["terms.v2", flat]),
        json!(["terms.v2", "truncated"]),
        json!(["terms.v2", flat.to_string(), 0]),
        json!(["terms.v2", versioned.to_string()]),
        json!(["terms.v2", json!(["100000", {}, 571, {}, 10]).to_string()]),
        json!([
            "terms.v2",
            json!(["100000", {}, 570, {"TEST":480}, 10]).to_string()
        ]),
    ] {
        db.execute(
            "INSERT OR REPLACE INTO option_owner VALUES(1,1,'synthetic',?)",
            [invalid.to_string()],
        )
        .unwrap();
        assert!(option::settings(&db, "TEST").is_err());
    }
}

#[test]
fn mini_is_only_for_unambiguous_cash_equity_symbols() {
    for (root, option, accepted) in [
        ("EQUS.MINI:TEST", false, true),
        ("EQUS.MINI:TEST", true, false),
        ("EQUS.MINI:SPX", false, false),
        ("EQUS.MINI:ES-20251219", false, false),
        ("EQUS.MINI:DU001", false, false),
        ("EQUS.SUMMARY:TEST", false, false),
    ] {
        let mut q = query(option);
        q.symbol = root.into();
        assert_eq!(q.valid(clock().day), accepted);
    }
}

#[tokio::test]
async fn mini_only_reads_observed_slots_and_receipts_without_ib_or_theta() {
    use crate::{AppState, market_options::MarketReadSources, radar::Owner};
    use sha2::{Digest, Sha256};
    use std::{fs, os::unix::fs::PermissionsExt, sync::Arc};

    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::set_permissions(root, fs::Permissions::from_mode(0o700)).unwrap();
    let cfg: Config = serde_json::from_value(json!({
        "mini":{"source":"databento","product":"equs.mini","license":"synthetic",
        "record_local":true,"display_live":true,"derive_non_display":true,"backup_personal_drive":false}
    })).unwrap();
    let mut sources = MarketReadSources::default();
    let _owner = Owner::attach(&mut sources, Some(cfg), root.into(), || panic!("IB access"))
        .unwrap()
        .unwrap();
    let sources = Arc::new(sources);
    let path = root.join("market-radar/databento-v1.sqlite");
    let db = Connection::open(&path).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    db.execute_batch("CREATE TABLE definitions(symbol,since,until_day,available,version,venue,asset);
        CREATE TABLE received(feed,day,symbol,venue,asset,definition,instrument,expected,bound_ns,actual,archive);
        CREATE TABLE reconciliation(feed,day,symbol,reason,retry_after);
        CREATE TABLE bars(feed,day,symbol,slot,values_json,available);
        INSERT INTO definitions VALUES('TEST','2025-01-01','9999-12-31',1,'v1','ARCX','etf');
        INSERT INTO received VALUES('other','2025-07-03','TEST','ARCX','etf','v1',7,210,1,210,'other');").unwrap();
    let feed=format!("{:x}",Sha256::digest(br#"["xnys-history-v1","databento","equs.mini","bars.1m","synthetic","v1","raw_unadjusted"]"#));
    let read = || {
        let q = serde_json::from_value(json!({
            "symbol":"EQUS.MINI:TEST","start":"2025-07-03","end":"2025-07-03","detail":"2025-07-03"
        }))
        .unwrap();
        minute_coverage(
            State(AppState {
                data_root: root.into(),
                research_root: root.into(),
            }),
            axum::Extension(sources.clone()),
            Ok(Query(q)),
        )
    };
    assert_eq!(
        read().await.map_err(|e| e.0).unwrap().0.days[0].state,
        "unplanned"
    );
    db.execute(
        "INSERT INTO received VALUES(?,'2025-07-03','TEST','ARCX','etf','v1',NULL,210,1,0,NULL)",
        [&feed],
    )
    .unwrap();
    db.execute(
        "INSERT INTO reconciliation VALUES(?,'2025-07-03','TEST','missing',1751563000000000000)",
        [&feed],
    )
    .unwrap();
    let Json(empty) = read().await.map_err(|e| e.0).unwrap();
    assert_eq!(empty.symbol, "TEST");
    assert_eq!(empty.access.product.as_str(), "equs.mini");
    assert!(empty.watermarks.is_none());
    assert_eq!(empty.days[0].state, "retry");
    assert_eq!(empty.days[0].minutes, "n".repeat(210));
    let receipt = empty.days[0].receipt.as_ref().unwrap();
    assert!(!receipt.settled_sparse);
    assert_eq!(receipt.due_ms, Some(1751563000000));
    let values = br#"{"open":"6.000000001","high":"7","low":"5","close":"6","volume":"90"}"#;
    db.execute(
        "INSERT INTO bars VALUES(?,'2025-07-03','TEST',1,?,1751563000000000000)",
        params![feed, values.as_slice()],
    )
    .unwrap();
    db.execute(
        "UPDATE received SET actual=1,instrument=7 WHERE feed=?",
        [&feed],
    )
    .unwrap();
    db.execute("UPDATE reconciliation SET reason='incomplete'", [])
        .unwrap();
    let Json(partial) = read().await.map_err(|e| e.0).unwrap();
    assert_eq!(&partial.days[0].minutes[..3], "nbn");
    assert_eq!(partial.bars[0].minute, 571);
    assert_eq!(partial.bars[0].open, "6.000000001");
    assert_eq!(partial.bars[0].volume.as_deref(), Some("90"));
    db.execute("UPDATE definitions SET venue='XNAS'", [])
        .unwrap();
    let Json(conflict) = read().await.map_err(|e| e.0).unwrap();
    assert_eq!(conflict.days[0].state, "blocked");
    assert!(conflict.bars.is_empty());
    db.execute("UPDATE definitions SET venue='ARCX'", [])
        .unwrap();

    db.execute_batch("DELETE FROM bars; DELETE FROM reconciliation;")
        .unwrap();
    let marker = format!(
        "{}:{}",
        receipt.partition_key.as_ref().unwrap(),
        "a".repeat(64)
    );
    db.execute(
        "UPDATE received SET archive=?,actual=210 WHERE feed=?",
        params![marker, feed],
    )
    .unwrap();
    let Json(sealed) = read().await.map_err(|e| e.0).unwrap();
    assert!(sealed.bars.is_empty());
    assert_eq!(sealed.days[0].minutes, "a".repeat(210));
    assert!(
        sealed.days[0]
            .receipt
            .as_ref()
            .unwrap()
            .archive_replicas_verified
    );
    db.execute(
        "UPDATE received SET archive='foreign:bad' WHERE feed=?",
        [&feed],
    )
    .unwrap();
    assert!(read().await.is_err());
}
