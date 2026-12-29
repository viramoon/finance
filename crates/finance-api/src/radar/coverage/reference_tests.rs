//! Read only the closed portion of the synthetic trade date.
use super::*;
use crate::radar::{model::Minutes, tests::cfg};

#[test]
fn overnight_offsets_and_signed_breadth_survive_coverage_reads() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(include_str!("../../../../../sql/market-minutes.sql"))
        .unwrap();
    db.execute_batch("INSERT INTO handoff VALUES(1,1,NULL,'synthetic','h','2025-11-25','2025-12-01','2025-11-25','r',0,1,'{}');
        INSERT INTO jobs(day,symbol,asset,venue,source,state,cause,expected,actual) VALUES
        ('2025-12-01','ES-20251219','future','CME','ibkr','retry','partial',1380,2),
        ('2025-12-01','VX-20251217','future','CFE','ibkr','retry','partial',390,1),
        ('2025-12-01','TICK-NYSE','index','NYSE','ibkr','retry','partial',390,1);").unwrap();
    let positive = Bar::parse("4", "4", "4", "4", "1").unwrap();
    let tick = Bar::parse_for_symbol("TICK-NYSE", "0", "1", "-3", "-2", "0").unwrap();
    for (symbol, bars) in [
        (
            "ES-20251219",
            Minutes::from([(571, positive), (1950, positive)]),
        ),
        ("VX-20251217", Minutes::from([(571, positive)])),
        ("TICK-NYSE", Minutes::from([(571, tick)])),
    ] {
        db.execute(
            "UPDATE jobs SET bars=? WHERE symbol=?",
            params![serde_json::to_vec(&bars).unwrap(), symbol],
        )
        .unwrap();
    }
    let day = "2025-12-01".parse().unwrap();
    let read = |symbol: &str, instant: &str| {
        let q = CoverageQuery {
            symbol: symbol.to_owned(),
            start: day,
            end: day,
            detail: Some(day),
            expiry: None,
            strike: None,
            right: None,
        };
        let now = Clock::at(instant.parse().unwrap(), &cfg());
        q.load(&db, &cfg(), now, cfg().ib.as_ref().unwrap().access.clone())
            .unwrap()
    };
    let v = read("ES-20251219", "2025-11-30T23:01:03Z");
    assert_eq!(v.days[0].start_minute, 0);
    assert_eq!(v.days[0].minutes.len(), 1380);
    assert_eq!(&v.days[0].minutes[..3], "bff");
    assert_eq!(v.bars.len(), 1);
    assert_eq!(v.bars[0].minute, 0);
    assert!(v.gap_spans.is_empty());
    let close = "2025-12-01T22:00:03Z";
    let v = read("ES-20251219", close);
    assert_eq!(v.bars[1].minute, 1379);
    assert_eq!(
        serde_json::to_value(&v.gap_spans).unwrap(),
        serde_json::json!([
            {"start":"2025-11-30T23:01:00Z","end":"2025-12-01T21:59:00Z","reason":"pending_backfill"}
        ])
    );
    let legacy = read("VX-20251217", close);
    assert_eq!(legacy.days[0].start_minute, 570);
    assert_eq!(legacy.bars[0].minute, 570);
    let v = read("TICK-NYSE", close);
    assert_eq!(v.bars[0].open, "0");
    assert_eq!(v.bars[0].close, "-2");
    assert!(v.bars[0].volume.is_none());
}

#[test]
fn final_session_requires_a_current_owner_and_exact_contract_then_clips_at_last_trade() {
    use serde_json::json;
    use sha2::{Digest, Sha256};
    let hash = |body: &[u8]| format!("{:x}", Sha256::digest(body));
    let ns = |s: &str| {
        s.parse::<chrono::DateTime<Utc>>()
            .unwrap()
            .timestamp_nanos_opt()
            .unwrap()
    };
    let at = ns("2027-03-19T18:00:00Z");
    let last = ns("2027-03-19T13:30:00Z");
    let expires = at + 60_000_000_000;
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(include_str!("../../../../../sql/market-minutes.sql"))
        .unwrap();
    db.execute_batch("INSERT INTO handoff VALUES(1,1,NULL,'synthetic','h','2027-03-18','2027-03-19','2027-03-18','r',0,1,'{}');
        INSERT INTO jobs(day,symbol,asset,venue,con_id,source,state,cause,expected,actual) VALUES
        ('2027-03-19','ES-20270319','future','CME',42,'ibkr','retry','partial',1380,3);").unwrap();
    let b = Bar::parse("1", "1", "1", "1", "2").unwrap();
    let bars = Minutes::from([(571, b), (1500, b), (1501, b)]);
    db.execute(
        "UPDATE jobs SET bars=?",
        [serde_json::to_vec(&bars).unwrap()],
    )
    .unwrap();
    let owner = Connection::open_in_memory().unwrap();
    owner.execute_batch("CREATE TABLE market_head(generation TEXT);
        CREATE TABLE market_outbox(generation TEXT,body BLOB);
        CREATE TABLE owner_history(generation TEXT,name TEXT,identity TEXT,version TEXT,source_id TEXT,first TEXT,last TEXT,expires INTEGER);
        CREATE TABLE contract_specs(version TEXT,identity TEXT,asset TEXT,source TEXT,source_id TEXT,effective INTEGER,until_ns INTEGER,available INTEGER,revision INTEGER,body BLOB);").unwrap();
    let policy = hash(include_bytes!(
        "../../../../../python/fertile_finance/core/market_policy.json"
    ));
    let plan = serde_json::to_vec(&json!({"policy":policy,"schema":"reference-owner.v1",
        "roots":["ES"],"asof":at,"expires":expires,"lines":[],"history":[],"ceiling":2,"resident":1,"history_slots":0})).unwrap();
    let gen_id = hash(&plan);
    let body = serde_json::to_vec(&json!({"name":"ES-20270319","source":"ibkr","asset":"future","venue":"CME","source_id":"42","contract_id":"ibkr.42",
        "last_trade_ns":last,"valid_from":1,"known_ns":1,"received_ns":1,"revision_ns":1,"valid_until":expires,
        "expiration":"2027-03-22"})).unwrap();
    let version = hash(&body);
    owner
        .execute("INSERT INTO market_head VALUES(?)", [&gen_id])
        .unwrap();
    owner
        .execute(
            "INSERT INTO market_outbox VALUES(?,?)",
            params![gen_id, plan],
        )
        .unwrap();
    owner
        .execute(
            "INSERT INTO contract_specs VALUES(?,'ibkr.42','future','ibkr','42',1,?,1,1,?)",
            params![version, expires, body],
        )
        .unwrap();
    owner.execute("INSERT INTO owner_history VALUES(?,'ES-20270319','ibkr.42',?,'42','2027-03-19','2027-03-19',?)",params![gen_id,version,expires]).unwrap();
    let read = |at| {
        let day = "2027-03-19".parse().unwrap();
        let q = CoverageQuery {
            symbol: "ES-20270319".to_owned(),
            start: day,
            end: day,
            detail: Some(day),
            expiry: None,
            strike: None,
            right: None,
        };
        q.load_with_catalog(
            &db,
            &cfg(),
            Clock::at(chrono::DateTime::from_timestamp_nanos(at), &cfg()),
            cfg().ib.as_ref().unwrap().access.clone(),
            Some(&owner),
        )
    };
    let v = read(at).unwrap();
    assert_eq!(v.days[0].state, "retry");
    assert_eq!(
        v.days[0].last_trade_at,
        Some(chrono::DateTime::from_timestamp_nanos(last))
    );
    assert_eq!(v.days[0].minutes.trim_end_matches('o').len(), 930);
    assert_eq!(&v.days[0].minutes[930..], "o".repeat(450));
    assert_eq!(
        v.days[0].minute_gap_class(930),
        Some(GapClass::OutsideLifecycle)
    );
    assert_eq!(
        v.bars.iter().map(|b| b.minute).collect::<Vec<_>>(),
        [0, 929]
    );
    assert_eq!(
        serde_json::to_value(&v.gap_spans).unwrap(),
        json!([
            {"start":"2027-03-18T22:01:00Z","end":"2027-03-19T13:29:00Z","reason":"pending_backfill"},
            {"start":"2027-03-19T13:30:00Z","end":"2027-03-19T18:00:00Z","reason":"market_closed"}
        ])
    );
    // Before the cutoff the final session still has unclosed minutes.
    let early = last - 60_000_000_000;
    let mut fresh: serde_json::Value = serde_json::from_slice(&plan).unwrap();
    fresh["asof"] = early.into();
    fresh["expires"] = (last + 60_000_000_000).into();
    let fresh = serde_json::to_vec(&fresh).unwrap();
    let fresh_id = hash(&fresh);
    owner
        .execute(
            "UPDATE market_outbox SET generation=?,body=?",
            params![fresh_id, fresh],
        )
        .unwrap();
    owner
        .execute("UPDATE market_head SET generation=?", [&fresh_id])
        .unwrap();
    owner
        .execute("UPDATE owner_history SET generation=?", [&fresh_id])
        .unwrap();
    let intraday = read(early).unwrap();
    assert_eq!(&intraday.days[0].minutes[927..931], "nffo");
    assert_eq!(intraday.bars.len(), 1);
    assert_eq!(intraday.gap_spans.len(), 1);
    owner
        .execute(
            "UPDATE market_outbox SET generation=?,body=?",
            params![gen_id, plan],
        )
        .unwrap();
    owner
        .execute("UPDATE market_head SET generation=?", [&gen_id])
        .unwrap();
    owner
        .execute("UPDATE owner_history SET generation=?", [&gen_id])
        .unwrap();
    assert!(read(expires).is_err());
    assert!(read(at - 1).is_err());
    db.execute("UPDATE jobs SET con_id=43", []).unwrap();
    assert!(read(at).is_err());
    db.execute("UPDATE jobs SET con_id=42", []).unwrap();
    owner
        .execute("UPDATE owner_history SET expires=?", [at])
        .unwrap();
    assert!(read(at).is_err());
    owner
        .execute("UPDATE owner_history SET expires=?", [expires])
        .unwrap();
    owner
        .execute("INSERT INTO owner_history SELECT * FROM owner_history", [])
        .unwrap();
    assert!(read(at).is_err());
    owner
        .execute("DELETE FROM owner_history WHERE rowid=2", [])
        .unwrap();
    owner
        .execute("UPDATE contract_specs SET body=x'7B7D'", [])
        .unwrap();
    assert!(read(at).is_err());
}
