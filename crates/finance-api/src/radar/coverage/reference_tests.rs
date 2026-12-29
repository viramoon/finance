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
