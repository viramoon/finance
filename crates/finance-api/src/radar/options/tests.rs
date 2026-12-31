//! Deterministic fixtures. No account, terminal or filesystem outside tempdir.
use super::*;
use serde_json::json;
use std::{fs, os::unix::fs::PermissionsExt};

const SCHEMA: &str = include_str!("../../../../../sql/option-research.sql");
const DAY: &str = "2025-12-15";
const EXP: &str = "2025-12-19";
fn access() -> ProductPolicy {
    crate::radar::tests::cfg()
        .theta
        .as_ref()
        .unwrap()
        .access
        .clone()
}
fn heatmap() -> HeatmapQuery {
    serde_json::from_value(json!({"root":"TEST","session_date":DAY})).unwrap()
}
fn detail() -> PrintQuery {
    serde_json::from_value(json!({"root":"TEST","session_date":DAY,"expiry":EXP,
        "strike":"12.125","right":"P"}))
    .unwrap()
}
fn cell(expiry: &str, strike: &str, right: &str) -> String {
    json!({"expiry":expiry,"strike":strike,"right":right,"last_trade":expiry,
        "oi":"0","previous":"75","change":"-75"})
    .to_string()
}
#[test]
fn grant_private_ownership_and_history_only() {
    let mut cfg = (*crate::radar::tests::cfg()).clone();
    cfg.theta.as_mut().unwrap().history_only = true;
    cfg.validate().unwrap();
    cfg.theta.as_mut().unwrap().capture_trades = true;
    assert!(cfg.validate().is_err());
    let home = tempfile::tempdir().unwrap();
    let dir = home.path().join("market-radar");
    fs::create_dir(&dir).unwrap();
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700)).unwrap();
    let path = dir.join("options-v1.sqlite");
    assert!(open(home.path(), "synthetic").is_err());
    assert!(!path.exists());
    let db = Connection::open(&path).unwrap();
    db.execute_batch(SCHEMA).unwrap();
    db.execute("INSERT INTO option_owner VALUES(1,1,'synthetic','{}')", [])
        .unwrap();
    drop(db);
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    assert!(open(home.path(), "foreign").is_err());
    let reader = open(home.path(), "synthetic").unwrap();
    assert!(reader.execute("DELETE FROM option_owner", []).is_err());
    drop(reader);
    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
    assert!(open(home.path(), "synthetic").is_err());
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    fs::hard_link(&path, dir.join("duplicate")).unwrap();
    assert!(open(home.path(), "synthetic").is_err());
}

#[test]
fn old_cards_expose_tape_volume_consistently_in_history_and_heatmap() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(SCHEMA).unwrap();
    let mut body: serde_json::Value = serde_json::from_str(&cell(EXP, "12.125", "P")).unwrap();
    body["eod_volume"] = "117".into();
    body["volume"] = "117".into();
    for tape in [None, Some("900")] {
        body["tape_volume"] = json!(tape);
        body["unknown"] = json!(tape);
        db.execute(
            "INSERT OR REPLACE INTO cells VALUES(?,'TEST',?,12125,'P',?,?)",
            params![DAY, EXP, EXP, body.to_string()],
        )
        .unwrap();
        let heat = heatmap().page(&db, access()).unwrap();
        let detail = detail().page(&db, access()).unwrap();
        for card in [&heat.cells[0], &detail.history[0].cell] {
            assert_eq!(card.volume.as_deref(), tape);
            assert_eq!(card.tape_volume.as_deref(), tape);
            assert_eq!(card.eod_volume.as_deref(), Some("117"));
        }
    }
}

#[test]
fn matrix_full_pages_have_both_sides_and_filter_by_last_trade() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(SCHEMA).unwrap();
    for i in 0..10 {
        let expiry = format!("2025-12-{}", 16 + i);
        let last = if i == 0 { DAY } else { &expiry };
        for k in 80..120 {
            for side in ["C", "P"] {
                let mut doc: serde_json::Value =
                    serde_json::from_str(&cell(&expiry, &k.to_string(), side)).unwrap();
                doc["last_trade"] = last.into();
                db.execute(
                    "INSERT INTO cells VALUES(?,'TEST',?,?,?,?,?)",
                    params![DAY, expiry, k * 1000, side, last, doc.to_string()],
                )
                .unwrap();
            }
        }
    }
    let mut q = heatmap();
    q.center = Some("100.0".into());
    assert!(q.valid());
    let result = q.page(&db, access()).unwrap();
    assert_eq!(result.strikes[10], "100");
    assert_eq!((result.expiry_count, result.strike_count), (10, 40));
    assert_eq!(result.cells.len(), 21 * 8 * 2);
    assert_eq!(result.cells[1].oi.as_deref(), Some("0"));
    assert_eq!(result.cells[1].premium, None);
    let mut q = heatmap();
    q.strike_offset = Some(21);
    q.expiry_offset = Some(8);
    let result = q.page(&db, access()).unwrap();
    assert_eq!(result.cells.len(), 19 * 2 * 2);
    assert_eq!(result.strikes[18], "80");
    let mut q = heatmap();
    q.zero_dte = Some(true);
    let result = q.page(&db, access()).unwrap();
    assert_eq!(result.expiry_count, 1);
    assert_eq!(result.cells.len(), 42);
    assert_eq!(result.cells[0].last_trade.to_string(), DAY);
    let mut q = heatmap();
    q.center = Some("2.0004".into());
    assert!(!q.valid());
    q.center = Some("2".into());
    q.strike_offset = Some(0);
    assert!(!q.valid());
}

#[test]
fn print_cursor_is_stable_and_minute_evidence_is_not_imputed() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(SCHEMA).unwrap();
    db.execute(
        "INSERT INTO cells VALUES(?,'TEST',?,12125,'P',?,?)",
        params![DAY, EXP, EXP, cell(EXP, "12.125", "P")],
    )
    .unwrap();
    for seq in -5..56 {
        let sample = json!({"price":"1.000001","size":"100","available_ns":"1800000000000000000","side":"missing"});
        db.execute(
            "INSERT INTO pairs(day,root,ms,expiry,strike,right,seq,exchange,condition,live,unusual)
            VALUES(?,'TEST',34200001,?,12125,'P',?,4,18,?,?)",
            params![DAY, EXP, seq, sample.to_string(), seq < 0],
        )
        .unwrap();
    }
    db.execute(
        "INSERT INTO minutes VALUES(?,'TEST',?,12125,'P',570,?)",
        params![
            DAY,
            EXP,
            json!({"volume":"1","unknown":"1","premium":"0","dealer":"0"}).to_string()
        ],
    )
    .unwrap();
    db.execute(
        "INSERT INTO greeks VALUES(?,'TEST',?,12125,'P',34260000,?)",
        params![
            DAY,
            EXP,
            json!({"ms":34260000,"available_ns":"1800000000000000000","gamma":"0.02"}).to_string()
        ],
    )
    .unwrap();
    let result = detail().page(&db, access()).unwrap();
    assert_eq!(result.history.len(), 1);
    assert_eq!(result.minutes.len(), 2);
    let f = result.minutes[0].flow.as_ref().unwrap();
    assert!(f.dealer.is_none() && f.premium.is_none());
    assert!(result.minutes[1].flow.is_none());
    assert_eq!(result.rows.len(), 50);
    assert_eq!(result.rows[49].sequence, "6");
    let mut next = detail();
    next.before = result.next_cursor;
    next.root = "OTHER".into();
    assert!(next.bounds().is_none());
    next.root = "TEST".into();
    next.unusual = Some(true);
    assert!(next.bounds().is_none());
    next.unusual = None;
    let result = next.page(&db, access()).unwrap();
    assert_eq!(result.rows[0].sequence, "5");
    assert_eq!(result.rows.len(), 11);
    assert!(result.minutes.is_empty() && result.history.is_empty() && result.next_cursor.is_none());
    let mut q = detail();
    q.strike = None;
    assert!(q.bounds().is_none());
    q.right = None;
    q.expiry = None;
    assert!(q.bounds().is_none());
    q.unusual = Some(true);
    assert_eq!(q.page(&db, access()).unwrap().rows.len(), 5);
    for bad in [
        "0",
        "20251215.86400000.9",
        "20251214.12.3",
        "20251215.0.-1",
        "20251215.1.0",
    ] {
        let mut q = detail();
        q.before = Some(bad.into());
        assert!(q.bounds().is_none());
    }
}

#[test]
fn prior_observations_outside_the_visible_months_exclude_future_prints() {
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(SCHEMA).unwrap();
    for (day, estimated) in [
        ("2025-05-01", "-7.777777"),
        (DAY, "2.000001"),
        ("2025-12-16", "4"),
    ] {
        let mut body: serde_json::Value = serde_json::from_str(&cell(EXP, "12.125", "P")).unwrap();
        body["tape_volume"] = "10".into();
        body["unknown"] = "2".into();
        body["dealer"] = estimated.into();
        db.execute(
            "INSERT INTO cells VALUES(?,'TEST',?,12125,'P',?,?)",
            params![day, EXP, EXP, body.to_string()],
        )
        .unwrap();
    }
    db.execute("INSERT INTO dirty VALUES(?,'TEST')", [DAY])
        .unwrap();
    let result = detail().page(&db, access()).unwrap();
    assert_eq!(result.history.len(), 1);
    let o = result.observed.unwrap();
    assert_eq!(o.first.to_string(), "2025-05-01");
    assert_eq!(o.last.to_string(), DAY);
    assert_eq!((o.days, o.flow_days, o.pending_days), (2, 2, 1));
    assert_eq!(o.dealer.as_deref(), Some("-5.777776"));
    assert_eq!(o.unknown.as_deref(), Some("4"));
}

#[test]
fn previous_only_gaps_do_not_extend_the_observation_window() {
    let mut observed = lifetime::Observed::default();
    let mut value: OptionCell = serde_json::from_str(&cell(EXP, "12.125", "P")).unwrap();
    let day = DAY.parse::<NaiveDate>().unwrap();
    observed.include(day, &value, false).unwrap();
    value.oi = None;
    value.change = None;
    observed
        .include(day.succ_opt().unwrap(), &value, true)
        .unwrap();
    let result = observed.finish().unwrap();
    assert_eq!((result.days, result.last, result.pending_days), (1, day, 0));
}

#[test]
fn tape_receipts_bind_each_native_strike_and_the_print_clock() {
    let home = tempfile::tempdir().unwrap();
    let dir = home.path().join("market-radar");
    fs::create_dir(&dir).unwrap();
    for path in [home.path(), &dir] {
        fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
    }
    let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/market_radar_fixture.py");
    assert!(
        std::process::Command::new("python3")
            .args(["-I", "-S", "-B"])
            .arg(script)
            .arg(&dir)
            .status()
            .unwrap()
            .success()
    );
    let db = Connection::open_in_memory().unwrap();
    db.execute_batch(SCHEMA).unwrap();
    for (day, mills, want) in [
        ("2025-11-26", 6000000, Some(50)),
        ("2025-11-26", 6001000, None),
        ("2025-11-24", 6000000, None),
    ] {
        let sample = json!({"price":"1.25","size":"2","available_ns":"1764167460000000000","side":"missing"});
        db.execute(
            "INSERT INTO pairs(day,root,ms,expiry,strike,right,seq,exchange,condition,ordered)
          VALUES(?,'SPXW',34200000,'2027-03-19',?,'C',1,1,0,?)",
            params![day, mills, sample.to_string()],
        )
        .unwrap();
        let q: PrintQuery = serde_json::from_value(json!({"root":"SPXW","session_date":day,
            "expiry":"2027-03-19","strike":strike(mills),"right":"C"}))
        .unwrap();
        let mut page = q.page(&db, access()).unwrap();
        page.bind_terms(home.path()).unwrap();
        let row = &page.rows[0];
        assert_eq!(row.native_id, Some(format!("SPXW:2027-03-19:{mills}:C")));
        assert_eq!(row.multiplier, want);
        assert_eq!(row.spec_version.is_some(), want.is_some());
        assert_eq!(row.amount_reason.is_some(), want.is_none());
    }
}
