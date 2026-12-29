use super::*;
use finance_collector::radar::bars::Bar;
use serde_json::json;
use std::{fs, os::unix::fs::PermissionsExt, process::Command};

fn db(root: &Path, name: &str) -> Connection {
    let path = root.join(name);
    let db = Connection::open(&path).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    db
}
fn ctx(root: &Path) -> RadarReaderContext {
    let access = |source: &str, product: &str| {
        json!({"source":source,"product":product,"license":"synthetic","record_local":true,
        "derive_non_display":true,"display_live":true,"backup_personal_drive":false})
    };
    let config: Config = serde_json::from_value(json!({
        "theta":{"access":access("thetadata","options")},
        "mini":access("databento","equs.mini"),
        "ib":{"client_id":98,"access":access("ibkr","underlying")}
    }))
    .unwrap();
    config.validate().unwrap();
    RadarReaderContext {
        root: root.to_path_buf(),
        config: Arc::new(config),
        limit: Arc::new(tokio::sync::Semaphore::new(2)),
    }
}

fn query(root: &str, underlying: &str, asset: &str) -> SeriesQuery {
    SeriesQuery {
        symbol: root.to_owned(),
        listing_root: Some(root.to_owned()),
        underlying_id: Some(underlying.into()),
        asset_class: Some(asset.into()),
        session_date: "2025-11-26".parse().unwrap(),
        minute: Some(570),
        bar_close_ns: None,
        expiry: None,
        max_contracts: None,
    }
}

#[tokio::test]
async fn actual_python_spec_overlay_measures_coverage_and_product_clocks() {
    let tmp = tempfile::tempdir().unwrap();
    let dir = tmp.path().join("market-radar");
    fs::create_dir(&dir).unwrap();
    for path in [tmp.path(), &dir] {
        fs::set_permissions(path, fs::Permissions::from_mode(0o700)).unwrap();
    }
    let context = ctx(tmp.path());
    let script = Path::new(env!("CARGO_MANIFEST_DIR")).join("../../tests/market_radar_fixture.py");
    assert!(
        Command::new("python3")
            .args(["-I", "-S", "-B"])
            .arg(script)
            .arg(&dir)
            .status()
            .unwrap()
            .success()
    );
    let day = "2025-11-26";
    let close = eastern_minute_utc(day.parse().unwrap(), 571)
        .unwrap()
        .timestamp_nanos_opt()
        .unwrap();
    let study = db(&dir, "options-v1.sqlite");
    study
        .execute_batch(include_str!("../../../../../../sql/option-research.sql"))
        .unwrap();
    study
        .execute(
            "INSERT INTO option_owner VALUES(1,1,'synthetic','[\"terms.v2\"]')",
            [],
        )
        .unwrap();
    for (root, strike) in [
        ("SPXW", 6000000),
        ("SPXW", 6001000),
        ("SPX", 6000000),
        ("QQQ1", 6000000),
        ("SPY", 6000000),
    ] {
        let sample = json!({"price":"1.25","size":"2","available_ns":(close-1).to_string(),"side":"buy","quote_ms":34220000});
        study.execute("INSERT INTO pairs(day,root,ms,expiry,strike,right,seq,exchange,condition,ordered) VALUES(?1,?2,34220000,'2027-03-19',?3,'C',1,1,0,?4)",params![day,root,strike,sample.to_string()]).unwrap();
        let mark = json!({"ms":34220000,"available_ns":(close-1).to_string(),"spot":"9999","spot_ms":34220000,"gamma":"0.01","iv":"0.185"});
        study
            .execute(
                "INSERT INTO greeks VALUES(?1,?2,'2027-03-19',?3,'C',34220000,?4)",
                params![day, root, strike, mark.to_string()],
            )
            .unwrap();
    }
    let ib = db(&dir, "minutes-v1.sqlite");
    ib.execute_batch(include_str!("../../../../../../sql/market-minutes.sql"))
        .unwrap();
    ib.execute("INSERT INTO handoff VALUES (1,1,NULL,'synthetic','d','2025-11-25','2025-11-26','2025-11-25','r',0,1,'{}')",[]).unwrap();
    let bar = Bar::parse("6000", "6001", "5999", "6000.25", "7").unwrap();
    let data = serde_json::to_vec(&BTreeMap::from([(571_u16, bar)])).unwrap();
    ib.execute("INSERT INTO jobs(day,symbol,venue,asset,con_id,source,expected,actual,state,updated_ns,bars) VALUES(?1,'SPX','CBOE','index',17,'ibkr',390,1,'sparse',?2,?3),(?1,'SPY','ARCA','etf',18,'ibkr',390,1,'sparse',?2,?3)",params![day,close,data]).unwrap();
    let read = |req| handler(Some(Extension(Some(context.clone()))), None, Ok(Query(req)));
    assert_eq!(
        read(query("SPXW", "SPXW", "index")).await.unwrap_err().0,
        StatusCode::BAD_REQUEST
    );
    let Json(result) = read(query("SPXW", "SPX", "index"))
        .await
        .map_err(|e| e.0)
        .unwrap();
    assert_eq!(result.reference_available_ns, Some(close));
    assert_eq!(
        result.skew_summary.reference_spot.unwrap().as_str(),
        "6000.25"
    );
    let summary = result.activity_summary;
    assert_eq!(summary.known_premium.unwrap().as_str(), "125");
    assert_eq!(summary.total_volume.as_str(), "4");
    assert_eq!(summary.unpriced_contracts.unwrap().as_str(), "2");
    assert!(summary.call_premium.is_none());
    assert_eq!(
        result.smile_points[0].contract_id.as_deref(),
        Some("SPXW:2027-03-19:6000000:C")
    );
    assert_eq!(
        result.term_structure[0].listing_root.as_deref(),
        Some("SPXW")
    );
    let Json(result) = read(query("SPX", "SPX", "index"))
        .await
        .map_err(|e| e.0)
        .unwrap();
    assert_eq!(
        result.activity_summary.call_premium.unwrap().as_str(),
        "250"
    );
    assert_eq!(result.chain.len(), 1);
    ib.execute("UPDATE jobs SET updated_ns=updated_ns+1", [])
        .unwrap();
    let Json(result) = read(query("SPX", "SPX", "index"))
        .await
        .map_err(|e| e.0)
        .unwrap();
    assert!(result.skew_summary.reference_spot.is_none());
    assert!(result.term_structure.is_empty());
    let Json(result) = read(query("QQQ1", "QQQ1", "unknown"))
        .await
        .map_err(|e| e.0)
        .unwrap();
    assert_eq!(result.missing_reason.as_deref(), Some("unknown_underlying"));
    assert_eq!(result.activity_summary.total_volume.as_str(), "2");
    assert!(result.activity_summary.call_premium.is_none());
    let Json(result) = read(query("SPY", "SPY", "etf"))
        .await
        .map_err(|e| e.0)
        .unwrap();
    assert!(result.underlying_bar.is_none());
    let mini = db(&dir, "databento-v1.sqlite");
    mini.execute_batch(
        "CREATE TABLE bars(feed,day,symbol,slot,values_json,available);
        CREATE TABLE definitions(symbol,since,until_day,available,version,venue,asset);
        CREATE TABLE received(feed,day,symbol,venue,asset,definition,instrument,bound_ns);
        INSERT INTO definitions VALUES('SPY','2025-01-01','9999-12-31',1,'v1','ARCA','etf');",
    )
    .unwrap();
    let feed=format!("{:x}",Sha256::digest(br#"["xnys-history-v1","databento","equs.mini","bars.1m","synthetic","v1","raw_unadjusted"]"#));
    mini.execute(
        "INSERT INTO received VALUES(?1,?2,'SPY','ARCA','etf','v1',13,?3)",
        params![feed, day, close],
    )
    .unwrap();
    let values = br#"{"open":"600","high":"620","low":"590","close":"601","volume":"90"}"#;
    mini.execute(
        "INSERT INTO bars VALUES(?1,?2,'SPY',0,?3,?4)",
        params![feed, day, values.as_slice(), close],
    )
    .unwrap();
    let Json(result) = read(query("SPY", "SPY", "etf"))
        .await
        .map_err(|e| e.0)
        .unwrap();
    assert_eq!(
        result.reference_source.as_deref(),
        Some("databento.equs.mini")
    );
    assert_eq!(result.underlying_bar.unwrap().close.as_str(), "601");
    mini.execute("UPDATE bars SET available=available+1", [])
        .unwrap();
    let Json(result) = read(query("SPY", "SPY", "etf"))
        .await
        .map_err(|e| e.0)
        .unwrap();
    assert_eq!(
        result.missing_reason.as_deref(),
        Some("not_visible_at_cutoff")
    );
}
