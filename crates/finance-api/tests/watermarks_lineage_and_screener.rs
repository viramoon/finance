//! Integration tests for radar 3-tier watermarks, gap-to-partition receipt drilldown,
//! PIT anti-lookahead option overlay, cross-sectional factor screener, ObjectRef lineage/reuse,
//! and read-only Colab/24h-node compute capacity contracts.

use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode, header::CACHE_CONTROL},
};
use chrono::{Duration, NaiveDate, TimeZone, Utc};
use finance_api::{
    AppState,
    market_options::MarketReadSources,
    radar::{Config, Owner},
    radar_router, router, router_with_market_reads,
};
use finance_collector::radar::bars::{Bar, SettledSparse};
use finance_ib::{IbAccountMode, IbConfig};
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use std::{collections::BTreeMap, fs, os::unix::fs::PermissionsExt, path::Path, process::Command};
use tower::ServiceExt;

fn synthetic_ib_config() -> IbConfig {
    IbConfig {
        address: "127.0.0.1:4002".into(),
        account_mode: IbAccountMode::Paper,
        allowed_account: None,
        collector_client_id: 11,
        probe_client_id: 12,
        trader_client_id: 13,
        account_prefix: "DU".into(),
        connect_timeout_ms: 1000,
        heartbeat_ms: 5000,
        read_timeout_ms: 1000,
        backoff_initial_ms: 250,
        backoff_max_ms: 2000,
        jitter_ms: 50,
    }
}

fn radar_config_raw(opt_license: &str, display_live: bool) -> Config {
    let flag = if display_live { "true" } else { "false" };
    let yaml = format!(
        r#"
core: [SPY, MSFT]
watch: [QQQ]
budget: {{lines: 10, reserve: 4}}
theta:
  access:
    source: thetadata
    product: options
    license: {opt_license}
    display_live: {flag}
    record_local: true
    derive_non_display: true
    backup_personal_drive: false
ib:
  client_id: 98
  backfill: 10
  access:
    source: ibkr
    product: underlying
    license: synthetic-ib
    display_live: {flag}
    record_local: true
    derive_non_display: true
    backup_personal_drive: false
"#
    );
    serde_yaml::from_str(&yaml).unwrap()
}

fn radar_config(display_live: bool) -> Config {
    let cfg = radar_config_raw("synthetic-opt", display_live);
    cfg.validate().unwrap();
    cfg
}

fn prepare_private_roots(base: &Path) -> (std::path::PathBuf, std::path::PathBuf) {
    let data_root = base.join("data-root");
    let research_root = base.join("research-root");
    fs::create_dir_all(data_root.join("market-radar")).unwrap();
    fs::create_dir_all(&research_root).unwrap();
    fs::set_permissions(&data_root, fs::Permissions::from_mode(0o700)).unwrap();
    fs::set_permissions(
        data_root.join("market-radar"),
        fs::Permissions::from_mode(0o700),
    )
    .unwrap();
    fs::set_permissions(&research_root, fs::Permissions::from_mode(0o700)).unwrap();
    (data_root, research_root)
}

fn write_private_json(path: &Path, value: &Value) {
    if let Some(parent) = path.parent() {
        fs::create_dir_all(parent).unwrap();
    }
    fs::write(path, serde_json::to_vec(value).unwrap()).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
}

async fn get_json(app: &Router, uri: &str) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(Request::get(uri).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    assert_eq!(response.headers()[CACHE_CONTROL], "private, no-store");
    let bytes = to_bytes(response.into_body(), 2 * 1024 * 1024)
        .await
        .unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

#[test]
fn openapi_exports_all_b4_endpoints_deterministically_with_zero_float_money_or_metrics() {
    let export = || {
        let out = Command::new(env!("CARGO_BIN_EXE_finance-api"))
            .arg("export-openapi")
            .output()
            .unwrap();
        assert!(out.status.success(), "export-openapi failed");
        out.stdout
    };
    let first = export();
    let second = export();
    assert_eq!(first, second, "export-openapi must be deterministic");

    let spec: Value = serde_json::from_slice(&first).unwrap();
    let paths = &spec["paths"];
    for (path, expected_schema) in [
        ("/api/v1/market/radar/watermarks", "RadarWatermarksResponse"),
        (
            "/api/v1/market/radar/option-overlay",
            "OptionOverlayResponse",
        ),
        ("/api/v1/factors/screener", "FactorScreenerResponse"),
        ("/api/v1/research/catalog", "ResearchCatalogPage"),
        ("/api/v1/research/lineage", "ResearchLineageResponse"),
        ("/api/v1/research/capacity", "ResearchCapacityResponse"),
    ] {
        assert_eq!(
            paths[path]["get"]["responses"]["200"]["content"]["application/json"]["schema"]["$ref"],
            format!("#/components/schemas/{expected_schema}"),
            "missing or mismatched OpenAPI schema for {path}"
        );
    }

    let schemas = &spec["components"]["schemas"];
    assert_eq!(schemas["RadarDecimalText"]["type"], "string");
    assert_eq!(schemas["ResearchDecimalText"]["type"], "string");
    assert!(schemas["MinuteCoverage"]["properties"]["watermarks"].is_object());
    assert!(schemas["CoverageDay"]["properties"]["receipt"].is_object());

    fn assert_no_float_types(node: &Value, trail: &str) {
        match node {
            Value::Object(map) => {
                if let Some(t) = map.get("type") {
                    assert_ne!(t, "number", "float/number schema leak at {trail}");
                    if let Some(arr) = t.as_array() {
                        assert!(
                            !arr.iter().any(|x| x == "number"),
                            "nullable number schema leak at {trail}"
                        );
                    }
                }
                if let Some(fmt) = map.get("format").and_then(Value::as_str) {
                    assert!(
                        !matches!(fmt, "float" | "double"),
                        "float format leak at {trail}"
                    );
                }
                for (k, v) in map {
                    assert_no_float_types(v, &format!("{trail}/{k}"));
                }
            }
            Value::Array(items) => {
                for (i, v) in items.iter().enumerate() {
                    assert_no_float_types(v, &format!("{trail}[{i}]"));
                }
            }
            _ => {}
        }
    }

    for schema_name in [
        "RadarDecimalText",
        "ResearchDecimalText",
        "RadarSourceWatermark",
        "PartitionReceiptDrilldown",
        "DayPartitionReceipt",
        "RadarWatermarksResponse",
        "UnderlyingOverlayBar",
        "OptionOverlayActivitySummary",
        "OptionOverlaySkewSummary",
        "OptionOverlayContractRow",
        "OptionOverlayResponse",
        "FactorInstrumentRankRow",
        "FactorUniverseScreener",
        "FactorScreenerItem",
        "FactorScreenerResponse",
        "ValidationHoldoutSummary",
        "CorrelationMatrixSummary",
        "ResearchArtifactMetadata",
        "ColabDispatcherCapacityView",
        "ResearchNodeCapacityView",
        "ResearchCapacityResponse",
    ] {
        assert!(
            schemas[schema_name].is_object(),
            "missing schema {schema_name}"
        );
        assert_no_float_types(&schemas[schema_name], schema_name);
    }
}

#[tokio::test]
async fn radar_watermarks_and_coverage_drill_down_from_gaps_to_partition_receipts() {
    let tmp = tempfile::tempdir().unwrap();
    let (data_root, research_root) = prepare_private_roots(tmp.path());
    let radar_dir = data_root.join("market-radar");

    let now = Utc::now();
    let latest_ns = (now - Duration::minutes(4)).timestamp_nanos_opt().unwrap();
    let archive_ns = (now - Duration::minutes(8)).timestamp_nanos_opt().unwrap();
    let dev_snap_ns = (now - Duration::minutes(12)).timestamp_nanos_opt().unwrap();
    let holdout_snap_ns = (now - Duration::minutes(1)).timestamp_nanos_opt().unwrap();
    let retry_due_ms = (now + Duration::minutes(5)).timestamp_millis();

    let day_archived: NaiveDate = "2025-11-26".parse().unwrap();
    let day_gap: NaiveDate = "2025-11-28".parse().unwrap();
    let dev_covered_cutoff_ns = Utc
        .with_ymd_and_hms(2025, 11, 29, 0, 0, 0)
        .unwrap()
        .timestamp_nanos_opt()
        .unwrap();

    // 1. Seed minutes-v1.sqlite
    let ib_path = radar_dir.join("minutes-v1.sqlite");
    {
        let db = Connection::open(&ib_path).unwrap();
        db.execute_batch(include_str!("../../../sql/market-minutes.sql"))
            .unwrap();
        db.execute(
            "INSERT INTO handoff VALUES (1, 1, NULL, 'synthetic-ib', 'dig', '2025-11-25', '2025-11-28', '2025-11-25', 'rd', 0, 1, '{}')",
            [],
        )
        .unwrap();
        db.execute(
            "INSERT INTO listings VALUES ('MSFT', 'NASDAQ', 'stock', '2025-11-01', NULL, 101),
                                         ('SPY', 'ARCA', 'etf', '2025-11-01', NULL, 102)",
            [],
        )
        .unwrap();
        let bar = Bar::parse("410.25", "411.00", "409.50", "410.80", "1500").unwrap();
        let mut sparse_bars = BTreeMap::new();
        sparse_bars.insert(571_u16, bar);
        sparse_bars.insert(573_u16, bar);
        let sparse_meta = SettledSparse::from_session(&sparse_bars, 960, 2).unwrap();
        let msft_archive = format!("ibkr/bars.1m/MSFT/{day_archived}:{}", "a".repeat(64));

        db.execute(
            "INSERT INTO jobs (day, symbol, venue, asset, source, expected, actual, state, cause, tries, due_ms, updated_ns, bars, daily, archive)
             VALUES (?1, 'MSFT', 'NASDAQ', 'stock', 'ibkr', 390, 2, 'sparse', 'settled_sparse', 3, NULL, ?2, ?3, ?4, ?5)",
            params![
                day_archived.to_string(),
                archive_ns,
                serde_json::to_vec(&sparse_bars).unwrap(),
                serde_json::to_string(&sparse_meta).unwrap(),
                msft_archive,
            ],
        )
        .unwrap();
        db.execute(
            "INSERT INTO jobs (day, symbol, venue, asset, source, expected, actual, state, cause, tries, due_ms, updated_ns, archive)
             VALUES (?1, 'SPY', 'ARCA', 'etf', 'ibkr', 210, 50, 'retry', 'pacing', 4, ?2, ?3, NULL)",
            params![day_gap.to_string(), retry_due_ms, latest_ns],
        )
        .unwrap();
        // Poison rows with host path cause, secret token cause, and IBKR account ID symbol -> must be redacted!
        db.execute(
            "INSERT INTO jobs (day, symbol, venue, asset, source, expected, actual, state, cause, tries, due_ms)
             VALUES (?1, 'DU1234567', 'NASDAQ', 'stock', 'ibkr', 210, 0, 'blocked', '/var/lib/private/db', 1, NULL),
                    (?1, 'BRK.B', 'NYSE', 'stock', 'ibkr', 210, 0, 'blocked', 'api_token', 2, NULL)",
            params![day_gap.to_string()],
        )
        .unwrap();
    }
    fs::set_permissions(&ib_path, fs::Permissions::from_mode(0o600)).unwrap();

    // 2. Seed options-v1.sqlite
    let opt_path = radar_dir.join("options-v1.sqlite");
    {
        let db = Connection::open(&opt_path).unwrap();
        db.execute_batch(include_str!("../../../sql/option-research.sql"))
            .unwrap();
        db.execute(
            r#"INSERT INTO option_owner VALUES (1, 1, 'synthetic-opt', '["100000",{},570,{},10]')"#,
            [],
        )
        .unwrap();
        db.execute(
            "INSERT INTO work (day, root, kind, lo, hi, state, attempts, next_ns, rows, completed_ns, reason)
             VALUES (?1, 'SPY', 'ohlc', 34200000, 57600000, 'done', 1, 0, 120, ?2, NULL),
                    (?3, 'QQQ', 'ohlc', 34200000, 46800000, 'retry', 2, ?4, 0, NULL, 'throttled'),
                    (?3, 'U7654321', 'ohlc', 34200000, 46800000, 'blocked', 1, 0, 0, NULL, 'denied')",
            params![
                day_archived.to_string(),
                latest_ns,
                day_gap.to_string(),
                retry_due_ms * 1_000_000,
            ],
        )
        .unwrap();
        db.execute(
            "INSERT INTO restored (day, root, partition_key, digest, rejected)
             VALUES (?1, 'SPY', 'thetadata/option.1m/SPY/2025-11-26', ?2, 0)",
            params![day_archived.to_string(), "b".repeat(64)],
        )
        .unwrap();
    }
    fs::set_permissions(&opt_path, fs::Permissions::from_mode(0o600)).unwrap();

    // 3. Seed tape-v1.sqlite
    let tape_path = radar_dir.join("tape-v1.sqlite");
    {
        let db = Connection::open(&tape_path).unwrap();
        db.execute_batch(include_str!("../../../sql/market-options.sql"))
            .unwrap();
        db.execute("INSERT INTO tape_owner VALUES (1, 1, 'synthetic-opt')", [])
            .unwrap();
        db.execute(
            "INSERT INTO tape_days (day, connections, interruptions, invalid, duplicates, conflicts, last_ns, active, sealed)
             VALUES (?1, 1, 0, 0, 0, 0, ?2, 0, 1)",
            params![day_archived.to_string(), archive_ns],
        )
        .unwrap();
        db.execute(
            "INSERT INTO tape_days (day, connections, interruptions, invalid, duplicates, conflicts, last_ns, active, sealed)
             VALUES (?1, 2, 1, 0, 0, 0, ?2, 0, 0)",
            params![day_gap.to_string(), latest_ns],
        )
        .unwrap();
        db.execute(
            "INSERT INTO tape_series (day, symbol, trades, unpaired, corrections, first_ms, last_ms, archive)
             VALUES (?1, 'SPY', 40, 0, 0, 34200000, 57500000, ?2),
                    (?3, 'IWM', 12, 1, 0, 34200000, 40000000, NULL)",
            params![
                day_archived.to_string(),
                format!("thetadata/option.trade_quote/SPY/{day_archived}:{}", "c".repeat(64)),
                day_gap.to_string(),
            ],
        )
        .unwrap();
    }
    fs::set_permissions(&tape_path, fs::Permissions::from_mode(0o600)).unwrap();

    // 4. Seed events-v1.sqlite
    let events_path = radar_dir.join("events-v1.sqlite");
    {
        let db = Connection::open(&events_path).unwrap();
        db.execute_batch(
            "CREATE TABLE quarantine_receipts(digest BLOB PRIMARY KEY) WITHOUT ROWID;
             CREATE TABLE events(
                 series TEXT NOT NULL, measure TEXT NOT NULL, period TEXT NOT NULL,
                 lane TEXT NOT NULL, available INTEGER NOT NULL, recorded INTEGER NOT NULL,
                 release_id TEXT NOT NULL, batch INTEGER NOT NULL, digest BLOB NOT NULL, frame BLOB NOT NULL
             );",
        )
        .unwrap();
        db.execute(
            "INSERT INTO events VALUES ('CPI', 'headline', '2025-10', 'macro', ?1, ?2, 'rel-1', 1, X'01', X'02')",
            params![latest_ns, archive_ns],
        )
        .unwrap();
        db.execute("INSERT INTO quarantine_receipts VALUES (X'AA')", [])
            .unwrap();
    }
    fs::set_permissions(&events_path, fs::Permissions::from_mode(0o600)).unwrap();

    // 5. Seed publish_watermarks.sqlite3 in research_root with dev and holdout rows!
    let wm_db_path = research_root.join("publish_watermarks.sqlite3");
    {
        let db = Connection::open(&wm_db_path).unwrap();
        db.execute_batch(
            "CREATE TABLE publish_watermarks (
                 kind TEXT NOT NULL,
                 object_id TEXT NOT NULL,
                 visibility_partition TEXT NOT NULL,
                 version TEXT NOT NULL,
                 object_digest TEXT NOT NULL,
                 manifest_digest TEXT NOT NULL,
                 dev_cutoff_ns INTEGER NOT NULL,
                 max_first_available_ts_ns INTEGER NOT NULL,
                 revision_seq INTEGER NOT NULL,
                 partition_count INTEGER NOT NULL,
                 row_count INTEGER NOT NULL,
                 updated_at_ns INTEGER NOT NULL,
                 PRIMARY KEY (kind, object_id, visibility_partition)
             );",
        )
        .unwrap();
        for (kind, vis, upd_ns) in [
            ("dataset_bars", "dev", dev_snap_ns),
            ("dataset_bars", "holdout", holdout_snap_ns),
            ("dataset_options", "dev", dev_snap_ns),
            ("dataset_macro", "dev", dev_snap_ns),
        ] {
            db.execute(
                "INSERT INTO publish_watermarks VALUES (?1, 'us/core', ?2, '1.0.0', ?3, ?4, ?5, ?5, 1, 2, 500, ?6)",
                params![
                    kind,
                    vis,
                    format!("sha256:{}", "1".repeat(64)),
                    format!("sha256:{}", "2".repeat(64)),
                    dev_covered_cutoff_ns,
                    upd_ns,
                ],
            )
            .unwrap();
        }
        db.execute_batch(
            "CREATE TABLE published_sessions AS
            SELECT kind,object_id,manifest_digest,'MSFT' AS symbol,'2025-11-26' AS day
            FROM publish_watermarks WHERE visibility_partition='dev' AND kind='dataset_bars';",
        )
        .unwrap();
        // An independent dev product cannot advance the IBKR snapshot watermark.
        db.execute(
            "INSERT INTO publish_watermarks SELECT kind, 'feeds/thetadata/synthetic', 'dev',
             version, object_digest, manifest_digest, dev_cutoff_ns, max_first_available_ts_ns,
             revision_seq, partition_count, row_count, updated_at_ns
             FROM publish_watermarks WHERE kind='dataset_bars' AND visibility_partition='holdout'",
            [],
        )
        .unwrap();
    }
    fs::set_permissions(&wm_db_path, fs::Permissions::from_mode(0o600)).unwrap();

    let mut sources = MarketReadSources::default();
    let _owner = Owner::attach(
        &mut sources,
        Some(radar_config(true)),
        data_root.clone(),
        || Ok(synthetic_ib_config()),
    )
    .unwrap()
    .unwrap();
    let app = router_with_market_reads(
        AppState {
            data_root: data_root.clone(),
            research_root: research_root.clone(),
        },
        sources,
    );

    let (status, body) = get_json(&app, "/api/v1/market/radar/watermarks").await;
    assert_eq!(status, StatusCode::OK, "{body}");
    let body_text = body.to_string();
    assert!(!body_text.contains("/var/lib"));
    assert!(!body_text.contains("api_token"));
    assert!(!body_text.contains("DU1234567"));
    assert!(!body_text.contains("U7654321"));
    assert!(!body_text.contains(data_root.to_str().unwrap()));

    let src_list = body["sources"].as_array().unwrap();
    assert_eq!(src_list.len(), 4);
    let ib_src = src_list.iter().find(|s| s["source"] == "ib").unwrap();
    assert!(ib_src["latest_data_at"].is_string());
    assert!(ib_src["verified_archive_at"].is_string());
    let expected_dev_snap = chrono::DateTime::<Utc>::from_timestamp_nanos(dev_snap_ns);
    let actual_ib_snap: chrono::DateTime<Utc> =
        serde_json::from_value(ib_src["research_snapshot_at"].clone()).unwrap();
    assert_eq!(
        actual_ib_snap, expected_dev_snap,
        "Holdout watermark must never leak into research_snapshot_at"
    );
    assert_eq!(ib_src["next_retry_due_ms"], retry_due_ms);
    assert_eq!(ib_src["pending_backfill_window"]["start_day"], "2025-11-28");
    assert_eq!(ib_src["backlog_by_cause"]["pacing"], 1);
    assert_eq!(ib_src["backlog_by_cause"]["other"], 2);
    assert_eq!(ib_src["sample_gap_symbols"], json!(["BRK.B", "SPY"]));

    // Drill down directly to MSFT settled-sparse archived partition receipt
    let (status, msft_drill) = get_json(
        &app,
        "/api/v1/market/radar/watermarks?source=ib&symbol=MSFT&start=2025-11-26&end=2025-11-28",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let parts = msft_drill["partitions"].as_array().unwrap();
    assert_eq!(parts.len(), 1);
    assert_eq!(parts[0]["symbol"], "MSFT");
    assert_eq!(parts[0]["gap_class"], "settled_sparse");
    assert_eq!(parts[0]["partition_key"], "ibkr/bars.1m/MSFT/2025-11-26");
    assert_eq!(parts[0]["receipt_sha256"], "a".repeat(64));
    assert_eq!(parts[0]["archive_replicas_verified"], true);
    assert_eq!(parts[0]["research_snapshot_published"], true);
    assert_eq!(parts[0]["attempt_count"], 3);
    assert_eq!(parts[0]["settled_sparse"], true);
    assert_eq!(parts[0]["settled_sparse_detail"]["confirmations"], 2);
    assert_eq!(parts[0]["settled_sparse_detail"]["observed_minutes"], 2);

    let (_, report) = get_json(
        &app,
        "/api/v1/market/radar/watermarks?source=options&symbol=SPY",
    )
    .await;
    let detail = &report["partitions"][0];
    assert_eq!(detail["state"], "done");
    assert_eq!(detail["gap_class"], "regular_bar");
    assert_eq!(
        detail["archive_replicas_verified"], false,
        "restored tape is independent"
    );
    let db = Connection::open(&opt_path).unwrap();
    db.execute_batch("CREATE TABLE cold_study(day,root,digest);")
        .unwrap();
    db.execute(
        "INSERT INTO cold_study VALUES ('2025-11-26','SPY',?)",
        ["a".repeat(64)],
    )
    .unwrap();
    let (_, report) = get_json(
        &app,
        "/api/v1/market/radar/watermarks?source=options&symbol=SPY",
    )
    .await;
    let detail = &report["partitions"][0];
    assert_eq!(detail["state"], "archived");
    assert_eq!(detail["receipt_sha256"], "a".repeat(64));
    assert_eq!(detail["archive_replicas_verified"], true);
    let (status, report) = get_json(&app, "/api/v1/market/radar/coverage?symbol=SPY&expiry=2025-12-19&strike=500&right=C&start=2025-11-26&end=2025-11-26").await;
    assert_eq!(status, StatusCode::OK, "{report}");
    assert_eq!(report["days"][0]["state"], "pending");
    assert!(
        report["days"][0]["minutes"]
            .as_str()
            .unwrap()
            .bytes()
            .all(|b| b == b'w')
    );
    let (status, report) = get_json(
        &app,
        "/api/v1/market/radar/prints?root=SPY&session_date=2025-11-26&unusual=true",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{report}");
    assert_eq!(report["pending"], true);
    let tape = Connection::open(&tape_path).unwrap();
    tape.execute_batch(
        "UPDATE tape_days SET conflicts=1 WHERE day='2025-11-26';
             INSERT INTO tape_series(day,symbol,trades,unpaired,corrections,first_ms,last_ms)
             VALUES ('2025-11-26','SYN',1,0,0,0,0);
             INSERT INTO print_conflicts VALUES ('2025-11-26','SYN','C',0,'{}');",
    )
    .unwrap();
    let (_, report) = get_json(
        &app,
        "/api/v1/market/radar/watermarks?source=tape&start=2025-11-26&end=2025-11-26",
    )
    .await;
    assert_eq!(report["partitions"][0]["symbol"], "SPY");
    assert_eq!(report["partitions"][0]["state"], "archived");
    assert_eq!(report["partitions"][1]["state"], "conflict");
    assert!(
        !report["sources"][0]["sample_gap_symbols"]
            .as_array()
            .unwrap()
            .contains(&json!("SPY"))
    );

    // Verify additive watermarks & per-day receipt on /api/v1/market/radar/coverage
    let (cov_status, cov_body) = get_json(
        &app,
        "/api/v1/market/radar/coverage?symbol=MSFT&start=2025-11-26&end=2025-11-28",
    )
    .await;
    assert_eq!(cov_status, StatusCode::OK, "{cov_body}");
    assert_eq!(cov_body["watermarks"]["source"], "ib");
    assert_eq!(
        cov_body["days"][0]["receipt"]["receipt_sha256"],
        "a".repeat(64)
    );
    assert_eq!(cov_body["days"][0]["receipt"]["settled_sparse"], true);
    assert_eq!(
        cov_body["days"][0]["receipt"]["research_snapshot_published"],
        true
    );
}

#[tokio::test]
async fn radar_option_overlay_enforces_license_and_blocks_future_quotes_and_t_plus_1_oi_lookahead()
{
    let tmp = tempfile::tempdir().unwrap();
    let (data_root, research_root) = prepare_private_roots(tmp.path());
    let radar_dir = data_root.join("market-radar");

    // 2025-11-26 is Wednesday EST (UTC-5):
    // Midnight ET = 2025-11-26T05:00:00Z
    // Minute 570 (09:30 ET) opens 14:30:00Z, closes 14:31:00Z!
    let midnight_ns = Utc
        .with_ymd_and_hms(2025, 11, 26, 5, 0, 0)
        .unwrap()
        .timestamp_nanos_opt()
        .unwrap();
    let bar_570_close_ns = midnight_ns + 571_i64 * 60_000_000_000;
    let t_morning_oi_ns = midnight_ns + 405_i64 * 60_000_000_000; // 06:45 ET on T (<= bar_close_ns)
    let t_plus_1_oi_ns = midnight_ns + (1440 + 405) * 60_000_000_000; // 06:45 ET on T+1 (> bar_close_ns!)

    let ib_path = radar_dir.join("minutes-v1.sqlite");
    {
        let db = Connection::open(&ib_path).unwrap();
        db.execute_batch(include_str!("../../../sql/market-minutes.sql"))
            .unwrap();
        db.execute(
            "INSERT INTO handoff VALUES (1, 1, NULL, 'synthetic-ib', 'd', '2025-11-25', '2025-11-26', '2025-11-25', 'r', 0, 1, '{}')",
            [],
        )
        .unwrap();
        db.execute(
            "INSERT INTO listings VALUES ('SPY', 'ARCA', 'etf', '2025-11-01', NULL, 102)",
            [],
        )
        .unwrap();
        let bar_571 = Bar::parse("500.10", "500.90", "499.80", "500.50", "12345.5").unwrap();
        let bar_572 = Bar::parse("500.50", "502.00", "500.40", "501.75", "20000").unwrap();
        let mut map = BTreeMap::new();
        map.insert(571_u16, bar_571);
        map.insert(572_u16, bar_572);
        db.execute(
            "INSERT INTO jobs (day, symbol, venue, asset, source, expected, actual, state, bars)
             VALUES ('2025-11-26', 'SPY', 'ARCA', 'etf', 'ibkr', 390, 2, 'retry', ?1)",
            params![serde_json::to_vec(&map).unwrap()],
        )
        .unwrap();
    }
    fs::set_permissions(&ib_path, fs::Permissions::from_mode(0o600)).unwrap();

    let opt_path = radar_dir.join("options-v1.sqlite");
    {
        let db = Connection::open(&opt_path).unwrap();
        db.execute_batch(include_str!("../../../sql/option-research.sql"))
            .unwrap();
        db.execute(
            r#"INSERT INTO option_owner VALUES (1, 1, 'synthetic-opt', '["100000",{},570,{},10]')"#,
            [],
        )
        .unwrap();

        // Visible prints at 09:30:20 ET (ms = 34_220_000) and 09:30:40 ET (ms = 34_240_000)
        let call_vis_ns = midnight_ns + 34_220_000_i64 * 1_000_000;
        let put_vis_ns = midnight_ns + 34_240_000_i64 * 1_000_000;
        // Future print at 09:31:15 ET (ms = 34_275_000 > bar_570_close_ns!)
        let call_future_ns = midnight_ns + 34_275_000_i64 * 1_000_000;

        let call_sample = json!({
            "price": "4.20",
            "size": "10",
            "available_ns": call_vis_ns.to_string(),
            "side": "buy",
            "quote_ms": 34_220_000,
            "bid": "4.10",
            "ask": "4.30"
        });
        let put_sample = json!({
            "price": "3.80",
            "size": "15",
            "available_ns": put_vis_ns.to_string(),
            "side": "sell",
            "quote_ms": 34_240_000,
            "bid": "3.70",
            "ask": "3.90"
        });
        let future_sample = json!({
            "price": "9.99",
            "size": "500",
            "available_ns": call_future_ns.to_string(),
            "side": "buy",
            "quote_ms": 34_275_000,
            "bid": "9.90",
            "ask": "10.10"
        });

        db.execute(
            "INSERT INTO pairs (id, day, root, ms, expiry, strike, right, seq, exchange, condition, ordered)
             VALUES (1, '2025-11-26', 'SPY', 34220000, '2025-12-19', 525000, 'C', 1, 1, 0, ?1),
                    (2, '2025-11-26', 'SPY', 34240000, '2025-12-19', 475000, 'P', 2, 1, 0, ?2),
                    (3, '2025-11-26', 'SPY', 34275000, '2025-12-19', 525000, 'C', 3, 1, 0, ?3)",
            params![
                call_sample.to_string(),
                put_sample.to_string(),
                future_sample.to_string()
            ],
        )
        .unwrap();

        // Greeks: ATM 500C (0.1800), OTM 475P (0.2150), OTM 525C (0.1650) at 09:30:45 ET, plus future 09:31:30 ET
        for (ms, strike, right, iv_s, avail_ns) in [
            (34_245_000_u32, 500_000_i64, "C", "0.1800", put_vis_ns),
            (34_245_000_u32, 475_000_i64, "P", "0.2150", put_vis_ns),
            (34_245_000_u32, 525_000_i64, "C", "0.1650", put_vis_ns),
            (34_290_000_u32, 500_000_i64, "C", "0.9999", call_future_ns),
        ] {
            let g = json!({
                "ms": ms,
                "available_ns": avail_ns.to_string(),
                "spot_ms": ms,
                "spot": "500.50",
                "gamma": "0.0125",
                "iv": iv_s
            });
            db.execute(
                "INSERT INTO greeks (day, root, expiry, strike, right, ms, body)
                 VALUES ('2025-11-26', 'SPY', '2025-12-19', ?1, ?2, ?3, ?4)",
                params![strike, right, ms, g.to_string()],
            )
            .unwrap();
        }

        // Contracts OI:
        // - 2025-11-25 rows published on T morning (06:45 ET <= bar_close_ns) -> VISIBLE (1200 C, 1800 P)
        // - 2025-11-26 rows published on T+1 morning (06:45 ET T+1 > bar_close_ns) -> BLOCKED (99999 C, 88888 P)!
        // - Unverified NULL oi_ns row -> BLOCKED!
        db.execute(
            "INSERT INTO contracts (day, root, expiry, strike, right, oi, publication_ms, oi_ns)
             VALUES ('2025-11-25', 'SPY', '2025-12-19', 525000, 'C', 1200, 24300000, ?1),
                    ('2025-11-25', 'SPY', '2025-12-19', 475000, 'P', 1800, 24300000, ?1),
                    ('2025-11-26', 'SPY', '2025-12-19', 525000, 'C', 99999, 24300000, ?2),
                    ('2025-11-26', 'SPY', '2025-12-19', 475000, 'P', 88888, 24300000, ?2),
                    ('2025-11-26', 'SPY', '2025-12-19', 500000, 'C', 77777, NULL, NULL)",
            params![t_morning_oi_ns, t_plus_1_oi_ns],
        )
        .unwrap();
    }
    fs::set_permissions(&opt_path, fs::Permissions::from_mode(0o600)).unwrap();

    let mut config = radar_config(true);
    config
        .theta
        .as_mut()
        .unwrap()
        .multipliers
        .insert("TEST1".into(), 50);
    let mut sources = MarketReadSources::default();
    let owner = Owner::attach(&mut sources, Some(config), data_root.clone(), || {
        Ok(synthetic_ib_config())
    })
    .unwrap()
    .unwrap();
    let sock_app = radar_router(
        AppState {
            data_root: data_root.clone(),
            research_root: research_root.clone(),
        },
        sources,
    );

    let (status, overlay) = get_json(
        &sock_app,
        "/api/v1/market/radar/option-overlay?symbol=SPY&session_date=2025-11-26&minute=570",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{overlay}");
    assert_eq!(overlay["bar_close_ns"], bar_570_close_ns);
    assert_eq!(overlay["underlying_bar"]["close"], "500.5");
    assert_eq!(overlay["underlying_bar"]["volume"], "12345.5");

    // Verify future 500-lot call print & future 0.9999 Greek IV were excluded!
    let act = &overlay["activity_summary"];
    assert_eq!(act["call_volume"], "10");
    assert_eq!(act["put_volume"], "15");
    assert_eq!(act["total_volume"], "25");
    assert_eq!(act["put_call_volume_ratio"], "1.5");
    assert_eq!(act["excluded_future_quotes"], 2);

    // Verify T+1 OI (99999, 88888) and NULL-timestamp OI (77777) were strictly blocked!
    assert_eq!(act["visible_call_oi"], "1200");
    assert_eq!(act["visible_put_oi"], "1800");
    assert_eq!(act["total_visible_oi"], "3000");
    assert_eq!(act["put_call_oi_ratio"], "1.5");
    assert_eq!(act["excluded_future_oi"], 3);

    // Skew: put 0.215 - call 0.165 = 0.05 exact Decimal string!
    let skew = &overlay["skew_summary"];
    assert_eq!(skew["reference_spot"], "500.5");
    assert_eq!(skew["atm_iv"], "0.18");
    assert_eq!(skew["put_25d_proxy_iv"], "0.215");
    assert_eq!(skew["call_25d_proxy_iv"], "0.165");
    assert_eq!(skew["put_call_iv_skew"], "0.05");
    assert_eq!(
        overlay["term_structure"],
        json!([
            {"expiry":"2025-12-19","atm_strike":"500","atm_iv":"0.18"}
        ])
    );
    assert_eq!(
        overlay["smile_points"],
        json!([
            {"expiry":"2025-12-19","strike":"475","right":"P","iv":"0.215"},
            {"expiry":"2025-12-19","strike":"500","right":"C","iv":"0.18"},
            {"expiry":"2025-12-19","strike":"525","right":"C","iv":"0.165"}
        ])
    );

    for row in overlay["chain"].as_array().unwrap() {
        if let Some(qts) = row["quote_ts_ns"].as_i64() {
            assert!(qts <= bar_570_close_ns);
        }
        if let Some(ots) = row["oi_available_ts_ns"].as_i64() {
            assert!(ots <= bar_570_close_ns);
        }
    }

    let overlay_url = "/api/v1/market/radar/option-overlay?session_date=2025-11-26&minute=570";
    for delta in [60_000_000_000, 50_000_000_000, 1] {
        let cutoff = bar_570_close_ns - delta;
        let (status, before) = get_json(
            &sock_app,
            &format!("{overlay_url}&symbol=SPY&bar_close_ns={cutoff}"),
        )
        .await;
        assert_eq!(status, StatusCode::OK);
        assert!(before["underlying_bar"].is_null());
        if delta > 1 {
            assert!(before["skew_summary"]["reference_spot"].is_null());
            assert!(before.get("term_structure").is_none());
            assert!(before.get("smile_points").is_none());
        } else {
            // A Greek published by now may independently supply a spot.
            assert_eq!(before["skew_summary"]["reference_spot"], "500.5");
        }
    }
    overlay_evidence(&sock_app, &opt_path, overlay_url, bar_570_close_ns).await;
    let study = Connection::open(&opt_path).unwrap();
    study
        .execute_batch("CREATE TABLE cold_study(day,root,digest);")
        .unwrap();
    study
        .execute(
            "INSERT INTO cold_study VALUES ('2025-11-26','SPY',?)",
            ["a".repeat(64)],
        )
        .unwrap();
    let url = format!("{overlay_url}&symbol=SPY");
    assert_eq!(
        get_json(&sock_app, &url).await.0,
        StatusCode::SERVICE_UNAVAILABLE
    );
    study.execute("DELETE FROM cold_study", []).unwrap();
    assert_eq!(
        get_json(&sock_app, &url).await.1["activity_summary"],
        overlay["activity_summary"]
    );

    // Attempt to pass bar_close_ns beyond the bar close -> rejected 400!
    let (bad_status, _) = get_json(
        &sock_app,
        &format!(
            "/api/v1/market/radar/option-overlay?symbol=SPY&session_date=2025-11-26&minute=570&bar_close_ns={}",
            bar_570_close_ns + 1
        ),
    )
    .await;
    assert_eq!(bad_status, StatusCode::BAD_REQUEST);

    // Non-display license is rejected at radar attachment, and mismatched ledger grant is denied at read time!
    drop(sock_app);
    drop(owner);
    let mut non_display_sources = MarketReadSources::default();
    assert!(
        Owner::attach(
            &mut non_display_sources,
            Some(radar_config_raw("synthetic-opt", false)),
            data_root.clone(),
            || Ok(synthetic_ib_config()),
        )
        .is_err()
    );

    let mut mismatched_sources = MarketReadSources::default();
    let wrong_grant_cfg = radar_config_raw("other-ungranted-opt", true);
    wrong_grant_cfg.validate().unwrap();
    let _denied_owner = Owner::attach(
        &mut mismatched_sources,
        Some(wrong_grant_cfg),
        data_root.clone(),
        || Ok(synthetic_ib_config()),
    )
    .unwrap()
    .unwrap();
    let denied_app = router_with_market_reads(
        AppState {
            data_root,
            research_root,
        },
        mismatched_sources,
    );
    let (denied_status, denied_body) = get_json(
        &denied_app,
        "/api/v1/market/radar/option-overlay?symbol=SPY&session_date=2025-11-26&minute=570",
    )
    .await;
    assert_eq!(denied_status, StatusCode::SERVICE_UNAVAILABLE);
    assert_eq!(
        denied_body["error"]["code"],
        "market_read_source_unavailable"
    );
}

async fn overlay_evidence(app: &Router, path: &Path, url: &str, close_ns: i64) {
    let db = Connection::open(path).unwrap();
    let print = json!({"price":"2","size":"3","side":"buy","bid":"1","ask":"2",
        "available_ns":(close_ns-50_000_000_000).to_string()});
    let mut late = print.clone();
    late["available_ns"] = (close_ns + 1).to_string().into();
    let mut opposite = print.clone();
    opposite["side"] = "sell".into();
    let mut different = print.clone();
    different["price"] = "1".into();
    for root in ["TEST1", "TEST2"] {
        db.execute("INSERT INTO pairs(day,root,ms,expiry,strike,right,seq,exchange,condition,disputed,live,ordered,strict,inclusive)
            VALUES ('2025-11-26',?1,34201000,'2025-12-19',500000,'C',1,1,0,0,?2,?3,NULL,NULL),
                   ('2025-11-26',?1,34201000,'2025-12-19',500000,'C',2,1,40,0,?2,NULL,NULL,NULL),
                   ('2025-11-26',?1,34201000,'2025-12-19',500000,'C',3,1,0,1,?2,NULL,NULL,NULL),
                   ('2025-11-26',?1,34201000,'2025-12-19',500000,'C',4,1,0,0,NULL,NULL,?2,NULL),
                   ('2025-11-26',?1,34201000,'2025-12-19',500000,'C',5,1,0,0,?2,?5,NULL,NULL),
                   ('2025-11-26',?1,34201000,'2025-12-19',500000,'C',6,1,0,0,NULL,NULL,?2,?4),
                   ('2025-11-26',?1,34201000,'2025-12-19',500000,'P',7,1,0,0,NULL,NULL,?4,?4)",
            params![root,print.to_string(),late.to_string(),opposite.to_string(),different.to_string()]).unwrap();
        for minute in [570, 571] {
            let (status, result) = get_json(
                app,
                &format!(
                    "{}&symbol={root}",
                    url.replace("minute=570", &format!("minute={minute}"))
                ),
            )
            .await;
            assert_eq!(status, StatusCode::OK, "{result}");
            let summary = &result["activity_summary"];
            assert_eq!(summary["call_volume"], "9");
            assert_eq!(summary["put_volume"], "3");
            assert_eq!(summary["net_signed_volume"], "0");
            assert_eq!(
                summary["call_premium"],
                if root == "TEST1" { "900" } else { "0" }
            );
            assert_eq!(
                summary["put_premium"],
                if root == "TEST1" { "300" } else { "0" }
            );
            assert_eq!(result["chain"][0]["trade_count"], 3);
        }
    }

    // Insert in reverse sequence order. The quote and OI clocks are independent.
    db.execute(
        "WITH RECURSIVE dates(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM dates WHERE n<26),
                   strikes(x) AS (VALUES(1) UNION ALL SELECT x+1 FROM strikes WHERE x<1000)
                INSERT INTO contracts(day,root,expiry,strike,right,oi,oi_ns)
                SELECT date('2025-10-30','+'||n||' day'),'MSFT','2025-12-19',x*1000,'C',n,?1+n
                FROM dates CROSS JOIN strikes",
        [close_ns - 1000],
    )
    .unwrap();
    db.execute(
        "INSERT INTO contracts(day,root,expiry,strike,right,oi,oi_ns)
                   VALUES ('2025-11-26','MSFT','2025-12-19',1000,'C',999,?1)",
        [close_ns + 1],
    )
    .unwrap();
    for (offset, delay, iv) in [(1, 1, "0.2"), (2, 2, "0.3"), (3, -1, "0.4")] {
        let body = json!({"available_ns": (close_ns-delay).to_string(), "iv":iv});
        db.execute(
            "INSERT INTO greeks(day,root,expiry,strike,right,ms,body)
                    VALUES ('2025-11-26','MSFT','2025-12-19',1000,'C',?1,?2)",
            params![34_200_000 + offset, body.to_string()],
        )
        .unwrap();
    }
    let mut prior = 0;
    for n in [24_999, 25_000, 25_001] {
        db.execute(
            "WITH RECURSIVE seq(i) AS (VALUES(?1) UNION ALL SELECT i-1 FROM seq WHERE i>?2)
            INSERT INTO pairs(day,root,ms,expiry,strike,right,seq,exchange,condition,live)
            SELECT '2025-11-26','MSFT',34201000,'2025-12-19',1000,'C',i,1,0,?3 FROM seq",
            params![n, prior + 1, print.to_string()],
        )
        .unwrap();
        prior = n;
        let limit = if n == 25_000 { 64 } else { 1 };
        let (status, result) =
            get_json(app, &format!("{url}&symbol=MSFT&max_contracts={limit}")).await;
        assert_eq!(status, StatusCode::OK, "{result}");
        let summary = &result["activity_summary"];
        assert_eq!(summary["total_volume"], (n * 3).to_string());
        assert_eq!(summary["call_premium"], (n * 600).to_string());
        assert_eq!(summary["total_visible_oi"], "26000");
        assert_eq!(summary["excluded_future_oi"], 1);
        assert_eq!(result["chain"][0]["iv"], "0.3");
        assert_eq!(result["chain"].as_array().unwrap().len(), limit);
    }
    let (_, result) = get_json(app, &format!("{url}&symbol=MSFT&expiry=2025-12-12")).await;
    assert_eq!(result["activity_summary"]["visible_contracts"], 0);
}

#[tokio::test]
async fn factor_screener_serves_exact_decimals_filters_universes_and_rejects_floats_or_mutable_versions()
 {
    let tmp = tempfile::tempdir().unwrap();
    let (data_root, research_root) = prepare_private_roots(tmp.path());
    let app = router(AppState {
        data_root: data_root.clone(),
        research_root: research_root.clone(),
    });

    // Empty when unpublished
    let (st_empty, empty_body) = get_json(&app, "/api/v1/factors/screener").await;
    assert_eq!(st_empty, StatusCode::OK);
    assert_eq!(empty_body["items"], json!([]));
    assert_eq!(empty_body["freshness"], "unknown");

    let snap_path = data_root.join("finance-state/factor-research/screener-v1.json");
    let valid_snapshot = json!({
        "schema_version": 1,
        "as_of": "2026-04-03T20:30:00Z",
        "freshness": "fresh",
        "items": [
            {
                "rank": 1,
                "object_ref": {
                    "kind": "factor_panel",
                    "id": "alpha/rev_5d",
                    "version": "1.0.0",
                    "digest": format!("sha256:{}", "1".repeat(64))
                },
                "title": "5-Day Intraday Reversal",
                "review_state": "approved",
                "tradable": false,
                "study_digest": format!("sha256:{}", "2".repeat(64)),
                "access": {
                    "license_id": "synthetic-research-v1",
                    "cross_device": true,
                    "hosted_colab": true,
                    "display_allowed": true,
                    "derive_allowed": true,
                    "expires_at_ns": null,
                    "revoked": false
                },
                "rank_ic": "0.064123456789012345",
                "icir": "1.842500000000000001",
                "net_return": "0.18420000",
                "gross_return": "0.21500000",
                "turnover": "0.31250000",
                "max_pairwise_corr": "0.42100000",
                "coverage_ratio": "0.98500000",
                "dataset_window": {
                    "dataset_ref": {
                        "kind": "dataset_bars",
                        "id": "us/equities_1d",
                        "version": "1.0.0",
                        "digest": format!("sha256:{}", "3".repeat(64))
                    },
                    "start": "2024-01-02",
                    "end": "2026-04-03",
                    "as_of": "2026-04-03T20:00:00Z",
                    "bar_frequency": "1d"
                },
                "applicability_bounds": {
                    "asset_scope": ["stock", "etf"],
                    "universe_id": "us_liquid_500",
                    "min_liquidity_notional": "5000000",
                    "horizon_bars": 5,
                    "max_capacity_notional": "25000000",
                    "regime_notes": ["Exclude earnings halt sessions"]
                },
                "universes": [
                    {
                        "id": "us_liquid_500",
                        "label": "US Liquid 500",
                        "traded_value_currency": "USD",
                        "rows": [
                            {
                                "rank": 1,
                                "instrument": "AAPL",
                                "value": "2.41500000",
                                "percentile": "99.2",
                                "return_5d_percent": "-3.15",
                                "return_20d_percent": "4.80",
                                "traded_value": "8450000000.50",
                                "freshness": "fresh"
                            },
                            {
                                "rank": 2,
                                "instrument": "MSFT",
                                "value": "1.87500000",
                                "percentile": "95.0",
                                "return_5d_percent": "-1.40",
                                "return_20d_percent": "2.10",
                                "traded_value": "6120000000.00",
                                "freshness": "fresh"
                            }
                        ]
                    }
                ]
            },
            {
                "rank": 2,
                "object_ref": {
                    "kind": "factor_definition",
                    "id": "alpha/vol_skew",
                    "version": "2.1.0",
                    "digest": format!("sha256:{}", "4".repeat(64))
                },
                "title": "IV Put-Call Skew Momentum",
                "review_state": "candidate",
                "tradable": false,
                "study_digest": format!("sha256:{}", "5".repeat(64)),
                "access": {
                    "license_id": "synthetic-research-v1",
                    "cross_device": true,
                    "hosted_colab": false,
                    "display_allowed": true,
                    "derive_allowed": true,
                    "expires_at_ns": null,
                    "revoked": false
                },
                "rank_ic": "0.0485",
                "icir": "1.3100",
                "net_return": "0.1210",
                "turnover": "0.2200",
                "max_pairwise_corr": "0.2900",
                "dataset_window": {
                    "start": "2024-01-02",
                    "end": "2026-04-03",
                    "as_of": "2026-04-03T20:00:00Z",
                    "bar_frequency": "1d"
                },
                "applicability_bounds": {
                    "asset_scope": ["stock"],
                    "universe_id": "us_optionable_200",
                    "horizon_bars": 10
                },
                "universes": []
            }
        ]
    });
    write_private_json(&snap_path, &valid_snapshot);

    // Page 1 (limit=1)
    let (st1, p1) = get_json(&app, "/api/v1/factors/screener?limit=1").await;
    assert_eq!(st1, StatusCode::OK, "{p1}");
    assert_eq!(p1["items"].as_array().unwrap().len(), 1);
    assert_eq!(p1["items"][0]["rank_ic"], "0.064123456789012345");
    assert_eq!(
        p1["items"][0]["universes"][0]["rows"][0]["instrument"],
        "AAPL"
    );
    let cursor = p1["next_cursor"].as_str().unwrap();

    // Page 2
    let (st2, p2) = get_json(
        &app,
        &format!("/api/v1/factors/screener?limit=1&after={cursor}"),
    )
    .await;
    assert_eq!(st2, StatusCode::OK);
    assert_eq!(p2["items"].as_array().unwrap().len(), 1);
    assert_eq!(p2["items"][0]["object_ref"]["id"], "alpha/vol_skew");
    assert!(p2["next_cursor"].is_null());

    // Mutable version 'latest' is rejected 400
    let (st_lat, err_lat) = get_json(&app, "/api/v1/factors/screener?version=latest").await;
    assert_eq!(st_lat, StatusCode::BAD_REQUEST);
    assert_eq!(err_lat["error"]["code"], "mutable_version_forbidden");

    let mut tied = valid_snapshot.clone();
    tied["items"][1] = tied["items"][0].clone();
    tied["items"][1]["object_ref"]["kind"] = json!("factor_definition");
    tied["items"][1]["object_ref"]["digest"] = json!(format!("sha256:{}", "4".repeat(64)));
    for _ in 0..2 {
        tied["items"].as_array_mut().unwrap().reverse();
        write_private_json(&snap_path, &tied);
        for limit in [1, 2, 100] {
            let base = format!(
                "/api/v1/factors/screener?universe=us_liquid_500&version=1.0.0&limit={limit}"
            );
            let (status, first) = get_json(&app, &base).await;
            assert_eq!(status, StatusCode::OK);
            let mut items = first["items"].as_array().unwrap().clone();
            if limit == 1 {
                let cursor = first["next_cursor"].as_str().unwrap();
                assert_eq!(cursor, "1@alpha/rev_5d@1.0.0@factor_definition");
                let (status, next) = get_json(&app, &format!("{base}&after={cursor}")).await;
                assert_eq!(status, StatusCode::OK);
                assert!(next["next_cursor"].is_null());
                items.extend_from_slice(next["items"].as_array().unwrap());
            }
            assert_eq!(items.len(), 2);
            assert_eq!(items[0]["object_ref"]["kind"], "factor_definition");
            assert_eq!(items[1]["object_ref"]["kind"], "factor_panel");
        }
    }

    let tiny = format!("0.{}1", "0".repeat(31));
    let negative = format!("-{tiny}");
    let excess = format!("1.{}1", "0".repeat(31));
    let mut precise = valid_snapshot.clone();
    let huge = format!("{}.{}", "9".repeat(48), "1".repeat(32));
    precise["items"][0]["turnover"] = json!(&huge);
    precise["items"][1]["turnover"] = json!("0");
    precise["items"][0]["max_pairwise_corr"] = json!("1.0000");
    precise["items"][1]["max_pairwise_corr"] = json!("-1");
    write_private_json(&snap_path, &precise);
    let (status, page) = get_json(&app, "/api/v1/factors/screener").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(page["items"][0]["turnover"], huge);
    let (status, legacy) =
        get_json(&app, "/api/v1/factors/screener?after=1@alpha/rev_5d@1.0.0").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(legacy["items"].as_array().unwrap().len(), 1);
    for (path, value) in [
        ("/turnover", negative.clone()),
        ("/max_pairwise_corr", excess.clone()),
        ("/max_pairwise_corr", format!("-{excess}")),
        ("/universes/0/rows/0/traded_value", negative.clone()),
        ("/universes/0/rows/0/percentile", negative),
        ("/universes/0/rows/0/percentile", format!("10{tiny}")),
        ("/coverage_ratio", excess),
        ("/turnover", "9".repeat(49)),
    ] {
        let mut bad = valid_snapshot.clone();
        *bad["items"][0].pointer_mut(path).unwrap() = json!(value);
        write_private_json(&snap_path, &bad);
        let (status, error) = get_json(&app, "/api/v1/factors/screener").await;
        assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
        assert_eq!(error["error"]["code"], "factor_screener_invalid");
    }

    // Raw JSON float in snapshot file is rejected 500
    let mut bad_float = valid_snapshot.clone();
    bad_float["items"][0]["rank_ic"] = json!(0.064);
    write_private_json(&snap_path, &bad_float);
    let (st_bad, err_bad) = get_json(&app, "/api/v1/factors/screener").await;
    assert_eq!(st_bad, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(err_bad["error"]["code"], "factor_screener_invalid");
}

#[tokio::test]
async fn research_catalog_and_lineage_traverse_active_pointer_metadata_dependencies_and_reverse_consumers()
 {
    let tmp = tempfile::tempdir().unwrap();
    let (data_root, research_root) = prepare_private_roots(tmp.path());

    let lic = json!({
        "license_id": "synthetic-v1",
        "cross_device": true,
        "hosted_colab": true,
        "display_allowed": true,
        "derive_allowed": true,
        "expires_at_ns": null,
        "revoked": false
    });

    let bars_ref = json!({
        "kind": "dataset_bars",
        "id": "us/equities_1d",
        "version": "1.0.0",
        "digest": format!("sha256:{}", "a".repeat(64))
    });
    let sheet_ref = json!({
        "kind": "library_source",
        "id": "notes/reversal_note",
        "version": "r3",
        "digest": format!("sha256:{}", "b".repeat(64))
    });
    let dag_ref = json!({
        "kind": "factor_definition",
        "id": "alpha/rev_5d",
        "version": "1.0.0",
        "digest": format!("sha256:{}", "c".repeat(64))
    });
    let panel_ref = json!({
        "kind": "factor_panel",
        "id": "alpha/rev_5d_panel",
        "version": "1.0.0",
        "digest": format!("sha256:{}", "d".repeat(64))
    });
    let corr_ref = json!({
        "kind": "factor_corr_matrix",
        "id": "alpha/core_corr",
        "version": "1.0.0",
        "digest": format!("sha256:{}", "e".repeat(64))
    });
    let study2_ref = json!({
        "kind": "study_run",
        "id": "studies/combo_opt_v2",
        "version": 1,
        "digest": format!("sha256:{}", "f".repeat(64))
    });
    let strat_ref = json!({
        "kind": "strategy_template",
        "id": "strategies/neutral_combo",
        "version": "1.0.0",
        "digest": format!("sha256:{}", "9".repeat(64))
    });

    let mk_env = |r: &Value, deps: Vec<Value>, outs: Vec<Value>, insts: Vec<&str>| {
        json!({
            "schema_version": "object-ref.v1",
            "ref": r,
            "source": "synthetic",
            "created_at_ns": 1_712_188_800_000_000_000_i64,
            "as_of_ns": 1_712_185_200_000_000_000_i64,
            "license": lic,
            "visibility_partition": "dev",
            "quality_status": "verified",
            "review_state": "research_only",
            "dependencies": deps,
            "outputs": outs,
            "window_start_ns": 1_704_153_600_000_000_000_i64,
            "window_end_ns": 1_712_185_200_000_000_000_i64,
            "instruments": insts,
            "topics": ["reversal"],
            "storage_relpath": "objects/item.json"
        })
    };

    let entries = vec![
        mk_env(&bars_ref, vec![], vec![], vec!["AAPL", "MSFT"]),
        mk_env(&sheet_ref, vec![], vec![], vec!["AAPL"]),
        mk_env(
            &dag_ref,
            vec![bars_ref.clone(), sheet_ref.clone()],
            vec![panel_ref.clone()],
            vec!["AAPL", "MSFT"],
        ),
        mk_env(
            &panel_ref,
            vec![dag_ref.clone(), bars_ref.clone()],
            vec![],
            vec!["AAPL", "MSFT"],
        ),
        mk_env(
            &corr_ref,
            vec![panel_ref.clone()],
            vec![],
            vec!["AAPL", "MSFT"],
        ),
        mk_env(
            &study2_ref,
            vec![panel_ref.clone(), corr_ref.clone()],
            vec![],
            vec!["AAPL", "MSFT"],
        ),
        mk_env(
            &strat_ref,
            vec![study2_ref.clone()],
            vec![],
            vec!["AAPL", "MSFT"],
        ),
    ];

    let lineage_doc = json!({
        "schema_version": "lineage-index.v1",
        "lineage_digest": format!("sha256:{}", "7".repeat(64)),
        "catalog_manifest": {
            "schema_version": "object-catalog.v1",
            "count": entries.len(),
            "manifest_digest": format!("sha256:{}", "8".repeat(64)),
            "entries": entries
        },
        "old_to_new_map": {
            "sheet:file_abc:gid=0@r3": {
                "new_ref": sheet_ref
            },
            "/host/secret/path/ignored": {
                "new_ref": sheet_ref
            }
        },
        "object_metadata": {
            "factor_definition/alpha/rev_5d@1.0.0": {
                "title": "5-Day Mean Reversion DAG",
                "hypothesis": "Short-horizon liquidity shocks mean-revert over 5 sessions",
                "formula_dag_summary": {
                    "expression": "cs_zscore(neg(pct_change(close, 5)))",
                    "operators": ["pct_change", "neg", "cs_zscore"],
                    "node_count": 4,
                    "lookback_bars": 5
                },
                "parameters": {"horizon": "5", "clip_z": "3.0"},
                "source_reference": {
                    "source_ref": "sheet:file_abc",
                    "source_kind": "sheet",
                    "section": "Hypothesis A",
                    "tab": "Signals",
                    "cell_range": "A1:F42",
                    "revision": "r3"
                },
                "sample_interval": {
                    "start_ns": 1_704_153_600_000_000_000_i64,
                    "end_ns": 1_712_185_200_000_000_000_i64,
                    "frequency": "1d",
                    "bar_count": 62,
                    "calendar": "XNYS"
                },
                "gap_spans": [{"start":"2024-02-12T14:31:00Z","end":"2024-02-12T14:33:00Z","reason":"settled_sparse"}],
                "data_gaps": [
                    {
                        "gap_class": "settled_sparse",
                        "count": 2,
                        "affected_instruments": ["MSFT"],
                        "note": "Post-close multi-pass confirmed sparse minutes"
                    }
                ],
                "applicability_limits": ["US liquid equities only"]
            },
            "factor_corr_matrix/alpha/core_corr@1.0.0": {
                "correlation_blocks": {
                    "factor_count": 16,
                    "tile_size": 8,
                    "populated_tiles": 3,
                    "method": "spearman",
                    "max_abs_corr": "0.61250000",
                    "mean_abs_corr": "0.18400000"
                }
            },
            "study_run/studies/combo_opt_v2@1": {
                "hypothesis": "Constrained combination improves net Sharpe under max_pairwise_corr <= 0.70",
                "validation_and_holdout": {
                    "validation_passed": true,
                    "verification_mode": "exact_decimal",
                    "primary_metric": "net_sharpe",
                    "validation_score": "1.62500000",
                    "multiple_testing_deflated_score": "1.41000000",
                    "holdout_revealed": true,
                    "holdout_reveal_count": 1,
                    "holdout_revealed_at": "2026-04-03T20:00:00Z",
                    "holdout_score": "1.49000000"
                },
                "combination_weights": {
                    "alpha/rev_5d_panel@1.0.0": "0.65000000",
                    "alpha/vol_skew@2.1.0": "0.35000000"
                },
                "applicability_limits": ["Bound to declared Sobol grid & 10 bps cost model"]
            }
        }
    });

    let pointer_doc = json!({
        "schema_version": "drive-library-active-pointer.v1",
        "active_release_id": "rel_20261226_v1",
        "previous_release_id": null,
        "lineage_digest": format!("sha256:{}", "7".repeat(64)),
        "updated_at_ns": 1_712_188_800_000_000_000_i64,
        "last_action": "switch_pointer"
    });
    write_private_json(&research_root.join("active_pointer.v1.json"), &pointer_doc);
    write_private_json(
        &research_root.join("releases/rel_20261226_v1/catalog/lineage-index.v1.json"),
        &lineage_doc,
    );

    let app = router(AppState {
        data_root,
        research_root: research_root.clone(),
    });

    let sheet_path=research_root.join("releases/rel_20261226_v1/objects/library_source/notes@reversal_note/r3/compat-record.v1.json");
    std::fs::create_dir_all(sheet_path.parent().unwrap()).unwrap();
    let mut sheet_doc = json!({"new_ref":sheet_ref,"adapter_kind":"legacy_sheet_export","old_refs":["sheet:legacy:gid=0@42"],
        "diagnostics":{"title":"Macro Regime Checklist","observed_revision":42,"file_id":"private"}});
    write_private_json(&sheet_path, &sheet_doc);
    let endpoint = "/api/v1/research/lineage?kind=library_source&id=notes/reversal_note&version=r3";
    let (status, sheet) = get_json(&app, endpoint).await;
    assert_eq!(status, StatusCode::OK, "{sheet}");
    let metadata = &sheet["root"]["metadata"];
    assert_eq!(metadata["title"], "Macro Regime Checklist");
    assert_eq!(metadata["source_reference"]["revision"], "42");
    assert!(!metadata.to_string().contains("private"));
    sheet_doc["details"] = json!({"title":"Legacy details"});
    sheet_doc["metadata"] = json!({"title":"Explicit metadata"});
    write_private_json(&sheet_path, &sheet_doc);
    assert_eq!(
        get_json(&app, endpoint).await.1["root"]["metadata"]["title"],
        "Explicit metadata"
    );
    let previous=research_root.join("releases/rel_20261226_v1/objects/library_source/notes__reversal_note/r3/compat-record.v1.json");
    std::fs::create_dir_all(previous.parent().unwrap()).unwrap();
    std::fs::rename(&sheet_path, &previous).unwrap();
    sheet_doc.as_object_mut().unwrap().remove("metadata");
    write_private_json(&previous, &sheet_doc);
    assert_eq!(
        get_json(&app, endpoint).await.1["root"]["metadata"]["title"],
        "Legacy details"
    );

    // 1. Catalog query with pagination & category filter
    let (st_cat, cat_p1) =
        get_json(&app, "/api/v1/research/catalog?category=factors&limit=2").await;
    assert_eq!(st_cat, StatusCode::OK, "{cat_p1}");
    assert_eq!(cat_p1["active_release_id"], "rel_20261226_v1");
    assert_eq!(cat_p1["total"], 3);
    assert_eq!(cat_p1["items"].as_array().unwrap().len(), 2);
    assert_eq!(cat_p1["next_cursor"], "offset:2");

    let (st_cat2, cat_p2) = get_json(
        &app,
        "/api/v1/research/catalog?category=factors&limit=2&cursor=offset:2",
    )
    .await;
    assert_eq!(st_cat2, StatusCode::OK);
    assert_eq!(cat_p2["items"].as_array().unwrap().len(), 1);
    assert!(cat_p2["next_cursor"].is_null());

    // Verify host path alias was stripped while clean sheet legacy alias was preserved!
    let (_, lib_cat) = get_json(&app, "/api/v1/research/catalog?kind=library_source").await;
    assert_eq!(
        lib_cat["items"][0]["legacy_aliases"],
        json!(["sheet:file_abc:gid=0@r3"])
    );

    // 2. Full transitive forward & reverse lineage from factor_panel!
    let (st_lin, lin) = get_json(
        &app,
        "/api/v1/research/lineage?kind=factor_panel&id=alpha/rev_5d_panel&version=1.0.0&transitive=true",
    )
    .await;
    assert_eq!(st_lin, StatusCode::OK, "{lin}");
    assert_eq!(lin["integrity"]["dangling_refs_count"], 0);
    assert_eq!(lin["integrity"]["has_cycles"], false);
    assert_eq!(lin["integrity"]["holdout_leak_detected"], false);
    assert_eq!(lin["integrity"]["license_tainted"], false);

    let fwd_ids: Vec<&str> = lin["forward_dependencies"]
        .as_array()
        .unwrap()
        .iter()
        .map(|n| n["object_ref"]["id"].as_str().unwrap())
        .collect();
    assert!(fwd_ids.contains(&"alpha/rev_5d"));
    assert!(fwd_ids.contains(&"us/equities_1d"));
    assert!(fwd_ids.contains(&"notes/reversal_note"));

    // Verify structured DAG & Sheet range metadata on upstream factor_definition
    let dag_neighbor = lin["forward_dependencies"]
        .as_array()
        .unwrap()
        .iter()
        .find(|n| n["object_ref"]["id"] == "alpha/rev_5d")
        .unwrap();
    assert_eq!(
        dag_neighbor["metadata"]["formula_dag_summary"]["node_count"],
        4
    );
    assert_eq!(
        dag_neighbor["metadata"]["source_reference"]["cell_range"],
        "A1:F42"
    );

    assert_eq!(dag_neighbor["gap_count"], 2);
    assert_eq!(
        dag_neighbor["metadata"]["gap_spans"][0]["reason"],
        "settled_sparse"
    );
    assert!(dag_neighbor.get("validation_score").is_none());
    // Reverse consumers show Study 2, factor_corr_matrix, AND downstream strategy_template!
    let rev_ids: Vec<&str> = lin["reverse_consumers"]
        .as_array()
        .unwrap()
        .iter()
        .map(|n| n["object_ref"]["id"].as_str().unwrap())
        .collect();
    assert_eq!(
        rev_ids,
        vec![
            "alpha/core_corr",
            "studies/combo_opt_v2",
            "strategies/neutral_combo"
        ]
    );
    let study2_neighbor = lin["reverse_consumers"]
        .as_array()
        .unwrap()
        .iter()
        .find(|n| n["object_ref"]["id"] == "studies/combo_opt_v2")
        .unwrap();
    assert_eq!(study2_neighbor["primary_metric"], "net_sharpe");
    assert_eq!(study2_neighbor["validation_score"], "1.62500000");
    assert_eq!(study2_neighbor["deflated_score"], "1.41000000");
    assert_eq!(study2_neighbor["combination_weight"], "0.65000000");
    assert!(study2_neighbor.get("gap_count").is_none());
    assert!(study2_neighbor.get("holdout_score").is_none());
    assert_eq!(
        study2_neighbor["metadata"]["combination_weights"]["alpha/rev_5d_panel@1.0.0"],
        "0.65000000"
    );
    assert_eq!(
        study2_neighbor["metadata"]["validation_and_holdout"]["holdout_score"],
        "1.49000000"
    );

    // 3. Mutable version 'latest' and digest mismatch guards
    let (st_mut, _) = get_json(
        &app,
        "/api/v1/research/lineage?kind=factor_panel&id=alpha/rev_5d_panel&version=latest",
    )
    .await;
    assert_eq!(st_mut, StatusCode::BAD_REQUEST);

    let (st_conflict, _) = get_json(
        &app,
        &format!(
            "/api/v1/research/lineage?kind=factor_panel&id=alpha/rev_5d_panel&version=1.0.0&digest=sha256:{}",
            "0".repeat(64)
        ),
    )
    .await;
    assert_eq!(st_conflict, StatusCode::CONFLICT);

    // A stale digest of the same slot must not consume the live path.
    let location = research_root.join("releases/rel_20261226_v1/catalog/lineage-index.v1.json");
    let endpoint = "/api/v1/research/lineage?kind=study_run&id=studies/combo_opt_v2&version=1";
    let (status, result) = get_json(&app, endpoint).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(
        result["forward_dependencies"]
            .as_array()
            .unwrap()
            .iter()
            .find(|n| n["object_ref"] == panel_ref)
            .unwrap()["combination_weight"],
        "0.65000000"
    );
    for (field, value) in [
        ("visibility_partition", "holdout"),
        ("review_state", "revoked"),
    ] {
        let mut graph = lineage_doc.clone();
        graph["catalog_manifest"]["entries"][0][field] = json!(value);
        write_private_json(&location, &graph);
        let (status, result) = get_json(&app, endpoint).await;
        assert_eq!(status, StatusCode::OK, "{result}");
        assert!(result["root"].get("metadata").is_none());
        assert!(!result.to_string().contains("1.49000000"));
        assert!(!result.to_string().contains("0.65000000"));
    }
    let mut graph = lineage_doc.clone();
    graph["object_metadata"]["study_run/studies/combo_opt_v2@1"]["validation_and_holdout"]["holdout_revealed"] =
        json!(false);
    write_private_json(&location, &graph);
    let (status, result) = get_json(&app, endpoint).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert!(!result.to_string().contains("1.49000000"));

    let mut stale = dag_ref.clone();
    stale["digest"] = json!(format!("sha256:{}", "1".repeat(64)));
    for deps in [
        vec![panel_ref.clone(), corr_ref.clone()],
        vec![corr_ref.clone(), panel_ref.clone()],
    ] {
        let mut graph = lineage_doc.clone();
        graph["catalog_manifest"]["entries"] = json!([
            mk_env(&study2_ref, deps, vec![], vec![]),
            mk_env(&panel_ref, vec![stale.clone()], vec![], vec![]),
            mk_env(&corr_ref, vec![dag_ref.clone()], vec![], vec![]),
            mk_env(&dag_ref, vec![bars_ref.clone()], vec![], vec![]),
            mk_env(&bars_ref, vec![], vec![], vec![]),
        ]);
        graph["catalog_manifest"]["count"] = json!(5);
        graph["object_metadata"] = json!({});
        graph["old_to_new_map"] = json!({});
        write_private_json(
            &research_root.join("releases/rel_20261226_v1/catalog/lineage-index.v1.json"),
            &graph,
        );
        let (status, result) = get_json(
            &app,
            "/api/v1/research/lineage?kind=study_run&id=studies/combo_opt_v2&version=1",
        )
        .await;
        assert_eq!(status, StatusCode::OK, "{result}");
        assert_eq!(result["forward_dependencies"].as_array().unwrap().len(), 5);
        assert_eq!(result["edges"].as_array().unwrap().len(), 5);
        assert_eq!(result["integrity"]["dangling_refs_count"], 1);
        let refs = result["forward_dependencies"].as_array().unwrap();
        assert!(
            refs.iter()
                .any(|n| n["object_ref"] == stale && n["envelope"].is_null())
        );
        assert!(
            refs.iter()
                .any(|n| n["object_ref"] == bars_ref && n["envelope"].is_object())
        );
    }
}

#[tokio::test]
async fn research_capacity_returns_unconfigured_defaults_and_validates_colab_and_24h_node_manifests()
 {
    let tmp = tempfile::tempdir().unwrap();
    let (data_root, research_root) = prepare_private_roots(tmp.path());
    let app = router(AppState {
        data_root,
        research_root: research_root.clone(),
    });

    // 1. Absent state files -> clean unconfigured defaults
    let (st_unconf, unconf) = get_json(&app, "/api/v1/research/capacity").await;
    assert_eq!(st_unconf, StatusCode::OK);
    assert_eq!(unconf["state"], "unconfigured");
    assert_eq!(unconf["dispatcher"]["status"], "unconfigured");
    assert_eq!(unconf["dispatcher"]["active_colab_sessions"], 0);
    assert_eq!(unconf["nodes"], json!([]));

    // Query params rejected
    let (st_q, _) = get_json(&app, "/api/v1/research/capacity?extra=1").await;
    assert_eq!(st_q, StatusCode::BAD_REQUEST);

    // 2. Populated Colab dispatcher + 24h research nodes (including gpu-capability-manifest.v1)
    let now = Utc::now();
    let reap_at = (now - Duration::seconds(30)).to_rfc3339();
    let probed_secs = (now - Duration::seconds(20)).timestamp();
    let expires_at = (now + Duration::minutes(10)).to_rfc3339();

    let disp_path = research_root.join("capacity/dispatcher.v1.json");
    let nodes_path = research_root.join("capacity/nodes.v1.json");
    write_private_json(
        &disp_path,
        &json!({
            "observed_at": reap_at,
            "dispatcher": {
                "status": "running",
                "active_colab_sessions": 2,
                "max_colab_sessions": 4,
                "available_tiers": ["L4", "T4"],
                "remaining_daily_cu": "18.75",
                "last_orphan_reap_at": reap_at,
                "reaped_orphans": 3,
                "low_cu_alert": false
            }
        }),
    );
    write_private_json(
        &nodes_path,
        &json!([
            {
                "schema": "gpu-capability-manifest.v1",
                "node_id": "workstation-24h-a",
                "probed_at": probed_secs,
                "expires_at": expires_at,
                "status": "ready_idle",
                "status_reason": "ready",
                "verification_mode": "hardware_verified",
                "simulated": false,
                "gpu_present": true,
                "gpu_tier": "L4",
                "gpu_devices": [
                    {
                        "index": 0,
                        "model_name": "NVIDIA L4",
                        "compute_capability": "sm_89",
                        "total_vram_mb": 23040,
                        "free_vram_mb": 22000
                    }
                ],
                "cuda_runtime_version": "12.4"
            },
            {
                "node_id": "sim-node-b",
                "state": "running",
                "gpu_model": "Simulated T4",
                "gpu_tier": "T4",
                "vram_mb": 15360,
                "cuda_version": "12.2",
                "verification_mode": "simulated_verification",
                "simulated": true,
                "verified_at": reap_at,
                "expires_at": expires_at
            }
        ]),
    );

    let (st_ok, cap) = get_json(&app, "/api/v1/research/capacity").await;
    assert_eq!(st_ok, StatusCode::OK, "{cap}");
    assert_eq!(cap["state"], "current");
    assert_eq!(cap["dispatcher"]["status"], "running");
    assert_eq!(cap["dispatcher"]["active_colab_sessions"], 2);
    assert_eq!(cap["dispatcher"]["max_colab_sessions"], 4);
    assert_eq!(cap["dispatcher"]["available_tiers"], json!(["T4", "L4"]));
    assert_eq!(cap["dispatcher"]["remaining_daily_cu"], "18.75");
    assert_eq!(cap["dispatcher"]["reaped_orphans"], 3);
    assert_eq!(cap["dispatcher"]["online_research_nodes"], 2);
    assert_eq!(cap["nodes"].as_array().unwrap().len(), 2);
    assert_eq!(cap["nodes"][1]["node_id"], "workstation-24h-a");
    assert_eq!(cap["nodes"][1]["verification_mode"], "hardware_verified");
    assert_eq!(cap["nodes"][1]["vram_mb"], 23040);

    let mut nodes: serde_json::Value =
        serde_json::from_slice(&std::fs::read(&nodes_path).unwrap()).unwrap();
    let mut smaller = json!({
        "index": 1, "model_name": "NVIDIA T4", "total_vram_mb": 15360, "free_vram_mb": 14000
    });
    let primary = nodes[0]["gpu_devices"][0].clone();
    for devices in [json!([smaller, primary]), json!([primary, smaller]), {
        smaller["total_vram_mb"] = json!(23040);
        json!([primary, smaller])
    }] {
        nodes[0]["gpu_devices"] = devices;
        write_private_json(&nodes_path, &nodes);
        let (status, cap) = get_json(&app, "/api/v1/research/capacity").await;
        assert_eq!(status, StatusCode::OK, "{cap}");
        let node = &cap["nodes"][1];
        assert_eq!(node["gpu_tier"], "L4");
        assert_eq!(node["gpu_model"], "NVIDIA L4");
        assert_eq!(node["vram_mb"], 23040);
        assert_eq!(node["free_vram_mb"], 22000);
    }

    // 3. Simulated node forging hardware_verified MUST be rejected 500!
    write_private_json(
        &nodes_path,
        &json!([
            {
                "node_id": "forged-sim",
                "state": "ready_idle",
                "gpu_model": "Simulated H100",
                "vram_mb": 81920,
                "cuda_version": "12.4",
                "verification_mode": "hardware_verified",
                "simulated": true,
                "verified_at": reap_at
            }
        ]),
    );
    let (st_forged, err_forged) = get_json(&app, "/api/v1/research/capacity").await;
    assert_eq!(st_forged, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(err_forged["error"]["code"], "research_capacity_invalid");
}
