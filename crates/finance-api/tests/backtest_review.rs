use axum::{
    body::{Body, to_bytes},
    http::{HeaderMap, Request, StatusCode, header::CACHE_CONTROL},
};
use finance_api::{AppState, router};
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use tower::ServiceExt;

const SCHEMA: &str = "fertile.finance/backtest-review/v1";

fn queue(root: &std::path::Path) -> Connection {
    let directory = root.join("finance-state/backtests");
    std::fs::create_dir_all(&directory).unwrap();
    let db = Connection::open(directory.join("jobs.sqlite3")).unwrap();
    db.execute_batch(include_str!("../../../sql/backtest-queue.sql"))
        .unwrap();
    db
}

fn job(db: &Connection, id: i64, strategy: &str, status: &str) {
    db.execute(
        "INSERT INTO jobs(id,idem,request,status) VALUES (?1,?2,?3,?4)",
        params![
            id,
            format!("synthetic-{id}"),
            json!({"strategy": strategy}).to_string(),
            status
        ],
    )
    .unwrap();
}

fn review(db: &Connection, id: i64, bars_reason: Option<&str>) {
    let series = json!({
        "account_kind": "margin",
        "price_basis": "raw_unadjusted",
        "equity": [{
            "session": "2025-01-03", "net_equity": "84.250",
            "drawdown_pct": "-0.1234567890123456789012345678901234", "benchmark_equity": null,
        }, {"session": "2025-01-06", "net_equity": null, "drawdown_pct": null, "benchmark_equity": null}],
        "benchmark_reason": "not_configured",
    });
    db.execute(
        "INSERT INTO backtest_reviews(job_id,schema,series,bars_reason) VALUES (?1,?2,?3,?4)",
        params![id, SCHEMA, series.to_string(), bars_reason],
    )
    .unwrap();
}

async fn get(root: &std::path::Path, id: i64, tail: &str) -> (StatusCode, Value) {
    let (status, headers, body) =
        get_path(root, &format!("/api/v1/backtests/{id}/review{tail}")).await;
    assert_eq!(headers[CACHE_CONTROL], "private, no-store");
    (status, body)
}

async fn get_path(root: &std::path::Path, path: &str) -> (StatusCode, HeaderMap, Value) {
    let app = router(AppState {
        data_root: root.to_owned(),
        research_root: root.join("research"),
    });
    let request = Request::builder().uri(path).body(Body::empty()).unwrap();
    let response = app.oneshot(request).await.unwrap();
    let (parts, body) = response.into_parts();
    let bytes = to_bytes(body, 1 << 20).await.unwrap();
    (
        parts.status,
        parts.headers,
        serde_json::from_slice(&bytes).unwrap(),
    )
}

#[tokio::test]
async fn availability_is_explicit_and_legacy_visibility_hides_configured_jobs() {
    let root = tempfile::tempdir().unwrap();
    let db = queue(root.path());
    job(&db, 1, "SmaCrossover", "succeeded");
    job(&db, 2, "SmaCrossover", "running");
    job(&db, 3, "StrategyBundle", "succeeded");
    review(&db, 3, Some("source_not_allowed"));

    for (id, reason) in [(1, "legacy_job"), (2, "job_not_succeeded")] {
        let (status, body) = get(root.path(), id, "?visibility=legacy").await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(body["state"], "unavailable");
        assert_eq!(body["reason"], reason);
        assert_eq!(body["equity"], json!([]));
    }
    for tail in [
        "?visibility=legacy",
        "/fills?visibility=legacy",
        "/blocked?visibility=legacy",
        "/bars?instrument_id=SYN.XNYS&visibility=legacy",
    ] {
        assert_eq!(get(root.path(), 3, tail).await.0, StatusCode::NOT_FOUND);
    }
    let (_, body) = get(root.path(), 3, "").await;
    assert_eq!(body["state"], "available");
    assert_eq!(body["account_kind"], "margin");
    assert_eq!(body["benchmark_reason"], "not_configured");
    assert_eq!(body["benchmark_title"], Value::Null);
    assert_eq!(body["equity"][0]["benchmark_equity"], Value::Null);
    assert_eq!(body["equity"][1]["net_equity"], Value::Null);
    assert_eq!(
        body["equity"][0]["drawdown_pct"],
        "-0.1234567890123456789012345678901234"
    );
    let (_, body) = get(root.path(), 3, "/bars?instrument_id=SYN.XNYS").await;
    assert_eq!(body["reason"], "source_not_allowed");
    assert_eq!(body["bars"], json!([]));
    let (_, body) = get(root.path(), 1, "/fills").await;
    assert_eq!(body["reason"], "legacy_job");
    assert_eq!(get(root.path(), 10, "").await.0, StatusCode::NOT_FOUND);
}

#[tokio::test]
async fn fills_and_blocked_pages_use_stable_filtered_exclusive_cursors() {
    let root = tempfile::tempdir().unwrap();
    let db = queue(root.path());
    job(&db, 5, "SmaCrossover", "succeeded");
    review(&db, 5, None);
    for (seq, symbol, day) in [
        (1, "LFT.XNYS", "2025-01-02"),
        (2, "RGT.XNYS", "2025-01-03"),
        (3, "LFT.XNYS", "2025-01-03"),
        (4, "LFT.XNYS", "2025-01-06"),
    ] {
        let fill = json!({
            "sequence": seq, "instrument_id": symbol, "execution_session": day, "order_id": "TEST",
            "side": "sell", "quantity": "1", "price": "10.12", "commission": "0.10", "decision": {},
        });
        db.execute(
            "INSERT INTO backtest_review_orders VALUES (5,'fill',?1,?2,?3,NULL,?4)",
            params![seq, symbol, day, fill.to_string()],
        )
        .unwrap();
    }
    for (seq, reason) in [(1, "volume"), (2, "margin_mark_unavailable"), (3, "volume")] {
        let blocked = json!({
            "sequence": seq, "instrument_id": "LFT.XNYS", "execution_session": "2025-01-02",
            "reason": reason, "status": "blocked", "requested_quantity": "2",
        });
        db.execute(
            "INSERT INTO backtest_review_orders VALUES (5,'blocked',?1,'LFT.XNYS','2025-01-02',?2,?3)",
            params![seq, reason, blocked.to_string()],
        ).unwrap();
    }

    let (status, body) = get(root.path(), 5, "/fills?limit=2").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(body["next_cursor"], 2);
    assert_eq!(body["items"][1]["sequence"], 2);
    assert_eq!(body["items"][0]["decision"]["signal_at"], Value::Null);
    assert_eq!(body["items"][0]["decision"]["indicators"], Value::Null);
    assert_eq!(body["items"][0]["decision"]["claims"], json!([]));
    let (_, body) = get(root.path(), 5, "/fills?limit=2&cursor=2").await;
    assert_eq!(body["items"].as_array().unwrap().len(), 2);
    assert_eq!(body["items"][0]["sequence"], 3);
    assert_eq!(body["next_cursor"], Value::Null);
    let (_, body) = get(root.path(), 5, "/fills?cursor=4").await;
    assert_eq!(body["items"], json!([]));
    let (_, body) = get(
        root.path(),
        5,
        "/fills?limit=1&instrument_id=LFT.XNYS&start=2025-01-03&end=2025-01-03",
    )
    .await;
    assert_eq!(body["items"][0]["sequence"], 3);
    assert_eq!(body["next_cursor"], Value::Null);
    let (_, body) = get(root.path(), 5, "/blocked?reason=volume&limit=1").await;
    assert_eq!(body["next_cursor"], 1);
    let (_, body) = get(root.path(), 5, "/blocked?reason=volume&limit=1&cursor=1").await;
    assert_eq!(body["items"][0]["sequence"], 3);
    assert_eq!(body["next_cursor"], Value::Null);
    let (_, body) = get(root.path(), 5, "/blocked?reason=margin_mark_unavailable").await;
    assert_eq!(body["items"][0]["reason"], "margin_mark_unavailable");
    assert_eq!(body["items"][0]["cash_shortfall"], Value::Null);
    for invalid in [
        "/fills?cursor=-1",
        "/fills?limit=0",
        "/blocked?limit=501",
        "/blocked?reason=",
    ] {
        assert_eq!(
            get(root.path(), 5, invalid).await.0,
            StatusCode::UNPROCESSABLE_ENTITY
        );
    }
}

#[tokio::test]
async fn bars_select_the_job_and_instrument_with_observation_based_padding() {
    let root = tempfile::tempdir().unwrap();
    let db = queue(root.path());
    for id in [1, 2] {
        job(&db, id, "StrategyBundle", "succeeded");
        review(&db, id, None);
    }
    for (id, instrument, day, close) in [
        (1, "SYN.XNYS", "2025-01-02", "10.00"),
        (1, "SYN.XNYS", "2025-01-03", "11.00"),
        (1, "SYN.XNYS", "2025-01-06", "12.00"),
        (1, "SYN.XNYS", "2025-01-07", "13.00"),
        (1, "OTH.XNYS", "2025-01-06", "14.00"),
        (2, "SYN.XNYS", "2025-01-06", "15.00"),
    ] {
        let detail = json!({
            "session": day, "open": "10.00", "high": "16.00", "low": "9.00", "close": close, "volume": "1000",
        });
        db.execute(
            "INSERT INTO backtest_review_bars VALUES (?1,?2,?3,?4)",
            params![id, instrument, day, detail.to_string()],
        )
        .unwrap();
    }
    let (status, body) = get(
        root.path(),
        1,
        "/bars?instrument_id=SYN.XNYS&start=2025-01-06&end=2025-01-06&padding=1",
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let rows = body["bars"].as_array().unwrap();
    assert_eq!(
        rows.iter()
            .map(|row| row["session"].as_str().unwrap())
            .collect::<Vec<_>>(),
        ["2025-01-03", "2025-01-06", "2025-01-07"]
    );
    assert_eq!(rows[1]["close"], "12.00");
    let (_, body) = get(root.path(), 1, "/bars?instrument_id=SYN.XNYS").await;
    assert_eq!(body["bars"].as_array().unwrap().len(), 4);
    for suffix in [
        "/bars?instrument_id=NONE.XNYS",
        "/bars?instrument_id=SYN.XNYS&start=2024-01-02&end=2024-01-02&padding=20",
        "/bars?instrument_id=SYN.XNYS&start=2025-01-04&end=2025-01-04&padding=20",
    ] {
        let (_, body) = get(root.path(), 1, suffix).await;
        assert_eq!(body["state"], "unavailable");
        assert_eq!(body["reason"], "no_bars");
        assert_eq!(body["bars"], json!([]));
    }
    assert_eq!(
        get(root.path(), 1, "/bars?instrument_id=SYN.XNYS&padding=21")
            .await
            .0,
        StatusCode::UNPROCESSABLE_ENTITY
    );
}

#[tokio::test]
async fn job_review_marker_comes_from_sidecar_without_changing_stored_summary() {
    let root = tempfile::tempdir().unwrap();
    let queue = root.path().join("finance-state/backtests");
    std::fs::create_dir_all(&queue).unwrap();
    let db = rusqlite::Connection::open(queue.join("jobs.sqlite3")).unwrap();
    db.execute_batch(
        "CREATE TABLE jobs(id INTEGER PRIMARY KEY, idem TEXT UNIQUE NOT NULL, request TEXT NOT NULL,
           status TEXT, attempt INTEGER, created_at TEXT, summary TEXT, error TEXT);",
    )
    .unwrap();
    let daily = json!({
        "strategy": "SmaCrossover", "instrument": "SYN.XNYS",
        "start": "2025-01-02T00:00:00Z", "end": "2025-01-03T00:00:00Z",
        "params": {"fast_period": 5, "slow_period": 20, "shares": 10},
    });
    let legacy = json!({
        "run_id": "synthetic-sma", "strategy": "SmaCrossover", "instrument": "SYN.XNYS",
        "start": "2025-01-02T21:00:00Z", "end": "2025-01-03T21:00:00Z",
        "total_orders": 0, "total_positions": 0, "pnl": "0.00", "currency": "USD",
        "generated_at": "2025-01-03T22:00:00Z",
    });
    db.execute(
        "INSERT INTO jobs VALUES (1,'synthetic-with-review',?1,'succeeded',1,'2025-01-02T00:00:00Z',?2,NULL),
           (2,'synthetic-without-review',?1,'succeeded',1,'2025-01-02T00:00:00Z',?2,NULL)",
        params![daily.to_string(), legacy.to_string()],
    )
    .unwrap();

    let (status, _, review) = get_path(root.path(), "/api/v1/backtests/1/review").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(review["reason"], "legacy_job");
    let (status, _, detail) = get_path(root.path(), "/api/v1/backtests/1").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(detail["summary"], legacy);

    let schema = "fertile.finance/backtest-review/v1";
    db.execute(
        "INSERT INTO backtest_reviews(job_id,schema,series) VALUES (1,?1,'{}')",
        [schema],
    )
    .unwrap();
    let stored: String = db
        .query_row("SELECT summary FROM jobs WHERE id=1", [], |row| row.get(0))
        .unwrap();
    assert_eq!(serde_json::from_str::<Value>(&stored).unwrap(), legacy);
    let mut advertised = legacy.clone();
    advertised["review_schema"] = json!(schema);
    let (status, _, detail) = get_path(root.path(), "/api/v1/backtests/1").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(detail["summary"], advertised);
    for path in ["/api/v1/backtests", "/api/v1/backtests?visibility=legacy"] {
        let (status, _, list) = get_path(root.path(), path).await;
        assert_eq!(status, StatusCode::OK);
        assert_eq!(list["items"][0]["summary"], advertised);
        assert_eq!(list["items"][1]["summary"], legacy);
    }
}
