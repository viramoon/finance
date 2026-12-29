use super::*;
use axum::{
    body::{Body, to_bytes},
    http::{Request, header::CACHE_CONTROL},
    middleware,
};
use serde_json::{Value, json};
use std::{
    fs,
    os::unix::fs::{PermissionsExt, symlink},
    process::Command,
};
use tower::ServiceExt;

fn private(path: &Path, document: Value) {
    fs::write(path, document.to_string()).unwrap();
    fs::set_permissions(path, fs::Permissions::from_mode(0o600)).unwrap();
}

// Run the actual stdlib-only, offline worker. This also guards the cross-language
// database shape, permissions, cursor keys and exact decimal serialization.
fn publish(root: &Path) {
    let config = root.join("config");
    let statement = root.join("source");
    let now = Utc::now().timestamp_millis();
    private(
        &config,
        json!({"accounts":[{"id":"sandbox","source":"statement","mode":"paper","type":"margin",
        "currency":"USD","options":{"path":statement}}]}),
    );
    let i = json!({"symbol":"TEST","asset":"option","multiplier":"100","currency":"USD"});
    private(
        &statement,
        json!({"account":"sandbox","version":1,"identity":"private-never-cross-api",
        "mode":"paper","balance":{"at":now,"equity":"23.00000000000000000000000000001234","currency":"USD",
        "positions":[{"instrument":i,"quantity":"1","cost":"3","mark":"4","value":"400","unrealized":"100"}]},
        "fills":[{"id":"1","at":now-30,"instrument":i,"quantity":"1","price":"3","fee":"0.1","strategy":"sample","group":"pair"},
                 {"id":"2","at":now-20,"instrument":i,"quantity":"1","price":"3","fee":"0.1","strategy":"sample","group":"pair"},
                 {"id":"3","at":now-10,"instrument":i,"quantity":"-1","price":"4","fee":"0.1","strategy":"sample","group":"pair"}],
        "movements":[{"id":"a","at":now-15,"category":"deposit","amount":"1","currency":"USD"},
                     {"id":"b","at":now-15,"category":"interest","amount":"2","currency":"USD"}]}),
    );
    let run = Command::new("bash")
        .current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/../.."))
        .args(["scripts/finance-accounts", "--once"])
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap())
        .env("PYTHONNOUSERSITE", "1")
        .env("FERTILE_DATA_ROOT", root)
        .env("FINANCE_ACCOUNTS_FILE", config)
        .output()
        .unwrap();
    assert!(run.status.success(), "{run:?}");
}

fn app(root: &Path, enabled: bool) -> Router {
    routes(enabled)
        .layer(middleware::from_fn(crate::private_read))
        .with_state(AppState {
            data_root: root.into(),
            research_root: root.join("research"),
        })
}
async fn read(app: &Router, path: &str, status: StatusCode) -> Value {
    let response = app
        .clone()
        .oneshot(Request::get(path).body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), status, "{path}");
    assert_eq!(response.headers()[CACHE_CONTROL], "private, no-store");
    let body = to_bytes(response.into_body(), 1_000_000).await.unwrap();
    assert!(!String::from_utf8_lossy(&body).contains("private-never-cross-api"));
    serde_json::from_slice(&body).unwrap()
}

#[tokio::test]
async fn snapshots_cash_and_stable_pagination() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let private = app(&root, true);
    let path = "/api/v1/accounts";
    let activity = "/api/v1/accounts/activity?account=sandbox";
    assert_eq!(
        read(&private, path, StatusCode::OK).await["state"],
        "disconnected"
    );
    assert!(!root.join(DIR).exists());
    publish(&root);
    assert_eq!(
        read(&app(&root, false), path, StatusCode::OK).await["state"],
        "disconnected"
    );
    let data = read(&private, path, StatusCode::OK).await;
    let summary = &data["accounts"][0];
    assert_eq!(summary["state"], "ready");
    assert_eq!(summary["equity"], "23.00000000000000000000000000001234");
    assert_eq!(summary["realized"], "101.8");
    assert_eq!(summary["history"][0]["twr_return_pct"], "0");
    assert!(summary["history"][0].get("net_cash_flow").is_none());
    assert_eq!(summary["exposures"][0]["name"], "option");
    assert_eq!(summary["exposures"][0]["value"], "400");
    assert_eq!(summary["positions"][0]["unrealized"], "100");
    let filtered = read(
        &private,
        &format!("{activity}&kind=trade&group_id=pair&strategy=sample&symbol=TEST"),
        StatusCode::OK,
    )
    .await;
    assert_eq!(filtered["items"][0]["net"], "99.8");
    assert!(validate::hash(summary["view_id"].as_str().unwrap()));
    assert_eq!(summary["view_id"], filtered["view_id"]);
    let group = read(&private, &format!("{activity}&kind=group"), StatusCode::OK).await;
    assert_eq!(group["items"][0]["check"], "open");
    let first = read(
        &private,
        &format!("{activity}&kind=flow&limit=1"),
        StatusCode::OK,
    )
    .await;
    let cursor = first["next_cursor"].as_str().unwrap();
    let next = read(
        &private,
        &format!("{activity}&kind=flow&cursor={cursor}&limit=1"),
        StatusCode::OK,
    )
    .await;
    assert!(next["next_cursor"].is_null());
    assert_ne!(first["items"][0]["event_id"], next["items"][0]["event_id"]);
    assert_eq!(first["items"][0]["at_ms"], next["items"][0]["at_ms"]);
    let earlier = read(
        &private,
        &format!(
            "{activity}&kind=flow&until_ms={}",
            first["items"][0]["at_ms"]
        ),
        StatusCode::OK,
    )
    .await;
    assert!(earlier["items"].as_array().unwrap().is_empty());
    let db = Connection::open(root.join(FILE)).unwrap();
    db.execute("UPDATE account_view SET refreshed=1", [])
        .unwrap();
    assert_eq!(
        read(&private, path, StatusCode::OK).await["accounts"][0]["state"],
        "stale"
    );
    db.execute("UPDATE account_view SET active=0", []).unwrap();
    read(
        &private,
        &format!("{activity}&kind=fill"),
        StatusCode::NOT_FOUND,
    )
    .await;
    assert_eq!(
        read(&private, path, StatusCode::OK).await["accounts"],
        json!([])
    );
}

#[tokio::test]
async fn reject_links_untrusted_shape_and_invalid_filters() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let local = app(&root, true);
    let path = "/api/v1/accounts";
    for bad in [
        "kind=order&limit=0",
        "kind=fill&limit=101",
        "kind=fill&from_ms=2&until_ms=1",
        "kind=fill&cursor=x",
        "kind=write",
        "kind=trade&strategy=%3B",
        "kind=order&raw=true",
        "kind=fill&account=second",
    ] {
        read(
            &local,
            &format!("{path}/activity?account=sandbox&{bad}"),
            StatusCode::BAD_REQUEST,
        )
        .await;
    }
    let response = local
        .clone()
        .oneshot(Request::post(path).body(Body::empty()).unwrap())
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::METHOD_NOT_ALLOWED);
    let browser = local
        .clone()
        .oneshot(
            Request::get(path)
                .header("origin", "http://localhost")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(browser.status(), StatusCode::FORBIDDEN);
    publish(&root);
    let file = root.join(FILE);
    let db = Connection::open(&file).unwrap();
    for payload in [
        "json_set(payload,'$.equity','1e999')",
        "json_set(payload,'$.equity',1.1)",
        "json_set(payload,'$.secret','private-never-cross-api')",
        "json_set(payload,'$.positions[0].symbol','0x7777777777777777777777777777777777777777')",
    ] {
        db.execute_batch(&format!(
            "BEGIN; UPDATE account_view SET payload={payload}; COMMIT;"
        ))
        .unwrap();
        read(&local, path, StatusCode::SERVICE_UNAVAILABLE).await;
        db.execute("UPDATE account_view SET payload=json_remove(json_set(payload,'$.equity','1','$.positions[0].symbol','TEST'),'$.secret')",[]).unwrap();
        read(&local, path, StatusCode::OK).await;
    }
    drop(db);
    fs::set_permissions(&file, fs::Permissions::from_mode(0o644)).unwrap();
    read(&local, path, StatusCode::SERVICE_UNAVAILABLE).await;
    fs::set_permissions(&file, fs::Permissions::from_mode(0o600)).unwrap();
    fs::rename(&file, root.join("other")).unwrap();
    symlink(root.join("other"), &file).unwrap();
    read(&local, path, StatusCode::SERVICE_UNAVAILABLE).await;
}

#[test]
fn managed_configuration_switches_never_reuse_prior_permissions() {
    let root = tempfile::tempdir().unwrap();
    publish(root.path());
    let db = Connection::open(root.path().join(FILE)).unwrap();
    let current = "a".repeat(64);
    assert!(configuration_matches(&db, "").is_ok());
    assert!(configuration_matches(&db, &current).is_err());
    db.execute("UPDATE account_configuration SET generation=?1", [&current])
        .unwrap();
    assert!(configuration_matches(&db, &current).is_ok());
    assert!(configuration_matches(&db, "").is_err());
    assert!(configuration_matches(&db, &"b".repeat(64)).is_err());
    assert!(configuration_matches(&db, "incomplete").is_err());
}

#[tokio::test]
async fn production_worker_preserves_fifteen_hundred_equity_observations() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let run = Command::new("python3")
        .current_dir(&repo)
        .env(
            "PYTHONPATH",
            std::env::join_paths([repo.join("tests"), repo.join("python")]).unwrap(),
        )
        .args([
            "-B",
            "-c",
            r#"
from pathlib import Path
import sys
from test_accounts_ledger import AT, DAY, PLAN, checkpoint, store
root = Path(sys.argv[1])
start = AT - 1499 * DAY
with store.writer(root) as db:
    store.configure(db,[PLAN],30)
    store.commit(db,PLAN,checkpoint(-1499*DAY, "1000"), root, AT)
    db.executemany("INSERT INTO valuations VALUES(?,?,?,?,?)",
        [(PLAN.name,start//DAY+i,start+i*DAY,str(1000+i),None) for i in range(1,1499)])
    db.commit()
    store.commit(db,PLAN,checkpoint(0, "2499"),root,AT)
"#,
        ])
        .arg(&root)
        .output()
        .unwrap();
    assert!(
        run.status.success(),
        "{}",
        String::from_utf8_lossy(&run.stderr)
    );
    let provider = app(&root, true);
    let url = "/api/v1/accounts";
    let data = read(&provider, url, StatusCode::OK).await;
    let rows = data["accounts"][0]["history"].as_array().unwrap();
    assert_eq!(rows.len(), 1500);
    assert_eq!(rows[0]["twr_return_pct"], "0");
    assert_eq!(rows[1499]["net_cash_flow"], "0");
    assert_eq!(rows[1499]["twr_return_pct"], "149.9");
    let db = Connection::open(root.join(FILE)).unwrap();
    db.execute("UPDATE account_view SET payload=json_set(payload,'$.history[1499].twr_return_pct','149.900000000000000000000000000011')", []).unwrap();
    read(&provider, url, StatusCode::SERVICE_UNAVAILABLE).await;
}
