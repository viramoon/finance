//! Exercise the actual public router, external CLI and generated OpenAPI.
use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use finance_api::{AppState, router};
use rusqlite::{Connection, params};
use serde_json::{Value, json};
use std::{fs, os::unix::fs::PermissionsExt, path::Path, process::Command};
use tower::ServiceExt;

const API: &str = "/api/v1/research/plans";

async fn get(root: &Path) -> Value {
    let response = router(AppState {
        research_root: root.into(),
        data_root: root.join("unused"),
    })
    .oneshot(Request::get(API).body(Body::empty()).unwrap())
    .await
    .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(response.headers()["cache-control"], "private, no-store");
    serde_json::from_slice(&to_bytes(response.into_body(), 1 << 20).await.unwrap()).unwrap()
}

#[tokio::test]
async fn http_cli_and_openapi_have_no_study_writes() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    for (op, suffix) in [
        ("register", ""),
        ("control", "/control"),
        ("preview", "/preview"),
    ] {
        let response = router(AppState {
            research_root: root.into(),
            data_root: root.join("unused"),
        })
        .oneshot(
            Request::post(format!("{API}{suffix}"))
                .header("content-type", "application/json")
                .body(Body::from("{}"))
                .unwrap(),
        )
        .await
        .unwrap();
        assert!(matches!(
            response.status(),
            StatusCode::NOT_FOUND | StatusCode::METHOD_NOT_ALLOWED
        ));
        let out = Command::new(env!("CARGO_BIN_EXE_finance-api"))
            .args(["research", op])
            .arg(root)
            .output()
            .unwrap();
        assert!(!out.status.success());
        assert!(out.stdout.is_empty());
    }
    assert_eq!(get(root).await, json!({"items":[]}));
    assert_eq!(fs::read_dir(root).unwrap().count(), 0);
    let out = Command::new(env!("CARGO_BIN_EXE_finance-api"))
        .arg("export-openapi")
        .output()
        .unwrap();
    assert!(out.status.success());
    let doc: Value = serde_json::from_slice(&out.stdout).unwrap();
    let paths = doc["paths"].as_object().unwrap();
    assert_eq!(paths[API]["get"]["operationId"], "list_studies");
    assert_eq!(paths[API].as_object().unwrap().len(), 1);
    assert_eq!(paths.keys().filter(|s| s.starts_with(API)).count(), 1);
    for typename in ["StudyControl", "StudyDocument"] {
        assert!(doc["components"]["schemas"].get(typename).is_none());
    }
}

#[tokio::test]
async fn public_projection_matches_downstream_and_rejects_untrusted_fields() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let private = root.join("drive-colab");
    fs::create_dir(&private).unwrap();
    fs::set_permissions(&private, fs::Permissions::from_mode(0o700)).unwrap();
    let file = private.join("colab-tasks-v1.sqlite");
    let db = Connection::open(&file).unwrap();
    fs::set_permissions(&file, fs::Permissions::from_mode(0o600)).unwrap();
    db.execute_batch("CREATE TABLE task_status(manifest_sha256 TEXT PRIMARY KEY, summary TEXT, priority INTEGER,
            state TEXT,reason TEXT,updated INTEGER,verified INTEGER,required INTEGER,excluded INTEGER,
            attempts INTEGER,report TEXT);").unwrap();
    let sha = "a".repeat(64);
    let canonical = format!(
        r#"{{"allow_partial_symbols":false,"end_date":"2025-11-28","expires_at":1900000000,"frequency":"1m","hardware":"CPU","manifest_sha256":"{sha}","option_count":2,"schema":"colab-task.v1","start_date":"2025-11-26","symbol_count":3,"task_id":"demo-abc","timeout_seconds":600}}"#
    );
    db.execute(
        "INSERT INTO task_status VALUES(?,?,100,'PULLING_BOTH','none',?,3,10,0,0,'')",
        params![sha, canonical, chrono::Utc::now().timestamp()],
    )
    .unwrap();
    let before = fs::read(&file).unwrap();
    let list = get(root).await;
    assert_eq!(list["items"].as_array().unwrap().len(), 1);
    let item = &list["items"][0];
    assert_eq!(
        item["plan"]["digest"],
        "d53fe41ff29beddd46364c2f6ba7b521d735b751e9b24bfc77c1cf5fae5defbc"
    );
    assert_eq!(item["plan"]["canonical"], canonical);
    assert_eq!(item["actions"], json!([]));
    assert_eq!(item["progress"]["coverage"], "3/10/0");
    assert_eq!(item["progress"]["status"], "PULLING_BOTH");
    let out = Command::new(env!("CARGO_BIN_EXE_finance-api"))
        .args(["research", "list"])
        .arg(root)
        .output()
        .unwrap();
    assert!(out.status.success());
    assert_eq!(list, serde_json::from_slice::<Value>(&out.stdout).unwrap());
    assert_eq!(fs::read(&file).unwrap(), before);
    for sql in [
        "UPDATE task_status SET reason='synthetic_private_message'",
        "UPDATE task_status SET state='RUNNING_COLAB'",
        "UPDATE task_status SET state='COMPLETED'",
        "UPDATE task_status SET report='invalid'",
        "UPDATE task_status SET summary=replace(summary,'demo-abc','%' )",
        "UPDATE task_status SET summary=replace(summary,'demo-abc','du'||(40+2))",
        "UPDATE task_status SET summary=replace(summary,'{','{\"unexpected\":1,')",
    ] {
        db.execute(sql, []).unwrap();
        assert_eq!(get(root).await, json!({"items":[]}));
        db.execute(
            "UPDATE task_status SET summary=?,reason='none',state='PULLING_BOTH',report=''",
            [&canonical],
        )
        .unwrap();
    }
    db.execute(
        "UPDATE task_status SET verified=10,state='COMPLETED',attempts=1,report=?",
        ["b".repeat(64)],
    )
    .unwrap();
    assert_eq!(
        get(root).await["items"][0]["progress"]["status"],
        "COMPLETED"
    );
}
