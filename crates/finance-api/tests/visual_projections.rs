//! Offline cross-language tests against the Python publishers and real HTTP router.
use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode, header::CACHE_CONTROL},
};
use finance_api::{AppState, router};
use serde_json::{Value, json};
use std::{env, fs, path::Path, process::Command};
use tower::ServiceExt;

async fn get(app: &Router, path: &str) -> (StatusCode, Value) {
    let response = app
        .clone()
        .oneshot(Request::get(path).body(Body::empty()).unwrap())
        .await
        .unwrap();
    let status = response.status();
    assert_eq!(response.headers()[CACHE_CONTROL], "private, no-store");
    let bytes = to_bytes(response.into_body(), 16 * 1024 * 1024)
        .await
        .unwrap();
    (status, serde_json::from_slice(&bytes).unwrap())
}

fn publish(root: &Path, program: &str) -> Router {
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let python = env::var_os("FINANCE_F8_TEST_PYTHON").expect("set FINANCE_F8_TEST_PYTHON");
    let result = Command::new(python)
        .env(
            "PYTHONPATH",
            env::join_paths([repo.join("python"), repo.join("tests")]).unwrap(),
        )
        .env("PYTHONDONTWRITEBYTECODE", "1")
        .env("FERTILE_DATA_ROOT", root)
        .env("FERTILE_RESEARCH_ROOT", root)
        .arg("-B")
        .arg("-c")
        .arg(format!(
            "from pathlib import Path\nimport sys\nroot=Path(sys.argv[1])\n{program}"
        ))
        .arg(root)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    router(AppState {
        data_root: root.to_owned(),
        research_root: root.to_owned(),
    })
}

#[tokio::test]
async fn missing_correlation_or_invalid_bounds_never_materialise_state() {
    let dir = tempfile::tempdir().unwrap();
    let app = router(AppState {
        data_root: dir.path().into(),
        research_root: dir.path().into(),
    });
    let url = format!(
        "/api/v1/factors/correlations?corr_matrix_ref=fertile%3A%2F%2Ffactor_corr_matrix%2Fc%401%23sha256%3A{}",
        "a".repeat(64)
    );
    for path in [
        url.replace("%401", "%40latest"),
        url.replace("matrix", "panel"),
        format!("{url}&limit=0"),
        format!("{url}&limit=65"),
        format!("{url}&path=bad"),
        format!("{url}&row_start=1&row_start=2"),
    ] {
        assert_eq!(get(&app, &path).await.0, StatusCode::BAD_REQUEST, "{path}");
    }
    assert_eq!(get(&app, &url).await.0, StatusCode::NOT_FOUND);
    assert!(dir.path().read_dir().unwrap().next().is_none());
}

#[tokio::test]
#[ignore = "requires Python 3.12 via FINANCE_F8_TEST_PYTHON"]
async fn python_cross_sections_and_kernel_matrix_are_authorised_and_digest_checked() {
    let dir = tempfile::tempdir().unwrap();
    let app = publish(
        dir.path(),
        "from test_factor_views import publish\npublish(root)",
    );
    let catalog = dir.path().join("object-catalog.v1.json");
    let data: Value = serde_json::from_slice(&fs::read(&catalog).unwrap()).unwrap();
    let matrix = data["entries"]
        .as_array()
        .unwrap()
        .iter()
        .find(|x| x["ref"]["kind"] == "factor_corr_matrix")
        .unwrap();
    let uri = format!(
        "/api/v1/factors/correlations?corr_matrix_ref=fertile%3A%2F%2Ffactor_corr_matrix%2Fcorr%2Fdemo%401%23{}",
        matrix["ref"]["digest"].as_str().unwrap()
    );
    let (status, page) = get(&app, &uri).await;
    assert_eq!(status, StatusCode::OK, "{page}");
    assert_eq!(page["factor_count"], 4);
    assert_eq!(page["cells"].as_array().unwrap().len(), 10);
    assert_eq!(page["rows"], page["columns"]);
    let slice = format!("{uri}&row_start=1&column_start=2&limit=2");
    let (status, small) = get(&app, &slice).await;
    assert_eq!(status, StatusCode::OK, "{small}");
    assert_eq!(small["cells"].as_array().unwrap().len(), 4);
    assert_eq!(small["rows"][0], page["rows"][1]);
    for cell in small["cells"].as_array().unwrap() {
        assert!(cell["correlation"].is_string());
        assert!(page["cells"].as_array().unwrap().contains(cell));
    }
    assert_eq!(
        get(&app, &format!("{uri}&column_start=4")).await.0,
        StatusCode::BAD_REQUEST
    );
    let (status, lineage) = get(
        &app,
        "/api/v1/research/lineage?kind=factor_corr_matrix&id=corr%2Fdemo&version=1",
    )
    .await;
    assert_eq!(status, StatusCode::OK, "{lineage}");
    let factor = lineage["forward_dependencies"]
        .as_array()
        .unwrap()
        .iter()
        .find(|n| n["object_ref"] == page["rows"][0])
        .unwrap();
    assert_eq!(
        factor["validation_score"],
        "0.12345678901234567890123456789012"
    );
    assert_eq!(factor["deflated_score"], "0.0625");
    assert_eq!(factor["gap_count"], 2);
    assert_eq!(
        factor["metadata"]["gap_spans"][0]["reason"],
        "settled_sparse"
    );
    let screener = "/api/v1/factors/screener";
    let (status, ranking) = get(&app, screener).await;
    assert_eq!(status, StatusCode::OK, "{ranking}");
    let section = &ranking["items"][0]["universes"][0];
    assert_eq!(section["rows"], json!([]));
    assert!(section.get("section_sha256").is_none());
    assert_eq!(
        section["histogram_bins"]
            .as_array()
            .unwrap()
            .iter()
            .map(|b| b["count"].as_u64().unwrap())
            .sum::<u64>(),
        523
    );
    let details = format!("{screener}?factor_id=alpha%2Ffactor_00&version=1&universe=full");
    let (status, detail) = get(&app, &details).await;
    assert_eq!(status, StatusCode::OK, "{detail}");
    let rows = detail["items"][0]["universes"][0]["rows"]
        .as_array()
        .unwrap();
    assert_eq!(rows.len(), 512);
    assert_eq!(rows[0]["value"], "522.00000000000000000000000000000001");
    for (pointer, value) in [
        ("/license/display_allowed", json!(false)),
        ("/license/expires_at_ns", json!(1)),
        ("/review_state", json!("revoked")),
        ("/visibility_partition", json!("holdout")),
    ] {
        let mut bad = data.clone();
        let axis = bad["entries"]
            .as_array_mut()
            .unwrap()
            .iter_mut()
            .find(|e| e["ref"]["id"] == "alpha/factor_00")
            .unwrap();
        *axis.pointer_mut(pointer).unwrap() = value;
        fs::write(&catalog, serde_json::to_vec(&bad).unwrap()).unwrap();
        for path in [&slice, &details] {
            let (status, body) = get(&app, path).await;
            assert_eq!(status, StatusCode::FORBIDDEN, "{pointer} {body}");
            assert!(!body.to_string().contains("factor_00"));
        }
    }
    fs::write(&catalog, serde_json::to_vec(&data).unwrap()).unwrap();
    let folder = dir.path().join("finance-state/factor-research");
    let section = folder
        .join("sections")
        .read_dir()
        .unwrap()
        .next()
        .unwrap()
        .unwrap()
        .path();
    fs::write(&section, "{}").unwrap();
    assert_eq!(get(&app, screener).await.0, StatusCode::OK);
    assert_eq!(
        get(&app, &details).await.0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
    let tiles = folder
        .join("correlations")
        .join(&matrix["ref"]["digest"].as_str().unwrap()[7..]);
    fs::write(tiles.join("0-0.json"), "{}").unwrap();
    assert_eq!(get(&app, &slice).await.0, StatusCode::OK);
    assert_eq!(get(&app, &uri).await.0, StatusCode::INTERNAL_SERVER_ERROR);
}

#[tokio::test]
#[ignore = "requires Python 3.12 via FINANCE_F8_TEST_PYTHON"]
async fn dense_evaluations_keep_each_axis_and_cursor_after_verifying_the_index() {
    let dir = tempfile::tempdir().unwrap();
    let app = publish(
        dir.path(),
        "from test_factor_horizons import publish\npublish(root)",
    );
    let path = "/api/v1/factors/fixture.review/evaluations";
    let (status, page) = get(&app, path).await;
    assert_eq!(status, StatusCode::OK, "{page}");
    let rows = page["items"].as_array().unwrap();
    assert!(rows.len() < 6);
    let cursor = page["next_cursor"].as_str().unwrap();
    let (status, rest) = get(&app, &format!("{path}?after={cursor}")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(rows.len() + rest["items"].as_array().unwrap().len(), 6);
    let first = &rows[0];
    assert!(first.get("series_sha256").is_none());
    for window in &first["windows"].as_array().unwrap()[..2] {
        assert_eq!(window["series_truncated"], true);
        for h in [2, 7, 13, 37] {
            assert_eq!(
                window["rolling_ic_series"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|p| p["horizon"] == h)
                    .count(),
                1500
            );
        }
        for group in 1..=5 {
            assert_eq!(
                window["quantile_equity_series"]
                    .as_array()
                    .unwrap()
                    .iter()
                    .filter(|p| p["quantile"] == group)
                    .count(),
                1500
            );
        }
    }
    assert!(first["windows"][2].get("rolling_ic_series").is_none());
    let detail = format!("{path}/run0?version=1.0.0");
    assert_eq!(get(&app, &detail).await.1["item"], *first);
    let root = dir.path().join("finance-state/factor-research");
    let index = root.join("read-v1.json");
    let raw = fs::read(&index).unwrap();
    let mut manifest: Value = serde_json::from_slice(&raw).unwrap();
    manifest["evaluations"][0]["access"]["record_local"] = json!(false);
    fs::write(&index, serde_json::to_vec(&manifest).unwrap()).unwrap();
    assert_eq!(
        get(&app, &detail).await.0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
    fs::write(&index, raw).unwrap();
    let digest = manifest["evaluations"][0]["series_sha256"]
        .as_str()
        .unwrap();
    fs::write(root.join(format!("evaluations/{digest}.json")), b"{}").unwrap();
    assert_eq!(
        get(&app, &detail).await.0,
        StatusCode::INTERNAL_SERVER_ERROR
    );
    assert_eq!(
        get(&app, &format!("{path}/run1?version=1.0.0")).await.0,
        StatusCode::OK
    );
}

#[tokio::test]
#[ignore = "requires Python 3.12 via FINANCE_F8_TEST_PYTHON"]
async fn python_drive_summary_and_labels_are_private_consistent_and_pageable() {
    use sha2::{Digest, Sha256};
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let app = publish(
        root,
        "from test_ingest_plan_views import publish_drive_page\npublish_drive_page(root)",
    );
    let url = "/api/v1/research/plans";
    for invalid in [
        "?state=maybe",
        "?schema=json",
        "?study_id=u87",
        "?study_id=..",
        "?limit=0",
        "?limit=65",
        "?after=1",
        "?dir=secret",
        "?limit=2&limit=2",
    ] {
        assert_eq!(
            get(&app, &format!("{url}{invalid}")).await.0,
            StatusCode::BAD_REQUEST
        );
    }
    let (status, first) = get(&app, url).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(first["items"].as_array().unwrap().len(), 64);
    let cursor = first["next_cursor"].as_str().unwrap();
    let (status, last) = get(&app, &format!("{url}?after={cursor}")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(last["items"].as_array().unwrap().len(), 6);
    assert!(last.get("next_cursor").is_none());
    assert_eq!(
        get(&app, &format!("{url}?after={cursor}&study_id=round-test"))
            .await
            .0,
        StatusCode::BAD_REQUEST
    );
    let (status, labels) = get(
        &app,
        &format!("{url}?schema=colab-task.v1&study_id=round-test"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(labels["items"].as_array().unwrap().len(), 2);
    assert_eq!(labels["items"][1]["plan"]["research_id"], "task-2");
    let (status, filtered) = get(
        &app,
        &format!("{url}?schema=colab-task.v1&study_id=round-test&state=BLOCKED&limit=1"),
    )
    .await;
    assert_eq!(status, StatusCode::OK);
    let row = &labels["items"][0];
    assert_eq!(filtered, json!({"items":[row]}));
    let canonical = row["plan"]["canonical"].as_str().unwrap();
    let key = format!("{:x}", Sha256::digest(canonical));
    assert_eq!(row["plan"]["digest"], key);
    assert_eq!(
        row["object_ref"],
        json!({"kind":"study_plan","id":"task-69","version":"1","digest":format!("sha256:{key}")})
    );
    assert_eq!(row["title"], "合成测试");
    assert_eq!(row["hypothesis_summary"], "研究说明，非交易指令。");
    assert_eq!(row["round_number"], 70);
    assert_eq!(row["parent_plan_digest"], "b".repeat(64));
    assert!(canonical.is_ascii());
    assert!(!filtered.to_string().contains("hidden"));
    assert!(!filtered.to_string().contains("SPX"));
    let summary: Value = serde_json::from_str(canonical).unwrap();
    let p = &row["progress"];
    assert_eq!(p["coverage"], "2/4/0");
    assert_eq!(p["frequency"], "1m");
    assert_eq!(p["instrument_count"], 4);
    assert_eq!(p["start_date"], summary["start_date"]);
    assert_eq!(p["end_date"], summary["end_date"]);
    assert_eq!(
        p["source_coverage"],
        json!([
            {"source":"databento","required":1,"verified":1,"state":"ready","code":"verified"},
            {"source":"ibkr_reference","required":2,"verified":1,"state":"partial","code":"syncing"},
            {"source":"thetadata","required":1,"verified":0,"state":"blocked","code":"not_entitled"}
        ])
    );
    let db = rusqlite::Connection::open(root.join("drive-colab/colab-tasks-v1.sqlite")).unwrap();
    db.execute(
        "UPDATE task_source_status SET verified=99 WHERE source='thetadata'",
        [],
    )
    .unwrap();
    let meta = root.join("plan-metadata").join(format!("{key}.json"));
    let valid: Value = serde_json::from_slice(&fs::read(&meta).unwrap()).unwrap();
    for (k, v) in [
        ("title", json!("不可见 DU15")),
        ("parent_plan_digest", json!(key)),
        ("plan_digest", json!("b".repeat(64))),
        ("round_number", json!(false)),
        ("unknown", json!("/host")),
    ] {
        let mut bad = valid.clone();
        bad[k] = v;
        fs::write(&meta, bad.to_string()).unwrap();
        let (status, view) = get(&app, &format!("{url}?state=BLOCKED")).await;
        assert_eq!(status, StatusCode::OK);
        let visible = &view["items"][0];
        assert_eq!(visible["plan"], row["plan"]);
        assert!(visible.get("title").is_none());
        assert!(visible["progress"].get("source_coverage").is_none());
    }
    fs::remove_file(&meta).unwrap();
    std::os::unix::fs::symlink(
        root.join("plan-metadata")
            .join(format!("{}.json", "a".repeat(64))),
        &meta,
    )
    .unwrap();
    assert_eq!(
        get(&app, &format!("{url}?study_id=round-test")).await.1["items"]
            .as_array()
            .unwrap()
            .len(),
        1
    );
}
