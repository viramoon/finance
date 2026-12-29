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

const PLANS: &str = "/api/v1/research/plans?schema=research.v4";
const CAPACITY: &str = "/api/v1/research/capacity";

#[tokio::test]
#[ignore = "requires Python 3.12 via FINANCE_F8_TEST_PYTHON"]
async fn executing_workers_require_matching_fresh_and_current_leases() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let app = publish(
        root,
        "from test_research_dispatch_views import dispatch_example\ndispatch_example(root)",
    );
    let (status, plans) = get(&app, PLANS).await;
    assert_eq!(status, StatusCode::OK);
    let row = &plans["items"][0];
    let p = &row["progress"];
    assert_eq!(row["title"], "合成分片");
    assert_eq!(row["lifecycle_stage"], "claimed");
    assert_eq!(row["stage_timestamps"][0]["stage"], "published");
    assert_eq!(row["stage_timestamps"][1]["stage"], "claimed");
    assert_eq!(p["status"], "running");
    assert_eq!(p["total_shards"], 1);
    assert_eq!(p["completed_shards"], 0);
    assert_eq!(p["failed_shards"], 0);
    assert_eq!(p["active_venue_tier"], "T4");
    assert!(p.get("matrix_finding").is_none());
    let digest = row["plan"]["digest"].as_str().unwrap();
    let (status, cap) = get(&app, CAPACITY).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(cap["state"], "current");
    assert_eq!(
        cap["dispatcher"]["active_plans"],
        json!([{"plan_digest":digest,"active_venue_tier":"T4","lease_expires_at":p["lease_expires_at"],"shard_count":1}])
    );
    let plan = root.join(format!("plan-views/{digest}.json"));
    let capacity = root.join("capacity/dispatcher.v1.json");
    let original: Value = serde_json::from_slice(&fs::read(&plan).unwrap()).unwrap();
    let snapshot: Value = serde_json::from_slice(&fs::read(&capacity).unwrap()).unwrap();
    let q = tempfile::tempdir().unwrap();
    let cli = Command::new(env!("CARGO_BIN_EXE_finance-api"))
        .args(["research", "list"])
        .arg(q.path())
        .env("FINANCE_RESEARCH_VIEWS_ROOT", root)
        .output()
        .unwrap();
    assert!(cli.status.success());
    let isolated: Value = serde_json::from_slice(&cli.stdout).unwrap();
    assert_eq!(isolated["items"][0]["progress"], *p);
    assert!(isolated["items"][0].get("title").is_none());
    let old = chrono::Utc::now().timestamp() - 600;
    for case in [
        "stale",
        "expired",
        "owner",
        "disabled",
        "interrupted",
        "missing",
    ] {
        let mut obs = original.clone();
        let mut machine = snapshot.clone();
        match case {
            "stale" | "expired" => {
                let observed = if case == "stale" { old } else { old + 560 };
                let lease = if case == "stale" {
                    old + 800
                } else {
                    old + 580
                };
                obs["observed_at"] = json!(observed);
                obs["claimed_at"] = json!(observed);
                obs["published_at"] = json!(observed);
                obs["bindings"][0]["binding"]["lease_expires_at"] = json!(lease);
                machine["observed_at"] =
                    json!(chrono::DateTime::from_timestamp(observed, 0).unwrap());
                machine["dispatcher"]["active_plans"][0]["lease_expires_at"] = json!(lease);
            }
            "owner" => obs["bindings"][0]["owner"] = json!("node-alternate"),
            "disabled" => machine["dispatcher"]["status"] = json!("disabled"),
            "interrupted" => machine["dispatcher"]["active_colab_sessions"] = json!(0),
            _ => {}
        }
        fs::write(&plan, obs.to_string()).unwrap();
        if case == "missing" {
            fs::remove_file(&capacity).unwrap();
        } else {
            fs::write(&capacity, machine.to_string()).unwrap();
        }
        let (status, view) = get(&app, PLANS).await;
        assert_eq!(status, StatusCode::OK, "{case}");
        let progress = &view["items"][0]["progress"];
        assert_eq!(progress["status"], "review", "{case}");
        assert_eq!(progress["reason"], "unverified");
        assert!(progress.get("active_venue_tier").is_none());
        assert!(progress.get("lease_expires_at").is_none());
        let (status, now) = get(&app, CAPACITY).await;
        assert_eq!(status, StatusCode::OK);
        assert!(now["dispatcher"].get("active_plans").is_none());
        if case == "stale" {
            assert_eq!(now["state"], "stale");
        }
    }
    fs::write(&capacity, snapshot.to_string()).unwrap();
    for (field, value) in [
        ("canonical", json!("{}")),
        ("total_shards", json!(0)),
        ("failed_shards", json!(2)),
        ("status", json!("/tmp/session")),
        ("attempts", json!("1")),
    ] {
        let mut tampered = original.clone();
        tampered[field] = value;
        fs::write(&plan, tampered.to_string()).unwrap();
        assert_eq!(get(&app, PLANS).await.1, json!({"items":[]}));
        assert!(
            get(&app, CAPACITY).await.1["dispatcher"]
                .get("active_plans")
                .is_none()
        );
    }
}

#[tokio::test]
#[ignore = "requires Python 3.12 via FINANCE_F8_TEST_PYTHON"]
async fn node_lease_holds_interruptions_and_terminal_machine_checks_are_distinct() {
    let dir = tempfile::tempdir().unwrap();
    let _ = publish(
        dir.path(),
        r#"
from test_research_dispatch_views import dispatch_example
for status in ("node","paused","failure","finished"):
    dispatch_example(root/status,kind=status)
"#,
    );
    for (kind, status, reason) in [
        ("node", "running", "none"),
        ("paused", "blocked", "permission"),
        ("failure", "review", "failed"),
        ("finished", "review", "no_score"),
    ] {
        let root = dir.path().join(kind);
        let app = router(AppState {
            data_root: root.clone(),
            research_root: root,
        });
        let (code, plans) = get(&app, PLANS).await;
        assert_eq!(code, StatusCode::OK);
        let entry = &plans["items"][0];
        let p = &entry["progress"];
        assert_eq!(p["status"], status, "{kind}");
        assert_eq!(p["reason"], reason, "{kind}");
        assert!(p.get("matrix_finding").is_none());
        assert!(entry.get("dispositions").is_none());
        let (code, capacity) = get(&app, CAPACITY).await;
        assert_eq!(code, StatusCode::OK);
        assert!(capacity["dispatcher"].get("active_plans").is_none());
        match kind {
            "node" => {
                let node = &capacity["nodes"][0];
                assert_eq!(
                    node["active_plans"][0]["plan_digest"],
                    entry["plan"]["digest"]
                );
                assert_eq!(node["active_plans"][0]["shard_count"], 1);
                assert_eq!(
                    node["active_plans"][0]["lease_expires_at"],
                    p["lease_expires_at"]
                );
            }
            "paused" => {
                assert_eq!(entry["held_reasons"], json!(["approval_required"]));
                assert_eq!(capacity["dispatcher"]["status"], "disabled");
                assert!(p.get("total_shards").is_none());
            }
            "failure" => assert_eq!(p["failed_shards"], 1),
            "finished" => assert_eq!(p["completed_shards"], 1),
            _ => unreachable!(),
        }
    }
}

fn replace_evidence(root: &Path, family: &str, key: &str, mutate: impl FnOnce(&mut Value)) {
    use sha2::{Digest, Sha256};
    let pointer = root.join(family).join(format!("{key}.json"));
    let mut head: Value = serde_json::from_slice(&fs::read(&pointer).unwrap()).unwrap();
    let records = root.join(format!("{family}-records"));
    let previous = records.join(format!("{}.json", head["entry_sha256"].as_str().unwrap()));
    let mut entry: Value = serde_json::from_slice(&fs::read(&previous).unwrap()).unwrap();
    mutate(&mut entry);
    let raw = serde_json::to_vec(&entry).unwrap();
    let digest = format!("{:x}", Sha256::digest(&raw));
    let updated = records.join(format!("{digest}.json"));
    fs::write(&updated, raw).unwrap();
    fs::set_permissions(updated, fs::metadata(previous).unwrap().permissions()).unwrap();
    head["entry_sha256"] = json!(digest);
    fs::write(pointer, serde_json::to_vec(&head).unwrap()).unwrap();
}

#[tokio::test]
#[ignore = "requires Python 3.12 via FINANCE_F8_TEST_PYTHON"]
async fn approved_sdk_receipts_have_a_separate_reversible_exact_disposition_chain() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let app = publish(
        root,
        "from test_research_study_reviews import sdk_run\nsdk_run(root)",
    );
    assert_eq!(get(&app, PLANS).await.1, json!({"items":[]}));
    let _ = publish(
        root,
        r#"
from test_research_study_reviews import sdk_approval, decode
k,entry=next(iter(decode((root/"queue/plans_queue.v1.json").read_bytes())["plans"].items()))
sdk_approval(root,(k,entry["study_run_ref"]["digest"][7:]))
"#,
    );
    let (status, plans) = get(&app, PLANS).await;
    assert_eq!(status, StatusCode::OK);
    let row = &plans["items"][0];
    assert_eq!(
        row["lifecycle_stage"], "verified_complete",
        "no visible SDK result"
    );
    let canonical: Value =
        serde_json::from_str(row["plan"]["canonical"].as_str().unwrap()).unwrap();
    let key = row["plan"]["digest"].as_str().unwrap();
    assert_eq!(
        row["object_ref"]["id"],
        format!(
            "plans/{}/{}",
            canonical["research_id"].as_str().unwrap(),
            canonical["request_id"].as_str().unwrap()
        )
    );
    assert_eq!(row["object_ref"]["digest"], format!("sha256:{key}"));
    assert_eq!(row["stage_timestamps"].as_array().unwrap().len(), 4);
    assert!(row.get("dispositions").is_none());
    let p = &row["progress"];
    assert_eq!(p["observed_trials"], 4);
    assert_eq!(p["accepted"], json!([1, 2, 3, 4]));
    assert_eq!(canonical["search_space"]["trials"], 8);
    let m = &p["matrix_finding"];
    assert_eq!(m["top_trials"][0]["score"], "-0.425");
    assert_eq!(m["top_trials"][0]["parameters"]["lookback_bars"], "5");
    assert_eq!(m["trial_score_histogram"].as_array().unwrap().len(), 32);
    assert!(m.get("loss_curve").is_none());
    let report = p["report"].as_str().unwrap();
    let run = |cmd: &str| {
        let _ = publish(
            root,
            &format!(
                r#"
from test_research_study_reviews import approved_result, publish_plan_reviews, revoke_plan_reviews, revoke_matrix_result, DISPOSITIONS, NOW
from fertile_finance.runtime.research.plan_views import publish_sdk_result
request,result=approved_result(root,"{key}","{report}")
{cmd}"#
            ),
        );
    };
    run(
        "publish_plan_reviews(root,request,result,dispositions={r:s for r,s in zip(result.emitted_refs,sorted(DISPOSITIONS))},reviewed_at=NOW+11)",
    );
    let reviewed = get(&app, PLANS).await.1;
    let decisions = reviewed["items"][0]["dispositions"].as_array().unwrap();
    assert_eq!(decisions.len(), 4);
    let statuses = decisions
        .iter()
        .map(|r| r["status"].as_str().unwrap())
        .collect::<std::collections::BTreeSet<_>>();
    assert_eq!(
        statuses,
        std::collections::BTreeSet::from([
            "pending_review",
            "adopted_to_validation",
            "rejected_counterexample",
            "deflated_below_threshold"
        ])
    );
    let pointer = root.join("plan-reviews").join(format!("{key}.json"));
    let original = fs::read(&pointer).unwrap();
    for defect in ["object", "status", "digest", "future", "duplicate"] {
        replace_evidence(root, "plan-reviews", key, |entry| match defect {
            "object" => {
                entry["dispositions"][0]["object_ref"]["digest"] =
                    json!(format!("sha256:{}", "c".repeat(64)))
            }
            "status" => entry["dispositions"][0]["status"] = json!("adopted_for_trading"),
            "digest" => entry["report_sha256"] = json!("d".repeat(64)),
            "future" => entry["recorded_at"] = json!(4_102_444_800_u64),
            _ => entry["dispositions"][1] = entry["dispositions"][0].clone(),
        });
        let restricted = get(&app, PLANS).await.1;
        assert_eq!(restricted["items"][0]["progress"], *p);
        assert!(
            restricted["items"][0].get("dispositions").is_none(),
            "{defect}"
        );
        fs::write(&pointer, &original).unwrap();
    }
    run("revoke_plan_reviews(root,request,result,reviewed_at=NOW+12)");
    assert_eq!(get(&app, PLANS).await.1, plans);
    run(
        "publish_plan_reviews(root,request,result,dispositions={result.emitted_refs[0]:'pending_review'},reviewed_at=NOW+13)",
    );
    run(&format!(
        "publish_sdk_result(root,root,'{key}',expected_result_digest='{report}',approved_at=NOW+14,verdict='simulation')"
    ));
    let updated = get(&app, PLANS).await.1;
    assert!(updated["items"][0].get("dispositions").is_none());
    let catalog = root.join("catalog/object_catalog.v1.json");
    let valid_catalog = fs::read(&catalog).unwrap();
    let _ = publish(
        root,
        r#"
from test_research_study_reviews import CatalogIndex,decode,encode,replace
file=root/"catalog/object_catalog.v1.json"
catalog=CatalogIndex.from_manifest_dict(decode(file.read_bytes()))
restricted=CatalogIndex(replace(e,license=replace(e.license,display_allowed=False)) if e.ref.kind=="dataset_bars" else e for e in catalog.all_envelopes())
file.write_bytes(encode(restricted.to_manifest_dict()))
"#,
    );
    assert_eq!(get(&app, PLANS).await.1, json!({"items":[]}));
    fs::write(catalog, valid_catalog).unwrap();
    run("revoke_matrix_result(root,request,result,reviewed_at=NOW+15)");
    assert_eq!(get(&app, PLANS).await.1, json!({"items":[]}));
}

#[tokio::test]
#[ignore = "requires Python 3.12 via FINANCE_F8_TEST_PYTHON"]
async fn exact_dense_trials_survive_transport_and_fail_closed_on_bad_receipts() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let app = publish(
        root,
        "from test_research_study_reviews import dense\ndense(root)",
    );
    let (code, view) = get(&app, PLANS).await;
    assert_eq!(code, StatusCode::OK);
    let entry = &view["items"][0];
    let p = &entry["progress"];
    assert_eq!(p["observed_trials"], 4096);
    assert_eq!(p["accepted"].as_array().unwrap().len(), 4096);
    let matrix = &p["matrix_finding"];
    let top = matrix["top_trials"].as_array().unwrap();
    assert_eq!(top.len(), 16);
    assert_eq!(top[0]["trial_index"], 4096);
    assert_eq!(top[1]["score"], "0.04149999999999999999999999999999999");
    let bins = matrix["trial_score_histogram"].as_array().unwrap();
    assert_eq!(bins.len(), 32);
    assert_eq!(
        bins.iter()
            .map(|b| b["count"].as_u64().unwrap())
            .sum::<u64>(),
        4096
    );
    let key = entry["plan"]["digest"].as_str().unwrap();
    let pointer = root.join("plan-findings").join(format!("{key}.json"));
    let original = fs::read(&pointer).unwrap();
    for defect in [
        "rank",
        "precision",
        "parameter",
        "count",
        "65bins",
        "epoch",
        "digest",
        "raw",
    ] {
        replace_evidence(root, "plan-findings", key, |row| {
            let obs = &mut row["observations"];
            match defect {
                "rank" => obs["top_trials"][0]["trial_index"] = json!(4095),
                "precision" => obs["top_trials"][0]["score"] = json!("4.15e-2"),
                "parameter" => {
                    obs["top_trials"][1]["parameters"]["period"] = json!("/host/private")
                }
                "count" => obs["trial_score_histogram"][0]["count"] = json!(5000),
                "65bins" => obs["trial_score_histogram"] = json!(vec![bins[0].clone(); 65]),
                "epoch" => obs["loss_curve"] = json!([{"epoch":1,"train_loss":"1"}]),
                "digest" => row["report_sha256"] = json!("e".repeat(64)),
                _ => obs["top_trials"][0]["score"] = json!(1),
            }
        });
        let stale = get(&app, PLANS).await.1;
        let receipt = &stale["items"][0]["progress"];
        assert_eq!(receipt["status"], "complete");
        assert!(receipt.get("observed_trials").is_none(), "{defect}");
        assert!(receipt["matrix_finding"].get("top_trials").is_none());
        fs::write(&pointer, &original).unwrap();
    }
}

#[tokio::test]
#[ignore = "requires Python 3.12 via FINANCE_F8_TEST_PYTHON"]
async fn actual_controller_neural_replay_requires_explicit_verified_release() {
    let temp = tempfile::tempdir().unwrap();
    // The Python controller creates a new owner-private workspace.
    let root = temp.path().join("controller");
    let app = publish(
        &root,
        "from test_research_study_reviews import neural_approval\nneural_approval(root)",
    );
    let (status, plans) = get(&app, PLANS).await;
    assert_eq!(status, StatusCode::OK);
    let row = &plans["items"][0];
    let progress = &row["progress"];
    assert_eq!(progress["status"], "complete");
    assert_eq!(progress["observed_trials"], 2);
    let result = &progress["matrix_finding"];
    assert_eq!(result["loss_curve"].as_array().unwrap().len(), 8);
    assert_eq!(
        result["loss_curve"][7]["validation_loss"],
        result["primary_metric_value"]
    );
    assert_eq!(result["loss_curve"][0]["epoch"], 1);
    assert_eq!(result["top_trials"][0]["parameters"]["hidden_dim"], "8");
    assert!(row.get("dispositions").is_none());
    let digest = row["plan"]["digest"].as_str().unwrap();
    let runtime = root.join(format!("plan-views/{digest}.json"));
    let snapshot: Value = serde_json::from_slice(&fs::read(&runtime).unwrap()).unwrap();
    for (field, value) in [
        ("withheld", json!(true)),
        ("observation_digest", json!("e".repeat(64))),
        ("dispatch_digest", json!("f".repeat(64))),
    ] {
        let mut corrupted = snapshot.clone();
        corrupted[field] = value;
        fs::write(&runtime, corrupted.to_string()).unwrap();
        let safe = get(&app, PLANS).await.1;
        let progress = &safe["items"][0]["progress"];
        assert_eq!(progress["status"], "review");
        assert_eq!(progress["reason"], "no_score");
        assert!(progress.get("matrix_finding").is_none());
    }
}

#[tokio::test]
#[ignore = "requires the Finance controller Python environment"]
async fn sdk_chain_does_not_invent_extra_models_scores_or_catalog_publication() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().join("workspace");
    let app = publish(
        &root,
        "from test_research_study_reviews import sdk_chain\nsdk_chain(root)",
    );
    let (status, catalog) = get(&app, "/api/v1/research/catalog").await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(catalog["items"], json!([]));
    let (status, plans) = get(&app, PLANS).await;
    assert_eq!(status, StatusCode::OK);
    let mut visible = std::collections::BTreeSet::new();
    for row in plans["items"].as_array().unwrap() {
        let p = &row["progress"];
        let m = &p["matrix_finding"];
        let kind = m["task_type"].as_str().unwrap();
        assert!(visible.insert(kind));
        assert!(row.get("dispositions").is_none());
        match kind {
            "factor_mining" => {
                let best = &m["top_trials"][0];
                assert_eq!(p["observed_trials"], 4);
                assert_eq!(best["score"], "-0.3407407407407407407407407407407407");
                assert_eq!(m["primary_metric_value"], "-0.340740740741");
            }
            "factor_combination_search" => {
                assert_eq!(p["observed_trials"], 4);
                assert_eq!(m["top_trials"][0]["parameters"]["weight_1"], "0.48333333");
                assert_eq!(m["top_trials"][0]["parameters"]["rebalance_horizon"], "1");
            }
            "deep_learning_factor" => {
                assert_eq!(p["observed_trials"], 1);
                assert_eq!(p["accepted"], json!([1]));
                assert_eq!(m["loss_curve"].as_array().unwrap().len(), 10);
                assert!(m.get("trial_score_histogram").is_none());
                assert!(m.get("top_trials").is_none());
                let plan: Value =
                    serde_json::from_str(row["plan"]["canonical"].as_str().unwrap()).unwrap();
                assert_eq!(plan["search_space"]["trials"], 3);
            }
            _ => panic!("no score distribution for correlation tiles"),
        }
    }
    assert_eq!(
        visible,
        std::collections::BTreeSet::from([
            "factor_mining",
            "factor_combination_search",
            "deep_learning_factor"
        ])
    );
}
