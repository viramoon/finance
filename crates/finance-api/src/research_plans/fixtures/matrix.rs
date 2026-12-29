use super::{fixture, router};
use crate::{
    AppState,
    research_plans::v4::{TASK_TYPES, synthetic_v4_pair},
};
use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use serde_json::{Value, json};
use std::path::Path;
use tower::ServiceExt;

const API: &str = "/api/v1/research/plans";
const EXPIRES: i64 = 4_102_444_800;

fn wrap_doc(spec: &Value) -> String {
    json!({"content": serde_json::to_string_pretty(spec).unwrap()}).to_string()
}

async fn http_call(
    root: &Path,
    suffix: &str,
    payload: Option<String>,
    expected: StatusCode,
) -> Value {
    let app = router(AppState {
        research_root: root.into(),
        data_root: root.join("unused"),
    });
    let uri = format!("{API}{suffix}");
    let req = match payload {
        Some(raw) => Request::post(uri)
            .header("content-type", "application/json")
            .body(Body::from(raw)),
        None => Request::get(uri).body(Body::empty()),
    }
    .unwrap();
    let res = app.oneshot(req).await.unwrap();
    assert_eq!(res.headers()["cache-control"], "private, no-store");
    let status = res.status();
    let parsed: Value =
        serde_json::from_slice(&to_bytes(res.into_body(), 1 << 20).await.unwrap()).unwrap();
    assert_eq!(expected, status, "{parsed}");
    parsed
}

#[tokio::test]
async fn v4_four_task_types_match_python_digests_and_preserve_uri_canonicalization() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();

    let expected_digests = [
        (
            "factor_mining",
            "3708b07eaf30749d18ca3960a7d7dbeaa8caa4bba1defbc1ff408a8b812167bd",
        ),
        (
            "factor_correlation",
            "a7050d56d420ca0475dbe54d21dfbd45de87ad549f1cc77fd44d3ecb4dac5fc7",
        ),
        (
            "deep_learning_factor",
            "1b48f7ad652b7ec5a07a70e4798d8c3ab8017c032181707d3a188f9a14e171fd",
        ),
        (
            "factor_combination_search",
            "5df596aa3b68bc4c03abebfcbe362e0635819491b308d814e4c301fdb84195b5",
        ),
    ];

    assert_eq!(TASK_TYPES.len(), 4);
    for (task, pinned_digest) in expected_digests {
        let (req, expected_preview, _finding) = synthetic_v4_pair(task, EXPIRES).unwrap();
        let req_val = serde_json::to_value(&req).unwrap();
        let doc = wrap_doc(&req_val);

        let http_preview = http_call(root, "/preview", Some(doc.clone()), StatusCode::OK).await;
        let cli_preview = fixture(root, "preview", &doc);
        assert_eq!(http_preview, cli_preview);
        assert_eq!(http_preview["digest"], pinned_digest);
        assert_eq!(http_preview["schema_version"], "research.v4");
        assert_eq!(http_preview["task_type"], task);
        assert_eq!(http_preview["lifecycle_stage"], "draft");
        assert_eq!(http_preview["canonical"], expected_preview.canonical);

        // Passing ObjectRef as canonical fertile:// URI string produces the exact same canonical bytes & digest.
        let mut uri_form = req_val.clone();
        let u = &req.universe_ref;
        uri_form["universe_ref"] = json!(format!(
            "fertile://{}/{}@{}#{}",
            u.kind,
            u.id,
            u.version.key(),
            u.digest
        ));
        if !req.dataset_refs.is_empty() {
            let d = &req.dataset_refs[0];
            uri_form["dataset_refs"][0] = json!(format!(
                "fertile://{}/{}@{}#{}",
                d.kind,
                d.id,
                d.version.key(),
                d.digest
            ));
        }
        if !req.factor_refs.is_empty() {
            let f = &req.factor_refs[0];
            uri_form["factor_refs"][0] = json!(format!(
                "fertile://{}/{}@{}#{}",
                f.kind,
                f.id,
                f.version.key(),
                f.digest
            ));
        }
        let uri_preview =
            http_call(root, "/preview", Some(wrap_doc(&uri_form)), StatusCode::OK).await;
        assert_eq!(uri_preview, http_preview);
    }
    // Preview never creates local files or mutates the registry.
    assert_eq!(std::fs::read_dir(root).unwrap().count(), 0);
}

#[tokio::test]
async fn v4_lifecycle_transitions_controls_and_coexistence_with_v2() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let ok = StatusCode::OK;

    // Register a legacy v2 request first and verify zero extra fields appear on v2 responses.
    let v2_spec = json!({
        "schema": "research.v2",
        "research_id": "legacy-v2-demo",
        "version": 1,
        "template": "daily-ridge-v1",
        "snapshot": "synthetic",
        "seed": 42,
        "train": 60,
        "validation": 30,
        "lookbacks": [2, 5, 10],
        "cost_bps": "5",
        "method": "bayes",
        "trials": 3,
        "batch_size": 2,
        "retries": 2,
        "priority": 3,
        "compute": "cpu",
        "cpu_fallback": false,
        "budget": "bounded",
        "expires_at": EXPIRES
    });
    let v2_saved = http_call(root, "", Some(wrap_doc(&v2_spec)), ok).await;
    assert!(v2_saved.get("lifecycle_stage").is_none());
    assert!(v2_saved["plan"].get("schema_version").is_none());

    // 1. Draft (preview) -> 2. Registered (register)
    let (v4_req, _preview, finding) = synthetic_v4_pair("deep_learning_factor", EXPIRES).unwrap();
    let v4_val = serde_json::to_value(&v4_req).unwrap();
    let preview = http_call(root, "/preview", Some(wrap_doc(&v4_val)), ok).await;
    assert_eq!(preview["lifecycle_stage"], "draft");

    let registered = fixture(root, "register", &wrap_doc(&v4_val));
    assert_eq!(registered["plan"], preview);
    assert_eq!(registered["state"], "active");
    assert_eq!(registered["lifecycle_stage"], "registered");
    let digest = preview["digest"].as_str().unwrap();

    // Conflicting version under same (research_id, version) fails with 409 Conflict.
    let mut conflicting_ver = v4_val.clone();
    conflicting_ver["search_space"]["seed"] = json!(999);
    http_call(
        root,
        "",
        Some(wrap_doc(&conflicting_ver)),
        StatusCode::CONFLICT,
    )
    .await;

    let db = rusqlite::Connection::open(root.join("research-v2/requests.sqlite")).unwrap();

    // 3. Published (queued summary with 0 attempts)
    let published_summary = json!({
        "revision": 0,
        "synced_at": 100,
        "status": "queued",
        "reason": "none",
        "accepted": [],
        "pending": [1, 2, 3],
        "attempts": 0,
        "failures": 0,
        "duplicates": 0,
        "conflicts": 0,
        "sessions": [],
        "permission": "generated",
        "report": "",
        "verdict": "unknown",
        "resource_trend": "unknown",
        "coverage": "ready",
        "paper": "unknown"
    });
    db.execute(
        "INSERT OR REPLACE INTO summaries VALUES(?1, 0, ?2)",
        [digest, &published_summary.to_string()],
    )
    .unwrap();
    let listed = http_call(root, "", None, ok).await;
    let v4_item = listed["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["plan"]["digest"] == digest)
        .unwrap();
    assert_eq!(v4_item["lifecycle_stage"], "published");

    // 4. Claimed (running summary with active GPU worker session)
    let claimed_summary = json!({
        "revision": 0,
        "synced_at": 120,
        "status": "running",
        "reason": "lease",
        "accepted": [1],
        "pending": [2, 3],
        "attempts": 1,
        "failures": 0,
        "duplicates": 0,
        "conflicts": 0,
        "sessions": [{
            "session": "a1b2c3d4e5f6",
            "capability": "gpu",
            "availability": "busy",
            "attempts": 1,
            "accepted": 1
        }],
        "permission": "generated",
        "report": "",
        "verdict": "unknown",
        "resource_trend": "stable",
        "coverage": "ready",
        "paper": "unknown"
    });
    db.execute(
        "INSERT OR REPLACE INTO summaries VALUES(?1, 0, ?2)",
        [digest, &claimed_summary.to_string()],
    )
    .unwrap();
    let v4_claimed = fixture(root, "list", "")["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["plan"]["digest"] == digest)
        .unwrap()
        .clone();
    assert_eq!(v4_claimed["lifecycle_stage"], "claimed");

    // 5. Verified Complete (complete summary with validated MatrixFinding)
    let complete_summary = json!({
        "revision": 0,
        "synced_at": 200,
        "status": "complete",
        "reason": "none",
        "accepted": [1, 2, 3],
        "pending": [],
        "attempts": 3,
        "failures": 0,
        "duplicates": 0,
        "conflicts": 0,
        "sessions": [{
            "session": "a1b2c3d4e5f6",
            "capability": "gpu",
            "availability": "ready",
            "attempts": 3,
            "accepted": 3
        }],
        "permission": "generated",
        "report": "b".repeat(64),
        "verdict": "simulation",
        "resource_trend": "stable",
        "coverage": "ready",
        "paper": "unknown",
        "matrix_finding": finding
    });
    db.execute(
        "INSERT OR REPLACE INTO summaries VALUES(?1, 0, ?2)",
        [digest, &complete_summary.to_string()],
    )
    .unwrap();
    let v4_complete = http_call(root, "", None, ok).await["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["plan"]["digest"] == digest)
        .unwrap()
        .clone();
    assert_eq!(v4_complete["lifecycle_stage"], "verified_complete");
    assert_eq!(
        v4_complete["progress"]["matrix_finding"]["allocated_tier"],
        "L4"
    );

    let mut contradictory = complete_summary.clone();
    contradictory["matrix_finding"]["execution_verification"] = json!("cpu_exact");
    db.execute(
        "INSERT OR REPLACE INTO summaries VALUES(?1, 0, ?2)",
        [digest, &contradictory.to_string()],
    )
    .unwrap();
    let history = http_call(root, "", None, ok).await;
    let entry = history["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["plan"]["digest"] == digest)
        .unwrap();
    assert_eq!(entry["lifecycle_stage"], "registered");
    assert!(entry.get("progress").is_none());

    // Invalid MatrixFinding (e.g. error exceeding abs_tol or CPU allocation on gpu_only) is ignored fail-closed!
    let mut bad_summary = complete_summary.clone();
    bad_summary["matrix_finding"]["max_abs_error"] = json!("0.05");
    db.execute(
        "INSERT OR REPLACE INTO summaries VALUES(?1, 0, ?2)",
        [digest, &bad_summary.to_string()],
    )
    .unwrap();
    let v4_tainted = http_call(root, "", None, ok).await["items"]
        .as_array()
        .unwrap()
        .iter()
        .find(|i| i["plan"]["digest"] == digest)
        .unwrap()
        .clone();
    assert!(v4_tainted.get("progress").is_none());
    assert_eq!(v4_tainted["lifecycle_stage"], "registered");

    // Control lifecycle: pause -> resume -> lower_budget -> priority -> cancel
    let ctrl = |rev: u32, action: &str, val: u32| {
        Some(
            json!({
                "digest": digest,
                "expected_revision": rev,
                "action": action,
                "value": val
            })
            .to_string(),
        )
    };
    let paused = http_call(root, "/control", ctrl(0, "pause", 0), ok).await;
    assert_eq!(paused["state"], "paused");
    let resumed = fixture(root, "control", &ctrl(1, "resume", 0).unwrap());
    assert_eq!(resumed["state"], "active");
    let lowered = http_call(root, "/control", ctrl(2, "lower_budget", 3), ok).await;
    assert_eq!(lowered["attempt_limit"], 3);
    let reprioritized = http_call(root, "/control", ctrl(3, "priority", 2), ok).await;
    assert_eq!(reprioritized["priority"], 2);
    let cancelled = http_call(root, "/control", ctrl(4, "cancel", 0), ok).await;
    assert_eq!(cancelled["state"], "cancelled");
    http_call(root, "/control", ctrl(5, "resume", 0), StatusCode::CONFLICT).await;
}

#[tokio::test]
async fn v4_rejects_five_negative_cases_floats_leaks_and_unsafe_models() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let unprocessable = StatusCode::UNPROCESSABLE_ENTITY;

    let (base_req, _, _) = synthetic_v4_pair("factor_correlation", EXPIRES).unwrap();
    let base = serde_json::to_value(&base_req).unwrap();

    // Negative Case 1: Self-authorizing / unauthorized embedded grant field in request payload.
    let mut self_auth = base.clone();
    self_auth["grant"] = json!({"allow_holdout": true, "max_compute_units": "99999"});
    http_call(root, "/preview", Some(wrap_doc(&self_auth)), unprocessable).await;

    // Negative Case 2: Invalid/unpermitted execution venue or unsafe pickle weights target.
    let mut unsafe_venue = base.clone();
    unsafe_venue["execution_venue"] = json!("untrusted_remote_colab");
    http_call(
        root,
        "/preview",
        Some(wrap_doc(&unsafe_venue)),
        unprocessable,
    )
    .await;

    let (dl_req, _, _) = synthetic_v4_pair("deep_learning_factor", EXPIRES).unwrap();
    let mut unsafe_dl = serde_json::to_value(&dl_req).unwrap();
    unsafe_dl["search_space"]["weights_format"] = json!("torch.pkl");
    http_call(root, "/preview", Some(wrap_doc(&unsafe_dl)), unprocessable).await;

    // Negative Case 3: Expired plan.
    let mut expired = base.clone();
    expired["budget"]["expires_at"] = json!(1_700_000_000);
    expired["as_of_ns"] = json!("1600000000000000000");
    expired["windows"]["train"]["start_ns"] = json!("1580000000000000000");
    expired["windows"]["train"]["end_ns"] = json!("1590000000000000000");
    expired["windows"]["validation"]["start_ns"] = json!("1591000000000000000");
    expired["windows"]["validation"]["end_ns"] = json!("1595000000000000000");
    http_call(root, "/preview", Some(wrap_doc(&expired)), unprocessable).await;

    // Negative Case 4: ObjectRef version/digest conflict & mutable "latest" version alias.
    let mut ref_conflict = base.clone();
    let mut altered_ref = ref_conflict["factor_refs"][0].clone();
    altered_ref["digest"] = json!(format!("sha256:{}", "f".repeat(64)));
    ref_conflict["factor_refs"]
        .as_array_mut()
        .unwrap()
        .push(altered_ref);
    http_call(
        root,
        "/preview",
        Some(wrap_doc(&ref_conflict)),
        unprocessable,
    )
    .await;

    let mut mutable_latest = base.clone();
    mutable_latest["factor_refs"][0]["version"] = json!("latest");
    http_call(
        root,
        "/preview",
        Some(wrap_doc(&mutable_latest)),
        unprocessable,
    )
    .await;

    // Negative Case 5: Holdout leak attempt, missing inputs, and cross-window purge/embargo leakage.
    let mut holdout_leak = base.clone();
    holdout_leak["factor_refs"][0]["id"] = json!("synthetic/holdout/rev_5d");
    http_call(
        root,
        "/preview",
        Some(wrap_doc(&holdout_leak)),
        unprocessable,
    )
    .await;

    let mut missing_inputs = base.clone();
    missing_inputs["factor_refs"] = json!([]);
    http_call(
        root,
        "/preview",
        Some(wrap_doc(&missing_inputs)),
        unprocessable,
    )
    .await;

    let (mining_req, _, _) = synthetic_v4_pair("factor_mining", EXPIRES).unwrap();
    let mut window_leak = serde_json::to_value(&mining_req).unwrap();
    window_leak["windows"]["purge_bars"] = json!(2); // < label_horizon_bars (5)
    http_call(
        root,
        "/preview",
        Some(wrap_doc(&window_leak)),
        unprocessable,
    )
    .await;

    // Precision & safety guards: float literal, duplicate JSON key, cpu_fallback on gpu_only, single-asset rank_ic.
    let mut float_cost = base.clone();
    float_cost["cost_model"]["commission_bps"] = json!(1.5);
    http_call(root, "/preview", Some(wrap_doc(&float_cost)), unprocessable).await;

    let dup_content = base
        .to_string()
        .replacen('{', r#"{"schema":"research.v4","#, 1);
    http_call(
        root,
        "/preview",
        Some(json!({"content": dup_content}).to_string()),
        unprocessable,
    )
    .await;

    let mut bad_fallback = serde_json::to_value(&dl_req).unwrap();
    bad_fallback["cpu_fallback"] = json!(true); // dl_req is gpu_only
    http_call(
        root,
        "/preview",
        Some(wrap_doc(&bad_fallback)),
        unprocessable,
    )
    .await;

    let mut single_asset_ic = serde_json::to_value(&mining_req).unwrap();
    single_asset_ic["matrix_mode"]["tensor_shape"] = json!([160, 1, 8]);
    single_asset_ic["matrix_mode"]["block_shape"] = json!([40, 8]);
    single_asset_ic["gpu_policy"]["min_block_shape"] = json!([40, 8]);
    http_call(
        root,
        "/preview",
        Some(wrap_doc(&single_asset_ic)),
        unprocessable,
    )
    .await;
}

#[tokio::test]
async fn mixed_v4_registry_accepts_python_version_and_decimal_boundaries() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let (req, _, _) = synthetic_v4_pair("factor_mining", EXPIRES).unwrap();
    let cases: Vec<(String, String, bool)> = serde_json::from_str(include_str!(
        "../../../../../tests/research_v4_readback.json"
    ))
    .unwrap();
    let mut saved = Vec::new();
    for (index, (version, threshold, valid)) in cases.iter().enumerate() {
        let mut raw = serde_json::to_value(&req).unwrap();
        raw["version"] = json!(index + 1);
        raw["universe_ref"]["version"] = json!(version);
        raw["objective"]["min_accept_threshold"] = json!(threshold);
        if *valid {
            let entry = fixture(root, "register", &wrap_doc(&raw));
            assert_eq!(
                serde_json::from_str::<Value>(entry["plan"]["canonical"].as_str().unwrap())
                    .unwrap(),
                raw
            );
            saved.push(entry);
        } else {
            assert!(crate::research_plans::v4::compile(&raw.to_string()).is_err());
        }
    }
    // A versioned extension unknown to this reader cannot hide compatible rows.
    use sha2::{Digest, Sha256};
    let db = rusqlite::Connection::open(root.join("research-v2/requests.sqlite")).unwrap();
    let mut unsupported = serde_json::to_value(&req).unwrap();
    unsupported["version"] = json!(99);
    unsupported["extension"] = json!("unknown");
    let body = unsupported.to_string();
    let digest = format!("{:x}", Sha256::digest(body.as_bytes()));
    db.execute(
        "INSERT INTO requests VALUES(?1, ?2, 99, ?3, 0)",
        [&digest, &req.research_id, &body],
    )
    .unwrap();
    let result = http_call(root, "", None, StatusCode::OK).await;
    let items = result["items"].as_array().unwrap();
    assert_eq!(items.len(), saved.len());
    assert!(saved.iter().all(|entry| items.contains(entry)));
}
