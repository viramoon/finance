use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use finance_api::{AppState, router};
use serde_json::{Value, json};
use std::{
    io::Write,
    path::Path,
    process::{Command, Stdio},
};
use tower::ServiceExt;

const API: &str = "/api/v1/research/plans";
fn mock() -> Value {
    json!({"schema":"research.v2","research_id":"demo","version":1,
        "template":"daily-ridge-v1","snapshot":"synthetic","seed":42,
        "train":60,"validation":30,"lookbacks":[2,5,10],"cost_bps":"5",
        "method":"bayes","trials":3,"batch_size":2,"retries":2,"priority":3,
        "compute":"cpu","cpu_fallback":false,"budget":"bounded","expires_at":4102444800_u64})
}
fn body(spec: &Value) -> String {
    json!({"content":serde_json::to_string_pretty(spec).unwrap()}).to_string()
}
async fn call(root: &Path, method: &str, raw: Option<String>, status: StatusCode) -> Value {
    let app = router(AppState {
        research_root: root.into(),
        data_root: root.join("unused"),
    });
    let route = format!("{API}{method}");
    let req = match raw {
        Some(s) => Request::post(route)
            .header("content-type", "application/json")
            .body(Body::from(s)),
        None => Request::get(route).body(Body::empty()),
    }
    .unwrap();
    let res = app.oneshot(req).await.unwrap();
    assert_eq!(res.headers()["cache-control"], "private, no-store");
    let code = res.status();
    let json: Value =
        serde_json::from_slice(&to_bytes(res.into_body(), 1 << 20).await.unwrap()).unwrap();
    assert_eq!(status, code, "{json}");
    json
}
fn cli(root: &Path, op: &str, bytes: &str) -> Value {
    let mut p = Command::new(env!("CARGO_BIN_EXE_finance-api"))
        .args(["research", op])
        .arg(root)
        .stdin(Stdio::piped())
        .stdout(Stdio::piped())
        .spawn()
        .unwrap();
    p.stdin.take().unwrap().write_all(bytes.as_bytes()).unwrap();
    let output = p.wait_with_output().unwrap();
    assert!(output.status.success());
    serde_json::from_slice(&output.stdout).unwrap()
}

#[tokio::test]
async fn cli_and_http_bind_identical_content_and_audit_controls() {
    let d = tempfile::tempdir().unwrap();
    let root = d.path();
    let request = body(&mock());
    let ok = StatusCode::OK;
    let conflict = StatusCode::CONFLICT;
    let preview = call(root, "/preview", Some(request.clone()), ok).await;
    assert_eq!(preview, cli(root, "preview", &request));
    assert_eq!(preview["canonical"], mock().to_string());
    assert_eq!(preview["rounds"], 2);
    assert_eq!(call(root, "", None, ok).await, json!({"items":[]}));
    assert_eq!(std::fs::read_dir(root).unwrap().count(), 0);
    let saved = cli(root, "register", &request);
    assert_eq!(saved["plan"], preview);
    assert_eq!(
        call(
            root,
            "",
            Some(json!({"content":mock().to_string()}).to_string()),
            ok
        )
        .await,
        saved
    );
    let mut changed = mock();
    changed["seed"] = json!(10);
    call(root, "", Some(body(&changed)), conflict).await;
    let act = |revision: u32, action: &str, value: u32| {
        Some(json!({"digest":preview["digest"],"expected_revision":revision,"action":action,"value":value}).to_string())
    };
    let post = "/control";
    let paused = call(root, post, act(0, "pause", 0), ok).await;
    assert_eq!(paused["state"], "paused");
    assert_eq!(call(root, post, act(0, "pause", 0), ok).await, paused);
    call(root, post, act(0, "resume", 0), conflict).await;
    call(root, post, act(2, "priority", 1), conflict).await;
    call(root, post, act(1, "lower_budget", 7), conflict).await;
    let limited = call(root, post, act(1, "lower_budget", 4), ok).await;
    assert_eq!(limited["attempt_limit"], 4);
    call(root, post, act(2, "lower_budget", 5), conflict).await;
    call(root, post, act(2, "priority", 1), ok).await;
    let resumed = cli(root, "control", &act(3, "resume", 0).unwrap());
    assert_eq!(resumed["priority"], 1);
    let cancelled = call(root, post, act(4, "cancel", 0), ok).await;
    call(root, post, act(5, "resume", 0), conflict).await;
    assert_eq!(cancelled["actions"].as_array().unwrap().len(), 5);
    assert_eq!(cli(root, "list", ""), json!({"items":[cancelled]}));
    assert!(!root.join("unused").exists());
}

#[tokio::test]
async fn refuses_ambiguous_or_privileged_input_and_unsafe_storage() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    for (key, value) in [
        ("extra", json!("invalid")),
        ("expires_at", json!(1)),
        ("compute", json!("custom")),
        ("trials", json!(true)),
        ("cost_bps", json!(1.25)),
        ("retries", json!(10)),
        ("lookbacks", json!([2, 2])),
        ("cpu_fallback", json!(true)),
        ("seed", json!(-1)),
        ("schema", json!("unknown")),
        ("research_id", json!("../bad")),
    ] {
        let mut doc = mock();
        doc[key] = value;
        call(root, "", Some(body(&doc)), StatusCode::UNPROCESSABLE_ENTITY).await;
    }
    let duplicate = mock().to_string().replacen('{', "{\"seed\":42,", 1);
    for bad in [
        json!({"content":duplicate}).to_string(),
        json!([mock().to_string()]).to_string(),
        body(&mock()).replacen('{', "{\"content\":\"x\",", 1),
    ] {
        call(
            root,
            "/preview",
            Some(bad),
            StatusCode::UNPROCESSABLE_ENTITY,
        )
        .await;
    }
    let other = tempfile::tempdir().unwrap();
    std::os::unix::fs::symlink(other.path(), root.join("research-v2")).unwrap();
    call(
        root,
        "",
        Some(body(&mock())),
        StatusCode::SERVICE_UNAVAILABLE,
    )
    .await;
    assert_eq!(std::fs::read_dir(other.path()).unwrap().count(), 0);
}

#[tokio::test]
async fn racing_changes_use_one_revision_and_ignore_tainted_summaries() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let entry = cli(root, "register", &body(&mock()));
    let digest = entry["plan"]["digest"].as_str().unwrap();
    let db = rusqlite::Connection::open(root.join("research-v2/requests.sqlite")).unwrap();
    db.execute(
        "INSERT INTO summaries VALUES(?1,0,?2)",
        [digest, "{\"secret\":\"redacted\"}"],
    )
    .unwrap();
    assert_eq!(cli(root, "list", "")["items"][0], entry);
    let command =
        json!({"digest":digest,"expected_revision":0,"action":"pause","value":0}).to_string();
    let first = call(root, "/control", Some(command.clone()), StatusCode::OK);
    let second = call(root, "/control", Some(command), StatusCode::OK);
    let (a, b) = tokio::join!(first, second);
    assert_eq!(a, b);
    assert_eq!(a["revision"], 1);
}

#[test]
fn only_coherent_simulation_evidence_can_accompany_synthetic_history() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let entry = cli(root, "register", &body(&mock()));
    let digest = entry["plan"]["digest"].as_str().unwrap();
    let db = rusqlite::Connection::open(root.join("research-v2/requests.sqlite")).unwrap();
    let evidence = json!({"revision":0,"status":"complete","reason":"none","synced_at":1,
       "accepted":[2,5,10],"pending":[],"attempts":4,"failures":0,"duplicates":0,
       "conflicts":0,"sessions":[],"permission":"generated","report":"a".repeat(64),"verdict":"simulation",
       "resource_trend":"unknown","paper":"unknown","coverage":"unknown",
       "finding":{"chosen_lag":2,"at_boundary":true,"tied":1,"rank_ic":null,
         "net_return":"0.04","benchmark":"0.01","drawdown":"-0.1","turnover":"3"}});
    let read = |summary: &Value| {
        db.execute(
            "INSERT OR REPLACE INTO summaries VALUES(?1,0,?2)",
            [digest, &summary.to_string()],
        )
        .unwrap();
        cli(root, "list", "")["items"][0].clone()
    };
    assert_eq!(read(&evidence)["progress"], evidence);
    check_final_after_stop(&mock(), evidence.clone());
    for (key, value) in [
        ("at_boundary", json!(false)),
        ("rank_ic", json!("1.0000000000000000000000000000000001")),
        ("rank_ic", json!("-11E-1")),
        ("drawdown", json!("1E-20")),
        ("drawdown", json!("-2")),
        ("turnover", json!("-1E-33")),
        ("net_return", json!("-11E-1")),
        ("benchmark", json!("-20")),
    ] {
        let mut invalid = evidence.clone();
        invalid["finding"][key] = value;
        assert_eq!(read(&invalid), entry);
    }
    let mut precise = evidence.clone();
    precise["finding"]["rank_ic"] = json!("9.999999999999999999999999999999999E-1");
    precise["finding"]["drawdown"] = json!("-0E-20");
    assert_eq!(read(&precise)["progress"], precise);
    for (key, value) in [
        ("verdict", json!("supported")),
        ("verdict", json!("inconclusive")),
        ("attempts", json!(0)),
        ("finding", Value::Null),
        ("report", json!("")),
        ("status", json!("running")),
        ("pending", json!([5])),
        ("failures", json!(2)),
    ] {
        let mut invalid = evidence.clone();
        invalid[key] = value;
        assert_eq!(read(&invalid), entry);
    }
}

// A pause or zero budget can retain verified evidence. Updating both revision
// numbers must never carry it across a terminal cancellation.
fn check_final_after_stop(request: &Value, progress: Value) {
    for action in ["pause", "lower_budget"] {
        check_final_then_cancel(request, progress.clone(), action);
    }
}

fn check_final_then_cancel(request: &Value, mut progress: Value, action: &str) {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let entry = cli(root, "register", &body(request));
    let digest = entry["plan"]["digest"].as_str().unwrap();
    let db = rusqlite::Connection::open(root.join("research-v2/requests.sqlite")).unwrap();
    let control = |revision: u32, action: &str| {
        let command =
            json!({"digest":digest,"expected_revision":revision,"action":action,"value":0});
        cli(root, "control", &command.to_string())
    };
    let inject = |revision: u32, summary: &mut Value| {
        summary["revision"] = json!(revision);
        db.execute(
            "INSERT OR REPLACE INTO summaries VALUES(?1,?2,?3)",
            (digest, revision, summary.to_string()),
        )
        .unwrap();
    };
    let mut limited = control(0, action);
    inject(1, &mut progress);
    limited["progress"] = progress.clone();
    assert_eq!(cli(root, "list", "")["items"][0], limited);
    let stopped = control(1, "cancel");
    inject(2, &mut progress);
    assert_eq!(cli(root, "list", "")["items"][0], stopped);
    assert_eq!(cli(root, "register", &body(request)), stopped);
    assert_eq!(control(1, "cancel"), stopped);
    let stored: String = db
        .query_row("SELECT snapshot FROM summaries", [], |row| row.get(0))
        .unwrap();
    assert_eq!(stored, progress.to_string());
}

#[tokio::test]
async fn inconsistent_progress_is_local_and_cannot_block_stop_or_hide_diagnostics() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let entry = cli(root, "register", &body(&mock()));
    let other = cli(root, "register", &body(&evidence()));
    let digest = entry["plan"]["digest"].as_str().unwrap();
    let db = rusqlite::Connection::open(root.join("research-v2/requests.sqlite")).unwrap();
    let assert_projection = |current: &Value, mut summary: Value, visible: bool| {
        let revision = current["revision"].as_i64().unwrap();
        summary["revision"] = json!(revision);
        db.execute(
            "INSERT OR REPLACE INTO summaries VALUES(?1,?2,?3)",
            (digest, revision, summary.to_string()),
        )
        .unwrap();
        let mut expected = current.clone();
        if visible {
            expected["progress"] = summary;
        }
        let items = cli(root, "list", "");
        let items = items["items"].as_array().unwrap();
        assert_eq!(items.len(), 2);
        assert!(items.contains(&other));
        assert!(items.contains(&expected), "{items:?}");
    };
    let diagnostic = |status: &str, reason: &str| {
        json!({"status":status,"reason":reason,"synced_at":1,
            "accepted":[],"pending":[],"attempts":2,"failures":1,"duplicates":0,
            "conflicts":u32::from(reason == "conflict"),"sessions":[],"permission":"unknown",
            "report":"","verdict":"unknown","resource_trend":"unknown","paper":"unknown","coverage":"unknown"})
    };
    let check = |current: &Value, status: &str, reason: &str, visible: bool| {
        assert_projection(current, diagnostic(status, reason), visible)
    };
    let action = |revision: u32, action: &str| {
        Some(
            json!({"digest":digest,"expected_revision":revision,"action":action,"value":0})
                .to_string(),
        )
    };
    check(&entry, "blocked", "budget", true);
    check(&entry, "queued", "none", true);
    check(&entry, "running", "lease", true);
    check(&entry, "paused", "paused", false);
    check(&entry, "cancelled", "cancelled", false);
    let limited = call(root, "/control", action(0, "lower_budget"), StatusCode::OK).await;
    assert_eq!(limited["attempt_limit"], 0);
    check(&limited, "queued", "none", false);
    check(&limited, "running", "none", false);
    check(&limited, "running", "lease", false);
    check(&limited, "blocked", "budget", true);
    check(&limited, "review", "unverified", true);
    let paused = call(root, "/control", action(1, "pause"), StatusCode::OK).await;
    check(&paused, "paused", "paused", true);
    check(&paused, "expired", "expired", true);
    check(&paused, "review", "unverified", true);
    check(&paused, "review", "divergence", true);
    check(&paused, "running", "lease", false);
    let stopped = call(root, "/control", action(2, "cancel"), StatusCode::OK).await;
    check(&stopped, "cancelled", "cancelled", true);
    check(&stopped, "review", "conflict", true);
    check(&stopped, "blocked", "permission", true);
    check(&stopped, "cancelled", "none", false);
    check(&stopped, "expired", "expired", false);
    for (key, value) in [
        ("accepted", json!([2])),
        ("pending", json!([2])),
        ("duplicates", json!(1)),
        ("conflicts", json!(1)),
    ] {
        let mut mixed = diagnostic("cancelled", "cancelled");
        mixed[key] = value;
        assert_projection(&stopped, mixed, false);
    }
    check(&stopped, "running", "lease", false);
    assert_eq!(
        call(root, "", None, StatusCode::OK).await,
        cli(root, "list", "")
    );
}

#[tokio::test]
async fn invalid_utf8_in_one_projection_cannot_block_list_retry_or_cancel() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let request = body(&mock());
    let entry = cli(root, "register", &request);
    let other = cli(root, "register", &body(&evidence()));
    let digest = entry["plan"]["digest"].as_str().unwrap();
    let db = rusqlite::Connection::open(root.join("research-v2/requests.sqlite")).unwrap();
    let pause = json!({"digest":digest,"expected_revision":0,"action":"pause","value":0});
    let paused = cli(root, "control", &pause.to_string());
    db.execute(
        "INSERT INTO summaries VALUES(?1,1,CAST(X'FF' AS TEXT))",
        [digest],
    )
    .unwrap();
    let list = call(root, "", None, StatusCode::OK).await;
    assert_eq!(list, cli(root, "list", ""));
    let items = list["items"].as_array().unwrap();
    assert_eq!(items.len(), 2);
    assert!(items.contains(&paused) && items.contains(&other));
    assert_eq!(cli(root, "register", &request), paused);
    assert_eq!(cli(root, "control", &pause.to_string()), paused);
    let cancel = json!({"digest":digest,"expected_revision":1,"action":"cancel","value":0});
    let result = call(root, "/control", Some(cancel.to_string()), StatusCode::OK).await;
    assert_eq!(result["state"], "cancelled");
    let stored: String = db
        .query_row("SELECT hex(snapshot) FROM summaries", [], |row| row.get(0))
        .unwrap();
    assert_eq!(stored, "FF");
    db.execute_batch("DROP TABLE summaries").unwrap();
    call(root, "", None, StatusCode::SERVICE_UNAVAILABLE).await;
}

fn evidence() -> Value {
    // Same simulation and expected digest as the Python, Web and UI fixtures.
    json!({"as_of_ns":"1704067200000000000","baseline":"matched-direction-v1",
        "batch_size":2,"budget":"bounded",
        "card_digest":"c758fe7bc3901712ad5f1381f1674f4880ec749767c254b6069587fdbf35c619",
        "category":"macro","compute":"cpu","cost_bps":"5","cpu_fallback":false,
        "expires_at":4102444800_u64,"instrument":"SYN","latency_ns":"1",
        "lookbacks":[2,3,5],"method":"grid","priority":1,"research_id":"simulation",
        "retries":2,"schema":"research.v3","seed":42,"snapshot":"synthetic",
        "source_id":"example","template":"event-surprise-v1","timezone":"UTC",
        "train":12,"trials":3,"validation":10,"verification":"verified","version":1,
        "visibility":"public","window_ns":"1800000000000"})
}

#[test]
fn blocked_events_report_only_bounded_and_reconciled_gaps() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let entry = cli(root, "register", &body(&evidence()));
    let digest = entry["plan"]["digest"].as_str().unwrap();
    let db = rusqlite::Connection::open(root.join("research-v2/requests.sqlite")).unwrap();
    let mut summary = json!({"revision":0,"status":"blocked","reason":"no_score","synced_at":1,
       "accepted":[2,3,5],"pending":[],"attempts":4,"failures":0,"duplicates":0,
       "conflicts":0,"sessions":[],"permission":"generated","report":"","verdict":"unknown",
       "resource_trend":"unknown","paper":"unknown","coverage":"unknown",
       "event_gaps":{"phase":"holdout","evaluated":0,"excluded":8,
         "exclusions":{"missing_partition":7,"unsettled":1}}});
    let read = |value: &Value| {
        db.execute(
            "INSERT OR REPLACE INTO summaries VALUES(?1,0,?2)",
            [digest, &value.to_string()],
        )
        .unwrap();
        cli(root, "list", "")["items"][0].clone()
    };
    assert_eq!(read(&summary)["progress"], summary);
    check_final_after_stop(&evidence(), summary.clone());
    for (key, value) in [
        ("phase", json!("unexpected")),
        ("excluded", json!(7)),
        ("evaluated", json!(1)),
        ("exclusions", json!({"text":8})),
        ("exclusions", json!({"missing_partition":8,"unsettled":0})),
    ] {
        let mut invalid = summary.clone();
        invalid["event_gaps"][key] = value;
        assert_eq!(read(&invalid), entry);
    }
    for (key, value) in [
        ("permission", json!("unknown")),
        ("report", json!("a".repeat(64))),
        ("attempts", json!(3)),
        ("status", json!("complete")),
        ("reason", json!("permission")),
        ("event_gaps", Value::Null),
    ] {
        let mut invalid = summary.clone();
        invalid[key] = value;
        assert_eq!(read(&invalid), entry);
    }
    summary["attempts"] = json!(3);
    summary["event_gaps"]["phase"] = json!("validation");
    summary["event_gaps"]["evaluated"] = json!(1);
    assert_eq!(read(&summary)["progress"], summary);
    summary["event_gaps"]["evaluated"] = json!(2);
    assert_eq!(read(&summary), entry);
}

#[test]
fn event_completion_requires_a_surviving_observation_even_when_no_window_fits() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let entry = cli(root, "register", &body(&evidence()));
    let digest = entry["plan"]["digest"].as_str().unwrap();
    let db = rusqlite::Connection::open(root.join("research-v2/requests.sqlite")).unwrap();
    let read = |value: &Value| {
        db.execute(
            "INSERT OR REPLACE INTO summaries VALUES(?1,0,?2)",
            [digest, &value.to_string()],
        )
        .unwrap();
        cli(root, "list", "")["items"][0].clone()
    };
    let mut summary = json!({"revision":0,"status":"complete","reason":"none","synced_at":1,
        "accepted":[2,3,5],"pending":[],"attempts":4,"failures":0,"duplicates":0,
        "conflicts":0,"sessions":[],"permission":"generated","report":"a".repeat(64),
        "verdict":"simulation","resource_trend":"unknown","paper":"unknown","coverage":"unknown",
        "event_finding":{"chosen_lag":2,"at_boundary":true,"tied":1,
            "evaluated":1,"excluded":7,"exclusions":{"missing_partition":7},
            "overlapping":0,"joint_misses":0,"hit_rate":"1","baseline_rate":"0",
            "brier":null,"baseline_brier":null,"score":null,"mean_net_return":"0.002",
            "source_sha256":"b".repeat(64),"development_sha256":"c".repeat(64),
            "holdout_sha256":"d".repeat(64),"code_sha256":"e".repeat(64),"checkpoint":"f".repeat(64)}
    });
    assert_eq!(read(&summary)["progress"], summary);
    check_final_after_stop(&evidence(), summary.clone());
    for (key, value) in [
        ("hit_rate", Value::Null),
        ("hit_rate", json!("0.5")),
        ("baseline_rate", json!("0.5")),
        ("joint_misses", json!(1)),
        ("hit_rate", json!("1E-99999")),
        ("baseline_rate", Value::Null),
        ("mean_net_return", Value::Null),
        ("score", json!("1")),
        ("baseline_brier", json!("0")),
    ] {
        let mut invalid = summary.clone();
        invalid["event_finding"][key] = value;
        assert_eq!(read(&invalid), entry);
    }
    let mut thirds = summary.clone();
    let paired = &mut thirds["event_finding"];
    paired["evaluated"] = json!(3);
    paired["hit_rate"] = json!("0.3333333333333333333333333333333333");
    paired["baseline_rate"] = json!("0.6666666666666666666666666666666667");
    paired["score"] = json!("-0.5");
    assert_eq!(read(&thirds)["progress"], thirds);
    thirds["event_finding"]["joint_misses"] = json!(1);
    assert_eq!(read(&thirds)["progress"], thirds);
    thirds["event_finding"]["joint_misses"] = json!(2);
    assert_eq!(read(&thirds), entry);
    thirds["event_finding"]["baseline_rate"] = json!("0");
    thirds["event_finding"]["score"] = json!("0.5");
    assert_eq!(read(&thirds)["progress"], thirds);
    thirds["event_finding"]["joint_misses"] = json!(1);
    assert_eq!(read(&thirds), entry);
    thirds["event_finding"]["joint_misses"] = json!(2);
    thirds["event_finding"]["hit_rate"] = json!("0.3333333333333333333333333333333334");
    assert_eq!(read(&thirds), entry);

    let real = summary.clone();
    let finding = &mut summary["event_finding"];
    finding["evaluated"] = json!(0);
    finding["excluded"] = json!(8);
    finding["exclusions"] = json!({"missing_partition":8});
    for key in ["hit_rate", "baseline_rate", "mean_net_return"] {
        finding[key] = Value::Null;
    }
    assert_eq!(read(&summary), entry);
    summary["event_gaps"] = json!({"phase":"holdout","evaluated":0,"excluded":8,
        "exclusions":{"missing_partition":8}});
    assert_eq!(read(&summary), entry);

    // Real reports can refute a hypothesis, never approve it.
    let mut request = evidence();
    request["snapshot"] = json!("6".repeat(64));
    request["research_id"] = json!("private-example");
    let other = cli(root, "register", &body(&request));
    let key = other["plan"]["digest"].as_str().unwrap();
    let mut recorded = real;
    recorded["permission"] = json!("report_approved");
    for (n, hits, baseline, misses, score, net, rejected) in [
        (1, "1", "0", 0, Value::Null, "1E-33", false),
        // Keep the full decimal34 coefficient and exponent when deciding
        // whether a non-simulation receipt agrees with its verdict.
        (
            8,
            "1",
            "0",
            0,
            json!("1"),
            "1.000000000000000001000000000000000E-38",
            false,
        ),
        (
            8,
            "1",
            "0",
            0,
            json!("1"),
            "1.010101010101009998979695949392929E-54",
            false,
        ),
        (
            1,
            "0",
            "0",
            1,
            Value::Null,
            "-1.010101010101010100999897969594939E-40",
            true,
        ),
        (
            1,
            "0",
            "0",
            1,
            Value::Null,
            "-1.010101010101010203040506070809111E-54",
            true,
        ),
        (1, "0", "0", 1, Value::Null, "0E-16", true),
        (1, "0", "0", 1, Value::Null, "-0.001", true),
        (1, "0", "0", 1, Value::Null, "-0E-20", true),
        (2, "1", "1", 0, json!("0"), "0.01", true),
        (2, "0.5", "1", 0, json!("-0.5"), "0.01", true),
        (2, "1", "0", 0, json!("1"), "0.01", false),
    ] {
        recorded["event_finding"]["evaluated"] = json!(n);
        recorded["event_finding"]["hit_rate"] = json!(hits);
        recorded["event_finding"]["baseline_rate"] = json!(baseline);
        recorded["event_finding"]["joint_misses"] = json!(misses);
        recorded["event_finding"]["mean_net_return"] = json!(net);
        recorded["event_finding"]["score"] = score;
        for verdict in ["rejected", "inconclusive"] {
            recorded["verdict"] = json!(verdict);
            db.execute(
                "INSERT OR REPLACE INTO summaries VALUES(?1,0,?2)",
                [key, &recorded.to_string()],
            )
            .unwrap();
            let items = cli(root, "list", "");
            let current = items["items"]
                .as_array()
                .unwrap()
                .iter()
                .find(|e| e["plan"]["digest"] == key)
                .unwrap();
            if (verdict == "rejected") == rejected {
                assert_eq!(current["progress"], recorded);
            } else {
                assert_eq!(current, &other);
            }
        }
    }
}

#[tokio::test]
async fn evidence_binds_every_dimension_without_migrating_old_daily_plans() {
    let d = tempfile::tempdir().unwrap();
    let root = d.path();
    let ok = StatusCode::OK;
    let e = evidence();
    let preview = call(root, "/preview", Some(body(&e)), ok).await;
    assert_eq!(preview, cli(root, "preview", &body(&e)));
    assert_eq!(
        preview["digest"],
        "6be7a11f06a10a6b68b02c491955e67132c989d2d5d78a77f6ba2e3e1cca4f28"
    );
    assert_eq!(preview["canonical"], e.to_string());
    assert_eq!(call(root, "", Some(body(&e)), ok).await["plan"], preview);
    assert_eq!(cli(root, "register", &body(&e))["plan"], preview);
    let mut newer = e.clone();
    newer["as_of_ns"] = json!("1704067200000000001");
    assert_ne!(
        call(root, "/preview", Some(body(&newer)), ok).await["digest"],
        preview["digest"]
    );
    call(root, "", Some(body(&newer)), StatusCode::CONFLICT).await;
    call(root, "", Some(body(&mock())), ok).await;
    assert_eq!(cli(root, "list", "")["items"].as_array().unwrap().len(), 2);
    for (template, category) in [
        ("event-surprise-v1", "earnings"),
        ("decision-window-v1", "macro"),
        ("news-window-v1", "news"),
        ("prediction-audit-v1", "prediction"),
        ("drawdown-audit-v1", "drawdown"),
        ("expiry-pricing-v1", "expiry"),
        ("intraday-direction-v1", "intraday"),
    ] {
        let mut spec = e.clone();
        spec["template"] = json!(template);
        spec["category"] = json!(category);
        call(root, "/preview", Some(body(&spec)), ok).await;
    }
}

#[tokio::test]
async fn evidence_refuses_ambiguous_dates_permissions_and_unknown_keys() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let bad = StatusCode::UNPROCESSABLE_ENTITY;
    let e = evidence();
    for (k, v) in [
        ("schema", json!("research.v2")),
        ("category", json!("intraday")),
        ("timezone", json!("America/New_York")),
        ("as_of_ns", json!("1704067200.000000001")),
        ("latency_ns", json!(1)),
        ("latency_ns", json!("-1")),
        ("source_id", json!("../demo")),
        ("source_id", json!("a非")),
        ("instrument", json!("x")),
        ("window_ns", json!("0")),
        ("window_ns", json!("01")),
        ("window_ns", json!("9".repeat(4096))),
        ("grant", json!(true)),
        ("visibility", json!("live")),
        ("verification", json!("historical")),
        ("compute", json!("gpu_only")),
        ("model", json!("other")),
        ("card_digest", Value::Null),
        ("as_of_ns", json!("9223372036854775808")),
        ("cost_bps", json!("0.00000000000000001")),
        ("budget", json!("unlimited")),
        ("trials", json!(4)),
    ] {
        let mut request = e.clone();
        request[k] = v;
        call(root, "/preview", Some(body(&request)), bad).await;
    }
    let mut daily = mock();
    daily["visibility"] = Value::Null;
    call(root, "/preview", Some(body(&daily)), bad).await;
    let twice = e.to_string().replacen('{', r#"{"visibility":"public","#, 1);
    call(root, "", Some(json!({"content":twice}).to_string()), bad).await;
    assert_eq!(std::fs::read_dir(root).unwrap().count(), 0);
}
