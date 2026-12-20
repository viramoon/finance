use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode},
};
use finance_api::{
    ApiDoc, AppState,
    paper_strategies::{self, LibraryError},
    router,
    strategy_bundle::{InputFormat, compile_paper},
};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::{
    fs,
    os::unix::fs::{PermissionsExt, symlink},
    path::Path,
    sync::Barrier,
};
use tower::ServiceExt;
use utoipa::OpenApi;

const API: &str = "/api/v1/paper-strategies";
const VERSION: &str = "/api/v1/paper-strategies/test.minute/versions/1.0.0";

// Deliberately small, synthetic boundary case, not a deployment recipe.
fn source() -> Value {
    json!({
        "apiVersion":"fertile.finance/paper-strategy/v1", "kind":"PaperStrategy",
        "metadata":{"id":"test.minute","version":"1.0.0","title":"合成测试"},
        "spec":{
            "instrument_id":"TEST.ARCA","asset":"etf",
            "factors":{"a":{"use":"efficiency_bps","bars":2}},
            "sleeves":[{"id":"leg","shares":2,
                "entry":{"at_least":1,"rules":[{"factor":"a","op":"cross_up","threshold":"0.00000001"}]},
                "exit":{"at_least":1,"rules":[{"factor":"a","op":"lt","threshold":"0"}]},
                "stop_bps":5,"trail_bps":10,"take_bps":25,"max_hold_bars":4,"cooldown_bars":1}],
            "risk":{"max_shares":1,"max_position_usd":"12.30","min_volume":"0.1","max_range_bps":10,
                "max_gap_bps":10,"max_drawdown_bps":100,"max_entries_per_session":2,
                "open_delay_bars":1,"flatten_before_close":2}
        }
    })
}

async fn call(root: &Path, url: &str, data: Option<Value>, code: StatusCode) -> Value {
    call_raw(root, url, data.map(|value| value.to_string()), code).await
}

async fn call_raw(root: &Path, url: &str, data: Option<String>, code: StatusCode) -> Value {
    let app = router(AppState {
        data_root: root.into(),
        research_root: root.join("research"),
    });
    let request = if let Some(data) = data {
        Request::post(url)
            .header("Content-Type", "application/json")
            .body(Body::from(data))
            .unwrap()
    } else {
        Request::get(url).body(Body::empty()).unwrap()
    };
    let response = app.oneshot(request).await.unwrap();
    assert_eq!(response.headers()["Cache-Control"], "private, no-store");
    let status = response.status();
    let result: Value =
        serde_json::from_slice(&to_bytes(response.into_body(), 1 << 20).await.unwrap()).unwrap();
    assert_eq!(status, code, "{result}");
    result
}

#[tokio::test]
async fn paper_requests_require_object_and_string_format_before_storage() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let content = source().to_string();
    let quoted = json!(content);
    for url in [API, &format!("{API}/validate")] {
        for bad in [
            json!(["json", content]).to_string(),
            json!({"format":{"json":null},"content":content}).to_string(),
            json!({"format":"JSON","content":content}).to_string(),
            json!({"format":"json","content":content,"activate":true}).to_string(),
            json!({"format":"json","content":source()}).to_string(),
            format!(r#"{{"format":"json","format":"json","content":{quoted}}}"#),
            format!(r#"{{"format":"json","content":{quoted},"cont\u0065nt":{quoted}}}"#),
        ] {
            let err = call_raw(root, url, Some(bad), StatusCode::UNPROCESSABLE_ENTITY).await;
            assert_eq!(err["error"]["code"], "invalid_request");
            assert!(!err.to_string().contains("test.minute"));
            assert!(!root.join("private-strategies").exists());
        }
    }
    let valid = format!(" \n {{\"content\":{quoted},\"format\":\"json\"}} \n");
    let saved = call_raw(root, API, Some(valid), StatusCode::OK).await;
    assert_eq!(saved["id"], "test.minute");
}

#[tokio::test]
async fn conflicting_cache_is_reported_by_both_reads_and_their_contracts() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let mut input = source();
    let doc = json!({"format":"json","content":input.to_string()});
    call(root, API, Some(doc), StatusCode::OK).await;
    input["metadata"]["title"] = json!("合成冲突");
    let other = call(
        root,
        &format!("{API}/validate"),
        Some(json!({"format":"json","content":input.to_string()})),
        StatusCode::OK,
    )
    .await;
    let hash = other["strategy"]["content_sha256"].as_str().unwrap();
    let path = root.join("private-strategies").join(format!("{hash}.json"));
    fs::write(&path, other["canonical"].as_str().unwrap()).unwrap();
    fs::set_permissions(&path, fs::Permissions::from_mode(0o600)).unwrap();
    let spec = serde_json::to_value(ApiDoc::openapi()).unwrap();
    for (url, path) in [
        (API, API),
        (VERSION, "/api/v1/paper-strategies/{id}/versions/{version}"),
    ] {
        let err = call(root, url, None, StatusCode::CONFLICT).await;
        assert_eq!(err["error"]["code"], "paper_version_conflict");
        let response = &spec["paths"][path]["get"]["responses"]["409"];
        assert_eq!(
            response["content"]["application/json"]["schema"]["$ref"],
            "#/components/schemas/ErrorBody"
        );
    }
}

#[tokio::test]
async fn cli_and_http_share_exact_canonical_bytes_and_verify_storage() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let mut source = source();
    // serde_json's arbitrary_precision Number serializes as a tagged private
    // map to foreign serializers. Use YAML scalar types for actual YAML input.
    let yaml: serde_yaml::Value = serde_yaml::from_str(&source.to_string()).unwrap();
    let doc = json!({"format":"yaml","content":serde_yaml::to_string(&yaml).unwrap()});
    let preview = call(
        root,
        &format!("{API}/validate"),
        Some(doc.clone()),
        StatusCode::OK,
    )
    .await;
    assert!(!root.join("private-strategies").exists());
    assert_eq!(preview["strategy"]["warmup_bars"], 4);
    let canonical = preview["canonical"].as_str().unwrap();
    let hash = format!("{:x}", Sha256::digest(canonical.as_bytes()));
    assert_eq!(preview["strategy"]["content_sha256"], hash);
    assert_eq!(serde_json::from_str::<Value>(canonical).unwrap(), source);
    assert_eq!(
        call(root, API, None, StatusCode::OK).await,
        json!({"items":[]})
    );
    call(root, VERSION, None, StatusCode::NOT_FOUND).await;
    let version = call(root, API, Some(doc), StatusCode::OK).await;
    assert_eq!(version, preview["strategy"]);
    assert_eq!(call(root, VERSION, None, StatusCode::OK).await, preview);
    assert_eq!(
        call(root, API, None, StatusCode::OK).await,
        json!({"items":[version]})
    );
    let cache = root.join("private-strategies");
    let file = cache.join(format!("{hash}.json"));
    assert_eq!(fs::read_to_string(&file).unwrap(), canonical);
    assert_eq!(
        fs::metadata(&file).unwrap().permissions().mode() & 0o777,
        0o600
    );
    assert_eq!(
        fs::metadata(&cache).unwrap().permissions().mode() & 0o777,
        0o700
    );
    let result = std::process::Command::new(env!("CARGO_BIN_EXE_finance-strategy"))
        .env("FERTILE_DATA_ROOT", root)
        .arg("register-paper")
        .arg(&file)
        .output()
        .unwrap();
    assert!(result.status.success());
    assert_eq!(
        serde_json::from_slice::<Value>(&result.stdout).unwrap(),
        version
    );
    source["spec"]["sleeves"][0]["shares"] = json!(4);
    let changed = json!({"format":"json","content":source.to_string()});
    assert_eq!(
        call(root, API, Some(changed), StatusCode::CONFLICT).await["error"]["code"],
        "paper_version_conflict"
    );
    assert_eq!(call(root, VERSION, None, StatusCode::OK).await, preview);
    fs::write(&file, source.to_string()).unwrap();
    call(root, VERSION, None, StatusCode::INTERNAL_SERVER_ERROR).await;
    fs::remove_file(&file).unwrap();
    symlink(root.join("missing"), &file).unwrap();
    call(root, API, None, StatusCode::INTERNAL_SERVER_ERROR).await;
}

#[test]
fn version_binding_is_atomic_under_contention() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path();
    let barrier = Barrier::new(2);
    std::thread::scope(|scope| {
        let write = |n| {
            let mut doc = source();
            doc["spec"]["risk"]["max_shares"] = json!(n);
            let preview = compile_paper(doc.to_string().as_bytes(), InputFormat::Json).unwrap();
            barrier.wait();
            paper_strategies::store(root, preview)
        };
        let a = scope.spawn(move || write(1));
        let b = scope.spawn(move || write(2));
        let results = (a.join().unwrap(), b.join().unwrap());
        assert!(matches!(
            results,
            (Ok(_), Err(LibraryError::Conflict)) | (Err(LibraryError::Conflict), Ok(_))
        ));
    });
    assert_eq!(paper_strategies::index(root).unwrap().items.len(), 1);
}

#[test]
fn rejects_untrusted_fields_duplicates_and_out_of_bounds_inputs() {
    for (path, value) in [
        ("/spec/asset", json!("option")),
        ("/spec/instrument_id", json!("BAD/FILE.ARCA")),
        ("/spec/factors/a/use", json!("private_marker")),
        ("/spec/factors/a/bars", json!(241)),
        ("/spec/risk/min_volume", json!(1)),
        ("/spec/risk/max_position_usd", json!("1e6")),
        ("/spec/risk/flatten_before_close", json!(0)),
        ("/spec/risk/max_entries_per_session", json!(0)),
        ("/spec/sleeves/0/entry/at_least", json!(2)),
        (
            "/spec/sleeves/0/entry/rules/0/factor",
            json!("private_marker"),
        ),
        ("/spec/sleeves/0/entry/rules/0/threshold", json!(1)),
        ("/spec/sleeves/0/exit/rules/0/op", json!("private_marker")),
        ("/metadata/version", json!("latest")),
        ("/metadata/id", json!("../unsafe")),
    ] {
        let mut doc = source();
        *doc.pointer_mut(path).unwrap() = value;
        let err = compile_paper(doc.to_string().as_bytes(), InputFormat::Json).unwrap_err();
        assert!(!err.to_string().contains("private_marker"));
    }
    let mut extra = source();
    extra["spec"]["account"] = json!("private_marker");
    let text = extra.to_string();
    for data in [
        text,
        source()
            .to_string()
            .replacen('{', "{\"kind\":\"private_marker\",", 1),
        "x".repeat(32769),
    ] {
        let err = compile_paper(data.as_bytes(), InputFormat::Json).unwrap_err();
        assert!(!err.to_string().contains("private_marker"));
    }
    assert!(compile_paper(b"kind: &bad PaperStrategy", InputFormat::Yaml).is_err());
}

#[test]
fn reject_positional_documents_and_nested_structs_before_registration() {
    for (path, array) in [
        ("/metadata", json!(["test.minute", "1.0.0", "title"])),
        ("/spec/factors/a", json!(["efficiency_bps", 2])),
        (
            "/spec/sleeves/0/entry/rules/0",
            json!(["a", "cross_up", "0.00000001"]),
        ),
        (
            "/spec/risk",
            json!([1, "12.30", "0.1", 10, 10, 100, 2, 1, 2]),
        ),
    ] {
        let mut doc = source();
        *doc.pointer_mut(path).unwrap() = array;
        assert!(
            compile_paper(doc.to_string().as_bytes(), InputFormat::Json).is_err(),
            "{path}"
        );
    }
    let doc = source();
    let array = json!([doc["apiVersion"], doc["kind"], doc["metadata"], doc["spec"]]);
    assert!(compile_paper(array.to_string().as_bytes(), InputFormat::Json).is_err());
}
