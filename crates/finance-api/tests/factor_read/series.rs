//! Exercise the real reader against isolated synthetic v1 indexes and files.
use super::*;
use sha2::{Digest, Sha256};
use std::path::PathBuf;

const LIST: &str = "/api/v1/factors/synthetic.factor/evaluations";
const DETAIL: &str = "/api/v1/factors/synthetic.factor/evaluations/second?version=1.0.0";

fn with_points() -> Value {
    let mut item = evaluation("second", "1.0.0");
    let window = &mut item["windows"][0];
    window["window"]["name"] = json!("训练 \"A\"");
    window["rolling_ic_series"] = json!([
        {"date":"2026-01-05","horizon":1,"ic":PRECISE},
        {"date":"2026-01-06","horizon":1,"ic":"-1.000"}
    ]);
    window["quantile_equity_series"] = json!([
        {"date":"2026-01-05","quantile":1,"equity":"1.0000000000000000000000000000000001"},
        {"date":"2026-01-05","quantile":2,"equity":"1.0000000000000000000000000000000000"}
    ]);
    window["series_truncated"] = json!(false);
    item
}

// Independent reference calculation using the original sorted JSON tree.
fn bind(item: &mut Value) {
    item.as_object_mut().unwrap().remove("object_ref");
    let digest = Sha256::digest(serde_json::to_vec(item).unwrap());
    item["object_ref"] = json!({
        "kind":"study_run","id":"synthetic.factor/second","version":"1.0.0",
        "digest":format!("sha256:{digest:x}")
    });
}

fn publish(root: &Path, item: &Value, size: usize) -> (Value, PathBuf) {
    // Raw file identity differs from the canonical typed projection.
    let mut bytes = serde_json::to_vec_pretty(item).unwrap();
    if size != 0 {
        assert!(bytes.len() < size);
        bytes.resize(size, b' ');
    }
    let key = format!("{:x}", Sha256::digest(&bytes));
    let dir = root.join(SNAPSHOT).with_file_name("evaluations");
    fs::create_dir_all(&dir).unwrap();
    let path = dir.join(format!("{key}.json"));
    fs::write(&path, bytes).unwrap();
    let mut data = snapshot();
    let index = &mut data["evaluations"][0];
    *index = item.clone();
    index["series_sha256"] = json!(key);
    for window in index["windows"].as_array_mut().unwrap() {
        for field in [
            "rolling_ic_series",
            "quantile_equity_series",
            "series_truncated",
        ] {
            window.as_object_mut().unwrap().remove(field);
        }
    }
    write_snapshot(root, &data);
    (data, path)
}

async fn rejected(app: &Router, path: &str) {
    let (status, body) = get(app, path).await;
    assert_eq!(status, StatusCode::INTERNAL_SERVER_ERROR);
    assert_eq!(body["error"]["code"], "factor_snapshot_invalid");
    assert!(body.get("item").is_none() && body.get("items").is_none());
    assert!(!body.to_string().contains(PRECISE));
}

#[tokio::test]
async fn budget_defers_the_whole_file_then_checks_it_on_the_next_page() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let app = app(root);
    let mut item = with_points();
    bind(&mut item);
    // The second item exceeds the soft target but fits the hard object limit.
    let (_, path) = publish(root, &item, 8 * 1024 * 1024 + 1);
    let mut bytes = fs::read(&path).unwrap();
    *bytes.last_mut().unwrap() = b'\n'; // valid JSON, wrong file digest
    fs::write(&path, &bytes).unwrap();
    let (status, first) = get(&app, &format!("{LIST}?limit=2")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(first["items"], json!([evaluation("first", "1.0.0")]));
    assert_eq!(first["next_cursor"], "1.0.0@first");
    let after_first = format!("{LIST}?after=1.0.0%40first");
    rejected(&app, &after_first).await;
    rejected(&app, DETAIL).await;

    *bytes.last_mut().unwrap() = b' ';
    fs::write(&path, bytes).unwrap();
    let (status, second) = get(&app, &after_first).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(second["items"], json!([item]));
    assert_eq!(second["next_cursor"], "1.0.0@second");
    assert_eq!(get(&app, DETAIL).await.1["item"], item);
    let (status, last) = get(&app, &format!("{LIST}?after=1.0.0%40second")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(last["items"], json!([evaluation("fit", "2.0.0")]));
    assert!(last["next_cursor"].is_null());

    fs::File::options()
        .write(true)
        .open(&path)
        .unwrap()
        .set_len(16 * 1024 * 1024 + 1)
        .unwrap();
    rejected(&app, DETAIL).await;
    rejected(&app, LIST).await;
}

#[tokio::test]
async fn inline_and_external_rows_share_the_original_digest_and_all_reviewed_fields() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let app = app(root);
    let mut item = with_points();
    for referenced in [false, true] {
        if referenced {
            bind(&mut item);
        }
        let mut data = snapshot();
        data["evaluations"][0] = item.clone();
        write_snapshot(root, &data);
        assert_eq!(get(&app, DETAIL).await.1["item"], item);

        let (mut data, _) = publish(root, &item, 0);
        assert_eq!(get(&app, DETAIL).await.1["item"], item);
        data["evaluations"][0]["windows"][0]["benchmark"]["total_turnover"] = json!("1.00");
        write_snapshot(root, &data);
        rejected(&app, DETAIL).await;
    }

    for (field, changed) in [
        ("/windows/0/rolling_ic_series/1/ic", json!("-1.0000")),
        (
            "/windows/0/quantile_equity_series/0/equity",
            json!("1.0000000000000000000000000000000000"),
        ),
        ("/windows/0/series_truncated", json!(true)),
        ("/cost_bps", json!("0.125")),
    ] {
        let mut altered = item.clone();
        *altered.pointer_mut(field).unwrap() = changed;
        publish(root, &altered, 0);
        rejected(&app, DETAIL).await;
    }
}

#[tokio::test]
async fn even_matching_digests_cannot_authorize_invalid_series_or_indirect_paths() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let app = app(root);
    for (field, changed) in [
        ("/windows/0/window/phase", json!("out_of_sample")),
        ("/windows/0/rolling_ic_series/0/ic", json!(1)),
        (
            "/windows/0/rolling_ic_series/0/ic",
            json!("1.000000000000000000000000000000001"),
        ),
        ("/windows/0/rolling_ic_series/1/date", json!("2026-01-05")),
        ("/windows/0/quantile_equity_series/1/quantile", json!(3)),
    ] {
        let mut item = with_points();
        *item.pointer_mut(field).unwrap() = changed;
        bind(&mut item);
        publish(root, &item, 0);
        rejected(&app, DETAIL).await;
    }
    let mut nested = with_points();
    nested["series_sha256"] = json!("a".repeat(64));
    publish(root, &nested, 0);
    rejected(&app, DETAIL).await;

    let item = with_points();
    let (mut data, path) = publish(root, &item, 0);
    let moved = root.join("other.json");
    fs::rename(&path, &moved).unwrap();
    rejected(&app, DETAIL).await;
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink(&moved, &path).unwrap();
        rejected(&app, DETAIL).await;
    }
    data["evaluations"][0]["series_sha256"] = json!("../other");
    write_snapshot(root, &data);
    rejected(&app, LIST).await;
}

#[tokio::test]
async fn mixed_pages_count_inline_bytes_and_include_an_exact_fit() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let app = app(root);
    let first = evaluation("first", "1.0.0");
    let second = with_points();
    let room = 8 * 1024 * 1024 - serde_json::to_vec(&first).unwrap().len();
    publish(root, &second, room);
    let (status, full) = get(&app, LIST).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(full["items"], json!([first, second]));
    assert_eq!(full["next_cursor"], "1.0.0@second");

    publish(root, &second, room + 1);
    let (status, smaller) = get(&app, LIST).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(smaller["items"], json!([first]));
    assert_eq!(smaller["next_cursor"], "1.0.0@first");
    let (status, rest) = get(&app, &format!("{LIST}?after=1.0.0%40first")).await;
    assert_eq!(status, StatusCode::OK);
    assert_eq!(rest["items"], json!([second, evaluation("fit", "2.0.0")]));
    assert!(rest["next_cursor"].is_null());
}

#[tokio::test]
async fn a_sparse_neighbor_does_not_raise_either_axis_limit() {
    use chrono::{Days, NaiveDate};
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let app = app(root);
    let start = NaiveDate::from_ymd_opt(2020, 1, 1).unwrap();
    for is_ic in [true, false] {
        let mut data = snapshot();
        let window = &mut data["evaluations"][0]["windows"][0];
        window["window"]["start"] = json!(start);
        window["ic"]["4294967295"] = window["ic"]["1"].clone();
        window["series_truncated"] = json!(true);
        let series = if is_ic {
            "rolling_ic_series"
        } else {
            "quantile_equity_series"
        };
        let point = |offset| {
            let date = start + Days::new(offset);
            if is_ic {
                json!({"date":date,"horizon":u32::MAX,"ic":PRECISE})
            } else {
                json!({"date":date,"quantile":2,"equity":PRECISE})
            }
        };
        window[series] = Value::Array((0..1500).map(point).collect());
        // The compact factor route still validates the entire inline index.
        write_snapshot(root, &data);
        assert_eq!(get(&app, "/api/v1/factors").await.0, StatusCode::OK);
        data["evaluations"][0]["windows"][0][series]
            .as_array_mut()
            .unwrap()
            .push(point(1500));
        write_snapshot(root, &data);
        rejected(&app, "/api/v1/factors").await;
    }
}
