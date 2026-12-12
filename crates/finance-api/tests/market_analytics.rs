use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Request, StatusCode, header},
};
use finance_api::{AppState, router};
use finance_collector::market_ingress::MarketIngress;
use finance_market_protocol::{Event, decode_json};
use serde_json::Value;
use std::path::Path;
use tower::ServiceExt;

#[allow(dead_code)]
#[path = "support/market_read_fixture.rs"]
mod fixture;

fn app(root: &Path) -> Router {
    router(AppState {
        data_root: root.to_owned(),
        research_root: root.join("unused-research"),
    })
}

async fn query(app: &Router, query: &str, status: StatusCode) -> Value {
    let request = Request::builder()
        .uri(format!("/api/v1/market/analytics?source=fixture&{query}"))
        .body(Body::empty())
        .unwrap();
    let response = app.clone().oneshot(request).await.unwrap();
    assert_eq!(response.status(), status, "{query}");
    assert_eq!(
        response.headers()[header::CACHE_CONTROL],
        "private, no-store"
    );
    let body = to_bytes(response.into_body(), 256 * 1024).await.unwrap();
    serde_json::from_slice(&body).unwrap()
}

const TRADES: &str = "product=us-etf-delayed&instrument_id=SPY.ARCA&start=1760000000000000000&end=1760000300000000000";

#[tokio::test]
async fn replay_deduplicates_before_continuity_and_corrections_but_rejects_conflicts() {
    let root = tempfile::tempdir().unwrap();
    let app = app(root.path());
    let mut ingress =
        MarketIngress::open(root.path(), fixture::policy(fixture::TRADES, true)).unwrap();
    fixture::publish(&mut ingress, &[0, 0, 1, 2, 2, 0], true);
    let examples: Value =
        serde_json::from_str(include_str!("../../../protocol/v1/examples.json")).unwrap();
    let mut retry: Event = decode_json(&examples["events"][0].to_string()).unwrap();
    let instrument = decode_json(&examples["instruments"][0].to_string()).unwrap();
    let capability = decode_json(&examples["capabilities"][0].to_string()).unwrap();
    retry.receive_ts = (retry.receive_ts.get() + 1).into();
    ingress
        .publish(retry.clone(), &instrument, &capability)
        .unwrap();
    ingress.flush().unwrap();

    let latest = query(&app, TRADES, StatusCode::OK).await;
    assert_eq!(latest["through"], "7");
    assert_eq!(latest["coverage"]["broken_successors"], "0");
    assert_eq!(latest["coverage"]["unmatched_corrections"], "0");
    assert_eq!(latest["trades"]["totals"]["volume"]["records"], "2");
    assert_eq!(latest["trades"]["totals"]["volume"]["total"], "10");

    retry.cursor = "conflicting-cursor".parse().unwrap();
    ingress.publish(retry, &instrument, &capability).unwrap();
    ingress.flush().unwrap();
    let conflict = query(&app, TRADES, StatusCode::INTERNAL_SERVER_ERROR).await;
    assert_eq!(conflict["error"]["code"], "market_storage_error");
    assert!(
        conflict["error"]["message"]
            .as_str()
            .unwrap()
            .contains("Conflicting")
    );
}

#[tokio::test]
async fn trade_replay_pins_durable_and_available_versions() {
    let root = tempfile::tempdir().unwrap();
    let app = app(root.path());
    let mut ingress =
        MarketIngress::open(root.path(), fixture::policy(fixture::TRADES, true)).unwrap();
    fixture::publish(&mut ingress, &[0, 1], true);

    let staged = query(&app, TRADES, StatusCode::OK).await;
    assert_eq!(staged["through"], "0");
    assert!(staged["trades"].is_null());
    ingress.flush().unwrap();
    fixture::publish(&mut ingress, &[2, 3, 4, 5, 6, 7], true);
    ingress.flush().unwrap();

    let latest = query(
        &app,
        &format!("{TRADES}&price_step=0.01&bucket_ns=1000000000"),
        StatusCode::OK,
    )
    .await;
    assert_eq!(latest["through"], "8");
    assert_eq!(
        latest["coverage"]["gaps"][0]["reason"],
        "upstream_sequence_gap"
    );
    assert_eq!(latest["trades"]["totals"]["volume"]["records"], "2");
    assert_eq!(latest["trades"]["totals"]["volume"]["unknown"], "7");
    assert_eq!(
        latest["trades"]["totals"]["volume"]["direction_coverage"],
        "0.3"
    );
    assert_eq!(latest["trades"]["totals"]["vwap"], "663.124");
    assert_eq!(latest["trades"]["buckets"][0]["cumulative_delta"], "3");
    assert_eq!(latest["trades"]["buckets"][0]["anchored_vwap"], "663.124");
    assert_eq!(
        latest["trades"]["volume_profile"]["point_of_control"],
        "663.13"
    );
    assert_eq!(
        latest["trades"]["volume_profile"]["value_area_low"],
        "663.13"
    );
    assert_eq!(
        latest["trades"]["volume_profile"]["value_area_volume_fraction"],
        "0.7"
    );
    assert!(latest["book"].is_null());

    for bound in ["through=2", "as_of=1760001250000000000"] {
        let original = query(&app, &format!("{TRADES}&{bound}"), StatusCode::OK).await;
        assert_eq!(
            original["trades"]["totals"]["price_times_quantity"],
            "7294.39"
        );
        assert_eq!(original["trades"]["totals"]["volume"]["delta"], "4");
    }
    let sliced = query(&app, &format!("{TRADES}&after=1"), StatusCode::OK).await;
    assert_eq!(sliced["coverage"]["prior_wal_omitted"], true);
    assert_eq!(sliced["coverage"]["unmatched_corrections"], "1");
    assert_eq!(sliced["trades"]["totals"]["volume"]["total"], "7");
}

#[tokio::test]
async fn book_rebuild_respects_snapshot_baseline_and_partial_depth() {
    let root = tempfile::tempdir().unwrap();
    let app = app(root.path());
    let mut ingress =
        MarketIngress::open(root.path(), fixture::policy("perp-replay", true)).unwrap();
    fixture::publish(&mut ingress, &[9, 10], true);
    ingress.flush().unwrap();
    let params = "product=perp-replay&instrument_id=BTC-USDT-PERP.BINANCE&start=1760000000000000000&end=1760000001000000000&sweep_quantity=0.02";

    let result = query(&app, params, StatusCode::OK).await;
    assert_eq!(result["book"]["ofi"], "-0.004");
    assert_eq!(result["book"]["ofi_transitions"], "1");
    let latest = &result["book"]["latest"];
    assert_eq!(latest["midpoint"], "101012.15");
    assert_eq!(latest["spread"], "0.1");
    assert_eq!(latest["buy_sweep"]["quantity_filled"], "0.012");
    assert_eq!(latest["buy_sweep"]["complete"], false);
    assert_eq!(latest["sell_sweep"]["average_price"], "101012.1");
    assert_eq!(latest["sell_sweep"]["complete"], true);
    assert!(result["trades"].is_null());

    let slice = query(&app, &format!("{params}&after=1"), StatusCode::OK).await;
    assert!(slice["book"]["latest"].is_null());
    assert!(slice["book"]["ofi"].is_null());
}

#[tokio::test]
async fn recorded_data_still_requires_derive_permission() {
    let root = tempfile::tempdir().unwrap();
    let mut policy = fixture::policy(fixture::TRADES, true);
    policy.derive_non_display = false;
    let mut ingress = MarketIngress::open(root.path(), policy).unwrap();
    fixture::publish(&mut ingress, &[0], true);
    ingress.flush().unwrap();

    let denied = query(&app(root.path()), TRADES, StatusCode::NOT_FOUND).await;
    assert_eq!(denied["error"]["code"], "market_product_not_found");
    assert!(!denied.to_string().contains("fixture.synthetic"));
}
