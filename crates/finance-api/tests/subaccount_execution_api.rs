use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Method, Request, StatusCode, header::CACHE_CONTROL},
};
use chrono::Utc;
use finance_api::{ApiDoc, AppState, router_with_accounts};
use serde_json::{Value, json};
use std::{path::Path, process::Command};
use tower::ServiceExt;
use utoipa::OpenApi;

fn app(root: &Path, enabled: bool) -> Router {
    router_with_accounts(
        AppState {
            data_root: root.into(),
            research_root: root.join("research"),
        },
        enabled,
    )
}

async fn send(
    app: &Router,
    method: Method,
    uri: &str,
    body: Option<Value>,
    expected: StatusCode,
) -> Value {
    let mut builder = Request::builder().method(method).uri(uri);
    let req_body = if let Some(payload) = body {
        builder = builder.header("content-type", "application/json");
        Body::from(serde_json::to_vec(&payload).unwrap())
    } else {
        Body::empty()
    };
    let resp = app
        .clone()
        .oneshot(builder.body(req_body).unwrap())
        .await
        .unwrap();
    let status = resp.status();
    let cache = resp.headers().get(CACHE_CONTROL).cloned();
    let bytes = to_bytes(resp.into_body(), 2_000_000).await.unwrap();
    assert_eq!(
        status,
        expected,
        "{uri} returned {}: {}",
        status,
        String::from_utf8_lossy(&bytes)
    );
    assert_eq!(cache.unwrap(), "private, no-store");
    serde_json::from_slice(&bytes).unwrap()
}

fn parent_profile_json(id: &str) -> Value {
    json!({
        "risk_profile_id": id,
        "version": 1,
        "max_order_notional": "45000",
        "max_symbol_notional": "60000",
        "max_symbol_weight": "0.75",
        "max_gross_exposure": "85000",
        "max_daily_buy_notional": "85000",
        "max_daily_orders": 25,
        "max_daily_loss": "8000",
        "max_drawdown_bps": "900",
        "max_quote_age_ns": 5_000_000_000_i64,
        "max_signal_age_ns": 120_000_000_000_i64,
        "emergency_disabled": false
    })
}

fn child_profile_json(id: &str, cap: &str) -> Value {
    json!({
        "risk_profile_id": id,
        "version": 1,
        "max_order_notional": "25000",
        "max_symbol_notional": cap,
        "max_symbol_weight": "0.75",
        "max_gross_exposure": cap,
        "max_daily_buy_notional": cap,
        "max_daily_orders": 10,
        "max_daily_loss": "3000",
        "max_drawdown_bps": "500",
        "max_quote_age_ns": 3_000_000_000_i64,
        "max_signal_age_ns": 60_000_000_000_i64,
        "emergency_disabled": false
    })
}

#[test]
fn subaccount_openapi_exports_all_routes_and_exact_string_schemas() {
    let spec = serde_json::to_value(ApiDoc::openapi()).unwrap();
    for (path, method) in [
        ("/api/v1/accounts/subaccounts", "get"),
        ("/api/v1/accounts/subaccounts/entities", "post"),
        ("/api/v1/accounts/subaccounts/{account_id}", "get"),
        (
            "/api/v1/accounts/subaccounts/{account_id}/allocations",
            "post",
        ),
        ("/api/v1/accounts/subaccounts/{account_id}/bindings", "post"),
        ("/api/v1/execution/subaccounts/{account_id}/mode", "post"),
        (
            "/api/v1/execution/subaccounts/{account_id}/strategy-switch",
            "post",
        ),
        ("/api/v1/execution/stop-new-orders", "post"),
    ] {
        assert!(
            spec["paths"][path][method].is_object(),
            "missing OpenAPI operation {method} {path}"
        );
    }

    let schemas = &spec["components"]["schemas"];
    assert_eq!(schemas["MoneyText"]["type"], "string");
    // Ensure zero float ("number") types exist anywhere in subaccount DTO schemas.
    for name in [
        "SubAccountOverview",
        "EntityAccountView",
        "VirtualSubAccountView",
        "RiskProfileSpec",
        "BoundRiskProfileView",
        "RiskUtilizationView",
        "EntityReconciliationView",
        "CoordinatedOrderView",
        "ApportionedFillView",
        "AttributionBucketView",
        "EntityAccountDetail",
        "StrategySwitchView",
        "StopNewOrdersResponse",
    ] {
        let rendered = serde_json::to_string(&schemas[name]).unwrap();
        assert!(
            !rendered.contains("\"type\":\"number\""),
            "float schema leaked in {name}: {rendered}"
        );
    }
}

#[tokio::test]
async fn browser_headers_raw_account_numbers_floats_and_disabled_gate_are_rejected() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();

    let disabled_app = app(&root, false);
    let ov = send(
        &disabled_app,
        Method::GET,
        "/api/v1/accounts/subaccounts",
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(ov["state"], "disabled");
    send(
        &disabled_app,
        Method::POST,
        "/api/v1/accounts/subaccounts/entities",
        Some(json!({
            "account_id": "paper_main",
            "environment": "paper",
            "currency": "USD",
            "verified_capital": "100000"
        })),
        StatusCode::SERVICE_UNAVAILABLE,
    )
    .await;

    let enabled_app = app(&root, true);
    let cors_resp = enabled_app
        .clone()
        .oneshot(
            Request::get("/api/v1/accounts/subaccounts")
                .header("origin", "http://localhost:3000")
                .body(Body::empty())
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cors_resp.status(), StatusCode::FORBIDDEN);

    // Raw IBKR account numbers like du123456 are rejected as aliases.
    send(
        &enabled_app,
        Method::POST,
        "/api/v1/accounts/subaccounts/entities",
        Some(json!({
            "account_id": "du1234567",
            "environment": "paper",
            "currency": "USD",
            "verified_capital": "100000"
        })),
        StatusCode::BAD_REQUEST,
    )
    .await;

    // JSON floating-point number is rejected by MoneyText.
    send(
        &enabled_app,
        Method::POST,
        "/api/v1/accounts/subaccounts/entities",
        Some(json!({
            "account_id": "paper_main",
            "environment": "paper",
            "currency": "USD",
            "verified_capital": 100000.5
        })),
        StatusCode::BAD_REQUEST,
    )
    .await;
}

#[tokio::test]
async fn allocations_risk_dominance_live_grant_strategy_switch_fences_and_python_interop() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let api = app(&root, true);

    // 1. Register Paper and Live entity accounts -> both default to disabled (execution_enabled=false).
    let paper_ent = send(
        &api,
        Method::POST,
        "/api/v1/accounts/subaccounts/entities",
        Some(json!({
            "account_id": "paper_main",
            "environment": "paper",
            "currency": "USD",
            "verified_capital": "100000.00"
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(paper_ent["execution_enabled"], false);
    assert_eq!(paper_ent["execution_mode"], "disabled");
    assert_eq!(paper_ent["portfolio_mode"], "whole_account");
    assert_eq!(paper_ent["unallocated_cash"], "100000");

    let live_ent = send(
        &api,
        Method::POST,
        "/api/v1/accounts/subaccounts/entities",
        Some(json!({
            "account_id": "live_main",
            "environment": "live",
            "currency": "USD",
            "verified_capital": "100000",
            "read_only_market_gateway": true,
            "preflight_passed": true,
            "preflight_digest": "d".repeat(64)
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(live_ent["execution_enabled"], false);
    assert_eq!(live_ent["live_authorized"], false);

    // 2. Over-allocation (95,000 + 10,000 > 100,000) is strictly rejected with 409 over_allocation!
    let over = send(
        &api,
        Method::POST,
        "/api/v1/accounts/subaccounts/paper_main/allocations",
        Some(json!({
            "mode": "fixed",
            "allocations": {
                "strat_a": "95000",
                "strat_b": "10000"
            }
        })),
        StatusCode::CONFLICT,
    )
    .await;
    assert_eq!(over["error"]["code"], "over_allocation");

    // 3. Exact 100,000 -> 60,000 + 30,000 + 10,000 unallocated conservation!
    let split = send(
        &api,
        Method::POST,
        "/api/v1/accounts/subaccounts/paper_main/allocations",
        Some(json!({
            "mode": "fixed",
            "allocations": {
                "strat_a": "60000",
                "strat_b": "30000"
            }
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(split["portfolio_mode"], "virtual_subaccounts");
    assert_eq!(split["allocated_capital"], "90000");
    assert_eq!(split["unallocated_cash"], "10000");
    assert_eq!(split["reconciliation"]["invariant_holds"], true);

    send(
        &api,
        Method::POST,
        "/api/v1/accounts/subaccounts/live_main/allocations",
        Some(json!({
            "mode": "fixed",
            "allocations": { "live_b": "50000" }
        })),
        StatusCode::OK,
    )
    .await;

    // 4. Bind Parent & Child RiskProfiles + verify Dominance Violation rejection!
    let parent_bind = send(
        &api,
        Method::POST,
        "/api/v1/accounts/subaccounts/paper_main/bindings",
        Some(json!({
            "target": "entity",
            "risk_profile": parent_profile_json("p-paper")
        })),
        StatusCode::OK,
    )
    .await;
    let rust_parent_digest = parent_bind["risk_profile_digest"]
        .as_str()
        .unwrap()
        .to_owned();

    // Child relaxing parent's max_order_notional (55,000 > 45,000) fails preview & bind!
    let mut bad_child = child_profile_json("c-bad", "60000");
    bad_child["max_order_notional"] = json!("55000");
    let preview_bad = send(
        &api,
        Method::POST,
        "/api/v1/accounts/subaccounts/paper_main/bindings",
        Some(json!({
            "target": "sub_account",
            "sub_account_id": "strat_a",
            "dry_run": true,
            "risk_profile": bad_child
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(preview_bad["valid"], false);

    for (sid, cap, sname) in [
        ("strat_a", "60000", "alpha.v1"),
        ("strat_b", "30000", "beta.v1"),
    ] {
        let bound = send(
            &api,
            Method::POST,
            "/api/v1/accounts/subaccounts/paper_main/bindings",
            Some(json!({
                "target": "sub_account",
                "sub_account_id": sid,
                "risk_profile": child_profile_json(&format!("c-{sid}"), cap),
                "strategy": {
                    "strategy_id": sname,
                    "strategy_version": "1.0.0",
                    "strategy_digest": "a".repeat(64)
                }
            })),
            StatusCode::OK,
        )
        .await;
        assert_eq!(bound["applied"], true);
    }

    // Bind Live parent + child, verify arming Live without temporary grant is FORBIDDEN (403)!
    send(
        &api,
        Method::POST,
        "/api/v1/accounts/subaccounts/live_main/bindings",
        Some(json!({
            "target": "entity",
            "risk_profile": parent_profile_json("p-live")
        })),
        StatusCode::OK,
    )
    .await;
    send(
        &api,
        Method::POST,
        "/api/v1/accounts/subaccounts/live_main/bindings",
        Some(json!({
            "target": "sub_account",
            "sub_account_id": "live_b",
            "risk_profile": child_profile_json("c-live-b", "50000"),
            "strategy": {
                "strategy_id": "live.beta",
                "strategy_version": "1.0.0",
                "strategy_digest": "b".repeat(64)
            }
        })),
        StatusCode::OK,
    )
    .await;

    let live_denied = send(
        &api,
        Method::POST,
        "/api/v1/execution/subaccounts/live_main/mode",
        Some(json!({ "mode": "execution_enabled" })),
        StatusCode::FORBIDDEN,
    )
    .await;
    assert_eq!(live_denied["error"]["code"], "live_authorization_missing");

    // Arm Live with explicit temporary grant, and arm Paper!
    let issued_ns = Utc::now().timestamp_nanos_opt().unwrap();
    let live_armed = send(
        &api,
        Method::POST,
        "/api/v1/execution/subaccounts/live_main/mode",
        Some(json!({
            "mode": "execution_enabled",
            "live_grant": {
                "operator": "ops-admin",
                "issued_ns": issued_ns,
                "ttl_ns": 600_000_000_000_i64
            }
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(live_armed["execution_enabled"], true);
    assert_eq!(live_armed["live_authorized"], true);

    send(
        &api,
        Method::POST,
        "/api/v1/execution/subaccounts/paper_main/mode",
        Some(json!({ "mode": "execution_enabled" })),
        StatusCode::OK,
    )
    .await;
    for sid in ["strat_a", "strat_b"] {
        send(
            &api,
            Method::POST,
            "/api/v1/execution/subaccounts/paper_main/mode",
            Some(json!({ "sub_account_id": sid, "mode": "execution_enabled" })),
            StatusCode::OK,
        )
        .await;
    }

    // 5. Cross-language check: run Python SubAccountCoordinator on the exact same SQLite DB!
    let repo_root = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let py_script = r#"
import os, sys, time
from pathlib import Path
from fertile_finance.runtime.subaccount_coordinator import (
    BrokerFillFact, IsolatedBrokerTestDouble, QuoteSnapshot,
    SubAccountCoordinator, SubAccountTargetIntent, default_subaccounts_db_path,
)

root = Path(os.environ["TEST_DATA_ROOT"]).resolve()
db_path = default_subaccounts_db_path(root, create_dir=False)
now_ns = time.time_ns()

with SubAccountCoordinator(db_path, reset_execution_on_startup=False) as coord:
    # Verify Python RiskProfile digest matches Rust RiskProfile digest bit-for-bit!
    with coord.risk_engine._immediate_tx() as db:
        prof = coord.risk_engine._get_bound_entity_profile_tx(db, "paper_main")
        assert prof is not None and prof.digest == os.environ["EXPECTED_PARENT_DIGEST"], (prof, os.environ["EXPECTED_PARENT_DIGEST"])

    dbl = IsolatedBrokerTestDouble(account_id="paper_main", environment="paper")
    q = QuoteSnapshot(symbol="SYN.XNYS", bid="99.95", ask="100.00", bid_size=200, ask_size=200, observed_ns=now_ns)
    dbl.set_quote(q)
    coord.attach_venue_adapter("paper_main", dbl)

    rep = coord.coordinate_cycle(
        "paper_main",
        [
            SubAccountTargetIntent(sub_account_id="strat_a", symbol="SYN.XNYS", target_shares=10, signal_ts_ns=now_ns + 5, priority=10),
            SubAccountTargetIntent(sub_account_id="strat_b", symbol="SYN.XNYS", target_shares=10, signal_ts_ns=now_ns + 5, priority=5),
        ],
        {"SYN.XNYS": q},
        cycle_id="api-interop-c1",
        now_ns=now_ns + 10,
    )
    assert rep.submitted_broker_order_count == 1
    ptid = rep.parent_orders[0].parent_tracking_id
    # Settle partial fill of 7 shares with 0.75 fee -> leaves 13 shares open in-flight!
    coord.handle_broker_fill(
        "paper_main",
        BrokerFillFact(
            broker_fill_id="interop-fill-1",
            symbol="SYN.XNYS",
            side="buy",
            filled_quantity=7,
            fill_price="100.00",
            broker_fee="0.75",
            at_ms=1_700_000_000_000,
            tracking_id=ptid,
        ),
        now_ns=now_ns + 20,
    )
"#;
    let py_run = Command::new("python3")
        .current_dir(&repo_root)
        .args(["-B", "-c", py_script])
        .env("PYTHONPATH", repo_root.join("python"))
        .env("TEST_DATA_ROOT", &root)
        .env("EXPECTED_PARENT_DIGEST", &rust_parent_digest)
        .output()
        .unwrap();
    assert!(
        py_run.status.success(),
        "Python interop failed: stdout={} stderr={}",
        String::from_utf8_lossy(&py_run.stdout),
        String::from_utf8_lossy(&py_run.stderr)
    );

    // 6. Inspect detail endpoint: verify open order, apportioned fill, and 5-bucket attribution!
    let detail = send(
        &api,
        Method::GET,
        "/api/v1/accounts/subaccounts/paper_main",
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(detail["open_orders"].as_array().unwrap().len(), 1);
    assert_eq!(detail["open_orders"][0]["total_quantity"], 20);
    assert_eq!(detail["open_orders"][0]["filled_quantity"], 7);
    assert_eq!(detail["recent_fills"].as_array().unwrap().len(), 1);
    assert_eq!(detail["recent_fills"][0]["broker_fee"], "0.75");
    assert_eq!(
        detail["attribution"]["signal_hypothetical"]["counts_toward_realized_pnl"],
        false
    );
    assert_eq!(
        detail["attribution"]["paper"]["completeness_status"],
        "complete"
    );

    // 7. Safe Strategy Switch FSM via API: begin while order is in-flight pauses old binding
    // and blocks complete (409 in_flight_orders_pending)!
    let sw_begin = send(
        &api,
        Method::POST,
        "/api/v1/execution/subaccounts/paper_main/strategy-switch",
        Some(json!({
            "sub_account_id": "strat_a",
            "action": "begin",
            "operator": "ops-admin",
            "new_strategy": {
                "strategy_id": "alpha.v2",
                "strategy_version": "2.0.0",
                "strategy_digest": "c".repeat(64)
            }
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(sw_begin["switch_state"], "pausing_old_binding");
    assert_eq!(sw_begin["execution_enabled"], false);
    assert_eq!(sw_begin["in_flight_orders"].as_array().unwrap().len(), 1);
    assert_eq!(sw_begin["residual_positions"]["SYN.XNYS"], "4");

    let sw_blocked = send(
        &api,
        Method::POST,
        "/api/v1/execution/subaccounts/paper_main/strategy-switch",
        Some(json!({
            "sub_account_id": "strat_a",
            "action": "complete",
            "operator": "ops-admin",
            "handoff_mode": "retain_legacy"
        })),
        StatusCode::CONFLICT,
    )
    .await;
    assert_eq!(sw_blocked["error"]["code"], "in_flight_orders_pending");

    // 8. 1-click 3-tier stop_new_orders (sub_account -> entity -> global) surfacing open orders & positions!
    let stop_sub = send(
        &api,
        Method::POST,
        "/api/v1/execution/stop-new-orders",
        Some(json!({
            "scope": "sub_account",
            "account_id": "paper_main",
            "sub_account_id": "strat_b",
            "operator": "ops-admin",
            "reason": "manual_pause_strat_b"
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(stop_sub["fence"]["active"], true);
    assert_eq!(
        stop_sub["in_flight_open_orders"].as_array().unwrap().len(),
        1
    );
    assert_eq!(
        stop_sub["remaining_positions"]["paper_main/strat_b"]["SYN.XNYS"],
        "3"
    );

    let stop_global = send(
        &api,
        Method::POST,
        "/api/v1/execution/stop-new-orders",
        Some(json!({
            "scope": "global",
            "operator": "ops-admin",
            "reason": "emergency_global_fence"
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(stop_global["fence"]["scope"], "global");
    assert_eq!(
        stop_global["in_flight_open_orders"]
            .as_array()
            .unwrap()
            .len(),
        2
    );
}
