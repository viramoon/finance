use axum::{
    Router,
    body::{Body, to_bytes},
    http::{Method, Request, StatusCode, header::CACHE_CONTROL},
};
use chrono::Utc;
use finance_api::{ApiDoc, AppState, router_with_account_root, router_with_accounts};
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
    let (status, result) = request(app, method, uri, body).await;
    assert_eq!(status, expected, "{uri} returned {status}: {result}");
    result
}

async fn request(
    app: &Router,
    method: Method,
    uri: &str,
    body: Option<Value>,
) -> (StatusCode, Value) {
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
    let bytes = to_bytes(resp.into_body(), 8_000_000).await.unwrap();
    assert_eq!(cache.unwrap(), "private, no-store");
    (status, serde_json::from_slice(&bytes).unwrap())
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
        (
            "/api/v1/accounts/subaccounts/{account_id}/broker-valuation",
            "post",
        ),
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
    for (name, fields) in [
        (
            "SetExecutionModeRequest",
            &[
                "strategy_version_ref",
                "strategy_digest",
                "binding_revision",
            ][..],
        ),
        (
            "StrategySwitchRequest",
            &["new_strategy", "binding_revision"][..],
        ),
        (
            "VirtualSubAccountView",
            &["pending_strategy_ref", "pending_strategy_digest"][..],
        ),
        (
            "EntityAccountView",
            &["broker_valuation", "initial_funding"][..],
        ),
        (
            "EntityReconciliationView",
            &[
                "invariant_holds",
                "internal_tree_status",
                "broker_reconciled",
                "broker_status",
            ][..],
        ),
    ] {
        for field in fields {
            assert!(
                schemas[name]["properties"][*field].is_object(),
                "{name}.{field}"
            );
        }
    }
    // Ensure zero float ("number") types exist anywhere in subaccount DTO schemas.
    for name in [
        "SubAccountOverview",
        "EntityAccountView",
        "EntityBrokerValuationView",
        "EntityFundingVerificationView",
        "RecordBrokerValuationRequest",
        "UpsertEntityAccountRequest",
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
async fn production_accounts_do_not_open_the_replay_ledger() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let replay = root.join("replay");
    std::fs::create_dir(&replay).unwrap();
    let managed = router_with_account_root(
        AppState {
            data_root: replay.clone(),
            research_root: root.join("research"),
        },
        Default::default(),
        Some(root.clone()),
    );
    send(
        &managed,
        Method::POST,
        "/api/v1/accounts/subaccounts/entities",
        Some(json!({
            "account_id": "primary",
            "environment": "live",
            "currency": "USD",
            "verified_capital": "0"
        })),
        StatusCode::OK,
    )
    .await;
    let path = "/api/v1/accounts/subaccounts";
    let production = send(&app(&root, true), Method::GET, path, None, StatusCode::OK).await;
    assert_eq!(production["entities"][0]["account_id"], "primary");
    assert_eq!(production["entities"][0]["execution_enabled"], false);
    let simulated = send(&app(&replay, true), Method::GET, path, None, StatusCode::OK).await;
    assert_eq!(simulated["entities"], json!([]));
    assert!(!replay.join("private-subaccounts").exists());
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

    // A stale child confirmation must also roll back the temporary grant
    // proposed in that same transaction.
    let stale = send(
        &api,
        Method::POST,
        "/api/v1/execution/subaccounts/live_main/mode",
        Some(json!({
            "mode":"execution_enabled", "sub_account_id":"live_b",
            "strategy_version_ref":"live.beta@v1.0.0",
            "strategy_digest":"a".repeat(64), "binding_revision":1,
            "live_grant":{
                "operator":"ops-admin",
                "issued_ns":Utc::now().timestamp_nanos_opt().unwrap(),
                "ttl_ns":600_000_000_000_i64
            }
        })),
        StatusCode::CONFLICT,
    )
    .await;
    assert_eq!(stale["error"]["code"], "confirmation_mismatch");
    let denied = send(
        &api,
        Method::POST,
        "/api/v1/execution/subaccounts/live_main/mode",
        Some(json!({
            "mode":"signal_only", "sub_account_id":"live_b",
            "live_grant":{
                "operator":"ops-admin",
                "issued_ns":Utc::now().timestamp_nanos_opt().unwrap(),
                "ttl_ns":600_000_000_000_i64
            }
        })),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert_eq!(denied["error"]["code"], "live_grant_requires_enable");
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
    let armed_child = send(
        &api,
        Method::POST,
        "/api/v1/execution/subaccounts/live_main/mode",
        Some(json!({
            "mode":"execution_enabled", "sub_account_id":"live_b",
            "strategy_version_ref":"live.beta@v1.0.0",
            "strategy_digest":"b".repeat(64), "binding_revision":1
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(armed_child["sub_accounts"][0]["execution_enabled"], true);

    send(
        &api,
        Method::POST,
        "/api/v1/execution/subaccounts/paper_main/mode",
        Some(json!({ "mode": "execution_enabled" })),
        StatusCode::OK,
    )
    .await;
    for (sid, version) in [
        ("strat_a", "alpha.v1@v1.0.0"),
        ("strat_b", "beta.v1@v1.0.0"),
    ] {
        send(
            &api,
            Method::POST,
            "/api/v1/execution/subaccounts/paper_main/mode",
            Some(json!({ "sub_account_id": sid, "mode": "execution_enabled",
                          "strategy_version_ref": version, "strategy_digest": "a".repeat(64),
                          "binding_revision": 1 })),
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
    coord.record_backtest_or_simulation_attribution(
        "paper_main", venue_bucket="simulation", sub_account_id="strat_a",
        strategy_version_ref="alpha@v1", symbol="SYN.XNYS", event_ref="missing",
        at_ns=now_ns, filled_shares=1, fill_price="100", fee=None,
        realized_pnl=None, quote_known=False,
    )
    coord.record_backtest_or_simulation_attribution(
        "paper_main", venue_bucket="backtest", sub_account_id="strat_b",
        strategy_version_ref="beta@v1", symbol="SYN.XNYS", event_ref="stale",
        at_ns=now_ns, filled_shares=1, fill_price="100", fee="0",
        realized_pnl="1.25", quote_known=False,
    )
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

    let days = detail["daily_attribution_series"].as_array().unwrap();
    let paper_day = days
        .iter()
        .find(|row| row["date"] == "2023-11-14" && row["sub_account_id"] == "strat_a")
        .unwrap();
    assert_eq!(paper_day["attribution"]["paper"]["event_count"], 1);
    assert!(paper_day["attribution"]["paper"]["known_fees"].is_string());
    assert!(paper_day["attribution"]["paper"]["unrealized_pnl"].is_null());
    assert!(paper_day["attribution"]["live"]["net_realized_pnl"].is_null());
    assert_eq!(
        paper_day["attribution"]["live"]["completeness_status"],
        "empty"
    );
    assert!(days.iter().any(|row| row["sub_account_id"] == "strat_a"
        && row["attribution"]["simulation"]["completeness_status"] == "unknown"
        && row["attribution"]["simulation"]["net_realized_pnl"].is_null()));
    let unknown = &detail["attribution"]["simulation"];
    assert_eq!(unknown["completeness_status"], "unknown");
    assert_eq!(
        unknown["unknown_reasons"],
        json!(["missing_fee", "missing_quote", "missing_realized_pnl"])
    );
    assert!(unknown["net_realized_pnl"].is_null());
    assert!(detail["attribution"]["backtest"]["net_realized_pnl"].is_null());

    // 7 shares valued at the original midpoint plus the 13 unfilled buys.
    assert_eq!(
        detail["entity"]["risk_utilization"]["gross_exposure"],
        "1999.825"
    );
    let mut small = child_profile_json("small", "500");
    small["max_order_notional"] = json!("500");
    small["max_daily_loss"] = json!("50");
    let mut request = json!({"target":"sub_account","sub_account_id":"strat_a",
        "dry_run":true,"risk_profile":small});
    let preview = send(
        &api,
        Method::POST,
        "/api/v1/accounts/subaccounts/paper_main/bindings",
        Some(request.clone()),
        StatusCode::OK,
    )
    .await;
    assert_eq!(preview["valid"], false);
    assert_eq!(
        preview["state_breaches"],
        json!(["current_gross_exposure_exceeds_profile"])
    );
    request["dry_run"] = json!(false);
    let rejected = send(
        &api,
        Method::POST,
        "/api/v1/accounts/subaccounts/paper_main/bindings",
        Some(request),
        StatusCode::CONFLICT,
    )
    .await;
    assert_eq!(rejected["error"]["code"], "risk_profile_state_breach");

    // 7. Safe Strategy Switch FSM via API: begin while order is in-flight pauses old binding
    // and blocks complete (409 in_flight_orders_pending)!
    let sw_begin = send(
        &api,
        Method::POST,
        "/api/v1/execution/subaccounts/paper_main/strategy-switch",
        Some(json!({
            "sub_account_id": "strat_a",
            "action": "begin",
            "binding_revision": 1,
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

    // Retrying the same initial binding cannot erase a pending handoff.
    send(
        &api,
        Method::POST,
        "/api/v1/accounts/subaccounts/paper_main/bindings",
        Some(json!({"target":"sub_account","sub_account_id":"strat_a",
                    "strategy":{"strategy_id":"alpha.v1","strategy_version":"1.0.0",
                                "strategy_digest":"a".repeat(64)}})),
        StatusCode::OK,
    )
    .await;
    let sw_blocked = send(
        &api,
        Method::POST,
        "/api/v1/execution/subaccounts/paper_main/strategy-switch",
        Some(json!({
            "sub_account_id": "strat_a",
            "action": "complete",
            "binding_revision": 1,
            "new_strategy": {
                "strategy_id": "alpha.v2",
                "strategy_version": "2.0.0",
                "strategy_digest": "c".repeat(64)
            },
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

#[tokio::test]
async fn withdrawal_adjusts_peak_and_checks_the_bound_limits() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let api = app(&root, true);
    let entity = |amount: &str| {
        json!({"account_id":"paper_main","environment":"paper",
                                         "currency":"USD","verified_capital":amount})
    };
    let path = "/api/v1/accounts/subaccounts/entities";
    send(
        &api,
        Method::POST,
        path,
        Some(entity("100000")),
        StatusCode::OK,
    )
    .await;
    send(
        &api,
        Method::POST,
        "/api/v1/accounts/subaccounts/paper_main/bindings",
        Some(json!({"target":"entity","risk_profile":parent_profile_json("primary")})),
        StatusCode::OK,
    )
    .await;
    let view = send(
        &api,
        Method::POST,
        path,
        Some(entity("90000")),
        StatusCode::OK,
    )
    .await;
    assert_eq!(view["equity_peak"], "90000");
    assert_eq!(view["risk_utilization"]["current_drawdown_bps"], "0");
    send(
        &api,
        Method::POST,
        path,
        Some(entity("80000")),
        StatusCode::CONFLICT,
    )
    .await;
}

#[tokio::test]
async fn overview_and_inflight_orders_are_complete_across_former_limits() {
    use std::collections::BTreeSet;
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let api = app(&root, true);
    let base = "/api/v1/accounts/subaccounts";
    for i in (0..25).rev() {
        send(
            &api,
            Method::POST,
            &format!("{base}/entities"),
            Some(
                json!({"account_id":format!("alias{i:02}"),"environment":"paper",
                        "currency":"USD","verified_capital":"100000"}),
            ),
            StatusCode::OK,
        )
        .await;
    }
    let overview = send(&api, Method::GET, base, None, StatusCode::OK).await;
    let paper = send(
        &api,
        Method::GET,
        &format!("{base}?environment=paper"),
        None,
        StatusCode::OK,
    )
    .await;
    let selected = send(
        &api,
        Method::GET,
        &format!("{base}?account=alias24"),
        None,
        StatusCode::OK,
    )
    .await;
    let entities = overview["entities"].as_array().unwrap();
    assert_eq!(entities.len(), 25);
    for (i, account) in entities.iter().enumerate() {
        assert_eq!(account["account_id"], format!("alias{i:02}"));
    }
    assert_eq!(paper["entities"], overview["entities"]);
    assert_eq!(selected["entities"], json!([entities[24]]));
    send(
        &api,
        Method::POST,
        &format!("{base}/alias24/allocations"),
        Some(json!({"mode":"fixed","allocations":{"strat_a":"50000"}})),
        StatusCode::OK,
    )
    .await;
    let db =
        rusqlite::Connection::open(root.join("private-subaccounts/subaccounts.sqlite3")).unwrap();
    db.execute_batch(
        "WITH RECURSIVE ids(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM ids WHERE i < 101)
         INSERT INTO order_reservations
         SELECT 'child'||i, 'alias24', 'strat_a', 'SYM'||i, 'buy', 1, 0, '100','1','100','100',
                'submitted_open','2025-01-02',1,1,'parent','child',1,1 FROM ids;
         INSERT INTO coordinated_parent_orders
         SELECT 'parent'||tracking_id, account_id,'paper','cycle',instrument_symbol,side,
                quantity,filled_quantity,limit_price,multiplier,status,NULL,
                json_object('children',json_array(json_object(
                'sub_account_id',sub_account_id, 'child_tracking_id',tracking_id,
                'requested_quantity',quantity,'filled_quantity',filled_quantity,
                'apportioned_fee','0'))), '0','[]',1,1 FROM order_reservations;",
    )
    .unwrap();
    let detail = send(
        &api,
        Method::GET,
        &format!("{base}/alias24"),
        None,
        StatusCode::OK,
    )
    .await;
    let orders = detail["open_orders"].as_array().unwrap();
    let reservations = detail["active_reservations"].as_array().unwrap();
    assert_eq!((orders.len(), reservations.len()), (101, 101));
    let legs: BTreeSet<_> = orders
        .iter()
        .map(|v| v["children"][0]["child_tracking_id"].as_str().unwrap())
        .collect();
    assert_eq!(legs.len(), 101);
    assert_eq!(
        legs,
        reservations
            .iter()
            .map(|v| v["tracking_id"].as_str().unwrap())
            .collect()
    );
}

#[tokio::test]
async fn daily_attribution_pages_whole_days_per_child_without_losing_historical_fills() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let api = app(&root, true);
    let base = "/api/v1/accounts/subaccounts/history";
    send(
        &api, Method::POST, "/api/v1/accounts/subaccounts/entities",
        Some(json!({"account_id":"history","environment":"paper","currency":"USD","verified_capital":"100000"})),
        StatusCode::OK,
    ).await;
    let before = send(&api, Method::GET, base, None, StatusCode::OK).await;
    assert!(before.get("daily_attribution_series").is_none());
    let repo = Path::new(env!("CARGO_MANIFEST_DIR")).join("../..");
    let program = r#"
import os
from pathlib import Path
from fertile_finance.runtime.subaccount_coordinator import (
    SubAccountCoordinator, default_subaccounts_db_path,
)
path = default_subaccounts_db_path(Path(os.environ["TEST_DATA_ROOT"]), create_dir=False)
with SubAccountCoordinator(path, reset_execution_on_startup=False) as c:
    for i in range(1501):
        for child in ("alpha", "beta"):
            c.record_backtest_or_simulation_attribution(
                "history", venue_bucket="simulation", sub_account_id=child,
                strategy_version_ref="alpha@v1", symbol="SYN.XNYS", event_ref=f"{child}.{i}",
                at_ns=(1_546_300_800 + i * 86400) * 10**9, filled_shares=1, fill_price="1",
                fee="0.00000000000000000000000000000001", realized_pnl="0.09", quote_known=True,
            )
    # Late-arriving correction to a day on a page boundary.
    c.record_backtest_or_simulation_attribution(
        "history", venue_bucket="simulation", sub_account_id="alpha",
        strategy_version_ref="alpha@v1", symbol="SYN.XNYS", event_ref="extra",
        at_ns=(1_546_300_800 + 86400) * 10**9 + 1, filled_shares=1, fill_price="1",
        fee="0.00000000000000000000000000000002", realized_pnl="0.01", quote_known=True,
    )
"#;
    let result = Command::new("python3")
        .current_dir(&repo)
        .args(["-B", "-c", program])
        .env("PYTHONPATH", repo.join("python"))
        .env("TEST_DATA_ROOT", &root)
        .output()
        .unwrap();
    assert!(
        result.status.success(),
        "{}",
        String::from_utf8_lossy(&result.stderr)
    );
    for child in ["alpha", "beta"] {
        let uri = format!("{base}?daily_sub_account_id={child}&daily_limit=1500");
        let page = send(&api, Method::GET, &uri, None, StatusCode::OK).await;
        let rows = page["daily_attribution_series"].as_array().unwrap();
        assert_eq!(rows.len(), 1500);
        assert!(
            rows.windows(2)
                .all(|p| p[0]["date"].as_str() < p[1]["date"].as_str())
        );
        assert!(rows.iter().all(|r| r["sub_account_id"] == child));
        assert_eq!(rows[0]["date"], "2019-01-02");
        if child == "alpha" {
            let entry = &rows[0]["attribution"]["simulation"];
            assert_eq!(entry["event_count"], 2);
            assert_eq!(entry["known_fees"], "0.00000000000000000000000000000003");
            assert_eq!(entry["net_realized_pnl"], "0.1");
        }
        let next = page["daily_attribution_next_cursor"].as_str().unwrap();
        let older = send(
            &api,
            Method::GET,
            &format!("{uri}&daily_after={next}"),
            None,
            StatusCode::OK,
        )
        .await;
        assert_eq!(
            older["daily_attribution_series"].as_array().unwrap().len(),
            1
        );
        assert_eq!(older["daily_attribution_series"][0]["date"], "2019-01-01");
        assert!(older.get("daily_attribution_next_cursor").is_none());
        assert_eq!(older["attribution"], page["attribution"]);
    }
    for bad in [
        "daily_limit=0",
        "daily_limit=1501",
        "daily_sub_account_id=du1234",
        "daily_after=bad",
        "path=bad",
    ] {
        send(
            &api,
            Method::GET,
            &format!("{base}?{bad}"),
            None,
            StatusCode::BAD_REQUEST,
        )
        .await;
    }
}

#[tokio::test]
async fn exact_binding_confirmation_and_concurrent_handoffs_use_one_ledger_revision() {
    const DETAIL: &str = "/api/v1/accounts/subaccounts/ops";
    const BIND: &str = "/api/v1/accounts/subaccounts/ops/bindings";
    const MODE: &str = "/api/v1/execution/subaccounts/ops/mode";
    const SWITCH: &str = "/api/v1/execution/subaccounts/ops/strategy-switch";
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let api = app(&root, true);
    let post = |uri, body, status| send(&api, Method::POST, uri, Some(body), status);
    let (ok, conflict) = (StatusCode::OK, StatusCode::CONFLICT);
    let strategy = |digest: &str| {
        json!({
            "strategy_id":"alpha", "strategy_version":"1", "strategy_digest":digest.repeat(64)
        })
    };
    let arm = |digest: &str, revision| {
        json!({
            "mode":"execution_enabled", "sub_account_id":"leg",
            "strategy_version_ref":"alpha@v1","strategy_digest":digest.repeat(64),
            "binding_revision":revision
        })
    };
    let switch = |action: &str, digest: &str, revision| {
        let mut body = json!({
            "sub_account_id":"leg","action":action,"operator":"ops",
            "new_strategy":strategy(digest),"binding_revision":revision
        });
        if action == "complete" {
            body["handoff_mode"] = json!("retain_legacy");
        }
        body
    };
    let detail = || send(&api, Method::GET, DETAIL, None, ok);
    let signal_floor = || {
        rusqlite::Connection::open(root.join("private-subaccounts/subaccounts.sqlite3"))
            .unwrap()
            .query_row(
                "SELECT last_consumed_signal_ns FROM subaccount_strategy_bindings
                  WHERE account_id='ops' AND sub_account_id='leg'",
                [],
                |r| r.get::<_, i64>(0),
            )
            .unwrap()
    };

    post(
        "/api/v1/accounts/subaccounts/entities",
        json!({
            "account_id":"ops","environment":"paper","currency":"USD","verified_capital":"100000"
        }),
        ok,
    )
    .await;
    post(
        "/api/v1/accounts/subaccounts/ops/allocations",
        json!({"mode":"fixed","allocations":{"leg":"30000"}}),
        ok,
    )
    .await;
    post(
        BIND,
        json!({"target":"entity","risk_profile":parent_profile_json("parent")}),
        ok,
    )
    .await;
    post(SWITCH, switch("begin", "b", 1), conflict).await;
    post(
        BIND,
        json!({
            "target":"sub_account","sub_account_id":"leg",
            "risk_profile":child_profile_json("child", "30000"), "strategy":strategy("a")
        }),
        ok,
    )
    .await;
    let replacement =
        json!({"target":"sub_account","sub_account_id":"leg","strategy":strategy("b")});
    let refused = post(BIND, replacement, conflict).await;
    assert_eq!(refused["error"]["code"], "strategy_switch_required");
    let mut wrong_scope = arm("a", 1);
    wrong_scope
        .as_object_mut()
        .unwrap()
        .remove("sub_account_id");
    let denied = post(MODE, wrong_scope, conflict).await;
    assert_eq!(denied["error"]["code"], "confirmation_mismatch");
    let before_parent = Utc::now().timestamp_nanos_opt().unwrap();
    post(MODE, json!({"mode":"execution_enabled"}), ok).await;
    let parent_floor = signal_floor();
    assert!(parent_floor >= before_parent);
    for field in [
        "strategy_version_ref",
        "strategy_digest",
        "binding_revision",
    ] {
        let mut stale = arm("a", 1);
        stale.as_object_mut().unwrap().remove(field);
        let denied = post(MODE, stale, conflict).await;
        assert_eq!(denied["error"]["code"], "confirmation_mismatch");
    }
    let mut other = arm("a", 1);
    other["strategy_version_ref"] = json!("other@v1");
    post(MODE, other, conflict).await;
    post(MODE, arm("b", 1), conflict).await;
    post(MODE, arm("a", 2), conflict).await;
    assert_eq!(
        detail().await["entity"]["sub_accounts"][0]["execution_enabled"],
        false
    );
    assert_eq!(signal_floor(), parent_floor);
    let before_child = Utc::now().timestamp_nanos_opt().unwrap();
    post(MODE, arm("a", 1), ok).await;
    assert!(signal_floor() >= before_child);
    post(MODE, json!({"mode":"disabled"}), ok).await;
    let before_rearm = Utc::now().timestamp_nanos_opt().unwrap();
    post(MODE, json!({"mode":"execution_enabled"}), ok).await;
    assert!(signal_floor() >= before_rearm);
    for missing in ["binding_revision", "new_strategy"] {
        let mut legacy = switch("begin", "b", 1);
        legacy.as_object_mut().unwrap().remove(missing);
        post(SWITCH, legacy, conflict).await;
    }
    assert_eq!(
        detail().await["entity"]["sub_accounts"][0]["execution_enabled"],
        true
    );

    // Both callers observed revision one. Even the later transaction cannot
    // replace a pending target with a different run of the same version.
    let (b, c) = tokio::join!(
        request(&api, Method::POST, SWITCH, Some(switch("begin", "b", 1))),
        request(&api, Method::POST, SWITCH, Some(switch("begin", "c", 1))),
    );
    let (winner, loser, target, other) = if b.0 == ok {
        (b, c, "b", "c")
    } else {
        (c, b, "c", "b")
    };
    assert_eq!((winner.0, loser.0), (ok, conflict));
    assert_eq!(loser.1["error"]["code"], "switch_state_changed_read_first");
    assert_eq!(winner.1["pending_strategy_digest"], target.repeat(64));
    // Repeating the initial binding cannot cancel or replace the winner.
    for (digest, status) in [("a", ok), (target, conflict)] {
        post(
            BIND,
            json!({"target":"sub_account","sub_account_id":"leg","strategy":strategy(digest)}),
            status,
        )
        .await;
    }
    let current = detail().await;
    let child = &current["entity"]["sub_accounts"][0];
    assert_eq!(child["pending_strategy_digest"], target.repeat(64));
    assert_eq!(child["strategy_digest"], "a".repeat(64));
    assert_eq!(child["binding_revision"], 1);
    assert_eq!(child["execution_enabled"], false);
    post(MODE, arm("a", 1), conflict).await;
    post(SWITCH, switch("begin", target, 1), conflict).await;
    for action in ["complete", "abort"] {
        post(SWITCH, switch(action, other, 1), conflict).await;
        post(SWITCH, switch(action, target, 2), conflict).await;
        for missing in ["new_strategy", "binding_revision"] {
            let mut incomplete = switch(action, target, 1);
            incomplete.as_object_mut().unwrap().remove(missing);
            post(SWITCH, incomplete, conflict).await;
        }
    }
    let aborted = post(SWITCH, switch("abort", target, 1), ok).await;
    assert_eq!(aborted["binding_revision"], 2);
    assert_eq!(aborted["execution_mode"], "signal_only");
    assert_eq!(aborted["execution_enabled"], false);
    post(SWITCH, switch("begin", target, 2), ok).await;
    post(SWITCH, switch("complete", target, 1), conflict).await;
    let changed = post(SWITCH, switch("complete", target, 2), ok).await;
    assert_eq!(changed["binding_revision"], 3);
    assert_eq!(changed["execution_mode"], "signal_only");
    let after = detail().await;
    let child = &after["entity"]["sub_accounts"][0];
    assert_eq!(child["strategy_digest"], target.repeat(64));
    assert!(child["pending_strategy_digest"].is_null());
    assert_eq!(child["execution_enabled"], false);
    post(MODE, arm("a", 3), conflict).await;
    post(MODE, arm(target, 3), ok).await;
    post(SWITCH, switch("begin", "a", 3), ok).await;
    post(SWITCH, switch("complete", "a", 3), ok).await;
    // After A -> B -> A the name, version and digest match again. The earlier
    // approval is still stale. Older clients can always stop without a digest.
    post(MODE, arm("a", 1), conflict).await;
    post(SWITCH, switch("begin", target, 1), conflict).await;
    post(MODE, arm("a", 4), ok).await;
    for mode in ["signal_only", "disabled"] {
        let stopped = post(MODE, json!({"sub_account_id":"leg","mode":mode}), ok).await;
        assert_eq!(stopped["sub_accounts"][0]["execution_enabled"], false);
    }
}

#[tokio::test]
async fn allocating_another_child_does_not_withdraw_reinvested_gains() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let api = app(&root, true);
    let base = "/api/v1/accounts/subaccounts";
    send(&api,Method::POST,&format!("{base}/entities"),Some(json!({
        "account_id":"paper_main","environment":"paper","currency":"USD","verified_capital":"500"
    })),StatusCode::OK).await;
    let path = format!("{base}/paper_main/allocations");
    send(
        &api,
        Method::POST,
        &path,
        Some(json!({"mode":"fixed","allocations":{"leg_a":"100","leg_b":"300"}})),
        StatusCode::OK,
    )
    .await;
    let db =
        rusqlite::Connection::open(root.join("private-subaccounts/subaccounts.sqlite3")).unwrap();
    db.execute_batch("UPDATE virtual_sub_accounts SET available_cash='10',realized_pnl='20',gross_realized_pnl='20' WHERE sub_account_id='leg_a';
        INSERT INTO sub_account_lots(account_id,bucket_id,fill_id,at_ms,instrument_symbol,asset,currency,multiplier,remaining_qty,entry_price,entry_fee_remaining)
        VALUES('paper_main','leg_a','synthetic',1,'SYN.XNYS','etf','USD','1','1','110','0');").unwrap();
    let result = send(
        &api,
        Method::POST,
        &path,
        Some(json!({"mode":"fixed","merge":true,"allocations":{"leg_b":"310"}})),
        StatusCode::OK,
    )
    .await;
    assert_eq!(result["allocated_capital"], "410");
    assert_eq!(result["unallocated_cash"], "90");
    for (merge, allocations) in [
        (true, json!({"leg_a":"99"})),
        (false, json!({"leg_b":"310"})),
    ] {
        let denied = send(
            &api,
            Method::POST,
            &path,
            Some(json!({"mode":"fixed","merge":merge,"allocations":allocations})),
            StatusCode::CONFLICT,
        )
        .await;
        assert_eq!(denied["error"]["code"], "allocation_below_committed");
    }
}

#[tokio::test]
async fn margin_broker_valuation_funding_reasons_poller_merge_and_channel_isolation() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().canonicalize().unwrap();
    let api = app(&root, true);
    let base = "/api/v1/accounts/subaccounts";
    let now_ms = Utc::now().timestamp_millis();

    // 1. Margin entity onboarded with holdings, NetLiquidation > 0, and negative cash (< 0).
    let margin_created = send(
        &api,
        Method::POST,
        &format!("{base}/entities"),
        Some(json!({
            "account_id": "paper_margin",
            "environment": "paper",
            "currency": "USD",
            "verified_capital": "0",
            "initial_funding_verified": false,
            "initial_funding_reason": "account_type_not_cash",
            "broker_valuation": {
                "as_of_ms": now_ms - 5_000,
                "max_age_ms": 360_000,
                "account_type": "margin",
                "base_currency": "USD",
                "net_liquidation": "142850.37",
                "cash_balance": "-38419.63",
                "settled_cash": "-38419.63",
                "available_funds": "64120.5",
                "excess_liquidity": "59800.25",
                "unrealized_pnl": "11230",
                "position_count": 2,
                "open_order_count": 0
            }
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(margin_created["verified_capital"], "0");
    assert_eq!(margin_created["allocated_capital"], "0");
    assert_eq!(margin_created["unallocated_cash"], "0");
    assert_eq!(margin_created["execution_enabled"], false);
    assert_eq!(margin_created["broker_valuation"]["freshness"], "fresh");
    assert_eq!(margin_created["broker_valuation"]["complete"], true);
    assert_eq!(margin_created["broker_valuation"]["account_type"], "margin");
    assert_eq!(margin_created["broker_valuation"]["base_currency"], "USD");
    assert_eq!(
        margin_created["broker_valuation"]["net_liquidation"],
        "142850.37"
    );
    assert_eq!(
        margin_created["broker_valuation"]["cash_balance"],
        "-38419.63"
    );
    assert_eq!(
        margin_created["broker_valuation"]["settled_cash"],
        "-38419.63"
    );
    assert_eq!(
        margin_created["broker_valuation"]["available_funds"],
        "64120.5"
    );
    assert_eq!(
        margin_created["broker_valuation"]["excess_liquidity"],
        "59800.25"
    );
    assert_eq!(
        margin_created["broker_valuation"]["unrealized_pnl"],
        "11230"
    );
    assert_eq!(margin_created["broker_valuation"]["position_count"], 2);
    assert_eq!(margin_created["initial_funding"]["status"], "unverified");
    assert_eq!(margin_created["initial_funding"]["verified"], false);
    assert_eq!(
        margin_created["initial_funding"]["reason"],
        "account_type_not_cash"
    );
    assert_eq!(margin_created["reconciliation"]["invariant_holds"], true);
    assert_eq!(
        margin_created["reconciliation"]["internal_tree_status"],
        "zero_capital_placeholder"
    );
    assert_eq!(margin_created["reconciliation"]["broker_reconciled"], false);
    assert_eq!(
        margin_created["reconciliation"]["broker_status"],
        "unverified_funding"
    );
    assert_eq!(margin_created["reconciliation"]["clean"], false);
    assert_eq!(
        margin_created["reconciliation"]["reason"],
        "initial_funding_unverified"
    );
    let blocks = margin_created["block_reasons"].as_array().unwrap();
    assert!(blocks.iter().any(|b| b == "initial_funding_unverified"));
    assert!(!blocks.iter().any(|b| b == "entity_reconciliation_conflict"));

    // Margin NLV/buying power is never allocatable, risk profiles cannot exceed 0 verified_capital,
    // and enabling execution is rejected with explicit initial_funding_unverified.
    let over_alloc = send(
        &api,
        Method::POST,
        &format!("{base}/paper_margin/allocations"),
        Some(json!({"mode": "fixed", "allocations": {"obs": "1000"}})),
        StatusCode::CONFLICT,
    )
    .await;
    assert_eq!(over_alloc["error"]["code"], "over_allocation");
    send(
        &api,
        Method::POST,
        &format!("{base}/paper_margin/allocations"),
        Some(json!({"mode": "fixed", "allocations": {"obs": "0"}})),
        StatusCode::OK,
    )
    .await;
    let blocked_prof = send(
        &api,
        Method::POST,
        &format!("{base}/paper_margin/bindings"),
        Some(json!({
            "target": "entity",
            "risk_profile": parent_profile_json("margin_parent")
        })),
        StatusCode::CONFLICT,
    )
    .await;
    assert_eq!(
        blocked_prof["error"]["code"],
        "parent_child_dominance_violation"
    );
    let blocked_exec = send(
        &api,
        Method::POST,
        "/api/v1/execution/subaccounts/paper_margin/mode",
        Some(json!({"mode": "execution_enabled"})),
        StatusCode::CONFLICT,
    )
    .await;
    assert_eq!(blocked_exec["error"]["code"], "initial_funding_unverified");

    // Browser Origin header and float JSON numbers are rejected on broker-valuation endpoint.
    let cors_resp = api
        .clone()
        .oneshot(
            Request::post(format!("{base}/paper_margin/broker-valuation"))
                .header("origin", "http://localhost:5173")
                .header("content-type", "application/json")
                .body(Body::from(
                    serde_json::to_vec(&json!({"as_of_ms": now_ms})).unwrap(),
                ))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(cors_resp.status(), StatusCode::FORBIDDEN);
    send(
        &api,
        Method::POST,
        &format!("{base}/paper_margin/broker-valuation"),
        Some(json!({
            "as_of_ms": now_ms - 4_000,
            "net_liquidation": 142850.37
        })),
        StatusCode::BAD_REQUEST,
    )
    .await;

    // 2. Negative NetLiquidation is preserved accurately without clamping to "0".
    let neg_nlv = send(
        &api,
        Method::POST,
        &format!("{base}/paper_margin/broker-valuation"),
        Some(json!({
            "as_of_ms": now_ms - 3_000,
            "max_age_ms": 360_000,
            "account_type": "margin",
            "base_currency": "USD",
            "net_liquidation": "-9412.88",
            "cash_balance": "-52100.12",
            "settled_cash": "-52100.12",
            "available_funds": "-4300.5",
            "excess_liquidity": "-6100.75",
            "unrealized_pnl": "-18200",
            "position_count": 1,
            "open_order_count": 0,
            "initial_funding_reason": "account_type_not_cash"
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(neg_nlv["verified_capital"], "0");
    assert_eq!(neg_nlv["broker_valuation"]["net_liquidation"], "-9412.88");
    assert_eq!(neg_nlv["broker_valuation"]["cash_balance"], "-52100.12");
    assert_eq!(neg_nlv["broker_valuation"]["available_funds"], "-4300.5");
    assert_eq!(neg_nlv["broker_valuation"]["excess_liquidity"], "-6100.75");
    assert_eq!(
        neg_nlv["initial_funding"]["reason"],
        "account_type_not_cash"
    );

    // 3. Missing, incomplete, and stale snapshots are explicitly distinguished.
    let missing_ent = send(
        &api,
        Method::POST,
        &format!("{base}/entities"),
        Some(json!({
            "account_id": "paper_pending",
            "environment": "paper",
            "currency": "USD",
            "verified_capital": "0"
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(missing_ent["broker_valuation"]["freshness"], "missing");
    assert_eq!(missing_ent["broker_valuation"]["complete"], false);
    assert!(missing_ent["broker_valuation"]["net_liquidation"].is_null());
    assert_eq!(missing_ent["initial_funding"]["reason"], "snapshot_missing");
    assert_eq!(
        missing_ent["reconciliation"]["broker_status"],
        "unverified_funding"
    );

    let incomplete_ent = send(
        &api,
        Method::POST,
        &format!("{base}/paper_pending/broker-valuation"),
        Some(json!({
            "as_of_ms": now_ms - 500_000,
            "max_age_ms": 600_000,
            "account_type": "cash",
            "base_currency": "USD",
            "net_liquidation": "500",
            "cash_balance": "500"
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(incomplete_ent["broker_valuation"]["freshness"], "fresh");
    assert_eq!(incomplete_ent["broker_valuation"]["complete"], false);
    assert_eq!(
        incomplete_ent["broker_valuation"]["missing_fields"],
        json!(["available_funds", "excess_liquidity"])
    );
    assert_eq!(
        incomplete_ent["initial_funding"]["reason"],
        "snapshot_incomplete"
    );

    let stale_ent = send(
        &api,
        Method::POST,
        &format!("{base}/paper_pending/broker-valuation"),
        Some(json!({
            "as_of_ms": now_ms - 400_000,
            "max_age_ms": 120_000,
            "account_type": "cash",
            "base_currency": "USD",
            "net_liquidation": "500",
            "cash_balance": "500",
            "settled_cash": "500",
            "available_funds": "500",
            "excess_liquidity": "500"
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(stale_ent["broker_valuation"]["freshness"], "stale");
    assert_eq!(stale_ent["broker_valuation"]["complete"], true);
    assert_eq!(stale_ent["initial_funding"]["reason"], "snapshot_stale");
    assert_eq!(
        stale_ent["reconciliation"]["broker_status"],
        "unverified_funding"
    );

    // Verified Cash entity without a snapshot yet reports pending_broker_snapshot, then stale_broker_snapshot when stale.
    let funded_no_snap = send(
        &api,
        Method::POST,
        &format!("{base}/entities"),
        Some(json!({
            "account_id": "paper_cash_aged",
            "environment": "paper",
            "currency": "USD",
            "verified_capital": "50000"
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(funded_no_snap["initial_funding"]["verified"], true);
    assert_eq!(
        funded_no_snap["reconciliation"]["broker_status"],
        "pending_broker_snapshot"
    );
    let funded_stale_snap = send(
        &api,
        Method::POST,
        &format!("{base}/paper_cash_aged/broker-valuation"),
        Some(json!({
            "as_of_ms": now_ms - 400_000,
            "max_age_ms": 120_000,
            "account_type": "cash",
            "base_currency": "USD",
            "net_liquidation": "50000",
            "cash_balance": "50000",
            "settled_cash": "50000",
            "available_funds": "50000",
            "excess_liquidity": "50000"
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(
        funded_stale_snap["reconciliation"]["broker_status"],
        "stale_broker_snapshot"
    );

    // 4. True zero fresh snapshot is distinct from missing/stale.
    let zero_ent = send(
        &api,
        Method::POST,
        &format!("{base}/entities"),
        Some(json!({
            "account_id": "paper_zero",
            "environment": "paper",
            "currency": "USD",
            "verified_capital": "0",
            "initial_funding_verified": false,
            "initial_funding_reason": "zero_cash_balance",
            "broker_valuation": {
                "as_of_ms": now_ms - 2_000,
                "max_age_ms": 360_000,
                "account_type": "cash",
                "base_currency": "USD",
                "net_liquidation": "0",
                "cash_balance": "0",
                "settled_cash": "0",
                "available_funds": "0",
                "excess_liquidity": "0",
                "unrealized_pnl": "0",
                "position_count": 0,
                "open_order_count": 0
            }
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(zero_ent["broker_valuation"]["freshness"], "fresh");
    assert_eq!(zero_ent["broker_valuation"]["complete"], true);
    assert_eq!(zero_ent["broker_valuation"]["net_liquidation"], "0");
    assert_eq!(zero_ent["broker_valuation"]["cash_balance"], "0");
    assert_eq!(zero_ent["broker_valuation"]["available_funds"], "0");
    assert_eq!(zero_ent["broker_valuation"]["excess_liquidity"], "0");
    assert_eq!(zero_ent["initial_funding"]["reason"], "zero_cash_balance");

    // 5 & 7. USD Cash verified Live entity with allocations; valuation refresh preserves allocations and disabled switch.
    let live_cash = send(
        &api,
        Method::POST,
        &format!("{base}/entities"),
        Some(json!({
            "account_id": "live_cash",
            "environment": "live",
            "currency": "USD",
            "verified_capital": "100000",
            "initial_funding_verified": true,
            "broker_reconciled": true,
            "broker_valuation": {
                "as_of_ms": now_ms - 4_000,
                "max_age_ms": 360_000,
                "account_type": "cash",
                "base_currency": "USD",
                "net_liquidation": "100000",
                "cash_balance": "100000",
                "settled_cash": "100000",
                "available_funds": "100000",
                "excess_liquidity": "100000",
                "unrealized_pnl": "0",
                "position_count": 0,
                "open_order_count": 0
            }
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(live_cash["verified_capital"], "100000");
    assert_eq!(live_cash["initial_funding"]["status"], "verified");
    assert_eq!(live_cash["initial_funding"]["verified"], true);
    assert!(live_cash["initial_funding"]["reason"].is_null());
    assert_eq!(
        live_cash["reconciliation"]["internal_tree_status"],
        "balanced"
    );
    assert_eq!(live_cash["reconciliation"]["broker_reconciled"], true);
    assert_eq!(live_cash["reconciliation"]["broker_status"], "reconciled");

    send(
        &api,
        Method::POST,
        &format!("{base}/live_cash/allocations"),
        Some(json!({
            "mode": "fixed",
            "allocations": {"alpha": "60000", "beta": "30000"}
        })),
        StatusCode::OK,
    )
    .await;
    let refreshed_live = send(
        &api,
        Method::POST,
        &format!("{base}/live_cash/broker-valuation"),
        Some(json!({
            "as_of_ms": now_ms - 2_000,
            "max_age_ms": 360_000,
            "account_type": "cash",
            "base_currency": "USD",
            "net_liquidation": "104500.75",
            "cash_balance": "100000",
            "settled_cash": "100000",
            "available_funds": "100000",
            "excess_liquidity": "100000",
            "unrealized_pnl": "4500.75",
            "position_count": 1,
            "open_order_count": 0,
            "broker_reconciled": true
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(refreshed_live["verified_capital"], "100000");
    assert_eq!(refreshed_live["allocated_capital"], "90000");
    assert_eq!(refreshed_live["unallocated_cash"], "10000");
    assert_eq!(refreshed_live["execution_enabled"], false);
    assert_eq!(
        refreshed_live["broker_valuation"]["net_liquidation"],
        "104500.75"
    );
    assert_eq!(
        refreshed_live["reconciliation"]["internal_tree_status"],
        "balanced"
    );
    assert_eq!(refreshed_live["reconciliation"]["broker_reconciled"], false);
    assert_eq!(
        refreshed_live["reconciliation"]["broker_status"],
        "discrepancy"
    );
    assert_eq!(
        refreshed_live["sub_accounts"][0]["allocated_capital"],
        "60000"
    );
    assert_eq!(
        refreshed_live["sub_accounts"][1]["allocated_capital"],
        "30000"
    );

    let aligned_live = send(
        &api,
        Method::POST,
        &format!("{base}/live_cash/broker-valuation"),
        Some(json!({
            "as_of_ms": now_ms - 1_500,
            "max_age_ms": 360_000,
            "account_type": "cash",
            "base_currency": "USD",
            "net_liquidation": "100000",
            "cash_balance": "100000",
            "settled_cash": "100000",
            "available_funds": "100000",
            "excess_liquidity": "100000",
            "unrealized_pnl": "0",
            "position_count": 0,
            "open_order_count": 0,
            "broker_reconciled": true
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(aligned_live["reconciliation"]["broker_reconciled"], true);
    assert_eq!(
        aligned_live["reconciliation"]["broker_status"],
        "reconciled"
    );

    // 6. Real Python accounts.store writes private-accounts/ledger.sqlite3 -> verify AccountSummary
    // settled_cash/excess_liquidity AND EntityAccountView poller merge + strict Paper/Live isolation.
    let py_poller = Command::new("python3")
        .current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/../.."))
        .env_clear()
        .env("PATH", std::env::var_os("PATH").unwrap())
        .env("PYTHONNOUSERSITE", "1")
        .env("PYTHONPATH", "python")
        .args([
            "-B",
            "-c",
            r#"
import sys
from decimal import Decimal
from pathlib import Path
from fertile_finance.domain.accounting import Balance, Instrument, Position
from fertile_finance.runtime.accounts import store
from fertile_finance.runtime.accounts.inputs import Account, Snapshot

root = Path(sys.argv[1]).resolve()
now_ms = int(sys.argv[2])

paper_plan = Account("paper_margin", "ibkr", "paper", "margin", "USD", ibkr_account="DU***")
# Deliberately configure id="live_cash" with mode="paper" in the read-only poller
# to prove live_cash (entity environment="live") strictly rejects cross-channel rows.
wrong_channel_plan = Account("live_cash", "ibkr", "paper", "margin", "USD", ibkr_account="DU***")

spy = Instrument("SPY", "etf", "USD")
paper_bal = Balance(
    at=now_ms - 500,
    currency="USD",
    equity=Decimal("145000.12"),
    cash=Decimal("-37900.88"),
    available=Decimal("65200.25"),
    unrealized=Decimal("12400"),
    positions=[
        Position(
            instrument=spy,
            quantity=Decimal("300"),
            cost=Decimal("568.336667"),
            mark=Decimal("609.67"),
            value=Decimal("182901"),
            unrealized=Decimal("12400"),
        )
    ],
    settled_cash=Decimal("-37900.88"),
    excess_liquidity=Decimal("61000.5"),
)
wrong_bal = Balance(
    at=now_ms - 100,
    currency="USD",
    equity=Decimal("999999"),
    cash=Decimal("-50000"),
    positions=[],
    available=Decimal("500000"),
    settled_cash=Decimal("-50000"),
    excess_liquidity=Decimal("450000"),
)

with store.writer(root) as db:
    store.configure(db, [paper_plan, wrong_channel_plan], 120)
    store.commit(db, paper_plan, Snapshot("subj_paper_margin", paper_bal), root, now_ms - 400)
    store.commit(db, wrong_channel_plan, Snapshot("subj_wrong_channel", wrong_bal), root, now_ms - 50)
"#,
            root.to_str().unwrap(),
            &now_ms.to_string(),
        ])
        .output()
        .unwrap();
    assert!(
        py_poller.status.success(),
        "python store publish failed: stdout={} stderr={}",
        String::from_utf8_lossy(&py_poller.stdout),
        String::from_utf8_lossy(&py_poller.stderr)
    );

    let acct_overview = send(
        &api,
        Method::GET,
        "/api/v1/accounts?account=paper_margin",
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(acct_overview["accounts"][0]["equity"], "145000.12");
    assert_eq!(acct_overview["accounts"][0]["cash"], "-37900.88");
    assert_eq!(acct_overview["accounts"][0]["settled_cash"], "-37900.88");
    assert_eq!(acct_overview["accounts"][0]["margin_available"], "65200.25");
    assert_eq!(acct_overview["accounts"][0]["excess_liquidity"], "61000.5");

    let overview = send(&api, Method::GET, base, None, StatusCode::OK).await;
    let entities = overview["entities"].as_array().unwrap();
    let paper_margin_view = entities
        .iter()
        .find(|e| e["account_id"] == "paper_margin")
        .unwrap();
    assert_eq!(paper_margin_view["verified_capital"], "0");
    assert_eq!(
        paper_margin_view["broker_valuation"]["net_liquidation"],
        "145000.12"
    );
    assert_eq!(
        paper_margin_view["broker_valuation"]["cash_balance"],
        "-37900.88"
    );
    assert_eq!(
        paper_margin_view["broker_valuation"]["settled_cash"],
        "-37900.88"
    );
    assert_eq!(
        paper_margin_view["broker_valuation"]["available_funds"],
        "65200.25"
    );
    assert_eq!(
        paper_margin_view["broker_valuation"]["excess_liquidity"],
        "61000.5"
    );
    assert_eq!(paper_margin_view["broker_valuation"]["position_count"], 1);
    assert_eq!(
        paper_margin_view["initial_funding"]["reason"],
        "account_type_not_cash"
    );
    assert_eq!(
        paper_margin_view["reconciliation"]["internal_tree_status"],
        "zero_capital_placeholder"
    );
    assert_eq!(
        paper_margin_view["reconciliation"]["broker_reconciled"],
        false
    );

    let live_cash_view = entities
        .iter()
        .find(|e| e["account_id"] == "live_cash")
        .unwrap();
    // Cross-channel paper row for live_cash was NOT merged into live_cash!
    assert_eq!(live_cash_view["environment"], "live");
    assert_eq!(live_cash_view["verified_capital"], "100000");
    assert_eq!(
        live_cash_view["broker_valuation"]["net_liquidation"],
        "100000"
    );
    assert_eq!(live_cash_view["broker_valuation"]["account_type"], "cash");
    assert_eq!(live_cash_view["initial_funding"]["verified"], true);
    assert_eq!(live_cash_view["reconciliation"]["broker_reconciled"], true);

    // Detail endpoint returns identical valuation, funding, and reconciliation views.
    let margin_detail = send(
        &api,
        Method::GET,
        &format!("{base}/paper_margin"),
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(
        margin_detail["entity"]["broker_valuation"]["net_liquidation"],
        "145000.12"
    );
    assert_eq!(
        margin_detail["entity"]["initial_funding"]["reason"],
        "account_type_not_cash"
    );

    // Python SubAccountCoordinator reads the exact same subaccounts.sqlite3 row cleanly.
    let py_check = Command::new("python3")
        .current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/../.."))
        .env("PYTHONPATH", "python")
        .args([
            "-B",
            "-c",
            r#"
import sys
from decimal import Decimal
from fertile_finance.runtime.subaccount_coordinator import SubAccountCoordinator

with SubAccountCoordinator(sys.argv[1]) as coord:
    m = coord.inspect_entity_broker_valuation("paper_margin")
    assert m.net_liquidation == Decimal("-9412.88"), m
    assert m.initial_funding_verified is False, m
    assert m.initial_funding_reason == "account_type_not_cash", m
    assert m.internal_tree_status == "zero_capital_placeholder", m
    assert m.broker_reconciled is False, m
    c = coord.inspect_entity_broker_valuation("live_cash")
    assert c.net_liquidation == Decimal("100000"), c
    assert c.initial_funding_verified is True, c
    assert c.internal_tree_status == "balanced", c
    assert c.broker_reconciled is True, c
"#,
            root.join("private-subaccounts/subaccounts.sqlite3")
                .to_str()
                .unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        py_check.status.success(),
        "python interop failed: stdout={} stderr={}",
        String::from_utf8_lossy(&py_check.stdout),
        String::from_utf8_lossy(&py_check.stderr)
    );
}

#[tokio::test]
async fn persistent_live_authorization_switch_idempotency_over_8h_and_python_interop() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let api = app(&root, true);
    let base = "/api/v1/accounts/subaccounts";
    let now_ns = Utc::now().timestamp_nanos_opt().unwrap();
    let now_ms = now_ns / 1_000_000;

    // 1. Register isolated Live and Paper entities with verified cash capital.
    for (aid, env) in [("live_persist", "live"), ("paper_persist", "paper")] {
        send(
            &api,
            Method::POST,
            &format!("{base}/entities"),
            Some(json!({
                "account_id": aid,
                "environment": env,
                "currency": "USD",
                "verified_capital": "100000",
                "read_only_market_gateway": true,
                "preflight_passed": env == "live",
                "preflight_digest": (env == "live").then(|| "f".repeat(64)),
                "initial_funding_verified": true,
                "broker_reconciled": true,
                "broker_valuation": {
                    "account_type": "cash",
                    "base_currency": "USD",
                    "net_liquidation": "100000",
                    "cash_balance": "100000",
                    "settled_cash": "100000",
                    "available_funds": "100000",
                    "excess_liquidity": "100000",
                    "as_of_ms": now_ms,
                    "broker_reconciled": true
                }
            })),
            StatusCode::OK,
        )
        .await;
        send(
            &api,
            Method::POST,
            &format!("{base}/{aid}/allocations"),
            Some(json!({ "mode": "fixed", "allocations": { "sub_one": "50000" } })),
            StatusCode::OK,
        )
        .await;
        send(
            &api,
            Method::POST,
            &format!("{base}/{aid}/bindings"),
            Some(json!({
                "target": "entity",
                "risk_profile": {
                    "risk_profile_id": format!("{aid}-parent"),
                    "version": 1,
                    "max_order_notional": "25000",
                    "max_gross_exposure": "80000",
                    "max_daily_buy_notional": "60000",
                    "max_daily_orders": 20,
                    "max_daily_loss": "5000",
                    "max_drawdown_bps": "1500",
                    "max_quote_age_ns": 60_000_000_000_i64,
                    "max_signal_age_ns": 60_000_000_000_i64,
                    "max_symbol_notional": "40000",
                    "max_symbol_weight": "0.50"
                }
            })),
            StatusCode::OK,
        )
        .await;
        send(
            &api,
            Method::POST,
            &format!("{base}/{aid}/bindings"),
            Some(json!({
                "target": "sub_account",
                "sub_account_id": "sub_one",
                "risk_profile": {
                    "risk_profile_id": format!("{aid}-child"),
                    "version": 1,
                    "max_order_notional": "10000",
                    "max_gross_exposure": "30000",
                    "max_daily_buy_notional": "25000",
                    "max_daily_orders": 10,
                    "max_daily_loss": "2000",
                    "max_drawdown_bps": "1000",
                    "max_quote_age_ns": 30_000_000_000_i64,
                    "max_signal_age_ns": 30_000_000_000_i64,
                    "max_symbol_notional": "20000",
                    "max_symbol_weight": "0.50"
                },
                "strategy": {
                    "strategy_id": "persist.alpha",
                    "strategy_version": "1.0.0",
                    "strategy_digest": "a".repeat(64)
                }
            })),
            StatusCode::OK,
        )
        .await;
    }

    // Bind IBKR identity subject to live_persist so non-transferability is verified end-to-end.
    let db_path = root.join("private-subaccounts/subaccounts.sqlite3");
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute(
            "CREATE TABLE IF NOT EXISTS ibkr_entity_bindings (
                subject TEXT PRIMARY KEY,
                account_id TEXT NOT NULL UNIQUE,
                enrollment_digest TEXT NOT NULL
             )",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO ibkr_entity_bindings (subject, account_id, enrollment_digest)
             VALUES (?1, 'live_persist', ?2)",
            rusqlite::params!["1".repeat(32), "e".repeat(64)],
        )
        .unwrap();
    }

    // 2. Default closed & legacy temporary validation guards remain strict.
    let initial = send(
        &api,
        Method::GET,
        &format!("{base}/live_persist"),
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(initial["entity"]["live_authorized"], false);
    assert_eq!(initial["entity"]["live_grant_persistent"], false);
    assert_eq!(initial["entity"]["live_grant_mode"], "none");
    assert!(initial["entity"]["live_grant_expires_ns"].is_null());

    let missing_ttl = send(
        &api,
        Method::POST,
        "/api/v1/execution/subaccounts/live_persist/mode",
        Some(json!({
            "mode": "execution_enabled",
            "live_grant": {
                "operator": "owner-admin",
                "issued_ns": Utc::now().timestamp_nanos_opt().unwrap()
            }
        })),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert_eq!(missing_ttl["error"]["code"], "invalid_ttl_ns");

    let over_8h_temp = send(
        &api,
        Method::POST,
        "/api/v1/execution/subaccounts/live_persist/mode",
        Some(json!({
            "mode": "execution_enabled",
            "live_grant": {
                "operator": "owner-admin",
                "issued_ns": Utc::now().timestamp_nanos_opt().unwrap(),
                "ttl_ns": 9 * 3600 * 1_000_000_000_i64,
                "persistent": false
            }
        })),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert_eq!(over_8h_temp["error"]["code"], "invalid_ttl_ns");

    // Paper channel strictly rejects live_grant.
    let paper_grant_err = send(
        &api,
        Method::POST,
        "/api/v1/execution/subaccounts/paper_persist/mode",
        Some(json!({
            "mode": "execution_enabled",
            "live_grant": {
                "operator": "owner-admin",
                "issued_ns": Utc::now().timestamp_nanos_opt().unwrap(),
                "persistent": true
            }
        })),
        StatusCode::BAD_REQUEST,
    )
    .await;
    assert_eq!(
        paper_grant_err["error"]["code"],
        "live_environment_required"
    );

    // Enable Paper independently.
    send(
        &api,
        Method::POST,
        "/api/v1/execution/subaccounts/paper_persist/mode",
        Some(json!({ "mode": "execution_enabled" })),
        StatusCode::OK,
    )
    .await;

    // 3. Enable persistent Live trade authorization without ttl_ns; verify idempotent repeat.
    let issued_1 = Utc::now().timestamp_nanos_opt().unwrap();
    let live_enabled = send(
        &api,
        Method::POST,
        "/api/v1/execution/subaccounts/live_persist/mode",
        Some(json!({
            "mode": "execution_enabled",
            "live_grant": {
                "operator": "owner-admin",
                "issued_ns": issued_1,
                "persistent": true
            }
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(live_enabled["execution_enabled"], true);
    assert_eq!(live_enabled["live_authorized"], true);
    assert_eq!(live_enabled["live_grant_persistent"], true);
    assert_eq!(live_enabled["live_grant_mode"], "persistent");
    assert!(live_enabled["live_grant_expires_ns"].is_null());

    // Idempotent repeat enable succeeds and keeps persistent authorization intact.
    let live_enabled_retry = send(
        &api,
        Method::POST,
        "/api/v1/execution/subaccounts/live_persist/mode",
        Some(json!({
            "mode": "execution_enabled",
            "live_grant": {
                "operator": "owner-admin",
                "issued_ns": Utc::now().timestamp_nanos_opt().unwrap(),
                "persistent": true
            }
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(live_enabled_retry["live_authorized"], true);
    assert_eq!(live_enabled_retry["live_grant_persistent"], true);
    assert_eq!(live_enabled_retry["live_grant_mode"], "persistent");
    assert!(live_enabled_retry["live_grant_expires_ns"].is_null());

    // 4. Backdate persistent grant by 48 hours (> 8h) and prove it remains valid for reads, subaccount arming, and Python interop!
    let forty_eight_hours_ns = 48 * 3600 * 1_000_000_000_i64;
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute(
            "UPDATE entity_live_grants SET issued_ns = issued_ns - ?1, armed_ns = armed_ns - ?1 WHERE account_id = 'live_persist'",
            [forty_eight_hours_ns],
        )
        .unwrap();
    }
    let after_48h = send(
        &api,
        Method::GET,
        &format!("{base}/live_persist"),
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(after_48h["entity"]["live_authorized"], true);
    assert_eq!(after_48h["entity"]["live_grant_persistent"], true);
    assert_eq!(after_48h["entity"]["live_grant_mode"], "persistent");
    assert!(after_48h["entity"]["live_grant_expires_ns"].is_null());

    let sub_armed = send(
        &api,
        Method::POST,
        "/api/v1/execution/subaccounts/live_persist/mode",
        Some(json!({
            "sub_account_id": "sub_one",
            "mode": "execution_enabled",
            "strategy_version_ref": "persist.alpha@v1.0.0",
            "strategy_digest": "a".repeat(64),
            "binding_revision": 1
        })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(sub_armed["sub_accounts"][0]["execution_enabled"], true);

    // Pausing Live entity to signal_only stops execution while preserving persistent authorization choice.
    let paused = send(
        &api,
        Method::POST,
        "/api/v1/execution/subaccounts/live_persist/mode",
        Some(json!({ "mode": "signal_only" })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(paused["execution_enabled"], false);
    assert_eq!(paused["live_authorized"], true);
    assert_eq!(paused["live_grant_persistent"], true);
    assert_eq!(paused["live_grant_mode"], "persistent");
    assert!(
        paused["block_reasons"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v == "entity_execution_disabled")
    );

    // Python SubAccountCoordinator sees the exact same persistent grant across process boundary (+72h clock).
    let py_check = Command::new("python3")
        .current_dir(concat!(env!("CARGO_MANIFEST_DIR"), "/../.."))
        .env("PYTHONPATH", "python")
        .args([
            "-B",
            "-c",
            r#"
import sys, time
from fertile_finance.runtime.subaccount_coordinator import SubAccountCoordinator

with SubAccountCoordinator(sys.argv[1], reset_execution_on_startup=False) as coord:
    snap = coord.risk_engine.inspect_scope_state(
        "live_persist", "sub_one", now_ns=time.time_ns() + 72 * 3600 * 10**9
    )
    assert snap.live_authorized is True, snap
    assert snap.live_grant_persistent is True, snap
    assert snap.live_grant_mode == "persistent", snap
    assert snap.live_grant_expires_ns is None, snap
    assert snap.entity_execution_enabled is False, snap
"#,
            db_path.to_str().unwrap(),
        ])
        .output()
        .unwrap();
    assert!(
        py_check.status.success(),
        "python interop failed: stdout={} stderr={}",
        String::from_utf8_lossy(&py_check.stdout),
        String::from_utf8_lossy(&py_check.stderr)
    );

    // 5. Mutating ibkr_entity_bindings.subject blocks transfer to another account!
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute(
            "UPDATE ibkr_entity_bindings SET subject = ?1 WHERE account_id = 'live_persist'",
            ["2".repeat(32)],
        )
        .unwrap();
    }
    let rebound_view = send(
        &api,
        Method::GET,
        &format!("{base}/live_persist"),
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(rebound_view["entity"]["live_authorized"], false);
    assert!(
        rebound_view["entity"]["block_reasons"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v == "live_authorization_account_changed")
    );
    let rebound_arm = send(
        &api,
        Method::POST,
        "/api/v1/execution/subaccounts/live_persist/mode",
        Some(json!({ "mode": "execution_enabled" })),
        StatusCode::FORBIDDEN,
    )
    .await;
    assert_eq!(
        rebound_arm["error"]["code"],
        "live_authorization_account_changed"
    );

    // Restore original subject, then idempotently close authorization via mode="disabled".
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        conn.execute(
            "UPDATE ibkr_entity_bindings SET subject = ?1 WHERE account_id = 'live_persist'",
            ["1".repeat(32)],
        )
        .unwrap();
    }
    let closed_1 = send(
        &api,
        Method::POST,
        "/api/v1/execution/subaccounts/live_persist/mode",
        Some(json!({ "mode": "disabled" })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(closed_1["live_authorized"], false);
    assert_eq!(closed_1["live_grant_persistent"], false);
    assert_eq!(closed_1["live_grant_mode"], "none");
    assert_eq!(closed_1["execution_enabled"], false);
    assert_eq!(closed_1["sub_accounts"][0]["execution_enabled"], false);

    // Repeat close is idempotent and leaves Paper completely unaffected.
    let closed_2 = send(
        &api,
        Method::POST,
        "/api/v1/execution/subaccounts/live_persist/mode",
        Some(json!({ "mode": "disabled" })),
        StatusCode::OK,
    )
    .await;
    assert_eq!(closed_2["live_authorized"], false);
    let paper_still_on = send(
        &api,
        Method::GET,
        &format!("{base}/paper_persist"),
        None,
        StatusCode::OK,
    )
    .await;
    assert_eq!(paper_still_on["entity"]["execution_enabled"], true);

    // Audit trail recorded authorize_persistent, authorize_persistent_idempotent, revoke, revoke_idempotent.
    let actions: Vec<String> = {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        let mut stmt = conn
            .prepare("SELECT action FROM entity_live_grant_history WHERE account_id = 'live_persist' ORDER BY history_id ASC")
            .unwrap();
        stmt.query_map([], |r| r.get(0))
            .unwrap()
            .map(|r| r.unwrap())
            .collect()
    };
    assert_eq!(
        actions,
        vec![
            "authorize_persistent",
            "authorize_persistent_idempotent",
            "revoke",
            "revoke_idempotent",
        ]
    );
}

#[tokio::test]
async fn legacy_unmigrated_live_grants_table_is_read_safely_and_never_upgraded() {
    let tmp = tempfile::tempdir().unwrap();
    let root = tmp.path().canonicalize().unwrap();
    let api = app(&root, true);
    let base = "/api/v1/accounts/subaccounts";
    let now_ns = Utc::now().timestamp_nanos_opt().unwrap();

    for aid in ["live_temp_active", "live_temp_expired"] {
        send(
            &api,
            Method::POST,
            &format!("{base}/entities"),
            Some(json!({
                "account_id": aid,
                "environment": "live",
                "currency": "USD",
                "verified_capital": "100000",
                "read_only_market_gateway": true,
                "preflight_passed": true,
                "preflight_digest": "f".repeat(64)
            })),
            StatusCode::OK,
        )
        .await;
        send(
            &api,
            Method::POST,
            &format!("{base}/{aid}/bindings"),
            Some(json!({
                "target": "entity",
                "risk_profile": {
                    "risk_profile_id": format!("{aid}-p"),
                    "version": 1,
                    "max_order_notional": "25000",
                    "max_gross_exposure": "80000",
                    "max_daily_buy_notional": "60000",
                    "max_daily_orders": 20,
                    "max_daily_loss": "5000",
                    "max_drawdown_bps": "1500",
                    "max_quote_age_ns": 60_000_000_000_i64,
                    "max_signal_age_ns": 60_000_000_000_i64,
                    "max_symbol_notional": "40000",
                    "max_symbol_weight": "0.50"
                }
            })),
            StatusCode::OK,
        )
        .await;
    }

    // Replace entity_live_grants with the exact legacy schema (no persistent / account_subject columns).
    let db_path = root.join("private-subaccounts/subaccounts.sqlite3");
    {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        let dig_active: String = conn
            .query_row(
                "SELECT risk_profile_digest FROM entity_accounts WHERE account_id = 'live_temp_active'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        let dig_expired: String = conn
            .query_row(
                "SELECT risk_profile_digest FROM entity_accounts WHERE account_id = 'live_temp_expired'",
                [],
                |r| r.get(0),
            )
            .unwrap();
        conn.execute("DROP TABLE entity_live_grants", []).unwrap();
        conn.execute(
            "CREATE TABLE entity_live_grants (
                account_id TEXT PRIMARY KEY,
                operator TEXT NOT NULL,
                parent_profile_digest TEXT NOT NULL,
                issued_ns INTEGER NOT NULL,
                armed_ns INTEGER NOT NULL,
                expires_ns INTEGER NOT NULL,
                revoked INTEGER NOT NULL DEFAULT 0,
                updated_ns INTEGER NOT NULL,
                FOREIGN KEY (account_id) REFERENCES entity_accounts(account_id)
            )",
            [],
        )
        .unwrap();
        conn.execute(
            "INSERT INTO entity_live_grants VALUES
             ('live_temp_active', 'legacy-op', ?1, ?2, ?2, ?3, 0, ?2),
             ('live_temp_expired', 'legacy-op', ?4, ?5, ?5, ?6, 0, ?5)",
            rusqlite::params![
                dig_active,
                now_ns - 1_000,
                now_ns + 3600 * 1_000_000_000_i64,
                dig_expired,
                now_ns - 7200 * 1_000_000_000_i64,
                now_ns - 3600 * 1_000_000_000_i64,
            ],
        )
        .unwrap();
    }

    // Read-only overview handles the unmigrated schema gracefully and NEVER treats legacy rows as persistent!
    let ov = send(&api, Method::GET, base, None, StatusCode::OK).await;
    let entities = ov["entities"].as_array().unwrap();
    let active_v = entities
        .iter()
        .find(|e| e["account_id"] == "live_temp_active")
        .unwrap();
    assert_eq!(active_v["live_authorized"], true);
    assert_eq!(active_v["live_grant_persistent"], false);
    assert_eq!(active_v["live_grant_mode"], "temporary");
    assert!(active_v["live_grant_expires_ns"].is_i64());

    let expired_v = entities
        .iter()
        .find(|e| e["account_id"] == "live_temp_expired")
        .unwrap();
    assert_eq!(expired_v["live_authorized"], false);
    assert_eq!(expired_v["live_grant_persistent"], false);
    assert_eq!(expired_v["live_grant_mode"], "none");
    assert!(expired_v["live_grant_expires_ns"].is_null());
    assert!(
        expired_v["block_reasons"]
            .as_array()
            .unwrap()
            .iter()
            .any(|v| v == "live_authorization_expired")
    );

    // Triggering a write request runs idempotent migration and keeps both rows persistent=0!
    let denied_expired = send(
        &api,
        Method::POST,
        "/api/v1/execution/subaccounts/live_temp_expired/mode",
        Some(json!({ "mode": "execution_enabled" })),
        StatusCode::FORBIDDEN,
    )
    .await;
    assert_eq!(
        denied_expired["error"]["code"],
        "live_authorization_expired"
    );

    let persisted_flags: Vec<(String, i64)> = {
        let conn = rusqlite::Connection::open(&db_path).unwrap();
        let mut stmt = conn
            .prepare(
                "SELECT account_id, persistent FROM entity_live_grants ORDER BY account_id ASC",
            )
            .unwrap();
        stmt.query_map([], |r| Ok((r.get(0)?, r.get(1)?)))
            .unwrap()
            .map(|r| r.unwrap())
            .collect()
    };
    assert_eq!(
        persisted_flags,
        vec![
            ("live_temp_active".to_owned(), 0),
            ("live_temp_expired".to_owned(), 0),
        ]
    );
}
