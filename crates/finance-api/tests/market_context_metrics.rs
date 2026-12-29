use axum::{
    body::{Body, to_bytes},
    http::{Request, StatusCode, header},
};
use finance_api::{
    ApiDoc, AppState,
    market_context_metrics::{ContextRequest, MetricError, evaluate},
    router,
};
use serde_json::{Value, json};
use tower::ServiceExt;
use utoipa::OpenApi;

fn date(day: usize) -> String {
    format!("2026-10-{day:02}T20:00:00Z")
}

fn time(day: usize) -> Value {
    json!({ "observed_at": date(day), "first_available_ts": date(day) })
}

fn series(instrument: &str, unit: &str, basis: &str) -> Value {
    json!({
        "instrument_id": instrument, "source": "test", "product": "fixture",
        "unit": unit, "basis": basis
    })
}

fn observation(day: usize, value: &str) -> Value {
    json!({ "time": time(day), "value": value })
}

fn reference(instrument: &str, value: &str, unit: &str, basis: &str) -> Value {
    json!({
        "series": series(instrument, unit, basis),
        "observation": observation(4, value)
    })
}

fn history(instrument: &str, values: &[&str], unit: &str, basis: &str) -> Value {
    let observations: Vec<_> = values
        .iter()
        .enumerate()
        .map(|(index, value)| observation(index + 1, value))
        .collect();
    json!({ "series": series(instrument, unit, basis), "observations": observations })
}

fn request(metric: &str, input: Value) -> Value {
    json!({ "as_of": date(5), "input": { "metric": metric, "data": input } })
}

fn result(input: Value) -> Value {
    let input: ContextRequest = serde_json::from_value(input).expect("request accepted");
    let response = evaluate(input).expect("metrics calculated");
    serde_json::to_value(response).unwrap()["result"]["data"].clone()
}

#[test]
fn perpetual_uses_observed_rates_and_time_matched_prices() {
    let input = request(
        "perpetual",
        json!({
            "instrument_id": "BTC-PERP.BINANCE",
            "open_interest": history("BTC-PERP.BINANCE", &["100", "125"], "btc", "native"),
            "funding": {
                "rate": reference("BTC-PERP.BINANCE", "-0.0002", "ratio", "published"),
                "interval_seconds": 28800
            },
            "basis": {
                "derivative": reference("BTC-PERP.BINANCE", "105", "usd", "mark"),
                "reference": reference("BTC-USD.BINANCE", "100", "usd", "index"),
                "max_skew_ms": 0
            }
        }),
    );
    let data = result(input.clone());
    assert_eq!(data["open_interest"]["change"], "25");
    assert_eq!(data["open_interest"]["change_ratio"], "0.25");
    assert_eq!(data["funding"]["rate"]["observation"]["value"], "-0.0002");
    assert_eq!(data["basis"]["difference"], "5");
    assert_eq!(data["basis"]["ratio"], "0.05");

    let mut mismatched = input.clone();
    mismatched["input"]["data"]["basis"]["reference"]["observation"]["time"] = time(3);
    assert!(matches!(
        evaluate(serde_json::from_value(mismatched).unwrap()),
        Err(MetricError::InvalidInput(_))
    ));

    let mut late = input;
    late["input"]["data"]["funding"]["rate"]["observation"]["time"]["first_available_ts"] =
        json!(date(6));
    assert!(matches!(
        evaluate(serde_json::from_value(late).unwrap()),
        Err(MetricError::InvalidInput(_))
    ));
}

#[test]
fn relative_uses_paired_returns_and_handles_zero_variance() {
    let instrument = history("A.XNYS", &["100", "110", "132"], "usd", "adjusted");
    let benchmark = history("B.XNYS", &["100", "105", "115.5"], "usd", "adjusted");
    let data = result(request(
        "relative",
        json!({ "instrument": instrument, "benchmark": benchmark }),
    ));
    assert_eq!(data["paired_returns"], 2);
    assert_eq!(data["return_difference"], "0.165");
    assert_eq!(data["relative_wealth"], "1.142857142857");
    assert_eq!(data["correlation"], "1");
    assert_eq!(data["beta"], "2");

    let constant = history("B.XNYS", &["100", "100", "100"], "usd", "adjusted");
    let data = result(request(
        "relative",
        json!({ "instrument": instrument, "benchmark": constant }),
    ));
    assert!(data["correlation"].is_null());
    assert!(data["beta"].is_null());

    let inverse = history("A.XNYS", &["100", "110", "99"], "usd", "adjusted");
    let data = result(request(
        "relative",
        json!({ "instrument": inverse, "benchmark": benchmark }),
    ));
    assert_eq!(data["correlation"], "-1");
    assert_eq!(data["beta"], "-4");
}

fn bar(day: usize, price: &str, volume: &str) -> Value {
    json!({ "time": time(day), "low": price, "high": price, "close": price, "volume": volume })
}

#[test]
fn breadth_tracks_window_readiness_without_bridging_missing_sessions() {
    let data = result(request(
        "breadth",
        json!({
            "universe": "test-index",
            "roster_available_at": date(1),
            "sessions": [date(1), date(2), date(3), date(4)],
            "high_low_period": 2,
            "moving_average_period": 2,
            "members": [
                {
                    "series": series("A.XNYS", "usd", "adjusted"), "volume_unit": "shares",
                    "bars": [bar(1, "10", "100"), bar(2, "12", "100"), bar(3, "14", "100"), bar(4, "13", "100")]
                },
                {
                    "series": series("B.XNYS", "usd", "adjusted"), "volume_unit": "shares",
                    "bars": [bar(1, "20", "50"), bar(2, "18", "50"), bar(4, "15", "50")]
                }
            ]
        }),
    ));
    let frames = data["frames"].as_array().unwrap();
    assert_eq!(frames[0]["prior_close_covered"], 0);
    assert_eq!(frames[1]["trin"], "0.5");
    assert_eq!(frames[1]["above_moving_average_ratio"], "0.5");
    assert_eq!(frames[1]["advance_decline_history_complete"], true);
    assert_eq!(frames[2]["new_highs"], 1);
    assert_eq!(frames[2]["net_new_highs"], 1);
    assert_eq!(frames[2]["advance_decline_line"], 1);
    assert_eq!(frames[2]["advance_decline_history_complete"], false);
    assert_eq!(frames[3]["advance_decline_line"], 0);
    assert_eq!(frames[3]["prior_close_covered"], 1);
    assert_eq!(frames[3]["moving_average_covered"], 1);
    assert_eq!(frames[3]["recent_extrema_covered"], 1);
    assert!(frames[3]["trin"].is_null());
}

fn dated(day: usize, value: &str) -> Value {
    json!({ "date": format!("2026-10-{day:02}"), "time": time(day), "value": value })
}

#[test]
fn option_ratios_distinguish_missing_and_zero() {
    let input = request(
        "option_chain",
        json!({
            "series": series("SPY.ARCA", "contracts", "opra"),
            "snapshot_at": date(4), "session_date": "2026-10-04", "open_interest_date": "2026-10-03",
            "expiry": "2026-10-09", "universe_complete": true,
            "contracts": [
                {
                    "contract_id": "CALL.OPRA", "right": "call", "expiry": "2026-10-09",
                    "strike": "500", "volume": dated(4, "100"), "open_interest": dated(3, "50")
                },
                {
                    "contract_id": "PUT.OPRA", "right": "put", "expiry": "2026-10-09",
                    "strike": "500", "volume": dated(4, "0")
                }
            ]
        }),
    );
    let data = result(input.clone());
    assert_eq!(data["volume"]["ratio"], "0");
    assert_eq!(data["volume"]["puts_observed"], 1);
    assert_eq!(data["open_interest"]["puts_observed"], 0);
    assert!(data["open_interest"]["ratio"].is_null());
    let mut incomplete = input;
    incomplete["input"]["data"]["universe_complete"] = json!(false);
    assert!(result(incomplete)["volume"]["ratio"].is_null());
}

#[test]
fn volatility_rank_and_percentile_use_distinct_denominators() {
    let data = result(request(
        "implied_volatility",
        json!({
            "history": history("SPY.ARCA", &["0.2", "0.4", "0.8", "0.4"], "ratio", "atm-30d"),
            "skew": {
                "left": {
                    "underlying_id": "SPY.ARCA", "expiry": "2026-10-09", "right": "put",
                    "strike": "500", "delta": "-0.25",
                    "volatility": reference("PUT.OPRA", "0.35", "ratio", "model")
                },
                "right": {
                    "underlying_id": "SPY.ARCA", "expiry": "2026-10-09", "right": "call",
                    "strike": "510", "delta": "0.25",
                    "volatility": reference("CALL.OPRA", "0.25", "ratio", "model")
                },
                "max_skew_ms": 0
            }
        }),
    ));
    assert_eq!(data["history"]["rank"], "33.333333333333");
    assert_eq!(data["history"]["percentile"], "33.333333333333");
    assert_eq!(data["skew"]["left_minus_right"], "0.1");
}

#[tokio::test]
async fn served_route_returns_exact_liquidity_values_and_openapi() {
    let state = AppState {
        data_root: "/unused-by-context-metrics".into(),
        research_root: "/unused-by-context-metrics".into(),
    };
    let body = request(
        "liquidity",
        json!({
            "series": series("A.XNYS", "shares", "raw-session"),
            "quote_notional_unit": "usd",
            "sessions": [
                { "time": time(3), "quantity": "100", "quote_notional": "1000", "return_ratio": "-0.02" },
                { "time": time(4), "quantity": "200", "quote_notional": "4000", "return_ratio": "0.04" }
            ],
            "free_float": reference("A.XNYS", "1000", "shares", "published-float")
        }),
    );
    let response = router(state)
        .oneshot(
            Request::post("/api/v1/research/market-metrics")
                .header(header::CONTENT_TYPE, "application/json")
                .body(Body::from(body.to_string()))
                .unwrap(),
        )
        .await
        .unwrap();
    assert_eq!(response.status(), StatusCode::OK);
    assert_eq!(
        response.headers()[header::CACHE_CONTROL],
        "private, no-store"
    );
    let body = to_bytes(response.into_body(), 64 * 1024).await.unwrap();
    let body: Value = serde_json::from_slice(&body).unwrap();
    assert_eq!(body["model_version"], "market-context-v1");
    let data = &body["result"]["data"];
    assert_eq!(data["average_daily_volume"], "150");
    assert_eq!(data["average_daily_quote_notional"], "2500");
    assert_eq!(data["share_turnover_ratio"], "0.2");
    assert_eq!(data["amihud"], "0.000015");

    let api = serde_json::to_value(ApiDoc::openapi()).unwrap();
    assert!(api["paths"]["/api/v1/research/market-metrics"]["post"].is_object());
    assert!(api["components"]["schemas"]["MetricInput"].is_object());
}

#[test]
fn frozen_breadth_uses_member_histories_and_observed_publication_clocks() {
    // A Friday followed by the next two actual sessions. Only the T+1 release
    // makes each closing SUMMARY bar available to the corresponding prefix.
    let days = [2, 5, 6];
    let releases = [5, 6, 7];
    let setup = |prior: &str, n: usize| {
        let member = |id: &str, prices: [&str; 3]| {
            let mut identity = series(id, "usd", "adjusted");
            identity["source"] = json!("databento");
            identity["product"] = json!("equs.summary");
            let bars = (0..n)
                .map(|i| {
                    let mut b = bar(days[i], prices[i], "100");
                    b["time"]["first_available_ts"] = json!(date(releases[i]));
                    b
                })
                .collect::<Vec<_>>();
            json!({"series":identity,"volume_unit":"shares","bars":bars})
        };
        let mut r = request(
            "breadth",
            json!({
                "universe":"frozen-v1","roster_available_at":date(1),
                "sessions":days[..n].iter().copied().map(date).collect::<Vec<_>>(),
                "high_low_period":2,"moving_average_period":3,
                "members":[member("A.XNYS",[prior,"10","11"]),member("B.XNYS",["12","10","9"])]
            }),
        );
        r["as_of"] = json!(date(releases[n - 1]));
        r
    };
    let full = result(setup("9", 3));
    for i in 0..3 {
        let prefix = result(setup("9", i + 1));
        assert_eq!(prefix["frames"][i], full["frames"][i]);
        assert_eq!(
            prefix["frames"][i]["inputs_available_through"],
            date(releases[i])
        );
        assert_eq!(prefix["frames"][i]["observed"], 2);
        assert_eq!(
            prefix["frames"][i]["moving_average_covered"],
            if i == 2 { 2 } else { 0 }
        );
        assert_eq!(
            prefix["frames"][i]["above_moving_average_ratio"].is_null(),
            i < 2
        );
    }
    let changed = result(setup("15", 3));
    let a = &full["frames"][2];
    let b = &changed["frames"][2];
    for k in ["advances", "declines", "volume_covered", "trin"] {
        assert_eq!(a[k], b[k]);
    }
    assert_eq!(a["trin"], "1");
    assert_eq!(a["above_moving_average_ratio"], "0.5");
    assert_eq!(b["above_moving_average_ratio"], "0");
    let signal = |frame: &Value| {
        frame["moving_average_covered"] == 2 && frame["above_moving_average"].as_u64().unwrap() >= 1
    };
    assert!(signal(a));
    assert!(!signal(b));
    for (path, bad) in [
        ("/as_of", json!(date(6))),
        (
            "/input/data/members/0/bars/2/time/first_available_ts",
            json!(date(6)),
        ),
        ("/input/data/members/0/series/product", json!("equs.mini")),
        ("/input/data/members/0/series/basis", json!("unadjusted")),
        ("/input/data/roster_available_at", json!(date(5))),
    ] {
        let mut v = setup("9", 3);
        *v.pointer_mut(path).unwrap() = bad;
        assert!(matches!(
            evaluate(serde_json::from_value(v).unwrap()),
            Err(MetricError::InvalidInput(_))
        ));
    }
}
