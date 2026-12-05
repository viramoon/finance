use std::{fs, path::Path};

// ibapi 3.2.0 exposes order APIs and low-level message builders on the same
// client used for market data. Check production sources for both entry paths.
const TRADING_OR_RAW_WIRE: &[&str] = &[
    "place_order",
    "modify_order",
    "replace_order",
    "submit_order",
    "submit_oca_orders",
    "submit_all",
    "submit",
    "build_order",
    "cancel_order",
    "global_cancel",
    "exercise_options",
    "auto_open_orders",
    "OrderBuilder",
    "PlaceOrder",
    "CancelOrder",
    "OrderRequestBuilder",
    "RequestBuilder",
    "SharedRequestBuilder",
    "FireAndForgetBuilder",
    "OutgoingMessages",
    "RequestMessage",
    "send_order",
    "send_raw",
    "send_with_request_id",
    "send_shared",
    "update_config",
    "TcpStream",
];

const ACCOUNT_REQUESTS: &[&str] = &[
    "account_summary",
    "account_updates",
    "account_updates_multi",
    "pnl",
    "pnl_single",
    "positions",
    "positions_multi",
];

fn check_source(path: &Path) {
    if path.is_dir() {
        for entry in fs::read_dir(path).unwrap() {
            check_source(&entry.unwrap().path());
        }
    } else if path
        .extension()
        .is_some_and(|ext| ext == "rs" || ext == "sh")
    {
        let source = fs::read_to_string(path).unwrap();
        for identifier in source.split(|c: char| !c.is_ascii_alphanumeric() && c != '_') {
            // The API's existing backtest submission is unrelated to IB.
            let backtest_submit = identifier == "submit"
                && (path.ends_with("finance-api/src/lib.rs")
                    || path.ends_with("finance-api/src/jobs.rs"));
            assert!(
                backtest_submit || !TRADING_OR_RAW_WIRE.contains(&identifier),
                "{} references {identifier}",
                path.display()
            );
        }
        let compact: String = source.chars().filter(|ch| !ch.is_whitespace()).collect();
        for request in ACCOUNT_REQUESTS {
            assert!(
                !compact.contains(&format!(".{request}("))
                    && !compact.contains(&format!("::{request}(")),
                "{} calls IB account query {request}",
                path.display()
            );
        }
        assert!(
            !compact.contains("pubuseibapi"),
            "{} publicly re-exports the SDK",
            path.display()
        );
    }
}

#[test]
fn workspace_sources_have_no_ib_trading_or_account_query_entrypoints() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    for entry in fs::read_dir(root).unwrap() {
        let src = entry.unwrap().path().join("src");
        if src.is_dir() {
            check_source(&src);
        }
    }
    check_source(&root.join("../scripts/check-ib-entitlements.sh"));
}

#[test]
fn market_sources_have_no_order_or_raw_wire_entrypoints() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    check_source(&root.join("src"));
    check_source(&root.join("../finance-collector/src/ib.rs"));
    check_source(&root.join("../../scripts/check-ib-entitlements.sh"));
}

#[test]
fn line_budget_sources_have_no_order_or_raw_wire_entrypoints() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR"));
    check_source(&root.join("../finance-collector/src/line_budget"));
}
