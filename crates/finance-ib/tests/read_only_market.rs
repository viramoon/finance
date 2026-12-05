use std::{
    collections::BTreeSet,
    fs,
    path::{Path, PathBuf},
};

// The only workspace Rust sources permitted to name the SDK. Production
// adapters and the existing synthetic wire fixtures have exact file entries.
const SDK_SOURCE_FILES: &[&str] = &[
    "finance-ib/src/depth/transport.rs",
    "finance-ib/src/historical.rs",
    "finance-ib/src/historical/option_ticks/paper.rs",
    "finance-ib/src/historical/stock_minutes.rs",
    "finance-ib/src/lib.rs",
    "finance-ib/src/market/chain.rs",
    "finance-ib/src/market/ib.rs",
    "finance-ib/src/market/ib/option_minutes.rs",
    "finance-ib/src/test_support.rs",
    "finance-ib/src/connection_replay_tests.rs",
    "finance-ib/src/depth/transport_tests.rs",
    "finance-ib/src/historical/option_ticks/paper/tests.rs",
    "finance-ib/src/market/chain_tests.rs",
    "finance-ib/src/market/lifecycle_tests.rs",
    "finance-ib/src/market/replay_tests.rs",
    "finance-ib/tests/private_session.rs",
    "finance-ib/tests/public_sdk_boundary.rs",
    "finance-ib/tests/read_only_market.rs",
];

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

fn source_tokens(source: &str) -> impl Iterator<Item = &str> {
    fn identifier_char(ch: char) -> bool {
        ch.is_ascii_alphanumeric() || ch == '_'
    }

    let mut remaining = source;
    std::iter::from_fn(move || {
        remaining = remaining.trim_start();
        if let Some(raw) = remaining.strip_prefix("r#")
            && raw.starts_with(identifier_char)
        {
            remaining = raw;
        }
        let first = remaining.chars().next()?;
        let end = if identifier_char(first) {
            remaining
                .find(|ch| !identifier_char(ch))
                .unwrap_or(remaining.len())
        } else {
            first.len_utf8()
        };
        let (token, tail) = remaining.split_at(end);
        remaining = tail;
        Some(token)
    })
}

fn has_sdk_identifier(source: &str) -> bool {
    source_tokens(source).any(|token| token == "ibapi")
}

fn scan_sdk_sources(root: &Path, path: &Path, sources: &mut BTreeSet<PathBuf>) {
    if path.is_dir() {
        for entry in fs::read_dir(path).unwrap() {
            scan_sdk_sources(root, &entry.unwrap().path(), sources);
        }
    } else if path.is_file()
        && path.extension().is_some_and(|ext| ext == "rs")
        && has_sdk_identifier(&fs::read_to_string(path).unwrap())
    {
        sources.insert(path.strip_prefix(root).unwrap().to_path_buf());
    }
}

#[test]
fn workspace_ibapi_identifiers_are_confined_to_fixed_internal_files() {
    let root = Path::new(env!("CARGO_MANIFEST_DIR")).parent().unwrap();
    let mut observed = BTreeSet::new();
    for entry in fs::read_dir(root).unwrap() {
        let package = entry.unwrap().path();
        if !package
            .file_name()
            .unwrap()
            .to_str()
            .unwrap()
            .starts_with("finance-")
            || !package.join("Cargo.toml").is_file()
        {
            continue;
        }
        if !package.ends_with("finance-ib") {
            let manifest = package.join("Cargo.toml");
            assert!(
                !has_sdk_identifier(&fs::read_to_string(&manifest).unwrap()),
                "{} directly declares the SDK",
                manifest.display()
            );
        }
        for source in ["src", "tests", "examples", "benches", "build.rs"] {
            scan_sdk_sources(root, &package.join(source), &mut observed);
        }
    }
    let approved: BTreeSet<_> = SDK_SOURCE_FILES.iter().map(PathBuf::from).collect();
    assert_eq!(observed, approved, "the SDK source boundary changed");
}

#[test]
fn sdk_identifier_guard_recognizes_paths_independent_of_declaration_form() {
    for source in [
        "pub type Broker = ::ibapi::Client;",
        "use r#ibapi::client as broker; pub use broker::Client;",
        "pub /* comment */ extern crate ibapi as broker;",
        "macro_rules! sdk_type { () => { ibapi::Client } }",
        "broker = { package = \"ibapi\", version = \"3\" }",
    ] {
        assert!(has_sdk_identifier(source), "{source}");
    }
    assert!(!has_sdk_identifier("pub struct IbApiSource;"));
}

fn known_backtest_reference(path: &Path, before: &[&str], after: &[&str]) -> bool {
    if path.ends_with("finance-api/src/jobs.rs") {
        (before.ends_with(&["pub", "async", "fn"]) && after.starts_with(&["("]))
            || (before.ends_with(&[".", "post", "("]) && after.starts_with(&[")"]))
    } else {
        path.ends_with("finance-api/src/lib.rs")
            && before.ends_with(&["jobs", ":", ":"])
            && after.starts_with(&[","])
    }
}

fn forbidden_reference(path: &Path, source: &str) -> Option<&'static str> {
    let tokens: Vec<_> = source_tokens(source).collect();
    for (offset, token) in tokens.iter().copied().enumerate() {
        let before = &tokens[..offset];
        let after = &tokens[offset + 1..];
        if let Some(&identifier) = TRADING_OR_RAW_WIRE.iter().find(|&&item| item == token)
            && (token != "submit" || !known_backtest_reference(path, before, after))
        {
            return Some(identifier);
        }
        let member = before.ends_with(&["."]) || before.ends_with(&[":", ":"]);
        let call = after.starts_with(&["("]) || after.starts_with(&[":", ":"]);
        if token == "order" && member && (call || before.ends_with(&[":", ":"])) {
            return Some("IB order builder");
        }
        if member
            && call
            && let Some(&request) = ACCOUNT_REQUESTS.iter().find(|&&item| item == token)
        {
            return Some(request);
        }
        if (token == "extern" && after.starts_with(&["crate", "ibapi"]))
            || (token == "use"
                && before.ends_with(&["pub"])
                && after
                    .iter()
                    .take_while(|&&item| item != ";")
                    .any(|&item| item == "ibapi"))
        {
            return Some("IB SDK crate exposure");
        }
    }
    None
}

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
        if let Some(reference) = forbidden_reference(path, &source) {
            panic!("{} references {reference}", path.display());
        }
    }
}

#[test]
fn source_guard_detects_order_builders_and_sdk_reexports_in_api_files() {
    let jobs = Path::new("finance-api/src/jobs.rs");
    let api = Path::new("finance-api/src/lib.rs");
    for source in [
        "client.order(contract).submit()",
        "client.order(contract)",
        "client . r#order (contract)",
        "let builder = Client::order;",
    ] {
        assert_eq!(forbidden_reference(jobs, source), Some("IB order builder"));
    }
    for file in [jobs, api] {
        assert_eq!(
            forbidden_reference(file, "builder.submit()"),
            Some("submit")
        );
        for source in [
            "pub extern crate ibapi;",
            "pub extern crate ibapi as broker;",
            "pub use ::ibapi::Client;",
            "pub use {ibapi::Client, other::Type};",
        ] {
            assert_eq!(
                forbidden_reference(file, source),
                Some("IB SDK crate exposure")
            );
        }
    }
    assert_eq!(
        forbidden_reference(jobs, "pub async fn submit() {} get(list).post(submit)"),
        None
    );
    assert_eq!(forbidden_reference(api, "paths(jobs::submit,)"), None);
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
