use serde_json::{Value, json};
use std::process::Command;

#[test]
fn cli_compiles_a_deterministic_legacy_sma_plan() {
    let run = || {
        Command::new(env!("CARGO_BIN_EXE_finance-strategy"))
            .args(["compile-legacy-sma", "TEST.XNYS", "2", "3", "10"])
            .output()
            .unwrap()
    };
    let first = run();
    assert!(first.status.success());
    assert!(first.stderr.is_empty());
    assert_eq!(run().stdout, first.stdout);
    let plan: Value = serde_json::from_slice(&first.stdout).unwrap();
    assert_eq!(
        plan,
        json!({
            "content_sha256": "ac3016ed6fc3cbb89f897599c0bf506edfc7fdea2045afeb5b4c20bd17385564",
            "instrument_id": "TEST.XNYS",
            "parameters": { "fast_period": 2, "slow_period": 3, "shares": 10 },
            "plan_version": "fertile.finance/sma-crossover-plan/v1",
            "strategy": "SmaCrossover",
        })
    );
}

#[test]
fn cli_rejects_invalid_legacy_sma_instruments_and_parameters() {
    for values in [
        ["TEST.XNAS", "2", "3", "10"],
        ["TEST.XNYS", "3", "3", "10"],
        ["TEST.XNYS", "2", "251", "10"],
        ["TEST.XNYS", "2", "3", "0"],
        ["TEST.XNYS", "2", "3", "1001"],
        ["TEST.XNYS", "2", "3", "1.0"],
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_finance-strategy"))
            .arg("compile-legacy-sma")
            .args(values)
            .output()
            .unwrap();
        assert_eq!(output.status.code(), Some(1));
        assert!(output.stdout.is_empty());
        assert!(!output.stderr.is_empty());
    }
}

#[test]
fn paper_sma_venues_have_distinct_hashes_shared_with_the_runtime() {
    for (id, expected) in [
        (
            "TEST.XNAS",
            "44884a3041a3591877b1e654db163ff5f0c755a6a210c7b3f9e4155a34d41c3b",
        ),
        (
            "TEST.ARCA",
            "ddddb871160271bfa71486dbb68f13d13569b40057bf0d020bfe067f9cc7be8b",
        ),
        (
            "TEST.ARCX",
            "8b94991646f0e0f2099e5e34796aa3d3b036713bd0c56fbd550500da876cec0f",
        ),
        (
            "TEST.XNYS",
            "ac3016ed6fc3cbb89f897599c0bf506edfc7fdea2045afeb5b4c20bd17385564",
        ),
    ] {
        let output = Command::new(env!("CARGO_BIN_EXE_finance-strategy"))
            .args(["compile-paper-sma", id, "2", "3", "10"])
            .output()
            .unwrap();
        assert!(output.status.success());
        let plan: Value = serde_json::from_slice(&output.stdout).unwrap();
        assert_eq!(plan["content_sha256"], expected);
        assert_eq!(plan["instrument_id"], id);
    }
    for id in ["TEST.SMART", "TEST.OPRA", "TEST.XCME", "A.BAD.ARCA"] {
        let output = Command::new(env!("CARGO_BIN_EXE_finance-strategy"))
            .args(["compile-paper-sma", id, "2", "3", "1"])
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(output.stdout.is_empty());
    }
}
