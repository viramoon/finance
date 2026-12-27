#[test]
fn even_an_explicit_download_cannot_open_an_equity_session() {
    let result = std::process::Command::new(env!("CARGO_BIN_EXE_finance-ib"))
        .env_clear()
        .args(["historical-minute", "--allow-download", "SPY", "1", "61"])
        .output()
        .unwrap();
    assert!(!result.status.success());
    assert!(result.stdout.is_empty());
    assert!(String::from_utf8_lossy(&result.stderr).contains("disabled"));
}
