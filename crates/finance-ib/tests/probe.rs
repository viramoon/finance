use std::{
    net::TcpListener,
    path::Path,
    process::Command,
    time::{Duration, Instant},
};

const PRIVATE_USERNAME: &str = "SYNTHETIC-IB-USERNAME";
const PRIVATE_PASSWORD: &str = "SYNTHETIC-IB-PASSWORD";
// The loopback broadcast address has no TCP peer even if validation regresses.
const NO_GATEWAY_HOST: &str = "127.255.255.255";

fn probe_command(subcommand: &str) -> Command {
    let mut command = Command::new(env!("CARGO_BIN_EXE_finance-ib"));
    command
        .arg(subcommand)
        .env_clear()
        .env("IBKR_USERNAME", PRIVATE_USERNAME)
        .env("IBKR_PASSWORD", PRIVATE_PASSWORD)
        .env(
            "FINANCE_CONFIG_DIR",
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config"),
        );
    command
}

#[test]
fn silent_tcp_peer_cannot_block_probe() {
    // A listening socket that neither accepts nor speaks the IB handshake.
    let listener = TcpListener::bind("127.0.0.1:0").unwrap();
    let start = Instant::now();
    let output = probe_command("probe")
        .env("IB_LIVE_TEST", "1")
        .env(
            "IB_GATEWAY_ADDRESS",
            listener.local_addr().unwrap().to_string(),
        )
        .env("IB_CONNECT_TIMEOUT_MS", "80")
        .env("FERTILE_PROFILE", "cloudbox")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(String::from_utf8_lossy(&output.stderr).contains("timed out"));
    assert!(start.elapsed() < Duration::from_secs(3));
}

#[test]
fn connection_probe_requires_explicit_opt_in_before_loading_config() {
    let output = probe_command("probe")
        .env("IB_ACCOUNT_MODE", "live")
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("IB_PROBE_OPT_IN_REQUIRED"));
    assert!(!stderr.contains(PRIVATE_USERNAME));
    assert!(!stderr.contains(PRIVATE_PASSWORD));
}

#[test]
fn connection_probe_reports_fixed_error_for_wrong_live_account_type() {
    // Seeded fake paper account, intentionally configured in live mode.
    let account = format!("DU{}", 7_654_321);
    let output = probe_command("probe")
        .env("IB_LIVE_TEST", "1")
        .env("IB_ACCOUNT_MODE", "live")
        .env("IB_ALLOWED_ACCOUNT", &account)
        .env("IB_GATEWAY_ADDRESS", format!("{NO_GATEWAY_HOST}:4001"))
        .output()
        .unwrap();
    assert!(!output.status.success());
    assert!(output.stdout.is_empty());
    let stderr = String::from_utf8(output.stderr).unwrap();
    assert!(stderr.contains("IB_ALLOWED_ACCOUNT_INVALID"));
    for private_value in [account.as_str(), PRIVATE_USERNAME, PRIVATE_PASSWORD] {
        assert!(!stderr.contains(private_value));
    }
}

#[test]
fn entitlements_cli_groups_account_configuration_errors_in_json() {
    let account = format!("U{}", 7_654_321);
    for (mode, allowed_account, port) in [
        ("unknown", Some(account.as_str()), 4001),
        ("live", None, 4001),
        ("live", Some(account.as_str()), 4002),
    ] {
        // Each configuration fails validation before opening a connection.
        let mut command = probe_command("entitlements");
        command
            .env("IB_LIVE_TEST", "1")
            .env("IB_ACCOUNT_MODE", mode)
            .env("IB_GATEWAY_ADDRESS", format!("{NO_GATEWAY_HOST}:{port}"));
        if let Some(account) = allowed_account {
            command.env("IB_ALLOWED_ACCOUNT", account);
        }
        let output = command.output().unwrap();
        assert_eq!(output.status.code(), Some(1));
        let stdout = String::from_utf8(output.stdout).unwrap();
        let report: serde_json::Value = serde_json::from_str(&stdout).unwrap();
        assert_eq!(report["failure"], "invalid_configuration");
        assert!(output.stderr.is_empty());
        for value in [account.as_str(), PRIVATE_USERNAME, PRIVATE_PASSWORD] {
            assert!(!stdout.contains(value));
        }
    }
}
