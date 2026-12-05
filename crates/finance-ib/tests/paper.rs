#[path = "support/paper_mode.rs"]
mod paper_mode;

use finance_ib::{ConnectionManager, IbConfig, IbTransport};
use paper_mode::require_paper;
use std::{env, path::Path};

fn repo_root() -> std::path::PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../..")
}

#[tokio::test]
#[ignore = "requires an authenticated local paper Gateway and IB_LIVE_TEST=1"]
async fn opt_in_paper_probe() {
    assert_eq!(
        std::env::var("IB_LIVE_TEST").as_deref(),
        Ok("1"),
        "explicit opt-in required"
    );
    let cfg = require_paper(IbConfig::from_environment(
        &repo_root().join("config"),
        "cloudbox",
    ))
    .unwrap();
    let (timestamp, accounts) = ConnectionManager::new(cfg, IbTransport)
        .unwrap()
        .probe()
        .await
        .unwrap();
    assert!(timestamp > 0 && !accounts.is_empty());
}

#[test]
#[ignore = "requires an authenticated local read-only paper Gateway and IB_LIVE_TEST=1"]
fn opt_in_paper_entitlements() {
    assert!(
        std::env::var_os("IB_LIVE_TEST").as_deref() == Some(std::ffi::OsStr::new("1")),
        "explicit opt-in required"
    );
    let root = repo_root();
    let config_dir =
        root.join(env::var_os("FINANCE_CONFIG_DIR").unwrap_or_else(|| "config".into()));
    let profile = env::var("FERTILE_PROFILE").unwrap_or_else(|_| "cloudbox".into());
    require_paper(IbConfig::from_environment(&config_dir, &profile)).unwrap();
    let mut command = std::process::Command::new(env!("CARGO_BIN_EXE_finance-ib"));
    command
        .current_dir(root)
        .env("FINANCE_CONFIG_DIR", config_dir)
        .env("FERTILE_PROFILE", profile)
        .env("IB_ACCOUNT_MODE", "paper")
        .arg("entitlements");
    if let Some(raw) = std::env::var_os("IB_OPRA_TEST_CON_ID") {
        let con_id = raw.to_str().and_then(|raw| raw.parse::<i32>().ok());
        assert!(
            con_id.is_some_and(|id| id > 0),
            "invalid IB_OPRA_TEST_CON_ID"
        );
        command.arg("--opra-con-id").arg(raw);
    }
    let output = command.output().unwrap();
    let report: serde_json::Value = serde_json::from_slice(&output.stdout).unwrap();
    println!("{report}");
    assert!(output.status.success(), "paper probe could not complete");
}

#[test]
fn paper_test_gate_rejects_valid_live_environment_and_yaml() {
    let config_dir = repo_root().join("config");
    let synthetic_account = format!("U{}", 7_654_321);
    let live_environment = IbConfig::from_layers(&config_dir, "cloudbox", |key| match key {
        "IB_ACCOUNT_MODE" => Some("live".into()),
        "IB_ALLOWED_ACCOUNT" => Some(synthetic_account.clone()),
        _ => None,
    })
    .unwrap();

    let yaml = tempfile::tempdir().unwrap();
    std::fs::copy(config_dir.join("base.yaml"), yaml.path().join("base.yaml")).unwrap();
    std::fs::write(
        yaml.path().join("cloudbox.yaml"),
        format!("ib:\n  account_mode: live\n  allowed_account: {synthetic_account}\n"),
    )
    .unwrap();
    let live_yaml = IbConfig::from_layers(yaml.path(), "cloudbox", |_| None).unwrap();

    for live_config in [live_environment, live_yaml] {
        assert!(matches!(
            require_paper(Ok(live_config)),
            Err(finance_ib::Error::Config(code)) if code == "IB_TEST_REQUIRES_PAPER"
        ));
    }
    assert!(require_paper(IbConfig::from_layers(&config_dir, "cloudbox", |_| None)).is_ok());
}
