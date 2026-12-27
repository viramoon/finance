use finance_collector::ib::IbBarSource;
use std::{path::Path, process::Command};

#[test]
fn old_profiles_and_direct_constructor_fail_before_gateway_or_storage() {
    for (name, delayed) in [("ib-cloudbox", false), ("ib-delayed", true)] {
        let error = IbBarSource::new(delayed).err().expect("disabled");
        assert!(error.to_string().starts_with("disabled"));
        let path = Path::new(env!("CARGO_MANIFEST_DIR"))
            .join(format!("../../config/collector/{name}.yaml"));
        let output = Command::new(env!("CARGO_BIN_EXE_finance-collector"))
            .env_clear()
            .env("FINANCE_COLLECTOR_CONFIG", path)
            .output()
            .unwrap();
        assert!(!output.status.success());
        assert!(String::from_utf8_lossy(&output.stderr).contains("disabled collector source"));
    }
}
