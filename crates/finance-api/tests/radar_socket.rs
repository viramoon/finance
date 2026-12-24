//! No broker, network service, account, or external HTTP server.
use std::{
    fs,
    io::{Read, Write},
    os::unix::{fs::PermissionsExt, net::UnixStream},
    path::Path,
    process::{Child, Command, Stdio},
    time::{Duration, Instant},
};

struct Radar(Child);
impl Drop for Radar {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

fn launch(root: &Path, source: &str) -> Command {
    let mut child = Command::new(env!("CARGO_BIN_EXE_finance-api"));
    child
        .env_clear()
        .env(
            "FINANCE_CONFIG_DIR",
            Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config"),
        )
        .env("FERTILE_PROFILE", "stable")
        .env("FERTILE_DATA_ROOT", root)
        .env("FERTILE_MARKET_SOURCE", source)
        .env("FINANCE_MARKET_RADAR_FILE", root.join("grant"))
        .arg("serve-radar")
        .arg(root.join("radar.sock"))
        .stdin(Stdio::null());
    child
}

#[test]
fn private_socket_exposes_only_the_existing_radar_reads() {
    let folder = tempfile::tempdir().unwrap();
    let root = folder.path();
    fs::set_permissions(root, fs::Permissions::from_mode(0o700)).unwrap();
    fs::create_dir(root.join("market-radar")).unwrap();
    fs::set_permissions(root.join("market-radar"), fs::Permissions::from_mode(0o700)).unwrap();
    let file = root.join("grant");
    fs::write(
        &file,
        r#"theta:
  history_only: true
  access:
    source: thetadata
    product: options
    license: synthetic
    display_live: true
    derive_non_display: true
    record_local: true
    backup_personal_drive: false
"#,
    )
    .unwrap();
    fs::set_permissions(file, fs::Permissions::from_mode(0o600)).unwrap();
    assert!(!launch(root, "replay").status().unwrap().success());
    let mut service = Radar(launch(root, "ib").spawn().unwrap());
    let socket = root.join("radar.sock");
    let deadline = Instant::now() + Duration::from_secs(10);
    while !socket.exists() {
        assert!(Instant::now() < deadline && service.0.try_wait().unwrap().is_none());
        std::thread::sleep(Duration::from_millis(20));
    }
    let request = |method: &str, path: &str| {
        let mut stream = UnixStream::connect(&socket).unwrap();
        stream
            .set_read_timeout(Some(Duration::from_secs(5)))
            .unwrap();
        write!(
            stream,
            "{method} {path} HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
        )
        .unwrap();
        let mut response = String::new();
        stream.read_to_string(&mut response).unwrap();
        response
    };
    let result = request("GET", "/api/v1/market/radar");
    assert!(result.starts_with("HTTP/1.1 200"), "{result}");
    assert!(result.contains("private, no-store"));
    assert!(request("POST", "/api/v1/market/radar").starts_with("HTTP/1.1 405"));
    for path in [
        "/api/v1/backtests/datasets",
        "/api/v1/market/subscriptions/demand",
        "/api/v1/market/status",
        "/api/v1/accounts",
    ] {
        assert!(request("GET", path).starts_with("HTTP/1.1 404"));
    }
}
