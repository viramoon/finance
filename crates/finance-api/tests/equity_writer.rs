//! Exercise the actual production entry point with an offline, failing EQUS child.
use std::{
    fs,
    io::{Read, Write},
    os::unix::{fs::PermissionsExt, net::UnixStream},
    path::Path,
    process::{Child, Command},
    time::{Duration, Instant},
};

struct Host(Child);
impl Drop for Host {
    fn drop(&mut self) {
        let _ = self.0.kill();
        let _ = self.0.wait();
    }
}

#[test]
fn writer_failure_does_not_interrupt_the_private_radar() {
    let temporary = tempfile::tempdir().unwrap();
    let root = temporary.path();
    let radar = root.join("market-radar");
    fs::create_dir(&radar).unwrap();
    for dir in [root, &radar] {
        fs::set_permissions(dir, fs::Permissions::from_mode(0o700)).unwrap();
    }
    let grant = root.join("grant");
    fs::write(
        &grant,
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
    fs::set_permissions(&grant, fs::Permissions::from_mode(0o600)).unwrap();
    fs::write(radar.join("databento.json"), "{}").unwrap();
    let writer = root.join("writer");
    fs::write(
        &writer,
        r#"#!/bin/sh
test -z "$FERTILE_MARKET_SOURCE" || exit 2
printf '%s\n' "$@" > "$6/started"
exit 1
"#,
    )
    .unwrap();
    fs::set_permissions(&writer, fs::Permissions::from_mode(0o700)).unwrap();
    let socket = root.join("radar.sock");
    let mut host = Host(
        Command::new(env!("CARGO_BIN_EXE_finance-api"))
            .env_clear()
            .env(
                "FINANCE_CONFIG_DIR",
                Path::new(env!("CARGO_MANIFEST_DIR")).join("../../config"),
            )
            .env("FERTILE_PROFILE", "stable")
            .env("FERTILE_DATA_ROOT", root)
            .env("FERTILE_MARKET_SOURCE", "ib")
            .env("FINANCE_PYTHON", writer)
            .env("FINANCE_MARKET_RADAR_FILE", grant)
            .arg("serve-radar")
            .arg(&socket)
            .spawn()
            .unwrap(),
    );
    let deadline = Instant::now() + Duration::from_secs(10);
    while !fs::read_to_string(root.join("started")).is_ok_and(|s| s.contains("--parent-pid")) {
        assert!(Instant::now() < deadline && host.0.try_wait().unwrap().is_none());
        std::thread::sleep(Duration::from_millis(25));
    }
    let mut stream = UnixStream::connect(&socket).unwrap();
    stream
        .set_read_timeout(Some(Duration::from_secs(5)))
        .unwrap();
    write!(
        stream,
        "GET /api/v1/market/radar HTTP/1.1\r\nHost: localhost\r\nConnection: close\r\n\r\n"
    )
    .unwrap();
    let mut reply = String::new();
    stream.read_to_string(&mut reply).unwrap();
    assert!(reply.starts_with("HTTP/1.1 200"));
    assert!(reply.contains("private, no-store"));
    rustix::process::kill_process(
        rustix::process::Pid::from_raw(host.0.id() as i32).unwrap(),
        rustix::process::Signal::TERM,
    )
    .unwrap();
    assert!(host.0.wait().unwrap().success());
}
