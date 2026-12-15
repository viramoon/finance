//! Cross-check product policies with the public synthetic F1 examples.
use std::{
    collections::BTreeMap,
    ffi::OsString,
    fs,
    path::{Path, PathBuf},
    process::{Command, Output},
};

use finance_collector::market_ingress::{MarketIngress, ProductPolicy, backup_manifest, wal_root};
use finance_market_protocol::{Capability, Event, Instrument, decode_json};
use serde_json::Value;

const SOURCE: &str = "fixture";
const PRODUCT: &str = "us-etf-delayed";
const ORIGINAL: &str = "fixture.synthetic";
const ALTERNATE: &str = "fixture.alternate";

fn dir(root: &Path) -> PathBuf {
    wal_root(root).join(SOURCE).join(PRODUCT)
}

fn cli(root: &Path, command: &str) -> Output {
    Command::new(env!("CARGO_BIN_EXE_finance-market-wal"))
        .arg("--data-root")
        .arg(root)
        .args([command, "--source", SOURCE, "--product", PRODUCT])
        .output()
        .unwrap()
}

fn seed(root: &Path, license: &str, sealed: usize) -> (MarketIngress, ProductPolicy) {
    let policy = ProductPolicy {
        source: SOURCE.parse().unwrap(),
        product: PRODUCT.parse().unwrap(),
        license: license.parse().unwrap(),
        display_live: false,
        record_local: true,
        derive_non_display: false,
        backup_personal_drive: true,
    };
    let examples: Value =
        serde_json::from_str(include_str!("../../../protocol/v1/examples.json")).unwrap();
    let instrument: Instrument = decode_json(&examples["instruments"][0].to_string()).unwrap();
    let capability: Capability = decode_json(&examples["capabilities"][0].to_string()).unwrap();
    let mut writer = MarketIngress::open(root, policy.clone()).unwrap();
    for index in 0..3 {
        let mut event: Event = decode_json(&examples["events"][index].to_string()).unwrap();
        event.license = policy.license.clone();
        writer.publish(event, &instrument, &capability).unwrap();
        if index < sealed {
            writer.seal_for_backup().unwrap();
        }
    }
    writer.flush().unwrap();
    (writer, policy)
}

fn committed(root: &Path) -> BTreeMap<OsString, Vec<u8>> {
    fs::read_dir(dir(root))
        .unwrap()
        .map(Result::unwrap)
        .filter(|file| {
            matches!(
                file.path().extension().and_then(|s| s.to_str()),
                Some("wal" | "json")
            )
        })
        .map(|file| (file.file_name(), fs::read(file.path()).unwrap()))
        .collect()
}

fn reject(root: &Path, action: &str) {
    let result = cli(root, action);
    assert!(!result.status.success(), "{action} succeeded");
    assert!(
        result.stdout.is_empty(),
        "{action} emitted a partial result"
    );
}

#[test]
fn mismatched_binding_blocks_writer_reopen_without_advancing_the_checkpoint() {
    for count in [0, 1, 3] {
        let root = tempfile::tempdir().unwrap();
        let root = root.path();
        let (writer, mut policy) = seed(root, ORIGINAL, count);
        drop(writer);
        policy.license = ALTERNATE.parse().unwrap();
        fs::write(
            dir(root).join("access.json"),
            serde_json::to_vec(&policy).unwrap(),
        )
        .unwrap();
        let before = committed(root);
        assert!(MarketIngress::open(root, policy).is_err());
        reject(root, "read");
        reject(root, "seal");
        if count > 0 {
            reject(root, "manifest");
        }
        assert_eq!(committed(root), before);
    }
}

#[test]
fn live_seal_rechecks_persisted_permissions_before_publication() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let (mut writer, mut policy) = seed(root, ORIGINAL, 1);
    let access = dir(root).join("access.json");
    let original = fs::read(&access).unwrap();
    policy.backup_personal_drive = false;
    fs::write(&access, serde_json::to_vec(&policy).unwrap()).unwrap();
    let before = committed(root);
    assert!(writer.seal_for_backup().is_err());
    assert_eq!(committed(root), before);
    fs::write(access, original).unwrap();
    assert_eq!(
        writer.seal_for_backup().unwrap().wal.sealed_through.get(),
        3
    );
}

#[test]
fn mixed_licenses_reject_the_whole_page_and_only_affect_backups_when_sealed() {
    for count in [1, 3] {
        let left = tempfile::tempdir().unwrap();
        let right = tempfile::tempdir().unwrap();
        let root = left.path();
        let (writer, policy) = seed(root, ORIGINAL, count);
        drop(writer);
        drop(seed(right.path(), ALTERNATE, count));
        // Both files come from the real writer with identical coordinates and lengths.
        let file = "00000000000000000002.wal";
        fs::copy(dir(right.path()).join(file), dir(root).join(file)).unwrap();
        if count == 3 {
            let load = |base: &Path| -> Value {
                serde_json::from_slice(&fs::read(dir(base).join("checkpoint.json")).unwrap())
                    .unwrap()
            };
            let mut checkpoint = load(root);
            checkpoint["manifest"]["segments"][1] =
                load(right.path())["manifest"]["segments"][1].clone();
            fs::write(
                dir(root).join("checkpoint.json"),
                serde_json::to_vec(&checkpoint).unwrap(),
            )
            .unwrap();
        }
        let before = committed(root);
        reject(root, "read");
        let manifest = backup_manifest(root, &policy.source, &policy.product);
        if count == 3 {
            assert!(manifest.is_err());
            reject(root, "manifest");
        } else {
            assert_eq!(manifest.unwrap().wal.sealed_through.get(), 1);
        }
        assert!(MarketIngress::open(root, policy).is_err());
        assert_eq!(committed(root), before);
    }
}

#[test]
fn valid_alternate_license_survives_reopen_replay_and_backup() {
    let root = tempfile::tempdir().unwrap();
    let root = root.path();
    let (writer, policy) = seed(root, ALTERNATE, 1);
    drop(writer);
    let mut writer = MarketIngress::open(root, policy.clone()).unwrap();
    let sealed = writer.seal_for_backup().unwrap();
    let listed = backup_manifest(root, &policy.source, &policy.product).unwrap();
    assert_eq!(listed.wal, sealed.wal);
    assert_eq!(listed.access, policy);
    let page = cli(root, "read");
    assert!(page.status.success());
    let text = String::from_utf8(page.stdout).unwrap();
    assert_eq!(text.lines().count(), 3);
    for line in text.lines() {
        assert_eq!(
            serde_json::from_str::<Value>(line).unwrap()["event"]["license"],
            ALTERNATE
        );
    }
}
