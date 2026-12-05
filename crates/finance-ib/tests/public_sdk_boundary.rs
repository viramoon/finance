use serde::Deserialize;
use serde_json::Value;
use std::{
    collections::{BTreeMap, BTreeSet},
    fs,
    path::Path,
    process::Command,
};

#[derive(Deserialize)]
struct PublicApi {
    includes_private: bool,
    index: BTreeMap<String, Value>,
    paths: BTreeMap<u64, ItemPath>,
}

#[derive(Deserialize)]
struct ItemPath {
    path: Vec<String>,
}

fn public_sdk_references(doc: &Path) -> BTreeSet<String> {
    let api: PublicApi = serde_json::from_slice(&fs::read(doc).unwrap()).unwrap();
    assert!(
        !api.includes_private,
        "expected the externally reachable API"
    );
    // The path table can contain internal types. Only references from the
    // items in the public index establish an exposed type or impl.
    let sdk_paths: BTreeMap<_, _> = api
        .paths
        .into_iter()
        .filter(|(_, item)| item.path.first().is_some_and(|name| name == "ibapi"))
        .map(|(id, item)| (id, item.path.join("::")))
        .collect();
    let mut references = BTreeSet::new();
    for item in api.index.values() {
        collect_sdk_references(item, &sdk_paths, &mut references);
    }
    references
}

fn collect_sdk_references(
    value: &Value,
    sdk_paths: &BTreeMap<u64, String>,
    references: &mut BTreeSet<String>,
) {
    match value {
        Value::Object(fields) => {
            if let Some(path) = fields
                .get("id")
                .and_then(Value::as_u64)
                .and_then(|id| sdk_paths.get(&id))
            {
                references.insert(path.clone());
            }
            if fields
                .get("extern_crate")
                .is_some_and(|item| item["name"] == "ibapi")
            {
                references.insert("ibapi".into());
            }
            for value in fields.values() {
                collect_sdk_references(value, sdk_paths, references);
            }
        }
        Value::Array(items) => {
            for item in items {
                collect_sdk_references(item, sdk_paths, references);
            }
        }
        _ => {}
    }
}

// The pinned toolchain can emit its resolved Rustdoc JSON graph. Enable that
// output only in these child commands, and include hidden public items.
const DOC_FLAGS: &[&str] = &[
    "-Z",
    "unstable-options",
    "--output-format",
    "json",
    "--document-hidden-items",
];

fn checked(command: &mut Command) {
    let output = command.output().unwrap();
    assert!(
        output.status.success(),
        "{command:?} failed:\n{}\n{}",
        String::from_utf8_lossy(&output.stdout),
        String::from_utf8_lossy(&output.stderr)
    );
}

#[test]
fn finance_ib_public_api_has_no_sdk_types() {
    // This test runs from <target>/<profile>/deps. Reuse the workspace's
    // compiled dependencies for the documentation builds.
    let executable = std::env::current_exe().unwrap();
    let target = executable.ancestors().nth(3).unwrap();
    let crate_root = Path::new(env!("CARGO_MANIFEST_DIR"));
    for feature_set in ["--no-default-features", "--all-features"] {
        checked(
            Command::new(env!("CARGO"))
                .current_dir(crate_root)
                .env("RUSTC_BOOTSTRAP", "finance_ib")
                .args([
                    "rustdoc",
                    "--offline",
                    "--locked",
                    "--package",
                    "finance-ib",
                    "--lib",
                    feature_set,
                    "--target-dir",
                ])
                .arg(target)
                .arg("--")
                .args(DOC_FLAGS),
        );
        let references = public_sdk_references(&target.join("doc/finance_ib.json"));
        assert!(
            references.is_empty(),
            "finance-ib {feature_set} exposes SDK types: {references:?}"
        );
    }
}

#[test]
fn public_api_guard_rejects_resolved_sdk_aliases_and_traits() {
    let temp = tempfile::tempdir().unwrap();
    let source = temp.path().join("sdk.rs");
    let sdk = temp.path().join("libibapi.rlib");
    // Model the compiler's dependency paths with an inert local type.
    fs::write(&source, "pub struct Client;").unwrap();
    checked(
        Command::new("rustc")
            .args(["--crate-name", "ibapi", "--crate-type", "rlib", "-o"])
            .arg(&sdk)
            .arg(&source),
    );
    for (body, exposes_sdk) in [
        ("pub struct Peer { _client: ibapi::Client }", false),
        ("#[doc(hidden)] pub type Broker = ibapi::Client;", true),
        (
            "use ibapi as sdk; mod detail { pub type Broker = super::sdk::Client; }
             pub use detail::Broker as Peer;",
            true,
        ),
        (
            "pub struct Peer; impl From<ibapi::Client> for Peer {
                fn from(_: ibapi::Client) -> Self { Self }
             }",
            true,
        ),
        (
            "use ibapi as sdk; type Broker = sdk::Client; pub fn peer() -> Broker { loop {} }",
            true,
        ),
    ] {
        fs::write(&source, body).unwrap();
        checked(
            Command::new("rustdoc")
                .env("RUSTC_BOOTSTRAP", "finance_ib")
                .args(["--edition", "2024", "--crate-name", "finance_ib"])
                .args(DOC_FLAGS)
                .arg("--extern")
                .arg(format!("ibapi={}", sdk.display()))
                .arg("-o")
                .arg(temp.path())
                .arg(&source),
        );
        let references = public_sdk_references(&temp.path().join("finance_ib.json"));
        assert_eq!(references.contains("ibapi::Client"), exposes_sdk, "{body}");
    }
}
