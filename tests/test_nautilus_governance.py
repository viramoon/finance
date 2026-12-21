"""Fail closed on cross-profile, wrong-source and untrusted wheel reuse."""

import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import patch
from zipfile import ZipFile

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

from scripts import nautilus_acceptance as acceptance
from scripts.nautilus_inputs import check_env, fingerprint, sha256
from scripts.nautilus_security import audit, registry_check, review
from scripts.nautilus_upstream import select, resolve
from scripts.nautilus_wheel import check_tag, validate_trace, verify, native_hashes


def trace(mode):
    release = mode == "release"
    return {
        "crate_types": ["rlib", "cdylib"],
        "cargo": "cargo build --lib "
        + ("--release" if release else "--profile ci-pr-wheel")
        + " --locked --no-default-features --features ffi,high-precision",
        "rustc": ["codegen-units=1"]
        + (
            ["opt-level=3", "panic=abort", "strip=symbols", "link-arg=-s"]
            if release
            else [
                "strip=debuginfo",
                "debug-assertions=off",
                "link-arg=-fuse-ld=lld",
                "link-arg=-Wl,-z,norelro",
            ]
        ),
        "features": ['feature="high-precision"'],
        "clang": ["-O3"]
        + (
            ["-O2", "-pipe", "-ffunction-sections", "-fdata-sections"]
            if release
            else []
        ),
        "link": [
            "-shared",
            "-Wl,--gc-sections",
            "-Wl,--as-needed",
            "-Wl,-z,noexecstack",
        ],
    }


class Governance(unittest.TestCase):
    def test_release_and_preview_are_distinct(self):
        stable = {"draft": False, "prerelease": False, "tag_name": "v1.231.0"}
        preview = {"draft": False, "prerelease": True, "tag_name": "v2.0.0rc11"}
        self.assertEqual(
            select(stable, [preview | {"draft": True}, preview, stable]),
            (stable, preview),
        )
        for invalid in (
            preview,
            stable | {"draft": True},
            preview | {"prerelease": False},
            stable | {"tag_name": "main"},
        ):
            with self.assertRaises(ValueError):
                select(invalid, [])
        with patch(
            "scripts.nautilus_upstream.git",
            return_value="a" * 40
            + " refs/tags/v1.2.3\n"
            + "b" * 40
            + " refs/tags/v1.2.3^{}",
        ):
            self.assertEqual(resolve({"v1.2.3"}), {"v1.2.3": "b" * 40})
        with self.assertRaises(ValueError):
            resolve({"--upload-pack=invalid"})

    def test_only_exact_version_pairs_are_in_build_tree(self):
        entries = [
            {
                "package": {"name": "example", "version": v},
                "advisory": {"id": "id-" + v},
                "versions": {"patched": []},
            }
            for v in ["1", "2"]
        ]
        result = review(
            {
                "vulnerabilities": {"list": entries},
                "warnings": {},
                "lockfile": {"dependency-count": 2},
            },
            "example v1 (*)\n",
            {"vulnerabilities": [], "adverse_statuses": []},
        )
        self.assertEqual(result["in_build_tree"], 1)
        self.assertEqual(result["status"], "review_required")

    def test_missing_index_is_an_error_even_when_the_scan_exit_code_matches(self):
        with tempfile.TemporaryDirectory() as tmp:
            output = Path(tmp, "audit.json")
            for found in (True, False):
                findings = [{"id": "example"}] if found else []
                data = {
                    "vulnerabilities": {
                        "count": len(findings),
                        "list": findings,
                        "found": found,
                    }
                }
                valid = [
                    sys.executable,
                    "-c",
                    "import sys; print(sys.argv[1]); sys.stderr.write(sys.argv[2]);"
                    "sys.exit(int(sys.argv[3]))",
                    json.dumps(data),
                ]
                for error, code in (
                    ("error: couldn't check if the package is yanked", int(found)),
                    ("", 1 - int(found)),
                ):
                    with (
                        self.subTest(found=found, error=error),
                        self.assertRaises(ValueError),
                    ):
                        audit([*valid, error, str(code)], output)
                    self.assertFalse(output.exists())
                self.assertEqual(audit([*valid, "", str(int(found))], output), data)
                self.assertEqual(json.loads(output.read_bytes()), data)
                output.unlink()

    def test_scan_rejects_inconsistent_json_counts(self):
        for obj in [
            {"vulnerabilities": {"found": False, "list": [{}], "count": 0}},
            {
                "vulnerabilities": [],
                "adverse_statuses": [{}],
                "summary": {
                    "audited_packages": 2,
                    "vulnerabilities": 0,
                    "adverse_statuses": 0,
                },
            },
        ]:
            with tempfile.TemporaryDirectory() as folder:
                with self.assertRaises(ValueError):
                    audit(
                        [
                            sys.executable,
                            "-c",
                            "import sys; print(sys.argv[1])",
                            json.dumps(obj),
                        ],
                        Path(folder, "out"),
                    )

    def test_withdrawals_require_review_and_match_actual_locked_versions(self):
        report = {
            "database": {"advisory-count": 1},
            "settings": {"ignore": []},
            "vulnerabilities": {"list": []},
            "warnings": {"yanked": [{"package": {"name": "demo", "version": "1.1.0"}}]},
            "lockfile": {"dependency-count": 2},
        }
        with tempfile.TemporaryDirectory() as tmp:
            lock = Path(tmp, "Cargo.lock")
            lock.write_text(
                '[[package]]\nname="internal"\nversion="0.1.0"\n'
                '[[package]]\nname="demo"\nversion="1.1.0"\n'
                'source="registry+https://github.com/rust-lang/crates.io-index"\n',
                encoding="utf-8",
            )
            self.assertEqual(
                registry_check(lock, report),
                {
                    "registry_packages": 1,
                    "yanked": [{"name": "demo", "version": "1.1.0"}],
                },
            )
            result = review(
                report, "demo v1.1.0", {"vulnerabilities": [], "adverse_statuses": []}
            )
            self.assertEqual(result["status"], "review_required")
            for change in (
                {"settings": {"ignore": ["test"]}},
                {"database": {"advisory-count": 0}},
                {"lockfile": {"dependency-count": 1}},
            ):
                with self.assertRaises(ValueError):
                    registry_check(lock, {**report, **change})
            report["warnings"]["yanked"][0]["package"]["version"] = "1.0.0"
            with self.assertRaises(ValueError):
                registry_check(lock, report)

    def test_invalid_modes_stop_before_dependency_install(self):
        for bad in (
            {"BUILD_MODE": "debug"},
            {"BUILD_MODE": ""},
            {"BUILD_MODE": "ci-pr-wheel"},
            {"HIGH_PRECISION": "false"},
            {"HIGH_PRECISION": "0"},
        ):
            process = subprocess.run(
                ["bash", "scripts/build.sh"],
                cwd=ROOT,
                env={**os.environ, **bad, "FINANCE_TOOLCHAIN_ENV": "/dev/null"},
                capture_output=True,
                text=True,
                timeout=5,
            )
            self.assertEqual(process.returncode, 2)
            self.assertRegex(process.stderr, "BUILD_MODE|HIGH_PRECISION")

    def test_reject_overrides_and_effective_profile_drift(self):
        good = {
            "BUILD_MODE": "release",
            "HIGH_PRECISION": "true",
            "PARALLEL_BUILD": "false",
        }
        for var in (
            "CFLAGS",
            "CARGO_PROFILE_RELEASE_OPT_LEVEL",
            "CARGO_ENCODED_RUSTFLAGS",
            "DRY_RUN",
            "RUSTFLAGS",
            "RUSTC_WRAPPER",
            "PYO3_ONLY",
            "CARGO_BUILD_TARGET",
            "SKIP_RUST_DYLIB_COPY",
        ):
            with self.subTest(var=var), self.assertRaises(ValueError):
                check_env({**good, var: "1"})
        for mode in ("release", "ci-pr"):
            validate_trace(trace(mode), mode)
            with self.assertRaises(ValueError):
                validate_trace(trace(mode), "ci-pr" if mode == "release" else "release")
            for wrong in (
                {"features": []},
                {"crate_types": ["cdylib"]},
                {"rustc": trace(mode)["rustc"] + ["lto=fat"]},
                {"rustc": ["codegen-units=4"]},
                {"link": []},
                {"cargo": trace(mode)["cargo"].replace("--locked", "")},
            ):
                with (
                    self.subTest(mode=mode, wrong=wrong),
                    self.assertRaises(ValueError),
                ):
                    validate_trace(trace(mode) | wrong, mode)
        with self.assertRaises(ValueError):
            validate_trace(
                trace("release") | {"clang": trace("release")["clang"] + ["-O0"]},
                "release",
            )
        for mode in ("release", "ci-pr"):
            modified = trace(mode)
            if mode == "release":
                modified["rustc"].append("link-arg=-Wl,-z,norelro")
            else:
                modified["rustc"].remove("link-arg=-Wl,-z,norelro")
            with self.subTest(mode=mode), self.assertRaises(ValueError):
                validate_trace(modified, mode)

    def test_bound_recipe_rejects_tampering_and_stale_cache(self):
        with tempfile.TemporaryDirectory() as temp:
            root = Path(temp)
            tag = "cp312-cp312-manylinux_2_36_x86_64"
            wheel = root / f"nautilus_trader-1.231.0-{tag}.whl"
            with ZipFile(wheel, "w") as archive:
                prefix = "nautilus_trader-1.231.0.dist-info/"
                archive.writestr(
                    prefix + "WHEEL", f"Root-Is-Purelib: false\nTag: {tag}\n"
                )
                archive.writestr(
                    prefix + "METADATA", "Name: nautilus_trader\nVersion: 1.231.0\n"
                )
                for item in ("core/nautilus_pyo3", "model/objects", "backtest/engine"):
                    archive.writestr("nautilus_trader/" + item + ".so", b"synthetic")
            recipe = {
                "schema": 1,
                "version": "1.231.0",
                "source": "a" * 40,
                "mode": "release",
                "high_precision": True,
                "target": {
                    "abi": "cpython-312-x86_64-linux-gnu",
                    "arch": "x86_64",
                    "libc": "glibc 2.36",
                },
            }
            key = fingerprint(recipe)
            manifest = root / "build.json"
            proof = {
                "build_id": key,
                "inputs": recipe,
                "wheel": wheel.name,
                "size": wheel.stat().st_size,
                "sha256": sha256(wheel),
                "compiler": trace("release"),
                "extensions": native_hashes(wheel),
            }
            manifest.write_text(json.dumps(proof))
            trusted = sha256(manifest)
            (root / "SHA256SUMS").write_text(f"{sha256(wheel)}  {wheel.name}\n")
            (root / "source-commit").write_text("a" * 40 + "\n")
            self.assertEqual(verify(root, key, recipe, trusted), wheel)
            with self.assertRaisesRegex(ValueError, "ABI or target"):
                check_tag(
                    wheel,
                    recipe | {"target": recipe["target"] | {"libc": "glibc 2.39"}},
                )
            for change in (
                {"mode": "ci-pr"},
                {"high_precision": False},
                {"source": "b" * 40},
                {"target": {"abi": "cp313"}},
                {"patch_revision": 1},
                {"sha256": {"uv.lock": "1"}},
            ):
                new = recipe | change
                with self.assertRaises(ValueError):
                    verify(root, fingerprint(new), new, trusted)
            with self.assertRaises(ValueError):
                verify(root, key, recipe, "1" * 64)
            (root / "extra.whl").symlink_to(wheel)
            with self.assertRaises(ValueError):
                verify(root, key, recipe, trusted)
            (root / "extra.whl").unlink()
            wheel.write_bytes(b"tamper")
            with self.assertRaises(ValueError):
                verify(root, key, recipe, trusted)
            forged = proof | {
                "size": 6,
                "sha256": hashlib.sha256(b"tamper").hexdigest(),
            }
            manifest.write_text(json.dumps(forged))
            (root / "SHA256SUMS").write_text(f"{sha256(wheel)}  {wheel.name}\n")
            with self.assertRaises(ValueError):
                verify(root, key, recipe, trusted)

    def test_elf_coverage_and_production_relro(self):
        proof = {
            "extensions": {"a.so": "1", "b.so": "2"},
            "inputs": {"mode": "release"},
        }
        security = {"count": 2, "non_exec_stack": 2, "relro": 2, "bind_now": 1}
        acceptance.validate_security(security, proof)
        for key in security:
            with self.subTest(key=key), self.assertRaises(ValueError):
                acceptance.validate_security(security | {key: 0}, proof)

    def test_no_equal_but_wrong_result(self):
        result = {"signals": []}
        with self.assertRaisesRegex(ValueError, "signals"):
            acceptance.expected(result)

    def test_percentiles_use_nearest_rank(self):
        self.assertEqual(
            acceptance.percentiles(range(100, 0, -1)), {"p50": 50, "p95": 95, "p99": 99}
        )


if __name__ == "__main__":
    unittest.main()
