"""Keep the patched Finance SDK distinct from the registry copy inside Nautilus."""

from pathlib import Path
import sys
import tempfile
import tomllib
import unittest

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0, str(ROOT / "scripts"))

from scripts.nautilus_security import finance_ibapi_source, registry_check


def inventory(lock, **kwargs):
    packages = tomllib.loads(lock.read_text())["package"]
    return registry_check(
        lock,
        {
            "database": {"advisory-count": 1},
            "settings": {"ignore": []},
            "warnings": {},
            "lockfile": {"dependency-count": len(packages)},
        },
        **kwargs,
    )


class IbapiSourceTest(unittest.TestCase):
    def test_workspace_and_lock_select_the_same_git_source(self):
        pin = finance_ibapi_source(ROOT / "Cargo.toml")
        result = inventory(ROOT / "Cargo.lock", ibapi_source=pin)
        self.assertEqual(
            result["git_packages"],
            [{"name": "ibapi", "version": "3.2.0", "source": pin}],
        )
        self.assertFalse((ROOT / "third_party/ibapi/Cargo.toml").exists())

    def test_other_sources_and_ambiguous_pins_are_rejected(self):
        rev = "a" * 40
        manifest = (
            '[workspace.dependencies]\nibapi = { version = "=3.2.0", '
            f'git = "https://github.com/viramoon/rust-ibapi.git", rev = "{rev}" }}\n'
        )
        with tempfile.TemporaryDirectory() as tmp:
            path = Path(tmp, "Cargo.toml")
            for bad in (
                manifest.replace("viramoon", "another"),
                manifest.replace(rev, "main"),
                manifest.replace("=3.2.0", "3.2.0"),
                manifest.replace("rev =", 'branch = "main", rev ='),
            ):
                with self.subTest(bad=bad), self.assertRaises(ValueError):
                    path.write_text(bad)
                    finance_ibapi_source(path)
            path.write_text(manifest)
            pin = finance_ibapi_source(path)
            registry = (
                '[[package]]\nname="demo"\nversion="1.0.0"\n'
                'source="registry+https://github.com/rust-lang/crates.io-index"\n'
            )
            sdk = f'[[package]]\nname="ibapi"\nversion="3.2.0"\nsource="{pin}"\n'
            lock = Path(tmp, "Cargo.lock")
            lock.write_text(registry + sdk)
            with self.assertRaises(ValueError):
                inventory(lock)  # No Git exception for Nautilus.
            result = inventory(lock, ibapi_source=pin)
            self.assertEqual(result["registry_packages"], 1)
            for bad in (
                "",
                sdk + sdk,
                sdk.replace("3.2.0", "6.2.0"),
                sdk.replace("#" + rev, "#" + "b" * 40),
                sdk.replace("viramoon", "another"),
                sdk + sdk.replace('name="ibapi"', 'name="other"'),
                sdk.split("source=")[0],
                sdk.replace(
                    pin, "registry+https://github.com/rust-lang/crates.io-index"
                ),
            ):
                with self.subTest(bad=bad), self.assertRaises(ValueError):
                    lock.write_text(registry + bad)
                    inventory(lock, ibapi_source=pin)
