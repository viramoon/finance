"""Verify stdlib-only isolation and lazy data-layer forwarding for research_catalog."""

import ast
from importlib.util import find_spec
import json
import os
from pathlib import Path
import subprocess
import sys
import textwrap
import unittest

import fertile_finance.research_catalog as research_catalog


REPO_ROOT = Path(__file__).resolve().parents[1]
PYTHON_ROOT = REPO_ROOT / "python"
TESTS_ROOT = REPO_ROOT / "tests"
DATA_LAYER_CATALOG = (
    PYTHON_ROOT / "fertile_finance" / "data_layer" / "research_catalog.py"
)


class ResearchCatalogLazyImportTests(unittest.TestCase):
    def _run_stdlib_subprocess(self, script: str) -> subprocess.CompletedProcess[str]:
        env = {
            "PATH": os.environ.get("PATH", ""),
            "PYTHONPATH": f"{PYTHON_ROOT}{os.pathsep}{TESTS_ROOT}",
            "PYTHONDONTWRITEBYTECODE": "1",
        }
        for key in ("HOME", "TMPDIR", "TEMP", "TMP"):
            if key in os.environ:
                env[key] = os.environ[key]
        return subprocess.run(
            [sys.executable, "-B", "-S", "-c", textwrap.dedent(script)],
            cwd=REPO_ROOT,
            env=env,
            text=True,
            capture_output=True,
            timeout=60,
            check=False,
        )

    def test_retired_source_is_not_exported_without_dependencies(self):
        names = [name for name in dir(research_catalog) if "yahoo" in name.lower()]
        self.assertEqual(names, [])

    def test_stdlib_import_blocks_heavy_packages_and_resolves_domain_exports(self):
        proc = self._run_stdlib_subprocess(
            """
            import importlib.abc
            import json
            import sys

            BLOCKED = frozenset({
                "exchange_calendars",
                "nautilus_trader",
                "pandas",
                "pyarrow",
            })

            class BlockHeavyImports(importlib.abc.MetaPathFinder):
                def find_spec(self, fullname, path, target=None):
                    top = fullname.split(".", 1)[0]
                    if top in BLOCKED:
                        raise ModuleNotFoundError(
                            f"blocked third-party import: {top}", name=top
                        )
                    return None

            for mod in list(sys.modules):
                if mod.split(".", 1)[0] in BLOCKED:
                    del sys.modules[mod]
            sys.meta_path.insert(0, BlockHeavyImports())

            import fertile_finance.research_catalog as rc

            assert "fertile_finance.data_layer.research_catalog" not in sys.modules
            assert not (BLOCKED & {m.split(".", 1)[0] for m in sys.modules})

            names = dir(rc)
            assert "fertile_finance.data_layer.research_catalog" not in sys.modules
            for expected in (
                "FactorResearchCatalog",
                "RegisteredFactor",
                "ResearchState",
                "ResearchTransition",
                "FactorDefinition",
                "ResearchError",
                "EPOCH",
                "import_catalog",
                "load_interval",
                "nyse",
                "sessions",
                "bar_type",
                "cash_equity",
                "main",
            ):
                assert expected in names, f"missing from dir(rc): {expected}"

            catalog = rc.FactorResearchCatalog()
            factor = rc.FactorDefinition(
                factor_id="fixture.lazy",
                version="1.0.0",
                definition="Synthetic stdlib check",
                parameters={},
                unit="score",
                asset_scope=("cash_equity",),
                data_version="v1",
                availability_rule="Fixed release before open",
                missing_policy="exclude",
                warmup_sessions=0,
                license="Synthetic test fixture",
            )
            entry = catalog.register(factor)
            assert entry.state == rc.ResearchState.RESEARCH
            advanced = catalog.transition(
                factor.factor_id,
                factor.version,
                rc.ResearchState.OUT_OF_SAMPLE_VALIDATION,
                reason="Protocol frozen",
                evidence_ref="review/protocol/v1",
            )
            assert isinstance(advanced, rc.RegisteredFactor)
            assert isinstance(advanced.history[0], rc.ResearchTransition)

            for missing in ("_private_nonexistent", "not_a_catalog_symbol"):
                try:
                    getattr(rc, missing)
                except AttributeError:
                    pass
                else:
                    raise AssertionError(f"expected AttributeError for {missing}")
            assert "fertile_finance.data_layer.research_catalog" not in sys.modules

            try:
                _ = rc.sessions
            except ModuleNotFoundError as exc:
                assert exc.name in BLOCKED
            else:
                raise AssertionError("expected lazy data-layer import to trigger blocker")

            print(json.dumps({"ok": True, "dir_count": len(names)}))
            """
        )
        self.assertEqual(proc.returncode, 0, proc.stderr or proc.stdout)
        payload = json.loads(proc.stdout.strip())
        self.assertTrue(payload["ok"])
        self.assertGreaterEqual(payload["dir_count"], 57)

    def test_factor_store_runs_in_stdlib_only_subprocess_with_heavy_deps_blocked(self):
        proc = self._run_stdlib_subprocess(
            """
            import importlib.abc
            import json
            import sys
            import unittest

            BLOCKED = frozenset({"exchange_calendars", "nautilus_trader"})

            class BlockHeavyImports(importlib.abc.MetaPathFinder):
                def find_spec(self, fullname, path, target=None):
                    top = fullname.split(".", 1)[0]
                    if top in BLOCKED:
                        raise ModuleNotFoundError(
                            f"blocked third-party import: {top}", name=top
                        )
                    return None

            sys.meta_path.insert(0, BlockHeavyImports())

            suite = unittest.defaultTestLoader.discover("tests", pattern="test_factor_store.py")
            runner = unittest.TextTestRunner(verbosity=0)
            result = runner.run(suite)
            assert "fertile_finance.data_layer.research_catalog" not in sys.modules
            assert result.wasSuccessful(), f"failures={result.failures} errors={result.errors}"
            assert result.testsRun > 0
            print(json.dumps({"tests_run": result.testsRun}))
            """
        )
        self.assertEqual(proc.returncode, 0, proc.stderr or proc.stdout)
        payload = json.loads(proc.stdout.strip())
        self.assertGreaterEqual(payload["tests_run"], 5)

    def test_lazy_attribute_forwarding_star_import_and_cli_dispatch(self):
        proc = self._run_stdlib_subprocess(
            """
            import importlib.abc
            import importlib.machinery
            import json
            import runpy
            import sys

            TARGET = "fertile_finance.data_layer.research_catalog"
            loads = []

            class StubLoader(importlib.abc.Loader):
                def create_module(self, spec):
                    return None

                def exec_module(self, module):
                    loads.append(module.__name__)
                    for export_name in (
                        "Bar", "BarType", "CENT", "DECIMAL", "Decimal", "Equity",
                        "FIELDS", "FIXED_PRECISION", "ID", "InstrumentId",
                        "InvalidOperation", "LATEST", "MANIFEST", "ParquetDataCatalog",
                        "Path", "Price", "Quantity", "RAW_ACTIONS", "RAW_BASIS",
                        "SOURCE", "Symbol", "USD", "BINDING_SCHEMA",
                        "LicensePolicy", "valid_source", "argparse",
                        "bar_type", "cash_equity", "csv", "date",
                        "hashlib", "import_catalog", "io", "iso_date", "json",
                        "load_interval", "nyse", "os", "parse_rows",
                        "pd", "price", "re", "research_root", "sessions", "tempfile",
                    ):
                        setattr(module, export_name, f"stub:{export_name}")
                    module.cli_calls = 0

                    def stub_main():
                        module.cli_calls += 1

                    module.main = stub_main

            class StubFinder(importlib.abc.MetaPathFinder):
                def find_spec(self, fullname, path, target=None):
                    if fullname == TARGET:
                        return importlib.machinery.ModuleSpec(fullname, StubLoader())
                    return None

            sys.meta_path.insert(0, StubFinder())

            import fertile_finance.research_catalog as rc

            assert loads == [], f"unexpected eager load: {loads}"
            assert rc.sessions == "stub:sessions"
            assert loads == [TARGET]
            assert rc.import_catalog == "stub:import_catalog"
            assert loads == [TARGET]

            public_names = [n for n in dir(rc) if not n.startswith("_")]
            for name in public_names:
                value = getattr(rc, name)
                assert value is not None

            runpy.run_module("fertile_finance.research_catalog", run_name="__main__")
            assert sys.modules[TARGET].cli_calls == 1
            print(json.dumps({"loads": len(loads), "exported": len(public_names)}))
            """
        )
        self.assertEqual(proc.returncode, 0, proc.stderr or proc.stdout)
        payload = json.loads(proc.stdout.strip())
        self.assertEqual(payload["loads"], 1)
        self.assertGreaterEqual(payload["exported"], 57)

        if (
            find_spec("exchange_calendars") is not None
            and find_spec("nautilus_trader") is not None
        ):
            from fertile_finance.data_layer import research_catalog as data_catalog

            for symbol in (
                "CENT",
                "LATEST",
                "bar_type",
                "cash_equity",
                "import_catalog",
                "iso_date",
                "load_interval",
                "main",
                "nyse",
                "research_root",
                "sessions",
            ):
                self.assertIs(
                    getattr(research_catalog, symbol),
                    getattr(data_catalog, symbol),
                )

    def test_all_public_symbols_from_data_layer_and_domain_remain_exposed(self):
        tree = ast.parse(
            DATA_LAYER_CATALOG.read_text(encoding="utf-8"),
            filename=str(DATA_LAYER_CATALOG),
        )
        data_layer_public: set[str] = set()
        for node in tree.body:
            if isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                names = [node.name]
            elif isinstance(node, ast.Assign):
                names = [
                    target.id for target in node.targets if isinstance(target, ast.Name)
                ]
            elif isinstance(node, ast.AnnAssign) and isinstance(node.target, ast.Name):
                names = [node.target.id]
            elif isinstance(node, (ast.Import, ast.ImportFrom)):
                names = [
                    alias.asname or alias.name.split(".", 1)[0] for alias in node.names
                ]
            else:
                names = []
            for name in names:
                if not name.startswith("_"):
                    data_layer_public.add(name)

        expected = data_layer_public | {
            "FactorDefinition",
            "FactorResearchCatalog",
            "RegisteredFactor",
            "ResearchState",
            "ResearchTransition",
        }
        exposed = {name for name in dir(research_catalog) if not name.startswith("_")}
        self.assertTrue(
            expected.issubset(exposed),
            f"missing public symbols: {sorted(expected - exposed)}",
        )


if __name__ == "__main__":
    unittest.main()
