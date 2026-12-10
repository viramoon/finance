from pathlib import Path
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest


SCRIPT = Path(__file__).resolve().parents[1] / "scripts" / "check_python_layers.py"
LAYER_PACKAGES = ("core", "data_layer", "domain", "runtime")


class PythonLayersTest(unittest.TestCase):
    def test_repository_implementation_respects_layers(self):
        result = subprocess.run(
            [sys.executable, str(SCRIPT)], text=True, capture_output=True, check=False,
        )
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("no upward imports, module cycles or layer cycles", result.stdout)

    def run_guard(self, sources):
        with TemporaryDirectory() as directory:
            root = Path(directory) / "fertile_finance"
            root.mkdir()
            (root / "__init__.py").touch()
            for layer in LAYER_PACKAGES:
                package = root / layer
                package.mkdir()
                (package / "__init__.py").touch()
                (package / "base.py").touch()
            for relative, source in sources.items():
                path = root / relative
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(source, encoding="utf-8")
            return subprocess.run(
                [sys.executable, str(SCRIPT), "--package-root", str(root)],
                text=True, capture_output=True, check=False,
            )

    def test_accepts_acyclic_peer_and_downward_absolute_and_relative_imports(self):
        result = self.run_guard({
            "core/items.py": "raise AssertionError('Must not execute sources')\n",
            "data_layer/base.py": "from ..core.items import Thing\n",
            "domain/base.py": "from fertile_finance.data_layer import base\n",
            "domain/extra.py": "from .base import helpers\nfrom ..data_layer.base import Below\n",
            "runtime/base.py": "import fertile_finance.domain.extra\n",
        })
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertIn("6 implementation modules, 5 internal pairs, 5 import sites", result.stdout)
        self.assertIn("data (1)", result.stdout)
        self.assertIn("no upward imports, module cycles or layer cycles", result.stdout)

    def test_rejects_type_checking_and_local_upward_edges_and_reports_both_sites(self):
        result = self.run_guard({
            "data_layer/base.py": (
                "from typing import TYPE_CHECKING\n"
                "if TYPE_CHECKING:\n"
                "    from fertile_finance.domain.base import Thing\n"
                "def read():\n"
                "    from ..domain.base import Thing\n"
                "    return Thing\n"
            ),
            "domain/base.py": "from fertile_finance.data_layer.base import Below\n",
        })
        self.assertEqual(result.returncode, 1)
        self.assertIn("base.py:3: upward import fertile_finance.data_layer.base -> fertile_finance.domain.base", result.stderr)
        self.assertIn("base.py:5: upward import fertile_finance.data_layer.base -> fertile_finance.domain.base", result.stderr)
        self.assertIn("2 internal pairs, 3 import sites", result.stdout)
        self.assertIn("Module cycle:", result.stderr)
        self.assertIn("Layer cycle:", result.stderr)

    def test_rejects_cycle_within_one_layer_without_marking_a_layer_cycle(self):
        result = self.run_guard({
            "domain/base.py": "from . import loop\n",
            "domain/loop.py": "from .base import value\n",
        })
        self.assertEqual(result.returncode, 1)
        self.assertIn("Module cycle:", result.stderr)
        self.assertNotIn("Layer cycle:", result.stderr)

    def test_rejects_compatibility_imports_from_implementation_and_literal_dynamic_upward_imports(self):
        result = self.run_guard({
            "legacy.py": "from .runtime import base\n",
            "core/base.py": "from fertile_finance.legacy import adapter\n",
            "data_layer/base.py": (
                "from importlib import import_module as use_import\n"
                "def late_use():\n"
                "    return use_import('..runtime.base', __package__)\n"
            ),
        })
        self.assertEqual(result.returncode, 1)
        self.assertIn("imports noncanonical or unknown module fertile_finance.legacy", result.stderr)
        self.assertIn("data_layer/base.py:3: upward import fertile_finance.data_layer.base -> fertile_finance.runtime.base", result.stderr)

    def test_checks_package_initializers(self):
        result = self.run_guard({"core/__init__.py": "from ..data_layer.base import example\n"})
        self.assertEqual(result.returncode, 1)
        self.assertIn("upward import fertile_finance.core -> fertile_finance.data_layer.base", result.stderr)
