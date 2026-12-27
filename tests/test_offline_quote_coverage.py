"""Exercise the existing native-print fixtures without a production collector."""

from pathlib import Path
import subprocess
import sys
import unittest


class OfflineCoverage(unittest.TestCase):
    def test_native_quote_audit_does_not_load_restore_or_collection(self):
        base = Path(__file__).resolve().parents[1]
        subprocess.run(
            [
                sys.executable,
                "-I",
                "-B",
                "-c",
                """
import sys
sys.path[:0] = sys.argv[1:]
for module in ("collect", "terminal", "restore"):
    sys.modules["fertile_finance.data_layer.option_history." + module] = None

from fertile_finance.domain.research_coverage import inspect_print
from test_research_coverage import EARLY, native

def audit(trade):
    return inspect_print(trade, EARLY, symbol="DEMO", license_id="synthetic")[1]

if audit(native()) != "paired":
    raise ValueError("the archived quote did not survive the offline projection")
if audit(native(4, correction=True, condition=40)) != "correction":
    raise ValueError("the offline projection lost a correction")
""",
                str(base / "python"),
                str(base / "tests"),
            ],
            check=True,
        )
