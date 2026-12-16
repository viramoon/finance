"""Build the exact same small Python worker on each trusted control machine."""

from io import BytesIO
from pathlib import Path
from zipfile import ZipFile, ZipInfo


WORKER_MODULES = (
    "core/research_decimal.py",
    "core/research_plan.py",
    "data_layer/research_snapshot.py",
    "domain/daily_ridge.py",
    "domain/factor_evaluation.py",
    "domain/research_factors.py",
    "domain/research_stats.py",
    "runtime/research/worker.py",
)


def worker_package() -> bytes:
    # Explicit source list, no recursive checkout, no .pyc, original mtimes or paths.
    root = Path(__file__).resolve().parents[2]
    buffer = BytesIO()
    with ZipFile(buffer, "w") as archive:
        for package in (
            "",
            "core/",
            "data_layer/",
            "domain/",
            "runtime/",
            "runtime/research/",
        ):
            archive.writestr(ZipInfo(f"fertile_finance/{package}__init__.py"), b"")
        for name in WORKER_MODULES:
            archive.writestr(
                ZipInfo("fertile_finance/" + name), (root / name).read_bytes()
            )
        archive.writestr(
            ZipInfo("__main__.py"),
            b"from fertile_finance.runtime.research.worker import main\nmain()\n",
        )
    return buffer.getvalue()
