"""Build the exact same small Python worker on each trusted control machine."""

from io import BytesIO
from pathlib import Path
from zipfile import ZipFile, ZipInfo


from ...core.research_plan import TEMPLATE
from ...core.study_evidence import CATEGORIES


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


EVENT_MODULES = (
    "core/research_decimal.py",
    "core/research_plan.py",
    "core/study_request.py",
    "core/study_evidence.py",
    "core/macro_event.py",
    "data_layer/event_projection.py",
    "domain/decision_window.py",
    "domain/event_disclosure.py",
    "domain/event_returns.py",
    "domain/event_trial.py",
    "domain/event_windows.py",
    "domain/macro_events.py",
    "runtime/research/isolated_events.py",
)


def worker_package(template: str = TEMPLATE) -> bytes:
    if template != TEMPLATE and template not in CATEGORIES:
        raise ValueError("Unknown local worker")
    event = template != TEMPLATE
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
        for name in EVENT_MODULES if event else WORKER_MODULES:
            archive.writestr(
                ZipInfo("fertile_finance/" + name), (root / name).read_bytes()
            )
        archive.writestr(
            ZipInfo("__main__.py"),
            b"from fertile_finance.runtime.research.isolated_events import main\nmain()\n"
            if event
            else b"from fertile_finance.runtime.research.worker import main\nmain()\n",
        )
    return buffer.getvalue()
