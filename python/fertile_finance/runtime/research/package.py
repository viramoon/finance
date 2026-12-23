"""Build the exact same small Python worker on each trusted control machine."""

from functools import cache
from io import BytesIO
from pathlib import Path
import stat
from zipfile import ZipFile, ZipInfo

from ...core.research_plan import TEMPLATE
from ...core.study_evidence import CATEGORIES


SEARCH = "domain/research_search.py"
DAILY_ENTRY = "runtime/research/isolated.py"
EVENT_ENTRY = "runtime/research/isolated_events.py"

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
    EVENT_ENTRY,
)


_ROOT = Path(__file__).resolve().parents[2]


def _source(name: str) -> bytes | None:
    path = _ROOT / name
    try:
        mode = path.stat().st_mode
        if stat.S_ISREG(mode) and mode & 0o444:
            return path.read_bytes()
    except OSError:
        pass
    return None


# Pin both available and missing dependencies at startup. Control-only
# operations do not need an installed worker. Never fill gaps on demand.
_STARTUP = {
    name: source
    for name in {*WORKER_MODULES, *EVENT_MODULES, SEARCH, DAILY_ENTRY}
    if (source := _source(name)) is not None
}
_CHANGED: set[str] = set()


class EngineChanged(ValueError):
    """The in-memory runtime cannot adopt a new version from disk."""


def checked_source(name: str) -> bytes:
    original = _STARTUP.get(name)
    if original is not None and name not in _CHANGED and _source(name) == original:
        return original
    _CHANGED.add(name)
    raise EngineChanged(
        "Research code unavailable or changed. Restart from a trusted version"
    )


def worker_package(template: str = TEMPLATE) -> bytes:
    if template != TEMPLATE and template not in CATEGORIES:
        raise ValueError("Unknown local worker")
    event = template != TEMPLATE
    for name in EVENT_MODULES if event else WORKER_MODULES:
        checked_source(name)
    return _archive(event)


@cache
def _archive(event: bool) -> bytes:
    # Cache only the zip of immutable bytes, never a compatibility decision.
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
            archive.writestr(ZipInfo("fertile_finance/" + name), _STARTUP[name])
        archive.writestr(
            ZipInfo("__main__.py"),
            b"from fertile_finance.runtime.research.isolated_events import main\nmain()\n"
            if event
            else b"from fertile_finance.runtime.research.worker import main\nmain()\n",
        )
    return buffer.getvalue()
