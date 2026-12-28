"""Keep a minimal handoff verdict in the existing private local store."""

from ...core.research_plan import digest
from ...domain.research_handoff import Report
from .storage import Local


def save(store: Local, report: Report) -> str:
    if type(store) is not Local:
        raise ValueError("handoff verdicts remain local")
    payload = report.summary()
    name = "handoff-" + report.run_sha256 + "-" + digest(payload) + ".json"
    with store.locked():
        store.put(name, payload)
        if store.require(name, len(payload)) != payload:
            raise ValueError("private verdict readback failed")
    return name
