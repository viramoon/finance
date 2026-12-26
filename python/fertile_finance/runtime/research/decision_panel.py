"""Freeze each SDK input at the decision it belongs to, before any DAG or fit."""

from collections.abc import Mapping, Sequence
from typing import Any

from ...core.object_ref import CatalogIndex, Envelope
from ...core.research_dataset import PIT_CLOCKS, PitLookaheadError, visible_ts_ns
from ...core.study_v4 import StudyRequestV4, StudyV4Error

PIT_POLICY = "decision-close.v2"
SDK_PANEL_SOURCES = frozenset(
    {"matrix_factor_miner", "research_dl_trainer", "research_combo_optimizer"}
)


def decision_clock(req: StudyRequestV4) -> str:
    values = dict(req.search_space.param_grid).get("pit_clock", ("public",))
    if len(values) != 1 or values[0] not in PIT_CLOCKS:
        raise StudyV4Error("pit_clock requires exactly one public or recorded clock")
    return values[0]


def check_panel(env: Envelope, clock: str | None = None) -> None:
    if env.ref.kind != "factor_panel" or env.source not in SDK_PANEL_SOURCES:
        return
    if PIT_POLICY not in env.topics:
        raise PitLookaheadError(
            "Legacy SDK factor requires recomputation in a new version"
        )
    if clock is not None and f"pit-{clock}" not in env.topics:
        raise PitLookaheadError("Upstream factor and study PIT clocks differ")


def check_study_clock(req: StudyRequestV4, catalog: CatalogIndex) -> None:
    clock = decision_clock(req)
    for ref in req.factor_refs:
        env = catalog.get(ref)
        if env is not None:
            check_panel(env, clock)


def decision_cells(
    rows: Sequence[Mapping[str, Any]], *, clock: str, freeze_ns: int
) -> dict[tuple[str, int], Mapping[str, Any]]:
    """One immutable observation per asset and close. Never revise an old decision.

    A missed close stays missing, including in the history of later decisions.
    Keep the time slot itself for rolling windows. Conflicting simultaneous
    revisions lack a trustworthy order, so exclude the cell in either order.
    """
    cells: dict[tuple[str, int], Mapping[str, Any]] = {}
    conflicts: set[tuple[str, int]] = set()
    for row in rows:
        decision = row["exchange_ts_ns"]
        available = visible_ts_ns(
            row["first_available_ts_ns"], row["recorded_ts_ns"], clock
        )
        if decision > freeze_ns or available > decision:
            continue
        key = (row["instrument_id"].split(".", 1)[0], decision)
        if key in conflicts:
            continue
        if key in cells and cells[key] != row:
            del cells[key]
            conflicts.add(key)
        else:
            cells[key] = row
    return cells
