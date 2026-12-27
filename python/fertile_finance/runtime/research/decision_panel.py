"""Freeze each SDK input at the decision it belongs to, before any DAG or fit."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date, datetime
from typing import Any
from zoneinfo import ZoneInfo

from ...core.object_ref import CatalogIndex, Envelope
from ...core.research_dataset import PIT_CLOCKS, PitLookaheadError, visible_ts_ns
from ...core.study_v4 import (
    MissingStudyInputError,
    StudyRequestV4,
    StudyV4Error,
    parse_utc_nanos_str,
)
from ...domain.matrix_factor_mining import MatrixPanelInput

PIT_POLICY = "decision-close.v6"
MINUTE_NS = 60 * 10**9
SDK_PANEL_SOURCES = frozenset(
    {"matrix_factor_miner", "research_dl_trainer", "research_combo_optimizer"}
)


def decision_clock(req: StudyRequestV4) -> str:
    values = dict(req.search_space.param_grid).get("pit_clock", ("public",))
    if len(values) != 1 or values[0] not in PIT_CLOCKS:
        raise StudyV4Error("pit_clock requires exactly one public or recorded clock")
    return values[0]


def check_delay(value: int) -> int:
    if type(value) is not int or not 0 <= value < MINUTE_NS:
        raise StudyV4Error("decision_delay_ns must be integer nanoseconds in [0, 60s)")
    return value


def decision_delay(req: StudyRequestV4) -> int:
    values = dict(req.search_space.param_grid).get("decision_delay_ns", ("0",))
    if len(values) != 1:
        raise StudyV4Error("Specify a single delay per study")
    return check_delay(parse_utc_nanos_str(values[0], field_name="decision_delay_ns"))


def check_panel(env: Envelope, clock: str | None = None, delay_ns: int = 0) -> None:
    if env.ref.kind != "factor_panel" or env.source not in SDK_PANEL_SOURCES:
        return
    if PIT_POLICY not in env.topics:
        raise PitLookaheadError(
            "Legacy SDK factor requires recomputation in a new version"
        )
    if clock is not None:
        clock_tags = {t for t in env.topics if t.startswith("pit-")}
        if clock_tags != {f"pit-{clock}", f"pit-delay-ns-{delay_ns}"}:
            raise PitLookaheadError(
                "Upstream factor and study PIT clocks or delays differ"
            )


def factor_axis(req: StudyRequestV4) -> str:
    values = dict(req.search_space.param_grid).get("factor_axis", ("initial",))
    if len(values) != 1 or values[0] not in ("initial", "time_series", "cross_section"):
        raise StudyV4Error(
            "Choose exactly one factor axis: initial, time_series or cross_section"
        )
    return values[0]


@dataclass(frozen=True, kw_only=True)
class DecisionPanel(MatrixPanelInput):
    """Retain the source bar frequency and freeze the operator before emitting scores."""

    frequency: str

    def mining_axis(self, req: StudyRequestV4) -> str:
        policy = factor_axis(req)
        if policy != "initial":
            return policy
        # The full set of asset columns includes listings that can first appear
        # after a decision. Those columns must not choose an earlier operator.
        for i in range(len(self.timestamps_ns)):
            count = sum(prices[i] is not None for prices in self.close_prices.values())
            if count:
                return "time_series" if count == 1 else "cross_section"
        raise MissingStudyInputError(
            "No visible closing price to initialize factor axis"
        )


def check_study_clock(req: StudyRequestV4, catalog: CatalogIndex) -> None:
    if req.task_type == "factor_mining":
        factor_axis(req)
    clock = decision_clock(req)
    delay_ns = decision_delay(req)
    for ref in req.factor_refs:
        env = catalog.get(ref)
        if env is not None:
            check_panel(env, clock, delay_ns)


@dataclass(frozen=True)
class DecisionGrid:
    timestamps: tuple[int, ...]
    assets: tuple[str, ...]
    cells: dict[tuple[str, int], Mapping[str, Any]]


def _eligible_price_basis(row: Mapping[str, Any]) -> bool:
    # Provider history may be rescaled for corporate actions that had not
    # happened at the decision. It remains readable for source auditing.
    basis = row.get("adjustment_basis")
    if basis == "raw_unadjusted":
        return True
    revision = row.get("corporate_action_revision")
    return (
        basis in ("point_in_time_split", "point_in_time_total_return")
        and bool(revision)
        and revision not in ("unverified", "unknown")
    )


def decision_grid(
    rows: Sequence[Mapping[str, Any]],
    *,
    clock: str,
    freeze_ns: int,
    frequency: str | None = None,
    delay_ns: int = 0,
) -> DecisionGrid:
    """Derive both axes and observations from the same decision-visible records.

    A missed close stays missing, including in the history of later decisions.
    Conflicting simultaneous revisions lack a trustworthy order, so exclude
    the cell in either order. The close remains a known slot in this case.
    """
    if check_delay(delay_ns) and frequency != "1m":
        raise StudyV4Error("Decision delays require minute bars")
    cells: dict[tuple[str, int], Mapping[str, Any]] = {}
    conflicts: set[tuple[str, int]] = set()
    roots: dict[str, str] = {}
    instruments: dict[str, str] = {}
    times: set[int] = set()
    zones: set[str] = set()
    ineligible: set[tuple[str, int]] = set()
    for row in rows:
        # Shift the decision grid, never the source's availability or receipt.
        decision = row["exchange_ts_ns"] + delay_ns
        available = visible_ts_ns(
            row["first_available_ts_ns"], row["recorded_ts_ns"], clock
        )
        if decision > freeze_ns or available > decision:
            continue
        root, instrument = row["listing_root"], row["instrument_id"]
        key = (root, decision)
        # Only bar inputs have a frequency here. An ineligible visible
        # revision invalidates that slot even if an earlier row was usable.
        if frequency is not None and not _eligible_price_basis(row):
            ineligible.add(key)
            cells.pop(key, None)
            continue
        # The SDK emits one series per listing. Never splice venues or share classes.
        if (
            roots.setdefault(root, instrument) != instrument
            or instruments.setdefault(instrument, root) != root
        ):
            raise PitLookaheadError("Ambiguous instrument and listing root mapping")
        times.add(decision)
        if frequency == "1m":
            zones.add(row["timezone"])
        if key in conflicts or key in ineligible:
            continue
        if key in cells and cells[key] != row:
            del cells[key]
            conflicts.add(key)
        else:
            cells[key] = row

    if ineligible and not cells:
        raise PitLookaheadError(
            "No eligible prices: supplier adjustment requires independent PIT evidence"
        )
    timestamps = sorted(times)
    if frequency == "1m" and timestamps:
        if len(zones) != 1:
            raise StudyV4Error("A minute panel needs one session timezone")
        zone = ZoneInfo(zones.pop())

        # The minute grid is known in advance. Keep all-missing slots within
        # each observed session date without inventing trading days overnight.
        def local_day(ts: int) -> date:
            return datetime.fromtimestamp(ts // 10**9, zone).date()

        aligned = [timestamps[0]]
        for current in timestamps[1:]:
            previous = aligned[-1]
            if local_day(previous) == local_day(current):
                if (current - previous) % MINUTE_NS:
                    raise StudyV4Error("Minute closes are on incompatible grids")
                aligned.extend(range(previous + MINUTE_NS, current, MINUTE_NS))
            aligned.append(current)
        timestamps = aligned
    return DecisionGrid(tuple(timestamps), tuple(sorted(roots)), cells)
