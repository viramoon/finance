"""Versioned factor approval decisions and their evidence requirements."""

from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, date, datetime
from decimal import Decimal
from enum import StrEnum
from threading import Lock

from ..core.research_errors import ResearchError
from .factor_evaluation import (
    Distribution,
    EvaluationWindow,
    FactorEvaluation,
    SessionEvaluation,
    WindowEvaluation,
)
from .research_factors import FactorDefinition


class ResearchState(StrEnum):
    RESEARCH = "research"
    OUT_OF_SAMPLE_VALIDATION = "out_of_sample_validation"
    OBSERVE_ONLY = "observe_only"
    BACKTEST_SELECTABLE = "backtest_selectable"


_RESEARCH_ADVANCE = {
    ResearchState.RESEARCH: ResearchState.OUT_OF_SAMPLE_VALIDATION,
    ResearchState.OUT_OF_SAMPLE_VALIDATION: ResearchState.OBSERVE_ONLY,
    ResearchState.OBSERVE_ONLY: ResearchState.BACKTEST_SELECTABLE,
}
_RESEARCH_RETURN = {
    destination: origin for origin, destination in _RESEARCH_ADVANCE.items()
}


@dataclass(frozen=True)
class ResearchTransition:
    previous: ResearchState
    current: ResearchState
    reason: str
    evidence_ref: str | None


@dataclass(frozen=True)
class RegisteredFactor:
    definition: FactorDefinition
    state: ResearchState = ResearchState.RESEARCH
    history: tuple[ResearchTransition, ...] = ()
    approval_horizon: int = 1

    def __post_init__(self):
        if (
            type(self.approval_horizon) is not int
            or not 1 <= self.approval_horizon < 2**32
        ):
            raise ResearchError(
                "invalid_approval_horizon",
                "Specify one positive integer approval horizon in sessions",
            )


class FactorResearchCatalog:
    """Versioned research approvals for an offline caller's catalog instance."""

    def __init__(self):
        self._entries: dict[tuple[str, str], RegisteredFactor] = {}
        self._peers: dict[tuple[str, str], FactorDefinition] = {}
        self._lock = Lock()

    def register(
        self, definition: FactorDefinition, *, approval_horizon: int = 1
    ) -> RegisteredFactor:
        entry = RegisteredFactor(definition, approval_horizon=approval_horizon)
        key = (definition.factor_id, definition.version)
        with self._lock:
            existing = self._entries.get(key)
            if existing is not None:
                if (
                    existing.definition != definition
                    or existing.approval_horizon != approval_horizon
                ):
                    raise ResearchError(
                        "factor_version_conflict",
                        "Register changed metadata or approval horizon under a new version",
                    )
                return existing
            if self._peers.get(key, definition) != definition:
                raise ResearchError(
                    "factor_version_conflict",
                    "Factor version conflicts with a reviewed peer definition",
                )
            self._entries[key] = entry
            return entry

    def get(self, factor_id: str, version: str) -> RegisteredFactor:
        with self._lock:
            return self._get(factor_id, version)

    def _get(self, factor_id: str, version: str) -> RegisteredFactor:
        try:
            return self._entries[(factor_id, version)]
        except KeyError:
            raise ResearchError(
                "unknown_factor_version", "Register this factor version first"
            ) from None

    def transition(
        self,
        factor_id: str,
        version: str,
        state: ResearchState,
        *,
        reason: str,
        evidence_ref: str | None = None,
        report: FactorEvaluation | None = None,
    ) -> RegisteredFactor:
        if (
            not isinstance(state, ResearchState)
            or not isinstance(reason, str)
            or not reason.strip()
        ):
            raise ResearchError(
                "invalid_research_transition",
                "Specify a research state and review reason",
            )
        if evidence_ref is not None and (
            not isinstance(evidence_ref, str) or not evidence_ref.strip()
        ):
            raise ResearchError(
                "invalid_research_evidence",
                "Use a nonempty reference to versioned review evidence",
            )
        with self._lock:
            entry = self._get(factor_id, version)
            advancing = _RESEARCH_ADVANCE.get(entry.state) == state
            if not advancing and _RESEARCH_RETURN.get(entry.state) != state:
                raise ResearchError(
                    "invalid_research_transition",
                    f"Cannot move from {entry.state} to {state}",
                )
            if advancing and evidence_ref is None:
                raise ResearchError(
                    "invalid_research_evidence",
                    "Record the frozen protocol or reviewed report reference",
                )
            if advancing and state in {
                ResearchState.OBSERVE_ONLY,
                ResearchState.BACKTEST_SELECTABLE,
            }:
                _require_out_of_sample_evidence(entry, state, report)
            if isinstance(report, FactorEvaluation):
                # A peer may be registered later. Pin its definition on first
                # review and keep the same check when replaying the journal.
                peers = {}
                for peer in report.peer_definitions:
                    key = peer.factor_id, peer.version
                    if (
                        key in peers
                        or (
                            key in self._entries
                            and self._entries[key].definition != peer
                        )
                        or self._peers.get(key, peer) != peer
                    ):
                        raise ResearchError(
                            "invalid_research_evidence",
                            "Conflicting peer factor definition for this version",
                        )
                    peers[key] = peer
                self._peers.update(peers)
            transition = ResearchTransition(entry.state, state, reason, evidence_ref)
            updated = replace(entry, state=state, history=(*entry.history, transition))
            self._entries[(factor_id, version)] = updated
            return updated

    def select_for_backtest(self, factor_id: str, version: str) -> FactorDefinition:
        entry = self.get(factor_id, version)
        if entry.state != ResearchState.BACKTEST_SELECTABLE:
            raise ResearchError(
                "factor_not_selectable", f"Factor version is in {entry.state}"
            )
        return entry.definition


def _at_horizon[T](values: Mapping[int, T], horizon: int) -> T:
    # A bool or Decimal key could otherwise compare equal to a session count.
    if not isinstance(values, Mapping) or not any(
        type(key) is int and key == horizon for key in values
    ):
        raise ResearchError(
            "invalid_research_evidence", "Missing registered IC horizon"
        )
    return values[horizon]


def _window_breadth(window: WindowEvaluation, horizon: int) -> int:
    """Count pairs only at a defined IC whose forward mark is in this window."""
    periods = window.periods
    bounds = window.window
    if not isinstance(periods, Sequence) or not isinstance(window.ic, Mapping):
        raise ResearchError(
            "invalid_research_evidence", "Invalid out-of-sample evaluation"
        )
    if horizon not in window.ic:
        # Independently evaluated windows may have unrelated research horizons.
        return 0
    summary = _at_horizon(window.ic, horizon)
    previous = None
    observations = breadth = 0
    for index, row in enumerate(periods):
        if (
            not isinstance(row, SessionEvaluation)
            or type(row.session) is not date
            or not isinstance(row.decision_ts, datetime)
            or row.decision_ts.utcoffset() is None
            or row.decision_ts.astimezone(UTC).date() != row.session
            or (previous is None and row.session != bounds.start)
            or (previous is not None and row.session <= previous)
            or row.session > bounds.end
        ):
            raise ResearchError(
                "invalid_research_evidence", "Invalid out-of-sample session calendar"
            )
        previous = row.session
        ic = _at_horizon(row.ic, horizon)
        pairs = _at_horizon(row.ic_pairs, horizon)
        counts = (pairs, row.scored_count, row.available_count, row.eligible_count)
        if (
            any(type(n) is not int for n in counts)
            or not 0 <= pairs <= row.scored_count
            or not row.scored_count <= row.available_count <= row.eligible_count
            or (index + horizon >= len(periods) and pairs != 0)
        ):
            raise ResearchError(
                "invalid_research_evidence", "Invalid out-of-sample IC pair count"
            )
        if ic is None:
            continue
        if (
            pairs < 2
            or not isinstance(ic, Decimal)
            or not ic.is_finite()
            or ic.copy_abs() > 1
        ):
            raise ResearchError(
                "invalid_research_evidence", "Invalid out-of-sample rank IC"
            )
        observations += 1
        breadth = max(breadth, pairs)
    if (
        previous != bounds.end
        or not isinstance(summary, Distribution)
        or type(summary.count) is not int
        or summary.count != observations
    ):
        raise ResearchError(
            "invalid_research_evidence", "Inconsistent out-of-sample window"
        )
    return breadth


def _require_out_of_sample_evidence(
    entry: RegisteredFactor,
    state: ResearchState,
    report: FactorEvaluation | None,
) -> None:
    if (
        not isinstance(report, FactorEvaluation)
        or report.definition != entry.definition
        or not isinstance(report.windows, Sequence)
    ):
        raise ResearchError(
            "invalid_research_evidence",
            "Supply an evaluation for this exact factor and data version",
        )
    breadth = 0
    last_end = None
    for window in report.windows:
        if (
            not isinstance(window, WindowEvaluation)
            or not isinstance(window.window, EvaluationWindow)
            or (last_end is not None and window.window.start <= last_end)
        ):
            raise ResearchError(
                "invalid_research_evidence",
                "Supply ordered, disjoint evaluation windows",
            )
        last_end = window.window.end
        if window.window.phase == "out_of_sample":
            breadth = max(breadth, _window_breadth(window, entry.approval_horizon))
    if not breadth:
        raise ResearchError(
            "invalid_research_evidence", "Supply a usable out-of-sample rank IC"
        )
    if state == ResearchState.BACKTEST_SELECTABLE and breadth <= 9:
        raise ResearchError(
            "insufficient_research_breadth",
            "Selection requires a reviewed cross section beyond nine assets",
        )
