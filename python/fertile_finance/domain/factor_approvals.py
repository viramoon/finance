"""Versioned factor approval decisions and their evidence requirements."""

from dataclasses import dataclass, replace
from enum import StrEnum
from threading import Lock

from .factor_evaluation import FactorEvaluation
from ..core.research_errors import ResearchError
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


class FactorResearchCatalog:
    """Versioned research approvals for an offline caller's catalog instance."""

    def __init__(self):
        self._entries: dict[tuple[str, str], RegisteredFactor] = {}
        self._peers: dict[tuple[str, str], FactorDefinition] = {}
        self._lock = Lock()

    def register(self, definition: FactorDefinition) -> RegisteredFactor:
        key = (definition.factor_id, definition.version)
        with self._lock:
            existing = self._entries.get(key)
            if existing is not None:
                if existing.definition != definition:
                    raise ResearchError(
                        "factor_version_conflict",
                        "Register changed factor metadata under a new version",
                    )
                return existing
            if self._peers.get(key, definition) != definition:
                raise ResearchError(
                    "factor_version_conflict",
                    "Factor version conflicts with a reviewed peer definition",
                )
            entry = RegisteredFactor(definition)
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


def _require_out_of_sample_evidence(
    entry: RegisteredFactor,
    state: ResearchState,
    report: FactorEvaluation | None,
) -> None:
    if (
        not isinstance(report, FactorEvaluation)
        or report.definition != entry.definition
    ):
        raise ResearchError(
            "invalid_research_evidence",
            "Supply an evaluation for this exact factor and data version",
        )
    breadth = max(
        (
            period.ic_pairs.get(1, 0)
            for window in report.windows
            if window.window.phase == "out_of_sample"
            for period in window.periods
            if period.ic.get(1) is not None
        ),
        default=0,
    )
    if not breadth:
        raise ResearchError(
            "invalid_research_evidence", "Supply a usable out-of-sample rank IC"
        )
    if state == ResearchState.BACKTEST_SELECTABLE and breadth <= 9:
        raise ResearchError(
            "insufficient_research_breadth",
            "Selection requires a reviewed cross section beyond nine assets",
        )
