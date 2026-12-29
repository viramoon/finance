"""Public F8 entry points and the original daily evidence types."""

from .domain import factor_evaluation as _daily
from .domain.factor_evaluation import (
    HORIZONS,
    Distribution,
    EvaluationSession,
    EvaluationWindow,
    FactorEvaluation,
    Phase,
    PortfolioPeriod,
    PortfolioSummary,
    SessionEvaluation,
    WindowEvaluation,
)
from .domain.factor_horizons import evaluate_factor, evaluate_fixed_window

__all__ = [
    "HORIZONS",
    "Distribution",
    "EvaluationSession",
    "EvaluationWindow",
    "FactorEvaluation",
    "Phase",
    "PortfolioPeriod",
    "PortfolioSummary",
    "SessionEvaluation",
    "WindowEvaluation",
    "evaluate_factor",
    "evaluate_fixed_window",
]


def __getattr__(name: str):
    """Preserve older named imports from the original compatibility module."""
    return getattr(_daily, name)
