"""Public, local research API. Imports do not create directories, network clients or jobs."""

from .data import Demand, EmptySlice, Source
from .search import Search
from .predictions import Forecast
from .forms import Feature, Trial, appendix, config, exhibit, issue
from .ideas import Evaluation, Idea, Step, Strategy, expression, indicator, strategy
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .workspace import Workspace, Result


def __getattr__(name):
    # The CLI imports read-only bindings without importing the local study runner.
    if name in ("Workspace", "Result"):
        from .workspace import Workspace, Result

        return {"Workspace": Workspace, "Result": Result}[name]
    raise AttributeError(name)


__all__ = [
    "Demand",
    "EmptySlice",
    "Evaluation",
    "Feature",
    "Forecast",
    "Idea",
    "Result",
    "Search",
    "Source",
    "Step",
    "Strategy",
    "expression",
    "indicator",
    "strategy",
    "Trial",
    "Workspace",
    "appendix",
    "config",
    "exhibit",
    "issue",
]
