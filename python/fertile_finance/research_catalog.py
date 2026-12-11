"""Compatibility imports for the original research catalog and factor approvals."""

from .data_layer.research_catalog import *
from .data_layer.research_catalog import main as main
from .domain.factor_approvals import (
    FactorResearchCatalog as FactorResearchCatalog,
    RegisteredFactor as RegisteredFactor,
    ResearchState as ResearchState,
    ResearchTransition as ResearchTransition,
)
from .domain.research_factors import FactorDefinition as FactorDefinition

if __name__ == "__main__":
    main()
