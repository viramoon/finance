"""Compatibility imports for the original research catalog and factor approvals."""

from .data_layer.research_catalog import *
from .domain.factor_approvals import FactorResearchCatalog, RegisteredFactor, ResearchState, ResearchTransition
from .domain.research_factors import FactorDefinition

if __name__ == "__main__":
    main()
