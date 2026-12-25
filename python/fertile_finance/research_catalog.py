"""Compatibility imports for the original research catalog and factor approvals."""

from importlib import import_module
import sys
from types import ModuleType
from typing import TYPE_CHECKING, Any

from .core.epoch import (
    EPOCH as EPOCH,
    require_bar_timestamps as require_bar_timestamps,
    unix_nanos as unix_nanos,
)
from .core.research_errors import ResearchError as ResearchError
from .domain.factor_approvals import (
    FactorResearchCatalog as FactorResearchCatalog,
    RegisteredFactor as RegisteredFactor,
    ResearchState as ResearchState,
    ResearchTransition as ResearchTransition,
)
from .domain.research_factors import FactorDefinition as FactorDefinition

if TYPE_CHECKING:
    from .data_layer.research_catalog import *  # noqa: F401
    from .data_layer.research_catalog import main as main

_DATA_CATALOG_MODULE = f"{__package__}.data_layer.research_catalog"

_STDLIB_EXPORTS = (
    "EPOCH",
    "FactorDefinition",
    "FactorResearchCatalog",
    "RegisteredFactor",
    "ResearchError",
    "ResearchState",
    "ResearchTransition",
    "require_bar_timestamps",
    "unix_nanos",
)

_DATA_LAYER_EXPORTS = (
    "Bar",
    "BarType",
    "CENT",
    "DECIMAL",
    "Decimal",
    "Equity",
    "FIELDS",
    "FIXED_PRECISION",
    "ID",
    "InstrumentId",
    "InvalidOperation",
    "LATEST",
    "MANIFEST",
    "ParquetDataCatalog",
    "Path",
    "Price",
    "Quantity",
    "RAW_ACTIONS",
    "RAW_BASIS",
    "SOURCE",
    "Symbol",
    "USD",
    "YAHOO_LINEAGE",
    "YAHOO_SPLIT_ACTIONS",
    "YAHOO_SPLIT_BASIS",
    "argparse",
    "bar_type",
    "cash_equity",
    "csv",
    "date",
    "exchange_calendars",
    "hashlib",
    "import_catalog",
    "io",
    "iso_date",
    "json",
    "load_interval",
    "lru_cache",
    "main",
    "nyse",
    "os",
    "parse_rows",
    "pd",
    "price",
    "re",
    "research_root",
    "sessions",
    "tempfile",
)

_DATA_LAYER_EXPORT_SET = frozenset(_DATA_LAYER_EXPORTS)


def _load_data_catalog() -> ModuleType:
    return import_module(".data_layer.research_catalog", __package__)


def __getattr__(name: str) -> Any:
    if name.startswith("_"):
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    loaded = sys.modules.get(_DATA_CATALOG_MODULE)
    if loaded is None and name not in _DATA_LAYER_EXPORT_SET:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}")
    data_catalog = _load_data_catalog() if loaded is None else loaded
    try:
        value = getattr(data_catalog, name)
    except AttributeError:
        raise AttributeError(f"module {__name__!r} has no attribute {name!r}") from None
    globals()[name] = value
    return value


def __dir__() -> list[str]:
    loaded = sys.modules.get(_DATA_CATALOG_MODULE)
    extra = (
        ()
        if loaded is None
        else (name for name in dir(loaded) if not name.startswith("_"))
    )
    return sorted({*globals(), *_DATA_LAYER_EXPORTS, *extra})


if __name__ == "__main__":
    _load_data_catalog().main()
