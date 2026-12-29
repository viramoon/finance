"""Write a synthetic Python catalog for the Rust reader boundary. Stdlib only."""

from dataclasses import replace
from decimal import Decimal
from pathlib import Path
import sys

ROOT = Path(__file__).resolve().parents[1]
sys.path[:0] = [str(ROOT / "python"), str(ROOT / "tests")]
from market_examples import option, ns
from test_market_references import index
from fertile_finance.data_layer.contract_catalog import ContractCatalog


def write(base: Path):
    clock = ns("2025-11-25T15:00:00Z")
    values = dict(
        valid_from=clock, received_ns=clock, known_ns=clock, revision_ns=clock
    )
    catalog = ContractCatalog(base / "contracts.sqlite")
    catalog.append(
        [
            replace(index("SPX", 17), **values),
            replace(
                option(
                    "SPXW",
                    contract_id="opt-S",
                    underlying_id="index.SPX",
                    series="adjusted",
                    multiplier=Decimal(50),
                    settlement="cash",
                    exercise="european",
                    deliverable_cash=Decimal("2.0"),
                    deliverable_shares=Decimal(0),
                ),
                **values,
            ),
            replace(
                option(
                    "SPX",
                    44,
                    contract_id="opt-M",
                    underlying_id="index.SPX",
                    settlement="cash",
                    exercise="european",
                    last_trade_ns=ns("2027-03-18T20:00:00Z"),
                    deliverable_shares=Decimal(0),
                ),
                **values,
            ),
        ]
    )


if __name__ == "__main__":
    write(Path(sys.argv[1]))
