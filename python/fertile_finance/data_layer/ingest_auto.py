"""Initialize the reference ledger without fetching a cash directory."""

from datetime import date, datetime, timedelta
from hashlib import sha256
import os
from pathlib import Path

from .history_partitions import canonical
from .ingest_minutes import MINUTES, NY, initialize, ledger


def maintain(base: Path, license_id: str, *, today: date | None = None):
    """Only check or initialize the licensed static reference ledger."""
    if today is not None:
        raise ValueError(
            "IBKR equity directory refresh disabled. Use authorized Databento definitions."
        )
    fresh = not os.path.lexists(base / MINUTES)
    if fresh:
        # The v1 handoff only partitions legacy cash rows. Reference dates
        # come from the separately approved reference_scope, never from this day.
        initialize(
            base,
            {},
            sha256(canonical({})).hexdigest(),
            datetime.now(NY).date() - timedelta(days=1),
            license_id,
            files=[],
            seed_license=None,
            price_format=None,
            no_seed=True,
        )
    # A running serve-radar already holds the directory lock. A periodic
    # check must be read-only and must not attempt to take that lock.
    with ledger(base, MINUTES) as db:
        if (
            db.execute("SELECT ib_license FROM handoff WHERE id=1").fetchone()[0]
            != license_id
        ):
            raise ValueError("different broker grant")
    return {"initialized": fresh, "members": 0, "equities": "disabled"}
