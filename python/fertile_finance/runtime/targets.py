"""Publish one net quantity per instrument in the decision transaction."""

from collections import Counter
from dataclasses import dataclass
from decimal import Decimal
from hashlib import sha256
import json
import sqlite3


BUNDLE_LIMITS_VERSION = 1


@dataclass(frozen=True, slots=True)
class CashTargets:
    """Per-sleeve quantities after valuation and admission of new exposure."""

    targets: dict[tuple[str, str], int]


def digest_row(digest, row):
    """Hash ordered database values including the exact decimal strings."""
    digest.update(json.dumps(row, separators=(",", ":")).encode("ascii"))
    digest.update(b"\n")


def initialize(db: sqlite3.Connection) -> None:
    db.execute("""
        CREATE TABLE IF NOT EXISTS execution_targets (
            replay_offset INTEGER NOT NULL,
            plan_sha256 TEXT NOT NULL,
            instrument_id TEXT NOT NULL,
            signal_ns TEXT NOT NULL,
            shares TEXT NOT NULL,
            reference TEXT,
            available_ns TEXT NOT NULL,
            PRIMARY KEY (replay_offset, instrument_id)
        ) WITHOUT ROWID
    """)


def record(db, offset, plan, frame, decision, *, sma_available=None):
    if decision is None:
        return
    if sma_available is not None:
        quantities = {frame.instrument_id: int(decision.target_shares)}
        prices = {frame.instrument_id: frame.payload.close.decimal}
        stamp = decision.ts_event
    else:
        # A zero net target explicitly flattens. An absent symbol is untouched.
        quantities = Counter()
        for (instrument, _recipe), shares in decision.targets.items():
            quantities[instrument] += shares
        prices = {
            symbol: bar.close.as_decimal()
            for symbol, bar in frame.bars.items()
            if symbol in quantities
        }
        stamp = frame.ts_event

    def price(symbol):
        value: Decimal | None = prices.get(symbol)
        return format(value, "f") if value is not None else None

    digest = sha256() if isinstance(decision, CashTargets) else None

    def rows():
        for symbol, qty in sorted(quantities.items()):
            row = (
                offset,
                plan,
                symbol,
                str(stamp),
                str(qty),
                price(symbol),
                str(sma_available if sma_available is not None else stamp),
            )
            if digest is not None:
                digest_row(digest, row)
            yield row

    db.executemany("INSERT INTO execution_targets VALUES (?,?,?,?,?,?,?)", rows())
    if digest is not None and quantities:
        db.execute(
            "INSERT INTO bundle_execution_frames VALUES (?, ?, ?, ?)",
            (offset, plan, BUNDLE_LIMITS_VERSION, digest.hexdigest()),
        )
