"""Publish one net quantity per instrument in the decision transaction."""

from collections import Counter
from decimal import Decimal
import sqlite3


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

    db.executemany(
        "INSERT INTO execution_targets VALUES (?,?,?,?,?,?,?)",
        (
            (
                offset,
                plan,
                symbol,
                str(stamp),
                str(qty),
                price(symbol),
                str(sma_available if sma_available is not None else stamp),
            )
            for symbol, qty in sorted(quantities.items())
        ),
    )
