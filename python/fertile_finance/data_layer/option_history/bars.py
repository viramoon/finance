"""Independent 1-minute SIP bars. A missing row never implies no trading."""

from datetime import date
from decimal import Decimal

from ..option_terms import observe
from .rows import EMPTY, at, count, fixed, identity
from .store import MS, last_trade, midnight

KINDS = ("ohlc", "ohlc_live")
MINUTE = 60_000
LAG = 5 * MINUTE
# A settled response may correct a preliminary one. An identical observation
# keeps its first acquisition time. Other duplicates abort the whole slice.
INSERT = """INSERT INTO option_bars VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
 ON CONFLICT(day,root,expiry,strike,right,minute) DO UPDATE SET
 open=excluded.open,high=excluded.high,low=excluded.low,close=excluded.close,
 volume=excluded.volume,trades=excluded.trades,provisional=0,batch=excluded.batch,
 available_ns=CASE WHEN (open,high,low,close,volume,trades) IS
 (excluded.open,excluded.high,excluded.low,excluded.close,excluded.volume,excluded.trades)
 THEN available_ns ELSE excluded.available_ns END
 WHERE excluded.provisional=0 AND batch!=excluded.batch AND
 (provisional=1 OR (open,high,low,close,volume,trades) IS
 (excluded.open,excluded.high,excluded.low,excluded.close,excluded.volume,excluded.trades))"""


def prices(row, traded):
    values = [row[k] for k in ("open", "high", "low", "close")]
    if not traded:
        for value in values:
            if value not in EMPTY:
                fixed(value, allow_zero=True)
        return [None] * 4
    normalized = [fixed(value) for value in values]
    first, top, bottom, last = map(Decimal, normalized)
    if not bottom <= min(first, last) <= max(first, last) <= top:
        raise ValueError("inconsistent OHLC")
    return normalized


def import_bars(db, job, rows, acquired):
    day, root, kind, lo, hi = job
    d = date.fromisoformat(day)
    start = midnight(d)
    if lo % MINUTE or hi % MINUTE or acquired < start + hi * MS:
        raise ValueError("unclosed bar interval")
    batch = db.execute(
        "UPDATE bar_sequence SET seq=seq+1 WHERE id=1 RETURNING seq"
    ).fetchone()[0]
    total = 0
    for row in rows:
        contract = identity(row, root, d)
        ms = at(row["timestamp"], d)
        if not lo <= ms < hi or ms % MINUTE:
            raise ValueError("out of range minute")
        if contract[0] == day and last_trade(root, d) < d:
            continue
        observe(db, day, root, contract, kind, acquired)
        volume, trades = count(row["volume"], limit=10**13), count(row["count"])
        if bool(volume) != bool(trades) or trades > volume:
            raise ValueError("inconsistent volume")
        result = db.execute(
            INSERT,
            (
                day,
                root,
                *contract,
                ms // MINUTE,
                *prices(row, volume),
                volume,
                trades,
                acquired,
                kind == "ohlc_live",
                batch,
            ),
        )
        if result.rowcount != 1:
            raise ValueError("duplicate minute bar")
        total += 1
    return total
