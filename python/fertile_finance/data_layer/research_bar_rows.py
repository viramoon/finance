"""Pure v4 projections. Retain the historical aggregation and precision conventions."""

from collections.abc import Iterator
from decimal import Decimal, localcontext
from itertools import groupby

from ..core.market_protocol import DecimalText
from .ingest_minutes import _row
from .research_bars import Evidence, Need
from .task_demands import Blocked

PRICES = ("open", "high", "low", "close")
CONTRACT = ("expiry", "strike", "right")


def minutes(need: Need, evidence: Evidence) -> Iterator[dict]:
    for row in evidence.rows:
        fields = {k: row[k] for k in PRICES}
        # Cash indices do not report share volume. The radar's internal
        # placeholder is not an observation (including at daily frequency).
        if need.source == "ibkr":
            _row(
                row,
                False,
                reference=need.symbol
                if evidence.metadata["asset"] == "index"
                else None,
            )
        if need.source == "ibkr" and evidence.metadata["asset"] == "index":
            volume = None
        elif need.source in ("ibkr", "databento"):
            volume = DecimalText(row["volume"])
        elif type(row["volume"]) is int:
            volume = DecimalText(str(row["volume"]))
        else:
            raise Blocked("invalid")
        if volume is not None and volume.decimal < 0:
            raise Blocked("invalid")
        if need.source == "thetadata":
            if (
                type(row["trades"]) is not int
                or not 0 <= row["trades"] <= row["volume"]
            ):
                raise Blocked("invalid")
            fields.update(
                expiry=row["expiry"],
                strike=f"{row['strike'] // 1000}.{row['strike'] % 1000:03d}",
                right=row["right"],
                trades=str(row["trades"]),
            )
            if not row["volume"]:
                if any(row[key] is not None for key in PRICES):
                    raise Blocked("invalid")
            elif not row["trades"]:
                raise Blocked("invalid")
        if need.source != "thetadata" or row["volume"]:
            for key in PRICES:
                DecimalText(row[key])
        yield dict(
            symbol=need.symbol,
            day=str(need.day),
            minute=row["minute"],
            available_ns=row["available_ns"],
            volume=volume,
            **fields,
        )


def daily(need: Need, evidence: Evidence) -> Iterator[dict]:
    # Separate calls, puts, strikes, expiries and roots. Keep only the actual
    # observations, including a reported zero-volume option with null prices.
    def contract(r):
        return tuple(r.get(key) for key in CONTRACT)

    for _, rows in groupby(minutes(need, evidence), contract):
        with localcontext() as ctx:
            ctx.prec = 96
            volume = Decimal(0)
            trades = 0
            result = None
            for row in rows:
                if result is None:
                    result = {
                        **row,
                        "minute": None,
                        "available_ns": evidence.metadata["first_available_ns"],
                    }
                if row["volume"] is not None:
                    volume += Decimal(row["volume"])
                if need.source == "thetadata":
                    trades += int(row["trades"])
                if row["open"] is not None:
                    if result["open"] is None:
                        result.update({k: row[k] for k in PRICES})
                    result["high"] = max(result["high"], row["high"], key=Decimal)
                    result["low"] = min(result["low"], row["low"], key=Decimal)
                    result["close"] = row["close"]
            if result is not None:
                if result["volume"] is not None:
                    result["volume"] = format(volume, "f")
                if need.source == "thetadata":
                    result["trades"] = str(trades)
                yield result
