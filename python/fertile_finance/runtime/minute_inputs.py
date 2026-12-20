"""A local join envelope. The embedded target remains an unmodified F1 event."""

from hashlib import sha256
import json
import re

from ..core.market_protocol import DecimalText, U64Text
from ..domain.minute_strategy import Candle
from ..domain.strategy_evaluation import _unique_object

_FIELDS = ("open", "high", "low", "close", "volume")
_KEYS = {"instrument_id", "end_ns", "seen_ns", "config_sha256", "license", *_FIELDS}


def collector_digest(catalog):
    return sha256(catalog.encode("ascii")).hexdigest()


def _encode(value):
    return json.dumps(
        value, allow_nan=False, separators=(",", ":"), sort_keys=True
    ).encode()


class MinuteInputs:
    """One instance for the entire stream, including restart prefix replay."""

    def __init__(self, plan):
        self.plan = plan
        self.required = getattr(plan, "references", {})
        self.sources = {}
        self.candles = {}
        self.lag_ms = {}

    def pack(self, raw, observations):
        if not self.required:
            if observations:
                raise ValueError("invalid_paper_reference")
            return raw
        return _encode({"target": json.loads(raw), "references": observations}) + b"\n"

    def unpack(self, raw):
        if not self.required:
            return raw, {}
        try:
            row = json.loads(raw, object_pairs_hook=_unique_object)
            if (
                not isinstance(row, dict)
                or row.keys() != {"target", "references"}
                or not isinstance(row["target"], dict)
                or not isinstance(row["references"], dict)
                or row["references"].keys() != self.required.keys()
            ):
                raise ValueError
            return _encode(row["target"]), row["references"]
        except (TypeError, ValueError, RecursionError):
            raise ValueError("invalid_paper_reference") from None

    def check(self, event, rows):
        if not self.required:
            return
        try:
            end = event.exchange_ts.integer
            stamp = event.first_available_ts.integer
            catalog = event.cursor.partition("/")[0]
            candles, sources, ages = {}, {}, {}
            indexes = set()
            for role, instrument in self.required.items():
                row = rows[role]
                if not isinstance(row, dict) or row.keys() != _KEYS:
                    raise ValueError
                seen = U64Text(row["seen_ns"]).integer
                data = Candle(*(DecimalText(row[k]).decimal for k in _FIELDS))
                index = self.plan.spec["inputs"][role] == "index"
                source = row["config_sha256"]
                if (
                    row["instrument_id"] != instrument
                    or row["license"] != event.license
                    or row["end_ns"] != str(end)
                    or not end <= seen <= stamp <= end + 90_000_000_000
                    or not re.fullmatch("[0-9a-f]{64}", source)
                    or (not index and source != collector_digest(catalog))
                    or data.volume < 0
                    or (index and data.volume != 0)
                    or not 0 < data.low <= data.open <= data.high
                    or not data.low <= data.close <= data.high
                ):
                    raise ValueError
                if index:
                    indexes.add(source)
                    if len(indexes) > 1:
                        raise ValueError
                sources[role] = source
                candles[role] = data
                ages[role] = (seen - end) // 1_000_000
            if self.sources and sources != self.sources:
                raise ValueError
            self.sources, self.candles, self.lag_ms = sources, candles, ages
        except (TypeError, AttributeError, KeyError, ValueError):
            raise ValueError("invalid_paper_reference") from None

    def audit(self):
        # Only the owner-private decision store receives provenance digests.
        return {
            "strategy_sha256": self.plan.strategy_sha256,
            "match": self.plan.match,
            "sources": self.sources,
            "lag_ms": self.lag_ms,
        }
