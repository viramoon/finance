"""Release policy. Describes supported products, never intent, permission or a quote."""

from hashlib import sha256
import json
from pathlib import Path
import re

_RAW = Path(__file__).with_suffix(".json").read_bytes()
POLICY_ID = sha256(_RAW).hexdigest()
POLICY = json.loads(_RAW)
FUTURES = POLICY["futures"]
INDEXES = POLICY["indexes"]
REFERENCE_INDEX_ROOTS = frozenset(INDEXES) | frozenset(POLICY["legacy_indexes"])
FUTURE_VENUES = {root: spec["venue"] for root, spec in FUTURES.items()}
# Delimit the legacy stock route. An untyped name is never a derivative spec.
_EQUITY = re.compile(r"([A-Z][A-Z0-9-]{0,15})\.(XNYS|XNAS|ARCX|ARCA|NASDAQ|NYSE)")


def cash_instrument(name: str) -> bool:
    """Require an explicit US cash venue, in addition to broker STK verification."""
    match = _EQUITY.fullmatch(name)
    if not match:
        return False
    ticker = match[1]
    return (
        ticker not in REFERENCE_INDEX_ROOTS
        and not re.fullmatch(r"D?U[0-9]+", ticker)
        and not re.search(r"-[0-9]{6,8}$", ticker)
        and not ("-" in ticker and ticker.partition("-")[0] in FUTURES)
        and not re.fullmatch(r".+[0-9]{6}[CP][0-9]{8}", ticker)
    )
