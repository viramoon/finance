"""Read-only checks of *observed* callbacks grouped by decision trace.

No broker interface. A recorded target is never substituted for a position.
"""

from dataclasses import dataclass, field
import re

from ...core.market_protocol import U64Text
from ..execution_checks import BUY_BLOCKS, ledger_state
from ..execution_layer import Intent, ModelClose, Simulation, route

ORDER_STATES = BUY_BLOCKS | {
    "none",
    "unknown",
    "pending",
    "cancelled",
    "partial",
    "full",
    "inconsistent_ledger",
    "unchanged",
    "not_sent",
}
_EVENT_FIELDS = {
    "submit": {"key", "role", "delta", "increase_allowed"},
    "ack": set(),
    "request_cancel": set(),
    "cancelled": set(),
    "rejected": set(),
    "fill": {"id", "shares"},
    "disconnect": set(),
    "reconnect": set(),
    "restart": set(),
    "reconciled": {"shares"},
    "position": {"shares"},
}
Finding = tuple[str, str]


def _valid(condition):
    if not condition:
        raise ValueError("invalid_execution_evidence")


def _shares(value, *, minimum=0) -> int:
    _valid(type(value) is int and minimum <= value < 2**63)
    return value


@dataclass
class Continuity:
    """Position and fill evidence, never an authorization to resume trading."""

    previous: int | None = None
    last_ns: int = 0
    needs_reconciliation: bool = False
    ordering_unknown: bool = False
    fills: dict[str, tuple[str, int]] = field(default_factory=dict)


@dataclass
class CloseBaseline:
    """Follow the local close-fill model separately from the actual ledger."""

    position: int | None = None

    def compare(self, symbol, close, target, lifecycle, observed):
        if lifecycle is None:
            self.position = None
            return None
        opening = _shares(lifecycle["previous"])
        if self.position is None:
            self.position = opening
        drift = self.position != opening
        if target is not None:
            intent = Intent("local", symbol, self.position, target)

            def accept(_price):
                self.position = intent.target

            route(intent, ModelClose(format(close, "f")), Simulation(accept))
        if drift:
            return "carry"
        if observed is not None and self.position != observed:
            return "position"
        return None


@dataclass
class Review:
    first: Finding | None = None
    missing: set[str] = field(default_factory=set)
    duplicate_fills: int = 0

    def note(self, stage, code):
        if self.first is None:
            self.first = (stage, code)


def attempt_evidence(attempt: str, recorded: str) -> Review:
    """A trace has its latest attempt, not a one-to-one key for each retry."""
    result = Review()
    if attempt == "ledger_clock":
        result.note("ordering", "ledger_clock")
    elif "inconsistent_ledger" in (recorded, attempt):
        result.note("execution", "inconsistent_ledger")
    elif attempt == "inconsistent_fill":
        result.note("fill", "inconsistent_fill")
    elif attempt == "order_rejected" and recorded in ("full", "partial"):
        result.note("confirmation", "rejection_mismatch")
    elif attempt == "closed_skip" and recorded in ("full", "partial", "cancelled"):
        result.note("execution", "skip_submission_conflict")
    elif attempt != "checked":
        # An older pending order can stop a later attempt during reconciliation.
        # A stale or failed check can also precede a retry. A known position
        # alone does not explain how these observations relate to each other.
        result.missing.add("attempt")
        if attempt in ("order_unconfirmed", "pending"):
            result.missing.add("confirmation")
        if attempt in ("disconnected", "gateway_timeout", "gateway_unavailable"):
            result.missing.add("recovery")
        if attempt == "unknown_fill":
            result.missing.add("fill")
    return result


def _event(row):
    _valid(isinstance(row, dict))
    kind = row.get("kind")
    _valid(isinstance(kind, str) and kind in _EVENT_FIELDS)
    _valid(row.keys() == _EVENT_FIELDS[kind] | {"kind", "seq", "at_ns"})
    _shares(row["seq"], minimum=1)
    stamp = U64Text(row["at_ns"]).integer
    if kind == "submit":
        _valid(isinstance(row["role"], str) and isinstance(row["key"], str))
        _valid(type(row["increase_allowed"]) is bool)
        _shares(row["delta"], minimum=1 - 2**63)
    if "shares" in row:
        _shares(row["shares"], minimum=int(kind == "fill"))
    if kind == "fill":
        _valid(isinstance(row["id"], str) and re.fullmatch("[a-f0-9]{32}", row["id"]))
    return kind, stamp


def audit(
    chain: Continuity,
    frame: dict,
    lifecycle: dict | None,
    *,
    target: int | None,
    key: str,
    committed_ns: int,
) -> Review:
    """Check a serial, single-target window, in *arrival* order, without sorting."""
    recorded = frame["order"]
    attempt = frame["attempt"]
    result = attempt_evidence(attempt, recorded)
    # Preserve the missing execution evidence even if a later sequence gap
    # prevents the ledger from reaching the final reconciliation step.
    if recorded == "unknown":
        result.missing.add("execution")
    if target is None and recorded not in ("none", "unknown"):
        result.note("execution", "execution_without_target")
    if recorded in ("none", "unknown", "pending") and target is not None:
        result.missing.add("confirmation")
    if lifecycle is None:
        # A final ledger label cannot prove the ordering, quantity or position.
        chain.previous = None
        chain.ordering_unknown |= recorded in ("pending", "unknown")
        result.missing.add("position")
        if target is not None or recorded == "unknown":
            result.missing.add("execution")
        return result

    _valid(isinstance(lifecycle, dict) and lifecycle.keys() == {"previous", "events"})
    before = _shares(lifecycle["previous"])
    events = lifecycle["events"]
    _valid(isinstance(events, list) and len(events) <= 512)
    if chain.previous is not None and chain.previous != before:
        result.note("position", "opening_position_changed")
    delta = target - before if target is not None else 0
    submitted = ack = cancelling = False
    position = None
    connected = True
    terminal = None
    filled = 0
    stamp = committed_ns

    parsed = [_event(row) for row in events]
    # A durable pending row is created *before* the adapter sends anything.
    # A ledger without the send callback cannot establish the wire history.
    detached = not any(k == "submit" for k, _ in parsed) and (
        recorded in ("full", "partial", "cancelled", "pending")
        or any(
            k in ("ack", "request_cancel", "cancelled", "rejected", "fill")
            for k, _ in parsed
        )
    )
    if detached:
        result.missing.add("execution")
        if recorded in ("full", "partial"):
            result.missing.add("fill")
    for seq, (row, (kind, now)) in enumerate(zip(events, parsed, strict=True), 1):
        if row["seq"] != seq or now < max(stamp, chain.last_ns):
            # The timeline does not establish a total order. Never infer one.
            chain.previous = None
            chain.ordering_unknown = True
            result.missing.update(("ordering", "position"))
            return result
        stamp = chain.last_ns = now
        if kind in ("disconnect", "restart", "reconnect"):
            chain.needs_reconciliation = True
            connected = kind != "disconnect"
            position = None
        elif kind in ("position", "reconciled"):
            expected = before + (filled if delta > 0 else -filled)
            if detached:
                result.missing.add("recovery")
            elif row["shares"] != expected:
                result.note(
                    "recovery" if kind == "reconciled" else "position",
                    "position_mismatch",
                )
            elif kind == "reconciled" and connected:
                chain.needs_reconciliation = False
                chain.ordering_unknown = False
            position = row["shares"] if connected else None
        elif kind == "submit":
            if submitted:
                result.note("execution", "duplicate_submission")
                continue
            if attempt == "closed_skip":
                result.note("execution", "skip_submission_conflict")
            elif (
                not frame["following"]
                or target is None
                or not delta
                or recorded in ("not_sent", "unchanged")
            ):
                result.note("execution", "unexpected_submission")
            elif row["role"] != "target" or row["key"] != key or row["delta"] != delta:
                result.note("execution", "order_mismatch")
            elif not connected or (
                chain.needs_reconciliation and not chain.ordering_unknown
            ):
                result.note("recovery", "submission_before_reconciliation")
            elif delta > 0 and (not row["increase_allowed"] or recorded in BUY_BLOCKS):
                result.note("execution", "increase_blocked")
            submitted = True
            position = None
        elif not submitted:
            if not detached:
                result.note("execution", "response_without_submission")
        elif kind == "ack":
            if terminal is not None:
                result.note("confirmation", "late_ack")
            ack = True
        elif kind == "request_cancel":
            cancelling = True
        elif kind in ("cancelled", "rejected"):
            if terminal is not None and terminal != kind:
                result.note("cancellation", "conflicting_terminal_state")
            if kind == "rejected" and filled:
                result.note("confirmation", "rejection_after_fill")
            if kind == "cancelled" and not cancelling:
                # A broker-side cancellation needs no local cancel request.
                result.missing.add("cancellation")
            terminal = kind
        elif kind == "fill":
            if attempt == "order_rejected":
                result.note("confirmation", "rejection_mismatch")
            identity = (key, row["shares"])
            prior = chain.fills.get(row["id"])
            if prior is not None and prior != identity:
                result.note("fill", "conflicting_fill")
            elif prior is not None:
                result.duplicate_fills += 1
            else:
                chain.fills[row["id"]] = identity
                if terminal is not None:
                    result.note("fill", "fill_after_terminal")
                filled += row["shares"]
                if filled > abs(delta):
                    result.note("fill", "overfill")
                position = None
    if position is None:
        result.missing.add("position")
    if not connected or chain.needs_reconciliation or chain.ordering_unknown:
        result.missing.add("recovery")

    state = recorded
    if submitted:
        if not ack and terminal != "rejected":
            result.missing.add("confirmation")
        if terminal == "rejected":
            # A rejection is not evidence that an order was never sent.
            if attempt != "order_rejected" or recorded not in (
                "pending",
                "unknown",
                "none",
            ):
                result.note("confirmation", "rejection_mismatch")
            else:
                result.missing.discard("attempt")
        elif filled == abs(delta) or terminal == "cancelled":
            status = "Cancelled" if terminal == "cancelled" else "Filled"
            state = ledger_state(target, before, delta, status, filled)
        else:
            state = "pending"
            result.missing.add("confirmation")
            if cancelling:
                result.missing.add("cancellation")
    elif recorded in BUY_BLOCKS | {"unchanged", "not_sent"}:
        state = ledger_state(target, before, delta, recorded, 0)
    if recorded == "unknown":
        result.missing.add("execution")
    elif state != recorded and "pending" in (state, recorded):
        # The snapshots can straddle settlement. Absence of a terminal callback
        # alone is not evidence of inconsistent quantities.
        result.missing.add("confirmation")
    elif state != recorded:
        result.note("fill", "ledger_mismatch")
    if "pending" in (state, recorded):
        chain.needs_reconciliation = True
    chain.previous = position
    return result
