"""Deterministic long-only, closed-minute target model, independent of fills.

All prices, sizes and thresholds enter as decimal text. A sleeve's entry and
high water mark are model closes, never a claim about a brokerage position.
"""

from collections import deque
from dataclasses import dataclass
from decimal import Context, Decimal, ROUND_HALF_EVEN, localcontext
from itertools import pairwise

from .strategy_evaluation import Decision

_BP = 10_000
_PRECISION = Decimal("0.00000001")
_CONTEXT = Context(prec=128, rounding=ROUND_HALF_EVEN)


@dataclass(frozen=True, slots=True)
class MinutePlan:
    instrument_id: str
    content_sha256: str
    warmup_bars: int
    spec: dict
    instruments: dict[str, str] | None = None
    strategy_sha256: str | None = None
    match: str | None = None

    @property
    def references(self):
        return {k: v for k, v in (self.instruments or {}).items() if k != "target"}


@dataclass(frozen=True, slots=True)
class Candle:
    open: Decimal
    high: Decimal
    low: Decimal
    close: Decimal
    volume: Decimal


def _factor(method: str, window: list[Candle]) -> Decimal | None:
    """The leading bar supplies the prior close or the pre-breakout range."""
    prior = window[0].close
    last = window[-1]
    bars = window[1:]
    n = len(bars)
    if method == "return_bps":
        return (last.close - prior) * _BP / prior
    if method == "breakout_bps":
        ceiling = max(b.high for b in window[:-1])
        return (last.close - ceiling) * _BP / ceiling
    if method == "drawdown_bps":
        peak = max(b.close for b in window)
        return (last.close - peak) * _BP / peak
    if method == "range_position_bps":
        floor = min(b.low for b in bars)
        span = max(b.high for b in bars) - floor
        return (last.close - floor) * _BP / span if span else None
    if method == "volume_ratio_bps":
        total = sum(b.volume for b in window[:-1])
        return last.volume * n * _BP / total if total else None
    if method == "vwap_distance_bps":
        # Use the unrounded, volume-weighted typical price as denominator.
        amount = sum((b.high + b.low + b.close) * b.volume for b in bars)
        volume = sum(b.volume for b in bars)
        return (last.close * volume * 3 - amount) * _BP / amount if amount else None
    if method == "money_flow_bps":
        volume = sum(b.volume for b in bars)
        flow = sum(
            (2 * b.close - b.high - b.low) * b.volume / (b.high - b.low)
            for b in bars
            if b.high != b.low
        )
        return flow * _BP / volume if volume else None
    if method == "true_range_bps":
        tr = sum(
            max(b.high, a.close) - min(b.low, a.close) for a, b in pairwise(window)
        )
        return tr * _BP / (n * last.close)
    if method == "slope_bps":
        # OLS slope in bps per bar relative to the mean close. Use centered
        # integer indices to avoid cancellation against the level.
        xs = [2 * i - n + 1 for i in range(n)]
        xy = sum((x * b.close for x, b in zip(xs, bars, strict=True)), Decimal(0))
        return 2 * n * _BP * xy / (sum(x * x for x in xs) * sum(b.close for b in bars))
    if method == "downside_bps":
        return (
            sum(
                (
                    max(a.close - b.close, Decimal(0)) * _BP / a.close
                    for a, b in pairwise(window)
                ),
                Decimal(0),
            )
            / n
        )
    distance = sum(abs(b.close - a.close) for a, b in pairwise(window))
    if method == "efficiency_bps":
        return (last.close - prior) * _BP / distance if distance else Decimal(0)
    if method == "rsi_bps":
        # A finite-window gain fraction (Cutler), not Wilder smoothing.
        gains = sum(max(b.close - a.close, Decimal(0)) for a, b in pairwise(window))
        return gains * _BP / distance if distance else Decimal(5000)
    raise ValueError("unknown_minute_factor")


def factors(definitions, history):
    values = {}
    with localcontext(_CONTEXT):
        for name, factor in definitions.items():
            n = factor["bars"]
            value = (
                _factor(factor["use"], history[-n - 1 :]) if len(history) > n else None
            )
            values[name] = None if value is None else value.quantize(_PRECISION)
    return values


def _vote(vote, current, previous):
    results = []
    for rule in vote["rules"]:
        name, op, cutoff = rule["factor"], rule["op"], Decimal(rule["threshold"])
        value, before = current[name], previous.get(name)
        if value is None or (op.startswith("cross_") and before is None):
            results.append(None)
            continue
        match op:
            case "gt":
                ok = value > cutoff
            case "gte":
                ok = value >= cutoff
            case "lt":
                ok = value < cutoff
            case "lte":
                ok = value <= cutoff
            case "cross_up":
                ok = before <= cutoff < value
            case "cross_down":
                ok = before >= cutoff > value
            case _:
                raise ValueError("unknown_minute_operator")
        results.append(ok)
    return results, results.count(True) >= vote["at_least"]


@dataclass(slots=True)
class _Sleeve:
    shares: int = 0
    entry: Decimal = Decimal(0)
    peak: Decimal = Decimal(0)
    held: int = 0
    cooldown: int = 0

    def exit(self, close, leg, voted):
        self.held += 1
        self.peak = max(self.peak, close)
        if (self.entry - close) * _BP >= self.entry * leg["stop_bps"]:
            return "stop_loss"
        if (self.peak - close) * _BP >= self.peak * leg["trail_bps"]:
            return "trailing_stop"
        if (close - self.entry) * _BP >= self.entry * leg["take_bps"]:
            return "take_profit"
        if self.held >= leg["max_hold_bars"]:
            return "holding_limit"
        if voted:
            return "recipe_exit"
        return None


class MinuteEvaluator:
    def __init__(self, plan: MinutePlan):
        self.plan = plan
        self.history = deque(maxlen=plan.warmup_bars)
        self.references = {
            name: deque(maxlen=plan.warmup_bars) for name in plan.references
        }
        self.previous = {}
        self.portfolio = {}
        self.evidence = {}
        self.session = None
        self.entries = 0
        self.peak = Decimal(0)
        self.halted = False

    def _reset(self, session):
        self.session = session
        self.history.clear()
        for history in self.references.values():
            history.clear()
        self.previous = {}
        self.portfolio = {s["id"]: _Sleeve() for s in self.plan.spec["sleeves"]}
        self.entries = 0
        self.peak = Decimal(0)
        self.halted = False

    def _gates(self, bar, risk, minute, remaining):
        reasons = []
        self.peak = max(self.peak, bar.close)
        if (self.peak - bar.close) * _BP >= self.peak * risk["max_drawdown_bps"]:
            self.halted = True
        if self.halted:
            reasons.append("session_drawdown")
        if remaining <= risk["flatten_before_close"]:
            reasons.append("session_flatten")
        if minute <= risk["open_delay_bars"]:
            reasons.append("opening_window")
        if bar.volume < Decimal(risk["min_volume"]):
            reasons.append("volume_floor")
        if (bar.high - bar.low) * _BP > bar.close * risk["max_range_bps"]:
            reasons.append("range_shock")
        if len(self.history) >= 2:
            last = self.history[-2].close
            if abs(bar.open - last) * _BP > last * risk["max_gap_bps"]:
                reasons.append("gap_shock")
        return reasons

    def evaluate(
        self,
        bar: Candle,
        end: int,
        session: str,
        minute: int,
        remaining: int,
        *,
        references: dict[str, Candle] | None = None,
    ) -> Decision | None:
        observations = references if references is not None else {}
        if observations.keys() != self.references.keys():
            raise ValueError("invalid_paper_reference")
        if self.session != session:
            self._reset(session)
        with localcontext(_CONTEXT):
            self.history.append(bar)
            spec = self.plan.spec
            risk = spec["risk"]
            groups = {role: {} for role in ("target", *self.references)}
            for key, definition in spec["factors"].items():
                groups[definition.get("input", "target")][key] = definition
            current = factors(groups["target"], list(self.history))
            for name, history in self.references.items():
                history.append(observations[name])
                current.update(factors(groups[name], list(history)))
            reasons = self._gates(bar, risk, minute, remaining)
            ready = len(self.history) == self.plan.warmup_bars
            self.evidence = {
                "session": session,
                "minute": minute,
                "remaining": remaining,
                "warmed": len(self.history),
                "required": self.plan.warmup_bars,
                "factors": {
                    k: format(v, "f") if v is not None else None
                    for k, v in current.items()
                },
                "reasons": reasons,
                "sleeves": [],
                "entries": self.entries,
            }
            if not ready:
                self.previous = current
                reasons.append("warmup")
                # Do not erase an explicit flatten signal if a feed starts
                # shortly before an early close.
                if "session_flatten" not in reasons and not self.halted:
                    return None
                return Decision(self.plan.instrument_id, end, Decimal(0))

            votes = []
            for leg in spec["sleeves"]:
                entry, enter = _vote(leg["entry"], current, self.previous)
                exit_rules, leave = _vote(leg["exit"], current, self.previous)
                if (
                    None in entry or None in exit_rules
                ) and "missing_factor" not in reasons:
                    reasons.append("missing_factor")
                votes.append((leg, entry, enter, exit_rules, leave))
            self.previous = current
            # Clamp retained exposure first, then admit additions in declared
            # order. An exit can never be undone by the same sleeve this bar.
            capacity = min(
                risk["max_shares"], int(Decimal(risk["max_position_usd"]) // bar.close)
            )
            target = 0
            candidates = []
            for leg, entry, enter, exit_rules, leave in votes:
                sleeve = self.portfolio[leg["id"]]
                row = {
                    "id": leg["id"],
                    "entry": entry,
                    "exit": exit_rules,
                    "prior": sleeve.shares,
                    "reason": "threshold_miss",
                }
                self.evidence["sleeves"].append(row)
                if sleeve.shares:
                    reason = sleeve.exit(bar.close, leg, leave)
                    if reasons or reason or target == capacity:
                        row["reason"] = reason or (
                            reasons[0] if reasons else "target_cap"
                        )
                        sleeve.shares = 0
                        sleeve.cooldown = leg["cooldown_bars"]
                    else:
                        permitted = min(capacity - target, sleeve.shares)
                        row["reason"] = (
                            "target_cap" if permitted < sleeve.shares else "held"
                        )
                        sleeve.shares = permitted
                        target += permitted
                elif sleeve.cooldown:
                    row["reason"] = "cooldown"
                    sleeve.cooldown -= 1
                elif enter and leave:
                    row["reason"] = "exit_priority"
                elif reasons:
                    row["reason"] = reasons[0]
                elif enter:
                    candidates.append((leg, row, sleeve))

            for leg, row, sleeve in candidates:
                if self.entries >= risk["max_entries_per_session"]:
                    row["reason"] = "entry_limit"
                elif target >= capacity:
                    row["reason"] = "target_cap"
                else:
                    size = min(leg["shares"], capacity - target)
                    sleeve.entry = sleeve.peak = bar.close
                    sleeve.shares = size
                    sleeve.held = 0
                    self.entries += 1
                    target += size
                    row["reason"] = "recipe_entry"
                    if size < leg["shares"] and "target_cap" not in reasons:
                        reasons.append("target_cap")
            for row in self.evidence["sleeves"]:
                position = self.portfolio[row["id"]]
                row.update(
                    shares=position.shares,
                    held=position.held,
                    cooldown=position.cooldown,
                )
                # Keep the exit duration on the exit bar only.
                if not position.shares:
                    position.held = 0
            self.evidence.update(entries=self.entries, capacity=capacity)
            return Decision(self.plan.instrument_id, end, Decimal(target))
