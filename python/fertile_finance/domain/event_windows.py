"""Bounded, paired event observations. Independent from cross-sectional IC."""

from collections import Counter, deque
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import Decimal, localcontext
from zoneinfo import ZoneInfo

from ..core.research_decimal import EXACT_RESEARCH_CONTEXT, RESEARCH_CONTEXT
from ..core.research_plan import check_digest, exact
from ..core.study_evidence import DAY_NS, EvidencePlan, Scope, timestamp
from .event_returns import ReturnMean, net_amount, net_return

D = Decimal
NY = ZoneInfo("America/New_York")
GAPS = {
    "unsettled",
    "unscored",
    "missing_partition",
    "withdrawn",
    "insufficient_evidence",
    "untradable",
}
EXCLUSIONS = GAPS | {
    "overlap",
    "expiry_mismatch",
    "iv_outside_quote",
    "self_report",
    "horizon_mismatch",
    "flat_surprise",
    "unchanged_decision",
    "outside_session",
    "incomplete_window",
    "missing_verified_first",
    "missing_comparable_snapshot",
    "non_point_value",
    "incomplete_tradable_window",
}
GROUPS = {
    "prediction": {"original", "reconstruction"},
    "drawdown": {"shallow", "medium", "deep"},
    "expiry": {"call", "put"},
    "news": {"news", "correction"},
    "intraday": {"opening", "middle", "closing"},
    "macro": {"positive", "negative"},
    "earnings": {"positive", "negative"},
}


@dataclass(frozen=True)
class Pair:
    hit: bool
    baseline: bool
    group: str
    net: Decimal | None = None
    brier: tuple[Decimal, Decimal] | None = None
    # Keep the public single-trade decimal and its private, exact basis.
    basis: tuple[Decimal, Decimal] | None = field(
        default=None, compare=False, repr=False
    )


def _time(ns: int):
    return datetime.fromtimestamp(ns // 1_000_000_000, UTC).astimezone(NY)


def _late(ns: int) -> bool:
    t = _time(ns)
    return (t.hour, t.minute, t.second, ns % 1_000_000_000) > (16, 0, 0, 0)


def _cdf(x: Decimal) -> Decimal:
    # Integral of the normal density as a convergent, positive power series.
    # The discarded tail beyond 14 sigma is below the 34-digit working precision.
    if x < 0:
        return 1 - _cdf(-x)
    if x >= 14:
        return D(1)
    part = total = x
    for k in range(1, 512):
        part *= x * x / (2 * k + 1)
        nxt = total + part
        if nxt == total:
            break
        total = nxt
    else:
        raise ArithmeticError("CDF did not converge")
    return min(
        D(1),
        D("0.5")
        + total * (-x * x / 2).exp() / D("2.506628274631000502415765284811045"),
    )


def european_value(
    spot: Decimal,
    strike: Decimal,
    iv: Decimal,
    rate: Decimal,
    remaining_ns: int,
    right: str,
) -> Decimal:
    """European index option, no dividend carry. Rates and IV are fractions."""
    if (
        right not in ("call", "put")
        or min(spot, strike, iv) <= 0
        or iv > 10
        or rate.copy_abs() > 1
        or type(remaining_ns) is not int
        or not 0 < remaining_ns <= DAY_NS
    ):
        raise ValueError("Invalid expiry inputs")
    with localcontext(RESEARCH_CONTEXT):
        t = D(remaining_ns) / (365 * DAY_NS)
        sigma = iv * t.sqrt()
        d1 = ((spot / strike).ln() + (rate + iv * iv / 2) * t) / sigma
        d2 = d1 - sigma
        sign = 1 if right == "call" else -1
        return max(
            D(0),
            sign
            * (spot * _cdf(sign * d1) - strike * (-rate * t).exp() * _cdf(sign * d2)),
        )


def _fields(obj: dict, names: str):
    if not isinstance(obj, dict) or set(obj) != set(names.split()):
        raise ValueError("Unexpected evidence fields")


def _direction(value):
    if type(value) is not int or value not in (-1, 1):
        raise ValueError("Direction must be signed")
    return value


def _event(p: EvidencePlan, item: dict):
    from .event_disclosure import check_projected

    check_projected(item)
    if item["checkpoint"] != p.checkpoint or item["source"] != p.scope.source_id:
        raise ValueError("Unapproved event provenance")


def _priced_pair(
    prices: tuple[Decimal, Decimal],
    signal: int,
    benchmark: int,
    cost_bps: Decimal,
    group: str,
    *,
    underlying: tuple[Decimal, Decimal] | None = None,
) -> Pair:
    amount = net_amount(*prices, signal, cost_bps)
    reference = net_amount(*(underlying or prices), benchmark, cost_bps)
    return Pair(
        amount > 0,
        reference > 0,
        group,
        net_return(amount, prices[0]),
        basis=(amount, prices[0]),
    )


def _expiry(
    x: dict,
    at: int,
    through: int,
    earliest: int,
    width: int,
    cost_bps: Decimal,
    benchmark: int,
) -> Pair | str:
    _fields(
        x, "spot strike iv rate bid ask size tick right quote_ns expiry_ns settlement"
    )
    quote = timestamp(x["quote_ns"])
    expiry = timestamp(x["expiry_ns"])
    spot, strike, iv, bid, ask, size, tick, settlement = (
        exact(x[key])
        for key in ("spot", "strike", "iv", "bid", "ask", "size", "tick", "settlement")
    )
    rate = x["rate"]
    if not isinstance(rate, str) or x["right"] not in ("call", "put"):
        raise ValueError("Expected decimal rate and option side")
    r = exact(rate[1:]).copy_negate() if rate.startswith("-") else exact(rate)
    if (
        expiry != through
        or quote < earliest
        or quote - earliest > width
        or quote >= expiry
        or _time(quote).date() != _time(expiry).date()
        or _time(at).date() != _time(expiry).date()
        or _time(quote).weekday() > 4
        or (_time(quote).hour, _time(quote).minute) < (9, 30)
        or _late(expiry)
    ):
        return "expiry_mismatch"
    # One possible carry when widening the quote by a tick.
    with localcontext(EXACT_RESEARCH_CONTEXT, prec=35):
        if (
            min(bid, ask, size, tick, settlement) <= 0
            or bid > ask
            or size < 1
            or size != size.to_integral_value()
            or bid % tick
            or ask % tick
        ):
            return "untradable"
        fair = european_value(spot, strike, iv, r, expiry - quote, x["right"])
        if not bid - tick <= fair <= ask + tick:
            return "iv_outside_quote"
        # Long one contract at the displayed ask, no midpoint fills or short credit.
        sign = 1 if x["right"] == "call" else -1
        payoff = max(D(0), sign * (settlement - strike))
    return _priced_pair(
        (ask, payoff), 1, benchmark, cost_bps, x["right"], underlying=(spot, settlement)
    )


def _prices(x: dict, earliest: int, through: int, width: int):
    start = timestamp(x["entry_ns"])
    a, b = exact(x["entry"]), exact(x["exit"])
    if a <= 0 or b <= 0:
        raise ValueError("Nonpositive marks")
    if start < earliest or through - start != width:
        return None
    return a, b


def _decision_pair(
    events: list[dict],
    marks: list[dict],
    visibility: str,
    at: int,
    earliest: int,
    through: int,
    width: int,
    cost_bps: Decimal,
    benchmark: int,
) -> Pair | str:
    from .decision_window import decision_signal

    signal = decision_signal(events, visibility, at)
    entry = end = None
    last = -1
    for mark in marks:
        ns = timestamp(mark["ts_ns"])
        if ns <= last:
            raise ValueError("Expected increasing policy marks")
        last = ns
        if entry is None and ns >= earliest:
            entry = ns, exact(mark["price"])
        if entry is not None and end is None and ns >= entry[0] + width:
            end = ns, exact(mark["price"])
    if isinstance(signal, str):
        return signal
    if entry is None or end is None:
        return "incomplete_tradable_window"
    if end[0] != through:
        raise ValueError("Do not extend the window past its first eligible mark")
    return _priced_pair(
        (entry[1], end[1]),
        signal,
        benchmark,
        cost_bps,
        "positive" if signal == 1 else "negative",
    )


def post_pair(
    s: Scope, x: dict, benchmark: int, available: int, at: int, through: int
) -> Pair | str:
    """Match the same target and width, or score both probability forecasts."""
    if s.category not in (
        "prediction",
        "drawdown",
    ) or not 0 <= available <= at < through <= timestamp(s.as_of_ns):
        raise ValueError("Unsupported prediction or unavailable target")
    common = "origin posted_ns revised_ns "
    if not isinstance(x, dict) or x.get("origin") not in (
        "original",
        "self_report",
        "reconstruction",
    ):
        raise ValueError("Unknown prediction origin")
    if not timestamp(x["posted_ns"]) <= timestamp(x["revised_ns"]) <= available:
        raise ValueError("Not a point-in-time post")
    group = x["origin"]
    if s.category == "drawdown":
        peak, spot = exact(x["peak"]), exact(x["spot"])
        if not 0 < spot <= peak:
            raise ValueError("Invalid historical peak")
        # exact() allows 18 integer and 16 fractional places. Compare
        # cross products (at most two extra digits), never a rounded ratio.
        with localcontext(EXACT_RESEARCH_CONTEXT, prec=18 + 16 + 2):
            scaled = 100 * spot
            group = (
                "deep"
                if scaled <= 90 * peak
                else "medium"
                if scaled <= 95 * peak
                else "shallow"
            )
    if s.baseline == "equal-width-v1":
        _fields(x, common + "low high center center_ns close")
        low, high, center, closing = (
            exact(x[k]) for k in ("low", "high", "center", "close")
        )
        if (
            not 0 < low < high
            or min(center, closing) <= 0
            or timestamp(x["center_ns"]) > at
        ):
            raise ValueError("Invalid equal-width benchmark")
        # A half-tick must stay outside. Doubling the distance can carry.
        with localcontext(EXACT_RESEARCH_CONTEXT, prec=18 + 16 + 1):
            matched = 2 * abs(closing - center) <= high - low
        pair = Pair(low <= closing <= high, matched, group)
    elif s.baseline == "matched-probability-v1":
        _fields(x, common + "spot peak probability reference outcome")
        pred, ref, y = exact(x["probability"]), exact(x["reference"]), x["outcome"]
        if max(pred, ref) > 1 or type(y) is not int or y not in (0, 1):
            raise ValueError("Expected two probabilities for one binary event")
        # Both losses are in [0, 1], with at most 2 * 16 decimal places.
        with localcontext(EXACT_RESEARCH_CONTEXT):
            losses = (pred - y) ** 2, (ref - y) ** 2
        pair = Pair(
            int(pred >= D(".5")) == y,
            int(ref >= D(".5")) == y,
            group,
            brier=losses,
        )
    else:
        _fields(
            x,
            common
            + "prediction outcome"
            + (" spot peak" if s.category == "drawdown" else ""),
        )
        y = x["outcome"]
        if type(y) is not int or y not in (-1, 0, 1):
            raise ValueError("Unknown directional label")
        pair = Pair(_direction(x["prediction"]) == y, benchmark == y, group)
    if x["origin"] == "self_report":
        return "self_report"
    elapsed = through - at
    width = timestamp(s.window_ns)
    if (
        elapsed > width
        or max(1, timestamp(s.latency_ns)) > elapsed
        or s.baseline == "matched-direction-v1"
        and elapsed != width
    ):
        return "horizon_mismatch"
    return pair


def observation(p: EvidencePlan, row: dict, phase_limit: int) -> Pair | str:
    """Read explanatory variables at decision time and labels only inside their phase."""
    _fields(
        row,
        "ref source_id instrument available_ns recorded_ns decision_ns through_ns settled_ns benchmark observation",
    )
    check_digest(row["ref"])
    s = p.scope
    if (row["source_id"], row["instrument"]) != (s.source_id, s.instrument):
        raise ValueError("Different source or instrument")
    available, recorded, at, through, settled = (
        timestamp(row[k])
        for k in (
            "available_ns",
            "recorded_ns",
            "decision_ns",
            "through_ns",
            "settled_ns",
        )
    )
    if through <= at or settled < through:
        raise ValueError("Invalid target interval")
    benchmark = _direction(row["benchmark"])
    x = row["observation"]
    if not isinstance(x, dict):
        raise ValueError("Invalid observation")
    if set(x) == {"gap"} and x["gap"] in GAPS:
        return x["gap"]
    if max(through, settled) > min(phase_limit, timestamp(s.as_of_ns)):
        raise ValueError("Label not yet settled within this phase")
    if available > at or (s.visibility == "recorded" and recorded > at):
        raise ValueError("Unavailable decision input")
    cost_bps = exact(p.cost_bps)
    earliest = at + max(1, timestamp(s.latency_ns))
    width = timestamp(s.window_ns)
    if s.category in ("prediction", "drawdown"):
        return post_pair(s, x, benchmark, available, at, through)
    if s.category == "expiry":
        return _expiry(x, at, through, earliest, width, cost_bps, benchmark)
    if s.category in ("macro", "earnings"):
        from ..core.macro_event import visible_time
        from .macro_events import earnings_identity, match_surprise

        _fields(x, "events marks")
        events, marks = x["events"], x["marks"]
        if not isinstance(events, list) or not isinstance(marks, list):
            raise ValueError("Expected an ordered event projection")
        for item in events:
            _event(p, item)
            # A forecast has category forecast_snapshot. Determine the study
            # from the report and check the pair's identity in _same_basis.
            if item["details"].get("category") == "news" or (
                item["kind"] in {"first", "decision"}
                and earnings_identity(item) != (s.category == "earnings")
            ):
                raise ValueError("Mixed event categories")
            if visible_time(item, s.visibility) > at:
                raise ValueError("Project vintages as of the decision")
        for m in marks:
            _fields(m, "ts_ns price")
            if timestamp(m["ts_ns"]) > through or exact(m["price"]) <= 0:
                raise ValueError("Mark outside label window")
        kind = "decision" if p.template == "decision-window-v1" else "first"
        triggers = [
            event
            for event in events
            if event["kind"] == kind and visible_time(event, s.visibility) == at
        ]
        if triggers and not any(
            event["available_ns"] == row["available_ns"]
            and event["recorded_ns"] == row["recorded_ns"]
            for event in triggers
        ):
            raise ValueError("The projection clock differs from its announcement")
        if p.template == "decision-window-v1":
            return _decision_pair(
                events,
                marks,
                s.visibility,
                at,
                earliest,
                through,
                width,
                cost_bps,
                benchmark,
            )
        result = match_surprise(
            events,
            marks,
            cutoff_ns=str(through),
            visibility=s.visibility,
            latency_ns=s.latency_ns,
            window_ns=s.window_ns,
        )
        if isinstance(result, str):
            return result
        if result.event_ns != at or result.exit_mark[0] != through:
            raise ValueError("Misaligned event time")
        if not result.surprise:
            return "flat_surprise"
        signal = 1 if result.surprise > 0 else -1
        prices = result.entry[1], result.exit_mark[1]
        group = "positive" if signal == 1 else "negative"
    else:
        columns = "entry_ns entry exit prediction"
        _fields(
            x,
            columns + " event"
            if s.category == "news"
            else columns + " session_close_ns",
        )
        signal = _direction(x["prediction"])
        prices = _prices(x, earliest, through, width)
        if s.category == "news":
            from ..core.macro_event import visible_time

            event = x["event"]
            _event(p, event)
            if (
                event["source"] != s.source_id
                or event["details"].get("category") != "news"
                or event["available_ns"] != row["available_ns"]
                or event["recorded_ns"] != row["recorded_ns"]
                or visible_time(event, s.visibility) != at
                or "body" in event["details"]
                or not {"*", s.instrument}.intersection(
                    event["details"]["symbols"].split(",")
                )
            ):
                raise ValueError("Unverified news or symbol")
            if event["kind"] == "withdrawn":
                return "withdrawn"
            group = event["kind"]
        else:
            session_close = timestamp(x["session_close_ns"])
            local = _time(at)
            if (
                local.weekday() > 4
                or local.date() != _time(session_close).date()
                or (local.hour, local.minute) < (9, 30)
                or through > session_close
                or _late(session_close)
            ):
                return "outside_session"
            group = (
                "opening"
                if local.hour < 11
                else "middle"
                if local.hour < 14
                else "closing"
            )
        if prices is None:
            return "incomplete_window"
    return _priced_pair(prices, signal, benchmark, cost_bps, group)


def _mean(total: int | Decimal, count: int) -> str | None:
    if not count:
        return None
    with localcontext(RESEARCH_CONTEXT):
        return str(D(total) / count)


class Window:
    """Non-overlapping matched samples. Rolling windows are descriptive, not IID."""

    def __init__(self, lag: int):
        self.lag = lag
        self.roll = deque()
        self.running = self.total = self.windows = 0
        self.hits = self.ref = self.both = self.n = 0
        self.end = -1
        self.exclusions = Counter()
        self.groups: dict[str, list[int]] = {}
        self.returns = ReturnMean()
        self.brier = D(0)
        self.ref_brier = D(0)
        self.probabilities = 0

    def add(self, at: int, through: int, paired: Pair | str):
        if isinstance(paired, str):
            self.exclusions[paired] += 1
            return
        if at < self.end:
            self.exclusions["overlap"] += 1
            return
        self.end = through
        self.n += 1
        self.hits += paired.hit
        self.ref += paired.baseline
        self.both += not (paired.hit or paired.baseline)
        group = self.groups.setdefault(paired.group, [0, 0, 0])
        group[0] += 1
        group[1] += paired.hit
        group[2] += paired.baseline
        if paired.basis is not None:
            self.returns.add(*paired.basis)
        elif paired.net is not None:
            # A directly supplied decimal observation is already exact.
            self.returns.add(paired.net, D(1))
        # Each difference is in [-1, 1] on the 10^-32 grid. Even before
        # eviction the window holds at most 253 terms. At most 1,000,000
        # windows of length <= 252 give |total| < 10^9, also bounding each
        # loss sum. Trap any rounding until the final division.
        with localcontext(EXACT_RESEARCH_CONTEXT, prec=9 + 2 * 16):
            if paired.brier is not None:
                model, reference = paired.brier
                delta = reference - model
                self.brier += model
                self.ref_brier += reference
                self.probabilities += 1
            else:
                delta = D(int(paired.hit) - int(paired.baseline))
            self.roll.append(delta)
            self.running += delta
            if len(self.roll) > self.lag:
                self.running -= self.roll.popleft()
            if len(self.roll) == self.lag:
                self.total += self.running
                self.windows += 1

    def result(self) -> dict:
        mean = self.returns.result()
        return {
            "evaluated": self.n,
            "excluded": sum(self.exclusions.values()),
            "overlapping": self.exclusions["overlap"],
            "joint_misses": self.both,
            "brier": _mean(self.brier, self.probabilities),
            "baseline_brier": _mean(self.ref_brier, self.probabilities),
            "hit_rate": _mean(self.hits, self.n),
            "baseline_rate": _mean(self.ref, self.n),
            "score": _mean(self.total, self.lag * self.windows),
            "mean_net_return": str(mean) if mean is not None else None,
            "groups": self.groups,
            "reasons": dict(self.exclusions),
        }
