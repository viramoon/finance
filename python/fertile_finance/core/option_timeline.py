"""Indexed, point-in-time top of book. Missing evidence is a state, never a fill."""

from bisect import bisect_right
from collections.abc import Iterable
from dataclasses import astuple, dataclass
from decimal import Decimal
from hashlib import sha256
from itertools import groupby

from .epoch import unix_nanos
from .research_dataset import OptionQuoteRecord, resolve_quote_tie, visible_ts_ns
from .research_plan import check_digest, encode


@dataclass(frozen=True)
class QuoteSpan:
    """One verified contiguous interval [start, stop). Do not bridge a missing tail."""

    start: int
    stop: int
    session: str
    quotes: tuple[OptionQuoteRecord, ...]
    raw_sha256: str
    validity: str = "unevaluated"
    receipt_sha256: str | None = None

    def __post_init__(self):
        if unix_nanos(self.start) >= unix_nanos(self.stop) or not self.session:
            raise ValueError("invalid quote span")
        check_digest(self.raw_sha256)
        if self.validity not in ("valid", "unevaluated", "invalid", "pending_review"):
            raise ValueError("unknown validity")
        if self.receipt_sha256 is not None:
            check_digest(self.receipt_sha256)
        elif self.validity != "unevaluated":
            raise ValueError("missing quality receipt")
        if not isinstance(self.quotes, tuple) or any(
            not self.start <= q.quote_ts_ns < self.stop for q in self.quotes
        ):
            raise ValueError("quote outside verified interval")


@dataclass(frozen=True)
class Observation:
    quote: OptionQuoteRecord | None
    issue: str | None
    span_sha256: str | None = None
    visible_ns: int | None = None


def _fingerprint(q: OptionQuoteRecord) -> bytes:
    return encode([str(v) if isinstance(v, Decimal) else v for v in astuple(q)])


class QuoteTimeline:
    """Build once per frozen contract/clock. Lookup uses only the visible prefix."""

    def __init__(
        self,
        contract_id: str,
        spans: Iterable[QuoteSpan],
        *,
        clock: str,
        allow_unevaluated: bool = False,
    ):
        visible_ts_ns(0, 0, clock)
        if not contract_id or type(allow_unevaluated) is not bool:
            raise ValueError("expected exact contract and quality policy")
        self.contract_id = contract_id
        self.clock = clock
        self.allow_unevaluated = allow_unevaluated
        self.spans = tuple(sorted(spans, key=lambda span: span.start))
        self._starts = tuple(span.start for span in self.spans)
        self._groups: list[int] = []
        self._states: list[Observation] = []
        self._times: list[int] = []
        self._issues: list[str | None] = []
        evidence = sha256(
            encode(
                [
                    "nbbo.timeline.v1",
                    "event-clock.v2",
                    contract_id,
                    clock,
                    allow_unevaluated,
                ]
            )
        )
        pending: list[tuple[int, OptionQuoteRecord, str]] = []
        previous: QuoteSpan | None = None
        identity = None
        for span in self.spans:
            if previous is not None:
                if span.start < previous.stop:
                    raise ValueError("overlapping evidence")
                if span.start != previous.stop or previous.session != span.session:
                    self._index(pending, previous.stop)
                    pending.clear()
            evidence.update(
                encode(
                    [
                        span.start,
                        span.stop,
                        span.session,
                        span.raw_sha256,
                        span.validity,
                        span.receipt_sha256,
                    ]
                )
            )
            issue = (
                None
                if span.validity == "valid"
                or (span.validity == "unevaluated" and allow_unevaluated)
                else "quality_" + span.validity
            )
            if issue or (self._issues and self._issues[-1]):
                self._index(pending, span.start)
                pending.clear()
            self._groups.append(len(self._times))
            self._issues.append(issue)
            fingerprints = []
            for q in span.quotes:
                fields = (
                    q.listing_root,
                    q.underlying_id,
                    q.expiry_date,
                    q.strike,
                    q.right,
                    q.multiplier,
                )
                if q.contract_id != contract_id or (
                    identity is not None and identity != fields
                ):
                    raise ValueError("mixed option identity")
                identity = fields
                fingerprints.append(sha256(_fingerprint(q)).digest())
                if issue is None:
                    pending.append(
                        (
                            max(
                                q.exchange_ts_ns,
                                visible_ts_ns(
                                    q.first_available_ts_ns, q.recorded_ts_ns, clock
                                ),
                            ),
                            q,
                            span.raw_sha256,
                        )
                    )
            for leaf in sorted(fingerprints):
                evidence.update(leaf)
            previous = span
        if previous is not None:
            self._index(pending, previous.stop)
        self.fingerprint = evidence.hexdigest()

    def _index(self, events, stop):
        # A late event for an earlier exchange time must not displace a newer one.
        last = -1
        tied: dict[OptionQuoteRecord, OptionQuoteRecord] = {}
        for when, updates in groupby(
            sorted(events, key=lambda x: x[0]), key=lambda x: x[0]
        ):
            if when >= stop:
                break
            raw = None
            for _, q, source in updates:
                if q.quote_ts_ns < last:
                    continue
                if q.quote_ts_ns > last:
                    last = q.quote_ts_ns
                    tied.clear()
                # Equal Decimal values can encode differently (1.0, 1.00).
                # Choose a stable representation only for equal records, never
                # to rank different states or infer the order of two events.
                same = tied.get(q)
                if same is None or _fingerprint(q) < _fingerprint(same):
                    tied[q] = q
                raw = source
            if raw is not None:
                winner = resolve_quote_tie(tuple(tied.values()))
                self._states.append(
                    Observation(
                        winner,
                        "ambiguous_order"
                        if winner is None
                        else winner.execution_issue(),
                        raw,
                        when,
                    )
                )
                self._times.append(when)

    def changes(self, start: int, stop: int) -> tuple[int, ...]:
        """Visible changes strictly after start and through stop, including gaps."""
        if unix_nanos(start) > unix_nanos(stop):
            raise ValueError("backwards interval")
        points = set(
            self._times[
                bisect_right(self._times, start) : bisect_right(self._times, stop)
            ]
        )
        for span in self.spans[
            max(0, bisect_right(self._starts, start) - 1) : bisect_right(
                self._starts, stop
            )
        ]:
            points.update(t for t in (span.start, span.stop) if start < t <= stop)
        return tuple(sorted(points))

    def at(self, when: int, *, max_age_ns: int) -> Observation:
        unix_nanos(max_age_ns)
        i = bisect_right(self._starts, unix_nanos(when)) - 1
        if i < 0 or when >= self.spans[i].stop:
            return Observation(None, "coverage_gap")
        if issue := self._issues[i]:
            return Observation(None, issue, self.spans[i].raw_sha256)
        j = bisect_right(self._times, when) - 1
        if j < self._groups[i]:
            return Observation(None, "unknown_prior", self.spans[i].raw_sha256)
        obs = self._states[j]
        if obs.quote and when - obs.quote.quote_ts_ns > max_age_ns:
            return Observation(obs.quote, "stale", obs.span_sha256, obs.visible_ns)
        return obs
