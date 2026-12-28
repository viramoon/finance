"""Offline handoff audit. The result contains dates, bounded findings and digests only."""

from collections import Counter
from collections.abc import Callable, Mapping
from dataclasses import asdict, dataclass, replace
from datetime import date
from decimal import localcontext

from ..core.epoch import unix_nanos
from ..core.object_ref import CatalogIndex, Envelope, ObjectRef
from ..core.option_timeline import QuoteTimeline
from ..core.research_dataset import visible_ts_ns
from ..core.research_decimal import EXACT_RESEARCH_CONTEXT
from ..core.research_plan import digest, encode
from .attribution_ledger import Day, Entry, Option, Study, run
from .handoff_evidence import (
    Case,
    Features,
    Handoff,
    Record,
    Threshold,
    closes,
    content,
    prediction,
)
from .option_replay import ReplaySession, _wire

SCHEMA = "research-handoff-audit.v1"


@dataclass(frozen=True)
class Finding:
    day: date
    reason: str


@dataclass(frozen=True)
class Check:
    verified: tuple[date, ...]
    missing: tuple[Finding, ...]
    manifest_verified: bool = False

    @property
    def first_affected(self):
        return min((f.day for f in self.missing), default=None)

    @property
    def passed(self):
        return bool(self.verified or self.manifest_verified) and not self.missing


@dataclass(frozen=True)
class Report:
    run_sha256: str
    mode: str
    scope: str
    files: Check
    cases: Check
    plans: Check
    signals: Check
    ledger: Check
    unsettled: tuple[date, ...]
    schema: str = SCHEMA

    @property
    def original_plan_verified(self):
        return (
            self.mode in ("locked_plan", "regenerate_signal")
            and self.scope == "complete"
            and self.plans.passed
        )

    @property
    def original_signal_verified(self):
        return (
            self.mode == "regenerate_signal"
            and self.scope == "complete"
            and self.signals.passed
        )

    def summary(self) -> bytes:
        doc = asdict(self)
        doc.update(
            original_plan_verified=self.original_plan_verified,
            original_signal_verified=self.original_signal_verified,
        )
        for name in ("files", "cases", "plans", "signals", "ledger"):
            item = getattr(self, name)
            doc[name].update(
                passed=item.passed, first_affected=_wire(item.first_affected)
            )
        return encode(_wire(doc))


class _Check:
    def __init__(self):
        self.covered: set[date] = set()
        self.missing: set[Finding] = set()

    def fail(self, day, reason):
        self.missing.add(Finding(day, reason))

    def result(self) -> Check:
        return Check(
            tuple(sorted(self.covered)),
            tuple(sorted(self.missing, key=lambda x: (x.day, x.reason))),
        )


class Unavailable(ValueError):
    """Only locally defined reason codes are propagated."""


@dataclass(frozen=True)
class PrivateInputs:
    catalog: CatalogIndex
    objects: Mapping[ObjectRef, object]
    permitted: Callable[[ObjectRef], bool]
    now_ns: int
    blind_start_ns: int

    def __post_init__(self):
        unix_nanos(self.now_ns)
        unix_nanos(self.blind_start_ns)

    def metadata(self, ref: ObjectRef) -> Envelope:
        env = self.catalog.get(ref)
        if env is None:
            raise Unavailable("missing_reference")
        if env.visibility_partition != "dev" or env.as_of_ns >= self.blind_start_ns:
            raise Unavailable("holdout_isolated")
        if (
            env.created_at_ns > self.now_ns
            or env.quality_status not in ("verified", "synthetic")
            or env.review_state not in ("approved", "candidate", "research_only")
            or not env.license.allows_target("local", at_ns=self.now_ns)
        ):
            raise Unavailable("not_authorized")
        try:
            allowed = self.permitted(ref)
        except (OSError, RuntimeError, ValueError):
            raise Unavailable("permission_unknown") from None
        if allowed is not True:
            raise Unavailable("not_authorized")
        return env

    def read(self, ref: ObjectRef, seen: tuple[ObjectRef, ...] = ()) -> object:
        if ref in seen:
            raise Unavailable("dependency_cycle")
        env = self.metadata(ref)
        for dependency in env.dependencies:
            self.read(dependency, (*seen, ref))
        try:
            item = self.objects.get(ref)
        except (OSError, RuntimeError, ValueError):
            raise Unavailable("read_failed") from None
        if item is None:
            raise Unavailable("missing_file")
        try:
            if digest(content(item)) != ref.hex_digest:
                raise Unavailable("digest_mismatch")
        except Unavailable:
            raise
        except (ValueError, TypeError, ArithmeticError):
            raise Unavailable("invalid_object") from None
        return item


class _Audit:
    def __init__(self, inputs: PrivateInputs):
        self.inputs = inputs
        self.files = _Check()
        self.cases = _Check()
        self.plans = _Check()
        self.signals = _Check()
        self.ledger = _Check()

    def evidence(self, ref: ObjectRef, day: date):
        try:
            result = self.inputs.read(ref)
            # Verify explicitly declared value dependencies even for a sparse catalog.
            if isinstance(result, Features):
                self.inputs.read(result.source, (ref,))
            if isinstance(result, Threshold):
                self.inputs.read(result.training, (ref,))
            return result
        except Unavailable as e:
            self.files.fail(day, str(e))
            return None

    def signals_for(self, h: Handoff, r: Record, model: object, features: object):
        day = r.day
        if not h.model or not isinstance(model, Threshold):
            self.signals.fail(day, "model_unverified")
        if not r.features or not isinstance(features, Features):
            self.signals.fail(day, "features_unverified")
        if not r.prediction_sha256:
            self.signals.fail(day, "missing_prediction")
        if not (
            h.model
            and isinstance(model, Threshold)
            and r.features
            and isinstance(features, Features)
            and r.prediction_sha256
        ):
            return
        try:
            metadata = self.inputs.metadata
            if (
                model.train_end_ns >= r.decision_ns
                or model.frozen_ns > r.decision_ns
                or metadata(h.model).as_of_ns > r.decision_ns
                or metadata(model.training).as_of_ns > model.train_end_ns
            ):
                self.signals.fail(day, "training_cutoff")
                return
            if (
                visible_ts_ns(features.public_ns, features.recorded_ns, features.clock)
                > r.decision_ns
                or metadata(r.features).as_of_ns > r.decision_ns
                or metadata(features.source).as_of_ns > r.decision_ns
            ):
                self.signals.fail(day, "feature_not_visible")
                return
            direction, expected = prediction(r, h.model, model, features)
            if expected != r.prediction_sha256:
                self.signals.fail(day, "prediction_mismatch")
            elif direction != (r.case.side if r.case else "no_trade"):
                self.signals.fail(day, "direction_mismatch")
            else:
                self.signals.covered.add(day)
        except (ArithmeticError, ValueError):
            self.signals.fail(day, "unverifiable_signal")

    def order(
        self,
        h: Handoff,
        s: ReplaySession,
        r: Record,
        c: Case,
        item: object,
        max_age_ns: int,
    ):
        day = r.day
        if not (
            r.decision_ns <= c.entry_ns < c.exit_ns <= s.closes
            and c.contract.expiry >= day
        ):
            self.cases.fail(day, "invalid_times")
            self.plans.fail(day, "invalid_times")
            return None
        book = None
        if (
            not isinstance(item, QuoteTimeline)
            or item.contract_id != c.contract.contract_id
        ):
            self.cases.fail(day, "quote_unverified")
            self.plans.fail(day, "quote_unverified")
        elif any(
            (q.listing_root, q.underlying_id, q.expiry_date, q.strike, q.right)
            != (
                c.contract.root,
                c.contract.underlying,
                str(c.contract.expiry),
                c.contract.strike,
                c.contract.right,
            )
            for span in item.spans
            for q in span.quotes[:1]
        ):
            self.cases.fail(day, "identity_mismatch")
            self.plans.fail(day, "identity_mismatch")
        elif item.allow_unevaluated:
            self.cases.fail(day, "quality_not_required")
            self.plans.fail(day, "quality_not_required")
        else:
            # Rebuild from immutable spans, ignoring any mutated lookup state.
            book = QuoteTimeline(item.contract_id, item.spans, clock=item.clock)
            valid = True
            for role, when in (("entry", c.entry_ns), ("exit", c.exit_ns)):
                obs = book.at(when, max_age_ns=max_age_ns)
                if obs.issue or not obs.quote:
                    self.cases.fail(day, role + "_" + (obs.issue or "missing_quote"))
                    valid = False
            if valid:
                self.cases.covered.add(day)
        if not c.sizing:
            self.plans.fail(day, "missing_quantity")
        if c.quantity_source == "stress" and h.mode != "stress_quantity":
            self.plans.fail(day, "not_original_quantity")
        if not c.terms or c.buy_limit is None or c.sell_limit is None:
            self.plans.fail(day, "missing_execution")
        if c.side != "buy":
            self.plans.fail(day, "unsupported_direction")
        if (
            not c.sizing
            or not c.terms
            or c.buy_limit is None
            or c.sell_limit is None
            or c.side != "buy"
            or (c.quantity_source == "stress" and h.mode != "stress_quantity")
            or book is None
        ):
            return None
        if (
            c.terms.contract != c.contract
            or c.terms.cash != h.cash
            or c.terms.initial_quantity
            or any(
                q.multiplier != c.terms.multiplier
                for span in book.spans
                for q in span.quotes[:1]
            )
            or c.exit_ns + c.terms.latency_ns > min(s.closes, c.terms.expiry_ns)
        ):
            self.plans.fail(day, "execution_mismatch")
            return None
        try:
            with localcontext(EXACT_RESEARCH_CONTEXT):
                if (
                    c.buy_limit % c.terms.price_step
                    or c.sell_limit % c.terms.price_step
                ):
                    self.plans.fail(day, "off_tick")
                    return None
            entry = Entry(
                c.key,
                c.entry_ns,
                c.exit_ns,
                c.sizing,
                Option(c.terms, book, c.buy_limit, c.sell_limit),
            )
            return Day(day, (entry,))
        except (ArithmeticError, ValueError):
            self.plans.fail(day, "invalid_execution")
            return None

    def inspect(self, h: Handoff, identity: str, max_age_ns: int) -> Report:
        calendar = h.calendar
        first = calendar[0].day
        expected = {s.day for s in calendar}
        count = Counter(r.day for r in h.records)
        records = {r.day: r for r in h.records}
        days = []
        order_keys = Counter(r.case.key for r in h.records if r.case)
        if h.scope != "complete":
            for check in (self.plans, self.ledger, self.signals):
                check.fail(first, h.scope)
        if h.cash is None:
            self.plans.fail(first, "missing_account")
        for extra in set(records) - expected:
            for check in (
                self.files,
                self.cases,
                self.plans,
                self.ledger,
                self.signals,
            ):
                check.fail(extra, "outside_calendar")
        model = self.evidence(h.model, first) if h.model else None
        for s in calendar:
            day = s.day
            if count[day] != 1:
                reason = "duplicate_day" if count[day] else "missing_day"
                if count[day]:
                    self.cases.fail(day, reason)
                    self.files.fail(day, reason)
                for check in (self.plans, self.ledger, self.signals):
                    check.fail(day, reason)
                continue
            r = records[day]
            if h.scope == "summary_only":
                self.cases.fail(day, "summary_only")
                continue
            tape = self.evidence(r.case.quotes, day) if r.case else None
            features = self.evidence(r.features, day) if r.features else None
            if not s.opens <= r.decision_ns <= s.closes or bool(r.case) == bool(
                r.no_trade
            ):
                for check in (self.plans, self.signals, self.ledger):
                    check.fail(day, "invalid_decision")
                if r.case:
                    self.cases.fail(day, "invalid_decision")
                continue
            self.signals_for(h, r, model, features)
            if r.case:
                item = self.order(h, s, r, r.case, tape, max_age_ns)
                if order_keys[r.case.key] > 1:
                    self.plans.fail(day, "duplicate_order")
                elif item:
                    days.append(item)
            else:
                days.append(Day(day, no_trade=r.no_trade))
            if not r.close_sha256:
                self.ledger.fail(day, "missing_close")
        bad = {f.day for f in self.files.missing}
        self.files.covered.update(
            s.day
            for s in calendar
            if s.day in records
            and s.day not in bad
            and (not h.model or isinstance(model, Threshold))
        )
        if not self.cases.covered and not self.cases.missing:
            self.cases.fail(first, "no_cases")
        unsettled = []
        if h.cash is not None and h.scope != "summary_only":
            try:
                # The account and per-order execution evidence are independent of daily
                # prediction and expected-close hashes. Missing days remain barriers.
                history = run(
                    Study(identity, calendar, tuple(days), h.cash, h.stop_drawdown)
                )
                actual = closes(history)
                for close in history.closes:
                    day = close.day
                    if close.status in ("gap", "blocked"):
                        self.plans.fail(day, close.reason or close.status)
                        self.ledger.fail(day, "path_unavailable")
                        continue
                    self.plans.covered.add(day)
                    if close.status == "unresolved":
                        unsettled.append(day)
                    recorded = records.get(day)
                    if recorded and recorded.close_sha256 is not None:
                        if recorded.close_sha256 == actual[day]:
                            self.ledger.covered.add(day)
                        else:
                            self.ledger.fail(day, "close_mismatch")
            except (ArithmeticError, ValueError):
                self.plans.fail(first, "replay_failed")
                self.ledger.fail(first, "path_unavailable")
        else:
            self.ledger.fail(first, "path_unavailable")
        return Report(
            identity,
            h.mode,
            h.scope,
            replace(self.files.result(), manifest_verified=True),
            self.cases.result(),
            self.plans.result(),
            self.signals.result(),
            self.ledger.result(),
            tuple(unsettled),
        )


def inspect_handoff(
    inputs: PrivateInputs,
    manifest: ObjectRef,
    *,
    calendar: tuple[ReplaySession, ...],
    endpoint_age_ns: int,
) -> Report:
    """A trusted caller pins calendar, manifest and licenses independently of the payload."""
    if not calendar or not isinstance(calendar, tuple) or manifest.kind != "study_plan":
        raise ValueError("expected an exchange calendar and pinned plan")
    unix_nanos(endpoint_age_ns)
    first = calendar[0].day
    identity = digest(
        encode(
            _wire(
                [
                    SCHEMA,
                    asdict(manifest),
                    [asdict(s) for s in calendar],
                    endpoint_age_ns,
                    inputs.blind_start_ns,
                ]
            )
        )
    )
    try:
        for s in calendar:
            if s.closes >= inputs.blind_start_ns:
                first = s.day
                raise Unavailable("holdout_isolated")
            if s.closes > inputs.now_ns:
                first = s.day
                raise Unavailable("future_session")
        h = inputs.read(manifest)
        if not isinstance(h, Handoff):
            raise Unavailable("summary_without_plan")
        if h.calendar != calendar:
            raise Unavailable("calendar_mismatch")
    except Unavailable as e:
        fail = Check((), (Finding(first, str(e)),))
        return Report(identity, "unknown", "unknown", fail, fail, fail, fail, fail, ())
    return _Audit(inputs).inspect(h, identity, endpoint_age_ns)
