"""Project an immutable attempt log. A lease limits stale reports, not execution."""

from collections import defaultdict
from dataclasses import asdict, dataclass, field, replace
from decimal import Decimal
import time
import re
import secrets

from ...core.research_plan import (
    check_digest,
    check_int,
    decode,
    digest,
    encode,
)
from ...core.study_request import Directive
from ...core.study_evidence import EvidencePlan, experiment
from .exchange import Conflict, Exchange, Release, engine
from .package import EngineChanged

# Allow observations from bounded-skew peers. Exceeding this allowance never
# serves as proof of ownership. Strict tasks require a different authority.
SKEW = 30
TERMINAL = ("accepted", "failed", "yielded", "expired")
NEXT = {
    "claimed": {"renewed", "checkpoint", "failed", "yielded", "expired"},
    "renewed": {"renewed", "checkpoint", "failed", "yielded", "expired"},
    "checkpoint": {"completed", "failed", "yielded", "expired"},
    "completed": {"accepted", "failed", "expired"},
}


@dataclass(frozen=True)
class Job:
    release: str
    number: int
    branch: str
    lag: int
    phase: str
    experiment: str

    @property
    def batch(self):
        return digest(encode(asdict(self)))

    def __post_init__(self):
        for key in (self.release, self.branch, self.experiment):
            check_digest(key)
        check_int(self.lag, low=2, high=252)
        check_int(self.number, low=1, high=13)
        if self.phase not in ("candidate", "holdout"):
            raise Conflict("Unknown phase")


@dataclass(frozen=True)
class Event:
    job: Job
    session: str
    attempt: str
    revision: int
    sequence: int
    previous: str
    kind: str
    at: int
    lease: int
    device: str
    result: str = ""
    elapsed_ms: int = 0
    cached: bool = False

    @property
    def key(self) -> str:
        return digest(encode(asdict(self)))

    def __post_init__(self):
        for value in (self.session, self.attempt):
            if not isinstance(value, str) or not re.fullmatch("[0-9a-f]{32}", value):
                raise Conflict("Invalid temporary ID")
        check_int(self.revision, low=0, high=128)
        check_int(self.sequence, low=0, high=512)
        check_int(self.at, low=1, high=2**40)
        check_int(self.lease, low=5, high=1800)
        check_int(self.elapsed_ms, low=0, high=86400000)
        if self.device not in ("cpu", "gpu") or type(self.cached) is not bool:
            raise Conflict("Invalid capability")
        if self.sequence:
            check_digest(self.previous)
        elif self.kind != "claimed" or self.previous:
            raise Conflict("Missing claim")
        if self.kind not in NEXT and self.kind not in TERMINAL:
            raise Conflict("Unknown attempt state")
        if self.kind in ("checkpoint", "completed", "accepted"):
            check_digest(self.result)
        elif self.result:
            raise Conflict("Unexpected result")

    @classmethod
    def claim(
        cls, job: Job, session: str, revision: int, now: int, lease: int, device: str
    ) -> "Event":
        return cls(
            job,
            session,
            secrets.token_hex(16),
            revision,
            0,
            "",
            "claimed",
            now,
            lease,
            device,
        )

    def step(
        self,
        kind: str,
        now: int,
        *,
        result: str = "",
        elapsed_ms: int | None = None,
        cached: bool | None = None,
    ) -> "Event":
        if kind not in NEXT.get(self.kind, ()):
            raise Conflict("Invalid event transition")
        return replace(
            self,
            sequence=self.sequence + 1,
            previous=self.key,
            kind=kind,
            at=now,
            result=result,
            elapsed_ms=self.elapsed_ms if elapsed_ms is None else elapsed_ms,
            cached=self.cached if cached is None else cached,
        )

    @classmethod
    def load(cls, value: dict) -> "Event":
        record = value.copy()
        job = Job(**record.pop("job"))
        event = cls(job, **record)
        if encode(asdict(event)) != encode(value):
            raise Conflict("Missing event fields")
        return event


@dataclass(frozen=True)
class Attempt:
    first: Event
    last: Event
    until: int
    state: str
    checkpoint: str = ""

    @classmethod
    def rebuild(
        cls, events: list[Event], now: int, d: Directive, end: int
    ) -> "Attempt":
        rows = sorted(events, key=lambda e: e.sequence)
        first = rows[0]
        if first.sequence or first.revision > d.revision or first.at > now + SKEW:
            raise Conflict("Missing claim, clock conflict or newer control")
        if first.revision and first.at + SKEW < d.changes[first.revision - 1].created:
            raise Conflict("Attempt predates directive")
        until = min(first.at + first.lease, end)
        prev = first
        stale = False
        checkpoint = ""
        for e in rows[1:]:
            if (
                e.previous != prev.key
                or e.sequence != prev.sequence + 1
                or e.kind not in NEXT.get(prev.kind, ())
                or e.at < prev.at
                or e.at > now + SKEW
                or e.job != first.job
                or e.revision != first.revision
                or e.device != first.device
                or e.session != first.session
                or e.lease != first.lease
                or e.elapsed_ms < prev.elapsed_ms
                or (
                    e.kind in ("completed", "accepted")
                    and (e.result != prev.result or e.cached != prev.cached)
                )
            ):
                raise Conflict("Forked or incoherent attempt")
            if e.at >= until:
                stale = True
            if e.kind == "checkpoint" and not stale:
                checkpoint = e.result
            if e.kind == "renewed" and not stale:
                until = min(e.at + e.lease, end, first.at + 3600)
            prev = e
        if first.revision < d.revision:
            # An already verified result may survive a later pause. An old
            # lease never regains the right to submit after a resume.
            stale |= (
                prev.kind != "accepted"
                or prev.at > d.changes[first.revision].created
                or (
                    prev.at == d.changes[first.revision].created
                    and prev.key not in d.changes[first.revision].observed
                )
            )
        state = prev.kind
        if stale or (state not in TERMINAL and now >= until + SKEW):
            state = "expired"
        if (
            first.revision != d.revision
            or state not in ("expired", "yielded")
            or prev.kind == "accepted"
        ):
            checkpoint = ""
        return cls(first, prev, until, state, checkpoint)


def result_for(ex: Exchange, m: Release, job: Job, key: str) -> dict:
    item = decode(ex.receipt(key))
    if (
        not isinstance(item, dict)
        or set(item) != {"experiment", "result"}
        or item["experiment"] != job.experiment
    ):
        raise Conflict("Receipt bound to another computation")
    return checked_result(m, job.lag, item["result"], final=job.phase == "holdout")


def scoring_rules(plan):
    """Load only the algorithms needed by the selected kind of study."""
    if isinstance(plan, EvidencePlan):
        from ...domain.event_trial import best_event, validation_score

        return best_event, validation_score

    from ...domain.daily_ridge import winner

    return winner, lambda result: result["validation"]["rank_ic_1"]


def evaluate_trial(*args, **kwargs):
    """Keep daily evaluation out of the event and control import paths."""
    from ...domain.daily_ridge import evaluate_trial as evaluate

    return evaluate(*args, **kwargs)


def checked_result(m: Release, lag: int, result: dict, *, final: bool) -> dict:
    """The same closed receipt format applies to a linked offline report."""
    p = m.plan
    if isinstance(p, EvidencePlan):
        from ...domain.event_trial import validate_result

        validate_result(p, result, lag, final=final)
        return result

    from .journal import _check_results, _number

    if not final:
        if (
            not isinstance(result, dict)
            or set(result) != {"weights", "train", "validation"}
            or not isinstance(result["weights"], list)
            or len(result["weights"]) != 2
        ):
            raise Conflict("Invalid fit result")
        for w in result["weights"]:
            _number(w)
        windows = (
            ("train", "", p.train_end),
            ("validation", p.train_end, p.validation_end),
        )
    else:
        if not isinstance(result, dict) or set(result) != {"out_of_sample"}:
            raise Conflict("Invalid final result")
        windows = (("out_of_sample", p.validation_end, p.holdout_end),)
    for phase, start, end in windows:
        metrics = result[phase]
        _check_results(metrics)
        if not start < metrics["start"] < end or metrics["end"] != end:
            raise Conflict("Wrong result window")
        ic = metrics["rank_ic_1"]
        if ic is not None and Decimal(ic).copy_abs() > 1:
            raise Conflict("Invalid rank correlation")
    return result


@dataclass
class View:
    manifest: Release
    directive: Directive
    now: int
    attempts: dict[str, Attempt] = field(default_factory=dict)
    results: dict[int, dict] = field(default_factory=dict)
    evidence: dict[int, str] = field(default_factory=dict)
    pending: list[Job] = field(default_factory=list)
    duplicates: int = 0
    conflicts: int = 0
    final: dict | None = None
    final_key: str = ""
    reason: str = "none"
    status: str = "queued"
    freeze: str = ""
    frozen: list[str] | None = None
    checkpoints: dict[str, str] = field(default_factory=dict)

    @property
    def active(self) -> list[Attempt]:
        return [a for a in self.attempts.values() if a.state not in TERMINAL]

    @property
    def failures(self) -> int:
        return sum(
            a.state in ("failed", "yielded", "expired") for a in self.attempts.values()
        )

    @property
    def free(self) -> list[Job]:
        if self.status not in ("running", "queued"):
            return []
        busy = {a.first.job for a in self.active}
        return [job for job in self.pending if job not in busy]

    def stop(self, status: str, reason: str):
        self.status = status
        self.reason = reason

    def reconfirm(self, ex: Exchange, *, attempt: str | None = None):
        """A heartbeat is insufficient authority to reveal an unseen window."""
        m = self.manifest
        if ex.manifests(isolate=True).get(m.request.key) != m:
            raise Conflict("Release withdrawn or changed")
        current = View.read(ex, m, int(time.time()))
        if (
            current.directive != self.directive
            or current.directive.state != "active"
            or not current.directive.limit
            or current.freeze != self.freeze
            or not self.freeze
            or current.frozen != self.frozen
            or current.evidence != self.evidence
            or current.final_key != self.final_key
            or current.status != ("running" if attempt is not None else "complete")
            or ex.directive(m.request, require_settled=True) != current.directive
        ):
            raise Conflict("Frozen evidence or authority changed")
        if attempt is not None:
            active = [a for a in current.active if a.first.job.phase == "holdout"]
            if (
                not active
                or min(a.first.attempt for a in active) != attempt
                or not any(
                    a.first.attempt == attempt and int(time.time()) < a.until
                    for a in active
                )
            ):
                raise Conflict("Final attempt no longer active")

    def project(self, ex: Exchange):
        m = self.manifest
        r = m.request
        d = self.directive
        groups = defaultdict(list)
        for record in ex.records(ex.outputs, f"v2-event-{r.key}-").values():
            event = Event.load(record)
            if event.job.release != m.key or event.lease > m.plan.attempt_seconds:
                raise Conflict("Different plan version or excessive lease")
            if event.kind == "claimed":
                prior = Directive.replay(r, list(d.changes[: event.revision]))
                if (
                    prior.state != "active"
                    or not prior.limit
                    or r.budget == "exclusive"
                    or (
                        event.device == "gpu"
                        and r.compute not in ("gpu_only", "prefer_gpu")
                    )
                    or (
                        event.device == "cpu"
                        and (
                            r.compute == "gpu_only"
                            or (r.compute == "prefer_gpu" and not r.cpu_fallback)
                        )
                    )
                ):
                    raise Conflict("No authority for this attempt")
            groups[event.attempt].append(event)
        self.attempts = {
            k: Attempt.rebuild(events, self.now, d, r.expires_at)
            for k, events in groups.items()
        }
        if d.state == "cancelled":
            self.stop("cancelled", "cancelled")
            return
        # Full projection loads scoring code. Check the local installation
        # before importing it, without requiring an old manifest to be runnable.
        engine(r.template)
        from ...domain.research_search import freeze_round

        choose, validation_score = scoring_rules(m.plan)
        batches = defaultdict(list)
        for a in self.attempts.values():
            batches[a.first.job].append(a)
        # Replay every round from complete accepted predecessors. A conflicting
        # proposal blocks expansion, even when its result has not arrived yet.
        while True:
            scores = {
                lag: validation_score(result) for lag, result in self.results.items()
            }
            frozen = freeze_round(
                r.lookbacks,
                context=m.key,
                method=r.method,
                seed=r.seed,
                budget=r.trials,
                batch_size=r.batch_size,
                scores=scores,
                evidence=self.evidence,
            )
            final = not frozen.candidates
            if final:
                try:
                    pick = choose(
                        [
                            {"lag": lag, "result": result}
                            for lag, result in self.results.items()
                        ]
                    )
                except ValueError:
                    self.stop("blocked", "no_score")
                    return
                self.frozen = pick["result"]["weights"]
                self.freeze = digest(encode([frozen.key, pick["lag"], self.frozen]))
                choices = (pick["lag"],)
            else:
                choices = frozen.candidates
            for lag in choices:
                job = Job(
                    m.key,
                    frozen.number,
                    self.freeze or frozen.key,
                    lag,
                    "holdout" if final else "candidate",
                    experiment(m.plan, lag, frozen=self.frozen),
                )
                rows = batches.pop(job, [])
                receipts = [a.last.result for a in rows if a.state == "accepted"]
                saved = {a.checkpoint for a in rows if a.checkpoint}
                keys = set(receipts)
                if len(keys | saved) > 1:
                    self.conflicts += 1
                    self.stop("review", "conflict")
                    return
                if not receipts:
                    self.pending.append(job)
                    if saved:
                        self.checkpoints[job.batch] = next(iter(saved))
                    continue
                self.duplicates += len(receipts) - 1
                key = receipts[0]
                result = result_for(ex, m, job, key)
                if final:
                    self.final = result
                    self.final_key = key
                else:
                    self.results[lag] = result
                    self.evidence[lag] = key
            if final or self.pending:
                break
        if batches:
            self.conflicts = len(batches)
            self.stop("review", "divergence")
        elif self.final is not None:
            if (
                isinstance(m.plan, EvidencePlan)
                and not self.final["out_of_sample"]["evaluated"]
            ):
                self.stop("blocked", "no_score")
            else:
                self.stop("complete", "none")
        elif d.state == "paused":
            self.stop("paused", "paused")
        elif self.now >= r.expires_at:
            self.stop("expired", "expired")
        elif r.budget == "exclusive":
            self.stop("blocked", "ownership")
        elif len(self.attempts) >= d.limit and not self.active:
            self.stop("blocked", "budget")
        elif self.attempts:
            self.stop("running", "lease" if not self.free else "none")

    @classmethod
    def read(cls, ex: Exchange, m: Release, now: int) -> "View":
        view = cls(m, ex.directive(m.request, require_settled=True), now)
        try:
            view.project(ex)
        except EngineChanged:
            raise
        except (
            ValueError,
            TypeError,
            KeyError,
            IndexError,
            ArithmeticError,
            AttributeError,
            RecursionError,
        ):
            view.conflicts += 1
            view.stop("review", "conflict")
        return view
