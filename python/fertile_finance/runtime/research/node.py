"""Pull one eligible study batch from a dedicated exchange, without a dispatcher."""

from dataclasses import asdict
from importlib import import_module
from importlib.metadata import PackageNotFoundError, version
from functools import lru_cache
from pathlib import Path
import os
import secrets
import resource
import subprocess
import sys
from tempfile import TemporaryDirectory, TemporaryFile
import time

from ...core.research_plan import MAX_PART, MAX_RECORD, decode, digest, encode, verify
from ...core.study_request import example
from ...core.study_evidence import EvidencePlan, EvidenceRequest, experiment
from .events import Event, Job, View, evaluate_trial, result_for
from .disclosure import exposure
from .exchange import (
    Conflict,
    Exchange,
    Release,
    check_grant,
    engine,
    private_json,
    put,
)
from .execution_trace import Trace
from .ledger import Ledger
from .package import DAILY_ENTRY, EVENT_ENTRY, EngineChanged, checked_source
from .publish import prepare, synthetic
from .resources import Monitor, compatible, rank
from .storage import Local, read_file


def _cpu_ms():
    parent = resource.getrusage(resource.RUSAGE_SELF)
    children = resource.getrusage(resource.RUSAGE_CHILDREN)
    return int(
        1000
        * (parent.ru_utime + parent.ru_stime + children.ru_utime + children.ru_stime)
    )


class YieldWork(RuntimeError):
    """No new work. The current attempt can be retried at a safe boundary."""


def _isolated(
    root: Path,
    m: Release,
    development: bytes,
    holdout: bytes | None,
    lag: int,
    frozen: list[str] | None,
    device: str,
    deadline: float,
    check,
    event_source: Local | None = None,
) -> dict:
    # A fixed local bootstrap and the previously allowlisted v1 worker package.
    # Neither site packages (CPU) nor controller credentials are inherited.
    with TemporaryDirectory(dir=root) as folder:
        tmp = Path(folder)
        request = encode({"lag": lag, "frozen": frozen, "device": device})
        (tmp / "task").write_bytes(request)
        (tmp / "plan").write_bytes(encode(asdict(m.plan)))
        (tmp / "runner.pyz").write_bytes(m.checked_worker())
        (tmp / "study").write_bytes(verify(development, m.plan.study))
        if holdout is not None:
            (tmp / "holdout").write_bytes(verify(holdout, m.plan.holdout))
        entry = DAILY_ENTRY
        if isinstance(m.plan, EvidencePlan):
            if event_source is None or device != "cpu":
                raise ValueError("Unavailable event partition")
            from .event_inputs import stage_slices

            entry = EVENT_ENTRY
            stage_slices(
                m.plan,
                holdout if holdout is not None else development,
                event_source,
                tmp,
                final=holdout is not None,
                check=check,
            )
        (tmp / "run.py").write_bytes(checked_source(entry))
        args = [sys.executable, "-I", "-B"]
        env = {}
        if device == "cpu":
            args.append("-S")
        elif device == "gpu":
            env = {
                k: os.environ[k]
                for k in (
                    "CUDA_VISIBLE_DEVICES",
                    "CUDA_DEVICE_ORDER",
                    "NVIDIA_VISIBLE_DEVICES",
                )
                if k in os.environ
            }
        else:
            raise ValueError("Unsupported execution class")
        args.extend(["run.py", m.plan.key, digest(request)])
        check()
        with subprocess.Popen(
            args,
            cwd=tmp,
            env=env,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.DEVNULL,
            stderr=subprocess.DEVNULL,
        ) as child:
            try:
                while child.poll() is None:
                    left = deadline - time.monotonic()
                    if left <= 0:
                        raise TimeoutError("Worker execution limit reached")
                    try:
                        child.wait(timeout=min(1, left))
                    except subprocess.TimeoutExpired:
                        check()
                if child.returncode == 65 and isinstance(m.plan, EvidencePlan):
                    from ...domain.event_returns import UnresolvedMean

                    raise UnresolvedMean("Unresolved event return mean")
                if child.returncode:
                    raise RuntimeError("Isolated computation failed")
                check()
            finally:
                if child.poll() is None:
                    child.terminate()
                    try:
                        child.wait(timeout=1)
                    except subprocess.TimeoutExpired:
                        child.kill()
                        child.wait()
        return decode(read_file(tmp / "result", MAX_RECORD))


def _environment() -> str:
    return digest(encode([list(sys.version_info[:3]), version("torch"), engine()]))


@lru_cache(maxsize=1)
def _reference() -> str:
    # The fixed synthetic probe has no plan ID, expiration or host-specific data
    # in its numerical result. A mere label is not a parity certificate.
    from ...data_layer.research_snapshot import panel

    r = example(int(time.time()) + 600)
    s = prepare(expires_at=r.expires_at)
    cpu = evaluate_trial(s.plan, *panel(s.plan, s.study), r.lookbacks[0], None)
    return digest(encode(cpu))


def qualify(state: Local, manifest: Release, study: bytes) -> dict:
    """Local, explicit GPU probe on synthetic data, always with a CPU comparison."""
    if manifest.request.snapshot != "synthetic" or manifest.engine != engine():
        raise PermissionError("Use a local synthetic qualification")
    from ...data_layer.research_snapshot import panel
    from .publish import authorize

    authorize(manifest.plan, None)
    lag = manifest.request.lookbacks[0]
    cpu = evaluate_trial(manifest.plan, *panel(manifest.plan, study), lag, None)
    gpu = _isolated(
        state.root,
        manifest,
        study,
        None,
        lag,
        None,
        "gpu",
        time.monotonic() + 120,
        lambda: None,
    )
    if encode(cpu) != encode(gpu) or digest(encode(cpu)) != _reference():
        raise Conflict("Accelerator result differs from CPU")
    evidence = {
        "engine": engine(),
        "parity": "exact",
        "environment": _environment(),
        "verified": int(time.time()),
        "result": digest(encode(cpu)),
    }
    return evidence


class Node:
    def __init__(
        self,
        ex: Exchange,
        monitor: Monitor,
        *,
        grant: Path | None = None,
        final_source: Local | None = None,
        proof: Path | None = None,
        only: str | None = None,
        phase: str | None = None,
    ):
        if monitor.isolated and not isinstance(ex.inputs, Local):
            raise PermissionError("Fixture admission forbidden on Drive")
        if phase not in (None, "candidate", "holdout") or (
            phase and (not only or (phase == "holdout") != (final_source is not None))
        ):
            raise PermissionError("Invalid scoped worker role")
        self.only = only
        self.phase = phase
        self.session = secrets.token_hex(16)
        self.ex = ex
        self.monitor = monitor
        self.grant = grant
        self.final_source = final_source
        self.ledger = Ledger(ex, grant, monitor)
        self._claimed: tuple[str, Trace] | None = None
        self.proof = proof
        self.announced = {}
        self.skips: dict[str, str] = {}

    def close(self):
        self.ledger.close()

    def authorize(self, m: Release, purpose="research"):
        if self.monitor.isolated and m.request.snapshot != "synthetic":
            raise PermissionError("Fixture-only worker")
        check_grant(self.ex, m.request, self.grant, purpose)

    def device(self, m: Release) -> str | None:
        r = m.request
        if r.compute == "gpu_only" or r.compute == "prefer_gpu":
            if self.proof is None:
                return None
            try:
                proof = private_json(self.proof)
                runtime = _environment()
            except (OSError, PackageNotFoundError, RuntimeError, ValueError):
                return None
            if (
                set(proof) != {"engine", "parity", "verified", "result", "environment"}
                or proof["environment"] != runtime
                or proof["result"] != _reference()
                or proof["engine"] != engine()
                or proof["parity"] != "exact"
                or type(proof["verified"]) is not int
                or not 0 <= time.time() - proof["verified"] < 86400
            ):
                return None
            try:
                accelerated = (
                    self.monitor.policy.gpu_allowed
                    and import_module("torch").cuda.is_available()
                )
            except (ImportError, OSError, RuntimeError):
                return None
            if accelerated:
                self.authorize(m, "gpu")
            return compatible(r, cached=False, accelerated=accelerated, parity=True)
        cached = self.ledger.input_cached(m)
        return compatible(r, cached=cached, accelerated=False, parity=False)

    def announce(self, m: Release, device: str, state: str):
        now = int(time.time())
        key = (m.key, device, state)
        if self.announced.get(key, 0) + 120 > now:
            return
        raw = encode(
            {
                "release": m.key,
                "session": self.session,
                "capability": device,
                "availability": state,
                "at": now,
            }
        )
        try:
            with self.ex.authorized(m.request, self.grant, "research"):
                put(
                    self.ex.outputs,
                    f"v2-session-{m.request.key}-{digest(raw)}.json",
                    raw,
                )
            self.announced[key] = now
        except (ValueError, OSError, RuntimeError):
            # Presence is not a prerequisite for a lease.
            pass

    def select(self, *, skip: set[str] | None = None) -> tuple[View, Job, str] | None:
        if not skip:
            self.skips = {}
        now = int(time.time())
        offers = []
        for rkey, m in self.ex.manifests(isolate=True).items():
            if self.only is not None and self.only != rkey:
                continue
            if skip and rkey in skip:
                continue
            r = m.request
            try:
                self.authorize(m)
                try:
                    m.checked_worker()
                except Conflict:
                    self.skips[rkey] = "incompatible"
                    continue
                if not self.ledger.flush(m, now):
                    self.skips[rkey] = "offline"
                    continue
                with self.ex.authorized(r, self.grant, "research"):
                    view = View.read(self.ex, m, int(time.time()))
                if self.phase and view.free and view.free[0].phase != self.phase:
                    self.skips[rkey] = view.free[0].phase
                    continue
                if not view.free or len(view.attempts) >= view.directive.limit:
                    self.skips[rkey] = view.status
                    continue
                if self.ledger.count(rkey) >= self.monitor.policy.attempts:
                    self.skips[rkey] = "budget"
                    continue
                if view.frozen is not None and r.snapshot != "synthetic":
                    if self.final_source is None:
                        self.skips[rkey] = "holdout"
                        continue
                    self.authorize(m, "holdout")
                device = self.device(m)
                if device is None:
                    self.skips[rkey] = "incompatible"
                    self.announce(m, "cpu", "incompatible")
                    continue
                if not self.ledger.fits(m, device, self.monitor.policy):
                    self.skips[rkey] = "budget"
                    continue
                decision = self.monitor.check(device == "gpu")
                if decision.action != "accept":
                    self.skips[rkey] = decision.reason
                    self.announce(m, device, "protected")
                    continue
                cached = self.ledger.input_cached(m)
                order = rank(
                    view.directive.priority,
                    self.ledger.age(rkey, now),
                    cached,
                    r.train + r.validation,
                    rkey,
                )
                offers.append((order, view, view.free[0], device))
            except EngineChanged:
                self.skips[rkey] = "restart_required"
            except PermissionError:
                self.skips[rkey] = "permission"
            except (ValueError, TypeError, KeyError, IndexError):
                self.skips[rkey] = "conflict"
        if not offers:
            return None
        _, view, job, device = min(offers, key=lambda x: x[0])
        return view, job, device

    def _check_claim_storage(self, *, probe: bool = False) -> None:
        """A new claim requires new witnesses even when all inputs are cached."""
        root = self.ex.cache.root
        try:
            if not root.stat().st_mode & 0o200 or not os.access(root, os.W_OK):
                raise PermissionError
            if probe:
                # Only test a selected job, never idle polling or read-only
                # reconciliation. An anonymous file cannot become a witness.
                with TemporaryFile(dir=root) as file:
                    file.write(b"1")
                    file.flush()
                    os.fsync(file.fileno())
        except OSError:
            raise PermissionError("Worker witness storage unavailable") from None

    def claim(self, view: View, job: Job, device: str) -> Event:
        trace = Trace()
        m = view.manifest
        r = m.request
        if (self.only and r.key != self.only) or (
            self.phase and self.phase != job.phase
        ):
            raise PermissionError("Outside worker scope")
        self.authorize(m)
        purposes = ["research"]
        if job.phase == "holdout":
            purposes.append("holdout")
        if device == "gpu":
            purposes.append("gpu")
        m.checked_worker()
        now = int(time.time())
        with self.ex.authorized(r, self.grant, *purposes):
            new = View.read(self.ex, m, now)
            if (
                new.directive != view.directive
                or job not in new.free
                or len(new.attempts) >= new.directive.limit
                or not self.ledger.fits(m, device, self.monitor.policy)
                or self.monitor.check(device == "gpu").action != "accept"
                or self.device(m) != device
            ):
                raise YieldWork("Admission changed")
            self._check_claim_storage()
        # Check the input first. A missing or corrupt dependency costs no attempt.
        trace.begin("local_prepare")
        study = self.ledger.load(m, self.monitor.policy)
        trace.transfer = self.ledger.last_transfer
        if isinstance(m.plan, EvidencePlan) and job.phase == "candidate":
            self.ledger.stage_room(m.plan, study, self.monitor.policy, final=False)
        # Complete local preparation, including the potentially slow fsync,
        # before the last control read. Recheck all selected purposes on exit.
        self._check_claim_storage(probe=True)
        trace.begin("data_check")
        with self.ex.authorized(r, self.grant, *purposes):
            if self.ex.directive(r, require_settled=True) != new.directive:
                raise YieldWork("Admission changed during input transfer")
            self._check_claim_storage()
            m.checked_worker()
            if self.monitor.check(device == "gpu").action != "accept":
                raise YieldWork("Admission changed during input transfer")
        now = int(time.time())
        if now >= r.expires_at:
            raise PermissionError("Expired study")
        lease = min(self.monitor.policy.attempt_seconds, m.plan.attempt_seconds)
        event = Event.claim(
            job, self.session, view.directive.revision, now, lease, device
        )
        trace.begin("claim")
        self.ledger.event(r.key, event)
        if not self.ledger.flush(m, int(time.time())):
            raise YieldWork("Offline before claim confirmation")
        self.announce(m, device, "busy")
        trace.begin(None)
        self._claimed = (event.attempt, trace)
        return event

    def reveal(
        self, view: View, study: bytes, check, *, attempt: str | None = None
    ) -> bytes:
        """Freeze and witness the winning set before opening any final input."""
        m = view.manifest
        p = m.plan
        self.authorize(m, "holdout")
        if not view.frozen or not view.freeze or len(view.results) != m.request.trials:
            raise Conflict("Winner is not frozen")
        # Worker-supplied scores alone cannot unlock a holdout.
        if isinstance(p, EvidencePlan):
            from ...domain.event_trial import evaluate_events
            from .event_inputs import generated_holdout

            frame = None
        else:
            from ...data_layer.research_snapshot import panel

            frame = panel(p, study)
        for lag, row in sorted(view.results.items()):
            check()
            if self.ex.directive(m.request, require_settled=True) != view.directive:
                raise YieldWork("Final control changed")
            if isinstance(p, EvidencePlan):
                expected = evaluate_events(
                    p, study, self.ex.state.require, lag, None, check=check
                )
            else:
                assert frame is not None
                expected = evaluate_trial(p, *frame, lag, None)
            if encode(expected) != encode(row):
                raise Conflict("Cannot reproduce candidate")
        check()
        if m.request.snapshot != "synthetic" and self.final_source is None:
            raise PermissionError("Separate holdout source required")
        if attempt is None:
            raise Conflict("Final lease required")
        view.reconfirm(self.ex, attempt=attempt)
        check()
        m.checked_worker()
        exposure(self.ex, m, view.freeze, self.grant, reserve=self.ledger.db)
        view.reconfirm(self.ex, attempt=attempt)
        check()
        self.authorize(m, "holdout")
        m.checked_worker()
        if isinstance(p, EvidencePlan):
            if not isinstance(m.request, EvidenceRequest):
                raise Conflict("Incompatible evidence request")
            if m.request.snapshot == "synthetic":
                return generated_holdout(m.request, p, self.ex.state)
            if self.final_source is None:
                raise PermissionError("Missing event holdout")
            return verify(self.final_source.require(f"part-{p.holdout}.bin"), p.holdout)
        if m.request.snapshot == "synthetic":
            return verify(
                encode(synthetic(p.seed)[m.request.train + m.request.validation :]),
                p.holdout,
            )
        if self.final_source is None:
            raise PermissionError(
                "Only the authorized local evaluator may open the final partition"
            )
        # Real holdout bytes stay in the separately protected publisher vault.
        return verify(
            self.final_source.require(f"part-{p.holdout}.bin", MAX_PART), p.holdout
        )

    def execute(self, m: Release, claim: Event) -> str:
        start = time.monotonic()
        cpu = _cpu_ms()
        trace = (
            self._claimed[1]
            if self._claimed and self._claimed[0] == claim.attempt
            else Trace(current=None)
        )
        self._claimed = None
        try:
            with self.ex.authorized(m.request, self.grant, "research"):
                return self._execute(m, claim, trace)
        except PermissionError:
            trace.reason = "permission"
            return "denied"
        finally:
            self.ledger.account(
                claim.attempt,
                max(0, _cpu_ms() - cpu),
                int(1000 * (time.monotonic() - start)) if claim.device == "gpu" else 0,
            )

            trace.save(self.ex.state, m, claim)

    def _execute(self, m: Release, claim: Event, trace: Trace) -> str:
        r = m.request
        key = r.key
        job = claim.job
        t0 = time.monotonic()
        deadline = t0 + min(m.plan.attempt_seconds, self.monitor.policy.attempt_seconds)
        event = claim
        device = event.device
        last_health = t0

        def elapsed():
            return int((time.monotonic() - t0) * 1000)

        def step(kind, *, result="", cached=False):
            nonlocal event
            now = int(time.time())
            event = event.step(
                kind, now, result=result, elapsed_ms=elapsed(), cached=cached
            )
            self.ledger.event(key, event)
            if not self.ledger.flush(m, now):
                raise YieldWork("Awaiting replication")

        def check(*, force=False, local_only=False):
            nonlocal last_health
            self.authorize(m)
            if device == "gpu":
                self.authorize(m, "gpu")
            if job.phase == "holdout":
                self.authorize(m, "holdout")
            now = int(time.time())
            if (
                time.monotonic() >= deadline
                or now < claim.at
                or now >= self.ledger.deadline(event)
            ):
                raise TimeoutError("Lease or local limit expired")
            if self.monitor.check(device == "gpu").action in (
                "terminate",
                "checkpoint",
                "wait",
            ):
                raise YieldWork("Yield to protected activity")
            renew = now - event.at >= max(1, event.lease // 3) and event.kind in (
                "claimed",
                "renewed",
            )
            if local_only:
                return
            if force or renew or time.monotonic() - last_health >= 5:
                try:
                    d = self.ex.directive(r, require_settled=True)
                except (RuntimeError, OSError) as err:
                    # Only finish already granted work within the unrenewed lease.
                    if force or isinstance(err, PermissionError):
                        raise
                    return
                if d.state != "active" or d.revision != event.revision:
                    raise YieldWork("Directive changed")
                # The preceding remote lookup may outlive the business signal.
                check(local_only=True)
                last_health = time.monotonic()
            if renew:
                step("renewed")

        try:
            trace.begin("data_check")
            view = View.read(self.ex, m, int(time.time()))
            att = view.attempts.get(claim.attempt)
            if (
                not att
                or att.last != claim
                or claim.session != self.session
                or view.status not in ("queued", "running")
                or job not in view.pending
                or r.budget == "exclusive"
                or self.device(m) != device
            ):
                raise YieldWork("Stale claim")
            # Concurrent claims can be observed in either order. Tie-breaking
            # reduces waste, correctness comes from content-based acceptance.
            others = sorted(a.first.attempt for a in view.active if a.first.job == job)
            if not others or others[0] != claim.attempt:
                trace.reason = "concurrent"
                raise YieldWork("Concurrent work observed")
            check(force=True)
            trace.begin("local_prepare")
            study = m.load_input(self.ex, self.grant)
            holdout = (
                self.reveal(view, study, check, attempt=claim.attempt)
                if job.phase == "holdout"
                else None
            )
            check(force=True)
            if isinstance(m.plan, EvidencePlan) and holdout is not None:
                self.ledger.stage_room(m.plan, holdout, self.monitor.policy, final=True)
            event_source = (
                self.ex.state
                if holdout is None or r.snapshot == "synthetic"
                else self.final_source
            )
            m.checked_worker()
            trace.begin("compute")
            cached_name = f"verified-{job.experiment}.json"
            cache = self.ex.state.get(cached_name)
            cached = False
            if job.phase == "candidate" and cache:
                candidate = decode(cache)
                cached = True
            elif job.batch in view.checkpoints:
                candidate = result_for(self.ex, m, job, view.checkpoints[job.batch])
                cached = True
            else:
                candidate = _isolated(
                    self.ex.state.root,
                    m,
                    study,
                    holdout,
                    job.lag,
                    view.frozen,
                    device,
                    deadline,
                    check,
                    event_source,
                )
                trace.released = True
            check(local_only=True)
            if experiment(m.plan, job.lag, frozen=view.frozen) != job.experiment:
                raise Conflict("Stale dependency key")
            if isinstance(m.plan, EvidencePlan):
                if event_source is None:
                    raise PermissionError("Missing event storage")
                from ...domain.event_trial import evaluate_events

                cpu = evaluate_events(
                    m.plan,
                    holdout if holdout is not None else study,
                    event_source.require,
                    job.lag,
                    view.frozen,
                    check=lambda: check(local_only=True),
                )
            else:
                from ...data_layer.research_snapshot import panel

                cpu = evaluate_trial(
                    m.plan, *panel(m.plan, study, holdout), job.lag, view.frozen
                )
            trace.begin("result")
            if encode(cpu) != encode(candidate):
                raise Conflict("Independent CPU replay mismatch")
            check(local_only=True)
            m.checked_worker()
            if job.phase == "candidate":
                self.ex.state.put(cached_name, encode(cpu))
            raw = encode({"experiment": job.experiment, "result": cpu})
            receipt = digest(raw)
            self.ledger.enqueue(
                key,
                f"v2-result-{receipt}.json",
                raw,
                purpose="holdout" if job.phase == "holdout" else "research",
            )
            trace.begin("return")
            step("checkpoint", result=receipt, cached=cached)
            check(force=True)
            if encode(result_for(self.ex, m, job, receipt)) != encode(cpu):
                raise Conflict("Result readback failed")
            check(local_only=True)
            step("completed", result=receipt, cached=cached)
            check(force=True)
            m.checked_worker()
            step("accepted", result=receipt, cached=cached)
            after = View.read(self.ex, m, int(time.time()))
            if (
                after.status in ("review", "cancelled")
                or after.attempts[claim.attempt].state != "accepted"
            ):
                trace.reason = "review"
                return "review"
            self.announce(m, device, "ready")
            return "accepted"
        except (ValueError, TypeError, KeyError, RuntimeError, OSError) as error:
            if isinstance(error, EngineChanged):
                self.skips[key] = "restart_required"
            elif isinstance(m.plan, EvidencePlan):
                from ...domain.event_returns import UnresolvedMean

                if isinstance(error, UnresolvedMean):
                    self.skips[key] = "unresolved_mean"
            kind = (
                "expired"
                if isinstance(error, TimeoutError)
                else "yielded"
                if isinstance(error, YieldWork)
                else "failed"
            )
            if trace.reason is None:
                trace.reason = (
                    "permission"
                    if isinstance(error, PermissionError)
                    else "timeout"
                    if isinstance(error, TimeoutError)
                    else "engine_changed"
                    if isinstance(error, EngineChanged)
                    else "yielded"
                    if isinstance(error, YieldWork)
                    else "io"
                    if isinstance(error, OSError)
                    else "failed"
                )
            if event.kind not in ("accepted", "failed", "expired", "yielded"):
                if event.kind == "completed" and kind == "yielded":
                    kind = "expired"
                try:
                    step(kind)
                except (ValueError, RuntimeError, OSError):
                    return "pending"
            return "pending" if self.ledger.pending(key) else kind

    def once(self) -> str:
        skipped: set[str] = set()
        while True:
            choice = self.select(skip=skipped)
            if choice is None:
                return "idle"
            view, job, device = choice
            try:
                claim = self.claim(view, job, device)
            except YieldWork:
                return "yielded"
            except EngineChanged:
                self.skips[view.manifest.request.key] = "restart_required"
                skipped.add(view.manifest.request.key)
                continue
            except (ValueError, PermissionError) as err:
                key = view.manifest.request.key
                self.skips[key] = (
                    "permission" if isinstance(err, PermissionError) else "input"
                )
                skipped.add(key)
                continue
            return self.execute(view.manifest, claim)
