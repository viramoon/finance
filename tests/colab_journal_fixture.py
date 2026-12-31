"""Create pre-cutover synthetic journals. Production only drains these tasks.

The original lifecycle assertions continue to exercise the actual machine,
archive, lease, receipt and release code with an offline, simulated Drive.
"""

from concurrent.futures import Future, ThreadPoolExecutor
from threading import Event
from copy import copy
from datetime import date
import secrets
from time import time_ns

from fertile_finance.data_layer.history_partitions import canonical
from fertile_finance.data_layer.ingest_minutes import session_for, reference_session
from fertile_finance.data_layer.research_bars import Need, SyncPending
from fertile_finance.data_layer.task_demands import (
    SECOND,
    Blocked,
    Demand,
    cleanup,
    healthy,
    option_bounds,
)
from fertile_finance.runtime.research.drive_colab import (
    Controller,
    clock,
    INPUT_ERRORS,
    TRANSIENT,
)
from fertile_finance.runtime.research.machine import idle
from fertile_finance.runtime.research.task_ledger import TERMINAL
from fertile_finance.runtime.research.task_package import (
    MAX_MANIFEST,
    MAX_PAYLOAD,
    Task,
    digest,
    parse,
    validate_payload,
)
from fertile_finance.runtime.research.task_storage import MANIFEST


class BeforeCutover(Controller):
    """Offline fixture for historical task and crash-recovery tests."""

    def __init__(self, *args):
        super().__init__(*args)
        if any(
            getattr(folder, "folder_id", None) != "synthetic_output"
            for folder in (self.inbox, self.outbox)
        ):
            raise AssertionError("offline fixtures only")
        self.cancel = Event()
        self.executor = ThreadPoolExecutor(max_workers=1)
        self.future: Future | None = None

    def reap(self, *, closing=False):
        active = self.ledger.active()
        if not active:
            super().reap()
            return
        key = active["task"]
        raw = self.ledger.db.execute(
            "SELECT manifest FROM tasks WHERE manifest_sha256=?", (key,)
        ).fetchone()[0]
        task = parse(raw, key)
        reason = self.ledger.outcome(key)
        if self.future is not None:
            if closing or self.stop.is_set():
                self.cancel.set()
            if not self.future.done():
                try:
                    if self._cancelled(task):
                        self.cancel.set()
                except TRANSIENT + INPUT_ERRORS:
                    pass
                return
            try:
                self.future.result()
            except TimeoutError:
                reason = "timeout"
            except InterruptedError:
                reason = "cancelled"
            except Exception:
                reason = "failed"
            if reason in ("timeout", "cancelled", "failed"):
                self.ledger.remember_outcome(task, reason)
            self.future = None
        super().reap()

    def close(self):
        if self.stop.is_set():
            self.cancel.set()
        self.executor.shutdown(wait=True)
        self.reap(closing=True)
        self.flush()

    def discover(self):
        for name in self.inbox.manifests():
            if self.stop.is_set():
                break
            match = MANIFEST.fullmatch(name)
            if not match or self.ledger.known(match[1]):
                continue
            try:
                raw = self.inbox.get(name, MAX_MANIFEST)
                if raw is not None:
                    self.ledger.discover(parse(raw, match[1]), raw, clock())
            except INPUT_ERRORS:
                self.ledger.reject(match[1])
            except TRANSIENT:
                continue

    def _payload(self, task):
        raw = self.inbox.get(task.manifest["payload_sha256"] + ".zip", MAX_PAYLOAD)
        if raw is None:
            raise SyncPending
        validate_payload(task, raw)
        return raw

    def _part(self, task, record, request):
        need = Need(
            record["source"],
            record["symbol"],
            date.fromisoformat(record["day"]),
            task.manifest["frequency"],
            task.dataset,
        )
        sources = self.pool.sources
        now = clock()
        phase = record["state"]
        try:
            # A different publisher may have filled the pool, or a restored
            # staging ledger may be missing our interest. Periodically
            # reconcile those cases without resetting the provider lease.
            if (
                phase == "queued"
                and 0 <= now - record["probed"] < 300
                and not sources.ready_locally(need)
            ):
                self.ledger.touch(task, need, now)
                return "none"
            verified = self.pool.lookup(need)
            if not verified:
                now_ns = time_ns()
                if not healthy(
                    self.health, need.source, now_ns // SECOND, require_source=False
                ):
                    self.ledger.save(task, need, phase, now)
                    return "resources"
                due = (
                    reference_session(need.day, need.symbol)
                    if need.source == "ibkr"
                    else session_for(need.day)
                ).closes
                if need.source == "thetadata" and sources.options:
                    due = max(
                        due, option_bounds(sources.options, need.day, need.symbol)[2]
                    )
                if now_ns < due:
                    self.ledger.save(task, need, "todo", now)
                    return "unreported"
                # Inactive providers are not needed to read real local or
                # archived rows. Only a verified miss needs a live collector.
                online = healthy(self.health, need.source, clock())
                evidence = sources.resolve(need, request if online else None, now_ns)
                if evidence is None:
                    if not online:
                        self.ledger.save(task, need, phase, now)
                        return "resources"
                    self.ledger.save(task, need, "queued", now)
                    return "none"
                self.ledger.save(task, need, "sync", now)
                verified = self.pool.publish(need, evidence)
            if phase in ("queued", "sync"):
                # Cleanup is also journaled on terminal transition. A busy
                # writer cannot make an authenticated cloud object missing.
                try:
                    cleanup(
                        sources.base, task.sha, need.source, need.symbol, str(need.day)
                    )
                except TRANSIENT:
                    pass
            self.ledger.save(task, need, "verified", clock(), evidence=verified)
        except Blocked as error:
            reason = str(error)
            self.ledger.save(
                task, need, "excluded" if task.partial else "failed", now, cause=reason
            )
            if not task.partial:
                self.ledger.finish(task, "BLOCKED", reason, now)
            else:
                cleanup(sources.base, task.sha, need.source, need.symbol)
            return "partial_symbols"
        except SyncPending:
            self.ledger.save(task, need, "sync", now)
            return "offline"
        except TRANSIENT:
            self.ledger.save(task, need, phase, now)
            return "offline"
        return "none"

    def advance(self, task: Task, row):
        now = clock()
        if now >= task.expires:
            self.ledger.finish(task, "BLOCKED", "expired", now)
            return
        if self._cancelled(task):
            self.ledger.finish(task, "CANCELLED", "cancelled", now)
            return
        if row["state"] == "DISCOVERED":
            self._payload(task)
            self.ledger.start_check(task, now, legacy=self.pool.sources.legacy)
        if row["state"] != "READY_FOR_COLAB":
            request = Demand(task.sha, task.priority, row["created_ms"])
            excluded = {
                (item["source"], item["symbol"])
                for item in self.ledger.excluded(task.sha)
            }
            reason = "none"
            for part in self.ledger.pending(task.sha, 8):
                if self.stop.is_set() or clock() >= task.expires:
                    break
                key = part["source"], part["symbol"]
                if key in excluded:
                    continue
                outcome = self._part(task, part, request)
                if self.ledger.status(task.sha)["state"] in TERMINAL:
                    return
                if outcome == "partial_symbols":
                    excluded.add(key)
                if outcome != "none":
                    reason = outcome
            self.ledger.progress(task, clock(), reason)
            current = self.ledger.status(task.sha)
            if (
                current["state"] != "SYNCING_CLOUD"
                or current["required"] != current["verified"]
            ):
                return
            self.ledger.move(
                task,
                "READY_FOR_COLAB",
                clock(),
                "partial_symbols" if current["excluded"] else "none",
            )
        if not self.ledger.active() and not self.stop.is_set():
            self.launch(task)

    def launch(self, task):
        # A foreign or pre-existing claim can never be interpreted as a retry.
        for prefix in ("claim", "result", "receipt"):
            if self.outbox.get(f"{prefix}-{task.sha}.json", 32 * 1024**2) is not None:
                self.ledger.finish(task, "CONFLICT", "conflict", clock())
                return
        payload = self._payload(task)
        files = self.ledger.files(task.sha)
        if not files or len(files) != self.ledger.status(task.sha)["required"]:
            raise ValueError("incomplete input set")
        # Re-resolve every ID at the dispatch boundary, including partitions
        # verified on earlier polls. The VM also checks each pinned digest.
        for record in files:
            if self.stop.is_set() or clock() >= task.expires:
                return
            need = Need(
                record["source"],
                record["symbol"],
                date.fromisoformat(record["day"]),
                task.manifest["frequency"],
                task.dataset,
            )
            current = self.pool.lookup(need)
            if not current:
                if not healthy(self.health, need.source, clock(), require_source=False):
                    raise SyncPending
                evidence = self.pool.sources.resolve(need, None, time_ns())
                if evidence is None:
                    raise SyncPending
                current = self.pool.publish(need, evidence)
            if current["sha256"] != record["sha256"]:
                raise ValueError("input changed after verification")
            record.update(current)
        parts = canonical(files)
        desc = self.outbox.store_file("inputs-" + digest(parts) + ".json", parts)
        idle(self.machine.local, self.machine.account)
        if self._cancelled(task) or self.stop.is_set() or clock() >= task.expires:
            return
        name = "research-" + secrets.token_hex(12)
        claim = canonical(
            dict(
                schema="colab-claim.v1",
                manifest_sha256=task.sha,
                nonce=secrets.token_hex(32),
                inputs_sha256=digest(parts),
            )
        )
        excluded = self.ledger.excluded(task.sha)
        skip = {(item["source"], item["symbol"]) for item in excluded}
        info = dict(
            schema="colab-resolved.v1",
            task_id=task.task_id,
            manifest_sha256=task.sha,
            claim_sha256=digest(claim),
            symbols=[
                s
                for s in task.symbols
                if ("ibkr", s) not in skip and ("databento", s) not in skip
            ],
            option_roots=[s for s in task.options if ("thetadata", s) not in skip],
            excluded=excluded,
            colab=task.colab,
            frequency=task.manifest["frequency"],
            start_date=task.manifest["start_date"],
            end_date=task.manifest["end_date"],
            inputs=dict(id=desc.id, size=len(parts), sha256=digest(parts)),
            outbox=self.outbox.folder_id,
            deadline=min(task.expires, clock() + task.colab["timeout_seconds"]),
        )
        manifest = canonical(info)
        self.ledger.claim(task, name, claim, clock())
        # No command that can allocate executes until both ownership records
        # exist. A failed or ambiguous put leaves the local attempt consumed.
        if self.outbox.put(f"claim-{task.sha}.json", claim) != claim:
            raise RuntimeError("unconfirmed claim")
        self.cancel.clear()
        if self.stop.is_set():
            return

        def verify_result(deadline):
            # Never access the journal from the worker. Use an independent
            # deadline for the remote confirmation so a slow Drive cannot
            # hold the instance beyond its execution budget.
            remote = copy(self.outbox)
            remote.deadline = deadline
            if not self._result(dict(task=task.sha, claim=claim), remote):
                raise RuntimeError("unconfirmed result")

        self.future = self.executor.submit(
            self.machine.run, task, name, manifest, payload, self.cancel, verify_result
        )

    def poll(self):
        self.reap()
        self.flush()
        if self.stop.is_set():
            return
        self.discover()
        for row in self.ledger.tasks():
            if self.stop.is_set():
                break
            task = parse(row["manifest"], row["manifest_sha256"])
            try:
                self.advance(task, row)
            except TRANSIENT:
                state = self.ledger.status(task.sha)["state"]
                if state not in TERMINAL:
                    self.ledger.move(task, state, clock(), "offline")
            except INPUT_ERRORS:
                state = self.ledger.status(task.sha)["state"]
                if state not in TERMINAL and state != "RUNNING_COLAB":
                    self.ledger.finish(task, "BLOCKED", "invalid", clock())
            self.reap()
        self.flush()
