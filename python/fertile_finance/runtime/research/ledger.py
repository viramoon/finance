"""Local, durable charges and outbox. One writer under the existing Local lock."""

from collections.abc import Iterator
from contextlib import closing, contextmanager
from dataclasses import asdict
import os
from pathlib import Path
import sqlite3
import stat
import time

from ...core.research_plan import MAX_PART, MAX_RECORD, decode, digest, encode, verify
from ...core.study_evidence import EvidencePlan
from .events import Event
from .package import worker_package
from .resources import Monitor, Policy
from .storage import Local
from .exchange import (
    Conflict,
    Exchange,
    MissingInput,
    Release,
    access,
    check_grant,
    put,
)


def _check_files(path: Path, *, optional=False) -> bool:
    present = False
    for suffix in ("", "-wal", "-shm", "-journal"):
        file = path.with_name(path.name + suffix)
        try:
            meta = file.lstat()
        except FileNotFoundError:
            if not suffix and not optional:
                raise
            continue
        if suffix and not present:
            raise ValueError("Ledger sidecar without database")
        if (
            not stat.S_ISREG(meta.st_mode)
            or meta.st_nlink != 1
            or meta.st_uid != os.getuid()
        ):
            raise ValueError("Unsafe ledger path")
        present = True
    return present


@contextmanager
def charges_snapshot(state: Local) -> Iterator[sqlite3.Connection | None]:
    """Read committed WAL frames without checkpointing or recovering the ledger."""
    path = state.root / "charges.sqlite"
    if not _check_files(path, optional=True):
        yield None
        return
    with closing(
        sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=3)
    ) as db:
        db.execute("PRAGMA trusted_schema=OFF")
        db.execute("PRAGMA query_only=ON")
        # SELECT alone would release its snapshot after each completed query.
        db.execute("BEGIN")
        yield db


def protected_db(path: Path, *, existing=False) -> sqlite3.Connection:
    if not existing:
        try:
            fd = os.open(
                path, os.O_CREAT | os.O_EXCL | os.O_WRONLY | os.O_NOFOLLOW, 0o600
            )
        except FileExistsError:
            pass
        else:
            os.close(fd)
    _check_files(path)
    conn = sqlite3.connect(path.as_uri() + "?mode=rw", uri=True, timeout=3)
    conn.execute("PRAGMA trusted_schema=OFF")
    conn.execute("PRAGMA synchronous=FULL")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


def _reservation_proof(attempt, check_id, request, started, device, seconds) -> str:
    # Detect mismatched local rows. Only an independent seal can attest history.
    return digest(encode([attempt, check_id, request, started, device, seconds]))


def reservation_usage(
    db: sqlite3.Connection, *, require_all: bool = False
) -> tuple[int, int] | None:
    """Read CPU and GPU milliseconds in the caller's snapshot, or fail closed.

    Completed work from an older ledger may have measurements but no reservation.
    A sealed installation can require a reservation even for those rows.
    """
    rows = db.execute("""
        SELECT c.attempt,NULL,c.digest,c.started,c.device,c.cpu_ms,c.gpu_wall_ms,
               r.seconds,r.proof,r.check_id
        FROM charges c LEFT JOIN reservations r ON r.attempt=c.attempt
        UNION ALL
        SELECT NULL,c.id,c.request,c.started,'cpu',c.elapsed_ms,0,
               r.seconds,r.proof,r.attempt
        FROM checks c LEFT JOIN reservations r ON r.check_id=c.id
    """)
    cpu_total = gpu_total = matched = count = 0
    for row in rows:
        attempt, check_id, key, started, device = row[:5]
        cpu, gpu, seconds, proof, other = row[5:]
        count += 1
        if (
            (attempt is None) == (check_id is None)
            or (attempt is not None and not isinstance(attempt, str))
            or (check_id is not None and type(check_id) is not int)
            or not isinstance(key, str)
            or type(started) is not int
            or other is not None
            or device not in ("cpu", "gpu")
            or (device == "cpu" and gpu not in (None, 0))
            or any(type(v) is not int or v < 0 for v in (cpu, gpu) if v is not None)
        ):
            return None
        if seconds is None:
            if require_all or cpu is None or (device == "gpu" and gpu is None):
                return None
        else:
            if (
                type(seconds) is not int
                or not 5 <= seconds <= 1800
                or proof
                != _reservation_proof(attempt, check_id, key, started, device, seconds)
            ):
                return None
            matched += 1
        cpu_total += cpu if cpu is not None else seconds * 1000
        if device == "gpu":
            gpu_total += gpu if gpu is not None else seconds * 1000
    # Also reject orphans and duplicate matches in a damaged database.
    expected = db.execute("""
        SELECT (SELECT count(*) FROM charges) + (SELECT count(*) FROM checks),
               (SELECT count(*) FROM reservations)
    """).fetchone()
    if (count, matched) != tuple(expected):
        return None
    return cpu_total, gpu_total


class Ledger:
    def __init__(
        self, ex: Exchange, grant: Path | None, monitor: Monitor | None = None
    ):
        self.ex = ex
        self.grant = grant
        self.monitor = monitor
        self.last_transfer: tuple[int, int] | None = None
        self.db = protected_db(ex.state.root / "charges.sqlite")
        self.db.executescript("""
          CREATE TABLE IF NOT EXISTS outbox (
            id INTEGER PRIMARY KEY, digest TEXT NOT NULL, name TEXT NOT NULL,
            payload BLOB NOT NULL, hash TEXT NOT NULL, sent INTEGER NOT NULL DEFAULT 0,
            failures INTEGER NOT NULL DEFAULT 0, after INTEGER NOT NULL DEFAULT 0,
            purpose TEXT NOT NULL, UNIQUE(digest, name)
          );
          CREATE TABLE IF NOT EXISTS charges (
            attempt TEXT PRIMARY KEY, digest TEXT NOT NULL, started INTEGER NOT NULL,
            device TEXT NOT NULL, elapsed_ms INTEGER, state TEXT NOT NULL, cached INTEGER,
            experiment TEXT NOT NULL, cpu_ms INTEGER, gpu_wall_ms INTEGER
          );
          CREATE TABLE IF NOT EXISTS checks (
            id INTEGER PRIMARY KEY, request TEXT NOT NULL, started INTEGER NOT NULL,
            elapsed_ms INTEGER, outcome TEXT NOT NULL
          );
          CREATE TABLE IF NOT EXISTS reservations (
            attempt TEXT UNIQUE REFERENCES charges(attempt),
            check_id INTEGER UNIQUE REFERENCES checks(id),
            seconds INTEGER NOT NULL CHECK(typeof(seconds)='integer' AND seconds BETWEEN 5 AND 1800),
            proof TEXT NOT NULL,
            CHECK((attempt IS NULL) != (check_id IS NULL))
          );
          CREATE TABLE IF NOT EXISTS inputs (
            id INTEGER PRIMARY KEY, reserved INTEGER NOT NULL, started INTEGER NOT NULL,
            transferred INTEGER
          );
          CREATE TABLE IF NOT EXISTS development_cache (
            sha256 TEXT PRIMARY KEY, bytes INTEGER NOT NULL, touched INTEGER NOT NULL
          );
          CREATE TABLE IF NOT EXISTS seen (
            digest TEXT PRIMARY KEY, first_seen INTEGER NOT NULL
          );
          CREATE TABLE IF NOT EXISTS reveals (
            key TEXT PRIMARY KEY, cohort TEXT NOT NULL, partition TEXT NOT NULL,
            after TEXT NOT NULL, through TEXT NOT NULL
          );
        """)

    def count(self, key: str) -> int:
        return self.db.execute(
            "SELECT COUNT(*) FROM charges WHERE digest=?", (key,)
        ).fetchone()[0]

    def input_cached(self, m: Release) -> bool:
        data = self.ex.state.get(f"part-{m.plan.study}.bin", MAX_PART)
        if data is None:
            return False
        if not isinstance(m.plan, EvidencePlan):
            return True
        from ...data_layer.event_projection import filename, index

        return all(
            (self.ex.state.root / filename(key)).is_file()
            and (self.ex.state.root / filename(key)).lstat().st_size == size
            for key, size, _ in index(m.plan, data, final=False)
        )

    def _room(
        self, limit: int | None, reserve: int, keep: set[str], *, evict: bool
    ) -> bool:
        """Only reclaim previously checked, replicated development payloads."""
        if limit is None:
            return True
        used = sum(
            file.lstat().st_size
            for folder in (self.ex.state, self.ex.cache)
            for file in folder.root.iterdir()
        )
        if used + reserve <= limit:
            return True
        for key, size in self.db.execute(
            "SELECT sha256,bytes FROM development_cache ORDER BY touched,sha256"
        ).fetchall():
            if key in keep:
                continue
            try:
                from ...data_layer.event_projection import filename
            except ImportError:
                # A daily worker cannot count unrecognized event files as
                # space available for reclamation.
                return False

            name = filename(key)
            local = self.ex.state.get(name, size)
            if local is None:
                continue
            verify(local, key)
            if evict:
                # Caller holds the controller's Local lock. Never remove the
                # index, authority, witness, charge, result or disclosure log.
                (self.ex.state.root / name).unlink()
                self.ex.state.flush()
                with self.db:
                    self.db.execute(
                        "DELETE FROM development_cache WHERE sha256=?", (key,)
                    )
            used -= len(local)
            if used + reserve <= limit:
                return True
        return False

    def stage_room(self, plan: EvidencePlan, data: bytes, policy, *, final: bool):
        from ...data_layer.event_projection import index

        parts = index(plan, data, final=final)
        reserve = (
            sum(n for _, n, _ in parts)
            + 4 * MAX_RECORD
            + len(worker_package(plan.template))
        )
        if not self._room(
            policy.max_local_bytes, reserve, {k for k, _, _ in parts}, evict=True
        ):
            raise PermissionError("Insufficient scratch space for this projection")

    def fits(self, m: Release, device: str, policy, *, verification=False) -> bool:
        seconds = min(policy.attempt_seconds, m.plan.attempt_seconds)
        cached = self.ex.state.get(f"part-{m.plan.study}.bin", MAX_PART) is not None
        estimate = MAX_RECORD if isinstance(m.plan, EvidencePlan) else MAX_PART
        if not self._room(
            policy.max_local_bytes,
            (0 if cached else estimate) + MAX_RECORD,
            set(),
            evict=False,
        ):
            return False
        if not cached and not self.can_fetch(policy.max_input_bytes, estimate):
            return False
        return self._fits_time(
            m.request.key, device, seconds, policy, verification=verification
        )

    def _fits_time(
        self, key: str, device: str, seconds: int, policy: Policy, *, verification=False
    ) -> bool:
        # Conservative reservations include unknown crash costs. Local limits
        # combine requests. Shared, hard global caps remain unsupported.
        attempts = (
            self.db.execute(
                "SELECT COUNT(*) FROM checks WHERE request=?", (key,)
            ).fetchone()[0]
            if verification
            else self.count(key)
        )
        if attempts >= policy.attempts:
            return False
        usage = reservation_usage(self.db)
        if usage is None:
            return False
        used, gpu = usage
        return (
            policy.max_cpu_seconds is None
            or used + seconds * 1000 <= policy.max_cpu_seconds * 1000
        ) and (
            device != "gpu"
            or policy.max_gpu_seconds is None
            or gpu + seconds * 1000 <= policy.max_gpu_seconds * 1000
        )

    def load(self, m: Release, policy) -> bytes:
        self.last_transfer = None
        m.checked_worker()
        row = None
        if m.request.compute == "data_local" and not self.input_cached(m):
            raise MissingInput("Preload all approved parts on this host")
        if self.ex.state.get(f"part-{m.plan.study}.bin", MAX_PART) is None:
            if isinstance(m.plan, EvidencePlan) and not self._room(
                policy.max_local_bytes, 2 * MAX_RECORD, set(), evict=True
            ):
                raise PermissionError("No space for a projection index")
            row = self.reserve_input(
                policy.max_input_bytes,
                MAX_RECORD if isinstance(m.plan, EvidencePlan) else MAX_PART,
            )
        try:
            data = m.load_input(self.ex, self.grant)
        except MissingInput:
            if row is not None:
                self.input_received(row, 0)
            raise
        if row is not None:
            self.input_received(row, len(data))
        downloaded, reused = (len(data), 0) if row is not None else (0, len(data))
        if isinstance(m.plan, EvidencePlan):
            from ...data_layer.event_projection import check_split, filename, index

            with self.ex.authorized(m.request, self.grant, "research"):
                parts = index(m.plan, data, final=False)
                keep = {key for key, _, _ in parts}
                for key, size, _ in parts:
                    name = filename(key)
                    cached = self.ex.state.get(name, size)
                    if cached is None:
                        if m.request.compute == "data_local":
                            raise MissingInput("Missing preloaded projection slice")
                        if not self._room(
                            policy.max_local_bytes, size + MAX_RECORD, keep, evict=True
                        ):
                            raise PermissionError(
                                "Cannot retain another projection slice"
                            )
                        charge = self.reserve_input(policy.max_input_bytes, size)
                        cached = self.ex.inputs.get(name, size)
                        self.input_received(
                            charge, len(cached) if cached is not None else 0
                        )
                        if cached is None:
                            raise MissingInput("Missing event slice")
                        if len(cached) != size:
                            raise Conflict("Unexpected event slice size")
                        self.ex.state.put(name, verify(cached, key))
                        downloaded += size
                        with self.db:
                            self.db.execute(
                                "INSERT OR REPLACE INTO development_cache VALUES(?,?,?)",
                                (key, size, time.time_ns()),
                            )
                    else:
                        reused += size
                        with self.db:
                            self.db.execute(
                                "UPDATE development_cache SET touched=? WHERE sha256=?",
                                (time.time_ns(), key),
                            )
                    verify(cached, key)
                check_split(
                    m.plan,
                    data,
                    self.ex.state.require,
                    m.request.train,
                    m.request.validation,
                )
        self.last_transfer = (downloaded, reused)
        return data

    def _reserve_time(self, attempt, check_id, key, started, device, seconds):
        proof = _reservation_proof(attempt, check_id, key, started, device, seconds)
        if not self.db.execute(
            "INSERT INTO reservations(attempt,check_id,seconds,proof) VALUES(?,?,?,?)",
            (attempt, check_id, seconds, proof),
        ).rowcount:
            raise Conflict("Missing local time reservation")

    def start_check(self, key: str, seconds: int) -> int:
        """Append a pending check and its limit in the admission transaction."""
        started = int(time.time())
        cursor = self.db.execute(
            "INSERT INTO checks(request,started,outcome) VALUES(?,?,?)",
            (key, started, "pending"),
        )
        if not cursor.rowcount or cursor.lastrowid is None:
            raise Conflict("Missing local verification charge")
        self._reserve_time(None, cursor.lastrowid, key, started, "cpu", seconds)
        return cursor.lastrowid

    def account(self, attempt: str, cpu: int, gpu: int):
        with self.db:
            self.db.execute(
                "UPDATE charges SET cpu_ms=?,gpu_wall_ms=? WHERE attempt=?",
                (cpu, gpu, attempt),
            )

    def can_fetch(self, limit: int | None, size: int) -> bool:
        total = self.db.execute(
            "SELECT COALESCE(SUM(COALESCE(transferred,reserved)),0) FROM inputs"
        ).fetchone()[0]
        return limit is None or total + size <= limit

    def reserve_input(self, limit: int | None, size: int) -> int | None:
        with self.db:
            if not self.can_fetch(limit, size):
                raise PermissionError("Local input traffic exhausted")
            return self.db.execute(
                "INSERT INTO inputs(reserved,started) VALUES(?,?)",
                (size, int(time.time())),
            ).lastrowid

    def input_received(self, row: int | None, size: int):
        with self.db:
            self.db.execute("UPDATE inputs SET transferred=? WHERE id=?", (size, row))

    def age(self, key: str, now: int) -> int:
        with self.db:
            self.db.execute("INSERT OR IGNORE INTO seen VALUES (?,?)", (key, now))
            return (
                now
                - self.db.execute(
                    "SELECT first_seen FROM seen WHERE digest=?", (key,)
                ).fetchone()[0]
            )

    def add(self, key: str, name: str, data: bytes, purpose="research"):
        if len(data) > MAX_RECORD:
            raise ValueError("Oversized outgoing record")
        if not self.db.execute(
            "INSERT OR IGNORE INTO outbox(digest,name,payload,hash,purpose) VALUES(?,?,?,?,?)",
            (key, name, data, digest(data), purpose),
        ).rowcount:
            prior = self.db.execute(
                "SELECT payload FROM outbox WHERE name=? AND digest=? AND purpose=?",
                (name, key, purpose),
            ).fetchone()
            if not prior or prior[0] != data:
                raise Conflict("Outbox identity conflict")

    def event(self, key: str, e: Event):
        with self.db:
            if e.kind == "claimed":
                self.db.execute("BEGIN IMMEDIATE")
                if self.monitor is not None and not self._fits_time(
                    key, e.device, e.lease, self.monitor.policy
                ):
                    raise PermissionError("Local computation budget exhausted")
                self.db.execute(
                    "INSERT INTO charges VALUES(?,?,?,?,NULL,?,NULL,?,NULL,NULL)",
                    (e.attempt, key, e.at, e.device, e.kind, e.job.experiment),
                )
                self._reserve_time(e.attempt, None, key, e.at, e.device, e.lease)
            else:
                if not self.db.execute(
                    "UPDATE charges SET elapsed_ms=?,state=?,cached=? WHERE attempt=? AND digest=?",
                    (
                        e.elapsed_ms,
                        "pending_acceptance" if e.kind == "accepted" else e.kind,
                        e.cached,
                        e.attempt,
                        key,
                    ),
                ).rowcount:
                    raise Conflict("Missing local charge")
            self.add(
                key,
                f"v2-event-{key}-{e.key}.json",
                encode(asdict(e)),
                "holdout" if e.job.phase == "holdout" else "research",
            )

    def enqueue(self, key: str, name: str, data: bytes, *, purpose="research"):
        with self.db:
            self.add(key, name, data, purpose)

    def pending(self, key: str) -> int:
        return self.db.execute(
            "SELECT count(*) FROM outbox WHERE digest=? AND sent=0", (key,)
        ).fetchone()[0]

    def flush(self, m, now: int) -> bool:
        """If an acknowledgement was lost, reconcile by digest before retry.

        A late checkpoint can be evidence, never authority. Recheck the current
        control epoch and deadline before sending an unconfirmed acceptance.
        """
        r = m.request
        for index, name, raw, key, failures, after, delivery in self.db.execute(
            "SELECT id,name,payload,hash,failures,after,purpose FROM outbox WHERE digest=? AND sent=0 ORDER BY id",
            (r.key,),
        ).fetchall():
            now = max(now, int(time.time()))
            if now < after:
                return False
            check_grant(self.ex, r, self.grant, "research")
            verify(raw, key)
            if not name.endswith(key + ".json"):
                raise Conflict("Local upload name does not match content")
            try:
                expires_at = r.expires_at
                admission = None
                reconciled = False
                if delivery != "research":
                    check_grant(self.ex, r, self.grant, delivery)
                if name.startswith("v2-event-"):
                    e = Event.load(decode(raw))
                    if e.kind == "accepted":
                        # Reconcile a lost acknowledgement without authorizing a
                        # second write, including after a restart or lease expiry.
                        with self.ex.authorized(r, self.grant, "research", delivery):
                            remote = self.ex.outputs.get(name)
                        if remote is not None:
                            if remote != raw:
                                raise Conflict(
                                    "Different acceptance under the same name"
                                )
                            reconciled = True
                    if e.kind == "accepted" and not reconciled:
                        m.checked_worker()
                        d = self.ex.directive(r, require_settled=True)
                        claim = self.db.execute(
                            "SELECT started FROM charges WHERE attempt=?", (e.attempt,)
                        ).fetchone()
                        expires_at = min(expires_at, self.deadline(e))
                        if (
                            d.revision != e.revision
                            or d.state != "active"
                            or not claim
                            or max(now, int(time.time())) >= expires_at
                        ):
                            # Retain the rejected intent for audit. Never alter it.
                            with self.db:
                                self.db.execute(
                                    "UPDATE outbox SET sent=-1 WHERE id=?", (index,)
                                )
                                self.db.execute(
                                    "UPDATE charges SET state='expired' WHERE attempt=?",
                                    (e.attempt,),
                                )
                            continue
                        if self.monitor is None:
                            raise PermissionError("A live admission check is required")
                        admission = e.device
                        expires_at = min(expires_at, self._admit(admission))

                def authorized():
                    check_grant(self.ex, r, self.grant, "research")
                    if delivery == "holdout":
                        check_grant(self.ex, r, self.grant, delivery)
                    if admission is not None:
                        self._admit(admission)
                    if time.time() >= expires_at:
                        raise TimeoutError("Delivery deadline exceeded")

                if not reconciled:
                    with access(self.ex.outputs, authorized, expires_at):
                        put(self.ex.outputs, name, raw)
            except PermissionError:
                raise
            except (RuntimeError, TimeoutError, OSError):
                with self.db:
                    self.db.execute(
                        "UPDATE outbox SET failures=failures+1,after=? WHERE id=?",
                        (now + min(3600, 2 ** min(12, failures + 1)), index),
                    )
                return False
            with self.db:
                self.db.execute("UPDATE outbox SET sent=1 WHERE id=?", (index,))
                if name.startswith("v2-event-"):
                    confirmed = Event.load(decode(raw))
                    if confirmed.kind == "accepted":
                        self.db.execute(
                            "UPDATE charges SET state='accepted' WHERE attempt=? AND state='pending_acceptance'",
                            (confirmed.attempt,),
                        )
        return True

    def _admit(self, device: str) -> int:
        monitor = self.monitor
        if monitor is None or monitor.check(device == "gpu").action not in (
            "accept",
            "drain",
        ):
            raise TimeoutError("Business signals no longer admit delivery")
        gate = monitor.gate
        end = gate.previous + monitor.policy.max_sample_age + 1
        return min(end, gate.until) if gate.until is not None else end

    def deadline(self, event: Event) -> int:
        cursor = event
        while cursor.kind not in ("claimed", "renewed"):
            raw = self.db.execute(
                "SELECT payload FROM outbox WHERE hash=?", (cursor.previous,)
            ).fetchone()
            if not raw:
                raise Conflict("Missing local ancestry")
            cursor = Event.load(decode(verify(raw[0], cursor.previous)))
        return cursor.at + cursor.lease

    def close(self):
        self.db.close()
