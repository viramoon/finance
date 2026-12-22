"""Local, durable charges and outbox. One writer under the existing Local lock."""

from dataclasses import asdict
import os
from pathlib import Path
import sqlite3
import stat
import time

from ...core.research_plan import MAX_PART, MAX_RECORD, decode, digest, encode, verify
from .events import Event
from .exchange import (
    Conflict,
    Exchange,
    MissingInput,
    Release,
    access,
    check_grant,
    put,
)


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
    for suffix in ("", "-wal", "-shm", "-journal"):
        file = path.with_name(path.name + suffix)
        try:
            meta = file.lstat()
        except FileNotFoundError:
            if not suffix:
                raise
            continue
        if (
            not stat.S_ISREG(meta.st_mode)
            or meta.st_nlink != 1
            or meta.st_uid != os.getuid()
        ):
            raise ValueError("Unsafe ledger path")
    conn = sqlite3.connect(path.as_uri() + "?mode=rw", uri=True, timeout=3)
    conn.execute("PRAGMA trusted_schema=OFF")
    conn.execute("PRAGMA synchronous=FULL")
    conn.execute("PRAGMA foreign_keys=ON")
    return conn


class Ledger:
    def __init__(self, ex: Exchange, grant: Path | None):
        self.ex = ex
        self.grant = grant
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
          CREATE TABLE IF NOT EXISTS inputs (
            id INTEGER PRIMARY KEY, reserved INTEGER NOT NULL, started INTEGER NOT NULL,
            transferred INTEGER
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

    def fits(self, m: Release, device: str, policy, *, verification=False) -> bool:
        seconds = min(policy.attempt_seconds, m.plan.attempt_seconds)
        cached = self.ex.state.get(f"part-{m.plan.study}.bin", MAX_PART) is not None
        if policy.max_local_bytes is not None:
            used = sum(
                file.lstat().st_size
                for folder in (self.ex.state, self.ex.cache)
                for file in folder.root.iterdir()
            )
            if used + (0 if cached else MAX_PART) + MAX_RECORD > policy.max_local_bytes:
                return False
        if not cached and not self.can_fetch(policy.max_input_bytes, MAX_PART):
            return False
        key = m.request.key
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
        used, gpu = self.db.execute(
            """SELECT
            coalesce(sum(coalesce(cpu_ms, ?)),0),
            coalesce(sum(CASE WHEN device='gpu' THEN coalesce(gpu_wall_ms,?) ELSE 0 END),0)
            FROM charges""",
            (policy.attempt_seconds * 1000, policy.attempt_seconds * 1000),
        ).fetchone()
        used += self.db.execute(
            "SELECT COALESCE(SUM(COALESCE(elapsed_ms,?)),0) FROM checks",
            (policy.attempt_seconds * 1000,),
        ).fetchone()[0]
        return (
            policy.max_cpu_seconds is None
            or used + seconds * 1000 <= policy.max_cpu_seconds * 1000
        ) and (
            device != "gpu"
            or policy.max_gpu_seconds is None
            or gpu + seconds * 1000 <= policy.max_gpu_seconds * 1000
        )

    def load(self, m: Release, policy) -> bytes:
        row = None
        if self.ex.state.get(f"part-{m.plan.study}.bin", MAX_PART) is None:
            row = self.reserve_input(policy.max_input_bytes, MAX_PART)
        try:
            data = m.load_input(self.ex, self.grant)
        except MissingInput:
            if row is not None:
                self.input_received(row, 0)
            raise
        if row is not None:
            self.input_received(row, len(data))
        return data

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
                self.db.execute(
                    "INSERT INTO charges VALUES(?,?,?,?,NULL,?,NULL,?,NULL,NULL)",
                    (e.attempt, key, e.at, e.device, e.kind, e.job.experiment),
                )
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
                if delivery != "research":
                    check_grant(self.ex, r, self.grant, delivery)
                if name.startswith("v2-event-"):
                    e = Event.load(decode(raw))
                    if e.kind == "accepted" and self.ex.outputs.get(name) is None:
                        d = self.ex.directive(r)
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

                def authorized():
                    check_grant(self.ex, r, self.grant, "research")
                    if delivery == "holdout":
                        check_grant(self.ex, r, self.grant, delivery)
                    if time.time() >= expires_at:
                        raise TimeoutError("Delivery deadline exceeded")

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
