"""Private, single-consumer journal. The public projection contains no remote IDs."""

from contextlib import closing, contextmanager
from itertools import zip_longest
import os
from pathlib import Path
import re
import sqlite3
import stat

from ...data_layer.history_partitions import canonical, document
from ...data_layer.research_bars import Need
from ...data_layer.task_demands import reference
from .storage import Local
from .task_package import Task, digest

NAME = "colab-tasks-v1.sqlite"
PULLING = {"PULLING_DATABENTO", "PULLING_IBKR", "PULLING_THETADATA", "PULLING_BOTH"}
TERMINAL = {"COMPLETED", "BLOCKED", "FAILED", "CONFLICT", "CANCELLED"}
NEXT = {
    "DISCOVERED": {"CHECKING_DATA"},
    "CHECKING_DATA": PULLING | {"SYNCING_CLOUD"},
    "PULLING_DATABENTO": {"PULLING_BOTH", "SYNCING_CLOUD"},
    "PULLING_IBKR": {"PULLING_BOTH", "SYNCING_CLOUD"},
    "PULLING_THETADATA": {"PULLING_BOTH", "SYNCING_CLOUD"},
    "PULLING_BOTH": {"SYNCING_CLOUD"},
    "SYNCING_CLOUD": {"READY_FOR_COLAB"},
    "READY_FOR_COLAB": {"RUNNING_COLAB"},
    "RUNNING_COLAB": {"COMPLETED"},
}
SCHEMA = """
CREATE TABLE IF NOT EXISTS tasks(
    manifest_sha256 TEXT PRIMARY KEY, task_id TEXT NOT NULL UNIQUE,
    manifest BLOB NOT NULL, created_ms INTEGER NOT NULL, checked INTEGER NOT NULL DEFAULT 0
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS task_status(
    manifest_sha256 TEXT PRIMARY KEY, summary TEXT NOT NULL, priority INTEGER NOT NULL,
    state TEXT NOT NULL, reason TEXT NOT NULL, updated INTEGER NOT NULL,
    verified INTEGER NOT NULL DEFAULT 0, required INTEGER NOT NULL DEFAULT 0,
    excluded INTEGER NOT NULL DEFAULT 0, attempts INTEGER NOT NULL DEFAULT 0,
    report TEXT NOT NULL DEFAULT ''
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS task_source_status(
    manifest_sha256 TEXT NOT NULL, source TEXT NOT NULL,
    required INTEGER NOT NULL, verified INTEGER NOT NULL, failed INTEGER NOT NULL,
    excluded INTEGER NOT NULL, code TEXT,
    PRIMARY KEY(manifest_sha256,source)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS latest_status ON task_status(updated DESC,manifest_sha256);
CREATE TABLE IF NOT EXISTS parts(
    task TEXT NOT NULL,source TEXT NOT NULL,symbol TEXT NOT NULL,day TEXT NOT NULL,
    state TEXT NOT NULL DEFAULT 'todo',checked INTEGER NOT NULL DEFAULT 0,
    probed INTEGER NOT NULL DEFAULT 0,
    evidence BLOB,cause TEXT,PRIMARY KEY(task,source,symbol,day)
) WITHOUT ROWID;
CREATE INDEX IF NOT EXISTS pending_parts ON parts(task,source,checked,symbol,day)
    WHERE state NOT IN ('verified','excluded');
CREATE TABLE IF NOT EXISTS active_session(
    id INTEGER PRIMARY KEY CHECK(id=1),task TEXT NOT NULL UNIQUE,name TEXT NOT NULL,
    claim BLOB NOT NULL,started INTEGER NOT NULL);
CREATE TABLE IF NOT EXISTS session_outcome(
    task TEXT PRIMARY KEY, reason TEXT NOT NULL CHECK(reason IN ('timeout','cancelled','failed'))
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS receipts(
    task TEXT PRIMARY KEY,body BLOB NOT NULL,cleaned INTEGER NOT NULL DEFAULT 0,
    sent INTEGER NOT NULL DEFAULT 0
) WITHOUT ROWID;
CREATE TABLE IF NOT EXISTS rejected(task TEXT PRIMARY KEY) WITHOUT ROWID;
"""


def local_disk(root: Path):
    """Only local Linux filesystems can own the durable per-host flock."""
    mounts = []
    for line in Path("/proc/self/mountinfo").read_text().splitlines():
        left, right = line.split(" - ", 1)
        path = Path(
            re.sub(r"\\([0-7]{3})", lambda m: chr(int(m[1], 8)), left.split()[4])
        )
        if root.is_relative_to(path):
            mounts.append((len(path.parts), right.split()[0]))
    if not mounts or max(mounts)[1] not in {
        "ext2",
        "ext3",
        "ext4",
        "xfs",
        "btrfs",
        "overlay",
        "zfs",
        "f2fs",
    }:
        raise ValueError("use a persistent local control directory")


@contextmanager
def journal(local: Local):
    local_disk(local.root)
    if stat.S_IMODE(local.root.stat().st_mode) != 0o700:
        raise ValueError("use mode 0700 for the task journal")
    with local.locked():
        path = local.root / NAME
        try:
            path.touch(mode=0o600, exist_ok=False)
        except FileExistsError:
            pass
        for suffix in ("", "-wal", "-shm", "-journal"):
            try:
                meta = Path(str(path) + suffix).lstat()
            except FileNotFoundError:
                continue
            if (
                not stat.S_ISREG(meta.st_mode)
                or meta.st_nlink != 1
                or meta.st_uid != os.getuid()
                or meta.st_mode & 0o077
            ):
                raise ValueError("unsafe task journal")
        with closing(sqlite3.connect(f"{path.as_uri()}?mode=rw", uri=True)) as db:
            db.row_factory = sqlite3.Row
            db.executescript(
                "PRAGMA journal_mode=WAL;PRAGMA synchronous=FULL;PRAGMA trusted_schema=OFF;"
                + SCHEMA
            )
            local.flush()
            yield Ledger(db)


_PUBLIC_CAUSES = frozenset(
    {
        "permission",
        "not_entitled",
        "denied",
        "parameters",
        "oversized",
        "contract",
        "invalid",
        "unlisted",
        "outside_lifecycle",
        "retry_exhausted",
        "unreported",
        "unconfigured",
        "resources",
        "offline",
        "failed",
        "timeout",
    }
)


def _source(provider, symbol):
    # Legacy IB equity rows count towards the overall ledger only. They are
    # not IB reference products and may not be relabelled as Databento.
    if provider == "ibkr" and reference(symbol):
        return "ibkr_reference"
    if provider in {"databento", "thetadata", "drive_macro"}:
        return provider
    return "unmapped"


class Ledger:
    def __init__(self, db):
        self.db = db

    @contextmanager
    def write(self):
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            yield self.db

    def status(self, sha):
        return self.db.execute(
            "SELECT * FROM task_status WHERE manifest_sha256=?", (sha,)
        ).fetchone()

    def known(self, sha):
        return (
            self.status(sha)
            or self.db.execute("SELECT 1 FROM rejected WHERE task=?", (sha,)).fetchone()
        )

    def reject(self, sha):
        with self.write() as db:
            if not self.known(sha):
                db.execute("INSERT INTO rejected VALUES(?)", (sha,))
                body = canonical(
                    dict(
                        schema="colab-receipt.v1",
                        manifest_sha256=sha,
                        state="FAILED",
                        reason="input",
                    )
                )
                db.execute(
                    "INSERT INTO receipts(task,body,cleaned) VALUES(?,?,1)", (sha, body)
                )

    def discover(self, task: Task, raw: bytes, now: int):
        with self.write() as db:
            if self.known(task.sha):
                return
            db.execute(
                """INSERT INTO task_status(manifest_sha256,summary,priority,state,reason,updated)
                VALUES(?,?,?,'DISCOVERED','none',?)""",
                (task.sha, canonical(task.summary()).decode(), task.priority, now),
            )
            if db.execute(
                "SELECT 1 FROM tasks WHERE task_id=?", (task.task_id,)
            ).fetchone():
                self._finish(task, "CONFLICT", "conflict", now)
                return
            db.execute(
                "INSERT INTO tasks(manifest_sha256,task_id,manifest,created_ms) VALUES(?,?,?,?)",
                (task.sha, task.task_id, raw, now * 1000),
            )

    def _move(self, sha, state, now, reason="none"):
        row = self.status(sha)
        old = row["state"]
        if old in TERMINAL or (
            state != old
            and state not in NEXT[old]
            and state not in TERMINAL - {"COMPLETED"}
        ):
            raise ValueError("non-monotone transition")
        if (
            state in ("READY_FOR_COLAB", "RUNNING_COLAB", "COMPLETED")
            and not row["verified"] == row["required"] > 0
        ):
            raise ValueError("missing cloud coverage")
        self.db.execute(
            """UPDATE task_status SET state=?,reason=?,updated=?,
            attempts=max(attempts,?) WHERE manifest_sha256=?""",
            (state, reason, now, int(state == "RUNNING_COLAB"), sha),
        )

    def move(self, task, state, now, reason="none"):
        with self.write():
            self._move(task.sha, state, now, reason)

    def start_check(self, task, now, *, legacy=False):
        with self.write() as db:
            self._move(task.sha, "CHECKING_DATA", now)
            db.executemany(
                "INSERT INTO parts(task,source,symbol,day) VALUES(?,?,?,?)",
                (
                    (task.sha, need.source, need.symbol, str(need.day))
                    for need in task.needs(legacy=legacy)
                ),
            )
            self._counts(task.sha)

    def _counts(self, sha):
        self.db.execute(
            """UPDATE task_status SET
            verified=(SELECT count(*) FROM parts WHERE task=?1 AND state='verified'),
            required=(SELECT count(*) FROM parts WHERE task=?1 AND state!='excluded'),
            excluded=(SELECT count(*) FROM (SELECT DISTINCT source,symbol FROM parts WHERE task=?1 AND state='excluded'))
            WHERE manifest_sha256=?1""",
            (sha,),
        )

        self._source_counts(sha)

    def _source_counts(self, sha):
        # The API may read this table but never the source symbols, object
        # names, remote identifiers or evidence columns in parts.
        totals = {}
        for source, symbol, state, cause, n in self.db.execute(
            """SELECT source,symbol,state,cause,count(*) FROM parts WHERE task=?
                GROUP BY source,symbol,state,cause ORDER BY source,symbol,state,cause""",
            (sha,),
        ):
            key = _source(source, symbol)
            counts = totals.setdefault(key, [0, 0, 0, 0, None])
            counts[0] += n if state != "excluded" else 0
            counts[1] += n if state == "verified" else 0
            counts[2] += n if state == "failed" else 0
            counts[3] += n if state == "excluded" else 0
            if state in {"failed", "excluded"} and cause in _PUBLIC_CAUSES:
                counts[4] = cause
        self.db.execute(
            "DELETE FROM task_source_status WHERE manifest_sha256=?", (sha,)
        )
        self.db.executemany(
            "INSERT INTO task_source_status VALUES(?,?,?,?,?,?,?)",
            ((sha, key, *values) for key, values in totals.items()),
        )

    def pending(self, sha, limit):
        # Long equity windows must not postpone registering the first option
        # day (or vice versa). Each queue keeps its own oldest-check order.
        def oldest(source):
            return self.db.execute(
                """SELECT * FROM parts WHERE task=? AND source=?
                AND state NOT IN ('verified','excluded')
                ORDER BY checked,symbol,day LIMIT ?""",
                (sha, source, limit),
            ).fetchall()

        mixed = zip_longest(oldest("ibkr"), oldest("thetadata"), oldest("databento"))
        return [r for pair in mixed for r in pair if r is not None][:limit]

    def touch(self, task, need, now):
        # Rotate a waiting job to the back without resetting its cloud probe.
        with self.write() as db:
            db.execute(
                """UPDATE parts SET checked=? WHERE task=? AND source=? AND symbol=?
                AND day=? AND state='queued'""",
                (now, task.sha, need.source, need.symbol, str(need.day)),
            )

    def active(self):
        return self.db.execute("SELECT * FROM active_session WHERE id=1").fetchone()

    def remember_outcome(self, task, reason):
        # Keep the worker outcome separate from transient recovery diagnostics.
        with self.write() as db:
            if self.status(task.sha)["state"] != "RUNNING_COLAB":
                raise ValueError("missing active task")
            db.execute(
                "INSERT OR IGNORE INTO session_outcome(task,reason) VALUES(?,?)",
                (task.sha, reason),
            )

    def outcome(self, key):
        row = self.db.execute(
            "SELECT reason FROM session_outcome WHERE task=?", (key,)
        ).fetchone()
        return row[0] if row else self.status(key)["reason"]

    def tasks(self):
        return self.db.execute("""SELECT t.*,s.state FROM tasks t JOIN task_status s USING(manifest_sha256)
            WHERE s.report='' AND s.state!='RUNNING_COLAB'
            ORDER BY s.priority DESC,t.created_ms,t.manifest_sha256""").fetchall()

    def save(
        self, task: Task, need: Need, phase: str, now: int, *, evidence=None, cause=None
    ):
        with self.write() as db:
            if self.status(task.sha)["state"] in TERMINAL:
                raise ValueError("closed task")
            prior = db.execute(
                "SELECT state FROM parts WHERE task=? AND source=? AND symbol=? AND day=?",
                (task.sha, need.source, need.symbol, str(need.day)),
            ).fetchone()
            if prior is None:
                raise ValueError("unknown partition")
            if phase == "excluded":
                db.execute(
                    """UPDATE parts SET state='excluded',evidence=NULL
                    WHERE task=? AND source=? AND symbol=?""",
                    (task.sha, need.source, need.symbol),
                )
            db.execute(
                """UPDATE parts SET state=?,checked=?,probed=?,evidence=?,cause=?
                WHERE task=? AND source=? AND symbol=? AND day=?""",
                (
                    phase,
                    now,
                    now,
                    canonical(evidence) if evidence else None,
                    cause,
                    task.sha,
                    need.source,
                    need.symbol,
                    str(need.day),
                ),
            )

            # Readers may export the very next committed snapshot, even when
            # polling is interrupted before progress(). A symbol exclusion
            # affects every day; normal verification only changes one row.
            if phase in {"excluded", "failed"} or prior[0] in {"excluded", "failed"}:
                self._counts(task.sha)
            else:
                delta = int(phase == "verified") - int(prior[0] == "verified")
                db.execute(
                    "UPDATE task_status SET verified=verified+? WHERE manifest_sha256=?",
                    (delta, task.sha),
                )
                count = db.execute(
                    """UPDATE task_source_status SET verified=verified+?
                    WHERE manifest_sha256=? AND source=?""",
                    (delta, task.sha, _source(need.source, need.symbol)),
                ).rowcount
                if not count:
                    # First post-upgrade write of an in-flight legacy task.
                    self._source_counts(task.sha)
            db.execute(
                "UPDATE task_status SET updated=? WHERE manifest_sha256=?",
                (now, task.sha),
            )

    def progress(self, task, now, reason="none"):
        with self.write():
            self._counts(task.sha)
            row = self.status(task.sha)
            stage = row["state"]
            if not row["required"]:
                self._finish(task, "BLOCKED", "partial_symbols", now)
                return
            pulling = {
                r[0]
                for r in self.db.execute(
                    "SELECT DISTINCT source FROM parts WHERE task=? AND state='queued'",
                    (task.sha,),
                )
            }
            if pulling and stage != "SYNCING_CLOUD":
                if stage == "PULLING_DATABENTO":
                    pulling.add("databento")
                if stage in ("PULLING_IBKR", "PULLING_BOTH"):
                    pulling.add("ibkr")
                if stage in ("PULLING_THETADATA", "PULLING_BOTH"):
                    pulling.add("thetadata")
                stage = (
                    "PULLING_BOTH"
                    if len(pulling) > 1
                    else "PULLING_" + next(iter(pulling)).upper()
                )
            elif not self.db.execute(
                "SELECT 1 FROM parts WHERE task=? AND state='todo' LIMIT 1", (task.sha,)
            ).fetchone():
                stage = "SYNCING_CLOUD"
            self._move(task.sha, stage, now, reason)

    def excluded(self, sha):
        return [
            dict(row)
            for row in self.db.execute(
                """SELECT DISTINCT source,symbol FROM parts
            WHERE task=? AND state='excluded' ORDER BY source,symbol""",
                (sha,),
            )
        ]

    def files(self, sha):
        return [
            document(r[0])
            for r in self.db.execute(
                """SELECT evidence FROM parts
            WHERE task=? AND state='verified' ORDER BY source,symbol,day""",
                (sha,),
            )
        ]

    def claim(self, task, name, body, now):
        with self.write() as db:
            self._move(task.sha, "RUNNING_COLAB", now)
            db.execute(
                "INSERT INTO active_session VALUES(1,?,?,?,?)",
                (task.sha, name, body, now),
            )

    def _finish(self, task, state, reason, now, result=None):
        if state not in TERMINAL:
            raise ValueError("non-terminal receipt")
        self._counts(task.sha)
        self._move(task.sha, state, now, reason)
        missing = [
            dict(r)
            for r in self.db.execute(
                """SELECT source,symbol,day,coalesce(cause,'unreported') AS cause
            FROM parts WHERE task=? AND (cause IS NOT NULL OR state NOT IN ('verified','excluded'))
            ORDER BY source,symbol,day""",
                (task.sha,),
            )
        ]
        body = canonical(
            dict(
                schema="colab-receipt.v1",
                manifest_sha256=task.sha,
                task_id=task.task_id,
                state=state,
                reason=reason,
                missing=missing,
                excluded=self.excluded(task.sha),
                result_sha256=result,
            )
        )
        self.db.execute("INSERT INTO receipts(task,body) VALUES(?,?)", (task.sha, body))
        self.db.execute(
            "UPDATE task_status SET report=? WHERE manifest_sha256=?",
            (digest(body), task.sha),
        )

    def finish(self, task, state, reason, now, *, released=False, result=None):
        with self.write() as db:
            if self.status(task.sha)["state"] == "RUNNING_COLAB":
                if (
                    not released
                    or db.execute(
                        "DELETE FROM active_session WHERE task=?", (task.sha,)
                    ).rowcount
                    != 1
                ):
                    raise ValueError("unconfirmed release")
                db.execute("DELETE FROM session_outcome WHERE task=?", (task.sha,))
            self._finish(task, state, reason, now, result)
