"""Local evidence for deployment checks. Never store SDK text in diagnostics."""

import sqlite3
import time
from uuid import UUID

from ..core.market_protocol import BarClosed
from ..domain.accounting import token


def minute_catalog(event, plan):
    """Recognize the feed wire format. A file alone does not authenticate IB."""
    minute = 60_000_000_000
    if (
        event.stream_key[:3] != ("ibkr", "underlying", "bars.1m")
        or not isinstance(event.payload, BarClosed)
        or event.exchange_ts is None
        or event.epoch.integer != 1
        or event.revision.integer != 0
    ):
        return None
    end = event.exchange_ts.integer
    catalog = event.cursor.partition("/")[0]
    if (
        end % minute
        or end - event.payload.open_ts.integer != minute
        or event.receive_ts.integer != event.first_available_ts.integer
        or not 0 <= event.receive_ts.integer - end <= 90_000_000_000
        or event.cursor != f"{catalog}/{plan}/{end}"
    ):
        return None
    try:
        return catalog if str(UUID(catalog)) == catalog else None
    except ValueError:
        return None


def setup(db: sqlite3.Connection, *, decisions: bool, policy: str = "") -> None:
    # An opaque local ID lets the monitor detect switched ledgers. It never
    # needs the DU number, enabled contracts or brokerage credentials.
    with db:
        db.execute("""
            CREATE TABLE IF NOT EXISTS trial_identity(
                id INTEGER PRIMARY KEY CHECK(id=1), nonce TEXT NOT NULL, policy TEXT NOT NULL
            )""")
        db.execute(
            """
            INSERT INTO trial_identity VALUES(1,lower(hex(randomblob(16))),?)
            ON CONFLICT(id) DO UPDATE SET policy=excluded.policy WHERE policy<>excluded.policy
            """,
            (policy,),
        )
    db.execute("""
        CREATE TABLE IF NOT EXISTS trial_heartbeat(
            id INTEGER PRIMARY KEY CHECK(id=1), at_ns INTEGER NOT NULL,
            state TEXT NOT NULL, replay_offset INTEGER NOT NULL,
            plan_sha256 TEXT NOT NULL, verified_ns INTEGER, following INTEGER NOT NULL
        )""")
    if decisions:
        db.execute("""
            CREATE TABLE IF NOT EXISTS trial_lifecycle(
                at_ns INTEGER NOT NULL, state TEXT NOT NULL, replay_offset INTEGER NOT NULL
            )""")
        db.execute("""
            CREATE TABLE IF NOT EXISTS trial_frames(
                replay_offset INTEGER PRIMARY KEY, at_ns INTEGER NOT NULL,
                plan_sha256 TEXT NOT NULL, event_ns TEXT, input_kind TEXT NOT NULL,
                following INTEGER NOT NULL, targets INTEGER NOT NULL
            )""")
        db.execute("CREATE INDEX IF NOT EXISTS trial_commits ON trial_frames(at_ns)")
        db.execute(
            "CREATE INDEX IF NOT EXISTS trial_inputs ON trial_frames(replay_offset) WHERE event_ns IS NOT NULL"
        )
    else:
        db.execute("""
            CREATE TABLE IF NOT EXISTS trial_attempts(
                at_ns INTEGER NOT NULL, replay_offset INTEGER NOT NULL,
                plan_sha256 TEXT NOT NULL, result TEXT NOT NULL,
                submitted INTEGER, targets INTEGER, policy TEXT NOT NULL
            )""")
        db.execute("CREATE INDEX IF NOT EXISTS trial_times ON trial_attempts(at_ns)")
        db.execute("""CREATE TABLE IF NOT EXISTS minute_attempts(
            trace TEXT NOT NULL, at_ns INTEGER NOT NULL, result TEXT NOT NULL,
            probe INTEGER NOT NULL CHECK(probe IN (0,1))
        ) STRICT""")
        db.execute("CREATE INDEX IF NOT EXISTS by_trace ON minute_attempts(trace)")
        db.execute(
            "CREATE INDEX IF NOT EXISTS trial_closes ON trial_attempts(replay_offset,plan_sha256) WHERE result='closed_skip'"
        )


def skipped(db, offset, plan, kind, event_ns):
    # Rebuilding the feed may shift byte offsets in either direction.
    if kind == "ib_strategy":
        return db.execute(
            """SELECT 1 FROM minute_attempts WHERE trace=? AND result='closed_skip'
               AND probe=0 LIMIT 1""",
            (token("decision", plan, event_ns),),
        ).fetchone()
    return db.execute(
        """SELECT 1 FROM trial_attempts WHERE replay_offset=? AND plan_sha256=?
           AND result='closed_skip' LIMIT 1""",
        (offset, plan),
    ).fetchone()


def record_frame(db, offset, plan, event_ns, kind, follow):
    # Inside the same commit as the checkpoint, including warm-up frames.
    db.execute(
        """INSERT INTO trial_frames
           SELECT ?,?,?,?,?,?,count(*) FROM execution_targets WHERE replay_offset=?""",
        (
            offset,
            time.time_ns(),
            plan,
            str(event_ns) if event_ns is not None else None,
            kind,
            int(follow),
            offset,
        ),
    )


class Progress:
    def __init__(self, db, plan: str, follow: bool, *, source=None):
        self.source = source
        self.db = db
        self.plan = plan
        self.follow = follow
        self.next_write = 0
        self.verified = None
        self.state = None
        self.offset = 0

    def beat(
        self,
        state: str,
        offset: int,
        *,
        result=None,
        count=None,
        targets=None,
        probe=False,
    ):
        # Call only between transactions. No file I/O in the last order check.
        self.offset = offset
        now = time.monotonic_ns()
        if result is None and state == self.state and now < self.next_write:
            return
        stamp = time.time_ns()
        if result in ("checked", "verified", "closed", "closed_skip"):
            self.verified = stamp
        # A probe is not the outcome of the preceding decision. Bind both
        # to the stable signal, retaining the original monitor schema.
        signal = None
        if self.source is not None and result is not None and offset:
            signal = self.source.execute(
                """SELECT event_ns FROM trial_frames WHERE replay_offset=?
                   AND plan_sha256=? AND input_kind='ib_strategy'""",
                (offset, self.plan),
            ).fetchone()
        with self.db:
            if signal:
                self.db.execute(
                    "INSERT INTO minute_attempts(trace,at_ns,result,probe) VALUES(?,?,?,?)",
                    (
                        token("decision", self.plan, signal[0]),
                        stamp,
                        result,
                        int(probe or result in ("verified", "probe_offline")),
                    ),
                )
            if result is not None:
                self.db.execute(
                    "INSERT INTO trial_attempts SELECT ?,?,?,?,?,?,policy FROM trial_identity WHERE id=1",
                    (stamp, offset, self.plan, result, count, targets),
                )
            self._write_heartbeat(state, offset, stamp, now)

    def _write_heartbeat(self, state, offset, stamp, now):
        self.db.execute(
            "INSERT OR REPLACE INTO trial_heartbeat VALUES(1,?,?,?,?,?,?)",
            (stamp, state, offset, self.plan, self.verified, int(self.follow)),
        )
        self.state = state
        self.next_write = now + 15_000_000_000


class Decisions(Progress):
    """Record short lived exits even when they fall between health samples."""

    def stage_frame(self, offset: int, *, caught_up: bool):
        # Share the checkpoint transaction. A nested 'with db' would commit
        # the targets early. The caller advances self.offset on commit only.
        state = "following" if caught_up else "rebuilding"
        self._write_heartbeat(state, offset, time.time_ns(), time.monotonic_ns())

    def __enter__(self):
        return self

    def __exit__(self, kind, exc, traceback):
        state = "halted" if isinstance(exc, Exception) else "stopped"
        if kind is None and self.state == "finished":
            state = "finished"
        if self.db.in_transaction:
            self.db.rollback()
        try:
            self.beat(state, self.offset)
            with self.db:
                self.db.execute(
                    "INSERT INTO trial_lifecycle VALUES (?,?,?)",
                    (time.time_ns(), state, self.offset),
                )
        except sqlite3.Error:
            if kind is None:
                raise
