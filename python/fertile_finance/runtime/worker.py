"""Lease queued jobs across local workers and fence result commits by attempt."""

import argparse
from contextlib import ExitStack, closing, contextmanager, nullcontext
from dataclasses import dataclass
from datetime import datetime
import fcntl
from itertools import batched
import json
import os
from pathlib import Path
import re
import resource
import signal
import shutil
import sqlite3
import stat
import subprocess
import sys
import tempfile
import time
from typing import BinaryIO

from ..core.atomic_file import rename_new
from .backtest_job import STRATEGY_JOB_ERRORS, die_with_parent
from .backtest_queue import POLL_SECONDS, queue_busy
from .backtest_review import REVIEW_SCHEMA

REPO = Path(__file__).resolve().parents[3]
SCHEMA = REPO / "sql/backtest-queue.sql"
SCHEMA_READY = REPO / "sql/backtest-queue-ready.sql"
DEFAULT_LEASE_SECONDS = 15
CANCELLED_ERROR = "job_cancelled"
_EXECUTION_ARTIFACT = re.compile(
    r"(?:(?:lease|publishing)-([1-9][0-9]{0,18})\.lock|run-([1-9][0-9]{0,18})-([0-2])-.+)"
)


def open_queue(directory: Path, *, timeout: float = 5):
    directory.mkdir(exist_ok=True)
    db = sqlite3.connect(
        directory / "jobs.sqlite3", timeout=timeout, isolation_level="IMMEDIATE"
    )
    try:
        db.execute("PRAGMA foreign_keys=ON")
        if not db.execute(SCHEMA_READY.read_text()).fetchone()[0]:
            db.executescript(SCHEMA.read_text())
    except BaseException:
        db.close()
        raise
    return db


@contextmanager
def worker_lock(directory):
    # Exclude older workers and directory replacement before opening or
    # migrating the queue. Current workers can share its lifetime lock.
    with (directory / "worker.lock").open("a+") as lock:
        fcntl.flock(lock, fcntl.LOCK_SH | fcntl.LOCK_NB)
        yield


def clock_ms():
    return time.time_ns() // 1_000_000


def guard_path(directory: Path, job_id: int) -> Path:
    # Claim, recovery and publication resolve this name under the queue write
    # lock. A crash on either side of COMMIT can leave the same locked inode
    # in the publishing phase. Never create a second guard in that case.
    path = directory / f"lease-{job_id}.lock"
    publishing = directory / f"publishing-{job_id}.lock"
    try:
        publishing.lstat()
    except FileNotFoundError:
        return path
    try:
        path.lstat()
    except FileNotFoundError:
        return publishing
    raise FileExistsError("conflicting backtest execution guards")


def open_guard(path, *, create=False):
    def open_local(name, flags):
        # A replaced path (including a FIFO) must not block the worker.
        flags |= os.O_NOFOLLOW | os.O_NONBLOCK
        if create:
            flags |= os.O_CREAT
        return os.open(name, flags, 0o600)

    return open(path, "rb", opener=open_local)


def check_guard(guard, path):
    current = path.lstat()
    if not stat.S_ISREG(current.st_mode) or not os.path.samestat(
        current, os.fstat(guard.fileno())
    ):
        raise OSError("backtest execution guard replaced")


def move_guard(guard, job_id, *, publishing):
    # Re-resolve after cleanup. An out-of-band replacement must not publish
    # this attempt or let rename overwrite a competing file. A retry can
    # already hold the intended name after COMMIT rolled back.
    directory = Path(guard.name).parent
    source = guard_path(directory, job_id)
    check_guard(guard, source)
    phase = "publishing" if publishing else "lease"
    target = directory / f"{phase}-{job_id}.lock"
    if source != target:
        rename_new(source, target)
        check_guard(guard, target)
    return target


def remove_idle_guard(guard, path):
    # This must be an independent open, never a duplicate of an inherited FD.
    try:
        fcntl.flock(guard, fcntl.LOCK_EX | fcntl.LOCK_NB)
    except BlockingIOError:
        # A live worker or a surviving execution process still owns the lock.
        return False
    try:
        check_guard(guard, path)
    except FileNotFoundError:
        # Publication and recovery may both have opened the same guard. The
        # other cleaner already removed it before we acquired the lock.
        return False
    path.unlink()
    return True


def recovery_candidates(db, directory):
    now = clock_ms()
    candidates = {
        job_id
        for (job_id,) in db.execute(
            """SELECT id FROM jobs LEFT JOIN job_leases ON job_id=id
           WHERE status='running' AND (expires_at_ms IS NULL OR expires_at_ms<=?1)
           UNION ALL
           SELECT job_id FROM job_leases CROSS JOIN jobs ON id=job_id
           WHERE expires_at_ms<=?1 AND status='failed' AND error=?2""",
            (now, CANCELLED_ERROR),
        )
    }
    # A worker can die before removing the publishing guard. Find it, older
    # scratch files and unleased cancellations without scanning terminal history.
    artifact_jobs = {}
    with os.scandir(directory) as entries:
        for entry in entries:
            match = _EXECUTION_ARTIFACT.fullmatch(entry.name)
            if not match:
                continue
            guard_id, scratch_id, attempt = match.groups()
            job_id = int(guard_id or scratch_id)
            if job_id >= 2**63 or job_id in candidates:
                continue
            if guard_id and entry.is_file(follow_symlinks=False):
                artifact_jobs.setdefault(job_id, set()).add(None)
            if scratch_id and entry.is_dir(follow_symlinks=False):
                artifact_jobs.setdefault(job_id, set()).add(int(attempt))
    for ids in batched(artifact_jobs, 128):
        placeholders = ",".join("?" for _ in ids)
        for job_id, attempt in db.execute(
            f"""SELECT id,attempt FROM jobs LEFT JOIN job_leases ON job_id=id
                WHERE id IN ({placeholders}) AND job_id IS NULL
                AND status NOT IN ('queued','running')""",
            ids,
        ):
            attempts = artifact_jobs[job_id]
            if None in attempts or attempt in attempts:
                candidates.add(job_id)
    return candidates


def remove_abandoned_runs(directory, attempts):
    if not attempts:
        return
    # Scan after checking the guards. An engine could still have created its
    # run directory during discovery. BEGIN IMMEDIATE prevents a new claim.
    paths = []
    with os.scandir(directory) as entries:
        for entry in entries:
            match = _EXECUTION_ARTIFACT.fullmatch(entry.name)
            if not match or match[2] is None:
                continue
            _, job_id, attempt = match.groups()
            if attempts.get(int(job_id)) == int(attempt) and entry.is_dir(
                follow_symlinks=False
            ):
                paths.append(entry.path)
    for path in paths:
        shutil.rmtree(path)


def recover(db, directory):
    candidates = recovery_candidates(db, directory)
    if not candidates:
        return
    # The shared lifetime lock excludes the old single-worker format. Recheck
    # each candidate inside the write transaction before inspecting its lock.
    with db:
        db.execute("BEGIN IMMEDIATE")
        now = clock_ms()
        abandoned = {}
        for job_id in sorted(candidates):
            row = db.execute(
                """SELECT attempt, status FROM jobs LEFT JOIN job_leases ON job_id=id
                   WHERE id=?1 AND (status='running' OR (status='failed' AND error=?2)
                         OR (job_id IS NULL AND status NOT IN ('queued','running')))
                     AND (expires_at_ms IS NULL OR expires_at_ms<=?3)""",
                (job_id, CANCELLED_ERROR, now),
            ).fetchone()
            if row is None:
                continue
            attempt, status = row
            path = guard_path(directory, job_id)
            try:
                guard = open_guard(path)
            except FileNotFoundError:
                guard = None
            with guard if guard is not None else nullcontext():
                if guard is not None and not remove_idle_guard(guard, path):
                    continue
                abandoned[job_id] = attempt
                if status == "running":
                    db.execute(
                        """UPDATE jobs SET status=CASE attempt WHEN 1 THEN 'queued' ELSE 'failed' END,
                           error=CASE attempt WHEN 1 THEN NULL ELSE 'worker_lost_twice' END
                           WHERE id=?""",
                        (job_id,),
                    )
                db.execute("DELETE FROM job_leases WHERE job_id=?", (job_id,))
        remove_abandoned_runs(directory, abandoned)


@dataclass
class Claim:
    job_id: int
    request: str
    attempt: int
    guard: BinaryIO


def claim(db, directory, lease_seconds, *, stop_requested=None):
    if (
        db.execute("SELECT 1 FROM jobs WHERE status='queued' LIMIT 1").fetchone()
        is None
    ):
        return None
    guard = None
    try:
        with db:
            db.execute("BEGIN IMMEDIATE")
            if stop_requested is not None and stop_requested():
                return None
            with closing(
                db.execute("SELECT id FROM jobs WHERE status='queued' ORDER BY id")
            ) as queued:
                for (job_id,) in queued:
                    path = guard_path(directory, job_id)
                    guard = open_guard(path, create=True)
                    try:
                        fcntl.flock(guard, fcntl.LOCK_EX | fcntl.LOCK_NB)
                    except BlockingIOError:
                        # A child surviving rollback can still hold this lock.
                        guard.close()
                        continue
                    move_guard(guard, job_id, publishing=False)
                    break
                else:
                    return None
            request, attempt = db.execute(
                """UPDATE jobs SET status='running', attempt=attempt+1 WHERE id=?
                   RETURNING request, attempt""",
                (job_id,),
            ).fetchone()
            db.execute(
                # An older worker can requeue a job after rollback while
                # leaving the previous lease row. The queued state and guard
                # are authoritative for this new attempt.
                """INSERT INTO job_leases(job_id,expires_at_ms) VALUES (?,?)
                   ON CONFLICT(job_id) DO UPDATE SET expires_at_ms=excluded.expires_at_ms""",
                (job_id, clock_ms() + lease_seconds * 1_000),
            )
            if stop_requested is not None and stop_requested():
                db.rollback()
                guard.close()
                return None
    except BaseException:
        # Do not unlink on rollback. The transaction no longer serializes
        # claimants and another worker may already have opened this inode.
        if guard is not None:
            guard.close()
        raise
    return Claim(job_id, request, attempt, guard)


def renew(db, claims, lease_seconds):
    lost = []
    with db:
        db.execute("BEGIN IMMEDIATE")
        expires_at = clock_ms() + lease_seconds * 1_000
        for job in claims:
            if job.guard.closed:
                lost.append(job.job_id)
                continue
            # Expiry allows recovery only once the guard is free. A delayed
            # owner with the same attempt and the guard can still renew.
            update = db.execute(
                """UPDATE job_leases SET expires_at_ms=? WHERE job_id=?
                   AND EXISTS (SELECT 1 FROM jobs WHERE id=job_id AND status='running' AND attempt=?)""",
                (expires_at, job.job_id, job.attempt),
            )
            if not update.rowcount:
                lost.append(job.job_id)
    return lost


@dataclass
class Running:
    process: subprocess.Popen
    result: Path
    scratch: tempfile.TemporaryDirectory
    deadline: float


def launch(root, claim, timeout, memory_mb):
    scratch = tempfile.TemporaryDirectory(
        dir=root, prefix=f"run-{claim.job_id}-{claim.attempt}-"
    )
    try:
        return launch_engine(scratch, claim, timeout, memory_mb)
    except BaseException:
        try:
            scratch.cleanup()
        except OSError as exc:
            # The caller can publish launch_failed only if no scratch remains.
            # Keep the running row and lease for recovery after a storage fault.
            raise RuntimeError("backtest launch cleanup failed") from exc
        raise


def launch_engine(scratch, claim, timeout, memory_mb):
    work = Path(scratch.name)
    (work / "request.json").write_text(claim.request)
    result = work / "result.json"
    worker_pid = os.getpid()
    guard_fd = claim.guard.fileno()

    def limit_child():
        die_with_parent(worker_pid)
        limit = memory_mb * 1024 * 1024
        resource.setrlimit(resource.RLIMIT_AS, (limit, limit))

    # Do not let a service supervisor's broker or vendor configuration
    # reach the replay process or the indicator helper it launches.
    allowed = (
        "PATH",
        "LANG",
        "LC_ALL",
        "TZ",
        "TMPDIR",
        "LD_LIBRARY_PATH",
        "PYTHONPATH",
        "PYTHONDONTWRITEBYTECODE",
        "PYTHONNOUSERSITE",
        "FERTILE_RESEARCH_ROOT",
        "FERTILE_DATA_ROOT",
        "FINANCE_STRATEGY_BIN",
        "FINANCE_TEST_INDICATOR_SOURCE",
    )
    env = dict(
        {name: os.environ[name] for name in allowed if name in os.environ},
        FINANCE_WORKER_PID=str(worker_pid),
        FINANCE_JOB_GUARD_FD=str(guard_fd),
        OPENBLAS_NUM_THREADS="1",
        OMP_NUM_THREADS="1",
        RAYON_NUM_THREADS="2",
    )
    with (work / "execution.log").open("w") as log:
        process = subprocess.Popen(
            [
                sys.executable,
                "-m",
                "fertile_finance.backtest_job",
                str(work / "request.json"),
                str(result),
            ],
            cwd=REPO,
            env=env,
            stdout=log,
            stderr=subprocess.STDOUT,
            start_new_session=True,
            preexec_fn=limit_child,
            # The engine also passes this descriptor to its indicator helper.
            pass_fds=(guard_fd,),
        )
    return Running(process, result, scratch, time.monotonic() + timeout)


def cancelled(db, claim):
    return (
        db.execute(
            "SELECT 1 FROM jobs WHERE id=? AND attempt=? AND status='failed' AND error=?",
            (claim.job_id, claim.attempt, CANCELLED_ERROR),
        ).fetchone()
        is not None
    )


def finish(db, claim, status, summary=None, error=None, *, review=None, scratch=None):
    if claim.guard.closed:
        return False
    path = None
    with db:
        # In rollback-journal mode a reader can block an IMMEDIATE transaction
        # at COMMIT. Acquire that lock up front, before deleting any files.
        # In WAL mode readers keep their old snapshot and cannot block COMMIT.
        db.execute("BEGIN EXCLUSIVE")
        update = db.execute(
            """UPDATE jobs SET status=?,summary=?,error=? WHERE id=? AND status='running'
               AND attempt=? AND EXISTS (
                   SELECT 1 FROM job_leases WHERE job_id=jobs.id
               )""",
            (status, summary, error, claim.job_id, claim.attempt),
        )
        was_cancelled = not update.rowcount and cancelled(db, claim)
        if update.rowcount and status == "succeeded" and review is not None:
            write_review(db, claim.job_id, review)
        if update.rowcount or was_cancelled:
            released = db.execute(
                "DELETE FROM job_leases WHERE job_id=?", (claim.job_id,)
            )
            if released.rowcount:
                path = guard_path(Path(claim.guard.name).parent, claim.job_id)
                check_guard(claim.guard, path)
        if scratch is not None:
            scratch.cleanup()
        # Remove the active lease name atomically, retaining the same flock.
        # If COMMIT fails, recovery must still find a surviving child's guard.
        publishing = (
            move_guard(claim.guard, claim.job_id, publishing=True) if path else None
        )
    if publishing is not None:
        # Pin the original inode across close and relock. LOCK_UN would also
        # unlock the engine's inherited description, even if a helper survived.
        with open_guard(publishing) as probe:
            if not os.path.sameopenfile(claim.guard.fileno(), probe.fileno()):
                raise OSError("backtest execution guard replaced")
            claim.guard.close()
            remove_idle_guard(probe, publishing)
    outcome = (
        status if update.rowcount else ("cancelled" if was_cancelled else "lease_lost")
    )
    print(f"job={claim.job_id} {outcome}", flush=True)
    return bool(update.rowcount)


def write_review(db, job_id, review):
    # Publish review and the successful terminal state in the same fenced transaction.
    db.execute(
        "INSERT INTO backtest_reviews(job_id,schema,series,bars_reason) VALUES (?,?,?,?)",
        (
            job_id,
            review["schema"],
            json.dumps(
                {
                    key: review.get(key)
                    for key in (
                        "account_kind",
                        "price_basis",
                        "equity",
                        "benchmark_title",
                        "benchmark_reason",
                    )
                },
                allow_nan=False,
            ),
            review.get("bars_reason"),
        ),
    )
    db.executemany(
        """INSERT INTO backtest_review_orders(job_id,kind,sequence,instrument_id,session,reason,detail)
           VALUES (?,?,?,?,?,?,?)""",
        (
            (
                job_id,
                kind,
                sequence,
                row["instrument_id"],
                row.get("execution_session"),
                row.get("reason"),
                json.dumps({**row, "sequence": sequence}, allow_nan=False),
            )
            for kind, key in (("fill", "fills"), ("blocked", "blocked"))
            for sequence, row in enumerate(review[key], 1)
        ),
    )
    db.executemany(
        "INSERT INTO backtest_review_bars(job_id,instrument_id,session,detail) VALUES (?,?,?,?)",
        (
            (job_id, instrument_id, row["session"], json.dumps(row, allow_nan=False))
            for instrument_id, bars in review["bars"].items()
            for row in bars
        ),
    )


def checked_review(review):
    if (
        not isinstance(review, dict)
        or review.get("schema") != REVIEW_SCHEMA
        or not isinstance(review.get("equity"), list)
        or not isinstance(review.get("bars"), dict)
        or review.get("bars_reason") not in (None, "source_not_allowed", "no_bars")
        or (review.get("bars_reason") is not None and review["bars"])
    ):
        raise ValueError("invalid review")
    for key in ("fills", "blocked"):
        if not isinstance(review.get(key), list) or any(
            not isinstance(row, dict)
            or not isinstance(row.get("instrument_id"), str)
            or any(
                row.get(field) is not None and not isinstance(row[field], str)
                for field in ("execution_session", "reason")
            )
            for row in review[key]
        ):
            raise ValueError("invalid review orders")
    for bars in review["bars"].values():
        if not isinstance(bars, list):
            raise ValueError("invalid review bars")
        sessions = [
            row.get("session") if isinstance(row, dict) else None for row in bars
        ]
        if any(not isinstance(day, str) for day in sessions) or len(sessions) != len(
            set(sessions)
        ):
            raise ValueError("invalid review bar sessions")
    # Check the sidecar before taking the queue write lock. A non-finite
    # number or unpaired surrogate would fail serialization or SQLite binding.
    json.dumps(review, allow_nan=False, ensure_ascii=False).encode("utf-8")
    return review


def kill_job(process):
    if process.poll() is None:
        try:
            os.killpg(process.pid, signal.SIGKILL)
        except ProcessLookupError:
            pass
    process.wait()


def cancelled_attempts(db, jobs):
    # At most 16 local attempts per worker.
    placeholders = ",".join("?" for _ in jobs)
    return set(
        db.execute(
            f"""SELECT id,attempt FROM jobs WHERE id IN ({placeholders})
                AND status='failed' AND error=?""",
            (*jobs, CANCELLED_ERROR),
        )
    )


@dataclass
class _Pending:
    """An engine is no longer running. Only its fenced publication can retry."""

    status: str
    summary: str | None = None
    error: str | None = None
    review: dict | None = None
    scratch: tempfile.TemporaryDirectory | None = None


def reap(db, jobs, *, stop=False):
    if not jobs:
        return
    # Even an exclusive database lock must not delay a local deadline or an
    # isolated shutdown. Recheck cancellations on the next readable snapshot.
    blocked = None
    cancellations = None
    single_cancelled = False
    try:
        if len(jobs) == 1:
            single_cancelled = cancelled(db, next(iter(jobs.values()))[0])
        else:
            cancellations = cancelled_attempts(db, jobs)
    except sqlite3.OperationalError as exc:
        if not queue_busy(exc):
            raise
        blocked = exc

    # Poll every engine before trying the first write. A busy first result
    # must never hide the cancellation or deadline of a later process.
    ready = []
    for job_id, (row, job) in jobs.items():
        if isinstance(job, _Pending):
            ready.append((row, job, None))
            continue
        was_cancelled = (
            single_cancelled
            if cancellations is None
            else (job_id, row.attempt) in cancellations
        )
        code = job.process.poll()
        if was_cancelled or (stop and code is None):
            kill_job(job.process)
            error = CANCELLED_ERROR if was_cancelled else "worker_stopped"
            job = _Pending("failed", error=error, scratch=job.scratch)
            jobs[job_id] = (row, job)
        elif code is None:
            if time.monotonic() < job.deadline:
                continue
            job = _Pending(*job_result(job, code), scratch=job.scratch)
            jobs[job_id] = (row, job)
        ready.append((row, job, code))

    if blocked is not None:
        raise blocked
    for row, job, code in ready:
        if not isinstance(job, _Pending):
            # Parse large result files one at a time, once per attempt.
            job = _Pending(*job_result(job, code), scratch=job.scratch)
            jobs[row.job_id] = (row, job)
        finish(
            db,
            row,
            job.status,
            job.summary,
            job.error,
            review=job.review,
            scratch=job.scratch,
        )
        del jobs[row.job_id]
        row.guard.close()


def summary_time(value: str) -> tuple[datetime, int]:
    # datetime truncates sub-microsecond digits. Keep the whole fractional
    # second for comparison because the API uses chrono with ns precision.
    match = re.fullmatch(
        r"([0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2})"
        r"(?:\.([0-9]{1,9}))?(Z|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])",
        value,
    )
    if not match:
        raise ValueError("invalid summary timestamp")
    seconds, fraction, zone = match.groups()
    return datetime.fromisoformat(seconds + zone), int((fraction or "").ljust(9, "0"))


def check_summary(result: dict) -> None:
    """Validate the wire fields required by finance-api's BacktestSummary."""
    labels = {"run_id", "strategy", "instrument", "currency"}
    counts = {"total_orders", "total_positions"}
    reports = {"research", "run_manifest", "strategy_report"}
    fields = labels | counts | reports | {"start", "end", "generated_at", "pnl"}
    if result.keys() - fields:
        raise ValueError("unknown summary field")
    if not all(isinstance(result[k], str) and result[k] for k in labels):
        raise ValueError("invalid summary label")
    if not all(type(result[k]) is int and 0 <= result[k] < 2**64 for k in counts):
        raise ValueError("invalid summary count")
    summary_time(result["generated_at"])
    if summary_time(result["start"]) > summary_time(result["end"]):
        raise ValueError("reversed summary interval")
    pnl = result["pnl"]
    if not re.fullmatch(r"-?[0-9]+(?:\.[0-9]+)?", pnl):
        raise ValueError("invalid pnl")
    # rust_decimal stores a 96-bit coefficient and a scale of at most 28.
    whole, _, fraction = pnl.removeprefix("-").partition(".")
    if len(fraction) > 28 or int(whole + fraction) >= 2**96:
        raise ValueError("pnl exceeds decimal precision")
    for key in reports:
        required = result["strategy"] == "StrategyBundle" and key != "research"
        if (required or result.get(key) is not None) and not isinstance(
            result.get(key), dict
        ):
            raise ValueError("invalid summary report")


def job_result(job, code):
    if code is None:
        kill_job(job.process)
        return "timed_out", None, "job_timeout", None
    if code:
        # The job reads only local market data and configuration. Forward
        # its final diagnostic lines rather than accumulating unbounded logs.
        log = job.result.parent / "execution.log"
        try:
            with log.open("rb") as file:
                size = file.seek(0, os.SEEK_END)
                file.seek(max(0, size - 2048))
                print(
                    file.read(2048).decode(errors="replace"),
                    file=sys.stderr,
                    flush=True,
                )
        except OSError as exc:
            print(f"engine diagnostics unavailable: {exc}", file=sys.stderr, flush=True)
        return "failed", None, "engine_failed", None
    try:
        result = json.loads(job.result.read_text())
        if not isinstance(result, dict):
            raise ValueError("invalid result")
        research_error = result.get("research_error")
        strategy_error = result.get("strategy_error")
        if research_error is not None and research_error not in {
            "invalid_instrument",
            "license_denied",
            "no_data",
            "invalid_date",
            "invalid_source",
            "invalid_bar",
            "missing_sessions",
            "insufficient_history",
            "invalid_parameters",
            "execution_audit_failed",
        }:
            raise ValueError("invalid research error")
        if strategy_error is not None and (
            research_error is not None or strategy_error not in STRATEGY_JOB_ERRORS
        ):
            raise ValueError("invalid strategy error")
        job_error = research_error or strategy_error
        if job_error is not None:
            return "failed", None, job_error, None
        review = checked_review(result.pop("review")) if "review" in result else None
        check_summary(result)
        summary = json.dumps(result, allow_nan=False, ensure_ascii=False)
        summary.encode("utf-8")
    except (OSError, ValueError, KeyError, TypeError, RecursionError):
        return "failed", None, "invalid_result", None
    return "succeeded", summary, None, review


def run_worker(
    root,
    concurrency,
    timeout,
    memory_mb,
    *,
    isolated=False,
    lease_seconds=DEFAULT_LEASE_SECONDS,
):
    directory = root / "finance-state/backtests"
    (root / "finance-state").mkdir(exist_ok=True)
    directory.mkdir(exist_ok=True)
    with worker_lock(directory), ExitStack() as stack:
        db = None
        jobs = {}
        stopping = False

        def stop(*_):
            nonlocal stopping
            stopping = True

        signal.signal(signal.SIGTERM, stop)
        signal.signal(signal.SIGINT, stop)
        heartbeat_interval = lease_seconds / 3
        recovery_interval = min(1, heartbeat_interval)
        next_heartbeat = time.monotonic() + heartbeat_interval
        next_recovery = 0
        busy = False
        try:
            while not stopping or jobs:
                try:
                    if db is None:
                        # Bound each SQLite wait well below one polling interval.
                        db = stack.enter_context(
                            closing(open_queue(directory, timeout=0.025))
                        )
                    # A short conflict may clear in time for a due heartbeat.
                    # Keep polling engines first, even on isolated shutdown.
                    publication_busy = None
                    try:
                        reap(db, jobs, stop=isolated and stopping)
                    except sqlite3.OperationalError as exc:
                        if not queue_busy(exc):
                            raise
                        publication_busy = exc
                    if time.monotonic() >= next_heartbeat:
                        if jobs:
                            lost = renew(
                                db, (row for row, _ in jobs.values()), lease_seconds
                            )
                            for job_id in lost:
                                row, job = jobs[job_id]
                                if isinstance(job, _Pending):
                                    # No running process. Retry only finish(),
                                    # which fences late cancellation and loss.
                                    continue
                                kill_job(job.process)
                                # finish checks the attempt and lease again and
                                # releases a cancelled lease in the same transaction.
                                jobs[job_id] = (
                                    row,
                                    _Pending(
                                        "failed",
                                        error="lease_lost",
                                        scratch=job.scratch,
                                    ),
                                )
                        next_heartbeat = time.monotonic() + heartbeat_interval
                    if publication_busy is not None:
                        raise publication_busy
                    if not stopping and time.monotonic() >= next_recovery:
                        recover(db, directory)
                        if not next_recovery:
                            print("finance-backtest-worker ready", flush=True)
                        next_recovery = time.monotonic() + recovery_interval
                    while not stopping and len(jobs) < concurrency:
                        row = claim(
                            db,
                            directory,
                            lease_seconds,
                            stop_requested=lambda: stopping,
                        )
                        if row is None:
                            break
                        if stopping and isolated:
                            # A signal can also arrive while COMMIT is in flight.
                            jobs[row.job_id] = (
                                row,
                                _Pending("failed", error="worker_stopped"),
                            )
                            break
                        try:
                            job = launch(directory, row, timeout, memory_mb)
                        except (OSError, subprocess.SubprocessError) as exc:
                            print(f"job launch failed: {exc}", file=sys.stderr)
                            jobs[row.job_id] = (
                                row,
                                _Pending("failed", error="launch_failed"),
                            )
                        except BaseException:
                            # This claim is not yet in jobs for the finalizer.
                            row.guard.close()
                            raise
                        else:
                            jobs[row.job_id] = (row, job)
                            print(
                                f"job={row.job_id} attempt={row.attempt} running pid={job.process.pid}",
                                flush=True,
                            )
                except sqlite3.OperationalError as exc:
                    if not queue_busy(exc):
                        raise
                    if not busy:
                        print(
                            "backtest queue busy, retrying", file=sys.stderr, flush=True
                        )
                    busy = True
                else:
                    busy = False
                time.sleep(POLL_SECONDS)
        finally:
            for row, job in jobs.values():
                # A post-COMMIT file error may occur after closing our FD.
                with closing(row.guard):
                    if not isinstance(job, _Pending):
                        kill_job(job.process)
                    if job.scratch is not None:
                        job.scratch.cleanup()


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--concurrency", default=os.getenv("FINANCE_WORKER_CONCURRENCY", "1"), type=int
    )
    parser.add_argument(
        "--timeout", default=os.getenv("FINANCE_JOB_TIMEOUT_SECONDS", "600"), type=int
    )
    parser.add_argument(
        "--memory-mb", default=os.getenv("FINANCE_JOB_MEMORY_MB", "8192"), type=int
    )
    parser.add_argument(
        "--lease-seconds",
        default=os.getenv("FINANCE_WORKER_LEASE_SECONDS", str(DEFAULT_LEASE_SECONDS)),
        type=int,
    )
    parser.add_argument(
        "--isolated",
        action="store_true",
        help="require explicit data roots and stop active jobs on shutdown",
    )
    args = parser.parse_args()
    if args.isolated and not all(
        Path(os.getenv(name, "")).is_absolute()
        for name in ("FERTILE_DATA_ROOT", "FERTILE_RESEARCH_ROOT")
    ):
        parser.error(
            "isolated worker requires explicit absolute data and research roots"
        )
    root = Path(os.getenv("FERTILE_DATA_ROOT", "/home/box/fertile/data"))
    if (
        not root.is_absolute()
        or not 1 <= args.concurrency <= 16
        or not 1 <= args.timeout <= 3600
        or not 1 <= args.lease_seconds <= 3600
        or not 128 <= args.memory_mb <= 65536
    ):
        parser.error(
            "invalid data root, concurrency (1..16), timeout or lease (1..3600 s), or memory cap (128..65536 MiB)"
        )
    run_worker(
        root,
        args.concurrency,
        args.timeout,
        args.memory_mb,
        isolated=args.isolated,
        lease_seconds=args.lease_seconds,
    )


if __name__ == "__main__":
    main()
