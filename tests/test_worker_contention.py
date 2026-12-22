"""Exercise the worker against real SQLite readers, writers and process locks."""

from contextlib import closing
import fcntl
import json
import os
from pathlib import Path
import signal
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch

from fertile_finance.runtime import worker
from test_backtest_review_worker import SUMMARY
from test_worker_leases import ENGINE


class QueueContentionTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.directory = self.root / "finance-state" / "backtests"
        self.directory.parent.mkdir()
        self.db = self.enterContext(closing(worker.open_queue(self.directory)))
        self.other = self.enterContext(closing(worker.open_queue(self.directory)))
        self.insert(1)

    def insert(self, job_id):
        with self.db:
            self.db.execute(
                "INSERT INTO jobs(idem,request) VALUES (?,?)",
                (str(job_id), json.dumps({"id": job_id})),
            )

    def rows(self):
        return self.db.execute(
            "SELECT status, attempt, error FROM jobs ORDER BY id"
        ).fetchall()

    def fixture(self, *, running=False):
        self.db.execute("PRAGMA busy_timeout=0")
        row = worker.claim(self.db, self.directory, 1)
        assert row is not None
        self.addCleanup(row.guard.close)
        scratch = TemporaryDirectory(dir=self.directory, prefix=f"run-{row.job_id}-1-")
        self.addCleanup(scratch.cleanup)
        result = Path(scratch.name) / "result.json"
        result.write_text(
            json.dumps(
                SUMMARY
                | {
                    "review": {
                        "schema": worker.REVIEW_SCHEMA,
                        "equity": [],
                        "fills": [{"instrument_id": "SYN.XNYS"}],
                        "blocked": [],
                        "bars": {"SYN.XNYS": [{"session": "2025-01-01"}]},
                    }
                }
            )
        )
        process = subprocess.Popen(
            [
                sys.executable,
                "-c",
                "import signal; signal.pause()" if running else "pass",
            ],
            start_new_session=True,
        )
        self.addCleanup(worker.kill_job, process)
        if not running:
            process.wait(timeout=5)
        return row, worker.Running(process, result, scratch, time.monotonic() + 60)

    def assert_held(self, row, job):
        self.assertFalse(row.guard.closed)
        self.assertTrue(job.result.is_file())
        with worker.open_guard(worker.guard_path(self.directory, row.job_id)) as guard:
            with self.assertRaises(BlockingIOError):
                fcntl.flock(guard, fcntl.LOCK_EX | fcntl.LOCK_NB)

    def assert_clean(self):
        self.assertEqual(self.db.execute("SELECT * FROM job_leases").fetchall(), [])
        self.assertEqual(list(self.directory.glob("lease-*.lock")), [])
        self.assertEqual(list(self.directory.glob("lease-*.publishing")), [])
        self.assertEqual(list(self.directory.glob("publishing-*.lock")), [])
        self.assertEqual(list(self.directory.glob("run-*")), [])

    def check_publication(self, status, error=None):
        row, job = self.fixture(running=status == "timed_out")
        jobs = {1: (row, job)}
        before = ("running", None, 1)
        if error == worker.CANCELLED_ERROR:
            with self.other:
                self.other.execute(
                    "UPDATE jobs SET status='failed',error='job_cancelled'"
                )
            # The API commits cancellation first. The lease stays until cleanup.
            before = ("failed", error, 1)
        elif error == "invalid_result":
            job.result.write_text("{}")
        elif status == "timed_out":
            job.deadline = 0
        self.other.execute("PRAGMA busy_timeout=0")
        snapshot = (
            "SELECT status,error,job_id FROM jobs LEFT JOIN job_leases ON id=job_id"
        )
        cleanup = job.scratch.cleanup

        def observe():
            self.assert_held(row, job)
            try:
                current = self.other.execute(snapshot).fetchone()
            except sqlite3.OperationalError as exc:
                self.assertEqual(exc.sqlite_errorcode, sqlite3.SQLITE_BUSY)
            else:
                self.assertEqual(current, before)
            cleanup()

        with patch.object(job.scratch, "cleanup", side_effect=observe) as clean:
            worker.reap(self.db, jobs)
            clean.assert_called_once()
        self.assertEqual(self.other.execute(snapshot).fetchone(), (status, error, None))
        self.assertEqual(self.rows(), [(status, 1, error)])
        self.assertEqual(jobs, {})
        self.assert_clean()

    def test_success_visible_only_after_cleanup(self):
        self.check_publication("succeeded")

    def test_failure_visible_only_after_cleanup(self):
        self.check_publication("failed", "invalid_result")

    def test_timeout_visible_only_after_cleanup(self):
        self.check_publication("timed_out", "job_timeout")

    def test_cancelled_lease_released_only_after_cleanup(self):
        self.check_publication("failed", worker.CANCELLED_ERROR)

    def test_wal_observer_sees_previous_snapshot_during_cleanup(self):
        self.assertEqual(
            self.db.execute("PRAGMA journal_mode=WAL").fetchone(), ("wal",)
        )
        self.check_publication("succeeded")

    def test_cleanup_failure_rolls_back_review_and_leaves_renewable_attempt(self):
        row, job = self.fixture()
        jobs = {1: (row, job)}
        with self.other:
            self.other.execute("UPDATE job_leases SET expires_at_ms=0")
        with patch.object(worker, "job_result", wraps=worker.job_result) as result:
            with (
                patch.object(job.scratch, "cleanup", side_effect=PermissionError),
                self.assertRaises(PermissionError),
            ):
                worker.reap(self.db, jobs)
            self.assertFalse(self.db.in_transaction)
            self.assert_held(row, job)
            self.assertIsNone(
                self.other.execute("SELECT * FROM backtest_reviews").fetchone()
            )
            worker.recover(self.other, self.directory)
            self.assertEqual(self.rows(), [("running", 1, None)])
            self.assertEqual(worker.renew(self.db, [row], 1), [])
            worker.reap(self.db, jobs)
            result.assert_called_once()
        self.assertEqual(self.rows(), [("succeeded", 1, None)])
        self.assert_clean()

    def test_commit_error_keeps_inherited_guard_discoverable_for_recovery(self):
        row, job = self.fixture()
        with self.other:
            self.other.execute("UPDATE job_leases SET expires_at_ms=0")

        def deny_commit(action, statement, *_):
            if action == sqlite3.SQLITE_TRANSACTION and statement == "COMMIT":
                return sqlite3.SQLITE_DENY
            return sqlite3.SQLITE_OK

        child = subprocess.Popen(
            [sys.executable, "-c", "import signal; signal.pause()"],
            pass_fds=(row.guard.fileno(),),
            start_new_session=True,
        )
        self.addCleanup(worker.kill_job, child)
        original = os.fstat(row.guard.fileno())
        try:
            self.db.set_authorizer(deny_commit)
            try:
                with self.assertRaises(sqlite3.DatabaseError) as ctx:
                    worker.reap(self.db, {1: (row, job)})
                self.assertEqual(ctx.exception.sqlite_errorcode, sqlite3.SQLITE_AUTH)
            finally:
                self.db.set_authorizer(None)
            row.guard.close()
            self.assertFalse(self.db.in_transaction)
            self.assertFalse(job.result.parent.exists())
            self.assertTrue(
                os.path.samestat(original, worker.guard_path(self.directory, 1).stat())
            )
            self.assertIsNone(
                self.other.execute("SELECT * FROM backtest_reviews").fetchone()
            )
            worker.recover(self.other, self.directory)
            self.assertEqual(self.rows(), [("running", 1, None)])
            self.assertIsNone(worker.claim(self.other, self.directory, 1))
            self.assertIsNone(child.poll())
        finally:
            worker.kill_job(child)
        worker.recover(self.other, self.directory)
        self.assertEqual(self.rows(), [("queued", 1, None)])
        self.assert_clean()

    def interrupt_publication(self, boundary):
        # An abrupt exit skips rollback and TemporaryDirectory finalizers.
        child = """
import os
from pathlib import Path
import sys
from tempfile import TemporaryDirectory
from unittest.mock import patch
from fertile_finance.runtime import worker

directory = Path(sys.argv[1])
db = worker.open_queue(directory)
row = worker.claim(db, directory, 60)
assert row is not None
scratch = TemporaryDirectory(dir=directory, prefix=f'run-1-{row.attempt}-')
def interrupt(sql):
    if sql == 'COMMIT':
        os._exit(23)
def unlink(path):
    if path.name == 'publishing-1.lock':
        os._exit(24)
    raise AssertionError(path)
if sys.argv[2] == 'before':
    db.set_trace_callback(interrupt)
with patch.object(Path, 'unlink', unlink):
    worker.finish(db, row, 'succeeded', summary='{}', scratch=scratch)
"""
        proc = subprocess.run(
            [sys.executable, "-B", "-c", child, str(self.directory), boundary],
            timeout=5,
        )
        self.assertEqual(proc.returncode, 23 if boundary == "before" else 24)
        self.assertEqual(list(self.directory.glob("run-*")), [])
        self.assertEqual(list(self.directory.glob("lease-*.lock")), [])
        self.assertTrue((self.directory / "publishing-1.lock").is_file())

    def test_process_exit_after_commit_retains_result_and_recovers_guard(self):
        self.interrupt_publication("after")
        self.assertEqual(self.rows(), [("succeeded", 1, None)])
        worker.recover(self.other, self.directory)
        self.assertEqual(self.rows(), [("succeeded", 1, None)])
        self.assertEqual(
            self.db.execute("SELECT summary FROM jobs").fetchone(), ("{}",)
        )
        self.assert_clean()

    def test_process_exit_between_cleanup_and_commit_recovers_only_once(self):
        for attempt in (1, 2):
            self.interrupt_publication("before")
            worker.recover(self.other, self.directory)
            self.assertEqual(self.rows(), [("running", attempt, None)])
            self.assertIsNone(worker.claim(self.other, self.directory, 1))
            with self.other:
                self.other.execute("UPDATE job_leases SET expires_at_ms=0")
            worker.recover(self.other, self.directory)
            self.assert_clean()
            if attempt == 1:
                self.assertEqual(self.rows(), [("queued", 1, None)])
        self.assertEqual(self.rows(), [("failed", 2, "worker_lost_twice")])
        self.assertIsNone(self.db.execute("SELECT summary FROM jobs").fetchone()[0])

    def test_claim_reuses_publishing_guard_only_after_unlock(self):
        path = self.directory / "publishing-1.lock"
        with worker.open_guard(path, create=True) as held:
            fcntl.flock(held, fcntl.LOCK_EX)
            original = os.fstat(held.fileno())
            self.assertIsNone(worker.claim(self.db, self.directory, 1))
            self.assertEqual(self.rows(), [("queued", 0, None)])
            self.assertEqual(list(self.directory.glob("lease-*.lock")), [])
        row = worker.claim(self.db, self.directory, 1)
        assert row is not None
        with row.guard:
            self.assertTrue(os.path.samestat(original, os.fstat(row.guard.fileno())))
            self.assertTrue((self.directory / "lease-1.lock").is_file())
            self.assertTrue(
                worker.finish(self.db, row, "failed", error="engine_failed")
            )
        self.assert_clean()

    def test_conflicting_or_replaced_guard_cannot_publish_or_remove_another_lock(self):
        row, job = self.fixture()
        original = Path(row.guard.name)
        moved = original.rename(self.directory / "publishing-1.lock")
        with worker.open_guard(original, create=True) as other:
            fcntl.flock(other, fcntl.LOCK_EX)
            jobs = {1: (row, job)}
            with self.assertRaises(FileExistsError):
                worker.reap(self.db, jobs)
            moved.unlink()
            with self.assertRaisesRegex(OSError, "guard replaced"):
                worker.reap(self.db, jobs)
            self.assertTrue(os.path.samestat(os.fstat(other.fileno()), original.stat()))
            self.assertEqual(self.rows(), [("running", 1, None)])
            self.assertTrue(job.result.is_file())

    def test_repeated_cancelled_finish_cannot_remove_a_replacement_guard(self):
        row, job = self.fixture()
        with self.other:
            self.other.execute("UPDATE jobs SET status='failed',error='job_cancelled'")
        self.assertFalse(worker.finish(self.db, row, "succeeded", scratch=job.scratch))
        self.assert_clean()
        path = worker.guard_path(self.directory, 1)
        with worker.open_guard(path, create=True) as other:
            fcntl.flock(other, fcntl.LOCK_EX)
            self.assertFalse(worker.finish(self.db, row, "succeeded"))
            self.assertTrue(os.path.samestat(os.fstat(other.fileno()), path.stat()))
            self.assertEqual(self.rows(), [("failed", 1, worker.CANCELLED_ERROR)])

    def check_guard_change_during_cleanup(self, replace):
        row, job = self.fixture()
        cleanup = job.scratch.cleanup
        active = Path(row.guard.name)
        target = active if replace else self.directory / "publishing-1.lock"
        replacements = []

        def change_guard():
            cleanup()
            if replace:
                active.rename(active.with_suffix(".old"))
            replacement = self.enterContext(target.open("xb"))
            fcntl.flock(replacement, fcntl.LOCK_EX | fcntl.LOCK_NB)
            replacements.append(replacement)

        with (
            patch.object(job.scratch, "cleanup", side_effect=change_guard),
            self.assertRaises(OSError),
        ):
            worker.reap(self.db, {1: (row, job)})
        self.assert_unpublished()
        replacement = replacements.pop()
        self.assertTrue(os.path.samestat(os.fstat(replacement.fileno()), target.stat()))

    def assert_unpublished(self):
        self.assertFalse(self.db.in_transaction)
        self.assertEqual(
            self.other.execute(
                "SELECT status,attempt,summary,error,job_id FROM jobs LEFT JOIN job_leases ON id=job_id"
            ).fetchone(),
            ("running", 1, None, None, 1),
        )
        self.assertIsNone(
            self.other.execute("SELECT * FROM backtest_reviews").fetchone()
        )

    def test_replaced_active_guard_during_cleanup_rolls_back_before_commit(self):
        self.check_guard_change_during_cleanup(True)

    def test_conflicting_target_during_cleanup_is_not_overwritten(self):
        self.check_guard_change_during_cleanup(False)

    def test_target_created_at_rename_is_not_overwritten(self):
        row, job = self.fixture()
        rename = worker.rename_new
        competing = []

        def race(source, target):
            owner = self.enterContext(target.open("xb"))
            fcntl.flock(owner, fcntl.LOCK_EX | fcntl.LOCK_NB)
            competing.append(os.fstat(owner.fileno()))
            rename(source, target)

        with (
            patch.object(worker, "rename_new", side_effect=race),
            self.assertRaises(FileExistsError),
        ):
            worker.reap(self.db, {1: (row, job)})
        self.assert_unpublished()
        target = self.directory / "publishing-1.lock"
        self.assertTrue(os.path.samestat(competing.pop(), target.stat()))
        self.assertTrue(
            os.path.samestat(os.fstat(row.guard.fileno()), Path(row.guard.name).stat())
        )

    def test_guard_replaced_during_rename_blocks_commit(self):
        row, job = self.fixture()
        rename = worker.rename_new

        def replace(source, target):
            rename(source, target)
            target.rename(target.with_suffix(".old"))
            target.touch()

        with (
            patch.object(worker, "rename_new", side_effect=replace),
            self.assertRaisesRegex(OSError, "guard replaced"),
        ):
            worker.reap(self.db, {1: (row, job)})
        self.assert_unpublished()
        self.assertTrue((self.directory / "publishing-1.lock").is_file())

    def test_recovery_opens_guard_just_before_publisher_removes_it(self):
        row, job = self.fixture()
        target = self.directory / "publishing-1.lock"
        unlink = Path.unlink
        open_guard = worker.open_guard

        def publisher_finishes(path):
            observer = open_guard(path)
            unlink(path)
            row.guard.close()
            return observer

        def recover_concurrently(path):
            self.assertEqual(path, target)
            with patch.object(
                worker, "open_guard", side_effect=publisher_finishes
            ) as opened:
                worker.recover(self.other, self.directory)
                opened.assert_called_once_with(target)

        with patch.object(Path, "unlink", recover_concurrently):
            worker.reap(self.db, {1: (row, job)})
        self.assertEqual(self.rows(), [("succeeded", 1, None)])
        self.assert_clean()

    def check_inherited_guard_after_commit(self, cancelled):
        row, job = self.fixture()
        if cancelled:
            with self.other:
                self.other.execute(
                    "UPDATE jobs SET status='failed',error='job_cancelled'"
                )
        original = os.fstat(row.guard.fileno())
        child = subprocess.Popen(
            [sys.executable, "-c", "import signal; signal.pause()"],
            pass_fds=(row.guard.fileno(),),
            start_new_session=True,
        )
        status = ("failed", 1, "job_cancelled") if cancelled else ("succeeded", 1, None)
        try:
            worker.reap(self.db, {1: (row, job)})
            self.assertTrue(row.guard.closed)
            self.assertEqual(self.rows(), [status])
            self.assertIsNone(self.other.execute("SELECT * FROM job_leases").fetchone())
            self.assertFalse(job.result.parent.exists())
            self.assertEqual(list(self.directory.glob("lease-*.lock")), [])
            worker.recover(self.other, self.directory)
            path = self.directory / "publishing-1.lock"
            self.assertTrue(os.path.samestat(original, path.stat()))
            with worker.open_guard(path) as observer:
                with self.assertRaises(BlockingIOError):
                    fcntl.flock(observer, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.assertIsNone(child.poll())
        finally:
            worker.kill_job(child)
        worker.recover(self.other, self.directory)
        self.assertEqual(self.rows(), [status])
        self.assertEqual(
            self.other.execute("SELECT count(*) FROM backtest_reviews").fetchone(),
            (0 if cancelled else 1,),
        )
        self.assert_clean()

    def test_success_keeps_guard_for_a_surviving_child(self):
        self.check_inherited_guard_after_commit(False)

    def test_cancellation_keeps_guard_for_a_surviving_child(self):
        self.check_inherited_guard_after_commit(True)

    def test_recovery_can_remove_guard_between_publisher_close_and_relock(self):
        row, job = self.fixture()
        path = self.directory / "publishing-1.lock"
        flock = fcntl.flock

        def recover_first(guard, flags):
            self.assertTrue(row.guard.closed)
            self.assertTrue(os.path.samestat(os.fstat(guard.fileno()), path.stat()))
            with patch.object(fcntl, "flock", flock):
                worker.recover(self.other, self.directory)
            self.assertFalse(path.exists())
            flock(guard, flags)

        with patch.object(fcntl, "flock", side_effect=recover_first) as lock:
            worker.reap(self.db, {1: (row, job)})
            lock.assert_called_once()
        self.assertEqual(self.rows(), [("succeeded", 1, None)])
        self.assert_clean()

    def test_replacement_guard_cannot_be_removed_at_post_commit_reopen(self):
        row, job = self.fixture()
        path = self.directory / "publishing-1.lock"
        open_guard = worker.open_guard

        def reopen(target):
            self.assertFalse(row.guard.closed)
            self.assertEqual(target, path)
            path.rename(path.with_suffix(".old"))
            path.touch()
            return open_guard(path)

        with (
            patch.object(worker, "open_guard", side_effect=reopen),
            self.assertRaisesRegex(OSError, "guard replaced"),
        ):
            worker.reap(self.db, {1: (row, job)})
        self.assertTrue(path.is_file())
        self.assertEqual(self.rows(), [("succeeded", 1, None)])

    def test_replacement_after_relock_cannot_be_unlinked(self):
        row, job = self.fixture()
        path = self.directory / "publishing-1.lock"
        flock = fcntl.flock

        def replace(guard, flags):
            flock(guard, flags)
            path.rename(path.with_suffix(".old"))
            path.touch()

        with (
            patch.object(fcntl, "flock", side_effect=replace),
            self.assertRaisesRegex(OSError, "guard replaced"),
        ):
            worker.reap(self.db, {1: (row, job)})
        self.assertTrue(path.is_file())
        self.assertEqual(self.rows(), [("succeeded", 1, None)])

    def test_recovery_does_not_block_on_or_remove_a_fifo_guard(self):
        row, job = self.fixture()
        worker.reap(self.db, {1: (row, job)})
        path = self.directory / "publishing-1.lock"
        os.mkfifo(path)
        # A matching abandoned run also makes recovery inspect the guard.
        scratch = self.directory / "run-1-1-abandoned"
        scratch.mkdir()
        open_file = os.open

        def checked_open(name, flags, mode):
            self.assertTrue(flags & os.O_NONBLOCK)
            return open_file(name, flags, mode)

        with (
            patch.object(os, "open", side_effect=checked_open),
            self.assertRaisesRegex(OSError, "guard replaced"),
        ):
            worker.recover(self.other, self.directory)
        self.assertTrue(path.is_fifo())
        self.assertTrue(scratch.exists())
        self.assertEqual(self.rows(), [("succeeded", 1, None)])

    def test_post_commit_unlink_error_survives_shutdown_and_recovery(self):
        with (
            patch.object(worker.signal, "signal"),
            patch.object(worker.time, "sleep", side_effect=[None, AssertionError]),
            patch.object(worker, "launch", side_effect=OSError("launch failed")),
            patch.object(Path, "unlink", side_effect=PermissionError("unlink denied")),
            self.assertRaisesRegex(PermissionError, "unlink denied"),
        ):
            worker.run_worker(self.root, 1, 30, 128)
        self.assertTrue((self.directory / "publishing-1.lock").is_file())
        self.assertEqual(self.rows(), [("failed", 1, "launch_failed")])
        worker.recover(self.other, self.directory)
        self.assertEqual(self.rows(), [("failed", 1, "launch_failed")])
        self.assert_clean()

    def test_busy_at_commit_retries_with_the_same_publishing_guard(self):
        row, job = self.fixture()
        jobs = {1: (row, job)}
        cleanup = job.scratch.cleanup
        pending = []

        def keep_statement_open():
            cleanup()
            # An unconsumed RETURNING on this connection blocks COMMIT
            # even after an EXCLUSIVE transaction has excluded other writers.
            pending.append(self.db.execute("UPDATE jobs SET idem=idem RETURNING id"))

        with patch.object(worker, "job_result", wraps=worker.job_result) as result:
            with (
                patch.object(job.scratch, "cleanup", side_effect=keep_statement_open),
                self.assertRaises(sqlite3.OperationalError) as ctx,
            ):
                worker.reap(self.db, jobs)
            self.assertEqual(ctx.exception.sqlite_errorcode, sqlite3.SQLITE_BUSY)
            pending.pop().close()
            self.assert_unpublished()
            target = self.directory / "publishing-1.lock"
            self.assertTrue(
                os.path.samestat(os.fstat(row.guard.fileno()), target.stat())
            )
            self.assertEqual(worker.renew(self.db, [row], 1), [])
            worker.reap(self.db, jobs)
            result.assert_called_once()
        self.assertEqual(self.rows(), [("succeeded", 1, None)])
        self.assertEqual(
            self.other.execute("SELECT count(*) FROM backtest_reviews").fetchone(), (1,)
        )
        self.assert_clean()

    def test_due_heartbeat_survives_busy_publication_and_late_cancellation(self):
        row, job = self.fixture()
        handlers = {}
        tick = 0
        finish = worker.finish

        def contend(*args, **kwargs):
            # Each competing transaction ends before this tick's heartbeat.
            with self.other:
                if tick == 1:
                    self.other.execute("BEGIN")
                    self.other.execute("SELECT * FROM jobs").fetchall()
                elif tick == 2:
                    self.other.execute("BEGIN IMMEDIATE")
                return finish(*args, **kwargs)

        def advance(_):
            nonlocal tick
            tick += 1
            self.assertLessEqual(tick, 4)
            clock.return_value = tick
            if tick == 1:
                handlers[signal.SIGTERM]()
                with self.other:
                    self.other.execute("UPDATE job_leases SET expires_at_ms=0")
            elif tick == 2:
                self.assert_held(row, job)
                expires = self.other.execute(
                    "SELECT expires_at_ms FROM job_leases"
                ).fetchone()
                self.assertGreater(expires[0], 0)
                with self.other:
                    self.other.execute(
                        "UPDATE jobs SET status='failed',error='job_cancelled'"
                    )
            elif tick == 3:
                self.assert_held(row, job)

        with (
            patch.object(worker.signal, "signal", side_effect=handlers.__setitem__),
            patch.object(worker, "open_queue", return_value=self.other_connection()),
            patch.object(worker, "claim", return_value=row),
            patch.object(worker, "launch", return_value=job) as launch,
            patch.object(worker, "job_result", wraps=worker.job_result) as result,
            patch.object(worker, "finish", side_effect=contend),
            patch.object(worker.time, "monotonic", return_value=0) as clock,
            patch.object(worker.time, "sleep", side_effect=advance),
        ):
            worker.run_worker(self.root, 1, 30, 128, lease_seconds=1)
        launch.assert_called_once()
        result.assert_called_once()
        self.assertEqual(self.rows(), [("failed", 1, worker.CANCELLED_ERROR)])
        self.assertIsNone(self.db.execute("SELECT * FROM backtest_reviews").fetchone())
        self.assert_clean()

    def test_busy_commit_rolls_back_review_and_keeps_the_original_result(self):
        row, job = self.fixture()
        jobs = {1: (row, job)}
        # A rollback-journal reader allows BEGIN IMMEDIATE and all DML but
        # prevents COMMIT. A guard unlinked inside the transaction is unsafe.
        self.other.execute("BEGIN")
        self.other.execute("SELECT * FROM jobs").fetchall()
        with patch.object(worker, "job_result", wraps=worker.job_result) as result:
            for _ in range(2):
                with self.assertRaises(sqlite3.OperationalError) as ctx:
                    worker.reap(self.db, jobs)
                self.assertEqual(ctx.exception.sqlite_errorcode, sqlite3.SQLITE_BUSY)
                self.assertFalse(self.db.in_transaction)
                self.assertEqual(self.rows(), [("running", 1, None)])
                self.assert_held(row, job)
                self.assertIn(1, jobs)
                self.assertIsNone(
                    self.db.execute("SELECT * FROM backtest_reviews").fetchone()
                )
            self.other.rollback()
            with self.other:
                self.other.execute("UPDATE job_leases SET expires_at_ms=0")
            worker.recover(self.other, self.directory)
            self.assertEqual(self.rows(), [("running", 1, None)])
            worker.reap(self.db, jobs)
            result.assert_called_once()
        self.assertEqual(jobs, {})
        self.assertEqual(self.rows(), [("succeeded", 1, None)])
        for table in (
            "backtest_reviews",
            "backtest_review_orders",
            "backtest_review_bars",
        ):
            self.assertEqual(
                self.db.execute(f"SELECT count(*) FROM {table}").fetchone(), (1,)
            )
        self.assert_clean()

    def test_writer_does_not_block_other_cancellations_or_late_cancel_fencing(self):
        self.insert(2)
        row, job = self.fixture()
        other, active = self.fixture(running=True)
        jobs = {1: (row, job), 2: (other, active)}
        with self.other:
            self.other.execute(
                "UPDATE jobs SET status='failed',error='job_cancelled' WHERE id=2"
            )
        self.other.execute("BEGIN IMMEDIATE")
        with self.assertRaises(sqlite3.OperationalError):
            worker.reap(self.db, jobs)
        self.assertEqual(active.process.poll(), -signal.SIGKILL)
        self.assert_held(row, job)
        self.assert_held(other, active)
        with self.other:
            self.other.execute(
                "UPDATE jobs SET status='failed',error='job_cancelled' WHERE id=1"
            )
        worker.reap(self.db, jobs)
        self.assertEqual(self.rows(), [("failed", 1, "job_cancelled")] * 2)
        self.assertIsNone(self.db.execute("SELECT * FROM backtest_reviews").fetchone())
        self.assert_clean()

    def test_exclusive_lock_does_not_postpone_deadline_or_turn_timeout_into_engine_failure(
        self,
    ):
        row, job = self.fixture(running=True)
        job.deadline = 0
        jobs = {1: (row, job)}
        self.other.execute("BEGIN EXCLUSIVE")
        with self.assertRaises(sqlite3.OperationalError):
            worker.reap(self.db, jobs)
        self.assertEqual(job.process.poll(), -signal.SIGKILL)
        self.assert_held(row, job)
        self.other.rollback()
        worker.reap(self.db, jobs)
        self.assertEqual(self.rows(), [("timed_out", 1, "job_timeout")])
        self.assert_clean()

    def test_recover_cleans_only_matching_post_commit_artifacts(self):
        with self.db:
            self.db.execute("UPDATE jobs SET status='succeeded',attempt=1,summary='{}'")
        guard = worker.guard_path(self.directory, 1)
        current = self.directory / "run-1-1-orphan"
        other = self.directory / "run-1-2-unrelated"
        current.mkdir()
        other.mkdir()
        with worker.open_guard(guard, create=True) as owner:
            fcntl.flock(owner, fcntl.LOCK_EX)
            worker.recover(self.db, self.directory)
            self.assertTrue(current.is_dir())
        worker.recover(self.db, self.directory)
        self.assertTrue(other.is_dir())
        self.assertFalse(guard.exists())
        self.assertFalse(current.exists())
        self.assertEqual(self.rows(), [("succeeded", 1, None)])

    def test_launch_failed_is_retried_as_a_commit_only(self):
        handlers = {}

        def fail_launch(*args):
            self.other.execute("BEGIN IMMEDIATE")
            raise OSError("synthetic failure")

        ticks = 0

        def next_tick(*args):
            nonlocal ticks
            ticks += 1
            self.assertLess(ticks, 5)
            if ticks == 2:
                handlers[signal.SIGTERM]()
                self.other.rollback()

        with (
            patch.object(worker.signal, "signal", side_effect=handlers.__setitem__),
            patch.object(worker, "launch", side_effect=fail_launch) as launch,
            patch.object(worker.time, "sleep", side_effect=next_tick),
            patch.object(worker, "open_queue", return_value=self.other_connection()),
        ):
            worker.run_worker(self.root, 1, 30, 128)
        launch.assert_called_once()
        self.assertEqual(self.rows(), [("failed", 1, "launch_failed")])
        self.assert_clean()

    def test_launch_and_cleanup_failure_leave_the_lease_for_recovery(self):
        with (
            patch.object(worker.signal, "signal"),
            patch.object(
                worker.subprocess, "Popen", side_effect=OSError("launch failed")
            ),
            patch.object(
                worker.shutil, "rmtree", side_effect=OSError("cleanup failed")
            ),
            patch.object(
                worker.time, "sleep", side_effect=AssertionError("unexpected retry")
            ),
            self.assertRaisesRegex(RuntimeError, "launch cleanup failed") as ctx,
        ):
            worker.run_worker(self.root, 1, 30, 128)
        self.assertIsInstance(ctx.exception.__cause__, OSError)
        self.assert_unpublished()
        self.assertEqual(len(list(self.directory.glob("run-1-1-*"))), 1)
        with self.other:
            self.other.execute("UPDATE job_leases SET expires_at_ms=0")
        worker.recover(self.other, self.directory)
        self.assertEqual(self.rows(), [("queued", 1, None)])
        self.assert_clean()

    def other_connection(self):
        db = worker.open_queue(self.directory)
        db.execute("PRAGMA busy_timeout=0")
        return db

    def test_permanent_error_is_not_retried_based_on_its_message(self):
        with (
            patch.object(worker.signal, "signal"),
            patch.object(
                worker,
                "claim",
                side_effect=sqlite3.OperationalError("database is locked"),
            ) as claim,
            patch.object(
                worker.time, "sleep", side_effect=AssertionError("unexpected retry")
            ),
            self.assertRaisesRegex(sqlite3.OperationalError, "locked"),
        ):
            worker.run_worker(self.root, 1, 30, 128)
        claim.assert_called_once()

    def test_pinned_snapshot_retries_only_in_a_supervised_engine(self):
        from fertile_finance.runtime.strategy_backtest_job import (
            ResearchError,
            _pinned_bytes,
        )

        queue = self.directory / "jobs.sqlite3"
        digest = "a" * 64
        with self.db:
            self.db.execute(
                "INSERT INTO strategy_backtest_snapshots VALUES (?,?)",
                (digest, b"pinned"),
            )
        self.other.execute("BEGIN EXCLUSIVE")
        connect = sqlite3.connect
        reads = []

        def read(*args, **kwargs):
            if len(reads) == 2:
                self.other.rollback()
            db = connect(*args, **(kwargs | {"timeout": 0}))
            reads.append(db)
            return db

        with (
            patch.object(sqlite3, "connect", side_effect=read),
            patch.dict(os.environ, {"FINANCE_WORKER_PID": ""}),
        ):
            with self.assertRaises(ResearchError) as ctx:
                _pinned_bytes(digest, None, queue)
            self.assertEqual(ctx.exception.code, "strategy_snapshot_missing")
            self.assertEqual(len(reads), 1)
            os.environ["FINANCE_WORKER_PID"] = str(os.getppid())
            self.assertEqual(_pinned_bytes(digest, None, queue), b"pinned")
        self.assertEqual(len(reads), 3)
        for db in reads:
            with self.assertRaises(sqlite3.ProgrammingError):
                db.execute("SELECT 1")

    def start_worker(self, *, isolated=False):
        package = self.root / "engine" / "fertile_finance"
        package.mkdir(parents=True, exist_ok=True)
        (package / "__init__.py").touch()
        (package / "backtest_job.py").write_text(ENGINE)
        self.gate = self.directory / "fixture-gate"
        self.audit = self.directory / "fixture-executions.jsonl"
        self.log = self.root / "worker.log"
        with self.log.open("w") as log:
            process = subprocess.Popen(
                [
                    sys.executable,
                    "-B",
                    "-c",
                    "from pathlib import Path; import sys; from fertile_finance.runtime import worker; "
                    "root = Path(sys.argv[1]); worker.REPO = root / 'engine'; "
                    "worker.run_worker(root, 2, 30, 128, lease_seconds=1, isolated=sys.argv[2]=='True')",
                    str(self.root),
                    str(isolated),
                ],
                env={
                    "PYTHONPATH": str(worker.REPO / "python"),
                    "PYTHONDONTWRITEBYTECODE": "1",
                },
                stdout=log,
                stderr=subprocess.STDOUT,
            )

        def stop():
            self.other.rollback()
            self.gate.touch()
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)

        self.addCleanup(stop)
        return process

    def wait(self, check, timeout=3):
        deadline = time.monotonic() + timeout
        while time.monotonic() < deadline:
            if check():
                return
            time.sleep(0.02)
        self.fail(self.log.read_text())

    def engines(self):
        if not self.audit.exists():
            return []
        return [
            json.loads(line)[2] for line in self.audit.read_text().splitlines() if line
        ]

    def test_busy_startup_can_stop_without_claiming(self):
        self.other.execute("BEGIN EXCLUSIVE")
        process = self.start_worker()
        self.wait(lambda: "queue busy" in self.log.read_text())
        process.terminate()
        self.assertEqual(process.wait(timeout=3), 0)
        self.other.rollback()
        self.assertEqual(self.rows(), [("queued", 0, None)])
        self.assert_clean()

    def check_stop_during_claim(self, boundary, *, isolated=False):
        db = self.other_connection()
        handlers = {}
        reached = False

        def stop_on_statement(sql):
            nonlocal reached
            if not reached and sql.startswith(boundary):
                handlers[signal.SIGTERM]()
                reached = True

        db.set_trace_callback(stop_on_statement)
        with (
            patch.object(worker.signal, "signal", side_effect=handlers.__setitem__),
            patch.object(worker, "open_queue", return_value=db),
            patch.object(worker, "launch", side_effect=AssertionError("late launch")),
            patch.object(
                worker.time, "sleep", side_effect=lambda _: self.assertTrue(reached)
            ),
        ):
            worker.run_worker(self.root, 1, 30, 128, isolated=isolated)
        self.assertTrue(reached)
        self.assertEqual(self.db.execute("SELECT * FROM job_leases").fetchall(), [])

    def test_shutdown_while_acquiring_the_queue_does_not_start_an_engine(self):
        self.check_stop_during_claim("BEGIN IMMEDIATE")
        self.assertEqual(self.rows(), [("queued", 0, None)])

    def test_shutdown_before_claim_commit_does_not_consume_an_attempt(self):
        self.check_stop_during_claim("INSERT INTO job_leases")
        self.assertEqual(self.rows(), [("queued", 0, None)])

    def test_isolated_shutdown_during_commit_settles_the_claim_without_launch(self):
        self.check_stop_during_claim("COMMIT", isolated=True)
        self.assertEqual(self.rows(), [("failed", 1, "worker_stopped")])
        self.assert_clean()

    def test_claim_defers_without_leaving_a_guard_or_counting_an_attempt(self):
        self.other.execute("BEGIN IMMEDIATE")
        process = self.start_worker()
        self.wait(lambda: "queue busy" in self.log.read_text())
        self.assertIn("finance-backtest-worker ready", self.log.read_text())
        self.assertEqual(self.rows(), [("queued", 0, None)])
        self.assert_clean()
        self.other.rollback()
        self.wait(lambda: len(self.engines()) == 1)
        self.gate.touch()
        process.terminate()
        self.assertEqual(process.wait(timeout=5), 0)
        self.assertEqual(self.rows(), [("succeeded", 1, None)])
        self.assert_clean()

    def test_busy_claim_commit_releases_the_guard_without_consuming_an_attempt(self):
        self.db.execute("PRAGMA busy_timeout=0")
        self.other.execute("BEGIN")
        self.other.execute("SELECT * FROM jobs").fetchall()
        with self.assertRaises(sqlite3.OperationalError) as ctx:
            worker.claim(self.db, self.directory, 1)
        self.assertEqual(ctx.exception.sqlite_errorcode, sqlite3.SQLITE_BUSY)
        self.assertFalse(self.db.in_transaction)
        self.assertEqual(self.rows(), [("queued", 0, None)])
        self.assertEqual(self.db.execute("SELECT * FROM job_leases").fetchall(), [])
        # The rolled-back transaction no longer serializes other claimants.
        # They must be able to lock and reuse the very same inode.
        with worker.open_guard(worker.guard_path(self.directory, 1)) as guard:
            fcntl.flock(guard, fcntl.LOCK_EX | fcntl.LOCK_NB)
            self.other.rollback()
            self.assertIsNone(worker.claim(self.other, self.directory, 1))
            inode = os.fstat(guard.fileno()).st_ino
        row = worker.claim(self.other, self.directory, 1)
        if row is None:
            self.fail("the rolled-back claim must remain available")
        with row.guard:
            self.assertEqual(os.fstat(row.guard.fileno()).st_ino, inode)
            self.assertEqual(row.attempt, 1)
            self.assertTrue(
                worker.finish(self.other, row, "failed", error="job_timeout")
            )
        self.assert_clean()

    def test_recovery_and_claim_wait_for_writer_without_consuming_an_attempt(self):
        with self.db:
            self.db.execute("UPDATE jobs SET status='running',attempt=1")
        self.insert(2)
        self.other.execute("BEGIN IMMEDIATE")
        process = self.start_worker()
        self.wait(lambda: "queue busy" in self.log.read_text())
        self.assertEqual(self.engines(), [])
        self.assertEqual(self.rows(), [("running", 1, None), ("queued", 0, None)])
        self.other.rollback()
        self.wait(lambda: len(self.engines()) == 2)
        self.gate.touch()
        process.terminate()
        self.assertEqual(process.wait(timeout=5), 0)
        self.assertEqual(self.rows(), [("succeeded", 2, None), ("succeeded", 1, None)])
        self.assert_clean()

    def test_busy_renewal_and_normal_shutdown_preserve_both_attempts(self):
        self.insert(2)
        self.insert(3)
        process = self.start_worker()
        self.wait(lambda: len(self.engines()) == 2)
        self.other.execute("BEGIN IMMEDIATE")
        self.wait(lambda: "queue busy" in self.log.read_text())
        self.assertIsNone(process.poll())
        self.assertTrue(all(Path(f"/proc/{pid}").exists() for pid in self.engines()))
        process.terminate()
        self.gate.touch()
        self.wait(
            lambda: all(not Path(f"/proc/{pid}").exists() for pid in self.engines())
        )
        self.assertEqual(len(list(self.directory.glob("run-*"))), 2)
        self.other.rollback()
        self.assertEqual(process.wait(timeout=5), 0)
        self.assertEqual(
            self.rows(), [("succeeded", 1, None)] * 2 + [("queued", 0, None)]
        )
        self.assertEqual(len(self.engines()), 2)
        self.assert_clean()

    def test_isolated_stop_kills_active_engine_before_exclusive_lock_is_released(self):
        process = self.start_worker(isolated=True)
        self.wait(lambda: len(self.engines()) == 1)
        engine = self.engines()[0]
        self.other.execute("BEGIN EXCLUSIVE")
        self.wait(lambda: "queue busy" in self.log.read_text())
        process.terminate()
        self.wait(lambda: not Path(f"/proc/{engine}").exists())
        self.other.rollback()
        self.assertEqual(process.wait(timeout=5), 0)
        self.assertEqual(self.rows(), [("failed", 1, "worker_stopped")])
        self.assert_clean()

    def test_worker_kill_before_publish_recovers_once_after_lock_release(self):
        process = self.start_worker()
        self.wait(lambda: len(self.engines()) == 1)
        self.other.execute("BEGIN IMMEDIATE")
        self.gate.touch()
        self.wait(lambda: "queue busy" in self.log.read_text())
        self.wait(lambda: not Path(f"/proc/{self.engines()[0]}").exists())
        process.kill()
        process.wait(timeout=5)
        with self.other:
            self.other.execute("UPDATE job_leases SET expires_at_ms=0")
        follower = self.start_worker()
        self.wait(lambda: self.rows() == [("succeeded", 2, None)])
        follower.terminate()
        self.assertEqual(follower.wait(timeout=5), 0)
        self.assertEqual(len(self.engines()), 2)
        self.assert_clean()
