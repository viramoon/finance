"""Local process tests. The engine stub emits fixed JSON for generated jobs."""

from contextlib import closing
from dataclasses import replace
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
from types import SimpleNamespace
import unittest
from unittest.mock import patch

from fertile_finance.runtime import worker


ENGINE = """
import json
import os
from pathlib import Path
import sys
import time

request, result = map(Path, sys.argv[1:])
job = json.loads(request.read_text())['id']
queue = request.parent.parent
guard = queue / f'lease-{job}.lock'
descriptors = (os.readlink(fd) for fd in Path('/proc/self/fd').iterdir() if fd.is_symlink())
assert str(guard) in descriptors, 'engine did not inherit its execution lock'
with (queue / 'fixture-executions.jsonl').open('a') as audit:
    audit.write(json.dumps([job, os.getppid(), os.getpid()]) + '\\n')
while not (queue / 'fixture-gate').exists():
    time.sleep(0.01)
result.write_text(json.dumps({
    'run_id': str(job), 'strategy': 'Synthetic', 'instrument': 'SYN.XNYS',
    'start': '2025-01-01T00:00:00Z', 'end': '2025-01-02T00:00:00Z',
    'total_orders': 0, 'total_positions': 0, 'pnl': '0', 'currency': 'USD',
    'generated_at': '2025-01-03T00:00:00Z',
}))
"""


INDICATOR_ENGINE = """
from contextlib import closing
import os
from fertile_finance import __path__ as package_paths

package_paths.append(os.environ["FINANCE_TEST_INDICATOR_SOURCE"])
from fertile_finance.strategy_indicators import RustIndicatorEvaluator

with closing(RustIndicatorEvaluator()) as evaluator:
    evaluator._request({"action": "start", "series": 0, "id": "indicator.sma@1.0.0",
                        "params": {"period": 2}, "output": "value"})
"""

INDICATOR_HELPER = """
import json
import os
from pathlib import Path
import sys
import time

assert sys.argv[1:] == ["evaluate-indicators"]
assert json.loads(sys.stdin.readline())["action"] == "start"
root = Path(__file__).parent
ready = root / "helper-ready"
pending = ready.with_suffix(".tmp")
pending.write_text(json.dumps([os.getpid(), os.getppid()]))
pending.replace(ready)
# Deliberately outlive the engine without depending on pipe EOF or parent-death signals.
while not (root / "helper-release").exists():
    time.sleep(0.01)
"""


class WorkerLeaseTests(unittest.TestCase):
    def setUp(self):
        root = self.enterContext(TemporaryDirectory(dir="/tmp"))
        self.root = Path(root)
        self.directory = self.root / "finance-state" / "backtests"
        self.directory.parent.mkdir()
        self.db = self.enterContext(closing(worker.open_queue(self.directory)))
        self.log_paths = []

    def insert_jobs(self, count):
        with self.db:
            self.db.executemany(
                "INSERT INTO jobs(idem,request) VALUES (?,?)",
                (
                    (f"fixture-{job_id}", json.dumps({"id": job_id}))
                    for job_id in range(1, count + 1)
                ),
            )

    def test_renewed_lease_and_stale_owner_fencing(self):
        self.insert_jobs(1)
        with (
            closing(worker.open_queue(self.directory)) as other,
            patch.object(worker, "clock_ms") as clock,
        ):
            clock.return_value = 0
            first = worker.claim(self.db, self.directory, 1)
            assert first is not None
            self.addCleanup(first.guard.close)
            clock.return_value = 500
            self.assertEqual(worker.renew(self.db, [first], 1), [])
            clock.return_value = 1_000
            worker.recover(other, self.directory)
            self.assertIsNone(worker.claim(other, self.directory, 1))
            self.assertEqual(
                other.execute("SELECT expires_at_ms FROM job_leases").fetchone(),
                (1_500,),
            )

            first.guard.close()
            clock.return_value = 1_500
            worker.recover(other, self.directory)
            second = worker.claim(other, self.directory, 1)
            assert second is not None
            self.addCleanup(second.guard.close)
            self.assertEqual(second.attempt, 2)
            self.assertEqual(worker.renew(self.db, [first], 1), [first.job_id])
            self.assertFalse(
                worker.finish(self.db, first, "succeeded", summary='{"pnl":"1"}')
            )
            stale_attempt = replace(first, guard=second.guard)
            self.assertEqual(worker.renew(self.db, [stale_attempt], 1), [first.job_id])
            self.assertFalse(
                worker.finish(
                    self.db, stale_attempt, "succeeded", summary='{"pnl":"1"}'
                )
            )
            self.assertTrue(
                worker.finish(other, second, "succeeded", summary='{"pnl":"2"}')
            )
            self.assertEqual(
                self.db.execute("SELECT status,summary FROM jobs").fetchone(),
                ("succeeded", '{"pnl":"2"}'),
            )
            self.assertEqual(
                self.db.execute("SELECT count(*) FROM job_leases").fetchone(), (0,)
            )

    def test_held_guard_allows_late_renewal_and_completion(self):
        self.insert_jobs(1)
        with (
            closing(worker.open_queue(self.directory)) as other,
            patch.object(worker, "clock_ms") as clock,
        ):
            clock.return_value = 0
            row = worker.claim(self.db, self.directory, 1)
            assert row is not None
            self.addCleanup(row.guard.close)

            clock.return_value = 1_100
            worker.recover(other, self.directory)
            self.assertIsNone(worker.claim(other, self.directory, 1))
            self.assertEqual(worker.renew(self.db, [row], 1), [])
            self.assertEqual(
                other.execute("SELECT expires_at_ms FROM job_leases").fetchone(),
                (2_100,),
            )

            clock.return_value = 2_200
            worker.recover(other, self.directory)
            self.assertIsNone(worker.claim(other, self.directory, 1))
            self.assertTrue(
                worker.finish(self.db, row, "succeeded", summary='{"pnl":"0"}')
            )
            self.assertEqual(
                other.execute("SELECT status,attempt FROM jobs").fetchone(),
                ("succeeded", 1),
            )

    def test_expired_lease_cannot_overlap_inherited_engine_guard(self):
        self.insert_jobs(1)
        with (
            closing(worker.open_queue(self.directory)) as other,
            patch.object(worker, "clock_ms") as clock,
        ):
            clock.return_value = 0
            first = worker.claim(self.db, self.directory, 1)
            assert first is not None
            self.addCleanup(first.guard.close)
            self.assertEqual(first.attempt, 1)
            engine = subprocess.Popen(
                [sys.executable, "-c", "import signal; signal.pause()"],
                pass_fds=(first.guard.fileno(),),
            )
            try:
                first.guard.close()
                clock.return_value = 1_000
                worker.recover(other, self.directory)
                self.assertIsNone(worker.claim(other, self.directory, 1))
                self.assertEqual(
                    other.execute("SELECT status,attempt FROM jobs").fetchone(),
                    ("running", 1),
                )
            finally:
                engine.kill()
                engine.wait(timeout=5)
            worker.recover(other, self.directory)
            second = worker.claim(other, self.directory, 1)
            assert second is not None
            self.addCleanup(second.guard.close)
            self.assertEqual(second.attempt, 2)

    def test_indicator_transport_starts_without_catalog_or_native_dependencies(self):
        # An engine must be able to transfer its lease to the pipe helper
        # independently of initializing the data catalog and exchange calendar.
        source = Path(worker.__file__).resolve().parents[2]
        subprocess.run(
            [
                sys.executable,
                "-ISB",
                "-c",
                """
import os
import sys
sys.path.insert(0, sys.argv[1])
from fertile_finance.strategy_indicators import RustIndicatorEvaluator
os.environ['FINANCE_STRATEGY_BIN'] = 'relative'
try:
    RustIndicatorEvaluator()._request({'action': 'start'})
except ValueError as error:
    assert error.code == 'indicator_backend_unavailable'
else:
    raise AssertionError('invalid helper path was accepted')
""",
                str(source),
            ],
            check=True,
        )

    def test_indicator_pipe_setup_failure_reaps_child_and_closes_both_ends(self):
        from fertile_finance.core.research_errors import ResearchError
        from fertile_finance.domain.strategy_indicators import RustIndicatorEvaluator

        evaluator = RustIndicatorEvaluator()
        with (
            patch.dict(os.environ, {"FINANCE_STRATEGY_BIN": "/synthetic/helper"}),
            patch.object(subprocess, "Popen") as start,
            patch.object(os, "set_blocking", side_effect=[None, OSError("pipe")]),
            self.assertRaisesRegex(ResearchError, "Could not start"),
        ):
            evaluator._request({"action": "start"})
        child = start.return_value
        child.kill.assert_called_once()
        child.wait.assert_called_once()
        child.stdin.close.assert_called_once()
        child.stdout.close.assert_called_once()
        self.assertIsNone(evaluator.process)

    def test_replay_process_inherits_local_bindings_without_vendor_secrets(self):
        self.insert_jobs(1)
        self.prepare_engine(
            """import os
for name in ("OPENAI_API_KEY", "DATABENTO_API_KEY", "AWS_ACCESS_KEY_ID", "DATABASE_URL", "HTTP_PROXY"):
    if name in os.environ:
        raise SystemExit(2)
if os.environ.get("FERTILE_RESEARCH_ROOT") != "/synthetic/local-catalog":
    raise SystemExit(3)
"""
        )
        claim = worker.claim(self.db, self.directory, 30)
        assert claim is not None
        self.addCleanup(claim.guard.close)
        env = {
            "OPENAI_API_KEY": "synthetic",
            "DATABENTO_API_KEY": "synthetic",
            "AWS_ACCESS_KEY_ID": "synthetic",
            "DATABASE_URL": "synthetic",
            "HTTP_PROXY": "synthetic",
            "FERTILE_RESEARCH_ROOT": "/synthetic/local-catalog",
        }
        with (
            patch.object(worker, "REPO", self.engine_root),
            patch.dict(os.environ, env),
        ):
            engine = worker.launch(self.directory, claim, timeout=15, memory_mb=8192)
        self.addCleanup(engine.scratch.cleanup)
        self.addCleanup(worker.kill_job, engine.process)
        self.assertEqual(engine.process.wait(timeout=15), 0)

    def test_expired_lease_waits_for_indicator_helper_after_engine_kill(self):
        self.insert_jobs(1)
        self.prepare_engine(INDICATOR_ENGINE)
        helper = self.root / "indicator-helper"
        helper.write_text(f"#!{sys.executable}\n{INDICATOR_HELPER}")
        helper.chmod(0o700)
        ready = self.root / "helper-ready"
        release = self.root / "helper-release"

        def helper_exited(pid):
            try:
                return (
                    Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0]
                    == "Z"
                )
            except FileNotFoundError:
                return True

        def release_helper():
            release.touch()
            if ready.exists():
                pid, _ = json.loads(ready.read_text())
                self.wait_for(lambda: helper_exited(pid))

        env = {
            "FINANCE_STRATEGY_BIN": str(helper),
            "FINANCE_TEST_INDICATOR_SOURCE": str(
                Path(worker.__file__).resolve().parents[1]
            ),
        }
        with (
            closing(worker.open_queue(self.directory)) as other,
            patch.object(worker, "clock_ms") as clock,
        ):
            clock.return_value = 0
            first = worker.claim(self.db, self.directory, 1)
            assert first is not None
            self.addCleanup(first.guard.close)
            with (
                patch.object(worker, "REPO", self.engine_root),
                patch.dict(os.environ, env),
            ):
                engine = worker.launch(
                    self.directory, first, timeout=10, memory_mb=8192
                )
            self.addCleanup(engine.scratch.cleanup)
            self.addCleanup(worker.kill_job, engine.process)
            self.addCleanup(release_helper)

            self.wait_for(ready.is_file)
            helper_pid, engine_pid = json.loads(ready.read_text())
            self.assertEqual(engine_pid, engine.process.pid)
            first.guard.close()
            engine.process.kill()
            self.assertEqual(engine.process.wait(timeout=5), -signal.SIGKILL)
            self.assertFalse(helper_exited(helper_pid))

            clock.return_value = 1_000
            worker.recover(other, self.directory)
            self.assertEqual(
                other.execute("SELECT status,attempt FROM jobs").fetchone(),
                ("running", 1),
            )
            self.assertIsNone(worker.claim(other, self.directory, 1))

            release_helper()
            worker.recover(other, self.directory)
            second = worker.claim(other, self.directory, 1)
            assert second is not None
            self.assertIsNotNone(second)
            self.addCleanup(second.guard.close)
            self.assertEqual(second.attempt, 2)

    def test_committed_engine_failure_keeps_indicator_guard_after_worker_stops(self):
        self.insert_jobs(1)
        helper = self.root / "indicator-helper"
        helper.write_text(f"#!{sys.executable}\n{INDICATOR_HELPER}")
        helper.chmod(0o700)
        ready = self.root / "helper-ready"
        release = self.root / "helper-release"
        env = {
            "FINANCE_STRATEGY_BIN": str(helper),
            "FINANCE_TEST_INDICATOR_SOURCE": str(
                Path(worker.__file__).resolve().parents[1]
            ),
        }
        self.prepare_engine(
            f"import os\nos.environ.update({env!r})\n{INDICATOR_ENGINE}"
        )
        holder = self.start_worker()
        self.addCleanup(release.touch)
        self.wait_for(ready.is_file)
        _, engine_pid = json.loads(ready.read_text())
        original = (self.directory / "lease-1.lock").stat()
        os.kill(engine_pid, signal.SIGKILL)
        holder.terminate()
        self.assertEqual(holder.wait(timeout=5), 0)

        select = "SELECT status,error,attempt FROM jobs"
        result = ("failed", "engine_failed", 1)
        self.assertEqual(self.db.execute(select).fetchone(), result)
        self.assertEqual(self.db.execute("SELECT * FROM job_leases").fetchall(), [])
        self.assertEqual(list(self.directory.glob("run-*")), [])
        path = self.directory / "publishing-1.lock"
        with worker.open_guard(path) as observer:
            self.assertTrue(os.path.samestat(original, os.fstat(observer.fileno())))

            def released():
                try:
                    fcntl.flock(observer, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    return False
                return True

            self.assertFalse(released())
            worker.recover(self.db, self.directory)
            self.assertTrue(os.path.samestat(original, path.stat()))
            release.touch()
            self.wait_for(released)
        worker.recover(self.db, self.directory)
        self.assertFalse(path.exists())
        self.assertEqual(self.db.execute(select).fetchone(), result)

    def test_migrates_existing_queue_and_recovers_legacy_running_rows(self):
        self.insert_jobs(3)
        with self.db:
            self.db.execute("DROP TABLE job_leases")
            self.db.execute(
                "UPDATE jobs SET status='running',attempt=id WHERE id IN (1,2)"
            )
            self.db.execute(
                "UPDATE jobs SET status='succeeded',summary='{}',attempt=1 WHERE id=3"
            )
        for attempt in (1, 2):
            (self.directory / f"run-{attempt}-{attempt}-interrupted").mkdir()
        with closing(worker.open_queue(self.directory)) as reopened:
            worker.recover(reopened, self.directory)
            self.assertEqual(
                reopened.execute(
                    "SELECT status,attempt,summary,error FROM jobs ORDER BY id"
                ).fetchall(),
                [
                    ("queued", 1, None, None),
                    ("failed", 2, None, "worker_lost_twice"),
                    ("succeeded", 1, "{}", None),
                ],
            )
            self.assertEqual(list(self.directory.glob("run-*")), [])

    def test_queued_job_replaces_lease_left_by_rollback(self):
        self.insert_jobs(1)
        with self.db:
            self.db.execute("UPDATE jobs SET attempt=1 WHERE id=1")
            self.db.execute(
                "INSERT INTO job_leases(job_id,expires_at_ms) VALUES (1,9000)"
            )
        with patch.object(worker, "clock_ms", return_value=0):
            row = worker.claim(self.db, self.directory, 1)
            assert row is not None
        self.addCleanup(row.guard.close)
        self.assertEqual(row.attempt, 2)
        self.assertEqual(
            self.db.execute("SELECT expires_at_ms FROM job_leases").fetchone(), (1_000,)
        )

    def test_worker_takes_lifetime_lock_before_initializing_queue(self):
        with (
            (self.directory / "worker.lock").open("a+") as owner,
            patch.object(worker, "open_queue", wraps=worker.open_queue) as opened,
        ):
            fcntl.flock(owner, fcntl.LOCK_EX)
            with self.assertRaises(BlockingIOError):
                worker.run_worker(self.root, 1, 1, 128)
            opened.assert_not_called()

    def test_complete_queue_startup_skips_migration_while_writer_owns_lock(self):
        with self.db:
            self.db.execute("BEGIN IMMEDIATE")
            with closing(worker.open_queue(self.directory)) as reopened:
                self.assertEqual(
                    reopened.execute("PRAGMA foreign_keys").fetchone(), (1,)
                )

    def test_queue_upgrade_rolls_back_partial_schema(self):
        directory = self.root / "partial"
        directory.mkdir()
        with closing(sqlite3.connect(directory / "jobs.sqlite3")) as db:
            db.execute("CREATE TABLE jobs(id INTEGER PRIMARY KEY, status TEXT)")
            with self.assertRaises(sqlite3.OperationalError):
                worker.open_queue(directory)
            self.assertEqual(
                db.execute("SELECT name FROM sqlite_schema").fetchall(), [("jobs",)]
            )
            db.execute("DROP TABLE jobs")
        with closing(worker.open_queue(directory)) as db:
            self.assertEqual(db.execute("SELECT count(*) FROM jobs").fetchone(), (0,))

    def test_queue_initialization_failure_releases_connection(self):
        connection = sqlite3.connect(":memory:")
        self.addCleanup(connection.close)
        with (
            patch.object(worker.sqlite3, "connect", return_value=connection),
            patch.object(worker, "SCHEMA", self.directory / "absent.sql"),
            self.assertRaises(FileNotFoundError),
        ):
            worker.open_queue(self.directory)
        with self.assertRaises(sqlite3.ProgrammingError):
            connection.execute("SELECT 1")

    def test_inherited_lock_after_rollback_defers_only_its_job(self):
        self.insert_jobs(3)
        with self.db:
            self.db.execute("UPDATE jobs SET attempt=1 WHERE id=1")
            self.db.execute("INSERT INTO job_leases VALUES (1, 99)")
        with worker.open_guard(
            worker.guard_path(self.directory, 1), create=True
        ) as old:
            fcntl.flock(old, fcntl.LOCK_EX)
            for expected in (2, 3):
                next_job = worker.claim(self.db, self.directory, 1)
                assert next_job is not None
                self.addCleanup(next_job.guard.close)
                self.assertEqual(next_job.job_id, expected)
            self.assertIsNone(worker.claim(self.db, self.directory, 1))
            self.assertEqual(
                self.db.execute(
                    "SELECT status, attempt, expires_at_ms FROM jobs JOIN job_leases ON id=job_id WHERE id=1"
                ).fetchone(),
                ("queued", 1, 99),
            )
        resumed = worker.claim(self.db, self.directory, 1)
        assert resumed is not None
        self.addCleanup(resumed.guard.close)
        self.assertEqual((resumed.job_id, resumed.attempt), (1, 2))
        self.assertEqual(json.loads(resumed.request), {"id": 1})

    def test_recovery_batches_directory_cleanup_and_preserves_other_attempts(self):
        self.insert_jobs(32)
        with self.db:
            self.db.execute("UPDATE jobs SET attempt=1,status='running'")
        for job_id in range(1, 33):
            (self.directory / f"run-{job_id}-1-abandoned").mkdir()
        stale = self.directory / "run-5-2-unrelated"
        stale.mkdir()
        guarded = self.directory / "run-7-1-abandoned"
        with (
            worker.open_guard(
                worker.guard_path(self.directory, 7), create=True
            ) as guard,
            patch.object(os, "scandir", wraps=os.scandir) as scanned,
        ):
            fcntl.flock(guard, fcntl.LOCK_EX)
            worker.recover(self.db, self.directory)
            scans = sum(
                call.args[0] == self.directory for call in scanned.call_args_list
            )
            self.assertLessEqual(scans, 2)
        self.assertCountEqual(self.directory.glob("run-*"), [guarded, stale])
        self.assertEqual(
            self.db.execute("SELECT id FROM jobs WHERE status='running'").fetchall(),
            [(7,)],
        )
        worker.recover(self.db, self.directory)
        self.assertEqual(list(self.directory.glob("run-*")), [stale])

    def test_reap_checks_all_running_attempts_in_one_read(self):
        self.insert_jobs(16)
        jobs = {}
        for job_id in range(1, 17):
            claim = worker.claim(self.db, self.directory, 10)
            assert claim is not None
            self.addCleanup(claim.guard.close)
            jobs[job_id] = (
                claim,
                SimpleNamespace(
                    process=SimpleNamespace(poll=lambda: None),
                    deadline=time.monotonic() + 10,
                ),
            )
        # A stale attempt must not inherit a later attempt's cancellation.
        with self.db:
            self.db.execute(
                "UPDATE jobs SET status='failed',attempt=2,error=? WHERE id=4",
                (worker.CANCELLED_ERROR,),
            )
        queries = []
        self.db.set_trace_callback(queries.append)
        try:
            worker.reap(self.db, jobs)
        finally:
            self.db.set_trace_callback(None)
        self.assertEqual(len(jobs), 16)
        self.assertEqual(len(queries), 1)

    def test_recovery_failure_rolls_back_lease_and_can_retry_cleanup(self):
        self.insert_jobs(1)
        claim = worker.claim(self.db, self.directory, 1)
        assert claim is not None
        claim.guard.close()
        with self.db:
            self.db.execute("UPDATE job_leases SET expires_at_ms=0")
        scratch = self.directory / "run-1-1-interrupted"
        scratch.mkdir()
        with (
            patch.object(worker.shutil, "rmtree", side_effect=PermissionError),
            self.assertRaises(PermissionError),
        ):
            worker.recover(self.db, self.directory)
        self.assertEqual(
            self.db.execute(
                "SELECT status,attempt,expires_at_ms FROM jobs JOIN job_leases ON job_id=id"
            ).fetchall(),
            [("running", 1, 0)],
        )
        worker.recover(self.db, self.directory)
        self.assertFalse(scratch.exists())
        self.assertEqual(
            self.db.execute("SELECT status FROM jobs").fetchone(), ("queued",)
        )

    def test_unleased_cancelled_artifact_discovery_batches_by_id(self):
        self.insert_jobs(257)
        with self.db:
            self.db.execute(
                "UPDATE jobs SET status='failed',error=?,attempt=1",
                (worker.CANCELLED_ERROR,),
            )
        for job_id in range(1, 258):
            (self.directory / f"run-{job_id}-1-abandoned").mkdir()
        queries = []
        self.db.set_trace_callback(queries.append)
        try:
            candidates = worker.recovery_candidates(self.db, self.directory)
        finally:
            self.db.set_trace_callback(None)
        self.assertEqual(candidates, set(range(1, 258)))
        self.assertLessEqual(len(queries), 4)

    def test_engine_failure_survives_missing_diagnostic_log(self):
        failed = SimpleNamespace(result=self.directory / "result.json")
        self.assertEqual(
            worker.job_result(failed, 1), ("failed", None, "engine_failed", None)
        )

    def test_launch_failure_cleans_scratch_even_with_retained_exception(self):
        self.insert_jobs(1)
        claim = worker.claim(self.db, self.directory, 1)
        assert claim is not None
        self.addCleanup(claim.guard.close)
        with patch.object(worker.subprocess, "Popen", side_effect=OSError("synthetic")):
            try:
                worker.launch(self.directory, claim, 1, 128)
            except OSError:
                self.assertEqual(list(self.directory.glob("run-*")), [])
            else:
                self.fail("launch should propagate the engine start failure")

    def prepare_engine(self, script=ENGINE):
        self.engine_root = self.root / "engine"
        package = self.engine_root / "fertile_finance"
        package.mkdir(parents=True)
        (package / "__init__.py").touch()
        (package / "backtest_job.py").write_text(script)
        self.audit = self.directory / "fixture-executions.jsonl"
        self.gate = self.directory / "fixture-gate"

    def rows(self):
        if not self.audit.exists():
            return []
        return [json.loads(line) for line in self.audit.read_text().splitlines()]

    def wait_for(self, predicate):
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            if predicate():
                return
            time.sleep(0.02)
        self.fail(
            "worker condition timed out\n"
            + "\n".join(path.read_text() for path in self.log_paths)
        )

    def spawn_worker(self):
        log = self.root / f"worker-{len(self.log_paths)}.log"
        self.log_paths.append(log)
        with log.open("w") as stream:
            process = subprocess.Popen(
                [
                    sys.executable,
                    "-c",
                    (
                        "from pathlib import Path; import sys; from fertile_finance.runtime import worker; "
                        "worker.REPO = Path(sys.argv.pop(1)); worker.main()"
                    ),
                    str(self.engine_root),
                    "--concurrency",
                    "1",
                    "--timeout",
                    "10",
                    "--lease-seconds",
                    "2",
                ],
                env={
                    "FERTILE_DATA_ROOT": str(self.root),
                    "PYTHONPATH": str(worker.REPO / "python"),
                },
                stdout=stream,
                stderr=subprocess.STDOUT,
            )

        def stop():
            # Failed assertions can leave a worker stopped or a stub at the gate.
            self.gate.touch()
            process.send_signal(signal.SIGCONT)
            process.terminate()
            try:
                process.wait(timeout=5)
            except subprocess.TimeoutExpired:
                process.kill()
                process.wait(timeout=5)

        self.addCleanup(stop)
        return process, log

    def worker_ready(self, process, log):
        # stderr is merged into stdout. Only complete SQLite retry lines may
        # precede the exact readiness announcement from a live process.
        lines = log.read_bytes().splitlines(keepends=True)
        self.assertIsNone(process.poll(), f"worker exited before ready: {lines!r}")
        for line in lines:
            if line != b"backtest queue busy, retrying\n":
                return line == b"finance-backtest-worker ready\n"
        return False

    def start_worker(self):
        process, log = self.spawn_worker()
        self.wait_for(lambda: self.worker_ready(process, log))
        return process

    def test_ready_after_locked_queue_retries(self):
        self.prepare_engine()
        self.db.execute("BEGIN EXCLUSIVE")
        try:
            process, log = self.spawn_worker()
            self.wait_for(
                lambda: log.read_bytes().startswith(b"backtest queue busy, retrying\n")
            )
            self.assertFalse(self.worker_ready(process, log))
        finally:
            self.db.rollback()
        self.wait_for(lambda: self.worker_ready(process, log))
        self.assertIsNone(process.poll())

    def test_ready_rejects_partial_or_unexpected_lines_and_dead_workers(self):
        live = SimpleNamespace(poll=lambda: None)
        log = self.root / "startup.log"
        ready = b"finance-backtest-worker ready\n"
        retry = b"backtest queue busy, retrying\n"
        for raw in (
            b"",
            retry,
            ready[:-1],
            b"fake " + ready,
            ready[:-1] + b"!\n",
            b"other\n" + ready,
        ):
            log.write_bytes(raw)
            self.assertFalse(self.worker_ready(live, log))
        log.write_bytes(2 * retry + ready + b"job=2 attempt=1 running\n")
        self.assertTrue(self.worker_ready(live, log))
        with self.assertRaisesRegex(AssertionError, "worker exited"):
            self.worker_ready(SimpleNamespace(poll=lambda: 0), log)

    def test_two_workers_execute_each_queued_job_once(self):
        self.insert_jobs(6)
        self.prepare_engine()
        children = [self.start_worker(), self.start_worker()]

        self.wait_for(lambda: len(self.rows()) >= 2)
        self.assertEqual(
            {parent for _, parent, _ in self.rows()}, {child.pid for child in children}
        )
        # Both current executions keep their claims across a missed heartbeat.
        with self.db:
            self.db.execute("UPDATE job_leases SET expires_at_ms=0")
        self.gate.touch()
        self.wait_for(
            lambda: (
                self.db.execute(
                    "SELECT count(*) FROM jobs WHERE status='succeeded'"
                ).fetchone()
                == (6,)
            )
        )
        self.assertCountEqual([job_id for job_id, _, _ in self.rows()], range(1, 7))
        self.assertEqual(
            self.db.execute("SELECT DISTINCT attempt FROM jobs").fetchall(), [(1,)]
        )
        self.assertEqual(
            self.db.execute("SELECT count(*) FROM job_leases").fetchone(), (0,)
        )
        self.assertEqual(list(self.directory.glob("lease-*.lock")), [])

    def test_expired_lease_is_recovered_by_other_worker_after_owner_kill(self):
        self.insert_jobs(1)
        self.prepare_engine()
        holder = self.start_worker()
        self.wait_for(lambda: len(self.rows()) == 1)
        _, _, original_engine = self.rows()[0]

        def process_state(pid):
            try:
                return (
                    Path(f"/proc/{pid}/stat").read_text().rsplit(")", 1)[1].split()[0]
                )
            except FileNotFoundError:
                return None

        holder.send_signal(signal.SIGSTOP)
        self.wait_for(lambda: process_state(holder.pid) == "T")
        with self.db:
            self.db.execute("UPDATE job_leases SET expires_at_ms=0")
        follower = self.start_worker()
        self.assertEqual(
            self.db.execute("SELECT status,attempt FROM jobs").fetchone(),
            ("running", 1),
        )

        holder.kill()
        holder.wait(timeout=5)
        self.wait_for(lambda: len(self.rows()) == 2)
        self.assertIn(process_state(original_engine), ("Z", None))
        self.assertEqual(
            [parent for _, parent, _ in self.rows()], [holder.pid, follower.pid]
        )
        self.gate.touch()
        self.wait_for(
            lambda: (
                self.db.execute("SELECT status,attempt FROM jobs").fetchone()
                == ("succeeded", 2)
            )
        )
        self.assertEqual(
            self.db.execute("SELECT count(*) FROM job_leases").fetchone(), (0,)
        )
        self.assertEqual(list(self.directory.glob("run-*")), [])

    def test_running_cancellation_stops_engine_and_releases_lease(self):
        self.insert_jobs(2)
        self.prepare_engine()
        self.start_worker()
        self.wait_for(lambda: len(self.rows()) == 1)
        _, _, engine = self.rows()[0]
        with self.db:
            self.db.execute(
                "UPDATE jobs SET status='failed',error=? WHERE id=1",
                (worker.CANCELLED_ERROR,),
            )
        self.wait_for(lambda: len(self.rows()) == 2)
        self.assertFalse(Path(f"/proc/{engine}").exists())
        self.assertFalse(worker.guard_path(self.directory, 1).exists())
        self.assertEqual(list(self.directory.glob("run-1-*")), [])
        self.gate.touch()
        self.wait_for(
            lambda: (
                self.db.execute("SELECT status FROM jobs WHERE id=2").fetchone()
                == ("succeeded",)
            )
        )
        self.assertEqual(
            self.db.execute(
                "SELECT status,attempt,summary,error FROM jobs WHERE id=1"
            ).fetchone(),
            ("failed", 1, None, worker.CANCELLED_ERROR),
        )
        self.assertEqual(
            self.db.execute("SELECT count(*) FROM job_leases").fetchone(), (0,)
        )

    def test_cancellation_fences_completion_and_recovers_abandoned_scratch(self):
        self.insert_jobs(2)
        with (
            closing(worker.open_queue(self.directory)) as other,
            patch.object(worker, "clock_ms", return_value=0) as clock,
        ):
            first = worker.claim(self.db, self.directory, 1)
            assert first is not None
            second = worker.claim(self.db, self.directory, 1)
            assert second is not None
            self.addCleanup(first.guard.close)
            self.addCleanup(second.guard.close)
            scratch = self.directory / "run-2-1-synthetic"
            scratch.mkdir()
            with other:
                other.execute(
                    "UPDATE jobs SET status='failed',error=?", (worker.CANCELLED_ERROR,)
                )

            self.assertFalse(
                worker.finish(self.db, first, "succeeded", summary='{"pnl":"1"}')
            )
            clock.return_value = 1000
            worker.recover(other, self.directory)
            self.assertTrue(scratch.is_dir())
            second.guard.close()
            worker.recover(other, self.directory)
            self.assertFalse(scratch.exists())
            self.assertIsNone(worker.claim(self.db, self.directory, 1))
            self.assertEqual(
                other.execute(
                    "SELECT status,summary,error FROM jobs ORDER BY id"
                ).fetchall(),
                [("failed", None, worker.CANCELLED_ERROR)] * 2,
            )
            self.assertEqual(
                other.execute("SELECT count(*) FROM job_leases").fetchone(), (0,)
            )

    def test_large_cancelled_history_needs_no_write_lock_or_history_scan(self):
        with self.db:
            self.db.execute(
                """WITH RECURSIVE fixture(n) AS (VALUES(1) UNION ALL SELECT n+1 FROM fixture WHERE n<80000)
                   INSERT INTO jobs(idem,request,status,attempt,error)
                   SELECT 'synthetic-' || n, '{}', 'failed', n % 3, ? FROM fixture""",
                (worker.CANCELLED_ERROR,),
            )

        vm_intervals = 0

        def count_vm_steps():
            nonlocal vm_intervals
            vm_intervals += 1
            return 0

        with (
            closing(worker.open_queue(self.directory)) as writer,
            patch.object(worker, "open_guard") as guard,
        ):
            self.db.execute("PRAGMA busy_timeout=0")
            writer.execute("BEGIN IMMEDIATE")
            self.db.set_progress_handler(count_vm_steps, 1_000)
            try:
                worker.recover(self.db, self.directory)
                worker.recover(self.db, self.directory)
            finally:
                self.db.set_progress_handler(None, 0)
            guard.assert_not_called()
            self.assertEqual(vm_intervals, 0, "recovery scanned terminal history")

    def test_cancelled_recovery_only_revisits_jobs_with_remaining_execution_state(self):
        self.insert_jobs(5)
        with self.db:
            self.db.execute(
                "UPDATE jobs SET status='failed',attempt=(id<5),error=?",
                (worker.CANCELLED_ERROR,),
            )
            self.db.execute("INSERT INTO job_leases VALUES (3,0), (4,1000)")
        legacy_scratch = self.directory / "run-1-1-synthetic"
        legacy_scratch.mkdir()
        legacy_guard = worker.guard_path(self.directory, 2)
        legacy_guard.touch()
        future_scratch = self.directory / "run-4-1-synthetic"
        future_scratch.mkdir()
        unrelated_scratch = self.directory / "run-5-1-synthetic"
        unrelated_scratch.mkdir()

        with (
            patch.object(worker, "clock_ms", return_value=0),
            patch.object(worker, "open_guard", wraps=worker.open_guard) as opened,
        ):
            worker.recover(self.db, self.directory)
            self.assertEqual(
                [call.args[0] for call in opened.call_args_list],
                [worker.guard_path(self.directory, job_id) for job_id in (1, 2, 3)],
            )
            self.assertFalse(legacy_scratch.exists())
            self.assertFalse(legacy_guard.exists())
            self.assertTrue(future_scratch.is_dir())
            self.assertEqual(
                self.db.execute("SELECT job_id FROM job_leases").fetchall(), [(4,)]
            )

            opened.reset_mock()
            worker.recover(self.db, self.directory)
            opened.assert_not_called()

        self.assertEqual(
            self.db.execute("SELECT status,error FROM jobs").fetchall(),
            [("failed", worker.CANCELLED_ERROR)] * 5,
        )


if __name__ == "__main__":
    unittest.main()
