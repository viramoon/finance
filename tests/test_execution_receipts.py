"""Generate isolated worker, Colab and task-journal evidence. No network or accounts."""

from contextlib import closing, redirect_stderr, redirect_stdout
from dataclasses import asdict, replace
from io import StringIO
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch

from fertile_finance.core.research_plan import decode, digest, encode
from fertile_finance.core.study_request import example
from fertile_finance.runtime.research import execution_receipts as receipts
from fertile_finance.runtime.research.exchange import Exchange, put
from fertile_finance.runtime.research.node import Node, YieldWork
from fertile_finance.runtime.research.resources import Monitor
from fertile_finance.runtime.research.storage import Local


class ExecutionEvidence(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()

    def run_cli(self, *args):
        with redirect_stdout(StringIO()) as out, redirect_stderr(StringIO()) as err:
            code = receipts.main(list(args))
        return code, out.getvalue(), err.getvalue()

    def test_demo_cold_then_reuse(self):
        code, out, err = self.run_cli("--demo")
        self.assertEqual((code, err), (0, ""))
        cold, warm = [decode(line.encode()) for line in out.splitlines()]
        self.assertEqual(cold["manifest_sha256"], warm["manifest_sha256"])
        self.assertNotEqual(cold["task_id"], warm["task_id"])
        self.assertGreater(cold["downloaded_bytes"], 0)
        self.assertEqual(cold["downloaded_bytes"], warm["reused_bytes"])
        self.assertEqual(warm["downloaded_bytes"], 0)
        for row in (cold, warm):
            self.assertEqual(row["schema"], "research-execution.v1")
            self.assertEqual(row["kind"], "synthetic")
            self.assertEqual(row["status"], "succeeded")
            self.assertTrue(row["delivery_confirmed"])
            self.assertTrue(row["release_confirmed"])
            self.assertGreater(row["stages_ms"]["compute"], 0)
            self.assertGreaterEqual(row["stages_ms"]["return"], 0)
            self.assertIsNone(row["submitted_at"])
            self.assertIsNone(row["cost_usd"])
        self.assertNotIn("weights", out)
        self.assertNotIn("simulation", out)

    def test_failure_timeout_retry_resume_and_missing_measurements(self):
        shared = self.root / "exchange"
        source = Exchange.connect(Local(self.root / "source"), None, shared)
        source.publish(example(int(time.time()) + 3600))
        state = Local(self.root / "worker")
        path = state.root / "charges.sqlite"
        for error, kind in (
            (RuntimeError("private-text"), "failed"),
            (TimeoutError(), "expired"),
        ):
            ex = Exchange.connect(state, None, shared)
            with closing(Node(ex, Monitor(state, None, None, isolated=True))) as peer:
                with patch(
                    "fertile_finance.runtime.research.node._isolated", side_effect=error
                ):
                    self.assertEqual(peer.once(), kind)
        ex = Exchange.connect(state, None, shared)
        with closing(Node(ex, Monitor(state, None, None, isolated=True))) as peer:
            self.assertEqual(peer.once(), "accepted")
            put = state.put

            def reject_trace(name, data):
                if name.startswith("execution-"):
                    raise OSError("private-text")
                return put(name, data)

            with patch.object(state, "put", side_effect=reject_trace):
                self.assertEqual(peer.once(), "accepted")
        result = list(receipts.records(path, "synthetic"))
        self.assertEqual(result, list(receipts.records(path, "synthetic")))
        self.assertEqual(
            [x["status"] for x in result],
            ["failed", "timed_out", "succeeded", "succeeded"],
        )
        self.assertEqual([x["retry_count"] for x in result], [0, 1, 2, 0])
        self.assertEqual(result[2]["previous_attempt_id"], result[1]["attempt_id"])
        self.assertIsNone(result[3]["stages_ms"]["compute"])
        self.assertIsNotNone(result[3]["cpu_ms"])
        self.assertNotIn("private-text", str(result))
        self.assertEqual(
            self.run_cli("--ledger", str(path), "--kind", "research")[0], 2
        )
        with patch.object(state, "put", side_effect=AssertionError):
            edge = receipts.instant(result[0]["updated_at"])
            self.assertEqual(
                list(receipts.records(path, "synthetic", edge, edge + 1)), [result[0]]
            )
            self.assertEqual(list(receipts.records(path, "synthetic", 0, edge)), [])
        with closing(sqlite3.connect(path)) as db, db:
            db.execute(
                "UPDATE outbox SET payload=? WHERE id=(SELECT MAX(id) FROM outbox)",
                (b"private-text",),
            )
        code, out, err = self.run_cli("--ledger", str(path), "--kind", "synthetic")
        self.assertEqual((code, out), (2, ""))
        self.assertNotIn("private-text", err)

    def test_partial_second_does_not_move_unmeasured_work_before_a_precise_receipt(
        self,
    ):
        second = int(time.time())
        start = second * 1000
        shared = self.root / "exchange"
        source = Exchange.connect(Local(self.root / "source"), None, shared)
        state = Local(self.root / "worker")
        path = state.root / "charges.sqlite"
        with (
            patch("time.time", return_value=second + 0.375),
            patch("time.time_ns", return_value=(start + 375) * 1_000_000),
        ):
            source.publish(example(second + 3600))
            ex = Exchange.connect(state, None, shared)
            with closing(Node(ex, Monitor(state, None, None, isolated=True))) as peer:
                self.assertEqual(peer.once(), "accepted")
                # A legacy attempt in the same second has no supplemental file.
                with patch(
                    "fertile_finance.runtime.research.execution_trace.Trace.save"
                ):
                    self.assertEqual(peer.once(), "accepted")

        def window(a, b):
            return list(receipts.records(path, "synthetic", start + a, start + b))

        precise, coarse = window(0, 1000)
        self.assertTrue(precise["measurement_available"])
        self.assertFalse(coarse["measurement_available"])
        self.assertEqual(precise["updated_at"], receipts.utc(start + 375))
        self.assertEqual(window(0, 375), [])
        self.assertEqual(window(375, 999), [precise])
        self.assertEqual(window(999, 1000), [coarse])
        self.assertEqual(window(1000, 2000), [])
        self.assertEqual(coarse["finished_at"], receipts.utc(start))
        self.assertIsNone(coarse["stages_ms"]["compute"])

    def test_yield_relinquishes_without_inventing_gpu_or_queue_time(self):
        shared = self.root / "exchange"
        ex = Exchange.connect(Local(self.root / "producer"), None, shared)
        ex.publish(example(int(time.time()) + 3600))
        state = Local(self.root / "peer")
        worker = Exchange.connect(state, None, shared)
        with closing(Node(worker, Monitor(state, None, None, isolated=True))) as peer:
            with patch(
                "fertile_finance.runtime.research.node._isolated",
                side_effect=YieldWork(),
            ):
                self.assertEqual(peer.once(), "yielded")
        (row,) = receipts.records(state.root / "charges.sqlite", "synthetic")
        self.assertEqual(row["status"], "terminated")
        self.assertIsNone(row["stages_ms"]["queue"])
        self.assertIsNone(row["gpu_type"])
        self.assertIsNone(row["release_confirmed"])

    def test_competing_claim_is_kept_as_a_duplicate(self):
        shared = self.root / "exchange"
        source = Exchange.connect(Local(self.root / "source"), None, shared)
        manifest = source.publish(example(int(time.time()) + 3600))
        state = Local(self.root / "worker")
        worker = Exchange.connect(state, None, shared)
        with closing(Node(worker, Monitor(state, None, None, isolated=True))) as peer:
            choice = peer.select()
            assert choice is not None
            with patch(
                "fertile_finance.runtime.research.events.secrets.token_hex",
                return_value="f" * 32,
            ):
                ours = peer.claim(*choice)
            rival = replace(ours, attempt="0" * 32, session="1" * 32)
            put(
                source.outputs,
                f"v2-event-{manifest.request.key}-{rival.key}.json",
                encode(asdict(rival)),
            )
            self.assertEqual(peer.execute(manifest, ours), "yielded")
        (row,) = receipts.records(state.root / "charges.sqlite", "synthetic")
        self.assertEqual(row["status"], "duplicate")
        self.assertEqual(row["reason"], "concurrent")
        self.assertIsNone(row["stages_ms"]["compute"])

    def drive(self, states):
        # The subset read from the frozen controller schema. Never execute a payload.
        path = self.root / "colab-tasks-v1.sqlite"
        path.touch(mode=0o600)
        with closing(sqlite3.connect(path)) as db, db:
            db.executescript("""
            CREATE TABLE tasks(manifest_sha256 PRIMARY KEY, created_ms, manifest);
            CREATE TABLE task_status(manifest_sha256 PRIMARY KEY, summary, state, reason,
                updated, attempts, required, verified, excluded, report);
            CREATE TABLE active_session(task,started);
            CREATE TABLE receipts(task,body,sent);
            CREATE TABLE parts(task,source,symbol,day,state,evidence);
            """)
            for idx, (state, reason) in enumerate(states):
                task = f"private-target-{idx}"
                raw = encode(
                    dict(schema="colab-task.v1", task_id=task, payload_sha256="b" * 64)
                )
                sha = digest(raw)
                db.execute("INSERT INTO tasks VALUES(?,?,?)", (sha, 1000, raw))
                summary = encode(
                    dict(schema="colab-task.v1", task_id=task, manifest_sha256=sha)
                )
                partial = reason == "partial_symbols"
                finished = state == "COMPLETED"
                active = state == "RUNNING_COLAB"
                report = ""
                if active:
                    db.execute("INSERT INTO active_session VALUES(?,2)", (sha,))
                if finished:
                    db.execute(
                        "INSERT INTO parts VALUES(?,'a','private-symbol',1,'verified',?)",
                        (sha, encode({"id": "private-id", "sha256": "d" * 64})),
                    )
                if state not in ("PULLING_BOTH", "RUNNING_COLAB"):
                    body = encode(
                        dict(
                            schema="colab-receipt.v1",
                            task_id=task,
                            manifest_sha256=sha,
                            state=state,
                            reason=reason,
                            missing=[{"symbol": "private-symbol"}] if partial else [],
                            excluded=[{"symbol": "private-symbol"}] if partial else [],
                            result_sha256="a" * 64 if finished else None,
                        )
                    )
                    report = digest(body)
                    db.execute("INSERT INTO receipts VALUES(?,?,?)", (sha, body, 1))
                db.execute(
                    "INSERT INTO task_status VALUES(?,?,?,?,?,?,?,?,?,?)",
                    (
                        sha,
                        summary.decode(),
                        state,
                        reason,
                        idx + 3,
                        int(active or finished or state == "FAILED"),
                        1,
                        int(finished),
                        int(partial),
                        report,
                    ),
                )
        return path

    def test_drive_lifecycle_no_raw_identifiers_and_boundaries(self):
        path = self.drive(
            [
                ("PULLING_BOTH", "resources"),
                ("RUNNING_COLAB", "verifying_release"),
                ("FAILED", "timeout"),
                ("COMPLETED", "partial_symbols"),
                ("CANCELLED", "cancelled"),
                ("BLOCKED", "private-exception"),
                ("COMPLETED", "none"),
            ]
        )
        result = list(receipts.records(path, "acceptance"))
        self.assertEqual(
            [r["status"] for r in result],
            [
                "pending",
                "running",
                "timed_out",
                "partial",
                "cancelled",
                "blocked",
                "succeeded",
            ],
        )
        self.assertFalse(result[1]["release_confirmed"])
        self.assertTrue(result[2]["release_confirmed"])
        self.assertEqual(result[3]["excluded_count"], 1)
        self.assertEqual(result[3]["missing_count"], 1)
        self.assertEqual(result[3]["input_sha256"], digest(bytes.fromhex("d" * 64)))
        self.assertEqual(result[5]["reason"], "other")
        self.assertNotIn("private-", str(result))
        self.assertEqual(
            result[4:6], list(receipts.records(path, "acceptance", 7000, 9000))
        )
        self.assertEqual(result[0]["task_id"], digest(b"private-target-0"))
        with closing(sqlite3.connect(path)) as db, db:
            db.execute("UPDATE task_status SET report='bad' WHERE updated=9")
        code, out, err = self.run_cli("--ledger", str(path), "--kind", "synthetic")
        self.assertEqual((code, out), (2, ""))
        self.assertNotIn(str(path), err)

    def test_private_exact_cost_attachment_cannot_override_or_smuggle(self):
        path = self.drive([("COMPLETED", "none")])
        (row,) = receipts.records(path, "research")
        proof = dict(
            schema="execution-evidence.v1",
            attempt_id=row["attempt_id"],
            manifest_sha256=row["manifest_sha256"],
            evidence_sha256="a" * 64,
            submitted_at=receipts.utc(0),
            started_at=receipts.utc(1500),
            cost_usd="1234.56000000000001",
            colab_cu="0.021",
            uploaded_bytes=30,
            busy_ms=500,
            capacity_ms=1000,
            stages_ms={"backfill": 13, "queue": 3, "drive_sync": 7},
        )
        for changes in [
            {},
            {"busy_ms": 1001},
            {"capacity_ms": 0},
            {"cost_usd": 1},
            {"cost_usd": "3e-4"},
            {"reason": "private-error"},
            {"attempt_id": "1" * 64},
            {"manifest_sha256": "a" * 64},
            {"stages_ms": {"compute": -1}},
            {"stages_ms": {"private-title": 1}},
            {"started_at": receipts.utc(4000)},
        ]:
            target = Local(Path(self.enterContext(TemporaryDirectory())).resolve())
            target.put(row["attempt_id"] + ".json", encode(proof | changes))
            code, out, err = self.run_cli(
                "--ledger",
                str(path),
                "--kind",
                "research",
                "--measurements",
                str(target.root),
            )
            self.assertNotIn("private-", out + err)
            if changes:
                self.assertEqual((code, out), (2, ""))
            else:
                self.assertEqual(code, 0)
                data = decode(out.strip().encode())
                self.assertEqual(data["duration_ms"], 3000)
                self.assertEqual(data["cost_usd"], proof["cost_usd"])
                self.assertEqual(data["stages_ms"]["backfill"], 13)

    def test_ledger_requires_private_nonlinked_path_and_kind(self):
        path = self.drive([("CANCELLED", "cancelled")])
        self.assertEqual(self.run_cli("--ledger", str(path))[0], 2)
        nested = Local(self.root / "nested")
        self.assertEqual(
            self.run_cli(
                "--ledger",
                str(path),
                "--kind",
                "debug",
                "--measurements",
                str(nested.root),
            )[0],
            2,
        )
        path.chmod(0o644)
        with self.assertRaises(ValueError):
            list(receipts.records(path, "debug"))
        path.chmod(0o600)
        alternate = self.root / "charges.sqlite"
        alternate.symlink_to(path)
        with self.assertRaises(ValueError):
            list(receipts.records(alternate, "debug"))
        self.root.chmod(0o755)
        with self.assertRaises(ValueError):
            list(receipts.records(path, "debug"))


class ParallelSessions(unittest.TestCase):
    def test_parallel_recovery_uses_existing_dispatcher_and_fake_drive(self):
        from test_colab_parallel_dispatcher_and_leases import (
            ColabParallelDispatcherAndLeasesTest,
        )

        fixture = ColabParallelDispatcherAndLeasesTest()
        self.addCleanup(fixture.doCleanups)
        fixture.setUp()
        fixture.test_mid_run_preemption_resumes_only_uncommitted_shard_from_persisted_checkpoint()
        path = fixture.root / "preempt_state" / "colab_sessions.sqlite"
        rows = list(receipts.records(path, "synthetic"))
        self.assertEqual(len(rows), 3)
        timestamps = [receipts.instant(r["updated_at"]) for r in rows]
        self.assertEqual(
            list(
                receipts.records(
                    path, "synthetic", min(timestamps), max(timestamps) + 1
                )
            ),
            rows,
        )
        (interrupted,) = [r for r in rows if r["status"] == "failed"]
        (retry,) = [r for r in rows if r["retry_count"] == 1]
        self.assertEqual(interrupted["reason"], "runtime_preempted")
        self.assertIsNone(interrupted["colab_cu"])
        self.assertEqual(interrupted["task_id"], retry["task_id"])
        self.assertEqual(retry["previous_attempt_id"], interrupted["attempt_id"])
        self.assertEqual(retry["resumed_from_step"], 1)
        self.assertIsNotNone(retry["estimates"]["colab_cu"])
        self.assertIsNone(retry["cost_usd"])
        for row in rows:
            self.assertTrue(row["release_confirmed"])
            self.assertGreater(row["downloaded_bytes"], 0)
            for phase in (
                "node_start",
                "drive_sync",
                "cloud_verify",
                "compute",
                "release",
            ):
                self.assertGreaterEqual(row["stages_ms"][phase], 0)
        self.assertNotIn("endpoint", str(rows))
        self.assertNotIn("research-", str([r["node_id"] for r in rows]))
        # The optional individual shard export joins by attempt. It must not
        # count the allocation twice or turn modeled usage into billed usage.
        shards = [
            name
            for name in fixture.research_out.list_files()
            if "/receipt-colab_dispatcher-" in name
        ]
        self.assertEqual(len(shards), 2)
        for name in shards:
            saved = fixture.root / "shard.json"
            saved.touch(mode=0o600)
            saved.write_bytes(fixture.research_out.get_bytes(name))
            shard = receipts.shard_record(saved, "synthetic")
            (matched,) = [r for r in rows if r["attempt_id"] == shard["attempt_id"]]
            self.assertEqual(shard["task_id"], matched["task_id"])
            self.assertEqual(shard["output_sha256"], matched["output_sha256"])
            self.assertEqual(
                shard["estimates"]["colab_cu"], matched["estimates"]["colab_cu"]
            )
            self.assertIsNone(shard["colab_cu"])
