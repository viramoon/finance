"""A restarted node accounts for local work at its original approved limit."""

from contextlib import closing, ExitStack
from dataclasses import asdict, replace
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch

from fertile_finance.core.research_plan import decode, encode
from fertile_finance.core.study_request import example
from fertile_finance.runtime.research.events import View
from fertile_finance.runtime.research.exchange import Exchange
from fertile_finance.runtime.research.ledger import charges_snapshot, reservation_usage
from fertile_finance.runtime.research.node import Node
from fertile_finance.runtime.research.reporting import (
    Deferred,
    verify_final,
    verifying,
    weekly,
)
from fertile_finance.runtime.research.resources import (
    Monitor,
    fixture_policy,
    fixture_sample,
)
from fertile_finance.runtime.research.storage import Local


def worker(root: Path, key: str) -> Node:
    ex = Exchange.connect(Local(root / "worker"), None, root / "exchange")
    monitor = Monitor(ex.state, root / "policy", root / "health", isolated=False)
    return Node(ex, monitor, only=key)


def interrupt(folder, key, where):
    """Exit after the chosen commit without unwinding the controller's finally."""
    with closing(worker(Path(folder), key)) as node:
        if where == "check":
            with verifying(node.ex, node.ex.manifests()[key], node.monitor):
                os._exit(73)
        if where == "claim":
            choice = node.select()
            assert choice
            node.claim(*choice)
            os._exit(73)

        def stop_before_measurement(sql):
            if sql.startswith("UPDATE charges SET cpu_ms"):
                os._exit(73)

        node.ledger.db.set_trace_callback(stop_before_measurement)
        node.once()


class LocalBudget(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.now = int(time.time())
        publisher = Exchange.connect(
            Local(self.root / "publisher"), None, self.root / "exchange"
        )
        request = replace(
            example(self.now + 3600), lookbacks=(2,), trials=1, batch_size=1
        )
        self.first = publisher.publish(request)
        self.next = publisher.publish(replace(request, research_id="second", seed=8))
        self.policy(20, 20)

    def policy(self, seconds, cap, **limits):
        policy = replace(
            fixture_policy(), attempt_seconds=seconds, max_cpu_seconds=cap, **limits
        )
        sample = replace(
            fixture_sample(int(time.time())), gpu_bps=0, vram=2, temperature=1, power=1
        )
        for name, record in (("policy", policy), ("health", sample)):
            path = self.root / name
            path.write_bytes(encode(asdict(record)))
            path.chmod(0o600)
        return policy

    def report(self, node):
        state = node.ex.state
        result = weekly(
            state,
            start=self.now - 1,
            end=int(time.time()) + 1,
            cadence=1,
            paper=[],
            coverage=None,
        )
        return decode(state.require(f"week-{result['reference']}.json"))

    def restart(self, where):
        repo = Path(__file__).resolve().parents[1]
        child = subprocess.run(
            [
                sys.executable,
                "-I",
                "-B",
                "-S",
                "-c",
                "import sys\nsys.path[:0] = sys.argv[1:3]\n"
                "from test_distributed_budget import interrupt\ninterrupt(*sys.argv[3:])",
                repo / "python",
                repo / "tests",
                self.root,
                self.first.request.key,
                where,
            ],
            cwd=self.root,
            timeout=30,
        )
        self.assertEqual(child.returncode, 73)
        key = self.next.request.key
        for seconds, cap in ((5, 20), (5, 24), (5, 25), (21, 40), (21, 41), (20, 20)):
            allowed = 20 + seconds <= cap
            policy = self.policy(seconds, cap)
            with closing(worker(self.root, key)) as node:
                ledger = node.ledger
                self.assertEqual(
                    reservation_usage(ledger.db, require_all=True), (20000, 0)
                )
                self.assertEqual(node.select() is not None, allowed)
                self.assertEqual(
                    ledger.fits(self.next, "cpu", policy, verification=True), allowed
                )
                if not allowed:
                    self.assertEqual(node.once(), "idle")
                    self.assertEqual(node.skips[key], "budget")
                    with (
                        self.assertRaises(Deferred),
                        verifying(node.ex, self.next, node.monitor),
                    ):
                        self.fail("Unfunded verification")
                self.assertEqual(ledger.count(key), 0)
                self.assertEqual(
                    ledger.count(self.first.request.key), int(where != "check")
                )
                self.assertEqual(
                    ledger.db.execute("SELECT count(*) FROM reveals").fetchone(), (0,)
                )
                report = self.report(node)
                attempts = report["attempts"]
                self.assertIsNone(attempts["cpu_ms"])
                self.assertEqual(attempts["unmeasured_usage"], int(where != "check"))
                self.assertEqual(attempts["accepted"], int(where == "accepted"))
                self.assertEqual(
                    report["checks"]["unknown_duration"], int(where == "check")
                )
        self.policy(21, 41)
        with closing(worker(self.root, key)) as node:
            self.assertEqual(node.once(), "accepted")
            self.assertEqual(node.ledger.count(key), 1)

    def test_restart_after_claim(self):
        self.restart("claim")

    def test_restart_between_acceptance_and_measurement(self):
        self.restart("accepted")

    def test_restart_during_independent_verification(self):
        self.restart("check")

    def test_plan_limit_and_measured_work_replace_only_their_own_reservations(self):
        self.policy(1800, 5400)
        key = self.first.request.key
        limit = self.first.plan.attempt_seconds
        self.assertLess(limit, 1800)
        with closing(worker(self.root, key)) as node:
            db = node.ledger.db
            self.assertEqual([node.once(), node.once()], ["accepted", "accepted"])
            view = View.read(node.ex, self.first, int(time.time()))
            verify_final(node.ex, view, None, None, node.monitor)
            self.assertEqual(
                db.execute("SELECT count(*) FROM reveals").fetchone(), (1,)
            )
            self.assertEqual(
                db.execute("SELECT seconds FROM reservations").fetchall(),
                [(limit,)] * 3,
            )
            report = self.report(node)
            self.assertEqual(report["attempts"]["unmeasured_usage"], 0)
            self.assertEqual(report["checks"]["complete"], 1)
            measured = report["attempts"]["cpu_ms"] + report["checks"]["wall_ms"]
            self.assertEqual(reservation_usage(db), (measured, 0))
            with patch.object(time, "monotonic", return_value=100):
                with self.assertRaisesRegex(RuntimeError, "interrupt"):
                    with verifying(node.ex, self.next, node.monitor) as (
                        account,
                        deadline,
                    ):
                        self.assertEqual(deadline, 100 + self.next.plan.attempt_seconds)
                        self.assertEqual(
                            reservation_usage(account.db),
                            (measured + self.next.plan.attempt_seconds * 1000, 0),
                        )
                        raise RuntimeError("interrupt")
            self.assertEqual(
                db.execute(
                    "SELECT outcome,elapsed_ms FROM checks WHERE request=?",
                    (self.next.request.key,),
                ).fetchone(),
                ("interrupted", 0),
            )
            self.assertEqual(reservation_usage(db), (measured, 0))
            self.assertEqual(
                db.execute("SELECT count(*) FROM reveals").fetchone(), (1,)
            )

    def test_gpu_claim_reserves_both_resources_and_exact_milliseconds_replace_them(
        self,
    ):
        self.policy(20, 20, gpu_allowed=True, max_gpu_seconds=20)
        with closing(worker(self.root, self.first.request.key)) as node:
            # Synthetic qualified device, real local admission. No accelerator process.
            with patch.object(node, "device", return_value="gpu"):
                choice = node.select()
                assert choice
                claim = node.claim(*choice)
        with closing(worker(self.root, self.next.request.key)) as node:
            ledger = node.ledger
            db = ledger.db
            policy = replace(
                node.monitor.policy,
                attempt_seconds=5,
                max_cpu_seconds=25,
                max_gpu_seconds=25,
            )
            self.assertEqual(reservation_usage(db), (20000, 20000))
            self.assertTrue(ledger.fits(self.next, "gpu", policy))
            self.assertFalse(
                ledger.fits(self.next, "gpu", replace(policy, max_cpu_seconds=24))
            )
            self.assertFalse(
                ledger.fits(self.next, "gpu", replace(policy, max_gpu_seconds=24))
            )
            self.assertTrue(
                ledger.fits(self.next, "cpu", replace(policy, max_gpu_seconds=0))
            )
            with db:
                db.execute("UPDATE charges SET cpu_ms=0")
            self.assertEqual(reservation_usage(db), (0, 20000))
            self.assertEqual(self.report(node)["attempts"]["unmeasured_usage"], 1)
            ledger.account(claim.attempt, 1001, 21000)
            self.assertEqual(reservation_usage(db), (1001, 21000))
            self.assertFalse(ledger.fits(self.next, "gpu", policy))
            policy = replace(policy, max_gpu_seconds=26)
            self.assertFalse(
                ledger.fits(self.next, "gpu", replace(policy, max_cpu_seconds=6))
            )
            self.assertTrue(
                ledger.fits(self.next, "gpu", replace(policy, max_cpu_seconds=7))
            )
            self.assertEqual(self.report(node)["attempts"]["gpu_wall_ms"], 21000)

    def test_failed_insert_rolls_back_claim_outbox_and_check(self):
        with closing(worker(self.root, self.first.request.key)) as node:
            db = node.ledger.db
            for table in ("reservations", "outbox"):
                db.execute(
                    f"CREATE TRIGGER abort AFTER INSERT ON {table} BEGIN SELECT RAISE(ABORT,'full'); END"
                )
                choice = node.select()
                assert choice
                with self.assertRaisesRegex(sqlite3.IntegrityError, "full"):
                    node.claim(*choice)
                if table == "reservations":
                    with (
                        self.assertRaisesRegex(sqlite3.IntegrityError, "full"),
                        verifying(node.ex, self.first, node.monitor),
                    ):
                        self.fail("Started without a reservation")
                self.assertFalse(db.in_transaction)
                for name in ("reservations", "charges", "checks", "outbox"):
                    self.assertEqual(
                        db.execute(f"SELECT count(*) FROM {name}").fetchone(), (0,)
                    )
                db.execute("DROP TRIGGER abort")
            self.assertEqual(node.once(), "accepted")

    def test_claim_rechecks_spend_between_selection_and_commit(self):
        with (
            closing(worker(self.root, self.first.request.key)) as node,
            ExitStack() as checks,
        ):
            choice = node.select()
            assert choice
            load = node.ledger.load

            def simultaneous_check(*args):
                data = load(*args)
                checks.enter_context(verifying(node.ex, self.next, node.monitor))
                return data

            with (
                patch.object(node.ledger, "load", simultaneous_check),
                self.assertRaisesRegex(PermissionError, "budget"),
            ):
                node.claim(*choice)
            self.assertEqual(node.ledger.count(self.first.request.key), 0)
            self.assertEqual(node.ledger.pending(self.first.request.key), 0)
            with charges_snapshot(node.ex.state) as db:
                assert db is not None
                self.assertEqual(reservation_usage(db, require_all=True), (20000, 0))

    def test_pending_check_needs_matching_immutable_evidence(self):
        with (
            closing(worker(self.root, self.first.request.key)) as node,
            verifying(node.ex, self.first, node.monitor),
            closing(sqlite3.connect(node.ex.state.root / "charges.sqlite")) as db,
        ):
            # Simulate a damaged copy, including an orphan from a foreign writer.
            db.execute("PRAGMA foreign_keys=OFF")
            for damage in (
                "UPDATE checks SET request=x'00'",
                "UPDATE checks SET started=started+1",
                "UPDATE checks SET elapsed_ms=-1",
                "UPDATE reservations SET seconds=5",
                "DELETE FROM reservations",
                "DELETE FROM checks",
            ):
                with self.subTest(damage=damage):
                    db.execute(damage)
                    self.assertIsNone(reservation_usage(db))
                    db.rollback()
            self.assertEqual(reservation_usage(db), (20000, 0))

    def test_corrupt_and_missing_evidence_cannot_fund_the_next_request(self):
        key = self.first.request.key
        with closing(worker(self.root, key)) as node:
            choice = node.select()
            assert choice
            claim = node.claim(*choice)
            db = node.ledger.db
            policy = replace(node.monitor.policy, max_cpu_seconds=5000)
            for damage in (
                "UPDATE reservations SET seconds=5",
                "UPDATE reservations SET proof='wrong'",
                "UPDATE charges SET started=started+1",
                "UPDATE charges SET device='gpu'",
                "UPDATE charges SET cpu_ms=-1",
                "DELETE FROM reservations",
            ):
                with self.subTest(damage=damage):
                    db.execute(damage)
                    self.assertIsNone(reservation_usage(db))
                    self.assertFalse(node.ledger.fits(self.next, "cpu", policy))
                    db.rollback()
            db.execute("DROP TABLE reservations")
        with closing(worker(self.root, self.next.request.key)) as node:
            ledger = node.ledger
            self.assertFalse(ledger.fits(self.next, "cpu", policy))
            ledger.account(claim.attempt, 0, 0)
            self.assertEqual(reservation_usage(ledger.db), (0, 0))
            self.assertIsNone(reservation_usage(ledger.db, require_all=True))
            with ledger.db:
                ledger.db.execute(
                    "INSERT INTO checks(request,started,outcome) VALUES(?,?,'pending')",
                    (key, self.now),
                )
            self.assertFalse(ledger.fits(self.next, "cpu", policy, verification=True))
            self.assertEqual(ledger.count(key), 1)
