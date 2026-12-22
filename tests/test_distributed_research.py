"""Hermetic restart, interference and boundary tests. No supplier, credentials or order API."""

from dataclasses import asdict, replace
import json
from pathlib import Path
import secrets
import sqlite3
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch

from fertile_finance.core.research_plan import decode, digest, encode
from fertile_finance.core.study_request import Control, Directive, Request, example
from fertile_finance.runtime.research import ledger
from fertile_finance.runtime.research.distributed import demo
from fertile_finance.runtime.research.events import Attempt, Event, View
from fertile_finance.runtime.research.exchange import (
    Conflict,
    Exchange,
    check_grant,
    names,
    put,
    private_json,
)
from fertile_finance.runtime.research.node import Node, YieldWork
from fertile_finance.runtime.research.reporting import snapshot, sync, weekly
from fertile_finance.runtime.research.resources import (
    Gate,
    Monitor,
    compatible,
    fixture_policy,
    fixture_sample,
    rank,
    summarize,
)
from fertile_finance.runtime.research.storage import Drive, Local


class Shared(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.now = int(time.time())
        self.r = example(self.now + 3600)
        self.ex = self.connect("publisher")
        self.m = self.ex.publish(self.r)

    def connect(self, role):
        return Exchange.connect(Local(self.root / role), None, self.root / "mock")

    def peer(self, role):
        ex = self.connect(role)
        peer = Node(ex, Monitor(ex.state, None, None, isolated=True))
        self.addCleanup(peer.close)
        return peer

    def read(self, at=None):
        return View.read(self.ex, self.m, at or int(time.time()))

    def send(self, e):
        put(self.ex.outputs, f"v2-event-{self.r.key}-{e.key}.json", encode(asdict(e)))

    def event(self, job=None, now=None):
        return Event.claim(
            job or self.read().free[0],
            secrets.token_hex(16),
            0,
            now or self.now,
            60,
            "cpu",
        )

    def replay(self, first, receipt, until="accepted"):
        self.send(first)
        current = first
        for kind in ("checkpoint", "completed", "accepted"):
            current = current.step(kind, current.at, result=receipt)
            self.send(current)
            if kind == until:
                break
        return current

    def test_no_dispatcher_or_registration_and_independent_readback(self):
        self.assertEqual(demo()["status"], "complete")
        a = self.peer("a")
        self.assertEqual(a.once(), "accepted")
        self.assertEqual(len(self.read().results), 1)
        b = self.peer("b")
        for _ in range(3):
            self.assertEqual(b.once(), "accepted")
        self.assertEqual(b.once(), "idle")
        v = self.read()
        self.assertEqual(v.status, "complete")
        self.assertEqual(len(v.attempts), 4)
        self.assertEqual(len(v.results), 3)
        self.assertFalse(
            (self.root / "mock/input" / f"part-{self.m.plan.holdout}.bin").exists()
        )
        self.assertEqual(snapshot(self.ex, v, None)["reason"], "unverified")
        observed = snapshot(
            self.ex, v, None, monitor=Monitor(self.ex.state, None, None, isolated=True)
        )
        self.assertEqual(observed["verdict"], "simulation")
        self.assertEqual(len(observed["sessions"]), 2)
        self.assertEqual(observed["coverage"], "unknown")
        self.assertEqual(observed["resource_trend"], "unknown")
        self.assertNotIn("weights", str(observed))
        self.assertEqual(len(observed["report"]), 64)
        self.assertEqual(len(self.read().attempts), 4)

    def test_version_collision_unknown_fields_and_different_exchange(self):
        self.assertEqual(self.ex.publish(self.r), self.m)
        with self.assertRaises(Conflict):
            self.ex.publish(replace(self.r, seed=27))
        for k, value in (
            ("priority", True),
            ("compute", "any"),
            ("trials", 20),
            ("cost_bps", 7),
            ("template", "other"),
            ("cpu_fallback", True),
            ("lookbacks", (2, 2)),
        ):
            with self.subTest(key=k), self.assertRaises((ValueError, TypeError)):
                replace(self.r, **{k: value})
        raw = encode(asdict(self.r))
        self.assertEqual(Request.load(raw, self.r.key), self.r)
        for bad in (b'{"extra":1,' + raw[1:], b'{"seed":42,' + raw[1:], b"[]"):
            with self.assertRaises((ValueError, TypeError)):
                Request.load(bad, digest(bad))
        with self.assertRaises(ValueError):
            Exchange.connect(self.ex.state, None, self.root / "other")
        with self.assertRaises(PermissionError):
            check_grant(self.ex, replace(self.r, snapshot="a" * 64), None, "research")

    def test_no_orphan_manifest_after_partial_publish_and_lost_metadata(self):
        r = replace(self.r, version=2, seed=43)
        with (
            patch.object(self.ex.inputs, "put", side_effect=OSError("offline")),
            self.assertRaises(OSError),
        ):
            self.ex.publish(r)
        self.assertEqual(list(self.ex.manifests()), [self.r.key])
        self.ex.publish(r)
        self.assertEqual(len(self.ex.manifests()), 2)
        folder = self.root / "mock" / "input"
        file = next(folder.glob("v2-release-*"))
        body = file.read_bytes()
        file.unlink()
        with self.assertRaises(Conflict):
            self.ex.manifests()
        file.write_bytes(body + b" ")
        with self.assertRaises(Conflict):
            self.ex.manifests()

    def test_racing_claims_merge_duplicates_and_isolate_conflicts(self):
        a = self.peer("a")
        self.assertEqual(a.once(), "accepted")
        v = self.read()
        job = next(iter(v.attempts.values())).first.job
        key = v.evidence[job.lag]
        duplicate = self.event(job)
        self.replay(duplicate, key)
        v = self.read()
        self.assertEqual((len(v.attempts), len(v.results), v.duplicates), (2, 1, 1))
        self.replay(self.event(job), "a" * 64)
        v = self.read()
        self.assertEqual((v.status, v.reason, v.conflicts), ("review", "conflict", 1))
        self.assertFalse(v.free)

    def test_concurrent_observations_do_not_rely_on_file_sort_order(self):
        a, b = self.peer("a"), self.peer("b")
        choice_a = a.select()
        choice_b = b.select()
        assert choice_a is not None and choice_b is not None
        first = a.claim(*choice_a)
        with self.assertRaises(YieldWork):
            b.claim(*choice_b)
        peer = self.event(first.job)
        self.send(peer)
        self.assertEqual(len(self.read().active), 2)
        self.assertNotIn(first.job, self.read().free)
        self.assertTrue(self.read().free)
        self.assertEqual(
            {a.first.attempt for a in self.read().active}, {first.attempt, peer.attempt}
        )

    def test_clock_skew_renew_expire_then_late_receipt(self):
        first = self.event(now=self.now - 300)
        renewal = first.step("renewed", first.at + 45)
        d = Directive.replay(self.r, [])
        hist = Attempt.rebuild([renewal, first], first.at + 88, d, self.r.expires_at)
        self.assertEqual(hist.state, "renewed")
        self.assertEqual(hist.until, first.at + 105)
        self.send(first)
        self.send(renewal)
        self.assertIn(first.job, self.read().free)
        peer = self.peer("b")
        self.assertEqual(peer.once(), "accepted")
        marker = renewal
        for kind in ("checkpoint", "completed", "accepted"):
            marker = marker.step(kind, int(time.time()), result="d" * 64)
            self.send(marker)
        v = self.read()
        self.assertEqual(v.attempts[first.attempt].state, "expired")
        self.assertEqual(v.failures, 1)
        self.assertEqual(len(v.results), 1)
        self.assertEqual(v.conflicts, 0)
        with self.assertRaises(Conflict):
            Attempt.rebuild(
                [replace(first, at=self.now + 100)], self.now, d, self.r.expires_at
            )

    def test_old_lease_cannot_revive_after_pause_resume_or_cancel(self):
        peer = self.peer("a")
        choice = peer.select()
        assert choice is not None
        old = peer.claim(*choice)
        pause = Control(1, "pause", 0, self.now)
        self.ex.control(self.r, [pause])
        self.assertEqual(peer.once(), "idle")
        resume = Control(2, "resume", 0, self.now)
        self.ex.control(self.r, [pause, resume])
        self.assertNotEqual(peer.execute(self.m, old), "accepted")
        self.assertFalse(self.read().results)
        self.assertEqual(peer.once(), "accepted")
        cancel = Control(3, "cancel", 0, int(time.time()))
        self.ex.control(self.r, [pause, resume, cancel])
        self.assertEqual(self.read().status, "cancelled")
        self.assertEqual(peer.once(), "idle")
        with self.assertRaises(ValueError):
            self.ex.control(
                self.r, [pause, resume, cancel, Control(4, "resume", 0, cancel.created)]
            )
        with self.assertRaises(ValueError):
            self.ex.control(self.r, [])

    def test_deadline_supersedes_queued_acceptance(self):
        peer = self.peer("a")
        first = self.event(now=self.now - 300)
        current = first
        peer.ledger.event(self.r.key, first)
        for kind in ("checkpoint", "completed", "accepted"):
            current = current.step(kind, first.at + 1, result="a" * 64)
            peer.ledger.event(self.r.key, current)
        self.assertTrue(peer.ledger.flush(self.m, self.now))
        self.assertEqual(self.read().attempts[first.attempt].state, "expired")
        self.assertFalse(self.read().results)
        self.assertEqual(peer.ledger.count(self.r.key), 1)

    def test_crash_after_checkpoint_recovers_on_new_peer(self):
        a = self.peer("a")
        self.assertEqual(a.once(), "accepted")
        view = self.read()
        e = next(iter(view.attempts.values())).first
        # Reconstruct just an interrupted attempt in a separate isolated exchange.
        ex = Exchange.connect(Local(self.root / "next"), None, self.root / "isolated")
        m = ex.publish(self.r)
        key = view.evidence[e.job.lag]
        receipt = f"v2-result-{key}.json"
        put(ex.outputs, receipt, self.ex.outputs.require(receipt))
        first = replace(e, at=self.now - 500)
        for record in (first, first.step("checkpoint", first.at + 1, result=key)):
            put(
                ex.outputs,
                f"v2-event-{self.r.key}-{record.key}.json",
                encode(asdict(record)),
            )
        node = Node(ex, Monitor(ex.state, None, None, isolated=True))
        self.addCleanup(node.close)
        with patch(
            "fertile_finance.runtime.research.node._isolated",
            side_effect=AssertionError("should resume"),
        ):
            self.assertEqual(node.once(), "accepted")
        v = View.read(ex, m, int(time.time()))
        self.assertEqual(v.evidence, view.evidence)
        self.assertEqual(v.failures, 1)

    def test_pending_ack_is_read_back_after_restart_without_double_charge(self):
        a = self.peer("a")
        original = ledger.put

        def lose(folder, name, raw):
            original(folder, name, raw)
            if name.startswith("v2-event-") and decode(raw)["kind"] == "accepted":
                raise OSError("ack lost")

        with patch.object(ledger, "put", side_effect=lose):
            self.assertEqual(a.once(), "pending")
        self.assertEqual(a.ledger.pending(self.r.key), 1)
        self.assertEqual(len(self.read().results), 1)
        a.close()
        b = self.peer("a")
        self.assertTrue(b.ledger.flush(self.m, int(time.time()) + 5))
        self.assertEqual(b.ledger.pending(self.r.key), 0)
        self.assertEqual(b.ledger.count(self.r.key), 1)
        self.assertEqual(self.read().duplicates, 0)

    def test_wrong_branch_or_forged_frozen_scores_fail_closed(self):
        e = self.event()
        self.send(replace(e, job=replace(e.job, branch="1" * 64)))
        self.assertEqual(self.read().reason, "divergence")
        self.assertIsNone(self.peer("b").select())

    def test_self_consistent_forged_result_cannot_open_holdout(self):
        p = self.peer("a")
        for _ in range(3):
            self.assertEqual(p.once(), "accepted")
        v = self.read()
        self.assertTrue(v.frozen)
        v.results[2]["weights"][0] = "99"
        with self.assertRaises(Conflict):
            p.reveal(v, self.m.load_input(self.ex, None), lambda: None)
        self.assertFalse(names(self.ex.outputs, "v2-open-"))

    def test_budget_pauses_strict_jobs_and_unused_accelerators_do_not_starve_cpu(self):
        self.ex.control(self.r, [Control(1, "lower_budget", 0, self.now)])
        self.assertEqual(self.read().reason, "budget")
        strict = self.ex.publish(
            replace(self.r, version=2, budget="exclusive", priority=9)
        )
        self.assertEqual(View.read(self.ex, strict, self.now).reason, "ownership")
        gpu = self.ex.publish(
            replace(self.r, version=3, compute="gpu_only", priority=9)
        )
        cpu = self.ex.publish(replace(self.r, version=4, priority=0))
        b = self.peer("b")
        self.assertEqual(b.once(), "accepted")
        self.assertEqual(len(View.read(self.ex, cpu, self.now).results), 1)
        self.assertFalse(View.read(self.ex, gpu, self.now).attempts)
        self.assertEqual(b.skips[gpu.request.key], "incompatible")
        self.assertFalse(View.read(self.ex, strict, self.now).attempts)

    def test_cross_plan_cache_rechecks_identity_and_permissions(self):
        p = self.peer("first")
        self.assertEqual(p.once(), "accepted")
        self.ex.control(self.r, [Control(1, "pause", 0, int(time.time()))])
        other = self.ex.publish(replace(self.r, version=2))
        with patch(
            "fertile_finance.runtime.research.node._isolated",
            side_effect=AssertionError("cache expected"),
        ):
            self.assertEqual(p.once(), "accepted")
        after = View.read(self.ex, other, int(time.time()))
        self.assertTrue(next(iter(after.attempts.values())).last.cached)
        self.assertEqual(after.evidence, self.read().evidence)

    def test_study_registry_only_materializes_matching_revision(self):
        root = self.root / "registry"
        inbox = Local(root / "research-v2")
        db = sqlite3.connect(inbox.root / "requests.sqlite")
        self.addCleanup(db.close)
        sql = Path(__file__).resolve().parents[1] / "sql/research-requests.sql"
        db.executescript(sql.read_text())
        with db:
            db.execute(
                "INSERT INTO requests VALUES(?,?,?,?,?)",
                (
                    self.r.key,
                    self.r.research_id,
                    self.r.version,
                    encode(asdict(self.r)).decode(),
                    self.now,
                ),
            )
        self.assertEqual(sync(self.ex, root), {self.r.key: "queued"})
        with db:
            db.execute(
                "INSERT INTO controls VALUES(?,?,?,?,?)",
                (self.r.key, 1, "pause", 0, self.now),
            )
        self.assertEqual(sync(self.ex, root), {self.r.key: "paused"})
        self.assertEqual(self.peer("n").once(), "idle")
        report = json.loads(db.execute("SELECT snapshot FROM summaries").fetchone()[0])
        self.assertEqual(report["revision"], 1)

    def test_empty_week_does_not_invent_resource_use(self):
        report = weekly(
            self.ex.state, start=0, end=3600, cadence=60, coverage=None, paper=[]
        )
        self.assertEqual(report["observation"], "unknown")
        self.assertEqual(report["resource_trend"], "unknown")
        self.assertNotIn("cpu_bps", report)
        self.assertNotIn("attempts", report)

    def test_dedicated_drive_boundaries(self):
        config = self.root / "config"
        config.write_text(
            "[research-in]\ntype=drive\nroot_folder_id=syntheticInput\n[research-out]\ntype=drive\nroot_folder_id=syntheticOutput\n"
        )
        config.chmod(0o600)
        drive = Drive(self.ex.state, config, "research-in")
        name = "v2-release-" + "b" * 64 + ".json"
        meta = {
            "ID": "syntheticIdentifier",
            "Path": name,
            "Size": 8,
            "ModTime": "now",
            "IsDir": False,
        }
        with (
            patch.object(drive, "_call", return_value=encode([meta, meta])),
            self.assertRaises(Conflict),
        ):
            names(drive, "v2-release-")

        def fake(*args):
            if args[0] == "lsjson":
                return encode([meta])
            self.assertEqual(args[:3], ("backend", "copyid", "research-in:"))
            self.assertEqual(args[3], "syntheticIdentifier")
            Path(args[4]).write_bytes(b"verified")
            return b""

        with patch.object(drive, "_call", side_effect=fake):
            self.assertEqual(drive.get(name), b"verified")
        config.write_text('{"k":1,"k":2}')
        with self.assertRaises(ValueError):
            private_json(config)


class Admission(unittest.TestCase):
    def test_vetoes_hysteresis_and_single_sample_replay(self):
        now = int(time.time())
        s = fixture_sample(now)
        g = Gate(replace(fixture_policy(), healthy_samples=2))
        self.assertEqual(g.observe(s, now).action, "wait")
        self.assertEqual(g.observe(s, now).action, "wait")
        self.assertEqual(
            g.observe(replace(s, observed=now + 1), now + 1).action, "accept"
        )
        self.assertEqual(
            g.observe(replace(s, observed=now + 2, cpu_bps=10000), now + 2).action,
            "drain",
        )
        self.assertEqual(
            g.observe(replace(s, observed=now + 3, cpu_bps=10000), now + 3).action,
            "checkpoint",
        )
        for k, value in (
            ("mounted", False),
            ("disk", 0),
            ("user_active", True),
            ("fresh", False),
            ("protected", True),
            ("memory", 0),
            ("clock_error", 20),
        ):
            self.assertEqual(
                Gate(fixture_policy()).observe(replace(s, **{k: value}), now).action,
                "checkpoint",
            )
        self.assertEqual(Gate(fixture_policy()).observe(s, now + 100).reason, "stale")
        self.assertEqual(Gate(fixture_policy()).observe(None, now).action, "checkpoint")
        self.assertEqual(
            Gate(fixture_policy()).observe(replace(s, authorized=False), now).action,
            "terminate",
        )

    def test_unavailable_gpu_is_not_permission_to_fall_back(self):
        r = replace(example(1), compute="prefer_gpu")
        self.assertIsNone(compatible(r, cached=True, accelerated=False, parity=True))
        fallback = replace(r, cpu_fallback=True)
        self.assertIsNone(
            compatible(fallback, cached=True, accelerated=False, parity=False)
        )
        self.assertEqual(
            compatible(fallback, cached=True, accelerated=False, parity=True), "cpu"
        )
        self.assertEqual(
            compatible(fallback, cached=True, accelerated=True, parity=True), "gpu"
        )
        self.assertIsNone(
            compatible(
                replace(r, compute="data_local"),
                cached=False,
                accelerated=False,
                parity=True,
            )
        )
        self.assertLess(rank(0, 40000, False, 400, "a"), rank(9, 0, True, 1, "b"))
        self.assertLess(rank(1, 0, True, 80, "a"), rank(1, 0, False, 1, "b"))

    def test_report_percentiles_missing_intervals_and_no_false_gpu_claim(self):
        readings = [replace(fixture_sample(t), cpu_bps=t) for t in range(5, 100)]
        local = summarize(readings, 0, 100, 1)
        self.assertEqual(local["missing_bps"], 500)
        self.assertEqual(local["metrics"]["cpu_bps"]["p95"], 95)
        self.assertEqual(local["metrics"]["cpu_bps"]["p99"], 99)
        self.assertEqual(local["trend"], "rising")
        self.assertIsNone(local["metrics"]["gpu_bps"])
