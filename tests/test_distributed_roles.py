"""A scoped publisher, developer and independent evaluator share no local DB."""

from dataclasses import asdict, replace
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
import unittest
from unittest.mock import patch

from fertile_finance.core.research_plan import encode
from fertile_finance.core.study_request import example
from fertile_finance.runtime.research.distributed import launch, parser
from fertile_finance.runtime.research.exchange import Exchange
from fertile_finance.runtime.research.events import View
from fertile_finance.runtime.research.node import Node, YieldWork
from fertile_finance.runtime.research.resources import (
    Gate,
    Monitor,
    fixture_policy,
    fixture_sample,
    record,
)
from fertile_finance.runtime.research import sensors
from fertile_finance.runtime.research.storage import Local


class RoleTest(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.share = self.root / "exchange"
        self.source = Local(self.root / "source").root
        self.registry = self.root / "inbox"
        self.r = example(int(time.time()) + 3600)
        other = replace(self.r, research_id="other", priority=9, seed=5)
        db = sqlite3.connect(
            Local(self.registry / "research-v2").root / "requests.sqlite"
        )
        self.db = db
        self.addCleanup(db.close)
        db.executescript(
            (
                Path(__file__).resolve().parents[1] / "sql/research-requests.sql"
            ).read_text()
        )
        with db:
            for request in (self.r, other):
                db.execute(
                    "INSERT INTO requests VALUES(?,?,?,?,?)",
                    (
                        request.key,
                        request.research_id,
                        request.version,
                        encode(asdict(request)).decode(),
                        int(time.time()),
                    ),
                )
        self.invoke("pub", "sync", "--registry", self.registry)

    def invoke(self, who, operation, *args):
        return launch(
            parser().parse_args(
                [
                    operation,
                    "--fixture",
                    str(self.share),
                    "--root",
                    str(self.root / who),
                    *map(str, args),
                ]
            )
        )

    def test_original_business_deadline_stops_before_claim_even_during_transport(self):
        state = Local(self.root / "strict-worker")
        ex = Exchange.connect(state, None, self.share)
        now = int(time.time())
        sample = replace(fixture_sample(now), valid_until=now + 2)
        state.put("sample", encode(asdict(sample)))
        state.put("policy", encode(asdict(fixture_policy())))
        monitor = Monitor(
            state, state.root / "policy", state.root / "sample", isolated=False
        )
        release = ex.manifests()[self.r.key]
        view = View.read(ex, release, now)
        node = Node(ex, monitor, only=self.r.key, phase="candidate")
        self.addCleanup(node.close)
        directive, load = ex.directive, node.ledger.load
        received = False

        def loaded(*args, **kwargs):
            nonlocal received
            data = load(*args, **kwargs)
            received = True
            return data

        def delayed(*args, **kwargs):
            control = directive(*args, **kwargs)
            if received:
                clock.return_value = now + 2
            return control

        with (
            patch.object(time, "time", return_value=now) as clock,
            patch.object(ex, "directive", delayed),
            patch.object(node.ledger, "load", loaded),
            self.assertRaises(YieldWork),
        ):
            node.claim(view, view.free[0], "cpu")
        self.assertTrue(received)
        self.assertFalse(View.read(ex, release, now + 2).attempts)

    def test_expired_acknowledgment_remains_pending_until_fresh_after_restart(self):
        state = Local(self.root / "delivery")
        ex = Exchange.connect(state, None, self.share)
        now = int(time.time())
        sample = replace(fixture_sample(now), valid_until=now + 2)
        state.put("sample", encode(asdict(sample)))
        state.put("policy", encode(asdict(fixture_policy())))
        release = ex.manifests()[self.r.key]

        def start():
            monitor = Monitor(
                state, state.root / "policy", state.root / "sample", isolated=False
            )
            return Node(ex, monitor, only=self.r.key, phase="candidate")

        node = start()
        get = ex.outputs.get

        def delayed(name, *args, **kwargs):
            result = get(name, *args, **kwargs)
            if result is None and name.startswith("v2-event-"):
                row = node.ledger.db.execute(
                    "SELECT payload FROM outbox WHERE name=? AND sent=0", (name,)
                ).fetchone()
                if row and json.loads(row[0])["kind"] == "accepted":
                    clock.return_value = now + 2
            return result

        with patch.object(time, "time", return_value=now) as clock:
            try:
                with patch.object(ex.outputs, "get", delayed):
                    self.assertEqual(node.once(), "pending")
                self.assertEqual(node.monitor.check().reason, "stale")
                self.assertFalse(View.read(ex, release, now + 2).results)
            finally:
                node.close()
            clock.return_value = now + 5
            node = start()
            self.addCleanup(node.close)
            self.assertFalse(node.ledger.flush(release, now + 5))
            self.assertFalse(View.read(ex, release, now + 5).results)
            clock.return_value = now + 10
            (state.root / "sample").write_bytes(
                encode(asdict(replace(sample, observed=now + 10, valid_until=now + 18)))
            )
            self.assertTrue(node.ledger.flush(release, now + 10))
            self.assertEqual(len(View.read(ex, release, now + 10).results), 1)
            self.assertEqual(node.ledger.count(self.r.key), 1)

    def test_short_signal_expiry_streak_and_legacy_input(self):
        now = int(time.time())
        before = fixture_sample(now - 4)
        for invalid in (False, 0, -1, "1", 2**40 + 1):
            with self.assertRaises(ValueError):
                replace(before, valid_until=invalid)
        policy = replace(fixture_policy(), healthy_samples=2)
        sample = replace(before, valid_until=now - 2)
        gate = Gate(policy)
        self.assertEqual(gate.observe(sample, now - 3).action, "wait")
        self.assertEqual(gate.observe(sample, now - 2).reason, "stale")
        for delay, expected in [(0, "accept"), (1, "wait")]:
            state = Local(self.root / f"health-{delay}")
            record(state, sample)
            current = replace(sample, observed=now - 2 + delay, valid_until=now + 3)
            record(state, current)
            state.put("sample", encode(asdict(current)))
            state.put("policy", encode(asdict(policy)))
            with patch.object(time, "time", return_value=now) as clock:
                monitor = Monitor(
                    state, state.root / "policy", state.root / "sample", isolated=False
                )
                self.assertEqual(monitor.check().action, expected)
                clock.return_value = now + 3
                self.assertEqual(monitor.check().reason, "stale")
        self.assertEqual(Gate(fixture_policy()).observe(before, now).action, "accept")

    def test_measure_cannot_extend_a_short_business_deadline(self):
        state = Local(self.root / "meter")
        now = int(time.time())
        sample = replace(fixture_sample(now), valid_until=now + 1)
        supplied = asdict(sample)
        for key in (
            "cpu_bps",
            "core_bps",
            "iowait_bps",
            "network_in",
            "network_out",
            "memory",
            "swap",
            "disk",
        ):
            del supplied[key]
        state.put("signal", encode(supplied))
        state.put("policy", encode(asdict(fixture_policy())))
        with (
            patch.object(
                sensors,
                "pressure",
                return_value={"cpu_bps": 0, "core_bps": 0, "iowait_bps": 0},
            ),
            patch.object(sensors, "counters", return_value={"memory": 2, "swap": 0}),
            patch.object(time, "sleep"),
            patch.object(time, "time", return_value=now) as clock,
        ):
            args = (state.root, state.root / "signal", state.root / "policy")
            sensors.measure(*args)
            prior = state.require("sample.json")
            self.assertEqual(json.loads(prior)["valid_until"], now + 1)
            for moments in ([now + 1], [now, now + 1]):
                clock.side_effect = moments
                with self.assertRaises(PermissionError):
                    sensors.measure(*args)
                self.assertEqual(state.require("sample.json"), prior)

    def work(self, who, phase):
        return self.invoke(
            who,
            "worker",
            "--request",
            self.r.key,
            "--phase",
            phase,
            "--steps",
            9,
            *(["--source", self.source] if phase == "holdout" else []),
        )["outcomes"]

    def verify(self, *args):
        return self.invoke(
            "evaluator",
            "sync",
            "--registry",
            self.registry,
            "--request",
            self.r.key,
            "--verify",
            "--verify-existing",
            "--source",
            self.source,
            *args,
        )["studies"][self.r.key]

    def test_bound_roles_and_replay(self):
        self.assertEqual(self.work("evaluator", "holdout"), {"idle": 1})
        self.assertEqual(self.work("dev", "candidate"), {"accepted": 3, "idle": 1})
        self.assertFalse(list((self.share / "output").glob("v2-open-*")))
        with (
            patch.object(Exchange, "publish", side_effect=AssertionError),
            patch.object(Exchange, "control", side_effect=AssertionError),
        ):
            self.assertNotEqual(self.verify(), "complete")
            self.assertEqual(
                self.work("evaluator", "holdout"), {"accepted": 1, "idle": 1}
            )
            before = {p: p.read_bytes() for p in self.share.rglob("*") if p.is_file()}
            self.assertEqual(self.verify("--observe-only"), "complete")
            self.assertEqual(
                before,
                {p: p.read_bytes() for p in self.share.rglob("*") if p.is_file()},
            )
            self.assertEqual(self.verify(), "complete")
        self.assertEqual(len(list((self.share / "output").glob("v2-open-*"))), 1)
        progress = json.loads(
            self.db.execute(
                "SELECT snapshot FROM summaries WHERE digest=?", (self.r.key,)
            ).fetchone()[0]
        )
        self.assertEqual(progress["status"], "complete")
        self.assertEqual(progress["attempts"], 4)
        self.assertTrue(
            (self.root / "evaluator" / f"report-{progress['report']}.json").is_file()
        )
        self.assertEqual(
            self.invoke("pub", "sync", "--registry", self.registry)["studies"][
                self.r.key
            ],
            "complete",
        )
        self.assertEqual(
            self.db.execute(
                'SELECT count(*) FROM summaries WHERE snapshot LIKE \'%"status":"queued"%\''
            ).fetchone()[0],
            1,
        )

    def test_local_review_survives_ordinary_sync_without_remote_attestation(self):
        self.assertEqual(self.work("dev", "candidate"), {"accepted": 3, "idle": 1})
        self.assertEqual(self.work("evaluator", "holdout"), {"accepted": 1, "idle": 1})
        key = self.r.key

        def ordinary():
            return self.invoke(
                "pub", "sync", "--registry", self.registry, "--request", key
            )["studies"][key]

        def local():
            return json.loads(
                self.db.execute(
                    "SELECT snapshot FROM summaries WHERE digest=?", (key,)
                ).fetchone()[0]
            )

        self.assertEqual(ordinary(), "review")
        before = {p: p.read_bytes() for p in self.share.rglob("*") if p.is_file()}
        self.assertEqual(self.verify("--observe-only"), "complete")
        prior = local()
        self.assertEqual(len(prior["report"]), 64)
        self.assertEqual(ordinary(), "complete")
        self.assertEqual(local()["report"], prior["report"])
        self.assertEqual(
            before, {p: p.read_bytes() for p in self.share.rglob("*") if p.is_file()}
        )
        for change in ({"report": "a" * 64}, {"revision": 1}, {"verdict": "rejected"}):
            with self.db:
                self.db.execute(
                    "UPDATE summaries SET snapshot=? WHERE digest=?",
                    (encode(prior | change).decode(), key),
                )
            self.assertEqual(ordinary(), "review")
            self.assertEqual(local()["report"], "")
        self.assertEqual(self.verify("--observe-only"), "complete")
        with self.db:
            self.db.execute(
                "INSERT INTO controls VALUES(?,1,'cancel',0,?)", (key, int(time.time()))
            )
        self.assertEqual(ordinary(), "cancelled")
        self.assertEqual(local()["report"], "")

    def test_stop_pass_has_no_weekly_or_publication_dependency(self):
        with self.db:
            self.db.execute(
                "INSERT INTO controls VALUES(?,?,?,?,?)",
                (self.r.key, 1, "cancel", 0, int(time.time())),
            )
        with (
            patch.object(Exchange, "publish", side_effect=AssertionError),
            patch(
                "fertile_finance.runtime.research.distributed.weekly",
                side_effect=AssertionError,
            ),
        ):
            self.invoke("pub", "sync", "--registry", self.registry, "--stops-only")
        self.assertEqual(self.work("dev", "candidate"), {"idle": 1})
        self.assertFalse(list((self.share / "output").glob("v2-event-*")))

    def test_invalid_role_combinations_fail_before_discovery(self):
        for args in [
            ("worker", "--phase", "holdout", "--request", self.r.key),
            (
                "worker",
                "--phase",
                "candidate",
                "--source",
                self.source,
                "--request",
                self.r.key,
            ),
            ("worker", "--phase", "candidate"),
            ("sync", "--registry", self.registry, "--stops-only", "--observe-only"),
            ("sync", "--registry", self.registry, "--verify-existing", "--verify"),
            (
                "sync",
                "--registry",
                self.registry,
                "--verify-existing",
                "--request",
                self.r.key,
            ),
        ]:
            with self.assertRaises((PermissionError, ValueError)):
                self.invoke("bad", *args)
        self.assertFalse((self.root / "bad").exists())

    def test_lightweight_factor_approval(self):
        subprocess.run(
            [
                sys.executable,
                "-I",
                "-S",
                "-B",
                "-c",
                "import sys;sys.path.insert(0,sys.argv[1]);"
                "from fertile_finance.domain.factor_approvals import FactorResearchCatalog,ResearchError;"
                "from fertile_finance.core.research_errors import ResearchError as E;"
                "assert E is ResearchError;FactorResearchCatalog()",
                str(Path(__file__).resolve().parents[1] / "python"),
            ],
            check=True,
        )
