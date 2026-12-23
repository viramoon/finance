"""Multiple independent roots, fake transport and protected local measurements."""

from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import asdict, replace
from datetime import datetime
from fnmatch import fnmatchcase
from importlib.util import find_spec
from itertools import product
import json
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory, TemporaryFile
from threading import Barrier
import time
import unittest
from unittest.mock import patch

from fertile_finance.core.research_plan import decode, digest, encode
from fertile_finance.core.study_evidence import sample_request
from fertile_finance.core.study_request import Control, example
from fertile_finance.runtime.research import ledger, package, reporting, storage
from fertile_finance.runtime.research.disclosure import exposure
from fertile_finance.runtime.research.events import Event, View
from fertile_finance.runtime.research.exchange import (
    Conflict,
    Exchange,
    Release,
    RequiresPublication,
    Stopped,
    _stops,
    put,
    names,
)
from fertile_finance.runtime.research.node import Node, YieldWork
from fertile_finance.runtime.research.publish import prepare
from fertile_finance.runtime.research.resources import (
    Gate,
    Monitor,
    fixture_policy,
    fixture_sample,
    observations,
    record,
    summarize,
)
from fertile_finance.runtime.research.sensors import counters, pressure, ticks
from fertile_finance.runtime.research.storage import Local


class SyntheticRemote:
    """Exercise the real Drive file-ID path. Never spawn a transport process."""

    def __init__(self):
        self.objects = {}
        self.calls = []
        self.after: Callable[[str], None] | None = None

    def __call__(self, args, timeout, **kwargs):
        if timeout <= 0 or args[0] != "rclone":
            raise AssertionError("unexpected transport call")
        operation = args[1]
        self.calls.append(operation)
        if operation == "lsjson":
            pattern = args[args.index("--include") + 1][1:]
            result = encode(
                [
                    {
                        "Path": name,
                        "ID": key,
                        "IsDir": False,
                        "Size": len(raw),
                        "ModTime": "immutable",
                    }
                    for (remote, name), (key, raw) in self.objects.items()
                    if args[2] == remote and fnmatchcase(name, pattern)
                ]
            )
        elif operation == "backend":
            if args[2] != "copyid":
                raise AssertionError("expected ID read")
            [(data,)] = [
                (raw,)
                for (remote, _), (key, raw) in self.objects.items()
                if remote == args[3] and args[4] == key
            ]
            Path(args[5]).write_bytes(data)
            result = b""
        elif operation == "copyto":
            remote, name = args[3].split(":", 1)
            if "--immutable" not in args or "--ignore-existing" not in args:
                raise AssertionError("mutable upload")
            self.objects.setdefault(
                (remote + ":", name),
                (digest(args[3].encode()), Path(args[2]).read_bytes()),
            )
            result = b""
        else:
            raise AssertionError("unexpected operation")
        if self.after:
            self.after(operation)
        return result


class RecoveryTest(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.now = int(time.time())
        self.r = example(self.now + 3600)
        self.ex = self.exchange("publisher")

    def exchange(self, name):
        return Exchange.connect(Local(self.root / name), None, self.root / "exchange")

    def peer(self, name):
        ex = self.exchange(name)
        node = Node(ex, Monitor(ex.state, None, None, isolated=True))
        self.addCleanup(node.close)
        return node

    def view(self, m):
        return View.read(self.ex, m, int(time.time()))

    def complete(self):
        m = self.ex.publish(self.r)
        node = self.peer("working")
        for _ in range(4):
            self.assertEqual(node.once(), "accepted")
        return m

    def inbox(self, request):
        folder = self.root / "registry"
        state = Local(folder / "research-v2")
        db = sqlite3.connect(state.root / "requests.sqlite")
        self.addCleanup(db.close)
        sql = Path(__file__).resolve().parents[1] / "sql/research-requests.sql"
        db.executescript(sql.read_text())
        with db:
            db.execute(
                "INSERT INTO requests VALUES(?,?,?,?,?)",
                (
                    request.key,
                    request.research_id,
                    request.version,
                    encode(asdict(request)).decode(),
                    self.now,
                ),
            )
        return folder, db

    def test_two_simultaneous_claims_admit_one_result(self):
        m = self.ex.publish(self.r)
        before_upload = Barrier(2, timeout=20)
        claimed = Barrier(2, timeout=20)
        original = Release.load_input

        def synchronized(release, ex, grant):
            value = original(release, ex, grant)
            if not getattr(ex, "crossed", False):
                ex.crossed = True
                before_upload.wait()
            return value

        def run(name):
            ex = self.exchange(name)
            peer = Node(ex, Monitor(ex.state, None, None, isolated=True))
            try:
                choice = peer.select()
                assert choice
                first = peer.claim(*choice)
                claimed.wait()
                return peer.execute(m, first)
            finally:
                peer.close()

        with (
            patch.object(Release, "load_input", synchronized),
            ThreadPoolExecutor(2) as pool,
        ):
            results = list(pool.map(run, ("a", "b")))
        self.assertEqual(sorted(results), ["accepted", "yielded"])
        final = self.view(m)
        self.assertEqual(
            (len(final.attempts), len(final.results), final.failures), (2, 1, 1)
        )

    def test_lost_result_transfer_recovers_checkpoint_from_terminal_yield(self):
        m = self.ex.publish(self.r)
        first = self.peer("first")
        original = ledger.put

        def offline(folder, name, raw):
            if name.startswith("v2-result-"):
                raise OSError("unavailable")
            original(folder, name, raw)

        with patch.object(ledger, "put", side_effect=offline):
            self.assertEqual(first.once(), "pending")
        self.assertTrue(first.ledger.flush(m, int(time.time()) + 10))
        self.assertEqual(len(self.view(m).checkpoints), 1)
        with patch(
            "fertile_finance.runtime.research.node._isolated",
            side_effect=AssertionError("lost checkpoint"),
        ):
            self.assertEqual(self.peer("second").once(), "accepted")
        self.assertEqual(len(self.view(m).results), 1)

    def test_warm_observer_requires_receipt_but_not_permanent_presence(self):
        m = self.complete()
        v = self.view(m)
        monitor = Monitor(self.ex.state, None, None, isolated=True)
        monitor.policy = replace(monitor.policy, attempts=0)
        self.assertEqual(
            reporting.snapshot(self.ex, v, None, monitor=monitor)["reason"],
            "unverified",
        )
        monitor.policy = replace(monitor.policy, attempts=1)
        first = reporting.snapshot(self.ex, v, None, monitor=monitor)
        self.assertEqual(first["status"], "complete")
        root = self.root / "exchange/output"
        for file in root.glob("v2-session-*"):
            file.unlink()
        with patch.object(
            reporting, "evaluate_trial", side_effect=AssertionError("duplicate replay")
        ):
            second = reporting.snapshot(self.ex, v, None, monitor=monitor)
        self.assertEqual((second["report"], second["sessions"]), (first["report"], []))
        (root / f"v2-result-{v.final_key}.json").unlink()
        self.assertEqual(self.view(m).reason, "conflict")
        self.assertEqual(
            reporting.snapshot(self.ex, v, None, monitor=monitor)["status"], "review"
        )

    def test_disclosure_rejects_intersection_even_for_different_partition_bytes(self):
        m = self.ex.publish(self.r)
        other = self.ex.publish(
            replace(self.r, version=2, validation=self.r.validation - 1)
        )
        self.assertNotEqual(m.plan.holdout, other.plan.holdout)
        db = self.peer("evaluator").ledger.db
        exposure(self.ex, m, "1" * 64, None, reserve=db)
        exposure(self.ex, m, "1" * 64, None, reserve=db)
        with self.assertRaises(Conflict):
            exposure(self.ex, other, "2" * 64, None, reserve=db)
        self.assertEqual(len(names(self.ex.outputs, "v2-open-")), 1)

    def test_stopped_before_publication_and_interrupted_controls(self):
        for i, action in enumerate(("cancel", "pause", "lower_budget"), 1):
            r = replace(self.r, version=i)
            with self.assertRaises(Stopped):
                self.ex.publish(r, changes=[Control(1, action, 0, self.now)])
        self.assertFalse(self.ex.manifests())
        self.assertFalse(list((self.root / "exchange/input").glob("part-*")))
        r = replace(self.r, version=4)
        m = self.ex.publish(r)
        changes = [
            Control(1, "pause", 0, self.now),
            Control(2, "resume", 0, self.now),
            Control(3, "pause", 0, self.now),
        ]
        send = self.ex.inputs.put

        def interrupt(name, raw):
            if decode(raw)["revision"] == 2:
                raise OSError("interrupted suffix")
            send(name, raw)

        with (
            patch.object(self.ex.inputs, "put", side_effect=interrupt),
            self.assertRaises(OSError),
        ):
            self.ex.control(r, changes)
        with self.assertRaises(ValueError):
            self.ex.directive(r)
        self.ex.control(r, changes)
        self.assertEqual(self.view(m).status, "paused")

    def test_control_revision_cannot_authorize_a_claim_while_paused(self):
        m = self.ex.publish(self.r)
        job = self.view(m).free[0]
        self.ex.control(self.r, [Control(1, "pause", 0, self.now)])
        bad = Event.claim(job, "a" * 32, 1, self.now, 30, "cpu")
        put(
            self.ex.outputs,
            f"v2-event-{self.r.key}-{bad.key}.json",
            encode(asdict(bad)),
        )
        self.assertEqual(self.view(m).status, "review")

    def test_zero_revision_detects_remote_history_and_missing_witnesses(self):
        first, second, empty, stop, mixed = (
            replace(self.r, version=i) for i in range(1, 6)
        )
        path, db = self.inbox(first)
        for r in (second, empty, stop, mixed):
            self.inbox(r)
        pause = Control(1, "pause", 0, self.now)
        self.ex.publish(first)
        self.ex.control(first, [pause, Control(2, "resume", 0, self.now)])
        self.ex.control(second, [pause])
        with db:
            db.execute(
                "INSERT INTO controls VALUES(?,1,'cancel',0,?)", (stop.key, self.now)
            )
            db.execute(
                "INSERT INTO controls VALUES(?,1,'priority',2,?)", (mixed.key, self.now)
            )
            db.execute(
                "INSERT INTO controls VALUES(?,2,'cancel',0,?)", (mixed.key, self.now)
            )

        cold = self.exchange("restored")
        with self.assertRaisesRegex(Conflict, "another control history"):
            reporting.propagate_stops(cold, path, None)
        for r, count in ((first, 2), (second, 1)):
            seen = list(cold.cache.root.glob(f"v2-control-{r.key}-*.json.seen"))
            self.assertEqual(len(seen), count)
        self.assertEqual(self.ex.directive(stop).state, "cancelled")
        self.assertEqual(self.ex._controls(mixed), [Control(2, "cancel", 0, self.now)])
        self.assertEqual(self.ex.directive(first).revision, 2)
        self.assertEqual(self.ex.directive(second).revision, 1)
        self.assertEqual(reporting.propagate_stops(cold, path, empty.key), 0)
        self.assertFalse(cold.tighten(empty, []))
        with self.assertRaises(Conflict):
            self.exchange("single").tighten(first, [])
        for publish in (False, True):
            self.assertEqual(
                reporting.sync(cold, path, only=first.key, publish=publish),
                {first.key: "conflict"},
            )
        self.assertFalse(db.execute("SELECT * FROM summaries").fetchall())
        with db:
            db.execute(
                "INSERT INTO controls VALUES(?,1,'pause',0,?)", (first.key, self.now)
            )
        with self.assertRaises(Conflict):
            reporting.propagate_stops(cold, path, first.key)
        with db:
            db.execute("DELETE FROM controls WHERE digest=?", (first.key,))
        for r in (first, second):
            for obj in (self.root / "exchange/input").glob(
                f"v2-control-{r.key}-*.json"
            ):
                obj.unlink()
        # Restart the same root. Each previously witnessed history is still
        # required, even when the listing has rolled all the way back to zero.
        cold = self.exchange("restored")
        for scope in (None, first.key, second.key):
            with self.assertRaises(Conflict):
                reporting.propagate_stops(cold, path, scope)
        self.assertEqual(reporting.propagate_stops(cold, path, empty.key), 0)

    def test_many_empty_histories_share_one_inventory_after_actual_stops(self):
        path, db = self.inbox(self.r)
        stop = replace(self.r, version=130)
        with db:
            db.executemany(
                "INSERT INTO requests VALUES(?,?,?,?,?)",
                (
                    (
                        r.key,
                        r.research_id,
                        r.version,
                        encode(asdict(r)).decode(),
                        self.now,
                    )
                    for r in (replace(self.r, version=i) for i in range(2, 131))
                ),
            )
            db.execute(
                "INSERT INTO controls VALUES(?,1,'cancel',0,?)", (stop.key, self.now)
            )
        config = self.root / "transport"
        config.write_text(
            "[research-in]\ntype=drive\nroot_folder_id=fixtureInput\n"
            "[research-out]\ntype=drive\nroot_folder_id=fixtureOutput\n"
        )
        config.chmod(0o600)
        ex = Exchange.connect(Local(self.root / "sweep"), config, None)
        remote = SyntheticRemote()
        target = f"/v2-control-{stop.key}-*.json"
        bulk = "/v2-control-*.json"
        with patch.object(storage, "command", side_effect=remote) as transport:
            for scope, expected in (
                (None, [target, target, bulk]),
                (None, [target, bulk]),
                (self.r.key, [f"/v2-control-{self.r.key}-*.json"]),
            ):
                transport.reset_mock()
                self.assertEqual(reporting.propagate_stops(ex, path, scope), 0)
                listings = []
                for call in transport.call_args_list:
                    args = call.args[0]
                    if args[1] == "lsjson":
                        self.assertEqual(args[2], "research-in:")
                        pattern = args[args.index("--include") + 1]
                        if "*" in pattern:
                            listings.append(pattern)
                self.assertEqual(listings, expected)
            self.assertEqual(remote.calls.count("copyto"), 1)
            self.assertEqual(ex.directive(stop).state, "cancelled")
            transport.reset_mock()
            reporting.propagate_stops(ex, path, self.r.key, publishing=True)
            transport.assert_not_called()
            with (
                patch.object(storage, "command", side_effect=OSError),
                self.assertRaises(OSError),
            ):
                reporting.propagate_stops(ex, path, self.r.key)

    def test_concurrent_writers_cannot_merge_different_control_witnesses(self):
        self.ex.publish(self.r)
        worker = self.peer("worker")
        self.assertEqual(worker.once(), "accepted")
        prefix = f"v2-event-{self.r.key}-"
        seen = tuple(
            sorted(n[len(prefix) : -5] for n in names(self.ex.outputs, prefix))
        )
        self.assertTrue(seen)
        changes = [Control(1, "lower_budget", 2, int(time.time()))]
        second = self.exchange("no-report")
        before, after = Barrier(2, timeout=20), Barrier(2, timeout=20)

        def race(folder, name, raw):
            before.wait()
            verified = put(folder, name, raw)
            after.wait()
            return verified

        with (
            patch.object(second, "authorized", side_effect=PermissionError),
            patch("fertile_finance.runtime.research.exchange.put", side_effect=race),
            ThreadPoolExecutor(2) as pool,
        ):
            attempts = [
                pool.submit(ex.tighten, self.r, changes) for ex in (self.ex, second)
            ]
            for attempt in attempts:
                with self.assertRaisesRegex(Conflict, "Control readback failed"):
                    attempt.result()
        rows = self.ex._controls(self.r)
        self.assertEqual(rows, changes * 2)
        self.assertCountEqual([row.observed for row in rows], [(), seen])
        with self.assertRaises(Conflict):
            second.tighten(self.r, changes)
        self.assertEqual(worker.once(), "idle")
        self.assertEqual(worker.skips[self.r.key], "conflict")
        self.assertEqual(worker.ledger.count(self.r.key), 1)

    def test_control_readback_cannot_substitute_another_witness(self):
        pause = Control(1, "pause", 0, self.now)
        mixed = [Control(1, "priority", 2, self.now), replace(pause, revision=2)]
        for version, (changes, initial) in enumerate(
            ((c, m) for c in ([pause], mixed) for m in ("other", "empty")), 1
        ):
            r = replace(self.r, version=version)
            original = set()
            mode = initial

            def fork(folder, name, raw):
                verified = put(folder, name, raw)
                original.add(name)
                other = encode({**decode(raw), "observed": ["a" * 64]})
                put(folder, f"v2-control-{r.key}-{digest(other)}.json", other)
                return verified

            def partial(folder, prefix):
                if mode == "empty":
                    return {}
                return {
                    k: v
                    for k, v in names(folder, prefix).items()
                    if (k in original) == (mode == "original")
                }

            with patch(
                "fertile_finance.runtime.research.exchange.names",
                side_effect=partial,
            ):
                with (
                    patch(
                        "fertile_finance.runtime.research.exchange.put",
                        side_effect=fork,
                    ),
                    self.assertRaisesRegex(Conflict, "readback failed"),
                ):
                    self.ex.tighten(r, changes)
                for mode in ("other", "original", "empty"):
                    with self.assertRaisesRegex(Conflict, "missing"):
                        self.exchange("publisher").tighten(r, changes)
            with self.assertRaises(Conflict):
                self.ex.tighten(r, changes)

    def test_verified_control_recovers_after_a_temporarily_empty_listing(self):
        changes = [Control(1, "pause", 0, self.now)]
        with (
            patch("fertile_finance.runtime.research.exchange.names", return_value={}),
            self.assertRaisesRegex(Conflict, "missing"),
        ):
            self.ex.tighten(self.r, changes)
        restored = self.exchange("publisher")
        with patch.object(
            restored.inputs, "put", side_effect=AssertionError("repeat write")
        ):
            self.assertTrue(restored.tighten(self.r, changes))
        self.assertEqual(restored.directive(self.r).state, "paused")

    def test_initialized_controller_requires_the_original_witness_directory(self):
        state = Local(self.root / "restored")
        cache = state.root / "witness"
        with (
            patch.object(state, "put", side_effect=OSError),
            self.assertRaises(OSError),
        ):
            Exchange.connect(state, None, self.root / "exchange")
        self.assertTrue(cache.is_dir())
        self.assertIsNone(state.get("exchange.id"))
        self.exchange("restored")
        self.assertTrue(state.get("exchange.id"))
        # A verified empty backup may restore an empty directory explicitly.
        cache.rmdir()
        with self.assertRaises(FileNotFoundError):
            self.exchange("restored")
        self.assertFalse(cache.exists())
        cache.mkdir(mode=0o700)
        observer = self.exchange("restored")
        r = self.r
        path, _ = self.inbox(r)
        self.ex.publish(r)
        observer.manifests()
        pause = Control(1, "pause", 0, self.now)
        self.ex.control(r, [pause])
        self.assertEqual(observer.directive(r).state, "paused")
        (obj,) = (self.root / "exchange/input").glob("v2-control-*.json")
        (cache / (obj.name + ".seen")).unlink()
        obj.rename(self.root / "hidden")
        kept = cache.rename(self.root / "offline")
        with self.assertRaises(FileNotFoundError):
            self.exchange("restored")
        with self.assertRaises(Conflict):
            observer.tighten(r, [])
        self.assertFalse(cache.exists())
        kept.rename(cache)
        self.assertTrue((cache / obj.name).is_file())
        for scope in (None, r.key):
            with self.assertRaises(Conflict):
                reporting.propagate_stops(self.exchange("restored"), path, scope)
        peer = self.peer("restored")
        self.assertEqual(peer.once(), "idle")
        self.assertEqual(peer.skips[r.key], "conflict")
        (self.root / "hidden").rename(obj)
        self.assertEqual(peer.once(), "idle")
        self.assertEqual(peer.skips[r.key], "paused")
        self.assertEqual(peer.ledger.count(r.key), 0)

    def test_missing_identity_cannot_rebind_a_used_root(self):
        r = self.r
        self.ex.publish(r)
        peer = self.peer("worker")
        self.assertEqual(peer.once(), "accepted")
        peer.close()
        self.ex.tighten(r, [Control(1, "pause", 0, int(time.time()))])
        self.assertEqual(self.exchange("worker").directive(r).state, "paused")
        state = self.root / "worker"
        identity = (state / "exchange.id").rename(self.root / "saved-id")
        with self.assertRaisesRegex(Conflict, "identity"):
            self.exchange("worker")
        cache = (state / "witness").rename(self.root / "saved-cache")
        (obj,) = (self.root / "exchange/input").glob("v2-control-*.json")
        saved = obj.rename(self.root / "hidden")
        with self.assertRaisesRegex(Conflict, "identity"):
            self.exchange("worker")
        self.assertFalse((state / "exchange.id").exists())
        self.assertFalse((state / "witness").exists())
        identity.rename(state / "exchange.id")
        cache.rename(state / "witness")
        restored = self.peer("worker")
        self.assertEqual(restored.once(), "idle")
        self.assertEqual(restored.skips[r.key], "conflict")
        saved.rename(obj)
        self.assertEqual(restored.once(), "idle")
        self.assertEqual(restored.skips[r.key], "paused")
        self.assertEqual(restored.ledger.count(r.key), 1)

    def test_first_binding_allows_preloaded_inputs_but_not_orphaned_evidence(self):
        for i, marker in enumerate(
            (
                "charges.sqlite",
                "charges.sqlite-wal",
                "charges.sqlite-shm",
                "charges.sqlite-journal",
                f"verified-{self.r.key}.json",
                f"replayed-{self.r.key}.json",
                f"report-{self.r.key}.json",
            )
        ):
            state = Local(self.root / f"incomplete-{i}")
            state.put(marker, b"retained")
            with self.assertRaisesRegex(Conflict, "identity"):
                self.exchange(state.root.name)
            self.assertIsNone(state.get("exchange.id"))
            self.assertFalse((state.root / "witness").exists())
        state = Local(self.root / "unbound")
        Local(state.root / "witness").put(f"v2-intent-{self.r.key}-1.json", b"retained")
        with self.assertRaisesRegex(Conflict, "Unbound"):
            self.exchange("unbound")
        self.assertIsNone(state.get("exchange.id"))
        fresh = Local(self.root / "preloaded")
        for name in (
            "observations",
            f"week-{self.r.key}.json",
            f"part-{self.r.key}.bin",
        ):
            fresh.put(name, b"existing")
        self.assertEqual(self.exchange("preloaded").identity, self.ex.identity)

    def test_read_only_worker_keeps_the_last_attempt_for_writable_storage(self):
        r = self.r
        self.ex.publish(r)
        self.ex.tighten(r, [Control(1, "lower_budget", 2, self.now)])
        node = self.peer("limited")
        self.assertEqual(node.once(), "accepted")
        cache = node.ex.cache.root
        previous = names(self.ex.outputs, "v2-event-")
        self.assertEqual(len(previous), 4)
        with patch("fertile_finance.runtime.research.node.TemporaryFile") as probe:
            try:
                cache.chmod(0o500)
                for _ in range(2):
                    self.assertEqual(node.once(), "idle")
                    self.assertEqual(node.skips[r.key], "permission")
                self.assertEqual(node.ex.directive(r).limit, 2)
                probe.assert_not_called()
            finally:
                cache.chmod(0o700)
            load = node.ledger.load

            def revoke_during_transfer(*args):
                data = load(*args)
                cache.chmod(0o500)
                return data

            try:
                with patch.object(
                    node.ledger, "load", side_effect=revoke_during_transfer
                ) as transfer:
                    self.assertEqual(node.once(), "idle")
                    self.assertEqual(node.skips[r.key], "permission")
                    transfer.assert_called_once()
                    probe.assert_not_called()
            finally:
                cache.chmod(0o700)
            probe.side_effect = OSError("write unavailable despite directory mode")
            self.assertEqual(node.once(), "idle")
            self.assertEqual(node.skips[r.key], "permission")
            probe.assert_called_once()
        self.assertEqual(node.ledger.count(r.key), 1)
        self.assertEqual(names(self.ex.outputs, "v2-event-"), previous)
        self.assertEqual(node.once(), "accepted")
        self.assertEqual(node.ledger.count(r.key), 2)
        with patch("fertile_finance.runtime.research.node.TemporaryFile") as probe:
            self.assertEqual(node.once(), "idle")
            self.assertEqual(node.skips[r.key], "blocked")
            probe.assert_not_called()

    def test_stop_during_storage_probe_keeps_the_last_holdout_attempt(self):
        templates = (self.r, sample_request("intraday-direction-v1", self.r.expires_at))
        cases = product(
            templates,
            ("pause", "lower_budget", "cancel"),
            ("before", "return", "charged"),
        )
        for version, (base, action, when) in enumerate(cases, 1):
            with self.subTest(template=base.template, action=action, when=when):
                r = replace(
                    base,
                    version=version,
                    train=6,
                    validation=5,
                    lookbacks=(2,),
                    trials=1,
                    batch_size=1,
                    retries=0,
                )
                self.assertEqual(r.limit, 2)
                # A separate exchange per case keeps identical receipts and
                # disclosure histories from carrying over across scenarios.
                root = self.root / str(version)

                def connect(name):
                    return Exchange.connect(Local(root / name), None, root / "objects")

                def worker():
                    ex = connect("worker")
                    node = Node(ex, Monitor(ex.state, None, None, isolated=True))
                    self.addCleanup(node.close)
                    return node

                publisher = connect("publisher")
                m = publisher.publish(r)
                node = worker()
                self.assertEqual(node.once(), "accepted")
                stop = Control(
                    1, action, int(action == "lower_budget"), int(time.time())
                )
                record = node.ledger.event
                deliveries = []

                def deliver():
                    sent = pool.submit(publisher.tighten, r, [stop])
                    self.assertTrue(sent.result(timeout=20))
                    observed = connect("observer").directive(r, require_settled=True)
                    self.assertEqual(observed.revision, 1)
                    deliveries.append(node.ledger.count(r.key))

                @contextmanager
                def slow_file(**kwargs):
                    if when == "before":
                        deliver()
                    with TemporaryFile(**kwargs) as file:
                        yield file
                        if when == "return":
                            deliver()

                def record_then_stop(key, event):
                    record(key, event)
                    if when == "charged" and event.kind == "claimed":
                        deliver()

                with (
                    ThreadPoolExecutor(1) as pool,
                    patch(
                        "fertile_finance.runtime.research.node.TemporaryFile", slow_file
                    ),
                    patch.object(node.ledger, "event", record_then_stop),
                ):
                    self.assertEqual(node.once(), "yielded")
                spent = 2 if when == "charged" else 1
                self.assertEqual(deliveries, [spent])
                self.assertEqual(node.ledger.count(r.key), spent)
                self.assertEqual(node.ledger.pending(r.key), 0)
                self.assertEqual(
                    len(View.read(publisher, m, int(time.time())).attempts), spent
                )
                self.assertEqual(len(names(publisher.outputs, "v2-result-")), 1)
                self.assertEqual(len(names(publisher.outputs, "v2-open-")), 0)
                node.close()
                if action == "pause":
                    publisher.control(
                        r, [stop, Control(2, "resume", 0, int(time.time()))]
                    )
                restart = worker()
                finish = action == "pause" and when != "charged"
                self.assertEqual(restart.once(), "accepted" if finish else "idle")
                final = View.read(publisher, m, int(time.time()))
                expected = "cancelled" if action == "cancel" else "blocked"
                self.assertEqual(final.status, "complete" if finish else expected)
                self.assertEqual(
                    final.directive.limit, 1 if action == "lower_budget" else 2
                )
                self.assertEqual(len(final.attempts), spent + finish)
                self.assertEqual(restart.ledger.count(r.key), spent + finish)
                self.assertEqual(restart.ledger.pending(r.key), 0)
                self.assertEqual(
                    len(names(publisher.outputs, "v2-result-")), 1 + finish
                )
                self.assertEqual(len(names(publisher.outputs, "v2-open-")), int(finish))

    def test_only_one_final_read_and_no_charge_after_a_local_veto(self):
        self.ex.publish(self.r)
        for veto, error in (
            ("expired", PermissionError),
            ("storage", PermissionError),
            ("engine", package.EngineChanged),
        ):
            # Selection may already sample the next second after setUp. Keep
            # the same clock through claim, advancing past another boundary.
            with (
                self.subTest(veto=veto),
                patch.object(time, "time", return_value=self.now + 1) as clock,
            ):
                node = self.peer(veto)
                cache = node.ex.cache.root
                probe, directive, source = (
                    node._check_claim_storage,
                    node.ex.directive,
                    package._source,
                )
                choice = node.select()
                assert choice
                self.assertEqual(node.monitor.gate.previous, self.now + 1)
                clock.return_value += 1
                prepared = False
                reads = []

                def prepare_storage(**kwargs):
                    nonlocal prepared
                    probe(**kwargs)
                    if kwargs.get("probe"):
                        prepared = True

                def control(*args, **kwargs):
                    result = directive(*args, **kwargs)
                    if prepared:
                        reads.append(kwargs.get("require_settled"))
                        self.assertEqual(node.monitor.gate.previous, self.now + 2)
                        if veto == "expired":
                            clock.return_value = self.r.expires_at
                        if veto == "storage":
                            cache.chmod(0o500)
                    return result

                def installed(name):
                    if reads and veto == "engine" and name == package.SEARCH:
                        return b"changed during control read"
                    return source(name)

                try:
                    with (
                        patch.object(node, "_check_claim_storage", prepare_storage),
                        patch.object(node.ex, "directive", control),
                        patch.object(package, "_CHANGED", set()),
                        patch.object(package, "_source", installed),
                        self.assertRaises(error) as denied,
                    ):
                        node.claim(*choice)
                finally:
                    cache.chmod(0o700)
                self.assertEqual(reads, [True])
                self.assertEqual(node.ledger.count(self.r.key), 0)
                self.assertEqual(node.ledger.pending(self.r.key), 0)
                if veto == "expired":
                    self.assertEqual(str(denied.exception), "Expired study")
                if veto == "storage":
                    self.assertEqual(
                        str(denied.exception), "Worker witness storage unavailable"
                    )

    def test_clock_rollback_after_selection_yields_before_input_and_charge(self):
        self.ex.publish(self.r)
        node = self.peer("rollback")
        with patch.object(time, "time", return_value=self.now + 1) as clock:
            choice = node.select()
            assert choice
            self.assertEqual(node.monitor.gate.previous, self.now + 1)
            clock.return_value = self.now
            with (
                patch.object(node.ledger, "load", wraps=node.ledger.load) as load,
                self.assertRaisesRegex(YieldWork, "^Admission changed$"),
            ):
                node.claim(*choice)
        load.assert_not_called()
        self.assertEqual(node.ledger.count(self.r.key), 0)
        self.assertEqual(node.ledger.pending(self.r.key), 0)

    def test_local_inventory_failure_is_never_an_empty_listing(self):
        r = self.r
        path, _ = self.inbox(r)
        self.ex.publish(r)
        node = self.peer("local")
        other = replace(r, version=2)
        changes = [Control(1, "pause", 0, self.now)]
        self.ex.control(other, changes)
        cold = self.exchange("cold")
        for folder in (
            cold.cache.root,
            self.ex.cache.root,
            self.root / "exchange/input",
        ):
            for mode in (0o300, 0o100, 0o000, 0o600):
                with self.subTest(folder=folder.name, mode=mode):
                    ex = cold if folder == cold.cache.root else self.ex
                    try:
                        folder.chmod(mode)
                        for scope in (None, r.key):
                            with self.assertRaisesRegex(Conflict, "inventory"):
                                reporting.propagate_stops(ex, path, scope)
                        with self.assertRaisesRegex(Conflict, "inventory"):
                            ex.directive(other)
                    finally:
                        folder.chmod(0o700)
                    self.assertEqual(reporting.propagate_stops(ex, path, None), 0)
        for folder in (node.ex.cache.root, self.root / "exchange/output"):
            try:
                folder.chmod(0o300)
                if folder == node.ex.cache.root:
                    with self.assertRaisesRegex(Conflict, "inventory"):
                        node.once()
                else:
                    self.assertEqual(node.once(), "idle")
                    self.assertEqual(node.skips[r.key], "review")
                self.assertEqual(node.ledger.count(r.key), 0)
            finally:
                folder.chmod(0o700)
        self.assertEqual(node.once(), "accepted")
        try:
            self.ex.cache.root.chmod(0o500)
            self.assertTrue(self.ex.tighten(other, changes))
            self.assertEqual(self.ex.directive(other).state, "paused")
        finally:
            self.ex.cache.root.chmod(0o700)

    def test_verified_control_survives_an_interrupted_local_commit(self):
        r = self.r
        changes = [Control(1, "pause", 0, self.now)]
        config = self.root / "transport"
        config.write_text(
            "[research-in]\ntype=drive\nroot_folder_id=fixtureInput\n"
            "[research-out]\ntype=drive\nroot_folder_id=fixtureOutput\n"
        )
        config.chmod(0o600)
        state = Local(self.root / "writer")
        ex = Exchange.connect(state, config, None)
        remote = SyntheticRemote()
        event = f"v2-event-{r.key}-{'a' * 64}.json"
        remote.objects["research-out:", event] = ("exampleEvent", b"{}")
        store = ex.cache.put

        def interrupt(name, raw):
            if name.startswith("v2-control-"):
                raise OSError("storage interrupted after read by ID")
            return store(name, raw)

        with patch.object(storage, "command", side_effect=remote):
            try:
                ex.cache.root.chmod(0o500)
                with self.assertRaisesRegex(Conflict, "read-only"):
                    ex.tighten(r, changes)
            finally:
                ex.cache.root.chmod(0o700)
            self.assertNotIn("copyto", remote.calls)
            self.assertFalse(list(ex.cache.root.iterdir()))
            with patch.object(ex.cache, "put", interrupt), self.assertRaises(OSError):
                ex.tighten(r, changes)
            self.assertEqual(remote.calls.count("copyto"), 1)
            self.assertEqual(remote.calls.count("backend"), 1)
            self.assertEqual(
                [p.name for p in ex.cache.root.iterdir()], [f"v2-intent-{r.key}-1.json"]
            )
            (original,) = [k for k in remote.objects if k[0] == "research-in:"]
            saved = remote.objects.pop(original)
            row = decode(saved[1])
            self.assertEqual(row["observed"], ["a" * 64])
            other = encode({**row, "observed": []})
            alternate = f"v2-control-{r.key}-{digest(other)}.json"
            remote.objects["research-in:", alternate] = ("otherObject", other)
            for _ in range(2):
                restored = Exchange.connect(state, config, None)
                with self.assertRaises(Conflict):
                    restored.tighten(r, changes)
                with self.assertRaises(Conflict):
                    restored.directive(r)
                remote.objects[original] = saved
            self.assertEqual(remote.calls.count("copyto"), 1)

    def test_intent_only_cold_restore_retries_the_original_control_once(self):
        r = self.r
        self.ex.publish(r)
        path, db = self.inbox(r)
        stop = replace(r, version=2)
        self.inbox(stop)
        with db:
            db.execute(
                "INSERT INTO controls VALUES(?,1,'cancel',0,?)", (stop.key, self.now)
            )
        pause = Control(1, "pause", 0, self.now)
        put(self.ex.outputs, f"v2-event-{r.key}-{'a' * 64}.json", b"{}")
        with (
            patch.object(self.ex.inputs, "put", side_effect=OSError),
            self.assertRaises(OSError),
        ):
            self.ex.tighten(r, [pause])
        key = f"v2-intent-{r.key}-1.json"
        original = self.ex.cache.require(key)
        record = {"digest": r.key, **asdict(pause), "observed": ["a" * 64]}
        self.assertEqual(
            decode(original),
            {
                "exchange": self.ex.identity,
                "record": record,
                "sha256": digest(encode(record)),
            },
        )
        state = Local(self.root / "backup")
        state.put("exchange.id", self.ex.state.require("exchange.id"))
        Local(state.root / "witness").put(key, original)
        ex = self.exchange("backup")
        self.assertEqual(ex.directive(r).revision, 0)
        self.assertFalse(list(ex.cache.root.glob("v2-control-*")))
        self.assertFalse(list(ex.cache.root.glob("*.seen")))
        with self.assertRaisesRegex(Conflict, "Unconfirmed"):
            ex.directive(r, require_settled=True)
        peer = self.peer("backup")
        self.assertEqual(peer.once(), "idle")
        self.assertEqual(peer.skips[r.key], "conflict")
        self.assertEqual(peer.ledger.count(r.key), 0)
        for scope in (r.key, None):
            with self.assertRaisesRegex(Conflict, "intent"):
                reporting.propagate_stops(ex, path, scope)
        self.assertEqual(self.ex.directive(stop).state, "cancelled")
        with self.assertRaises(Conflict):
            ex.publish(r)
        with self.assertRaises(Conflict):
            ex.tighten(r, [replace(pause, created=self.now + 1)])
        put(self.ex.outputs, f"v2-event-{r.key}-{'b' * 64}.json", b"{}")
        with (
            patch.object(
                ex, "authorized", side_effect=AssertionError("new report access")
            ),
            patch.object(ex.inputs, "put", wraps=ex.inputs.put) as write,
        ):
            try:
                ex.cache.root.chmod(0o500)
                with self.assertRaisesRegex(Conflict, "read-only"):
                    ex.tighten(r, [pause])
                write.assert_not_called()
            finally:
                ex.cache.root.chmod(0o700)
            for _ in range(2):
                self.assertTrue(ex.tighten(r, [pause]))
            write.assert_called_once()
        self.assertEqual(ex.cache.require(key), original)
        actual = ex.directive(r, require_settled=True)
        self.assertEqual(actual.state, "paused")
        self.assertEqual(actual.changes[0].observed, ("a" * 64,))
        self.assertTrue(self.ex.tighten(r, [pause]))

    def test_control_intent_checks_binding_revision_and_exact_bytes(self):
        r = self.r
        pause = Control(1, "pause", 0, self.now)
        key = f"v2-intent-{r.key}-1.json"
        record = {"digest": r.key, **asdict(pause)}
        envelope = {
            "exchange": self.ex.identity,
            "record": record,
            "sha256": digest(encode(record)),
        }
        for i, (name, raw) in enumerate(
            (
                (key, encode({**envelope, "exchange": "0" * 64})),
                (key, encode({**envelope, "sha256": "0" * 64})),
                (
                    key,
                    encode({**envelope, "record": {**record, "observed": ["a" * 64]}}),
                ),
                (key, encode({**envelope, "record": {**record, "digest": "a" * 64}})),
                (key, encode(envelope) + b"\n"),
                (key.replace("-1.json", "-2.json"), encode(envelope)),
                (key + ".seen", encode(envelope)),
            )
        ):
            ex = self.exchange(f"bad-{i}")
            ex.cache.put(name, raw)
            with self.assertRaises(ValueError):
                ex.tighten(r, [pause])
            self.assertFalse(names(ex.inputs, "v2-control-"))
        with (
            patch.object(self.ex.cache, "put", return_value=None),
            self.assertRaisesRegex(Conflict, "intent readback"),
        ):
            self.ex.tighten(r, [pause])
        self.assertFalse(names(self.ex.inputs, "v2-control-"))

    def test_uncertain_resume_cannot_be_activated_by_a_stop_only_retry(self):
        r = self.r
        self.ex.publish(r)
        changes = [Control(1, "pause", 0, self.now), Control(2, "resume", 0, self.now)]
        send = self.ex.inputs.put

        def lose_ack(name, raw):
            send(name, raw)
            raise OSError("interrupted acknowledgement")

        with patch.object(self.ex.inputs, "put", lose_ack), self.assertRaises(OSError):
            self.ex.control(r, changes)
        (obj,) = (self.root / "exchange/input").glob("v2-control-*.json")
        self.assertEqual(decode(obj.read_bytes())["action"], "resume")
        hidden = obj.rename(self.root / "hidden")
        ex = self.exchange("publisher")
        with self.assertRaises(Conflict):
            ex.tighten(r, changes[:1])
        with self.assertRaises(RequiresPublication):
            ex.tighten(r, changes)
        self.assertFalse(ex._controls(r))
        changes.append(Control(3, "lower_budget", 1, self.now))
        with self.assertRaises(RequiresPublication):
            ex.tighten(r, changes)
        hidden.rename(obj)
        with (
            patch(
                "fertile_finance.runtime.research.exchange.check_grant",
                side_effect=PermissionError,
            ),
            self.assertRaises(PermissionError),
        ):
            ex.publish(r, changes=changes)
        self.assertEqual(ex._controls(r), changes[1:])
        with self.assertRaises(ValueError):
            ex.directive(r)
        ex.publish(r, changes=changes)
        self.assertEqual(ex.directive(r, require_settled=True).changes, tuple(changes))

    def test_reverse_control_batch_stops_at_the_first_missing_acknowledgement(self):
        changes = [
            Control(1, "priority", 7, self.now),
            Control(2, "lower_budget", 2, self.now),
        ]
        for i, ack in enumerate((None, b"wrong"), 1):
            r = replace(self.r, version=i)
            with (
                patch.object(self.ex.inputs, "put", return_value=ack) as write,
                self.assertRaisesRegex(OSError, "acknowledgement"),
            ):
                self.ex.control(r, changes)
            write.assert_called_once()
            self.assertEqual(decode(write.call_args.args[1])["revision"], 2)
            self.assertIsNone(self.ex.cache.get(f"v2-intent-{r.key}-1.json"))
            self.assertFalse(self.ex._controls(r))

    def test_a_peer_can_spend_across_a_gap_in_the_publishers_listing(self):
        pause, resume = ("pause", 0), ("resume", 0)
        priority, cancel = ("priority", 8), ("cancel", 0)
        low, lower = ("lower_budget", 2), ("lower_budget", 1)
        for version, (initial, attempted, hidden, final, delivered) in enumerate(
            (
                ([pause], [resume], 2, cancel, True),
                ([pause], [resume], 2, pause, True),
                ([pause], [resume], 2, ("lower_budget", 0), True),
                ([pause], [resume, low], 2, lower, True),
                ([pause], [resume, priority], 2, cancel, True),
                ([], [("lower_budget", 4), priority, low], 1, lower, True),
                ([], [("lower_budget", 4), priority, low], 1, cancel, False),
                ([], [pause, resume], 1, cancel, True),
                ([], [pause, resume], 1, cancel, False),
            ),
            1,
        ):
            with self.subTest(attempted=attempted, final=final, delivered=delivered):
                r = replace(self.r, version=version)
                self.ex.publish(r)
                node = self.peer(f"worker-{version}")
                node.only = r.key
                spent = int(final == lower)
                if spent:
                    self.assertEqual(node.once(), "accepted")
                now = int(time.time())
                commands = [
                    Control(i, a, v, now)
                    for i, (a, v) in enumerate([*initial, *attempted, final], 1)
                ]
                if initial:
                    self.ex.control(r, commands[: len(initial)])
                lost = set()
                send = self.ex.inputs.put

                def interrupt(name, raw):
                    if decode(raw)["revision"] != hidden:
                        return send(name, raw)
                    if delivered:
                        send(name, raw)
                    lost.add(name)
                    raise OSError("lost response")

                with (
                    patch.object(self.ex.inputs, "put", interrupt),
                    self.assertRaisesRegex(OSError, "lost response"),
                ):
                    self.ex.control(r, commands[:-1])
                publisher = self.exchange("publisher")
                path, db = self.inbox(r)
                with db:
                    db.executemany(
                        "INSERT INTO controls VALUES(?,?,?,?,?)",
                        [
                            (r.key, c.revision, c.action, c.value, c.created)
                            for c in commands
                        ],
                    )

                def incomplete(folder, prefix):
                    self.assertIs(folder, publisher.inputs)
                    return {
                        k: v for k, v in names(folder, prefix).items() if k not in lost
                    }

                with (
                    patch(
                        "fertile_finance.runtime.research.exchange.names", incomplete
                    ),
                    patch(
                        "fertile_finance.runtime.research.exchange.check_grant",
                        side_effect=PermissionError,
                    ),
                    patch.object(
                        publisher.inputs, "put", wraps=publisher.inputs.put
                    ) as write,
                ):
                    for _ in range(2):
                        with self.assertRaises(RequiresPublication):
                            reporting.propagate_stops(publisher, path, r.key)
                    self.assertEqual(
                        reporting.sync(publisher, path, only=r.key),
                        {r.key: "permission"},
                    )
                    write.assert_called_once()
                    self.assertEqual(
                        decode(write.call_args.args[1])["revision"], len(commands)
                    )
                    with self.assertRaises(Conflict):
                        publisher.directive(r, require_settled=True)
                self.assertEqual(
                    node.ex._controls(r),
                    [c for c in commands if delivered or c.revision != hidden],
                )
                self.assertEqual(node.once(), "idle")
                self.assertEqual(node.ledger.count(r.key), spent)
                self.assertEqual(
                    len(names(self.ex.outputs, f"v2-event-{r.key}-")), 4 * spent
                )
                publisher.publish(r, changes=commands)
                self.assertEqual(node.ex.directive(r).changes, tuple(commands))
                self.assertEqual(node.once(), "idle")
                self.assertEqual(node.ledger.count(r.key), spent)

    def test_stop_writes_preserve_grant_gaps_and_reach_spendable_peers(self):
        pause, resume, priority = ("pause", 0), ("resume", 0), ("priority", 7)
        low, lower = ("lower_budget", 2), ("lower_budget", 1)
        for actions in (
            [pause, resume, priority, low, lower],
            [pause, resume, pause, resume, ("cancel", 0)],
            [priority, pause, priority, resume, lower],
            [("lower_budget", 4), priority, low, priority, lower],
        ):
            rows = [Control(i, a, v, self.now) for i, (a, v) in enumerate(actions, 1)]
            grants = {c.revision for c in rows if c.action in ("resume", "priority")}
            active, limit = True, self.r.limit
            budgets = [limit]
            for action, value in actions:
                if action == "lower_budget":
                    limit = value
                elif action != "priority":
                    active = action == "resume"
                budgets.append(limit if active else 0)

            def prefix(peer):
                return next(
                    (i - 1 for i in range(1, len(rows) + 1) if i not in peer), len(rows)
                )

            def activates(peer, added):
                return any(prefix(peer) < g <= prefix(peer | {added}) for g in grants)

            for state in product(("absent", "visible", "uncertain"), repeat=len(rows)):
                if "uncertain" not in state:
                    continue
                visible = [c for c, s in zip(rows, state) if s == "visible"]
                missing = [c for c in rows if c not in visible]
                unknown = [c.revision for c, s in zip(rows, state) if s == "uncertain"]
                peers = [
                    {c.revision for c in visible}
                    | {i for i, ok in zip(unknown, subset) if ok}
                    for subset in product((False, True), repeat=len(unknown))
                ]
                # Enumerate all receipt combinations independently. A cut may
                # only be used if no peer could activate a stranded grant.
                safe = [
                    c
                    for c in missing
                    if c.revision not in grants
                    and not any(activates(p, c.revision) for p in peers)
                ]
                writes, _ = _stops(
                    self.r, rows, visible, missing, uncertain=frozenset(unknown)
                )
                for peer in peers:
                    before = prefix(peer)
                    current = peer.copy()
                    for c in reversed(writes):
                        self.assertIn(c, safe)
                        self.assertFalse(activates(current, c.revision))
                        current.add(c.revision)
                    if len(peer) != before or not budgets[before]:
                        continue
                    if len(current) == prefix(current):
                        target = min(
                            [
                                budgets[before],
                                *(c.value for c in safe if c.revision > before),
                            ]
                        )
                        self.assertLessEqual(budgets[len(current)], target)

    def test_old_worker_obeys_positive_cuts_before_engine_conflict(self):
        for version, (spent, cap) in enumerate(((1, 1), (2, 1), (1, 2)), 1):
            with self.subTest(spent=spent, cap=cap):
                r = replace(
                    sample_request("intraday-direction-v1", self.r.expires_at),
                    version=version,
                    train=6,
                    validation=4,
                    lookbacks=(2, 3),
                    trials=2,
                    batch_size=1,
                    method="grid",
                )
                path, db = self.inbox(r)
                m = self.ex.publish(r)
                worker = self.peer(f"old-{version}")
                worker.only = r.key
                for _ in range(spent):
                    self.assertEqual(worker.once(), "accepted")
                self.assertEqual(self.ex.directive(r).limit, 5)
                with db:
                    db.execute(
                        "INSERT INTO controls VALUES(?,1,'lower_budget',?,?)",
                        (r.key, cap, int(time.time())),
                    )
                self.assertEqual(
                    reporting.sync(self.ex, path, only=r.key, publish=False),
                    {r.key: "conflict"},
                )
                self.assertEqual(self.ex.directive(r).limit, 5)
                self.assertEqual(
                    reporting.sync(
                        self.ex,
                        path,
                        only=r.key,
                        verify_existing=True,
                        monitor=worker.monitor,
                    ),
                    {r.key: "conflict"},
                )
                self.assertEqual(self.ex.directive(r).limit, 5)
                with patch(
                    "fertile_finance.runtime.research.exchange.worker_package",
                    return_value=b"another installation",
                ):
                    self.assertEqual(
                        reporting.sync(self.ex, path, only=r.key), {r.key: "conflict"}
                    )
                self.assertEqual(worker.ex.directive(r).limit, cap)
                if cap > spent:
                    self.assertEqual(worker.once(), "accepted")
                self.assertEqual(worker.once(), "idle")
                self.assertEqual(len(self.view(m).attempts), max(spent, cap))
                self.assertEqual(worker.ledger.count(r.key), max(spent, cap))

    def test_control_only_cuts_require_confirmation_and_no_result_access(self):
        r = replace(self.r, snapshot="1" * 64)
        path, db = self.inbox(r)
        with db:
            db.execute(
                "INSERT INTO controls VALUES(?,1,'lower_budget',2,?)",
                (r.key, self.now),
            )
        with (
            patch.object(self.ex.inputs, "put", return_value=None),
            self.assertRaisesRegex(Conflict, "not be confirmed"),
        ):
            reporting.propagate_stops(self.ex, path, r.key)
        self.assertEqual(self.ex.directive(r).revision, 0)
        with self.assertRaises(Conflict):
            reporting.propagate_stops(self.ex, path, "2" * 64)

        def input_only(folder, prefix):
            self.assertIs(folder, self.ex.inputs)
            return names(folder, prefix)

        with patch("fertile_finance.runtime.research.exchange.names", input_only):
            reporting.propagate_stops(self.ex, path, r.key)
            self.assertEqual(self.ex.directive(r).limit, 2)
            self.assertEqual(reporting.sync(self.ex, path), {r.key: "permission"})
            self.assertFalse(self.ex.manifests())
            self.assertFalse(list((self.root / "exchange/input").glob("part-*")))
            self.assertFalse(db.execute("SELECT * FROM summaries").fetchall())
            with db:
                db.execute(
                    "INSERT INTO controls VALUES(?,2,'lower_budget',1,?)",
                    (r.key, self.now),
                )
            self.assertEqual(reporting.sync(self.ex, path), {r.key: "permission"})
            self.assertEqual(self.ex.directive(r).limit, 1)

    def test_failed_input_write_or_pending_resume_cannot_attest_a_stop(self):
        r = replace(self.r, snapshot="1" * 64)
        path, db = self.inbox(r)
        with db:
            db.execute(
                "INSERT INTO controls VALUES(?,1,'pause',0,?)", (r.key, self.now)
            )
        with patch.object(self.ex.inputs, "put", side_effect=PermissionError):
            self.assertEqual(reporting.sync(self.ex, path), {r.key: "permission"})
        self.assertEqual(self.ex.directive(r).revision, 0)
        self.assertFalse(db.execute("SELECT * FROM summaries").fetchall())
        with db:
            db.execute(
                "INSERT INTO controls VALUES(?,2,'resume',0,?)", (r.key, self.now)
            )
            db.execute(
                "INSERT INTO controls VALUES(?,3,'lower_budget',0,?)", (r.key, self.now)
            )
        with self.assertRaisesRegex(Conflict, "not be confirmed"):
            reporting.propagate_stops(self.ex, path, r.key)
        self.assertEqual(reporting.sync(self.ex, path), {r.key: "permission"})
        self.assertFalse(db.execute("SELECT * FROM summaries").fetchall())
        self.assertEqual(
            self.ex.directive(r).changes, (Control(1, "pause", 0, self.now),)
        )

    def test_only_a_confirmed_resume_or_priority_may_precede_a_cut(self):
        for version, activation in enumerate(("resume", "priority"), 1):
            r = replace(self.r, version=version)
            self.ex.publish(r)
            pause = Control(1, "pause", 0, self.now)
            self.ex.publish(r, changes=[pause])
            prefix = [pause, Control(2, activation, 0, self.now)]
            for cap in (1, 0):
                changes = [*prefix, Control(3, "lower_budget", cap, self.now)]
                with self.assertRaisesRegex(Conflict, "authorized publication"):
                    self.ex.tighten(r, changes)
                with (
                    patch.object(Release, "checked_worker", side_effect=Conflict),
                    self.assertRaises(Conflict),
                ):
                    self.ex.publish(r, changes=changes)
                self.assertEqual(self.ex.directive(r).changes, (pause,))
            self.ex.publish(r, changes=prefix)
            lower = Control(3, "lower_budget", 1, self.now)
            self.ex.tighten(r, [*prefix, lower])
            self.assertEqual(self.ex.directive(r).changes, (*prefix, lower))
            with self.assertRaises(Conflict):
                self.ex.tighten(r, [*prefix, replace(lower, value=0)])
            self.assertEqual(self.ex.directive(r).limit, 1)

    def test_previous_stop_does_not_deadlock_an_authorized_publisher(self):
        path, db = self.inbox(self.r)
        self.ex.publish(self.r)
        for revision, (action, value, status) in enumerate(
            (
                ("lower_budget", 2, "queued"),
                ("pause", 0, "paused"),
                ("priority", 9, "paused"),
                ("resume", 0, "queued"),
                ("priority", 3, "queued"),
                ("lower_budget", 0, "blocked"),
            ),
            1,
        ):
            with db:
                db.execute(
                    "INSERT INTO controls VALUES(?,?,?,?,?)",
                    (self.r.key, revision, action, value, self.now),
                )
            # The global pre-pass precedes every authorized publishing turn.
            for _ in range(2):
                self.assertEqual(reporting.propagate_stops(self.ex, path, None), 0)
                self.assertEqual(
                    self.ex.directive(self.r).revision,
                    revision - int(action in ("resume", "priority")),
                )
            receipt = reporting.sync(self.ex, path, only=self.r.key)
            self.assertEqual(receipt, {self.r.key: status})
            self.assertEqual(self.ex.directive(self.r).revision, revision)
        self.assertEqual(self.ex.directive(self.r).limit, 0)

    def test_mixed_controls_prevent_spending_until_authorized_completion(self):
        priority = ("priority", 9)
        pause = ("pause", 0)
        cut = ("lower_budget", 1)
        spare = ("lower_budget", 2)
        for version, (actions, visible, reason) in enumerate(
            (
                ((priority, pause), (2,), "conflict"),
                ((priority, ("cancel", 0)), (2,), "conflict"),
                ((priority, cut), (2,), "conflict"),
                ((cut, priority), (1,), "blocked"),
                ((pause, ("resume", 0), cut), (1,), "paused"),
                ((spare, priority, cut), (1, 3), "conflict"),
                ((priority, spare), (2,), "conflict"),
            ),
            1,
        ):
            with self.subTest(actions=actions):
                r = replace(self.r, version=version)
                self.ex.publish(r)
                worker = self.peer(f"old-{version}")
                worker.only = r.key
                self.assertEqual(worker.once(), "accepted")
                now = int(time.time())
                changes = [
                    Control(i, op, value, now)
                    for i, (op, value) in enumerate(actions, 1)
                ]
                with self.assertRaises(RequiresPublication):
                    self.ex.tighten(r, changes)
                if reason == "conflict":
                    with self.assertRaises(RequiresPublication):
                        self.ex.tighten(r, changes)
                    with self.assertRaises(ValueError):
                        worker.ex.directive(r)
                with (
                    patch.object(Release, "checked_worker", side_effect=Conflict),
                    self.assertRaises(Conflict),
                ):
                    self.ex.publish(r, changes=changes)
                self.assertEqual(
                    worker.ex._controls(r), [changes[i - 1] for i in visible]
                )
                self.assertEqual(worker.once(), "idle")
                self.assertEqual(worker.skips[r.key], reason)
                self.assertEqual(worker.ledger.count(r.key), 1)
                self.ex.publish(r, changes=changes)
                self.assertEqual(worker.ex.directive(r).changes, tuple(changes))
                if actions[-1] == spare:
                    self.assertEqual(worker.once(), "accepted")
                    self.assertEqual(worker.ledger.count(r.key), 2)
                self.assertEqual(worker.once(), "idle")

    def test_global_sweep_reports_mixed_requests_and_confirms_independent_cuts(self):
        first, second, third = (replace(self.r, version=i) for i in range(1, 4))
        path, db = self.inbox(first)
        self.inbox(second)
        self.inbox(third)
        for r, actions in (
            (first, (("pause", 0), ("resume", 0), ("lower_budget", 1))),
            (second, (("priority", 9), ("pause", 0))),
            (third, (("lower_budget", 2),)),
        ):
            self.ex.publish(r)
            with db:
                for revision, (action, value) in enumerate(actions, 1):
                    db.execute(
                        "INSERT INTO controls VALUES(?,?,?,?,?)",
                        (r.key, revision, action, value, self.now),
                    )

        def sweep(*args, rc):
            result = subprocess.run(
                [
                    sys.executable,
                    "-B",
                    "-S",
                    "-m",
                    "fertile_finance.runtime.research.distributed",
                    "sync",
                    "--registry",
                    str(path),
                    "--fixture",
                    str(self.root / "exchange"),
                    "--root",
                    str(self.root / "sweep"),
                    "--stops-only",
                    *args,
                ],
                env={"PYTHONPATH": str(Path(__file__).resolve().parents[1] / "python")},
                capture_output=True,
                timeout=30,
            )
            self.assertEqual(result.returncode, rc)
            self.assertEqual(result.stdout if rc == 2 else result.stderr, b"")
            return json.loads(result.stderr if rc == 2 else result.stdout)

        with (
            patch.object(self.ex.inputs, "put", return_value=None),
            self.assertRaisesRegex(Conflict, "not be confirmed"),
        ):
            reporting.propagate_stops(self.ex, path, None)
        self.assertEqual(sweep(rc=1), {"stops": "requires_publication", "pending": 2})
        self.assertEqual(
            sweep("--request", first.key, rc=2),
            {"status": "blocked", "reason": "requires_publication"},
        )
        self.assertEqual(
            self.ex.directive(first).changes, (Control(1, "pause", 0, self.now),)
        )
        self.assertEqual(self.ex._controls(second), [Control(2, "pause", 0, self.now)])
        with self.assertRaises(ValueError):
            self.ex.directive(second)
        self.assertEqual(self.ex.directive(third).limit, 2)
        self.assertEqual(
            reporting.sync(self.ex, path, only=first.key), {first.key: "queued"}
        )
        self.assertEqual(self.ex.directive(first).limit, 1)
        self.assertEqual(sweep(rc=1), {"stops": "requires_publication", "pending": 1})
        with db:
            db.execute("UPDATE controls SET value=1 WHERE digest=?", (third.key,))
        self.assertEqual(
            sweep(rc=2)["reason"], "check_local_permissions_inputs_or_transport"
        )
        self.assertEqual(self.ex.directive(third).limit, 2)

    def test_interrupted_history_cannot_activate_a_stranded_resume(self):
        pause = Control(1, "pause", 0, self.now)
        resume = Control(2, "resume", 0, self.now)
        lower = Control(3, "lower_budget", 1, self.now)
        send = self.ex.inputs.put

        def interrupt(name, raw):
            if decode(raw)["revision"] == 1:
                raise OSError("interrupted prefix")
            send(name, raw)

        with (
            patch.object(self.ex.inputs, "put", side_effect=interrupt),
            self.assertRaises(OSError),
        ):
            self.ex.control(self.r, [pause, resume])
        with self.assertRaisesRegex(Conflict, "authorized publication"):
            self.ex.tighten(self.r, [pause, resume, lower])
        self.assertEqual(self.ex._controls(self.r), [resume])
        with self.assertRaises(ValueError):
            self.ex.directive(self.r)

        r = replace(self.r, version=2)
        cuts = [pause, replace(lower, revision=2)]
        with (
            patch.object(self.ex.inputs, "put", side_effect=interrupt),
            self.assertRaises(OSError),
        ):
            self.ex.tighten(r, cuts)
        self.ex.tighten(r, cuts)
        self.assertEqual(self.ex.directive(r).changes, tuple(cuts))

    def test_expired_request_is_reported_without_reading_data(self):
        r = replace(self.r, expires_at=1)
        path, _ = self.inbox(r)
        with patch.object(
            self.ex, "manifests", side_effect=AssertionError("unexpected remote read")
        ):
            self.assertEqual(reporting.sync(self.ex, path), {r.key: "expired"})

    def test_old_projection_does_not_erase_progress_of_another_observer(self):
        path, db = self.inbox(self.r)
        initial = reporting.snapshot

        def interleaved(*args, **kwargs):
            first = initial(*args, **kwargs)
            self.assertEqual(self.peer("worker").once(), "accepted")
            with patch.object(reporting, "snapshot", initial):
                self.assertEqual(
                    reporting.sync(self.exchange("observer"), path),
                    {self.r.key: "running"},
                )
            return first

        with patch.object(reporting, "snapshot", side_effect=interleaved):
            self.assertEqual(reporting.sync(self.ex, path), {self.r.key: "conflict"})
        raw = db.execute("SELECT snapshot FROM summaries").fetchone()[0]
        self.assertEqual(decode(raw.encode())["accepted"], [2])

    def test_invalid_summary_bytes_recover_without_losing_concurrent_changes(self):
        path, db = self.inbox(self.r)
        key = self.r.key
        self.assertEqual(reporting.sync(self.ex, path), {key: "queued"})
        with db:
            db.execute("INSERT INTO controls VALUES(?,1,'pause',0,?)", (key, self.now))
        self.assertEqual(reporting.sync(self.ex, path), {key: "paused"})
        with db:
            db.execute("UPDATE summaries SET snapshot=CAST(snapshot || X'FF' AS TEXT)")
        other = replace(self.r, research_id="another")
        self.inbox(other)
        self.assertEqual(
            reporting.sync(self.ex, path), {key: "paused", other.key: "queued"}
        )

        def corrupt(raw):
            with db:
                db.execute(
                    "UPDATE summaries SET snapshot=CAST(? AS TEXT) WHERE digest=?",
                    (raw, key),
                )

        initial = reporting.snapshot

        def interleaved(*args, **kwargs):
            first = initial(*args, **kwargs)
            corrupt(b"\xfe")
            return first

        corrupt(b"\xff")
        with patch.object(reporting, "snapshot", side_effect=interleaved):
            self.assertEqual(reporting.sync(self.ex, path, only=key), {key: "conflict"})
        self.assertEqual(
            db.execute(
                "SELECT hex(snapshot) FROM summaries WHERE digest=?", (key,)
            ).fetchone(),
            ("FE",),
        )
        with db:
            db.execute("INSERT INTO controls VALUES(?,2,'cancel',0,?)", (key, self.now))
        self.assertEqual(reporting.sync(self.ex, path, only=key), {key: "cancelled"})
        raw = db.execute(
            "SELECT snapshot FROM summaries WHERE digest=?", (key,)
        ).fetchone()
        self.assertEqual(decode(raw[0].encode())["status"], "cancelled")
        db.execute("DROP TABLE summaries")
        with self.assertRaises(sqlite3.OperationalError):
            reporting.sync(self.ex, path)

    def test_clock_is_refreshed_before_flushing_a_late_acceptance(self):
        m = self.ex.publish(self.r)
        peer = self.peer("ran")
        job = self.view(m).free[0]
        e = Event.claim(job, peer.session, 0, self.now - 200, 30, "cpu")
        peer.ledger.event(self.r.key, e)
        for action in ("checkpoint", "completed", "accepted"):
            e = e.step(action, e.at + 1, result="2" * 64)
            peer.ledger.event(self.r.key, e)
        self.assertTrue(peer.ledger.flush(m, e.at))
        self.assertEqual(self.view(m).attempts[e.attempt].state, "expired")
        self.assertFalse(self.view(m).results)

    def test_drive_role_checks_read_only_development_and_allow_withdrawal(self):
        # Generated bytes in a fake controlled source exercise the permission
        # branch. No actual external account, folder or private asset.
        config = self.root / "transport"
        config.write_text(
            "[research-in]\ntype=drive\nroot_folder_id=fixtureInput\n"
            "[research-out]\ntype=drive\nroot_folder_id=fixtureOutput\n"
        )
        config.chmod(0o600)
        source = Local(self.root / "source")
        sample = prepare(expires_at=self.r.expires_at)
        plan = replace(sample.plan, source="parquet", price_basis="unadjusted")
        r = replace(self.r, snapshot=plan.key)
        source.put(f"plan-{plan.key}.json", encode(asdict(plan)))
        source.put(f"part-{plan.study}.bin", sample.study)
        # No final partition is present at publication.
        grant = self.root / "approval"
        data = {
            "schema": "study-grant.v2",
            "request": r.key,
            "snapshot": r.snapshot,
            "expires_at": r.expires_at,
            "input": "fixtureInput",
            "output": "fixtureOutput",
            "purposes": ["publish"],
            "derive_non_display": True,
            "retain_outputs": True,
            "cross_device": True,
            "redistribute": False,
            "cohort": "1" * 64,
            "sole_evaluator": False,
        }
        grant.write_bytes(encode(data))
        grant.chmod(0o600)
        remote = SyntheticRemote()
        with patch.object(storage, "command", side_effect=remote):
            ex = Exchange.connect(Local(self.root / "authorized"), config, None)
            m = ex.publish(r, source=source, grant=grant)
            self.assertNotIn(
                ("research-in:", f"part-{plan.holdout}.bin"), remote.objects
            )
            with self.assertRaises(PermissionError):
                m.load_input(ex, grant)
            data["purposes"] = ["research"]
            grant.write_bytes(encode(data))

            def withdraw(operation):
                if operation == "lsjson":
                    grant.write_bytes(b"{}")

            remote.after = withdraw
            remote.calls.clear()
            with self.assertRaises(PermissionError):
                m.load_input(ex, grant)
            self.assertEqual(remote.calls, ["lsjson"])
            remote.after = None
            ex.publish(r, changes=[Control(1, "cancel", 0, self.now)])
            self.assertEqual(ex.directive(r).state, "cancelled")

    def test_sensor_counters_restart_and_independent_gpu_warmup(self):
        a = ticks("cpu 1 2 3 4 5 6 7 8\ncpu0 1 2 3 4 5 6 7 8")
        b = ticks("cpu 2 3 4 6 6 7 8 10\ncpu0 2 3 4 6 6 7 8 10")
        self.assertEqual(
            pressure(a, b), {"cpu_bps": 7000, "core_bps": 7000, "iowait_bps": 1000}
        )
        with self.assertRaises(ValueError):
            pressure(b, a)
        proc = self.root / "test-counters"
        (proc / "net").mkdir(parents=True)
        (proc / "meminfo").write_text(
            "MemAvailable: 9 kB\nSwapFree: 1 kB\nSwapTotal: 3 kB\n"
        )
        (proc / "net/dev").write_text("header\nheader\nlo: 9\neth: 3 0 0 0 0 0 0 0 8\n")
        self.assertEqual(
            counters(proc),
            {"memory": 9216, "swap": 2048, "network_in": 3, "network_out": 8},
        )
        s = fixture_sample(self.now - 2)
        second = replace(
            s, observed=self.now - 1, gpu_bps=0, power=1, temperature=1, vram=2
        )
        policy = replace(fixture_policy(), healthy_samples=2, gpu_allowed=True)
        g = Gate(policy)
        g.observe(s, self.now)
        self.assertEqual(g.observe(second, self.now, gpu=True).action, "wait")
        self.assertEqual(g.observe(second, self.now).action, "accept")
        state = self.ex.state
        record(state, s)
        record(state, second)
        state.put("health", encode(asdict(second)))
        state.put("policy", encode(asdict(policy)))
        monitor = Monitor(
            state, state.root / "policy", state.root / "health", isolated=False
        )
        self.assertEqual(monitor.check(True).action, "wait")
        self.assertEqual(monitor.check().action, "accept")
        (state.root / "policy").write_bytes(encode(asdict(replace(policy, attempts=0))))
        self.assertEqual(monitor.check().reason, "policy_changed")
        self.assertEqual(observations(state), [s, second])
        report = summarize(
            [replace(s, network_in=3), replace(second, network_in=1)],
            self.now - 2,
            self.now,
            1,
        )
        self.assertIsNone(report["received"])
        self.assertIsNone(report["monthly_cost"])
        self.assertEqual(report["observed_bps"], 10000)

    def test_protected_root_and_absent_measurements_never_look_healthy(self):
        state = self.ex.state
        (state.root / "observations").symlink_to(self.root / "absent")
        with self.assertRaises(OSError):
            record(state, fixture_sample(self.now))
        self.assertFalse((self.root / "absent").exists())
        with self.assertRaises(PermissionError):
            Monitor(state, None, None, isolated=False)

    @unittest.skipUnless(find_spec("exchange_calendars"), "optional exchange calendar")
    def test_early_close_dst_and_user_quiet_hours(self):
        def stamp(t):
            return int(datetime.fromisoformat(t + "+00:00").timestamp())

        p = replace(fixture_policy(), protect_market=True)
        self.assertFalse(p.window(stamp("2025-11-28T17:59")))
        self.assertTrue(p.window(stamp("2025-11-28T18:01")))
        self.assertTrue(p.window(stamp("2025-03-07T14:00")))
        self.assertFalse(p.window(stamp("2025-03-10T14:00")))
        q = replace(p, mode="both", start_minute=1320, stop_minute=240)
        self.assertTrue(q.window(stamp("2025-03-08T00:01")))
        self.assertFalse(q.window(stamp("2025-03-08T04:00")))

    def test_one_summary_chain_no_idle_churn_and_no_peer_asserted_success(self):
        from fertile_finance.runtime.research.brief import latest

        root, _ = self.inbox(self.r)
        self.assertEqual(reporting.sync(self.ex, root), {self.r.key: "queued"})
        m = self.ex.manifests()[self.r.key]
        reporting.sync(self.ex, root)
        self.assertEqual(len(names(self.ex.inputs, "v2-summary-")), 1)
        self.complete()
        self.assertEqual(reporting.sync(self.ex, root), {self.r.key: "review"})
        self.assertEqual((latest(self.ex, m) or {})["next"], "verify")
        monitor = Monitor(self.ex.state, None, None, isolated=True)
        self.assertEqual(
            reporting.sync(self.ex, root, monitor=monitor), {self.r.key: "complete"}
        )
        record = latest(self.ex, m)
        assert record
        self.assertEqual(record["verdict"], "simulation")
        self.assertEqual(record["sequence"], 3)
        observer = self.exchange("reader")
        self.assertEqual(
            reporting.sync(observer, root, publish=False), {self.r.key: "complete"}
        )
        self.assertEqual(record, latest(observer, m))
        self.assertFalse(
            {"sessions", "weights", "cpu_bps", "attempts", "cost_bps"} & record.keys()
        )
        fork = encode({**record, "next": "wait"})
        put(self.ex.inputs, f"v2-summary-{self.r.key}-{digest(fork)}.json", fork)
        with self.assertRaises(Conflict):
            latest(observer, m)

    def test_local_spend_caps_and_private_accounting(self):
        self.ex.publish(self.r)
        peer = self.peer("limited")
        policy = peer.monitor.policy
        for field in ("max_cpu_seconds", "max_input_bytes", "max_local_bytes"):
            peer.monitor.policy = replace(policy, **{field: 0})
            self.assertEqual(peer.once(), "idle")
            self.assertEqual(peer.skips[self.r.key], "budget")
        self.assertEqual(peer.ledger.count(self.r.key), 0)
        peer.monitor.policy = policy
        self.assertEqual(peer.once(), "accepted")
        record(
            peer.ex.state,
            replace(
                fixture_sample(self.now),
                period="closed",
                seat_bps=0,
                monthly_cost="0.25",
                service_rss=5,
            ),
        )
        summary = reporting.weekly(
            peer.ex.state,
            start=self.now - 10,
            end=int(time.time()) + 10,
            cadence=5,
            paper=[],
            coverage=None,
        )
        report = decode(peer.ex.state.require("week-" + summary["reference"] + ".json"))
        self.assertEqual(report["attempts"]["accepted"], 1)
        self.assertEqual(report["attempts"]["unmeasured_usage"], 0)
        self.assertGreater(report["attempts"]["input_payload_bytes"], 0)
        self.assertEqual(
            report["by_role_and_period"]["research.closed"]["monthly_cost"], "0.25"
        )
        self.assertNotIn("monthly_cost", summary)
        self.assertNotIn("cpu_ms", summary)

    def test_worker_preemption_after_claim_does_not_start_compute(self):
        m = self.ex.publish(self.r)
        peer = self.peer("busy")
        choice = peer.select()
        assert choice
        claim = peer.claim(*choice)
        from fertile_finance.runtime.research.resources import Decision

        with (
            patch.object(
                peer.monitor, "check", return_value=Decision("checkpoint", "disk")
            ),
            patch(
                "fertile_finance.runtime.research.node._isolated",
                side_effect=AssertionError("resource veto"),
            ),
        ):
            self.assertEqual(peer.execute(m, claim), "yielded")
        self.assertFalse(self.view(m).results)
        self.assertEqual(self.peer("available").once(), "accepted")

    def test_control_precedes_weekly_and_optional_verifier(self):
        from fertile_finance.runtime.research.distributed import launch, parser

        path, db = self.inbox(self.r)
        m = self.ex.publish(self.r)
        with db:
            db.execute(
                "INSERT INTO controls VALUES(?,?,?,?,?)",
                (self.r.key, 1, "cancel", 0, self.now),
            )
        args = parser().parse_args(
            [
                "sync",
                "--registry",
                str(path),
                "--root",
                str(self.ex.state.root),
                "--fixture",
                str(self.root / "exchange"),
                "--coverage",
                str(self.root / "absent"),
            ]
        )
        with self.assertRaises(FileNotFoundError):
            launch(args)
        self.assertEqual(self.view(m).status, "cancelled")

    def test_unrelated_version_collision_does_not_disable_cancellation(self):
        m = self.ex.publish(self.r)
        self.ex.publish(replace(self.r, version=2))
        alternate = Exchange.connect(
            Local(self.root / "second"), None, self.root / "independent"
        )
        fork = alternate.publish(replace(self.r, version=2, seed=123))
        put(self.ex.inputs, f"v2-release-{fork.key}.json", encode(fork.record()))
        with self.assertRaises(Conflict):
            self.ex.manifests()
        self.ex.publish(self.r, changes=[Control(1, "cancel", 0, self.now)])
        self.assertEqual(self.view(m).status, "cancelled")
        self.assertEqual(self.peer("cold").once(), "idle")

    def test_missing_high_priority_input_and_proof_do_not_starve_cpu(self):
        high = self.ex.publish(replace(self.r, priority=9, seed=99))
        low = self.ex.publish(replace(self.r, version=2))
        gpu = self.ex.publish(
            replace(self.r, version=3, compute="gpu_only", priority=9)
        )
        (self.root / f"exchange/input/part-{high.plan.study}.bin").unlink()
        node = self.peer("chooser")
        node.proof = self.root / "absent"
        self.assertEqual(node.once(), "accepted")
        self.assertEqual(node.skips[high.request.key], "input")
        self.assertEqual(node.skips[gpu.request.key], "incompatible")
        self.assertFalse(self.view(high).attempts)
        self.assertEqual(len(self.view(low).results), 1)
        sizes = node.ledger.db.execute(
            "SELECT transferred FROM inputs ORDER BY id"
        ).fetchall()
        self.assertEqual(sizes[0], (0,))
        self.assertGreater(sizes[1][0], 0)

    def test_reveal_rechecks_new_control_and_candidate_divergence(self):
        from fertile_finance.runtime.research import node

        for i, kind in enumerate(("cancel", "fork"), 1):
            r = replace(self.r, version=i, seed=i, trials=1, batch_size=1)
            m = self.ex.publish(r)
            worker = self.peer("holdout" + kind)
            self.assertEqual(worker.once(), "accepted")
            choice = worker.select()
            assert choice
            e = worker.claim(*choice)
            original = node.evaluate_trial

            def changed(*args, **kwargs):
                result = original(*args, **kwargs)
                if kind == "cancel":
                    self.ex.control(r, [Control(1, "cancel", 0, int(time.time()))])
                else:
                    other = Event.claim(
                        replace(e.job, branch="a" * 64),
                        "a" * 32,
                        0,
                        int(time.time()),
                        30,
                        "cpu",
                    )
                    put(
                        self.ex.outputs,
                        f"v2-event-{r.key}-{other.key}.json",
                        encode(asdict(other)),
                    )
                return result

            with (
                patch.object(node, "evaluate_trial", side_effect=changed),
                patch.object(
                    node,
                    "synthetic",
                    side_effect=AssertionError("holdout must remain closed"),
                ),
            ):
                self.assertNotEqual(worker.execute(m, e), "accepted")
            self.assertFalse(names(self.ex.outputs, "v2-open-"))

    def test_verification_honors_all_resource_caps_and_midflight_stop(self):
        m = self.complete()
        view = self.view(m)
        observer = self.exchange("new")
        monitor = Monitor(observer.state, None, None, isolated=True)
        default = monitor.policy
        for key in ("max_cpu_seconds", "max_input_bytes", "max_local_bytes"):
            monitor.policy = replace(default, **{key: 0})
            with patch.object(
                reporting,
                "evaluate_trial",
                side_effect=AssertionError("unauthorized verification"),
            ):
                self.assertEqual(
                    reporting.snapshot(observer, view, None, monitor=monitor)["status"],
                    "review",
                )
        self.assertFalse((observer.state.root / f"part-{m.plan.study}.bin").exists())
        monitor.policy = default
        original = reporting.evaluate_trial

        def cancel(*args, **kwargs):
            result = original(*args, **kwargs)
            self.ex.control(self.r, [Control(1, "cancel", 0, int(time.time()))])
            return result

        with (
            patch.object(reporting, "evaluate_trial", side_effect=cancel) as calls,
            patch.object(
                reporting,
                "synthetic",
                side_effect=AssertionError("cannot verify after cancellation"),
            ),
        ):
            self.assertEqual(
                reporting.snapshot(observer, view, None, monitor=monitor)["status"],
                "review",
            )
            self.assertEqual(calls.call_count, 1)

    def test_unconfirmed_attempts_and_coincident_service_measurements_are_separate(
        self,
    ):
        self.ex.publish(self.r)
        node = self.peer("charges")
        original = ledger.put

        def disconnect(folder, name, raw):
            if name.startswith("v2-event-") and decode(raw)["kind"] == "accepted":
                raise OSError("offline")
            original(folder, name, raw)

        with patch.object(ledger, "put", side_effect=disconnect):
            self.assertEqual(node.once(), "pending")
        state = node.ex.state
        for role in ("paper", "market", "research"):
            record(state, replace(fixture_sample(self.now), role=role))
        self.assertEqual(len(observations(state)), 3)
        week = reporting.weekly(
            state,
            start=self.now - 60,
            end=int(time.time()) + 60,
            cadence=10,
            paper=[],
            coverage=None,
        )
        local = decode(state.require("week-" + week["reference"] + ".json"))
        self.assertEqual(len(local["by_role_and_period"]), 3)
        self.assertEqual(local["attempts"]["accepted"], 0)
        self.assertEqual(local["attempts"]["unconfirmed_acceptances"], 1)

    def test_delayed_summary_publisher_cannot_roll_back_a_verified_report(self):
        from fertile_finance.runtime.research import brief

        r = replace(self.r, trials=1, batch_size=1)
        root, db = self.inbox(r)
        original = brief.append

        def delayed(*args, **kwargs):
            worker = self.peer("worker")
            self.assertEqual(worker.once(), "accepted")
            self.assertEqual(worker.once(), "accepted")
            newer = self.exchange("other")
            monitor = Monitor(newer.state, None, None, isolated=True)
            with patch.object(brief, "append", original):
                self.assertEqual(
                    reporting.sync(newer, root, monitor=monitor), {r.key: "complete"}
                )
            return original(*args, **kwargs)

        with patch.object(brief, "append", side_effect=delayed):
            self.assertEqual(reporting.sync(self.ex, root), {r.key: "conflict"})
        self.assertEqual(
            reporting.sync(self.exchange("reader"), root, publish=False),
            {r.key: "complete"},
        )
        verified = decode(
            db.execute("SELECT snapshot FROM summaries").fetchone()[0].encode()
        )
        self.assertTrue(verified["report"])
        limited = self.exchange("limited")
        monitor = Monitor(limited.state, None, None, isolated=True)
        monitor.policy = replace(monitor.policy, max_cpu_seconds=0)
        self.assertEqual(
            reporting.sync(limited, root, monitor=monitor),
            {r.key: "verification_deferred"},
        )
        retained = decode(
            db.execute("SELECT snapshot FROM summaries").fetchone()[0].encode()
        )
        self.assertEqual(retained["report"], verified["report"])
        self.assertEqual(
            reporting.sync(self.ex, root, publish=False), {r.key: "complete"}
        )
