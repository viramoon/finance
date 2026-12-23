"""Exercise real worker dependencies across warm and cold isolated runtimes."""

from dataclasses import replace
import os
from pathlib import Path
from shutil import copytree, ignore_patterns
import subprocess
import sys
from tempfile import TemporaryDirectory
from time import time
from unittest import TestCase

from fertile_finance.core.research_plan import decode, digest, encode
from fertile_finance.core.study_evidence import sample_request
from fertile_finance.runtime.research import package
from fertile_finance.runtime.research.events import View
from fertile_finance.runtime.research.exchange import Exchange, engine
from fertile_finance.runtime.research.node import Node
from fertile_finance.runtime.research.reporting import evidence_record, verify_final
from fertile_finance.runtime.research.resources import Monitor
from fertile_finance.runtime.research.storage import Local


class RuntimeIdentity(TestCase):
    def test_worker_and_search_changes_require_a_clean_restart(self):
        for name in ("domain/event_returns.py", package.SEARCH):
            with self.subTest(name=name), TemporaryDirectory() as tmp:
                root = Path(tmp).resolve()
                source = root / "install" / "python"
                copytree(
                    Path(package.__file__).resolve().parents[2],
                    source / "fertile_finance",
                    ignore=ignore_patterns("__pycache__"),
                )
                file = source / "fertile_finance" / name
                before = file.read_bytes()
                for stage in ("warm", "upgraded", "restored"):
                    if stage == "restored":
                        file.write_bytes(before)
                    subprocess.run(
                        [
                            sys.executable,
                            "-B",
                            "-S",
                            "-c",
                            "import sys; from test_research_identity import RuntimeIdentity; "
                            "RuntimeIdentity().exercise(*sys.argv[1:])",
                            str(root),
                            name,
                            stage,
                        ],
                        cwd=source,
                        env={"PYTHONPATH": str(Path(__file__).resolve().parent)},
                        timeout=60,
                        check=True,
                    )

    def exercise(self, directory: str, name: str, stage: str):
        root = Path(directory)
        install = root / "install" / "python" / "fertile_finance"
        self.assertEqual(Path(package.__file__).resolve().parents[2], install)
        request = replace(
            sample_request("intraday-direction-v1", 4102444800),
            train=5,
            validation=3,
            lookbacks=(2,),
            trials=1,
            batch_size=1,
        )
        pending = replace(request, research_id="pending")
        next_plan = replace(request, research_id="next")

        def connect(role):
            return Exchange.connect(Local(root / role), None, root / "share")

        def node(role, target, final=False):
            ex = connect(role)
            return Node(
                ex,
                Monitor(ex.state, None, None, isolated=True),
                only=target.key,
                phase="holdout" if final else "candidate",
                final_source=Local(root / "vault") if final else None,
            )

        pub = connect("publisher")
        worker = node("candidate", pending)
        reviewer = node("holdout", request, True)

        def counts(n):
            return tuple(
                n.ledger.db.execute("SELECT count(*) FROM " + table).fetchone()[0]
                for table in ("charges", "reveals", "checks", "inputs")
            )

        try:
            if stage == "warm":
                pub.publish(request)
                pub.publish(pending)
                dev = node("dev", request)
                try:
                    self.assertEqual(dev.once(), "accepted")
                finally:
                    dev.close()
                self.assertEqual(reviewer.once(), "accepted")
            release = pub.manifests()[request.key]
            view = View.read(reviewer.ex, release, int(time()))
            assert view.final is not None

            def verify():
                return verify_final(reviewer.ex, view, None, None, reviewer.monitor)

            if stage == "warm":
                chosen = worker.select()
                assert chosen is not None
                self.assertEqual(verify(), verify())
                self.assertEqual(counts(reviewer), (1, 1, 1, 2))
                daily = engine()
                dependency = install / name
                before = dependency.read_bytes()
                # Even a same-size docstring edit with preserved times
                # changes the permitted byte identity.
                stamp = dependency.stat()
                changed = before.replace(b" ", b"_", 1)
                self.assertNotEqual(changed, before)
                dependency.write_bytes(changed)
                os.utime(dependency, ns=(stamp.st_atime_ns, stamp.st_mtime_ns))
                for target in (request, next_plan):
                    with self.assertRaisesRegex(package.EngineChanged, "Restart"):
                        pub.publish(target)
                self.assertNotIn(next_plan.key, pub.manifests())
                with self.assertRaises(package.EngineChanged):
                    worker.claim(*chosen)
                self.assertEqual(worker.once(), "idle")
                self.assertEqual(worker.skips[pending.key], "restart_required")
                self.assertFalse(release.supported())
                with self.assertRaisesRegex(package.EngineChanged, "Restart"):
                    verify()
                if name == package.SEARCH:
                    with self.assertRaises(package.EngineChanged):
                        engine()
                else:
                    self.assertEqual(engine(), daily)
                    bootstrap = install / package.DAILY_ENTRY
                    entry = bootstrap.read_bytes()
                    bootstrap.write_bytes(entry + b"\n")
                    with self.assertRaises(package.EngineChanged):
                        engine()
                    bootstrap.write_bytes(entry)
                dependency.write_bytes(before)
                with self.assertRaises(package.EngineChanged):
                    engine(request.template)
                dependency.write_bytes(changed)
            elif stage == "upgraded":
                self.assertFalse(release.supported())
                with self.assertRaisesRegex(ValueError, "Unverified study"):
                    verify()
                self.assertEqual(worker.once(), "idle")
                self.assertEqual(worker.skips[pending.key], "incompatible")
                new = pub.publish(next_plan)
                self.assertTrue(new.supported())
                self.assertNotEqual(new.engine, release.engine)
                self.assertEqual(
                    new.plan.runner == release.plan.runner, name == package.SEARCH
                )
                dev = node("new", next_plan)
                try:
                    self.assertEqual(dev.once(), "accepted")
                finally:
                    dev.close()
            else:
                self.assertTrue(release.supported())
                self.assertFalse(pub.manifests()[next_plan.key].supported())
                key, verdict = verify()
                self.assertEqual(verdict, "simulation")
                self.assertEqual(
                    key,
                    digest(encode(evidence_record(release, view.results, view.final))),
                )
            # Even on an incompatible version, retain the exact historical
            # document. Neither refusing work nor reuse reserves anything.
            (path,) = reviewer.ex.state.root.glob("report-*.json")
            raw = path.read_bytes()
            self.assertEqual(digest(raw), path.stem.removeprefix("report-"))
            self.assertEqual(decode(raw)["release"], release.key)
            self.assertEqual(
                raw, encode(evidence_record(release, view.results, view.final))
            )
            self.assertEqual(counts(worker), (0, 0, 0, 0))
            self.assertEqual(counts(reviewer), (1, 1, 1, 2))
        finally:
            reviewer.close()
            worker.close()
