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
