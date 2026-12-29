"""Synthetic, offline examples of signed tasks and their public summaries."""

from pathlib import Path
from tempfile import TemporaryDirectory
import unittest
from typing import Any

from test_ingest_drive_colab import package
from fertile_finance.core.research_plan import decode, digest
from fertile_finance.data_layer.history_partitions import canonical
from fertile_finance.runtime.research.plan_views import publish_plan_metadata
from fertile_finance.runtime.research.storage import Local
from fertile_finance.runtime.research.task_ledger import journal
from fertile_finance.runtime.research.task_package import parse


def publish_drive_page(root: Path):
    """A page boundary, explicit display labels and a partial source receipt."""
    with journal(Local(root / "drive-colab")) as jobs:
        for i in range(70):
            raw = package(
                task_id=f"task-{i}", symbols=["SYN", "SPX", "NDX"], option_roots=["OPT"]
            )
            task = parse(raw, digest(raw))
            jobs.discover(task, raw, i + 1)
            if i not in (2, 69):
                continue
            summary = canonical(task.summary())
            key = digest(summary)
            publish_plan_metadata(
                root,
                key,
                study_id="round-test",
                round_number=i + 1,
                parent_plan_digest="b" * 64,
                title="合成测试",
                hypothesis_summary="研究说明，非交易指令。",
            )
            if i == 69:
                jobs.start_check(task, 71)
                for need in task.needs(legacy=False):
                    if need.symbol in ("SYN", "SPX"):
                        jobs.save(
                            task, need, "verified", 72, evidence={"remote": "hidden"}
                        )
                    elif need.symbol == "OPT":
                        jobs.save(task, need, "failed", 72, cause="not_entitled")
                jobs.finish(task, "BLOCKED", "not_entitled", 73)
        assert jobs.status(task.sha)["summary"].encode() == summary
        publish_plan_metadata(root, "a" * 64, study_id="round-test", round_number=900)
        return task, key, summary


class PlanViews(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))

    def test_labels_are_independent_and_safe(self):
        key = "a" * 64
        malformed: tuple[dict[str, Any], ...] = (
            {},
            {"round_number": 1},
            {"study_id": "x"},
            {"parent_plan_digest": key},
            {"study_id": "DU123", "round_number": 1},
            {"study_id": "x", "round_number": True},
            {"study_id": "x", "round_number": 1_000_000},
            {"parent_plan_digest": "B" * 64},
            *(
                {"title": v}
                for v in (
                    "u88",
                    "主机 DU987",
                    "x.pkl",
                    "x.pickle",
                    "eval(1)",
                    "a\nb",
                    "/tmp/x",
                    "x" * 161,
                )
            ),
            {"hypothesis_summary": "x" * 513},
        )
        for kwargs in malformed:
            with self.subTest(kwargs=kwargs), self.assertRaises(ValueError):
                publish_plan_metadata(self.root, key, **kwargs)
        self.assertEqual(list(self.root.iterdir()), [])
        path = publish_plan_metadata(self.root, key, title="第一轮")
        self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        self.assertEqual(decode(path.read_bytes())["title"], "第一轮")
        for task_id in ("U123", "test-DU123"):
            raw = package(task_id=task_id)
            with self.assertRaises(ValueError):
                parse(raw, digest(raw))

    def test_real_journal_sources_and_summary_digest(self):
        task, key, summary = publish_drive_page(self.root)
        self.assertNotEqual(task.sha, key)
        self.assertEqual(key, digest(summary))
        with journal(Local(self.root / "drive-colab")) as jobs:
            rows = jobs.db.execute(
                "SELECT source,required,verified,failed,code FROM task_source_status WHERE manifest_sha256=? ORDER BY source",
                (task.sha,),
            )
            self.assertEqual(
                [tuple(row) for row in rows],
                [
                    ("databento", 1, 1, 0, None),
                    ("ibkr_reference", 2, 1, 0, None),
                    ("thetadata", 1, 0, 1, "not_entitled"),
                ],
            )

    def test_exclusion_and_upgrade_are_reconciled(self):
        raw = package(allow_partial_symbols=True, symbols=["SYN", "SPX"])
        task = parse(raw, digest(raw))
        with journal(Local(self.root / "drive-colab")) as jobs:
            jobs.discover(task, raw, 1)
            jobs.start_check(task, 2, legacy=True)
            jobs.db.execute("DELETE FROM task_source_status")
            jobs.db.commit()
            for need in task.needs(legacy=True):
                if need.symbol == "SYN":
                    jobs.save(task, need, "verified", 3)
                else:
                    jobs.save(task, need, "excluded", 4, cause="not_entitled")
            self.assertEqual(
                [
                    tuple(row)
                    for row in jobs.db.execute(
                        "SELECT source,required,verified,excluded,code FROM task_source_status ORDER BY source"
                    )
                ],
                [
                    ("ibkr_reference", 0, 0, 1, "not_entitled"),
                    ("unmapped", 1, 1, 0, None),
                ],
            )
