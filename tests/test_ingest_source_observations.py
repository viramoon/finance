"""Private, synthetic-only observation contracts."""

import asyncio
from contextlib import closing
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
import tempfile
import time
from types import SimpleNamespace
import unittest
from unittest.mock import AsyncMock, Mock, patch

from fertile_finance.core.source_events import (
    ERRORS,
    HOUR,
    SOURCES,
    observe,
    record,
    status_error,
)
from fertile_finance.data_layer.binance_transport import rest, FetchFailure
from fertile_finance.data_layer.history_storage import Drive
from fertile_finance.data_layer.source_coverage import state_for
from fertile_finance.runtime.research.colab_reaper import SubprocessColabCli
from fertile_finance.runtime.research.machine import _colab
from fertile_finance.runtime.research.storage import Local
from fertile_finance.runtime.source_observations import summarize

START = HOUR * 500_000
FIXTURE = Path(__file__).resolve().parents[1] / "sql"


class SourceTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)
        self.folder = self.root / "private"
        self.folder.mkdir(mode=0o700)
        self.base = self.root / "market-radar"
        self.base.mkdir(mode=0o700)
        self.log = self.folder / "sources-500000.jsonl"

    def event(self, source, outcome, offset=0, **facts):
        self.assertTrue(
            record(source, outcome, at_ms=START + offset, root=self.folder, **facts)
        )

    def summary(self):
        return summarize(self.folder, START, START + HOUR, data_root=self.root)

    def test_ordered_replay_of_repeated_outages_and_cross_window_recovery(self):
        self.event("ibkr_history", "success", -600)
        self.event("ibkr_history", "disconnect", -500)
        self.event("ibkr_history", "disconnect", 10)
        self.event("ibkr_history", "success", 500, retry=True, latency_ms=150)
        self.event("ibkr_history", "timeout", 40, latency_ms=500)
        self.event(
            "ibkr_history",
            "persist",
            501,
            new_rows=5,
            duplicate_downloads=2,
            revisions=1,
        )
        self.event("ibkr_history", "persist", 502, new_rows=1, conflicts=1)
        self.event("ibkr_history", "disconnect", 600)
        self.event("ibkr_history", "network", 650, backlog=4)
        self.event("ibkr_history", "disconnect", 700)
        self.event("ibkr_history", "success", HOUR)
        result = self.summary()
        self.assertEqual(result["missing_hours"], 0)
        self.assertEqual(result["invalid_records"], 0)
        by_source = {item["source"]: item for item in result["sources"]}
        value = by_source["ibkr_history"]
        self.assertEqual(
            (value["requests"], value["successes"], value["failures"]), (3, 1, 2)
        )
        self.assertEqual(value["success_ppm"], 333333)
        self.assertEqual(
            (value["p50_ms"], value["p95_ms"], value["latency_count"]), (150, 500, 2)
        )
        self.assertEqual(value["errors"], {"network": 1, "timeout": 1})
        self.assertEqual(value["connection"], "disconnected")
        self.assertEqual(
            (value["backlog"], value["disconnects"], value["recovery_ms"]), (4, 1, 1000)
        )
        self.assertEqual(value["continuous_failure_since_ms"], START + 600)
        self.assertEqual(value["last_success_ms"], START + 500)
        self.assertEqual(value["new_rows"], 6)
        self.assertEqual(value["retries"], 1)
        self.assertIsNone(by_source["ibkr_gateway"]["requests"])
        self.assertEqual(by_source["ibkr_gateway"]["connection"], "unknown")
        # A distinct process can replay the same immutable prefix.
        other = subprocess.check_output(
            [
                sys.executable,
                "-B",
                "-m",
                "fertile_finance.runtime.source_observations",
                "--root",
                str(self.folder),
                "--data-root",
                str(self.root),
                "--start-ms",
                str(START),
                "--end-ms",
                str(START + HOUR),
            ]
        )
        self.assertEqual(result, json.loads(other))

    def test_private_events_and_malformed_input(self):
        self.assertEqual(self.summary()["missing_hours"], 1)
        self.assertFalse(
            record("ibkr_gateway", "timeout", root=self.folder, account="private")
        )
        self.assertFalse(record("ibkr_gateway", "private", root=self.folder))
        self.assertFalse(
            record("ibkr_gateway", "success", root=self.folder, new_rows=False)
        )
        self.assertEqual(list(self.folder.iterdir()), [])
        for name in SOURCES:
            self.event(name, "success")
        for code in ERRORS:
            self.event("thetadata", code, 1)
        self.assertEqual(self.log.stat().st_mode & 0o777, 0o600)
        with self.log.open("ab") as stream:
            stream.write(b'{"source":"private"}\n[]\n{')
        result = self.summary()
        self.assertEqual(result["invalid_records"], 3)
        self.assertNotIn("private", json.dumps(result))
        value = next(s for s in result["sources"] if s["source"] == "thetadata")
        self.assertEqual(value["errors"], {code: 1 for code in ERRORS})
        self.assertEqual(value["continuous_failure_since_ms"], START + 1)
        self.assertIsNone(value["p95_ms"])
        self.assertIsNone(value["download_bytes"])
        self.assertIsNone(value["retries"])
        self.assertEqual(result["collection"], [])
        with self.assertRaises(ValueError):
            summarize(self.folder, START, START + 25 * HOUR)

    def test_refuse_aliases_weak_permissions_and_full_sink_without_stopping_callers(
        self,
    ):
        target = self.root / "other"
        target.touch(mode=0o600)
        self.log.symlink_to(target)

        def rejected():
            self.assertFalse(record("fred", "success", at_ms=START, root=self.folder))
            self.assertEqual(self.summary()["missing_hours"], 1)

        rejected()
        self.log.unlink()
        self.log.hardlink_to(target)
        rejected()
        self.assertEqual(target.read_bytes(), b"")
        self.log.unlink()
        self.folder.chmod(0o755)
        rejected()
        with patch.dict(os.environ, {"FINANCE_SOURCE_OBSERVATIONS": str(self.folder)}):
            with observe("fred"):
                pass
            with self.assertRaisesRegex(ValueError, "original"):
                with observe("fred"):
                    raise ValueError("original")
        self.folder.chmod(0o700)
        with patch("fertile_finance.core.source_events.CAP", 1):
            rejected()

    def test_production_transports_classify_structured_errors_without_content(self):
        client = Mock()
        client.get = AsyncMock(
            return_value=SimpleNamespace(status=429, headers={"retry-after": "4"})
        )
        drive = Drive(self.root / "unread", "private:", 5)
        colab = SubprocessColabCli(
            self.root / "cli", runner=Mock(return_value=b"private")
        )
        now = time.time_ns() // 1_000_000
        with patch.dict(os.environ, {"FINANCE_SOURCE_OBSERVATIONS": str(self.folder)}):
            with self.assertRaises(FetchFailure):
                asyncio.run(rest(client, "private", {}))
            with patch(
                "subprocess.run", side_effect=subprocess.TimeoutExpired("private", 5)
            ):
                with self.assertRaises(OSError):
                    drive._call("private")
            self.assertEqual(colab._invoke("private"), b"private")
            with patch(
                "fertile_finance.runtime.research.machine.command",
                return_value=b"private",
            ):
                self.assertEqual(
                    _colab(Local(self.root / "single"), "whoami"), b"private"
                )
        result = summarize(self.folder, now - 1, time.time_ns() // 1_000_000 + 1)
        sources = {s["source"]: s for s in result["sources"]}
        self.assertEqual(sources["colab"]["successes"], 2)
        self.assertEqual(sources["binance"]["errors"], {"rate_limit": 1})
        self.assertEqual(sources["google_drive"]["errors"], {"timeout": 1})
        for path in self.folder.iterdir():
            self.assertNotIn("private", path.read_text())

    def test_partition_progress_uses_work_units_and_no_private_symbols(self):
        path = self.base / "minutes-v1.sqlite"
        with closing(sqlite3.connect(path)) as db:
            db.executescript((FIXTURE / "market-minutes.sql").read_text())
            db.executemany(
                """INSERT INTO jobs(day,symbol,venue,asset,source,expected,actual,state,cause,updated_ns,archive)
                VALUES('2026-03-20',?,'TEST','stock','ibkr',390,?,?,?,?,?)""",
                [
                    (f"private{i}", actual, state, cause, START * 1_000_000, receipt)
                    for i, (actual, state, cause, receipt) in enumerate(
                        [
                            (390, "complete", None, "private"),
                            (390, "complete", None, None),
                            (0, "sparse", "no_trade_confirmed", None),
                            (0, "waiting", None, None),
                            (0, "blocked", "not_entitled", None),
                            (12, "retry", "partial", None),
                            (0, "retry", "timeout", None),
                        ]
                    )
                ],
            )
            db.commit()
            first = self.summary()["collection"][0]
            self.assertEqual(
                first["states"],
                {
                    k: 1
                    for k in (
                        "verified",
                        "unverified",
                        "no_trade",
                        "not_collected",
                        "permission",
                        "partial",
                        "failed",
                    )
                },
            )
            self.assertEqual(
                (first["expected"], first["actual"], first["completed_in_window"]),
                (7, 3, 3),
            )
            self.assertEqual(
                first["causes"],
                {"partial": 1, "permission": 1, "timeout": 1, "waiting": 1},
            )
            self.assertEqual(first["freshness_ms"], HOUR)
            self.assertEqual(first["statistical_validity"], "not_evaluated")
            self.assertNotIn("private", json.dumps(first))
            db.execute(
                "UPDATE jobs SET state='complete',actual=390,cause=NULL WHERE cause='partial'"
            )
            db.commit()
            second = self.summary()["collection"][0]
            # The existing partial partition is now complete. It already counted as present.
            self.assertEqual(second["actual"], 3)
            self.assertEqual(second["states"]["unverified"], 2)
            self.assertEqual(second["completed_in_window"], 4)
            self.assertNotIn("partial", second["states"])
        self.assertEqual(state_for("closed", None, False, False), "market_closed")
        self.assertEqual(state_for("retry", "empty", False, False), "failed")
        self.assertEqual(state_for("retry", "unreported", False, False), "failed")

    def test_partition_clocks_filter_before_max_and_ignore_split_parents(self):
        end = START + HOUR
        for kind in ("minutes", "options"):
            path = self.base / f"{kind}-v1.sqlite"
            with closing(sqlite3.connect(path)) as db:
                schema = (
                    "market-minutes.sql" if kind == "minutes" else "option-research.sql"
                )
                db.executescript((FIXTURE / schema).read_text())
                if kind == "options":
                    db.execute(
                        """INSERT INTO work(day,root,kind,lo,hi,state,reason)
                        VALUES('2026-03-20','TEST','ordered',0,4,'split','oversized'),
                              ('2026-03-20','TEST','ordered',0,2,'split','oversized')"""
                    )
                for i, ms in enumerate((end, end + 1, end + 3000, None, end - 1000)):
                    stamp = ms * 1_000_000 if ms else None
                    if kind == "minutes":
                        db.execute(
                            """INSERT INTO jobs(day,symbol,venue,asset,source,expected,actual,state,updated_ns)
                            VALUES('2026-03-20',?,'TEST','stock','ibkr',390,390,'complete',?)""",
                            (f"TEST{i}", stamp),
                        )
                    else:
                        db.execute(
                            """INSERT INTO work(day,root,kind,lo,hi,state,rows,completed_ns)
                            VALUES('2026-03-20','TEST','ordered',?,?,'done',1,?)""",
                            (i, i + 1, stamp),
                        )
                    db.commit()
                    item = self.summary()["collection"][-1]
                    self.assertEqual(item["expected"], i + 1)
                    self.assertEqual(item["completed_in_window"], int(i == 4))
                    self.assertEqual(
                        item["latest_data_ms"], end - 1000 if i == 4 else None
                    )
                    self.assertEqual(item["freshness_ms"], 1000 if i == 4 else None)
                    self.assertFalse(item["causes"])
                if kind == "options":
                    db.execute(
                        "UPDATE work SET state='blocked', reason='oversized', rows=0 WHERE lo=1"
                    )
                    db.execute("UPDATE work SET state='waiting', rows=0 WHERE lo=2")
                    db.commit()
                    item = self.summary()["collection"][-1]
                    self.assertEqual(item["causes"], {"rejected": 1, "waiting": 1})
                    self.assertEqual((item["blocked"], item["pending"]), (1, 1))

    def test_unreported_theta_snapshot_is_not_evidence_of_a_trade_free_day(self):
        for status in (401, 402, 403, 471):
            self.assertEqual(status_error(status), "permission")
        self.assertEqual(status_error(472), "not_found")
        self.assertEqual(state_for("empty", None, False, False), "unknown")
        self.assertEqual(state_for("empty", "unreported", False, False), "unknown")
        self.assertEqual(
            state_for("empty", "no_trade_confirmed", False, False), "no_trade"
        )

    def test_dev_watermark_without_holdout_or_fabricated_archive(self):
        with closing(sqlite3.connect(self.base / "options-v1.sqlite")) as db:
            db.executescript((FIXTURE / "option-research.sql").read_text())
            db.execute(
                "INSERT INTO work(day,root,kind,lo,hi,state,rows,completed_ns) VALUES('2026-01-01','TEST','minute',0,1,'done',2,?)",
                (START * 1_000_000,),
            )
            db.commit()
        with closing(sqlite3.connect(self.root / "publish_watermarks.sqlite3")) as db:
            db.execute(
                "CREATE TABLE publish_watermarks(kind,object_id,visibility_partition,updated_at_ns,max_first_available_ts_ns)"
            )
            db.executemany(
                "INSERT INTO publish_watermarks VALUES('dataset_options','us/options',?,?,NULL)",
                [("dev", START * 1_000_000), ("holdout", (START + 1) * 1_000_000)],
            )
            db.commit()
        item = summarize(
            self.folder,
            START,
            START + HOUR,
            data_root=self.root,
            snapshot_state_dir=self.root,
        )["collection"][0]
        self.assertEqual(item["research_snapshot_ms"], START)
        self.assertEqual(item["states"], {"unverified": 1})
        self.assertIsNone(item["archived"])
        self.assertIsNone(item["verified_archive_ms"])
        (self.base / "tape-v1.sqlite").write_bytes(b"damaged")
        self.assertEqual(self.summary()["invalid_records"], 1)
