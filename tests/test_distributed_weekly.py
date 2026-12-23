"""A private weekly report reads one committed state, even after interruption."""

from contextlib import closing
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from fertile_finance.core.research_plan import decode
from fertile_finance.runtime.research.distributed import launch, parser
from fertile_finance.runtime.research.exchange import Exchange
from fertile_finance.runtime.research.ledger import Ledger
from fertile_finance.runtime.research.storage import Local


CONFIRM = """
BEGIN;
UPDATE charges SET state='accepted', cpu_ms=22;
UPDATE inputs SET transferred=200;
UPDATE checks SET outcome='verified', elapsed_ms=17;
"""


class WeeklyTest(unittest.TestCase):
    def setUp(self):
        temp = TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.state = Local(self.root / "private")
        self.share = self.root / "fixture"
        self.ex = Exchange.connect(self.state, None, self.share)
        self.path = self.state.root / "charges.sqlite"
        self.args = ["--root", str(self.state.root), "--start", "1", "--end", "3601"]

    def seed(self):
        with closing(Ledger(self.ex, None)) as account, account.db as db:
            db.executescript("""
                INSERT INTO charges VALUES('a','study',1,'cpu',7,'pending_acceptance',1,'x',11,0);
                INSERT INTO inputs VALUES(1,9007199254740993,1,9007199254740993);
                INSERT INTO checks VALUES(1,'study',1,NULL,'pending');
                INSERT INTO checks VALUES(2,'study',3601,50,'verified');
            """)

    def week(self):
        result = launch(parser().parse_args(["weekly", *self.args]))
        return decode(self.state.require(f"week-{result['reference']}.json"))

    def reports(self):
        return {p.name: p.read_bytes() for p in self.state.root.glob("week-*.json")}

    def test_absent_ledger_is_unknown_but_unsafe_or_orphaned_files_block(self):
        report = self.week()
        self.assertIsNone(report["attempts"])
        self.assertIsNone(report["checks"])
        self.assertFalse(self.path.exists())
        previous = self.reports()
        wal = self.path.with_name("charges.sqlite-wal")
        wal.touch()
        with self.assertRaises(ValueError):
            self.week()
        wal.unlink()
        self.path.symlink_to(self.root / "missing")
        with self.assertRaises(ValueError):
            self.week()
        self.path.unlink()
        self.seed()
        for suffix in ("-journal", "-wal", "-shm"):
            with self.subTest(suffix=suffix):
                sidecar = self.path.with_name(self.path.name + suffix)
                sidecar.symlink_to(self.root / "missing")
                with self.assertRaises(ValueError):
                    self.week()
                sidecar.unlink()
        self.assertEqual(self.reports(), previous)

    def test_commit_between_queries_is_visible_only_next_weekly_read(self):
        self.seed()
        before = self.week()
        self.assertEqual(before["attempts"]["input_payload_bytes"], 2**53 + 1)
        self.assertEqual(before["attempts"]["unconfirmed_acceptances"], 1)
        self.assertEqual(before["checks"]["count"], 1)
        previous = self.reports()
        connect = sqlite3.connect
        with closing(connect(self.path)) as writer:
            writer.execute("PRAGMA journal_mode=WAL")
            writer.executescript(CONFIRM)
            queries = []

            def interleave(sql):
                if sql.lstrip().upper().startswith("SELECT"):
                    queries.append(sql)
                    if len(queries) == 2:
                        writer.commit()

            def observe(*args, **kwargs):
                reader = connect(*args, **kwargs)
                reader.set_trace_callback(interleave)
                return reader

            with patch.object(sqlite3, "connect", observe):
                during = self.week()
            self.assertFalse(writer.in_transaction)
            self.assertEqual(during, before)
            self.assertEqual(self.reports(), previous)
            self.assert_confirmed(self.week())
        self.assertEqual(len(self.reports()), 2)

    def assert_confirmed(self, report):
        attempts = report["attempts"]
        self.assertEqual(attempts["accepted"], 1)
        self.assertEqual(attempts["cpu_ms"], 22)
        self.assertEqual(attempts["input_payload_bytes"], 200)
        self.assertEqual(report["checks"]["complete"], 1)
        self.assertEqual(report["checks"]["wall_ms"], 17)

    def interrupt_writer(self, mode):
        # Leave genuine SQLite recovery files. Force a page spill before the
        # rollback-mode writer exits without committing or closing.
        subprocess.run(
            [
                sys.executable,
                "-I",
                "-B",
                "-c",
                """
import os, sqlite3, sys
path, mode, changes = sys.argv[1:]
db = sqlite3.connect(path)
db.execute("PRAGMA journal_mode=" + mode)
db.execute("PRAGMA cache_size=2")
db.executescript(changes)
if mode == "WAL":
    db.commit()
else:
    db.execute("INSERT INTO outbox(digest,name,payload,hash,purpose) VALUES('study','part',zeroblob(524288),'x','research')")
os._exit(0)
""",
                str(self.path),
                mode,
                CONFIRM,
            ],
            check=True,
        )

    def test_committed_wal_is_read_without_checkpoint(self):
        self.seed()
        self.interrupt_writer("WAL")
        wal = self.path.with_name("charges.sqlite-wal")
        original = self.path.read_bytes(), wal.read_bytes()
        self.assertTrue(original[1])
        self.assert_confirmed(self.week())
        self.assertEqual((self.path.read_bytes(), wal.read_bytes()), original)

    def test_hot_journal_blocks_weekly_and_sync_until_writer_recovers(self):
        self.seed()
        before = self.week()
        previous = self.reports()
        self.interrupt_writer("DELETE")
        journal = self.path.with_name("charges.sqlite-journal")
        original = self.path.read_bytes(), journal.read_bytes()
        registry = self.root / "registry"
        inbox = Local(registry / "research-v2")
        with closing(sqlite3.connect(inbox.root / "requests.sqlite")) as db:
            sql = Path(__file__).resolve().parents[1] / "sql/research-requests.sql"
            db.executescript(sql.read_text())
        sync = ["sync", "--fixture", str(self.share), "--registry", str(registry)]
        stopped = launch(parser().parse_args([*sync, *self.args, "--stops-only"]))
        self.assertEqual(stopped, {"stops": "synchronized"})
        for command in (["weekly"], sync):
            with self.assertRaises(sqlite3.OperationalError):
                launch(parser().parse_args([*command, *self.args]))
            self.assertEqual((self.path.read_bytes(), journal.read_bytes()), original)
            self.assertEqual(self.reports(), previous)
        with closing(Ledger(self.ex, None)) as account:
            self.assertEqual(account.count("study"), 1)
        self.assertFalse(journal.exists())
        self.assertEqual(self.week(), before)
        self.assertEqual(self.reports(), previous)

    def test_busy_or_incomplete_ledger_never_publishes_a_partial_report(self):
        self.seed()
        with closing(sqlite3.connect(self.path, timeout=0)) as writer:
            writer.execute("BEGIN EXCLUSIVE")
            with self.assertRaises(sqlite3.OperationalError):
                self.week()
            writer.rollback()
            writer.execute("ALTER TABLE checks RENAME TO unavailable")
            with self.assertRaises(sqlite3.OperationalError):
                self.week()
            self.assertFalse(self.reports())
            writer.execute("ALTER TABLE unavailable RENAME TO checks")
        self.assertEqual(self.week()["attempts"]["cpu_ms"], 11)
