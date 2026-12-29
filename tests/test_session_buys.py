"""Compare the long-running buyer with a fresh read of the account ledger."""

from contextlib import closing
from dataclasses import replace
from decimal import Decimal
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from fertile_finance.runtime import execution
from fertile_finance.runtime.execution_checks import Halt
from fertile_finance.runtime.execution_layer import Intent


class SessionBuyTests(unittest.TestCase):
    def setUp(self):
        self.path = Path(self.enterContext(TemporaryDirectory())) / "paper.sqlite3"
        self.db = self.enterContext(closing(sqlite3.connect(self.path)))
        execution.initialize(self.db)
        self.history = execution._BuyHistory(self.db)
        self.limits = execution.Limits(
            "e" * 64, {"SYN.XNYS": 1}, 10, "100", 100, 60, 2, "50.01"
        )
        self.intent = Intent("ibkr", "SYN.XNYS", 0, 1)
        self.now = 1_732_942_799_000_000_000  # 2024-11-29 23:59:59 New York
        self.enterContext(
            patch.object(execution.time, "time_ns", side_effect=lambda: self.now)
        )

    def buy(self, index, status="Cancelled"):
        target = execution.Target(
            index, "a" * 64, "OLD.ARCA", str(self.now - index), 2, "10", "1"
        )
        with self.db:
            execution.journal(
                self.db,
                target,
                0,
                Decimal("10.00"),
                status,
                None if status == "pending" else 0,
            )
        return target.key()

    def check(self, *, cached=True):
        return execution._buy_gate(
            self.db,
            self.limits,
            self.intent,
            Decimal("30.01"),
            None,
            history=self.history if cached else None,
        )

    def test_only_new_rows_are_checked_including_pending_and_partial_fills(self):
        self.assertIsNone(self.check())
        for i in range(1, 101):
            self.buy(i)
        self.assertEqual(self.check(), "session_buy_count")
        with patch.object(
            execution, "ledger_state", wraps=execution.ledger_state
        ) as validate:
            self.assertEqual(self.check(), "session_buy_count")
            self.assertEqual(validate.call_count, 0)
            key = self.buy(101, "pending")
            with self.assertRaisesRegex(Halt, "order_unconfirmed"):
                self.check()
            self.assertEqual(validate.call_count, 1)
            with self.db:
                self.db.execute(
                    "UPDATE executions SET status='Cancelled',filled=1 WHERE ref=?",
                    (key,),
                )
            self.assertEqual(self.check(), "session_buy_count")
            self.assertEqual(validate.call_count, 2)
        self.assertEqual(self.check(), self.check(cached=False))

    def test_revalidate_edited_prefix_rollback_external_writer_and_restart(self):
        self.buy(1)
        self.assertIsNone(self.check())
        for change, reason in (
            ("delta=0", "inconsistent_ledger"),
            ("created_ns='bad'", "ledger_clock"),
            ("rowid=-1,signal_ns='bad'", "ledger_clock"),
        ):
            with (
                self.subTest(change=change),
                self.assertRaisesRegex(Halt, reason),
                self.db,
            ):
                self.db.execute("UPDATE executions SET " + change)
                self.check()
            self.assertIsNone(self.check())
        with closing(sqlite3.connect(self.path)) as other, other:
            other.execute("UPDATE executions SET price='10.01'")
        self.assertEqual(self.check(), "session_buy_budget")
        with self.db:
            self.db.execute("UPDATE executions SET delta=0")
        with self.assertRaisesRegex(Halt, "inconsistent_ledger"):
            self.check()
        with closing(sqlite3.connect(self.path)) as db:
            self.assertFalse(
                db.execute(
                    "SELECT name FROM sqlite_schema WHERE type='trigger'"
                ).fetchall()
            )
            with self.assertRaisesRegex(Halt, "inconsistent_ledger"):
                execution._BuyHistory(db).totals(self.now, 0)

    def test_replace_delete_and_low_rowid_insertion_invalidate_history(self):
        self.buy(1)
        self.buy(2)
        self.assertEqual(self.check(), "session_buy_count")
        with self.db:
            self.db.execute("DELETE FROM executions WHERE rowid=1")
        self.assertIsNone(self.check())
        with self.db:
            self.db.execute("""INSERT OR REPLACE INTO executions
                SELECT ref,replay_offset,plan,instrument,signal_ns,target,previous,delta,
                '10.01',status,filled,con_id,created_ns FROM executions WHERE rowid=2""")
        self.assertEqual(self.check(), "session_buy_budget")
        with self.db:
            self.db.execute("""INSERT INTO executions
                SELECT -1||ref,replay_offset,plan,instrument,signal_ns,target,previous,delta,
                price,status,filled,con_id,created_ns FROM executions""")
            self.db.execute("UPDATE executions SET rowid=-1 WHERE rowid=4")
        self.assertEqual(self.check(), "session_buy_count")

    def test_update_or_replace_deleting_a_cached_order(self):
        key = self.buy(1)
        self.assertIsNone(self.check())
        self.buy(2)
        with self.db:
            self.db.execute(
                "UPDATE OR REPLACE executions SET ref=? WHERE rowid=2", (key,)
            )
        self.assertIsNone(self.check(cached=False))
        self.assertIsNone(self.check())

    def test_reusing_the_connection_cannot_leave_a_stale_budget(self):
        self.buy(1, "not_sent")
        self.assertIsNone(self.check())
        other = execution._BuyHistory(self.db)
        self.assertEqual(other.totals(self.now, 0)[1], 0)
        with self.db:
            self.db.execute("UPDATE executions SET status='Cancelled',price='10.01'")
        self.assertEqual(other.totals(self.now, 0)[1], 1)
        self.assertEqual(self.check(), "session_buy_budget")

    def test_midnight_and_clock_reversal_recompute_before_spending(self):
        self.limits = replace(self.limits, max_session_buys=1)
        self.buy(1)
        self.assertEqual(self.check(), "session_buy_count")
        self.now += 10**9
        self.assertIsNone(self.check())
        self.now -= 10**9
        self.assertEqual(self.check(), "session_buy_count")
        self.now -= 1
        with self.assertRaisesRegex(Halt, "ledger_clock"):
            self.check()
