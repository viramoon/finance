"""Observe the same committed checkpoint seen by a concurrent executor."""

from contextlib import closing
from hashlib import sha256
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

from fertile_finance.runtime import decision
from fertile_finance.domain.strategy_evaluation import SmaCrossoverPlan
from test_target_execution import SYMBOL, bar


class DecisionFollowTests(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        self.path = root / "stream"
        self.db = root / decision.STATE_DIRECTORY / decision.DATABASE_NAME
        self.plan = SmaCrossoverPlan(SYMBOL, 2, 3, 4)
        self.data = "".join(bar(i, p) for i, p in enumerate((10, 11, 12))).encode()
        self.extra = bar(3, 8).encode()
        self.path.write_bytes(self.data)

    def snapshot(self):
        with closing(sqlite3.connect(self.db)) as reader:
            return reader.execute(
                """SELECT c.replay_offset, c.replay_sha256, h.replay_offset,
                          h.state, e.shares FROM decision_checkpoint c
                   LEFT JOIN trial_heartbeat h USING(id)
                   LEFT JOIN execution_targets e ON e.replay_offset=c.replay_offset"""
            ).fetchone()

    def test_backlog_and_heartbeat_are_visible_in_the_same_commit(self):
        self.path.write_bytes(self.data + self.extra)
        seen = []

        def inspect(*_):
            seen.append(self.snapshot())

        with patch.object(decision.diagnostics, "decision", side_effect=inspect):
            decision._consume(
                self.plan,
                self.path,
                self.db,
                follow=True,
                stopped=lambda: len(seen) == 4,
            )
        for row, data, state, shares in (
            (seen[-2], self.data, "rebuilding", "4"),
            (seen[-1], self.data + self.extra, "following", "0"),
        ):
            self.assertEqual(
                row, (len(data), sha256(data).hexdigest(), len(data), state, shares)
            )

    def test_rejected_frame_never_exposes_intermediate_target_as_ready(self):
        self.path.write_bytes(self.data + b"{}\n")
        states = []
        with (
            patch.object(
                decision.diagnostics,
                "decision",
                side_effect=lambda *_: states.append(self.snapshot()[3]),
            ),
            self.assertRaisesRegex(decision.DecisionError, "invalid replay frame"),
        ):
            decision._consume(
                self.plan, self.path, self.db, follow=True, stopped=lambda: False
            )
        self.assertNotIn("following", states)
        self.assertEqual(self.snapshot()[2:], (len(self.data), "halted", "4"))

    def test_fragmented_tail_keeps_original_offset_and_consumes_once(self):
        chunks = iter((self.extra[1:32], b"", self.extra[32:-1], self.extra[-1:]))
        self.path.write_bytes(self.data + self.extra[:1])
        snapshots = []

        def receive(_):
            snapshots.append(self.snapshot())
            if snapshots[-1][0] == len(self.data):
                with self.path.open("ab") as out:
                    out.write(next(chunks))

        decision._consume(
            self.plan,
            self.path,
            self.db,
            follow=True,
            stopped=lambda: len(snapshots) == 5,
            wait_for_input=receive,
        )
        for row in snapshots[:-1]:
            self.assertEqual(row[2:], (len(self.data), "partial_input", "4"))
        data = self.data + self.extra
        self.assertEqual(
            snapshots[-1],
            (len(data), sha256(data).hexdigest(), len(data), "following", "0"),
        )
        with closing(sqlite3.connect(self.db)) as db:
            self.assertEqual(
                db.execute("SELECT count(*) FROM trial_frames").fetchone(), (4,)
            )

    def test_unfinished_line_is_bounded_across_wakeups(self):
        self.path.write_bytes(self.data + b"x" * (decision._MAX_FRAME_BYTES - 1))

        def append(_):
            with self.path.open("ab") as out:
                out.write(b"x\n")

        with self.assertRaisesRegex(decision.DecisionError, "frame exceeds"):
            decision._consume(
                self.plan,
                self.path,
                self.db,
                follow=True,
                stopped=lambda: False,
                wait_for_input=append,
            )
        self.assertEqual(self.snapshot()[2:], (len(self.data), "halted", "4"))

    def test_waits_only_for_remaining_time_and_checks_the_clock_again(self):
        self.path.write_text(bar(0, 100))
        clock = [99]
        sleeps = []

        def advance(seconds):
            sleeps.append(seconds)
            clock[0] = 100

        with (
            patch.object(decision.time, "time_ns", side_effect=lambda: clock[0]),
            patch.object(decision.time, "sleep", side_effect=advance),
        ):
            decision._consume(
                self.plan,
                self.path,
                self.db,
                follow=True,
                stopped=lambda: len(sleeps) >= 2,
            )
        self.assertEqual(sleeps, [1e-9, decision._POLL_SECONDS])
        self.assertEqual(self.snapshot()[0], self.path.stat().st_size)

    def test_missing_watch_falls_back_to_bounded_sleep(self):
        with patch.object(decision.time, "sleep") as sleep:
            with decision.file_waiter(self.path.with_suffix(".missing")) as wait:
                wait(0.1)
            sleep.assert_called_once_with(0.1)

    def test_queued_append_is_consumed_before_timeout_and_watch_is_closed(self):
        from fertile_finance.runtime import replay_wait
        import os

        fd = replay_wait._watch(self.path)
        if fd < 0:
            self.skipTest("inotify unavailable")
        with (
            patch.object(replay_wait, "_watch", return_value=fd),
            patch.object(replay_wait.os, "read", wraps=os.read) as read,
            decision.file_waiter(self.path) as wait,
        ):
            with self.path.open("ab") as out:
                out.write(self.extra)
            wait(0)
            read.assert_called_once_with(fd, 4096)
            wait(0)
            self.assertEqual(read.call_count, 1)
        with self.assertRaises(OSError):
            os.fstat(fd)
