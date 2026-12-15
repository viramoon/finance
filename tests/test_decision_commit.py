"""Commit only frames from the replay file still present after evaluation."""

from contextlib import closing
from hashlib import sha256
import os
from pathlib import Path
import sqlite3
import sys
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import patch

import test_bundle_decision as bundle
from test_decision import INSTRUMENT, encode, frame
from fertile_finance.domain.strategy_evaluation import SmaCrossoverPlan
from fertile_finance.runtime import decision


def bar(index, price):
    return encode(frame(index, 100 + index, price))


class DecisionCommitTests(unittest.TestCase):
    def setUp(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        self.replay = root / "bars"
        self.db = root / decision.STATE_DIRECTORY / decision.DATABASE_NAME
        self.plan = SmaCrossoverPlan(INSTRUMENT, 2, 3, 4)
        self.prefix = bar(0, 12) + bar(1, 11)
        self.data = self.prefix + bar(2, 14)
        self.replay.write_bytes(self.data)

    def consume(self, follow=False):
        decision._consume(
            self.plan, self.replay, self.db, follow=follow, stopped=lambda: False
        )

    def rows(self, sql):
        with closing(sqlite3.connect(self.db)) as db:
            return db.execute(sql).fetchall()

    def assert_state(self, data, shares):
        checkpoint = [(len(data), sha256(data).hexdigest())]
        for table in ("decision_checkpoint", "sma_replay_license"):
            self.assertEqual(
                self.rows(f"SELECT replay_offset, replay_sha256 FROM {table}"),
                checkpoint,
            )
        self.assertEqual(
            self.rows("SELECT target_shares FROM decisions ORDER BY replay_offset"),
            shares,
        )
        self.assertEqual(
            self.rows("SELECT shares FROM execution_targets ORDER BY replay_offset"),
            shares,
        )

    def during_signal(self, change, *, follow=False):
        evaluate = decision._SmaReplay.evaluate

        def changed(adapter, event, offset):
            signal = evaluate(adapter, event, offset)
            if offset == len(self.prefix):
                change()
            return signal

        with patch.object(decision._SmaReplay, "evaluate", changed):
            self.consume(follow)

    def test_same_size_replacement_rolls_back_and_restarts_once(self):
        revised = self.prefix + bar(2, 10)
        self.assertEqual(len(revised), len(self.data))
        other = self.replay.with_suffix(".new")
        other.write_bytes(revised)
        with self.assertRaisesRegex(decision.DecisionError, "replaced or truncated"):
            self.during_signal(lambda: other.replace(self.replay))
        self.assert_state(self.prefix, [])
        self.consume()
        self.consume()
        self.assert_state(revised, [("0",)])
        self.assertEqual(
            self.rows("SELECT reference FROM execution_targets"), [("10.00",)]
        )

    def test_follow_truncation_keeps_prefix_until_repaired(self):
        with self.assertRaisesRegex(decision.DecisionError, "replaced or truncated"):
            self.during_signal(
                lambda: self.replay.write_bytes(self.prefix), follow=True
            )
        self.assert_state(self.prefix, [])
        self.replay.write_bytes(self.prefix + b"{}\n")
        with self.assertRaisesRegex(decision.DecisionError, "invalid replay frame"):
            self.consume()
        self.assert_state(self.prefix, [])
        self.replay.write_bytes(self.data)
        self.consume()
        self.assert_state(self.data, [("4",)])

    def test_same_file_append_during_evaluation_is_consumed(self):
        extra = bar(3, 15)

        def append():
            with self.replay.open("ab") as stream:
                stream.write(extra)

        self.during_signal(append)
        self.assert_state(self.data + extra, [("4",), ("4",)])

    def test_disappearance_after_last_write_rolls_back_entire_frame(self):
        certify = decision._SmaReplay.certify

        def removed(adapter, db, checkpoint):
            certify(adapter, db, checkpoint)
            if checkpoint.offset == len(self.data):
                self.assertTrue(db.in_transaction)
                self.assertEqual(
                    db.execute("SELECT shares FROM execution_targets").fetchall(),
                    [("4",)],
                )
                self.replay.unlink()

        with (
            patch.object(decision._SmaReplay, "certify", removed),
            self.assertRaises(FileNotFoundError),
        ):
            self.consume()
        self.assert_state(self.prefix, [])

    def test_legacy_license_backfill_requires_unchanged_replay(self):
        self.consume()
        with closing(sqlite3.connect(self.db)) as db, db:
            db.execute("DELETE FROM sma_replay_license")
        with self.assertRaisesRegex(decision.DecisionError, "replaced or truncated"):
            self.during_signal(lambda: self.replay.write_bytes(self.prefix))
        self.assertEqual(self.rows("SELECT * FROM sma_replay_license"), [])
        self.replay.write_bytes(self.data)
        self.consume()
        self.assert_state(self.data, [("4",)])

    def test_replacement_inside_indicator_process_rolls_back_bundle(self):
        fixture = bundle.BundleDecisionTests()
        self.addCleanup(fixture.doCleanups)
        fixture.setUp()
        frames, expected = fixture.record_backtest(ranking=True)
        first = next(i for i, row in enumerate(frames) if not row["warmup"])
        prefix = b"".join(map(bundle._encode, frames[:first]))
        contents = prefix + bundle._encode(frames[first])
        self.replay.write_bytes(contents)
        other = self.replay.with_suffix(".new")
        other.write_bytes(contents)
        plan = decision._load_plan(fixture.plan_path.read_bytes())

        # Interpose on the real Rust evaluator. The parent is blocked on its
        # response while the path switches to a different, equal-sized file.
        compiler = os.environ.get("FINANCE_STRATEGY_BIN", "finance-strategy")
        wrapper = self.replay.with_name("replace-then-evaluate")
        wrapper.write_text(
            f"#!{sys.executable}\n"
            "import os, sys\n"
            f"os.replace({str(other)!r}, {str(self.replay)!r})\n"
            f"os.execvp({compiler!r}, [{compiler!r}, *sys.argv[1:]])\n"
        )
        wrapper.chmod(0o700)
        with (
            patch.dict(os.environ, FINANCE_STRATEGY_BIN=str(wrapper)),
            self.assertRaisesRegex(decision.DecisionError, "replaced or truncated"),
        ):
            decision._consume(
                plan, self.replay, self.db, follow=False, stopped=lambda: False
            )
        self.assertEqual(
            self.rows("SELECT replay_offset, replay_sha256 FROM decision_checkpoint"),
            [(len(prefix), sha256(prefix).hexdigest())],
        )
        self.assertEqual(self.rows("SELECT * FROM bundle_decisions"), [])
        self.assertEqual(self.rows("SELECT * FROM execution_targets"), [])
        decision._consume(
            plan, self.replay, self.db, follow=False, stopped=lambda: False
        )
        self.assertEqual(
            self.rows("SELECT * FROM bundle_decisions ORDER BY recipe, instrument_id"),
            [row for row in expected if row[0] == len(contents)],
        )
        self.assertTrue(self.rows("SELECT shares FROM execution_targets"))

    def overwrite(self, pos, new):
        before = self.replay.stat()
        with self.replay.open("r+b") as stream:
            stream.seek(pos)
            stream.write(new)
        self.assertTrue(os.path.samestat(before, self.replay.stat()))
        self.assertEqual(before.st_size, self.replay.stat().st_size)

    def test_in_place_correction_during_evaluation_never_publishes_stale_signal(self):
        revised = bar(2, 10)
        with self.assertRaises(decision.DecisionError):
            self.during_signal(lambda: self.overwrite(len(self.prefix), revised))
        self.assert_state(self.prefix, [])
        self.consume()
        self.assert_state(self.prefix + revised, [("0",)])

    def test_in_place_correction_of_prefetched_next_frame(self):
        self.prefix = bar(0, 12) + bar(1, 13)
        self.data = self.prefix + bar(2, 14)
        self.replay.write_bytes(self.data + bar(3, 15))
        with self.assertRaises(decision.DecisionError):
            self.during_signal(lambda: self.overwrite(len(self.data), bar(3, 10)))
        self.assert_state(self.data, [("4",)])
        self.consume()
        self.assert_state(self.data + bar(3, 10), [("4",), ("0",)])

    def test_in_place_history_change_invalidates_the_next_publication(self):
        def change():
            self.overwrite(0, bar(0, 18))
            self.touch()

        with self.assertRaises(decision.DecisionError):
            self.during_signal(change)
        self.assert_state(self.prefix, [])
        with self.assertRaisesRegex(decision.DecisionError, "replay prefix differs"):
            self.consume()

    def touch(self):
        info = self.replay.stat()
        os.utime(self.replay, ns=(info.st_atime_ns, info.st_mtime_ns + 10**9))

    def test_metadata_change_with_identical_contents_is_safe(self):
        self.during_signal(self.touch)
        self.assert_state(self.data, [("4",)])

    def test_in_place_current_frame_change_and_append_at_once(self):
        def change():
            self.overwrite(len(self.prefix), bar(2, 10))
            with self.replay.open("ab") as stream:
                stream.write(bar(3, 15))

        with self.assertRaises(decision.DecisionError):
            self.during_signal(change)
        self.assert_state(self.prefix, [])
