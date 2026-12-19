"""Wire format through restart, read-only triage and an offline Paper broker."""

from contextlib import closing
from dataclasses import replace
from decimal import Decimal
from io import StringIO
import json
import os
from pathlib import Path
import sqlite3
from tempfile import TemporaryDirectory
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from fertile_finance.domain.minute_strategy import MinutePlan
from fertile_finance.runtime import decision, diagnostics, execution, paper_feed, trial
from fertile_finance.runtime.execution_checks import Halt
from fertile_finance.runtime import paper_gateway
from fertile_finance.runtime.execution_layer import Book, Intent
from fertile_finance.runtime.minute_report import report
from fertile_finance.runtime import strategy_library as library
from test_minute_strategy import raw

CATALOG = "00000000-0000-4000-8000-000000000001"
OPEN = paper_feed.timestamp("2024-11-29T14:30:00Z")


def frame(plan, seq, price, *, minute=None, asset="etf"):
    end = OPEN + (seq if minute is None else minute) * paper_feed.MINUTE
    field = SimpleNamespace(as_decimal=lambda: Decimal(price))
    bar = SimpleNamespace(
        bar_type=plan.instrument_id + "-" + paper_feed.SPEC + "-EXTERNAL",
        ts_event=end,
        ts_init=end,
        open=field,
        high=field,
        low=field,
        close=field,
        volume=SimpleNamespace(as_decimal=lambda: Decimal(45)),
    )
    return paper_feed.encode(bar, plan, asset, "synthetic", CATALOG, seq, end + 1)


class MinuteReplayTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.replay = self.root / "replay"
        self.database = self.root / decision.STATE_DIRECTORY / decision.DATABASE_NAME
        self.enterContext(
            patch.dict(
                os.environ,
                FERTILE_DATA_ROOT=str(self.root),
                FERTILE_RUN_MODE="observation",
            )
        )
        self.records = []
        self.enterContext(
            patch.object(diagnostics, "_append", side_effect=self.records.append)
        )
        plan = decision._load_plan(raw())
        assert isinstance(plan, MinutePlan)
        self.plan = plan
        self.digest = self.plan.content_sha256
        self.bars = [
            frame(self.plan, i, p)
            for i, p in enumerate([100, 100, 101, 101, 100, 99, 99, 101], 1)
        ]

    def consume(self, frames, *, follow=False, database=None):
        self.replay.write_bytes(b"".join(frames))
        stopped = []
        with patch.object(
            decision.time, "sleep", side_effect=lambda _: stopped.append(True)
        ):
            decision._consume(
                self.plan,
                self.replay,
                database or self.database,
                follow=follow,
                stopped=lambda: bool(stopped),
            )

    def connect(self, path):
        return self.enterContext(closing(sqlite3.connect(path)))

    def test_prefix_restart_matches_uninterrupted_and_trace_omits_content(self):
        self.consume(self.bars[:3])
        self.consume(self.bars)
        self.consume(self.bars)
        records = list(self.records)
        other = self.root / "other.sqlite3"
        self.consume(self.bars, database=other)
        for table in ["decisions", "minute_decisions", "execution_targets"]:
            query = "SELECT * FROM " + table + " ORDER BY replay_offset"
            self.assertEqual(
                self.connect(other).execute(query).fetchall(),
                self.connect(self.database).execute(query).fetchall(),
            )
        summary = report(self.root, 8, None)
        frames = summary["frames"]
        self.assertEqual(
            [f["target"] for f in frames[:5]], ["none", "none", "long", "long", "flat"]
        )
        self.assertEqual(frames[2]["sleeves"][0]["entry"], "+")
        self.assertEqual(frames[2]["sleeves"][0]["exit"], "-")
        self.assertEqual(summary["reasons"]["warmup"], 2)
        for query, code in [
            (["--last", "0"], "invalid_report_query"),
            (["--trace", "f" * 32], "trace_missing"),
        ]:
            with (
                patch("sys.argv", ["finance-strategies", "report", *query]),
                patch("sys.stderr", new_callable=StringIO) as stream,
                patch("os.umask"),
            ):
                self.assertEqual(library.main(), 1)
                self.assertEqual(json.loads(stream.getvalue()), {"error": code})
        token = frames[2]["trace"]
        self.assertEqual(report(self.root, 1, token)["frames"], [frames[2]])
        self.assertTrue(
            any(r.get("trace") == token and r["code"] == "entry_votes" for r in records)
        )
        self.assertNotIn("unknown", {r["code"] for r in records})
        for secret in [
            "TEST.ARCA",
            "合成场景",
            "450.00",
            "unit",
            "synthetic",
            CATALOG,
            self.digest,
        ]:
            self.assertNotIn(secret, json.dumps([summary, records], ensure_ascii=False))
        with self.assertRaisesRegex(ValueError, "trace_missing"):
            report(self.root, 1, "f" * 32)
        with self.assertRaisesRegex(ValueError, "invalid_report_query"):
            report(self.root, 1001, None)
        with self.assertRaisesRegex(decision.DecisionError, "prefix differs"):
            self.consume([frame(self.plan, 1, 102), *self.bars[1:]])

    def test_gap_wrong_asset_and_cursor_leave_last_checkpoint_untouched(self):
        self.consume(self.bars[:1])
        for bad in [
            frame(self.plan, 2, 100, minute=3),
            frame(self.plan, 2, 100, asset="stock"),
            self.bars[1].replace(self.digest.encode(), b"b" * 64),
            self.bars[1].replace(b'"revision":"0"', b'"revision":"1"'),
        ]:
            with self.assertRaises(decision.DecisionError):
                self.consume([self.bars[0], bad])
            source = self.connect(self.database)
            self.assertEqual(execution.checkpoint(source), len(self.bars[0]))
            self.assertEqual(
                source.execute("SELECT COUNT(*) FROM minute_decisions").fetchone()[0], 1
            )

    def prepare(self, prices=(100, 100, 101)):
        bars = [frame(self.plan, i, p) for i, p in enumerate(prices, 1)]
        self.now = OPEN + len(bars) * paper_feed.MINUTE + 10**9
        self.enterContext(
            patch.object(execution.time, "time_ns", side_effect=lambda: self.now)
        )
        self.consume(bars, follow=True)
        self.source = self.connect(self.database)
        with self.source:
            self.source.execute("UPDATE trial_heartbeat SET state='following'")
        self.db = self.connect(self.database.parent / "paper-synthetic.sqlite3")
        execution.initialize(self.db)
        trial.setup(self.db, decisions=False)
        self.limits = execution.Limits(
            self.digest, {self.plan.instrument_id: 37}, 3, "900", 100, 60, 2, "400"
        )
        self.broker = Mock()
        self.broker.positions.return_value = {}
        self.broker.tick_size.return_value = Decimal("0.01")
        self.broker.submit.side_effect = (
            lambda ref, cid, delta, price, previous, reserve: (
                reserve() and "Filled",
                abs(delta),
            )
        )
        self.market = Mock()
        self.market.book.return_value = Book(
            Decimal(prices[-1]), Decimal(prices[-1]) + Decimal("0.01"), Mock()
        )

    def execute(self):
        return execution.paper(
            self.source, self.db, self.limits, self.broker, self.market, intraday=True
        )

    def test_history_marker_blocks_even_a_following_minute_strategy(self):
        self.prepare()
        self.assertEqual(
            self.source.execute(
                "SELECT DISTINCT input_kind,following FROM trial_frames"
            ).fetchall(),
            [("ib_strategy", 1)],
        )
        with self.source:
            self.source.execute("INSERT INTO decision_warmup VALUES(1,?)", ("d" * 64,))
        with self.assertRaisesRegex(Halt, "live_minute_required"):
            self.execute()
        self.broker.submit.assert_not_called()
        self.market.book.assert_not_called()
        self.assertEqual(
            self.db.execute("SELECT COUNT(*) FROM executions").fetchone()[0], 0
        )

    def test_limit_blocks_and_journals_once_without_preventing_sell(self):
        self.prepare((223, 224, 225))
        self.assertEqual(self.execute(), 0)
        self.assertEqual(self.execute(), 0)
        self.broker.submit.assert_not_called()
        self.assertEqual(
            self.db.execute("SELECT status,filled FROM executions").fetchall(),
            [("position_value_limit", 0)],
        )
        diagnostics.execution(
            self.source,
            self.digest,
            execution.checkpoint(self.source),
            "checked",
            0,
            1,
            ledger=self.db,
        )
        item = report(self.root, 1, None)["frames"][0]
        self.assertEqual(item["order"], "position_value_limit")
        self.assertTrue(
            any(
                r["code"] == item["order"] and r["trace"] == item["trace"]
                for r in self.records
            )
        )
        self.now += paper_feed.MINUTE
        self.consume(
            [frame(self.plan, i, p) for i, p in enumerate([223, 224, 225, 221], 1)],
            follow=True,
        )
        with self.source:
            self.source.execute("UPDATE trial_heartbeat SET state='following'")
        self.broker.positions.return_value = {37: Decimal(1)}
        self.market.book.return_value = Book(Decimal(221), Decimal("221.01"), Mock())
        self.assertEqual(self.execute(), 1)
        self.broker.submit.assert_called_once()
        self.assertEqual(report(self.root, 1, None)["frames"][0]["order"], "full")

    def test_preflight_checks_verified_hash_and_budget_before_gateway(self):
        self.prepare()
        with self.assertRaisesRegex(Halt, "unapproved_target"):
            execution._approved_minute(
                self.root, replace(self.limits, plan_sha256="a" * 64), self.source
            )
        with self.assertRaisesRegex(Halt, "minute_policy_required"):
            execution._approved_minute(
                self.root, replace(self.limits, max_signal_age_seconds=181), self.source
            )
        library.compiler("register-paper", "--format", "json", "-", raw=raw())
        with self.assertRaisesRegex(Halt, "strategy_not_verified"):
            execution._approved_minute(self.root, self.limits, self.source)
        external = Path(self.enterContext(TemporaryDirectory())).resolve()
        library.sync(library.Mounted(external))
        approved = execution._approved_minute(self.root, self.limits, self.source)
        self.assertEqual(approved, self.plan)
        self.source.execute("UPDATE minute_decisions SET max_position_usd='900.00'")
        with self.assertRaisesRegex(Halt, "inconsistent_minute"):
            execution.paper(
                self.source,
                self.db,
                self.limits,
                self.broker,
                self.market,
                intraday=True,
                approved=approved,
            )
        self.broker.submit.assert_not_called()

    def test_order_and_probe_follow_stable_signal_after_rebuild(self):
        self.prepare()
        self.assertEqual(self.execute(), 1)
        offset = execution.checkpoint(self.source)
        progress = trial.Progress(self.db, self.digest, True, source=self.source)
        progress.beat("following", offset, result="checked", count=1, targets=1)
        progress.beat("following", offset, result="verified", count=0)
        with self.db:
            self.db.execute("UPDATE executions SET replay_offset=replay_offset-1")
        item = report(self.root, 1, None)["frames"][0]
        self.assertEqual(
            (item["order"], item["attempt"], item["probe"]),
            ("full", "checked", "verified"),
        )
        self.assertEqual(self.execute(), 0)
        self.broker.submit.assert_called_once()
        self.assertEqual(report(self.root, 2, None)["frames"][0]["order"], "none")
        earlier = self.source.execute(
            "SELECT min(replay_offset) FROM minute_decisions"
        ).fetchone()[0]
        progress.beat("following", earlier, result="closed_skip", count=0)
        progress.beat("reconnecting", earlier, result="probe_offline")
        item = report(self.root, 3, None)["frames"][0]
        self.assertEqual(
            (item["order"], item["attempt"], item["probe"]),
            ("none", "closed_skip", "probe_offline"),
        )

    def test_skipped_signal_survives_rebuild_and_disregards_offset_collision(self):
        self.prepare()
        offset = execution.checkpoint(self.source)
        progress = trial.Progress(self.db, self.digest, True, source=self.source)
        progress.beat("following", offset, result="closed_skip", count=0, targets=1)
        with self.db:
            self.db.execute("UPDATE trial_attempts SET replay_offset=replay_offset-1")
        with self.assertRaisesRegex(Halt, "outside_regular_session"):
            self.execute()
        self.broker.submit.assert_not_called()
        self.now += paper_feed.MINUTE
        self.consume(self.bars[:4], follow=True)
        with self.source:
            self.source.execute("UPDATE trial_heartbeat SET state='following'")
        with self.db:
            self.db.execute(
                "UPDATE trial_attempts SET replay_offset=?",
                (execution.checkpoint(self.source),),
            )
        self.assertEqual(self.execute(), 1)
        self.broker.submit.assert_called_once()

    def test_fatal_probe_is_attached_to_seen_minute_without_overwriting_attempt(self):
        self.prepare()

        def advance(_):
            if check.call_count == 1:
                self.now += paper_feed.MINUTE
                self.consume(self.bars[:4], follow=True)

        with (
            patch.object(paper_gateway, "Gateway") as gateway,
            patch.object(paper_gateway, "endpoint", return_value="local"),
            patch.object(paper_gateway, "clients", return_value=(1, 2)),
            patch.object(
                execution,
                "_inspect",
                side_effect=[Halt("disconnected"), Halt("open_orders")],
            ) as check,
            patch.object(execution.time, "sleep", side_effect=advance),
            patch.object(execution.time, "monotonic", side_effect=[0, 1, 2, 3, 64, 65]),
            self.assertRaisesRegex(Halt, "open_orders"),
        ):
            gateway.return_value.__enter__.return_value = self.broker
            execution._follow_paper(
                self.source,
                self.db,
                "test",
                self.limits,
                True,
                self.market,
                False,
                1,
                True,
                self.plan,
            )
        prior, current = report(self.root, 2, None)["frames"]
        self.assertEqual(
            (prior["order"], prior["attempt"], prior["probe"]),
            ("full", "checked", "open_orders"),
        )
        self.assertEqual(
            (current["attempt"], current["probe"]), ("unobserved", "unobserved")
        )
        self.assertTrue(
            any(
                r["code"] == "open_orders" and r["trace"] == prior["trace"]
                for r in self.records
            )
        )
        self.broker.submit.assert_called_once()

    def test_partial_startup_ledger_and_inconsistent_orders_are_read_only(self):
        self.prepare()
        with self.db:
            self.db.execute("DROP TABLE minute_attempts")

        def summary():
            item = report(self.root, 1, None)["frames"][0]
            self.assertEqual(
                (item["attempt"], item["probe"]), ("unobserved", "unobserved")
            )
            return item["order"]

        self.assertEqual(summary(), "none")
        t = execution.batch(self.source, execution.checkpoint(self.source))[0]
        with self.db:
            execution.journal(self.db, t, 0, Decimal("101"), "Filled", 2, 37)
        self.assertEqual(summary(), "full")
        for status, filled in [
            ("Filled", 0),
            ("Cancelled", 3),
            ("session_buy_budget", 2),
            ("pending", 1),
            ("unchanged", 0),
        ]:
            with self.db:
                self.db.execute(
                    "UPDATE executions SET status=?,filled=?", (status, filled)
                )
            self.assertEqual(summary(), "inconsistent_ledger")
        self.assertFalse(
            self.db.execute(
                "SELECT 1 FROM sqlite_schema WHERE name='minute_attempts'"
            ).fetchone()
        )

    def test_inconsistent_ledger_cannot_hide_prior_buy(self):
        self.prepare()
        old = execution.Target(
            1, "b" * 64, "OTHER.ARCA", str(self.now - 1), 1, "100", "1"
        )
        with self.db:
            execution.journal(self.db, old, 0, Decimal("100"), "Filled", 1, 38)
        for change, code in [
            ("created_ns='bad'", "ledger_clock"),
            ("created_ns=substr(created_ns,1,13)", "ledger_clock"),
            ("signal_ns='bad'", "ledger_clock"),
            ("status='session_buy_budget'", "inconsistent_ledger"),
            ("status='not_sent'", "inconsistent_ledger"),
            ("delta=0", "inconsistent_ledger"),
            ("filled=0", "inconsistent_ledger"),
        ]:
            self.db.execute("UPDATE executions SET " + change)
            with self.assertRaisesRegex(Halt, code):
                self.execute()
            self.assertIsNone(
                execution._buy_gate(
                    self.db,
                    self.limits,
                    Intent("ibkr", self.plan.instrument_id, 1, 0),
                    Decimal("101"),
                    None,
                )
            )
            self.db.rollback()
        self.broker.submit.assert_not_called()

    def test_approved_sleeve_total_cannot_be_replaced_by_portfolio_cap(self):
        self.prepare()
        for corrupt_decisions in (False, True):
            self.source.execute(
                "UPDATE minute_decisions SET target_shares='3' WHERE target_shares='2'"
            )
            self.source.execute("UPDATE execution_targets SET shares='3'")
            if corrupt_decisions:
                self.source.execute("UPDATE decisions SET target_shares='3'")
            with self.assertRaisesRegex(Halt, "inconsistent_minute"):
                execution.paper(
                    self.source,
                    self.db,
                    self.limits,
                    self.broker,
                    self.market,
                    intraday=True,
                    approved=self.plan,
                )
            self.source.rollback()
        self.broker.submit.assert_not_called()

    def test_inconsistent_or_under_authorized_minute_fails_closed(self):
        self.prepare()
        original = self.limits
        self.limits = replace(original, max_session_buys=None, max_session_buy_usd=None)
        with self.assertRaisesRegex(Halt, "minute_policy_required"):
            self.execute()
        with self.assertRaisesRegex(Halt, "invalid_limit"):
            replace(original, max_session_buys=None)
        self.limits = original
        for change in [
            "UPDATE execution_targets SET shares='1'",
            "UPDATE execution_targets SET available_ns=signal_ns",
            "DELETE FROM minute_decisions",
            "UPDATE trial_frames SET input_kind='ib_minutes'",
        ]:
            self.source.execute(change)
            with self.assertRaisesRegex(Halt, "inconsistent_minute"):
                self.execute()
            self.source.rollback()
        self.broker.submit.assert_not_called()
        self.assertEqual(self.execute(), 1)
        self.assertEqual(self.execute(), 0)
        self.broker.submit.assert_called_once()

    def test_daily_attempts_and_full_reserved_value_survive_cancel_and_restart(self):
        self.prepare()
        old = execution.Target(
            1, "b" * 64, "OTHER.ARCA", str(self.now - 1), 2, "100", "1"
        )
        with self.db:
            execution.journal(self.db, old, 0, Decimal("100"), "Cancelled", 0, 38)
        self.limits = replace(self.limits, max_session_buy_usd="402.01")
        self.assertEqual(self.execute(), 0)
        self.assertEqual(
            report(self.root, 1, None)["frames"][0]["order"], "session_buy_budget"
        )
        self.broker.submit.assert_not_called()
        buy = Intent("ibkr", self.plan.instrument_id, 0, 2)

        def gate(limits):
            return execution._buy_gate(
                self.db, limits, buy, Decimal("101.01"), Decimal(450)
            )

        self.assertIsNone(gate(replace(self.limits, max_session_buy_usd="402.02")))
        self.assertEqual(
            gate(replace(self.limits, max_session_buys=1)), "session_buy_count"
        )
        self.now = paper_feed.timestamp("2024-11-30T04:59:59Z")
        self.assertEqual(gate(self.limits), "session_buy_budget")
        self.now += 10**9
        self.assertIsNone(gate(self.limits))
