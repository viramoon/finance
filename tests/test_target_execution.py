"""Offline execution tests. No IB session or real account is used."""

from contextlib import closing
from dataclasses import replace
from datetime import datetime
from decimal import Decimal
from importlib.util import find_spec
import json
import os
from pathlib import Path
import queue
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import threading
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch

from fertile_finance.runtime import decision, execution, paper_gateway, targets
from fertile_finance.domain.strategy_evaluation import SmaCrossoverPlan
from fertile_finance.runtime.execution_checks import Halt
from fertile_finance.runtime.execution_layer import Book, Snapshot

ROOT = Path(__file__).resolve().parents[1]
SYMBOL = "SYN.XNYS"
PLAN = "a" * 64
ACCOUNT = "DU" + str(100 + 23)


def publish(path, **changes):
    source = "feed"
    row = dict(
        bid="9.98",
        ask="10.02",
        bid_size="12",
        ask_size="15",
        realtime=True,
        observed_ns=str(time.time_ns()),
    )
    row.update(changes)
    path.write_text(json.dumps(dict(source=source, quotes={SYMBOL: row})))
    return Snapshot(path, source)


def bar(index, price):
    stamp = str(100 + index)
    text = str(price)
    return (
        json.dumps(
            {
                "schema_version": "1.0",
                "channel": "bars.1d",
                "source": "replay",
                "product": "test",
                "instrument_id": SYMBOL,
                "asset_kind": "stock",
                "venue": "XNYS",
                "exchange_ts": stamp,
                "receive_ts": stamp,
                "first_available_ts": stamp,
                "epoch": "1",
                "seq": str(index + 1),
                "cursor": str(index + 1),
                "revision": "0",
                "license": "synthetic",
                "kind": "bar_closed",
                "payload": {
                    "open_ts": str(99 + index),
                    "open": text,
                    "close": text,
                    "low": text,
                    "high": text,
                    "volume": "10",
                },
            }
        )
        + "\n"
    )


class ExecutionTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.source = self.enterContext(closing(sqlite3.connect(":memory:")))
        self.db = self.enterContext(closing(sqlite3.connect(":memory:")))
        self.source.execute(
            "CREATE TABLE decision_checkpoint(id INTEGER PRIMARY KEY, replay_offset INTEGER)"
        )
        self.source.execute("INSERT INTO decision_checkpoint VALUES (1,1)")
        targets.initialize(self.source)
        execution.initialize(self.db)
        self.policy = execution.Limits(PLAN, {SYMBOL: 37}, 50, "1000", 100, 60)
        self.broker = Mock()
        self.broker.positions.return_value = {37: Decimal("2")}
        self.market = Mock()
        self.market.book.return_value = Book(Decimal("9.99"), Decimal("10.01"), Mock())
        self.broker.tick_size.return_value = Decimal("0.01")
        self.broker.submit.side_effect = self.submit

    def submit(self, ref, cid, delta, limit, previous, reserve):
        reserve()
        self.assertFalse(self.db.in_transaction)
        self.assertEqual(
            self.db.execute(
                "SELECT status FROM executions WHERE ref=?", (ref,)
            ).fetchone(),
            ("pending",),
        )
        return "Filled", abs(delta)

    def add(
        self, shares=5, offset=1, price: str | None = "10.00", age=0, symbol=SYMBOL
    ):
        self.source.execute("UPDATE decision_checkpoint SET replay_offset=?", (offset,))
        self.source.execute(
            "INSERT INTO execution_targets VALUES (?,?,?,?,?,?,?)",
            (
                offset,
                PLAN,
                symbol,
                str(time.time_ns() - age * 10**9),
                shares,
                price,
                str(time.time_ns()),
            ),
        )

    def execute(self, broker=None):
        return execution.paper(
            self.source, self.db, self.policy, broker or self.broker, self.market
        )

    def cli(self, *args, **env):
        return subprocess.run(
            [ROOT / "scripts/finance-execute", *args],
            text=True,
            capture_output=True,
            env={
                "PATH": os.environ["PATH"],
                "FINANCE_PYTHON": sys.executable,
                "FERTILE_DATA_ROOT": str(self.root),
                **env,
            },
        )

    def test_default_cli_reads_committed_sma_and_restarts_without_replay(self):
        replay = self.root / "bars"
        replay.write_text("".join(bar(i, p) for i, p in enumerate([10, 11, 12, 13, 8])))
        plan = SmaCrossoverPlan(SYMBOL, 2, 3, 4)
        path = self.root / decision.STATE_DIRECTORY / decision.DATABASE_NAME
        for _ in range(2):
            decision._consume(plan, replay, path, follow=False, stopped=lambda: False)
        result = self.cli(IB_ACCOUNT_MODE="live")
        self.assertEqual(result.returncode, 0, result.stderr)
        self.assertEqual(json.loads(result.stdout)["orders"], 2)
        self.assertEqual(json.loads(self.cli().stdout)["orders"], 0)
        with closing(sqlite3.connect(path.parent / "simulate.sqlite3")) as db:
            self.assertEqual(
                db.execute(
                    "SELECT delta,price FROM executions ORDER BY replay_offset"
                ).fetchall(),
                [(4, "12"), (0, None), (-4, "8")],
            )
        self.assertFalse(list(path.parent.glob("paper-*")))

    def test_committed_frames_include_warm_up_and_survive_restart(self):
        replay = self.root / "paper-bars"
        path = self.root / decision.STATE_DIRECTORY / decision.DATABASE_NAME
        instrument = "TEST.ARCA"
        plan = SmaCrossoverPlan(instrument, 2, 3, 10)
        self.assertEqual(
            plan.content_sha256,
            "ddddb871160271bfa71486dbb68f13d13569b40057bf0d020bfe067f9cc7be8b",
        )
        decoded = SmaCrossoverPlan.from_json(json.dumps(plan.as_dict()))
        self.assertEqual(decoded, plan)
        legacy = SmaCrossoverPlan(SYMBOL, 2, 3, 10)
        with self.assertRaises(ValueError):
            SmaCrossoverPlan.from_json(
                json.dumps(
                    {**plan.as_dict(), "plan_version": legacy.as_dict()["plan_version"]}
                )
            )
        replay.write_text(
            "".join(
                bar(i, p).replace(SYMBOL, instrument).replace("XNYS", "ARCA")
                for i, p in enumerate([10, 11, 12, 13, 8])
            )
        )
        for _ in range(2):
            decision._consume(plan, replay, path, follow=False, stopped=lambda: False)
        with closing(sqlite3.connect(path)) as db:
            self.assertEqual(
                db.execute(
                    "SELECT event_ns,targets FROM trial_frames ORDER BY replay_offset"
                ).fetchall(),
                [("100", 0), ("101", 0), ("102", 1), ("103", 1), ("104", 1)],
            )
            self.assertEqual(
                db.execute(
                    "SELECT state,following,plan_sha256 FROM trial_heartbeat"
                ).fetchone(),
                ("finished", 0, plan.content_sha256),
            )
            db.execute(
                "CREATE TRIGGER fail_evidence BEFORE INSERT ON trial_frames BEGIN SELECT RAISE(ABORT, 'stop'); END"
            )
            committed = replay.stat().st_size
            with replay.open("a") as stream:
                stream.write(
                    bar(5, 9).replace(SYMBOL, instrument).replace("XNYS", "ARCA")
                )
            with self.assertRaises(sqlite3.IntegrityError):
                decision._consume(
                    plan, replay, path, follow=False, stopped=lambda: False
                )
            self.assertEqual(
                db.execute("SELECT replay_offset FROM decision_checkpoint").fetchone(),
                (committed,),
            )
            self.assertEqual(
                db.execute("SELECT count(*) FROM execution_targets").fetchone(), (3,)
            )

    def test_target_insert_failure_rolls_back_checkpoint_and_decision(self):
        replay = self.root / "bars"
        replay.write_text("".join(bar(i, p) for i, p in enumerate([10, 11, 12])))
        path = self.root / decision.STATE_DIRECTORY / decision.DATABASE_NAME
        plan = SmaCrossoverPlan(SYMBOL, 2, 3, 4)
        path.parent.mkdir(parents=True)
        with closing(sqlite3.connect(path)) as db:
            targets.initialize(db)
            db.execute(
                "CREATE TRIGGER reject BEFORE INSERT ON execution_targets BEGIN SELECT RAISE(ABORT,'stop'); END"
            )
            with self.assertRaises(sqlite3.IntegrityError):
                decision._consume(
                    plan, replay, path, follow=False, stopped=lambda: False
                )
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM decisions").fetchone(), (0,)
            )
            self.assertEqual(
                db.execute("SELECT replay_offset FROM decision_checkpoint").fetchone(),
                (len(bar(0, 10) + bar(1, 11)),),
            )

    def test_bundle_nets_recipes_including_explicit_zero(self):
        frame = SimpleNamespace(
            ts_event=10,
            bars={
                SYMBOL: SimpleNamespace(
                    close=SimpleNamespace(as_decimal=lambda: Decimal("10.005"))
                )
            },
        )
        signal = SimpleNamespace(targets={(SYMBOL, "a"): 4, (SYMBOL, "b"): -4})
        targets.record(self.source, 1, PLAN, frame, signal)
        self.assertEqual(
            execution.batch(self.source, 1),
            [execution.Target(1, PLAN, SYMBOL, "10", 0, "10.005", "10")],
        )

    def test_external_market_rejects_untrusted_stale_and_changed_books(self):
        path = self.root / "bbo"
        for changes in (
            dict(bid="0"),
            dict(bid="11"),
            dict(realtime=False),
            dict(ask_size="0"),
            dict(ask=10),
            dict(observed_ns="1"),
            dict(observed_ns=str(time.time_ns() + 10**10)),
        ):
            with self.subTest(changes=changes), self.assertRaises(Halt):
                publish(path, **changes).book(SYMBOL)
        market = publish(path)
        book = market.book(SYMBOL)
        publish(path, ask="10.03")
        with self.assertRaisesRegex(Halt, "quote_changed"):
            book.verify()
        with self.assertRaisesRegex(Halt, "wrong_quote_source"):
            Snapshot(path, "other").book(SYMBOL)
        with self.assertRaisesRegex(Halt, "invalid_snapshot"):
            market.book("OTHER.XNYS")

    def test_snapshot_simulations_are_separate_by_venue_and_do_not_replay_history(self):
        self.add(12, 1)
        self.add(3, 2)
        self.source.commit()
        folder = self.root / decision.STATE_DIRECTORY
        folder.mkdir(parents=True)
        with closing(sqlite3.connect(folder / decision.DATABASE_NAME)) as source:
            self.source.backup(source)
        path = self.root / "bbo"
        for venue, ask, orders in (
            ("first", "10.02", 1),
            ("second", "10.03", 1),
            ("first", "10.04", 0),
        ):
            publish(path, ask=ask)
            result = self.cli(
                "--venue", venue, "--quote-file", str(path), "--quote-source", "feed"
            )
            self.assertEqual(result.returncode, 0, result.stderr)
            self.assertEqual(json.loads(result.stdout)["orders"], orders)
        for venue, price in (("first", "10.02"), ("second", "10.03")):
            with closing(
                sqlite3.connect(folder / f"simulate-venue-{venue}-book.sqlite3")
            ) as ledger:
                self.assertEqual(
                    ledger.execute(
                        "SELECT previous,delta,price FROM executions"
                    ).fetchall(),
                    [(0, 3, price)],
                )
        self.assertFalse((folder / "simulate.sqlite3").exists())

    def test_external_quote_cannot_skip_tick_or_final_verification(self):
        self.add()
        path = self.root / "bbo"
        market = publish(path)
        self.broker.tick_size.return_value = Decimal("0.05")
        with self.assertRaisesRegex(Halt, "invalid_increment"):
            execution.paper(self.source, self.db, self.policy, self.broker, market)
        self.broker.submit.assert_not_called()
        self.broker.tick_size.return_value = Decimal("0.01")

        def moved(*args):
            publish(path, ask="10.03")
            args[-1]()

        self.broker.submit.side_effect = moved
        with self.assertRaisesRegex(Halt, "quote_changed"):
            execution.paper(self.source, self.db, self.policy, self.broker, market)
        self.assertEqual(
            self.db.execute("SELECT count(*) FROM executions").fetchone(), (0,)
        )
        self.broker.quote.assert_not_called()

    def test_external_simulation_rolls_back_if_a_new_frame_arrives(self):
        self.add(symbol="ALT.XNYS")
        self.add()

        def advance():
            if self.market.book.call_count == 2:
                self.add(offset=2)

        self.market.book.return_value.verify.side_effect = advance
        with self.assertRaisesRegex(Halt, "superseded"):
            execution.simulate(self.source, self.db, self.market)
        self.assertEqual(
            self.db.execute("SELECT COUNT(*) FROM executions").fetchone(), (0,)
        )
        self.assertEqual(execution.simulate(self.source, self.db, self.market), 1)

    def test_catching_up_releases_decision_read_lock_between_frames(self):
        for offset in range(1, 4):
            self.add(shares=offset, offset=offset)
        self.source.commit()
        path = self.root / "source"
        with (
            closing(sqlite3.connect(path)) as source,
            closing(sqlite3.connect(path, timeout=0)) as writer,
        ):
            self.source.backup(source)
            route = execution.route

            def publish_next(*args):
                with writer:
                    writer.execute("UPDATE decision_checkpoint SET replay_offset=4")
                    writer.execute(
                        "INSERT OR IGNORE INTO execution_targets VALUES (?,?,?,?,?,?,?)",
                        (4, PLAN, SYMBOL, "4", "4", "10", "4"),
                    )
                route(*args)

            with patch.object(execution, "route", publish_next):
                self.assertEqual(execution.simulate(source, self.db), 3)
            self.assertEqual(execution.simulate(source, self.db), 1)
            self.assertEqual(execution.simulate(source, self.db), 0)
        self.assertEqual(
            self.db.execute(
                "SELECT previous,delta FROM executions ORDER BY replay_offset"
            ).fetchall(),
            [(0, 1), (1, 1), (2, 1), (3, 1)],
        )

    def test_local_ledger_keeps_commits_durable_while_readers_hold_a_snapshot(self):
        path = self.root / "ledger"
        self.add(shares=2, offset=1)
        with closing(sqlite3.connect(path, timeout=0)) as db:
            execution.initialize(db)
            self.assertEqual(db.execute("PRAGMA synchronous").fetchone(), (2,))
            self.assertEqual(execution.simulate(self.source, db), 1)
            with closing(sqlite3.connect(path)) as reader:
                reader.execute("BEGIN")
                query = "SELECT target FROM executions ORDER BY replay_offset"
                self.assertEqual(reader.execute(query).fetchall(), [(2,)])
                self.add(shares=6, offset=2)
                self.assertEqual(execution.simulate(self.source, db), 1)
                self.assertEqual(reader.execute(query).fetchall(), [(2,)])
                reader.rollback()
                with closing(sqlite3.connect(":memory:")) as copy:
                    reader.backup(copy)
                    self.assertEqual(copy.execute(query).fetchall(), [(2,), (6,)])
        with closing(sqlite3.connect(path)) as restarted:
            execution.initialize(restarted)
            self.assertEqual(execution.simulate(self.source, restarted), 0)
            self.assertEqual(restarted.execute(query).fetchall(), [(2,), (6,)])

    def test_pending_survives_process_exit_without_close(self):
        path = self.root / "ledger"
        self.add()
        (target,) = execution.batch(self.source, 1)
        subprocess.run(
            [
                sys.executable,
                "-B",
                "-c",
                """
import os, sqlite3, sys
from decimal import Decimal
from fertile_finance.runtime import execution
db = sqlite3.connect(sys.argv[1])
execution.initialize(db)
t = execution.Target(1, sys.argv[2], sys.argv[3], sys.argv[4], 5, "10", sys.argv[4])
with db:
    execution.journal(db, t, 2, Decimal("10.01"), "pending", None, 37)
os._exit(0)
""",
                str(path),
                PLAN,
                SYMBOL,
                target.stamp,
            ],
            env={"PYTHONPATH": str(ROOT / "python")},
            check=True,
        )
        self.broker.reconcile.side_effect = Halt("order_unconfirmed")
        with closing(sqlite3.connect(path)) as restarted:
            execution.initialize(restarted)
            with self.assertRaisesRegex(Halt, "order_unconfirmed"):
                execution.paper(
                    self.source, restarted, self.policy, self.broker, self.market
                )
            self.assertEqual(
                restarted.execute("PRAGMA quick_check").fetchall(), [("ok",)]
            )
        self.broker.reconcile.assert_called_once_with(target.key(), 37, 3)
        self.broker.submit.assert_not_called()

    def test_history_crosses_query_pages_without_splitting_frame_commits(self):
        self.add(offset=1)
        for i in range(600):
            self.add(shares=2, offset=2, symbol=f"S{i:03d}.XNYS")
        self.add(shares=4, offset=2, price=None)
        self.add(shares=3, offset=3)
        with self.assertRaisesRegex(Halt, "invalid_price"):
            execution.simulate(self.source, self.db)
        self.assertEqual(
            self.db.execute("SELECT replay_offset FROM executions").fetchall(), [(1,)]
        )
        self.source.execute(
            "UPDATE execution_targets SET reference='10' WHERE reference IS NULL"
        )
        self.assertEqual(execution.simulate(self.source, self.db), 602)
        self.assertEqual(execution.simulate(self.source, self.db), 0)
        self.assertEqual(
            self.db.execute(
                "SELECT previous,delta FROM executions WHERE instrument=? ORDER BY replay_offset",
                (SYMBOL,),
            ).fetchall(),
            [(0, 5), (5, -1), (4, -1)],
        )

    def test_history_queries_are_bounded_by_pages_and_active_instruments(self):
        for i in range(1, 1001):
            self.add(shares=i, offset=i)
        reads = []

        def trace(sql):
            if sql.lstrip().upper().startswith("SELECT"):
                reads.append(sql)

        self.source.set_trace_callback(trace)
        self.db.set_trace_callback(trace)
        self.assertEqual(execution.simulate(self.source, self.db), 1000)
        self.assertLess(len(reads), 20)

    def test_paper_rejects_older_unseen_target_after_decision_restore(self):
        self.add(shares=4, offset=1)
        self.add(shares=5, offset=2)
        self.assertEqual(self.execute(), 1)
        self.source.execute("UPDATE decision_checkpoint SET replay_offset=1")
        with self.assertRaisesRegex(Halt, "checkpoint_regressed"):
            self.execute()
        self.broker.submit.assert_called_once()

    def test_unchanged_paper_target_must_still_be_current(self):
        self.add(shares=2)

        def positions():
            self.add(shares=3, offset=2)
            return {37: 2}

        self.broker.positions.side_effect = positions
        with self.assertRaisesRegex(Halt, "superseded"):
            self.execute()
        self.assertEqual(
            self.db.execute("SELECT COUNT(*) FROM executions").fetchone(), (0,)
        )
        self.broker.submit.assert_not_called()

    def test_advancing_checkpoint_during_connection_still_reconciles_pending(self):
        self.add()
        (pending,) = execution.batch(self.source, 1)
        with self.db:
            execution.journal(
                self.db, pending, 2, Decimal("10.01"), "pending", None, 37
            )
        self.broker.reconcile.return_value = ("Filled", 3)
        self.add(shares=6, offset=2)
        with self.assertRaisesRegex(Halt, "superseded"):
            execution.paper(
                self.source,
                self.db,
                self.policy,
                self.broker,
                self.market,
                expected_offset=1,
            )
        self.assertEqual(
            self.db.execute("SELECT status,filled FROM executions").fetchall(),
            [("Filled", 3)],
        )
        self.broker.submit.assert_not_called()
        self.market.book.assert_not_called()

    def test_simulation_preserves_plan_binding_across_pages_and_restart(self):
        for i in range(1, 300):
            self.add(shares=i, offset=i)
        self.source.execute(
            "UPDATE execution_targets SET plan_sha256=? WHERE replay_offset=299",
            ("b" * 64,),
        )
        for _ in range(2):
            with self.assertRaisesRegex(Halt, "plan_changed"):
                execution.simulate(self.source, self.db)
            self.assertEqual(
                self.db.execute("SELECT count(*) FROM executions").fetchone(), (298,)
            )

    def test_large_decisions_remain_exact_even_when_execution_refuses_them(self):
        price = "1234567890123456789012345678"
        self.assertEqual(execution.money(price), Decimal(price))
        frame = SimpleNamespace(
            ts_event=time.time_ns(),
            bars={
                SYMBOL: SimpleNamespace(
                    close=SimpleNamespace(as_decimal=lambda: Decimal(price))
                )
            },
        )
        signal = SimpleNamespace(targets={(SYMBOL, "a"): 2**63, (SYMBOL, "b"): 1})
        targets.record(self.source, 1, PLAN, frame, signal)
        (target,) = execution.batch(self.source, 1)
        self.assertEqual(target.shares, 2**63 + 1)
        self.assertEqual(target.reference, price)
        with self.assertRaisesRegex(Halt, "unsupported_quantity"):
            execution.simulate(self.source, self.db)
        with self.assertRaisesRegex(Halt, "position_limit"):
            self.execute()
        self.broker.submit.assert_not_called()

    def test_paper_applies_only_latest_delta_once_and_keeps_an_independent_book(self):
        self.add(20)
        self.add(5, 2)
        self.assertEqual(self.execute(), 1)
        self.assertEqual(self.execute(), 0)
        self.broker.submit.assert_called_once()
        self.assertEqual(
            self.db.execute(
                "SELECT delta,price,status,filled FROM executions"
            ).fetchone(),
            (3, "10.01", "Filled", 3),
        )
        self.add(0, 3)
        self.assertEqual(self.execute(), 1)
        self.assertEqual(
            self.db.execute(
                "SELECT delta,price FROM executions WHERE replay_offset=3"
            ).fetchone(),
            (-2, "9.99"),
        )

    def test_unavailable_input_cannot_trigger_an_order(self):
        self.add()
        self.source.execute(
            "UPDATE execution_targets SET available_ns=?",
            (str(time.time_ns() + 10**12),),
        )
        with self.assertRaisesRegex(Halt, "signal_unavailable"):
            self.execute()
        self.broker.submit.assert_not_called()

    def test_pending_timeout_never_retries_even_if_newer_signal_arrives(self):
        self.add()

        def lost(*args):
            args[-1]()
            raise TimeoutError

        self.broker.submit.side_effect = lost
        with self.assertRaises(TimeoutError):
            self.execute()
        self.broker.reconcile.side_effect = Halt("order_unconfirmed")
        self.add(6, 2)
        with self.assertRaisesRegex(Halt, "order_unconfirmed"):
            self.execute()
        self.broker.submit.assert_called_once()
        self.broker.reconcile.side_effect = None
        self.broker.reconcile.return_value = ("Filled", 3)
        self.broker.positions.return_value = {37: 5}
        self.broker.submit.side_effect = self.submit
        self.assertEqual(self.execute(), 1)
        self.assertEqual(self.broker.submit.call_args.args[2], 1)

    def test_reconciliation_does_not_need_market_access(self):
        self.add()
        t = execution.batch(self.source, 1)[0]
        with self.db:
            execution.journal(self.db, t, 2, Decimal("10.01"), "pending", None, 37)
        self.broker.reconcile.return_value = ("Filled", 3)
        self.market.book.side_effect = Halt("unavailable")
        self.assertEqual(self.execute(), 0)
        self.broker.reconcile.assert_called_once_with(t.key(), 37, 3)
        self.market.book.assert_not_called()
        self.broker.submit.assert_not_called()

    def test_partial_cancel_and_missing_response_do_not_resend(self):
        self.add()

        def partial(*args):
            args[-1]()
            return "Cancelled", 1

        self.broker.submit.side_effect = partial
        with self.assertRaisesRegex(Halt, "incomplete_fill"):
            self.execute()
        self.assertEqual(self.execute(), 0)
        self.broker.submit.assert_called_once()
        self.assertEqual(
            self.db.execute("SELECT filled FROM executions").fetchone(), (1,)
        )

    def _rotation(self, offset=1, *, stamp=None, other_reduction=False):
        self.policy = replace(
            self.policy, contracts={SYMBOL: 37, "BUY.XNYS": 38, "CUT.XNYS": 39}
        )
        self.broker.positions.return_value = {37: 10}
        self.add(0, offset=offset)
        self.add(10, offset=offset, symbol="BUY.XNYS")
        if other_reduction:
            self.broker.positions.return_value[39] = 6
            self.add(2, offset=offset, symbol="CUT.XNYS")
        if stamp is None:
            stamp = str(time.time_ns() - 1_000_000)
        self.source.execute(
            "UPDATE execution_targets SET signal_ns=?, available_ns=? WHERE replay_offset=?",
            (stamp, stamp, offset),
        )
        return next(
            t for t in execution.batch(self.source, offset) if t.symbol == SYMBOL
        )

    def _stop_rotation(self, status, filled, *, other_reduction=False):
        sale = self._rotation(other_reduction=other_reduction)

        def submit(ref, cid, delta, limit, previous, reserve):
            self.assertEqual((ref, cid, delta), (sale.key(), 37, -10))
            reservation = reserve()
            if status == "not_sent":
                reservation.abort()
                raise Halt("position_changed")
            if status == "pending":
                raise TimeoutError
            return status, filled

        self.broker.submit.side_effect = submit
        if status == "pending":
            with self.assertRaises(TimeoutError):
                self.execute()
        else:
            reason = "position_changed" if status == "not_sent" else "incomplete_fill"
            with self.assertRaisesRegex(Halt, reason):
                self.execute()
        self.broker.submit.assert_called_once()
        self.broker.submit.side_effect = self.submit
        self.broker.positions.return_value = {37: 10 - (filled or 0)}
        self.broker.reset_mock()
        self.market.reset_mock()
        return sale

    def _assert_rotation_blocked(self, status, filled):
        for _ in range(2):
            with self.assertRaisesRegex(Halt, "incomplete_reduction"):
                self.execute()
        self.broker.prepare.assert_not_called()
        self.market.book.assert_not_called()
        self.broker.submit.assert_not_called()
        self.assertEqual(
            self.db.execute(
                "SELECT instrument,status,filled FROM executions"
            ).fetchall(),
            [(SYMBOL, status, filled)],
        )

    def test_cancelled_reduction_blocks_increase_on_restart(self):
        self._stop_rotation("Cancelled", 0)
        self._assert_rotation_blocked("Cancelled", 0)

    def test_partial_reduction_blocks_increase_on_restart(self):
        self._stop_rotation("ApiCancelled", 3)
        self._assert_rotation_blocked("ApiCancelled", 3)

    def test_unsent_reduction_blocks_increase_on_restart(self):
        self._stop_rotation("not_sent", 0)
        self._assert_rotation_blocked("not_sent", 0)

    def test_pending_reduction_reconciles_before_blocking_increase(self):
        sale = self._stop_rotation("pending", None)
        self.broker.reconcile.side_effect = Halt("order_unconfirmed")
        with self.assertRaisesRegex(Halt, "order_unconfirmed"):
            self.execute()
        self.broker.reconcile.assert_called_once_with(sale.key(), 37, -10)
        self.broker.positions.assert_not_called()
        self.broker.reconcile.side_effect = None
        self.broker.reconcile.return_value = ("Cancelled", 0)
        with self.assertRaisesRegex(Halt, "incomplete_fill"):
            self.execute()
        self._assert_rotation_blocked("Cancelled", 0)
        self.assertEqual(self.broker.reconcile.call_count, 2)

    def test_incomplete_reduction_matches_same_signal_at_different_offset(self):
        sale = self._rotation(offset=2)
        with self.db:
            execution.journal(
                self.db,
                replace(sale, offset=1),
                10,
                Decimal("9.99"),
                "Cancelled",
                0,
                37,
            )
        self._assert_rotation_blocked("Cancelled", 0)

    def test_incomplete_reduction_allows_other_reductions_only(self):
        self._stop_rotation("Cancelled", 0, other_reduction=True)
        self.broker.positions.return_value = {37: 10, 39: 6}
        for _ in range(2):
            with self.assertRaisesRegex(Halt, "incomplete_reduction"):
                self.execute()
        self.broker.prepare.assert_called_once_with("CUT.XNYS", 39)
        self.market.book.assert_called_once_with("CUT.XNYS")
        self.broker.submit.assert_called_once()
        self.assertEqual(self.broker.submit.call_args.args[2], -4)

    def test_reconciled_full_reduction_allows_remaining_increase_once(self):
        self._stop_rotation("pending", None)
        self.broker.reconcile.return_value = ("Filled", 10)
        self.broker.positions.return_value = {}
        self.assertEqual(self.execute(), 1)
        self.assertEqual(self.execute(), 0)
        self.broker.submit.assert_called_once()
        self.assertEqual(self.broker.submit.call_args.args[1:3], (38, 10))

    def test_cancel_after_full_reduction_allows_increase(self):
        self._stop_rotation("pending", None)
        self.broker.reconcile.return_value = ("Cancelled", 10)
        self.broker.positions.return_value = {}
        self.assertEqual(self.execute(), 1)
        self.assertEqual(self.execute(), 0)
        self.broker.submit.assert_called_once()
        self.assertEqual(self.broker.submit.call_args.args[1:3], (38, 10))

    def test_new_signal_after_partial_reduction_uses_current_holdings(self):
        sale = self._stop_rotation("Cancelled", 3)
        replacement = self._rotation(offset=2, stamp=str(int(sale.stamp) + 1))
        self.assertNotEqual(sale.key(), replacement.key())
        self.broker.positions.return_value = {37: 7}
        self.assertEqual(self.execute(), 2)
        self.assertEqual(self.execute(), 0)
        self.assertEqual(
            [call.args[1:3] for call in self.broker.submit.call_args_list],
            [(37, -7), (38, 10)],
        )

    def test_invalid_inputs_stop_before_order(self):
        for shares, price, age, symbol in [
            (-1, "10", 0, SYMBOL),
            (51, "10", 0, SYMBOL),
            (5, None, 0, SYMBOL),
            (5, "0", 0, SYMBOL),
            (5, "10", -5, SYMBOL),
            (5, "10", 61, SYMBOL),
            (5, "10", 0, "ALT.XNYS"),
        ]:
            with (
                self.subTest(shares=shares, price=price, age=age, symbol=symbol),
                self.assertRaises(Halt),
            ):
                self.source.execute("DELETE FROM execution_targets")
                self.add(shares=shares, price=price, age=age, symbol=symbol)
                self.execute()
        self.broker.submit.assert_not_called()

    def test_limits_and_bad_quotes(self):
        self.add()
        for limits in (
            replace(self.policy, plan_sha256="b" * 64),
            replace(self.policy, max_order_usd="30.02"),
        ):
            with self.assertRaises(Halt):
                execution.paper(self.source, self.db, limits, self.broker, self.market)
        for quote in [
            ("10", "9", "0.01"),
            ("10", "10.50", "0.01"),
            ("10", "10.011", "0.01"),
            ("9.40", "9.41", "0.01"),
        ]:
            bid, ask, tick = map(Decimal, quote)
            self.market.book.return_value = Book(bid, ask, Mock())
            self.broker.tick_size.return_value = tick
            with self.assertRaises(Halt):
                self.execute()
        self.broker.submit.assert_not_called()

    def test_changed_checkpoint_and_open_orders_block(self):
        self.add()
        self.broker.check_open_orders.side_effect = Halt("open_orders")
        with self.assertRaises(Halt):
            self.execute()
        self.broker.check_open_orders.side_effect = None

        def newer(*args):
            self.add(4, 2)
            return self.market.book.return_value

        self.market.book.side_effect = newer
        with self.assertRaisesRegex(Halt, "superseded"):
            self.execute()
        self.assertEqual(
            self.db.execute("SELECT count(*) FROM executions").fetchone(), (0,)
        )

    def test_live_account_and_port_are_rejected_before_connect(self):
        for args, env in [
            (["--mode", "live"], {}),
            (["--mode", "paper"], {}),
            (
                ["--mode", "paper", "--policy", "x"],
                {"IB_ALLOWED_ACCOUNT": ACCOUNT, "IB_ACCOUNT_MODE": "live"},
            ),
            (
                ["--mode", "paper", "--policy", "x"],
                {"IB_ALLOWED_ACCOUNT": ACCOUNT[1:], "IB_ACCOUNT_MODE": "paper"},
            ),
            (
                ["--mode", "paper", "--policy", "x"],
                {
                    "IB_ALLOWED_ACCOUNT": ACCOUNT,
                    "IB_ACCOUNT_MODE": "paper",
                    "IB_GATEWAY_ADDRESS": "127.0.0.1:4001",
                },
            ),
        ]:
            result = self.cli(*args, **env)
            self.assertNotEqual(result.returncode, 0)
            self.assertNotIn(ACCOUNT, result.stderr)
            self.assertNotIn("execution_unavailable", result.stderr)

    def test_reservation_rechecks_before_returning_to_any_adapter(self):
        self.add()
        self.market.book.return_value.verify.side_effect = [None, Halt("quote_changed")]
        with self.assertRaisesRegex(Halt, "quote_changed"):
            self.execute()
        self.assertEqual(
            self.db.execute("SELECT status,filled FROM executions").fetchall(),
            [("not_sent", 0)],
        )
        self.assertEqual(self.execute(), 0)
        self.broker.reconcile.assert_not_called()
        self.broker.submit.assert_called_once()


@unittest.skipUnless(find_spec("ibapi"), "requires the dedicated paper SDK environment")
class PaperAdapterTests(unittest.TestCase):
    def setUp(self):
        self.enterContext(
            patch.dict(
                os.environ,
                {"IB_ALLOWED_ACCOUNT": ACCOUNT, "IB_ACCOUNT_MODE": "paper"},
                clear=True,
            )
        )
        wrapper, client, contract, order = paper_gateway._native()
        self.messages = []
        self.session = ACCOUNT
        self.kind = 1
        self.clock = self.enterContext(patch.object(paper_gateway, "datetime"))
        self.clock.now.return_value = datetime(2025, 11, 28, 10, 30)
        self.size = Decimal(20)
        self.completed = []
        self.open = False
        self.con_id = 37
        self.trade = Mock()
        fixture = self

        class OfflineClient(client):
            def connect(self, host, port, client_id):
                self.closed = threading.Event()
                fixture.trade.connect(host, port, client_id)
                self.wrapper.managedAccounts(fixture.session)
                self.wrapper.nextValidId(4)

            def run(self):
                self.closed.wait(15)

            def isConnected(self):
                return not self.closed.is_set()

            def disconnect(self):
                self.closed.set()

            def reqPositions(self):
                self.wrapper.position(
                    ACCOUNT, SimpleNamespace(conId=37), Decimal("2"), 0
                )
                self.wrapper.positionEnd()

            def reqAllOpenOrders(self):
                if fixture.open:
                    self.wrapper.openOrder(8, None, None, None)
                self.wrapper.openOrderEnd()

            def reqExecutions(self, req, query):
                self.wrapper.execDetailsEnd(req)

            def reqCompletedOrders(self, api_only):
                for record in fixture.completed:
                    self.wrapper.completedOrder(*record)
                self.wrapper.completedOrdersEnd()

            def reqContractDetails(self, req, query):
                query.secType = "STK"
                query.conId = fixture.con_id
                query.symbol = "SYN"
                query.currency = "USD"
                query.primaryExchange = "NYSE"
                self.wrapper.contractDetails(
                    req,
                    SimpleNamespace(
                        contract=query,
                        timeZoneId="US/Eastern",
                        liquidHours="20251127:CLOSED;20251128:0930-20251128:1300",
                        validExchanges="SMART,NYSE",
                        marketRuleIds="26,10",
                    ),
                )
                self.wrapper.contractDetailsEnd(req)

            def reqMarketRule(self, rule):
                self.wrapper.marketRule(
                    rule, [SimpleNamespace(lowEdge=0, increment=Decimal("0.01"))]
                )

            def reqMarketDataType(self, kind):
                fixture.trade.market_data(kind)

            def reqMktData(self, request, *args):
                self.wrapper.marketDataType(request, fixture.kind)
                for tick, price in ((1, 9.99), (2, 10.01)):
                    self.wrapper.tickPrice(request, tick, price, None)
                    self.wrapper.tickSize(request, 0 if tick == 1 else 3, fixture.size)

            def cancelMktData(self, request):
                fixture.trade.cancel_data(request)

            def useProtoBuf(self, msg):
                return True

            def placeOrderProtoBuf(self, msg):
                fixture.messages.append(msg)
                self.wrapper.orderStatus(
                    msg.orderId, "Filled", Decimal(3), Decimal(0), 0, 0, 0, 0, 93, "", 0
                )

        self.enterContext(
            patch.object(
                paper_gateway,
                "_native",
                return_value=(wrapper, OfflineClient, contract, order),
            )
        )

    def _policy_file(self, root):
        policy = root / "private.json"
        policy.write_text(
            json.dumps(vars(execution.Limits(PLAN, {SYMBOL: 37}, 50, "1000", 100, 60)))
        )
        policy.chmod(0o600)
        return policy

    def test_early_decoder_exits_and_reconnect_failures(self):
        decoder = paper_gateway.import_module("ibapi.decoder")
        position = decoder.PositionProto(account=ACCOUNT, position="5")
        position.contract.symbol = "ONE"
        order = decoder.OpenOrderProto(orderId=5)
        order.contract.conId = 37
        order.order.account = ACCOUNT
        for message, callback, failure in [
            (position, "processPositionMsgProtoBuf", "invalid_position"),
            (decoder.PositionProto(), "processPositionMsgProtoBuf", "invalid_position"),
            (order, "processOpenOrderMsgProtoBuf", "invalid_open_order"),
            (
                decoder.NextValidIdProto(),
                "processNextValidIdMsgProtoBuf",
                "invalid_order_id",
            ),
        ]:
            with self.subTest(failure), paper_gateway.Gateway(ACCOUNT) as gw:
                parser = decoder.Decoder(gw.client.wrapper, 219)
                getattr(parser, callback)(message.SerializeToString())
                self.assertEqual(gw.failure, failure)
        for code, expected in [
            (502, "gateway_unavailable"),
            (504, "disconnected"),
            (326, "client_id_in_use"),
        ]:
            with self.subTest(code), paper_gateway.Gateway(ACCOUNT) as gw:
                gw.client.wrapper.error(-1, 0, code, "do not log this")
                self.assertEqual(gw.failure, expected)
        self.assertFalse(self.messages)

    def test_parent_symlink_is_not_an_approved_policy(self):
        root = Path(self.enterContext(TemporaryDirectory()))
        policy = self._policy_file(root)
        (root / "link").symlink_to(root, target_is_directory=True)
        with self.assertRaisesRegex(Halt, "unsafe_policy"):
            execution.preflight(root, root / "link" / policy.name, None)
        self.trade.connect.assert_not_called()

    def test_pinned_decoder_pending_missing_permanent_id_then_real_fill(self):
        decoder = paper_gateway.import_module("ibapi.decoder")
        with paper_gateway.Gateway(ACCOUNT) as gw:
            parser = decoder.Decoder(gw.client.wrapper, 219)

            def respond(msg):
                pending = decoder.OrderStatusProto(
                    orderId=msg.orderId,
                    clientId=93,
                    filled="0",
                    remaining="3",
                    status="PendingSubmit",
                )
                parser.processOrderStatusMsgProtoBuf(pending.SerializeToString())
                self.assertNotIn(msg.orderId, gw.permanent)
                pending.status = "Filled"
                pending.filled = "3"
                pending.remaining = "0"
                pending.permId = 301
                parser.processOrderStatusMsgProtoBuf(pending.SerializeToString())

            with patch.object(gw.client, "placeOrderProtoBuf", side_effect=respond):
                self.assertEqual(self._send_to_fixture(gw), ("Filled", 3))
            self.assertEqual(gw.permanent[4], 301)
            gw.client.wrapper.orderStatus(
                4, "Filled", Decimal(3), Decimal(0), 0, 302, 0, 0, 93, "", 0
            )
            self.assertEqual(gw.failure, "order_mismatch")

    def test_sdk_reserved_ids_and_unknown_schedules_cannot_pass(self):
        self.assertFalse(self.messages)
        with self.assertRaisesRegex(Halt, "invalid_contract"):
            execution.Limits(PLAN, {SYMBOL: 2**31 - 1}, 50, "1000", 100, 60)
        os.environ["IB_TRADER_CLIENT_ID"] = str(2**31 - 1)
        with self.assertRaisesRegex(Halt, "invalid_client_id"):
            paper_gateway.clients()
        for bad in [
            "",
            "20251127:CLOSED",
            "20251128:0000-20251128:9999",
            "20251128:0930-20251128:1600;20251128:CLOSED",
        ]:
            with self.subTest(bad), self.assertRaisesRegex(Halt, "unknown_session"):
                paper_gateway.regular_session(
                    SimpleNamespace(timeZoneId="US/Eastern", liquidHours=bad)
                )
        self.assertFalse(
            paper_gateway.regular_session(
                SimpleNamespace(timeZoneId="US/Eastern", liquidHours="20251128:CLOSED")
            )
        )
        self.trade.connect.assert_not_called()

    def _trial_files(self, root, *, empty=False):
        policy = self._policy_file(root)
        path = root / decision.STATE_DIRECTORY / decision.DATABASE_NAME
        path.parent.mkdir(parents=True)
        with closing(sqlite3.connect(path)) as source, source:
            targets.initialize(source)
            source.execute(
                "CREATE TABLE decision_checkpoint(id INTEGER PRIMARY KEY,replay_offset INTEGER)"
            )
            source.execute("INSERT INTO decision_checkpoint VALUES (1,7)")
            if not empty:
                stamp = str(time.time_ns())
                source.execute(
                    "INSERT INTO execution_targets VALUES (?,?,?,?,?,?,?)",
                    (7, PLAN, SYMBOL, stamp, 5, "10.00", stamp),
                )
        return policy, path

    def test_private_collector_feed_followed_by_approved_paper_frame(self):
        from fertile_finance.runtime import paper_feed as feed
        from datetime import timezone

        root = Path(self.enterContext(TemporaryDirectory()))
        data = root / "data"
        private = root / "local"
        private.mkdir(mode=0o700)
        catalog = data / "catalog/.finance-collector"
        catalog.mkdir(parents=True)
        state = data / "finance-state/collector"
        state.mkdir(parents=True)
        metadata = {
            "id": "00000000-0000-4000-a000-000000000001",
            "source": "ib",
            "spec": feed.SPEC,
        }
        for path in (catalog / "source.json", state / "catalog.json"):
            path.write_text(json.dumps(metadata))
        grant = private / "grant"
        grant.write_text(
            json.dumps(
                dict(
                    source="ibkr",
                    product="underlying",
                    license="synthetic",
                    record_local=True,
                    derive_non_display=True,
                    display_live=True,
                    backup_personal_drive=False,
                )
            )
        )
        grant.chmod(0o600)
        plan = SmaCrossoverPlan(SYMBOL, 2, 3, 5)
        path = private / "minutes"
        reader = Mock()
        clock = Mock(wraps=time)
        start = feed.timestamp("2025-11-28T14:30:00Z")

        class Range:
            def __getitem__(self, key):
                by_date = {
                    "open": SimpleNamespace(value=start),
                    "close": SimpleNamespace(value=start + 210 * feed.MINUTE),
                }
                return SimpleNamespace(iterrows=lambda: [(None, by_date)])

        calendar = SimpleNamespace(schedule=SimpleNamespace(loc=Range()))

        def advance(n, price):
            end = start + n * feed.MINUTE
            dt = datetime.fromtimestamp(end // feed.NS, timezone.utc).isoformat()
            (state / "status.json").write_text(
                json.dumps(
                    dict(
                        updated_at=dt,
                        state="ready",
                        source="ib-realtime",
                        instruments=[
                            dict(instrument=SYMBOL, last_bar_at=dt, stale=False)
                        ],
                    )
                )
            )
            (state / "watermarks.json").write_text(json.dumps({SYMBOL: end}))
            clock.time_ns.return_value = end + feed.NS
            value = SimpleNamespace(as_decimal=lambda: Decimal(price))
            reader.bars.return_value = [
                SimpleNamespace(
                    ts_event=end,
                    ts_init=end,
                    bar_type=f"{SYMBOL}-{feed.SPEC}-EXTERNAL",
                    open=value,
                    high=value,
                    low=value,
                    close=value,
                    volume=value,
                )
            ]
            with patch.object(feed, "time", clock):
                feed.publish(data, plan, "stock", grant, path, False, reader, calendar)

        for n, price in enumerate(["9.98", "9.99", "10.00"], 1):
            advance(n, price)
        advance(3, "10.00")
        self.assertEqual(reader.bars.call_count, 3)
        original = path.read_bytes()
        first, second, third = original.splitlines()
        from fertile_finance.runtime import trial

        for changes in [
            {"product": "other"},
            {
                "payload": {
                    **json.loads(third)["payload"],
                    "open_ts": str(start + 3 * feed.MINUTE - feed.NS),
                }
            },
            {"cursor": "not-a-feed"},
            {"first_available_ts": str(start + 3 * feed.MINUTE + 2 * feed.NS)},
        ]:
            row = json.dumps({**json.loads(third), **changes}).encode()
            with self.subTest(fields=list(changes)):
                self.assertIsNone(
                    trial.minute_catalog(feed.Event.from_json(row), plan.content_sha256)
                )
                path.write_bytes(first + b"\n" + second + b"\n" + row + b"\n")
                with self.assertRaisesRegex(
                    (Halt, ValueError), "feed_changed|successor|stream"
                ):
                    advance(4, "10")
        path.write_bytes(
            first
            + b"\n"
            + json.dumps({**json.loads(third), "seq": "2"}).encode()
            + b"\n"
        )
        with self.assertRaisesRegex(Halt, "minute_gap"):
            advance(4, "10")
        path.write_bytes(original)

        def move(**kwargs):
            (state / "watermarks.json").write_text("{}")
            return reader.bars.return_value

        reader.bars.side_effect = move
        with self.assertRaisesRegex(Halt, "collector_changed"):
            advance(4, "10")
        reader.bars.side_effect = None
        self.assertEqual(path.read_bytes(), original)
        with self.assertRaisesRegex(Halt, "minute_gap"):
            advance(5, "10.01")
        self.assertEqual(len(path.read_bytes().splitlines()), 3)
        db_path = data / decision.STATE_DIRECTORY / decision.DATABASE_NAME
        stop = threading.Event()
        clock.sleep.side_effect = lambda _: stop.set()
        with patch.object(decision, "time", clock):
            decision._consume(plan, path, db_path, follow=True, stopped=stop.is_set)
        with closing(sqlite3.connect(db_path)) as db:
            self.assertEqual(
                db.execute("SELECT state FROM trial_heartbeat").fetchone(), ("stopped",)
            )
            self.assertEqual(
                db.execute(
                    "SELECT input_kind,targets FROM trial_frames ORDER BY replay_offset"
                ).fetchall(),
                [("ib_minutes", 0), ("ib_minutes", 0), ("ib_minutes", 1)],
            )
        policy = self._policy_file(root)
        values = json.loads(policy.read_text())
        values["plan_sha256"] = plan.content_sha256
        policy.write_text(json.dumps(values))
        clock.sleep.side_effect = KeyboardInterrupt
        clock.time_ns.return_value = start + 3 * feed.MINUTE + feed.NS
        with patch.object(execution, "time", clock):
            with self.assertRaisesRegex(Halt, "inactive_decision"):
                execution.run(data, policy, True, intraday=True, strict=True)
            with closing(sqlite3.connect(db_path)) as db, db:
                db.execute(
                    "UPDATE trial_heartbeat SET state='following', at_ns=?",
                    (clock.time_ns() - 46 * feed.NS,),
                )
            with self.assertRaisesRegex(Halt, "inactive_decision"):
                execution.run(data, policy, True, intraday=True, strict=True)
            self.assertFalse(self.messages)
            with closing(sqlite3.connect(db_path)) as db, db:
                db.execute("UPDATE trial_heartbeat SET at_ns=?", (clock.time_ns(),))
            for _ in range(2):
                with self.assertRaises(KeyboardInterrupt):
                    execution.run(data, policy, True, intraday=True, strict=True)
        self.assertEqual(len(self.messages), 1)
        for source in ("replay", "ib-delayed"):
            (state / "catalog.json").write_text(
                json.dumps({**metadata, "source": source})
            )
            with self.assertRaisesRegex(Halt, "wrong_collector"):
                advance(4, "10")
        grant.chmod(0o644)
        with self.assertRaisesRegex(Halt, "unsafe_grant"):
            advance(4, "10")
        self.assertEqual(len(path.read_bytes().splitlines()), 3)

    def test_intraday_rejects_stale_live_flags_on_historical_warmup(self):
        from fertile_finance.runtime import trial

        root = Path(self.enterContext(TemporaryDirectory()))
        policy, path = self._trial_files(root)
        with closing(sqlite3.connect(path)) as db, db:
            trial.setup(db, decisions=True)
            stamp = db.execute("SELECT signal_ns FROM execution_targets").fetchone()[0]
            trial.record_frame(db, 7, PLAN, stamp, "ib_minutes", True)
            trial.Progress(db, PLAN, True).beat("following", 7)
            db.execute("CREATE TABLE decision_warmup(id INTEGER)")
            db.execute("INSERT INTO decision_warmup VALUES(1)")
        self.clock.now.return_value = datetime(2025, 11, 28, 10, 0)
        with self.assertRaisesRegex(Halt, "live_minute_required"):
            execution.run(root, policy, True, intraday=True)
        self.assertFalse(self.messages)

    def _rebuilding_input(self):
        from fertile_finance.runtime import trial

        root = Path(self.enterContext(TemporaryDirectory()))
        policy, path = self._trial_files(root)
        db = self.enterContext(closing(sqlite3.connect(path)))
        trial.setup(db, decisions=True)
        stamp = db.execute("SELECT signal_ns FROM execution_targets").fetchone()[0]
        trial.record_frame(db, 7, PLAN, stamp, "ib_minutes", True)
        trial.Progress(db, PLAN, True).beat("rebuilding", 7)
        return root, policy, db

    def test_intraday_waits_for_catchup_and_only_submits_the_latest_frame(self):
        from fertile_finance.runtime import trial

        root, policy, db = self._rebuilding_input()
        clock = Mock(wraps=time)
        stamp = str(time.time_ns())

        def advance(interval):
            if clock.sleep.call_count > 1:
                raise KeyboardInterrupt
            self.assertLessEqual(interval, 0.05)
            self.trade.connect.assert_not_called()
            with db:
                db.execute("UPDATE decision_checkpoint SET replay_offset=8")
                db.execute(
                    "INSERT INTO execution_targets VALUES (?,?,?,?,?,?,?)",
                    (8, PLAN, SYMBOL, stamp, 5, "10.00", stamp),
                )
                trial.record_frame(db, 8, PLAN, stamp, "ib_minutes", True)
                trial.Progress(db, PLAN, True).beat("following", 8)

        clock.sleep.side_effect = advance
        with (
            patch.object(execution, "time", clock),
            self.assertRaises(KeyboardInterrupt),
        ):
            execution.run(root, policy, True, intraday=True)
        self.assertEqual(
            [m.order.orderRef for m in self.messages], [execution.batch(db, 8)[0].key()]
        )

    def test_intraday_rebuilding_wait_is_bounded_even_with_fresh_heartbeat(self):
        root, policy, _ = self._rebuilding_input()
        clock = Mock(wraps=time)
        clock.monotonic.side_effect = [1, 46]
        clock.sleep.return_value = None
        with (
            patch.object(execution, "time", clock),
            self.assertRaisesRegex(Halt, "inactive_decision"),
        ):
            execution.run(root, policy, True, intraday=True)
        self.trade.connect.assert_not_called()
        self.assertFalse(self.messages)

    def test_intraday_heartbeat_must_certify_the_exact_checkpoint(self):
        root, policy, db = self._rebuilding_input()
        with db:
            db.execute("UPDATE trial_heartbeat SET state='following',replay_offset=6")
        with self.assertRaisesRegex(Halt, "inactive_decision"):
            execution.run(root, policy, True, intraday=True)
        self.assertFalse(self.messages)

    def test_daily_follower_waits_across_fragmented_input_and_availability(self):
        from fertile_finance.runtime import trial

        root = Path(self.enterContext(TemporaryDirectory()))
        policy, path = self._trial_files(root, empty=True)
        db = self.enterContext(closing(sqlite3.connect(path)))
        trial.setup(db, decisions=True)
        progress = trial.Decisions(db, PLAN, True)
        progress.beat("following", 7)
        states = iter(("partial_input", "awaiting_time", "following", None))

        def advance(_):
            state = next(states)
            if state is None:
                raise KeyboardInterrupt
            self.assertFalse(self.messages)
            self.assertEqual(self.trade.connect.call_count, 1)
            if state != "following":
                progress.beat(state, 7)
                return
            stamp = str(time.time_ns())
            with db:
                db.execute("UPDATE decision_checkpoint SET replay_offset=8")
                db.execute(
                    "INSERT INTO execution_targets VALUES (?,?,?,?,?,?,?)",
                    (8, PLAN, SYMBOL, stamp, 5, "10.00", stamp),
                )
                trial.record_frame(db, 8, PLAN, stamp, "other", True)
                progress.stage_frame(8, caught_up=True)

        with self.assertRaises(KeyboardInterrupt):
            execution.run(root, policy, True, wait_for_input=advance)
        self.assertEqual(
            [m.order.orderRef for m in self.messages], [execution.batch(db, 8)[0].key()]
        )

    def test_changing_catchup_states_does_not_restart_the_deadline(self):
        from fertile_finance.runtime import trial

        root, policy, db = self._rebuilding_input()
        progress = trial.Progress(db, PLAN, True)
        states = iter(("partial_input", "awaiting_time", "following"))
        clock = Mock(wraps=time)
        clock.monotonic.side_effect = [0, 10, 25, 45]
        with (
            patch.object(execution, "time", clock),
            self.assertRaisesRegex(Halt, "inactive_decision"),
        ):
            execution.run(
                root,
                policy,
                True,
                intraday=True,
                wait_for_input=lambda _: progress.beat(next(states), 7),
            )
        self.trade.connect.assert_not_called()
        self.assertFalse(self.messages)

    def test_daily_paper_rejects_intermediate_frame_but_accepts_finished_replay(self):
        root, policy, db = self._rebuilding_input()
        with db:
            db.execute("UPDATE trial_frames SET input_kind='replay',following=0")
        for state, following, offset in [
            ("rebuilding", 1, 7),
            ("halted", 1, 7),
            ("stopped", 1, 7),
            ("partial_input", 1, 7),
            ("awaiting_time", 1, 7),
            ("following", 1, 6),
            ("halted", 0, 7),
            ("finished", 0, 6),
        ]:
            with db:
                db.execute(
                    "UPDATE trial_heartbeat SET state=?,following=?,replay_offset=?",
                    (state, following, offset),
                )
            with (
                self.subTest(state, following=following, offset=offset),
                self.assertRaisesRegex(Halt, "inactive_decision"),
            ):
                execution.run(root, policy, False)
        self.assertFalse(self.messages)
        with db:
            db.execute(
                "UPDATE trial_heartbeat SET state='finished',following=0,replay_offset=7"
            )
        execution.run(root, policy, False)
        self.assertEqual(len(self.messages), 1)

    def test_rebuilding_does_not_defer_unconfirmed_order_reconciliation(self):
        root, policy, _ = self._rebuilding_input()
        _, name, _ = execution._paper_setup(policy, strict=True)
        ledger = root / decision.STATE_DIRECTORY / (name + ".sqlite3")
        with closing(sqlite3.connect(ledger)) as db, db:
            execution.initialize(db)
            t = execution.Target(2, PLAN, SYMBOL, "100", 5, "10", "100")
            execution.journal(db, t, 2, Decimal("10.01"), "pending", None, 37)
        wait = Mock(side_effect=AssertionError("pending order was not checked"))
        with self.assertRaisesRegex(Halt, "order_unconfirmed"):
            execution.run(root, policy, True, wait_for_input=wait)
        self.assertFalse(self.messages)

    def test_intraday_closed_skip_is_durable_and_requires_minute_follow(self):
        from fertile_finance.runtime import trial

        root = Path(self.enterContext(TemporaryDirectory()))
        policy, path = self._trial_files(root)
        with closing(sqlite3.connect(path)) as db, db:
            trial.setup(db, decisions=True)
            stamp = db.execute("SELECT signal_ns FROM execution_targets").fetchone()[0]
            trial.record_frame(db, 7, PLAN, stamp, "ib_minutes", True)
            trial.Progress(db, PLAN, True).beat("following", 7)
        self.clock.now.return_value = datetime(2025, 11, 28, 13, 0)
        clock = Mock(wraps=time)
        clock.sleep.side_effect = KeyboardInterrupt
        with patch.object(execution, "time", clock):
            with self.assertRaises(KeyboardInterrupt):
                execution.run(root, policy, True, intraday=True)
            self.clock.now.return_value = datetime(2025, 11, 28, 10, 0)
            with self.assertRaises(KeyboardInterrupt):
                execution.run(root, policy, True, intraday=True)
            with closing(sqlite3.connect(path)) as db, db:
                db.execute("UPDATE trial_frames SET input_kind='other'")
            with self.assertRaisesRegex(Halt, "live_minute_required"):
                execution.run(root, policy, True, intraday=True)
        (ledger,) = path.parent.glob("paper-*.sqlite3")
        with closing(sqlite3.connect(ledger)) as db:
            self.assertEqual(
                db.execute(
                    "SELECT result FROM trial_attempts ORDER BY rowid"
                ).fetchall(),
                [("closed_skip",), ("closed_skip",), ("live_minute_required",)],
            )
            self.assertEqual(
                db.execute("SELECT count(*) FROM executions").fetchone(), (0,)
            )
        self.assertFalse(self.messages)

    def test_missing_follow_input_plan_mismatch_must_never_be_marked_checked(self):
        from fertile_finance.runtime import trial

        root = Path(self.enterContext(TemporaryDirectory()))
        policy, path = self._trial_files(root, empty=True)
        with closing(sqlite3.connect(path)) as db, db:
            trial.setup(db, decisions=True)
            trial.record_frame(db, 7, "c" * 64, 100, "ib_minutes", True)
        with self.assertRaisesRegex(Halt, "unapproved_target"):
            execution.run(root, policy, False)
        self.assertFalse(self.messages)

    def test_follow_verifies_positions_even_during_warmup_and_idle(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            policy, path = self._trial_files(root, empty=True)
            clock = Mock(wraps=time)
            clock.monotonic.side_effect = [1, 1, 62, 62]

            def idle(_):
                (active,) = path.parent.glob("paper-*.sqlite3")
                with closing(sqlite3.connect(active)) as reader:
                    self.assertEqual(
                        reader.execute(
                            "SELECT state,following,verified_ns>0 FROM trial_heartbeat"
                        ).fetchone(),
                        ("following", 1, 1),
                    )
                if clock.sleep.call_count == 2:
                    raise KeyboardInterrupt

            clock.sleep.side_effect = idle
            with (
                patch.object(execution, "time", clock),
                patch.object(
                    paper_gateway.Gateway, "positions", return_value={}
                ) as verify,
                self.assertRaises(KeyboardInterrupt),
            ):
                execution.run(root, policy, True, verify_every=60)
            self.assertEqual(verify.call_count, 2)
            (ledger,) = path.parent.glob("paper-*.sqlite3")
            with closing(sqlite3.connect(ledger)) as db:
                self.assertEqual(
                    db.execute(
                        "SELECT result,submitted,targets FROM trial_attempts ORDER BY rowid"
                    ).fetchall(),
                    [("checked", 0, 0), ("verified", 0, None)],
                )
                self.assertEqual(
                    db.execute(
                        "SELECT state,following,verified_ns>0 FROM trial_heartbeat"
                    ).fetchone(),
                    ("stopped", 1, 1),
                )
            self.assertFalse(self.messages)

    def test_only_idle_read_probe_can_reconnect_and_cannot_place_orders(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            policy, path = self._trial_files(root, empty=True)
            clock = Mock(wraps=time)
            clock.monotonic.side_effect = [1, 1, 62, 62, 63, 123, 123]
            clock.sleep.side_effect = [None, None, None, KeyboardInterrupt]
            with (
                patch.object(execution, "time", clock),
                patch.object(
                    paper_gateway.Gateway,
                    "positions",
                    side_effect=[{}, Halt("disconnected"), {}],
                ) as positions,
                self.assertRaises(KeyboardInterrupt),
            ):
                execution.run(root, policy, True, verify_every=60)
            self.assertEqual(positions.call_count, 3)
            (active,) = path.parent.glob("paper-*.sqlite3")
            with closing(sqlite3.connect(active)) as reader:
                self.assertEqual(
                    reader.execute(
                        "SELECT result FROM trial_attempts ORDER BY rowid"
                    ).fetchall(),
                    [("checked",), ("probe_offline",), ("verified",)],
                )
            self.assertFalse(self.messages)

    def test_closed_session_waits_only_before_any_reservation_and_refreshes(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            policy, path = self._trial_files(root)
            data = json.loads(policy.read_text())
            data["contracts"]["FLAT.XNYS"] = 38
            policy.write_text(json.dumps(data))
            with closing(sqlite3.connect(path)) as db, db:
                stamp = str(time.time_ns())
                db.execute(
                    "INSERT INTO execution_targets VALUES (?,?,?,?,?,?,?)",
                    (7, PLAN, "FLAT.XNYS", stamp, 0, "10.00", stamp),
                )
            self.clock.now.return_value = datetime(2025, 11, 28, 8)
            clock = Mock(wraps=time)
            clock.monotonic.side_effect = [1, 1, 62, 62]

            def poll(_):
                if self.messages:
                    raise KeyboardInterrupt
                self.clock.now.return_value = datetime(2025, 11, 28, 10)

            clock.sleep.side_effect = poll
            with (
                patch.object(execution, "time", clock),
                self.assertRaises(KeyboardInterrupt),
            ):
                execution.run(root, policy, True, wait_for_open=True)
            (ledger,) = path.parent.glob("paper-*.sqlite3")
            with closing(sqlite3.connect(ledger)) as db:
                self.assertEqual(
                    db.execute(
                        "SELECT result,submitted FROM trial_attempts ORDER BY rowid"
                    ).fetchall(),
                    [("closed", 0), ("checked", 1)],
                )
                self.assertEqual(
                    db.execute(
                        "SELECT status,filled FROM executions ORDER BY rowid"
                    ).fetchall(),
                    [("Filled", 3), ("unchanged", 0)],
                )
            self.assertEqual(len(self.messages), 1)

    def test_reconcile_only_keeps_unknown_order_and_never_sends_latest_target(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            policy, path = self._trial_files(root)
            _, name, _ = execution._paper_setup(policy, strict=True)
            ledger = path.parent / (name + ".sqlite3")
            with closing(sqlite3.connect(ledger)) as db, db:
                execution.initialize(db)
                t = execution.Target(2, PLAN, SYMBOL, "100", 5, "10", "100")
                execution.journal(db, t, 2, Decimal("10.01"), "pending", None, 37)
            with self.assertRaisesRegex(Halt, "order_unconfirmed"):
                execution.preflight(root, policy, None)
            with self.assertRaisesRegex(Halt, "order_unconfirmed"):
                execution.reconcile_only(root, policy)
            self.completed.append(
                (
                    SimpleNamespace(conId=37),
                    SimpleNamespace(
                        account=ACCOUNT,
                        orderRef=t.key(),
                        action="BUY",
                        totalQuantity=Decimal(3),
                        filledQuantity=Decimal(3),
                    ),
                    SimpleNamespace(status="Filled"),
                )
            )
            self.assertEqual(execution.reconcile_only(root, policy)["orders"], 0)
            with closing(sqlite3.connect(ledger)) as db:
                self.assertEqual(
                    db.execute(
                        "SELECT replay_offset,status,filled FROM executions"
                    ).fetchall(),
                    [(2, "Filled", 3)],
                )
            self.assertFalse(self.messages)

    def test_failure_persists_fixed_code_without_sdk_message(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            policy, path = self._trial_files(root)
            self.open = True
            with self.assertRaisesRegex(Halt, "open_orders"):
                execution.run(root, policy, True, wait_for_open=True)
            (ledger,) = path.parent.glob("paper-*.sqlite3")
            with closing(sqlite3.connect(ledger)) as db:
                self.assertEqual(
                    db.execute(
                        "SELECT state,verified_ns FROM trial_heartbeat"
                    ).fetchone(),
                    ("halted", None),
                )
                self.assertEqual(
                    db.execute("SELECT result,targets FROM trial_attempts").fetchall(),
                    [("open_orders", 1)],
                )
            self.assertFalse(self.messages)

    def test_offline_preflight_and_account_probe_never_submit_or_open_a_ledger(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            policy = self._policy_file(root)
            os.environ["IB_PAPER_GATEWAY_ADDRESS"] = "127.0.0.1:4003"
            offline = execution.preflight(root, policy, None)
            self.assertEqual(offline["check"], "offline")
            self.trade.connect.assert_not_called()
            result = execution.preflight(root, policy, SYMBOL)
            self.assertEqual(
                [c.args for c in self.trade.connect.call_args_list],
                [("127.0.0.1", 4003, 93), ("127.0.0.1", 4003, 94)],
            )
            self.assertEqual(result["orders"], 0)
            self.assertEqual(result["order_permission"], "unverified")
            for name in (SYMBOL, ACCOUNT, PLAN):
                self.assertNotIn(name, json.dumps(result))
            self.assertFalse(self.messages)
            self.assertFalse((root / decision.STATE_DIRECTORY).exists())
            self.open = True
            with self.assertRaisesRegex(Halt, "open_orders"):
                execution.preflight(root, policy, SYMBOL)
            self.assertFalse(self.messages)

    def test_no_fallback_from_unapproved_endpoints_clients_and_policies(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            policy = self._policy_file(root)
            for var, value in [
                ("IB_GATEWAY_ADDRESS", "127.0.0.1:4001"),
                ("IB_PAPER_GATEWAY_ADDRESS", "127.0.0.1:4001"),
                ("IB_PAPER_GATEWAY_ADDRESS", "127.0.0.1:7496"),
                ("IB_PAPER_GATEWAY_ADDRESS", "127.0.0.2:4003"),
                ("IB_QUOTE_CLIENT_ID", "93"),
                ("IB_TRADER_CLIENT_ID", "-1"),
                ("IB_ACCOUNT_MODE", "live"),
                ("IB_ALLOWED_ACCOUNT", ACCOUNT[1:]),
            ]:
                with (
                    self.subTest(var=var),
                    patch.dict(os.environ, {var: value}),
                    self.assertRaises(Halt),
                ):
                    execution.preflight(root, policy, SYMBOL)
            policy.chmod(0o644)
            with self.assertRaisesRegex(Halt, "unsafe_policy"):
                execution.preflight(root, policy, SYMBOL)
            policy.chmod(0o600)
            (root / "link").symlink_to(policy)
            with self.assertRaisesRegex(Halt, "invalid_policy"):
                execution.preflight(root, root / "link", SYMBOL)
            self.trade.connect.assert_not_called()

    def test_pinned_decoder_unset_quote_invalidates_previous_quantity_or_price(self):
        decoder = paper_gateway.import_module("ibapi.decoder")
        with paper_gateway.IBQuotes(ACCOUNT, {SYMBOL: 37}) as feed:
            for key in ("size", "price"):
                book = feed.book(SYMBOL)
                session = feed.session
                assert session is not None
                wrapper = session.client.wrapper
                tick = decoder.TickPriceProto(
                    reqId=session.request_id, tickType=1, price=10, size="1", attrMask=1
                )
                tick.ClearField(key)
                decoder.Decoder(wrapper, 219).processTickPriceMsgProtoBuf(
                    tick.SerializeToString()
                )
                self.assertNotIn(
                    0 if key == "size" else 1,
                    session.sizes if key == "size" else session.prices,
                )
                with self.assertRaisesRegex(Halt, "quote_changed"):
                    book.verify()
            for text in ("Infinity", "NaN"):
                book = feed.book(SYMBOL)
                wrapper.tickSize(session.request_id, 3, Decimal(text))
                with self.assertRaisesRegex(Halt, "quote_changed"):
                    book.verify()
        self.assertFalse(self.messages)

    def _send_to_fixture(self, gw, ref="synthetic"):
        gw.positions()
        gw.prepare(SYMBOL, 37)
        ask = Decimal("10.01")
        return gw.submit(
            ref,
            37,
            3,
            ask,
            2,
            Book(Decimal("9.99"), ask, lambda: None).guard(3, ask, lambda: None),
        )

    def test_order_without_final_status_requires_full_matching_execution(self):
        with paper_gateway.Gateway(ACCOUNT) as gw:

            def fill(message):
                self.messages.append(message)
                report = SimpleNamespace(
                    execId="synthetic.test.01.01",
                    orderRef=message.order.orderRef,
                    acctNumber=ACCOUNT,
                    clientId=gw.client_id,
                    orderId=message.orderId,
                    permId=456,
                    shares=Decimal(3),
                    cumQty=Decimal(3),
                    side="BOT",
                    price=Decimal(10),
                    time="20251128-15:30:00",
                    pendingPriceRevision=False,
                )
                gw.client.wrapper.execDetails(-1, SimpleNamespace(conId=37), report)

            with patch.object(gw.client, "placeOrderProtoBuf", fill):
                self.assertEqual(self._send_to_fixture(gw), ("Filled", 3))
            self.assertEqual(len(self.messages), 1)

    def test_order_ids_never_rewind_and_conflicting_open_order_blocks(self):
        with paper_gateway.Gateway(ACCOUNT) as gw:
            self._send_to_fixture(gw)
            gw.client.wrapper.nextValidId(4)
            self.assertEqual(gw.next_id, 5)
            self._send_to_fixture(gw, "second")
            self.assertEqual([m.orderId for m in self.messages], [4, 5])
            own = SimpleNamespace(
                account=ACCOUNT,
                clientId=93,
                orderRef="second",
                action="BUY",
                totalQuantity=Decimal(3),
            )
            gw.client.wrapper.openOrder(5, SimpleNamespace(conId=37), own, None)
            self.assertFalse(gw.open)
            own.clientId = 94
            gw.client.wrapper.openOrder(5, SimpleNamespace(conId=37), own, None)
            self.assertIn(5, gw.open)
            self.assertEqual(gw.failure, "order_mismatch")
            with self.assertRaises(Halt):
                self._send_to_fixture(gw, "third")
        self.assertEqual(len(self.messages), 2)

    def test_inconsistent_terminal_is_not_a_fill_and_duplicates_are_idempotent(self):
        for samples, reason in [
            ([(3, 1)], "inconsistent_fill"),
            ([(2, 0)], "inconsistent_fill"),
            ([(3, 0), (2, 1)], "inconsistent_fill"),
            ([(3, 0), (3, 0)], None),
        ]:
            with self.subTest(samples=samples), paper_gateway.Gateway(ACCOUNT) as gw:

                def respond(msg):
                    for filled, remaining in samples:
                        gw.client.wrapper.orderStatus(
                            msg.orderId,
                            "Filled",
                            Decimal(filled),
                            Decimal(remaining),
                            0,
                            21,
                            0,
                            0,
                            93,
                            "",
                            0,
                        )

                with patch.object(gw.client, "placeOrderProtoBuf", side_effect=respond):
                    if reason:
                        with self.assertRaisesRegex(Halt, reason):
                            self._send_to_fixture(gw)
                    else:
                        self.assertEqual(self._send_to_fixture(gw), ("Filled", 3))

    def test_distinct_contract_venues_and_intended_rejections(self):
        with paper_gateway.Gateway(ACCOUNT) as gw:
            for venue, exchange in (("XNAS", "NASDAQ"), ("ARCX", "ARCA")):
                symbol = "SYN." + venue
                execution.Limits(PLAN, {symbol: 37}, 50, "1000", 100, 60)
                with self.assertRaisesRegex(Halt, "contract_mismatch"):
                    gw.prepare(symbol, 37)
                original = gw.client.wrapper.contractDetails

                def details(rid, info):
                    info.contract.primaryExchange = exchange
                    original(rid, info)

                with patch.object(
                    gw.client.wrapper, "contractDetails", side_effect=details
                ):
                    gw.prepare(symbol, 37)
                    self.assertEqual(gw.selected.primaryExchange, exchange)
            for bad in ("SYN.SMART", "SYN.OPRA", "SYN.USD", "SYN.XCME"):
                with self.assertRaisesRegex(Halt, "invalid_contract"):
                    execution.Limits(PLAN, {bad: 37}, 50, "1000", 100, 60)
        self.assertFalse(self.messages)

    def test_pinned_sdk_serializes_limit_and_exact_account_after_reservation(self):
        with (
            paper_gateway.Gateway(ACCOUNT) as gw,
            paper_gateway.IBQuotes(ACCOUNT, {SYMBOL: 37}) as feed,
        ):
            gw.check_open_orders()
            self.assertEqual(gw.positions(), {37: 2})
            gw.prepare(SYMBOL, 37)
            book = feed.book(SYMBOL)
            self.assertEqual(
                (book.bid, book.ask, gw.tick_size(book.side(3))),
                (Decimal("9.99"), Decimal("10.01"), Decimal("0.01")),
            )
            reserved = []
            result = gw.submit(
                "synthetic",
                37,
                3,
                Decimal("10.01"),
                2,
                book.guard(
                    3, Decimal("10.01"), lambda: reserved.append(len(self.messages))
                ),
            )
            self.assertEqual(result, ("Filled", 3))
            self.assertEqual(reserved, [0])
        self.assertEqual(
            [call.args for call in self.trade.connect.call_args_list],
            [("127.0.0.1", 4002, 93), ("127.0.0.1", 4002, 94)],
        )
        self.trade.market_data.assert_called_once_with(1)
        self.trade.cancel_data.assert_called_once()
        (msg,) = self.messages
        self.assertEqual(msg.contract.conId, 37)
        self.assertEqual(msg.order.account, ACCOUNT)
        self.assertEqual(msg.order.orderRef, "synthetic")
        self.assertEqual(
            (
                msg.order.action,
                msg.order.orderType,
                msg.order.tif,
                msg.order.totalQuantity,
            ),
            ("BUY", "LMT", "IOC", "3"),
        )
        self.assertEqual(Decimal(str(msg.order.lmtPrice)), Decimal("10.01"))

    def test_paper_runner_with_pinned_sdk_and_restart(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            path = root / decision.STATE_DIRECTORY / decision.DATABASE_NAME
            path.parent.mkdir(parents=True)
            with closing(sqlite3.connect(path)) as source, source:
                targets.initialize(source)
                source.execute(
                    "CREATE TABLE decision_checkpoint(id INTEGER PRIMARY KEY,replay_offset INTEGER)"
                )
                source.execute("INSERT INTO decision_checkpoint VALUES (1,7)")
                source.execute(
                    "INSERT INTO execution_targets VALUES (?,?,?,?,?,?,?)",
                    (
                        7,
                        PLAN,
                        SYMBOL,
                        str(time.time_ns()),
                        5,
                        "10.00",
                        str(time.time_ns()),
                    ),
                )
            policy = root / "policy.json"
            policy.write_text(
                json.dumps(
                    vars(execution.Limits(PLAN, {SYMBOL: 37}, 50, "1000", 100, 60))
                )
            )
            for _ in range(2):
                execution.run(root, policy, False)
            self.assertEqual(len(self.messages), 1)
            self.assertEqual(
                [args.args[2] for args in self.trade.connect.call_args_list],
                [93, 94, 93],
            )
            self.assertFalse((path.parent / "simulate.sqlite3").exists())
            (book,) = path.parent.glob("paper-*.sqlite3")
            with closing(sqlite3.connect(book)) as db:
                self.assertEqual(
                    db.execute(
                        "SELECT previous,delta,status,filled FROM executions"
                    ).fetchall(),
                    [(2, 3, "Filled", 3)],
                )

    def test_external_book_with_ib_order_adapter_never_requests_ib_quotes(self):
        with TemporaryDirectory() as tmp:
            root = Path(tmp)
            path = root / decision.STATE_DIRECTORY / decision.DATABASE_NAME
            path.parent.mkdir(parents=True)
            with closing(sqlite3.connect(path)) as source, source:
                targets.initialize(source)
                source.execute(
                    "CREATE TABLE decision_checkpoint(id INTEGER PRIMARY KEY,replay_offset INTEGER)"
                )
                source.execute("INSERT INTO decision_checkpoint VALUES (1,7)")
                now = str(time.time_ns())
                source.execute(
                    "INSERT INTO execution_targets VALUES (?,?,?,?,?,?,?)",
                    (7, PLAN, SYMBOL, now, 5, "10.00", now),
                )
            policy = root / "policy"
            policy.write_text(
                json.dumps(
                    vars(execution.Limits(PLAN, {SYMBOL: 37}, 50, "1000", 100, 60))
                )
            )
            market = publish(root / "bbo")
            execution.run(root, policy, False, market=market)
            self.trade.connect.assert_called_once_with("127.0.0.1", 4002, 93)
            self.trade.market_data.assert_not_called()
            self.trade.cancel_data.assert_not_called()
            (message,) = self.messages
            self.assertEqual(Decimal(str(message.order.lmtPrice)), Decimal("10.02"))
            execution.run(root, policy, False)
            self.assertEqual(len(self.messages), 1)
            self.assertEqual(
                [args.args[2] for args in self.trade.connect.call_args_list], [93, 93]
            )
            self.trade.market_data.assert_not_called()

    def test_reconciliation_requires_exact_identity(self):
        self.completed.append(
            (
                SimpleNamespace(conId=37),
                SimpleNamespace(
                    account=ACCOUNT,
                    orderRef="test",
                    action="SELL",
                    totalQuantity=Decimal(2),
                    filledQuantity=Decimal(2),
                ),
                SimpleNamespace(status="Filled"),
            )
        )
        with paper_gateway.Gateway(ACCOUNT) as gw:
            self.assertEqual(gw.reconcile("test", 37, -2), ("Filled", 2))
            with self.assertRaisesRegex(Halt, "order_mismatch"):
                gw.reconcile("test", 37, 2)
            with self.assertRaisesRegex(Halt, "order_unconfirmed"):
                gw.reconcile("missing", 37, 2)

    def test_empty_book_and_early_close_prevent_submission(self):
        with (
            paper_gateway.Gateway(ACCOUNT) as gw,
            paper_gateway.IBQuotes(ACCOUNT, {SYMBOL: 37}) as feed,
        ):
            gw.positions()
            gw.prepare(SYMBOL, 37)
            reserve = Mock()
            self.size = Decimal(0)
            book = feed.book(SYMBOL)
            with self.assertRaisesRegex(Halt, "empty_quote"):
                gw.submit(
                    "test",
                    37,
                    3,
                    Decimal("10.01"),
                    2,
                    book.guard(3, Decimal("10.01"), reserve),
                )
            self.size = Decimal(20)
            book = feed.book(SYMBOL)
            self.clock.now.return_value = datetime(2025, 11, 28, 13)
            with self.assertRaisesRegex(Halt, "outside_regular_session"):
                gw.submit(
                    "test",
                    37,
                    3,
                    Decimal("10.01"),
                    2,
                    book.guard(3, Decimal("10.01"), reserve),
                )
            reserve.assert_not_called()
        self.assertFalse(self.messages)

    def test_unapproved_handshake(self):
        self.session = ACCOUNT + "," + ACCOUNT[1:]
        with self.assertRaisesRegex(Halt, "account_mismatch"):
            with paper_gateway.Gateway(ACCOUNT):
                self.fail("unexpected connection")
        self.assertFalse(self.messages)

    def test_existing_order_delayed_quote_and_wrong_contract(self):
        self.open = True
        with paper_gateway.Gateway(ACCOUNT) as gw:
            with self.assertRaisesRegex(Halt, "open_orders"):
                gw.check_open_orders()
            self.con_id = 38
            with self.assertRaisesRegex(Halt, "contract_mismatch"):
                gw.prepare(SYMBOL, 37)
            self.con_id = 37
            self.kind = 3
            with (
                paper_gateway.IBQuotes(ACCOUNT, {SYMBOL: 37}) as feed,
                self.assertRaisesRegex(Halt, "non_realtime_quote"),
            ):
                feed.book(SYMBOL)
        self.assertFalse(self.messages)

    def test_stale_or_moved_quote_does_not_reserve_an_order(self):
        with (
            paper_gateway.Gateway(ACCOUNT) as gw,
            paper_gateway.IBQuotes(ACCOUNT, {SYMBOL: 37}) as feed,
        ):
            gw.positions()
            gw.prepare(SYMBOL, 37)
            book = feed.book(SYMBOL)
            reserve = Mock()
            with patch.object(
                time, "monotonic_ns", return_value=time.monotonic_ns() + 4 * 10**9
            ):
                with self.assertRaisesRegex(Halt, "quote_changed"):
                    gw.submit(
                        "synthetic",
                        37,
                        3,
                        Decimal("10.01"),
                        2,
                        book.guard(3, Decimal("10.01"), reserve),
                    )
            reserve.assert_not_called()
        self.assertFalse(self.messages)

    def test_size_only_changes_invalidate_captured_book_before_reservation(self):
        with paper_gateway.IBQuotes(ACCOUNT, {SYMBOL: 37}) as feed:
            for side in (0, 3):
                with self.subTest(side=side):
                    book = feed.book(SYMBOL)
                    session = feed.session
                    assert session is not None
                    session.client.wrapper.tickSize(
                        session.request_id, side, Decimal(19)
                    )
                    reserve = Mock()
                    with self.assertRaisesRegex(Halt, "quote_changed"):
                        book.guard(3, book.ask, reserve)()
                    reserve.assert_not_called()

    def test_fresh_prices_do_not_make_old_sizes_current(self):
        with (
            paper_gateway.IBQuotes(ACCOUNT, {SYMBOL: 37}) as feed,
            patch.object(time, "monotonic_ns", return_value=0) as clock,
        ):
            # Both sides have a recent price, but no new sizes arrived with them.
            def stale_sizes(client, request, *args):
                client.wrapper.marketDataType(request, 1)
                for side in (0, 3):
                    client.wrapper.tickSize(request, side, Decimal(20))
                clock.return_value = 3_000_000_001
                for side, price in ((1, Decimal("9.99")), (2, Decimal("10.01"))):
                    client.wrapper.tickPrice(request, side, price, None)

            client = paper_gateway._native()[1]
            with patch.object(client, "reqMktData", stale_sizes):
                book = feed.book(SYMBOL)
            with self.assertRaisesRegex(Halt, "quote_changed"):
                book.verify()

    def test_queued_sdk_prices_age_before_the_decoder_runs(self):
        sdk = paper_gateway.import_module("ibapi.client")
        decoder = paper_gateway.import_module("ibapi.decoder")
        incoming = paper_gateway.import_module("ibapi.message").IN
        with (
            paper_gateway.IBQuotes(ACCOUNT, {SYMBOL: 37}) as feed,
            patch.object(time, "monotonic_ns", return_value=0) as clock,
        ):

            def delayed(client, request, *args):
                client.wrapper.marketDataType(request, 1)
                client.serverVersion_ = 219
                client.decoder = decoder.Decoder(client.wrapper, 219)
                for side, price in ((1, 10), (2, 11)):
                    tick = decoder.TickPriceProto(
                        reqId=request, tickType=side, price=price, size="1", attrMask=1
                    )
                    kind = sdk.PROTOBUF_MSG_ID + incoming.TICK_PRICE
                    client.msg_queue.put(kind.to_bytes(4) + tick.SerializeToString())
                clock.return_value = 3_000_000_001
                # Run the pinned SDK's real queue/decoder/ack loop offline.
                with (
                    patch.object(client, "isConnected", return_value=False),
                    patch.object(client, "disconnect"),
                ):
                    sdk.EClient.run(client)

            with patch.object(paper_gateway._native()[1], "reqMktData", delayed):
                book = feed.book(SYMBOL)
            with self.assertRaisesRegex(Halt, "quote_changed"):
                book.verify()

    def test_sdk_inbox_overflow_fails_session_without_blocking_reader(self):
        for limit in ("MAX_MESSAGES", "MAX_BYTES"):
            with self.subTest(limit), paper_gateway.Gateway(ACCOUNT) as gw:
                inbox = gw.client.msg_queue
                setattr(inbox, limit, 1)
                inbox.put(b"1")
                with self.assertRaises(queue.Full):
                    inbox.put(b"2")
                self.assertEqual(inbox.qsize(), 1)
                with self.assertRaisesRegex(Halt, "gateway_backlog"):
                    gw.check_open_orders()

    def test_sdk_skipped_decode_acknowledgement_invalidates_the_session(self):
        with paper_gateway.Gateway(ACCOUNT) as gw:
            inbox = gw.client.msg_queue
            inbox.put(b"first")
            inbox.put(b"second")
            inbox.get()
            # The pinned SDK skips msgLoopRec when it catches BadMessage.
            with self.assertRaisesRegex(Halt, "invalid_gateway_message"):
                inbox.get()
            with self.assertRaisesRegex(Halt, "invalid_gateway_message"):
                gw.check_open_orders()

    def _reservation(self, *, native=False):
        """Run a hook after the real pending COMMIT, before returning to the SDK."""
        root = Path(self.enterContext(TemporaryDirectory()))
        self.ledger_path = root / "ledger.sqlite3"
        self.source_path = root / "source.sqlite3"
        self.source = self.enterContext(closing(sqlite3.connect(self.source_path)))
        targets.initialize(self.source)
        self.source.execute(
            "CREATE TABLE decision_checkpoint(id INTEGER PRIMARY KEY, replay_offset INTEGER)"
        )
        self.source.execute("INSERT INTO decision_checkpoint VALUES (1,7)")
        stamp = str(time.time_ns())
        self.source.execute(
            "INSERT INTO execution_targets VALUES (?,?,?,?,?,?,?)",
            (7, PLAN, SYMBOL, stamp, "5", "10.00", stamp),
        )
        self.source.commit()
        (self.target,) = execution.batch(self.source, 7)
        self.policy = execution.Limits(PLAN, {SYMBOL: 37}, 50, "1000", 100, 60)
        self.path = root / "quote"
        self.feed = (
            self.enterContext(paper_gateway.IBQuotes(ACCOUNT, self.policy.contracts))
            if native
            else publish(self.path)
        )
        self.gateway = self.enterContext(paper_gateway.Gateway(ACCOUNT))
        fixture = self

        class HookedLedger(sqlite3.Connection):
            def __exit__(self, *args):
                result = super().__exit__(*args)
                if fixture.after_commit and args[0] is None:
                    hook, fixture.after_commit = fixture.after_commit, None
                    fixture.assertEqual(fixture._journal(), [("pending", None)])
                    fixture.assertFalse(fixture.messages)
                    hook()
                return result

        self.ledger = self.enterContext(
            closing(sqlite3.connect(self.ledger_path, factory=HookedLedger))
        )
        execution.initialize(self.ledger)
        self.after_commit = None

    def _journal(self):
        with closing(sqlite3.connect(self.ledger_path)) as db:
            return db.execute(
                "SELECT status,filled FROM executions ORDER BY replay_offset"
            ).fetchall()

    def _paper(self, hook=None):
        self.after_commit = hook
        return execution.paper(
            self.source, self.ledger, self.policy, self.gateway, self.feed
        )

    def _assert_unsent(self, code, change):
        with self.assertRaisesRegex(Halt, code):
            self._paper(change)
        self.assertIsNone(self.after_commit)
        self.assertFalse(self.messages)
        self.assertEqual(self.gateway.orders, {})
        self.assertEqual(self._journal(), [("not_sent", 0)])
        self.assertEqual(
            self.ledger.execute(
                "SELECT ref,target,previous,delta,con_id FROM executions"
            ).fetchall(),
            [(self.target.key(), 5, 2, 3, 37)],
        )

    def test_reservation_rechecks_checkpoint(self):
        self._reservation()

        def advance():
            with closing(sqlite3.connect(self.source_path)) as writer, writer:
                writer.execute("UPDATE decision_checkpoint SET replay_offset=8")

        self._assert_unsent("superseded", advance)

    def test_daily_paper_rechecks_catchup_after_reservation(self):
        from fertile_finance.runtime import trial

        for state in ("rebuilding", "partial_input", "awaiting_time"):
            with self.subTest(state):
                self._reservation()
                trial.setup(self.source, decisions=True)
                progress = trial.Progress(self.source, PLAN, True)
                progress.beat("following", 7)
                self._assert_unsent(
                    "inactive_decision", lambda: progress.beat(state, 7)
                )

    def test_reservation_rechecks_file_and_retains_unsent_reference(self):
        self._reservation()

        def moved():
            other = self.path.with_suffix(".new")
            publish(other, ask="10.08")
            other.replace(self.path)

        self._assert_unsent("quote_changed", moved)
        with (
            closing(sqlite3.connect(self.ledger_path)) as db,
            paper_gateway.Gateway(ACCOUNT) as restarted,
        ):
            # No completed order exists for a known pre-send abort.
            self.assertEqual(
                execution.paper(self.source, db, self.policy, restarted, self.feed), 0
            )
            self.assertFalse(self.messages)
            stamp = str(time.time_ns())
            with self.source:
                self.source.execute("UPDATE decision_checkpoint SET replay_offset=8")
                self.source.execute(
                    "INSERT INTO execution_targets VALUES (?,?,?,?,?,?,?)",
                    (8, PLAN, SYMBOL, stamp, "5", "10.00", stamp),
                )
            publish(self.path)
            self.assertEqual(
                execution.paper(self.source, db, self.policy, restarted, self.feed), 1
            )
        self.assertEqual(len(self.messages), 1)
        self.assertNotEqual(self.messages[0].order.orderRef, self.target.key())
        self.assertEqual(self._journal(), [("not_sent", 0), ("Filled", 3)])

    def test_reservation_allows_position_callbacks_during_commit(self):
        self._reservation()

        def change():
            callback = threading.Thread(
                target=self.gateway.client.wrapper.position,
                args=(ACCOUNT, self.gateway.selected, Decimal(4), 0),
            )
            callback.start()
            self.addCleanup(callback.join, 2)
            callback.join(2)
            self.assertFalse(
                callback.is_alive(), "reservation held the broker callback lock"
            )

        self._assert_unsent("position_changed", change)

    def test_reservation_rechecks_open_orders(self):
        self._reservation()
        self._assert_unsent(
            "session_changed",
            lambda: self.gateway.client.wrapper.openOrder(9, None, None, None),
        )

    def test_reservation_rechecks_connection(self):
        self._reservation()
        self._assert_unsent(
            "session_changed", self.gateway.client.wrapper.connectionClosed
        )

    def test_reservation_rejects_queued_account_update(self):
        self._reservation()
        self._assert_unsent(
            "session_changed", lambda: self.gateway.client.msg_queue.put(b"update")
        )

    def test_reservation_rejects_partly_decoded_quote_even_if_queue_empty(self):
        self._reservation(native=True)

        def decoding():
            assert isinstance(self.feed, paper_gateway.IBQuotes)
            session = self.feed.session
            assert session is not None
            inbox = session.client.msg_queue
            inbox.put(b"update")
            inbox.get()
            self.assertTrue(inbox.empty())

        self._assert_unsent("quote_changed", decoding)

    def test_reservation_rejects_dead_reader_with_socket_still_connected(self):
        self._reservation()
        self._assert_unsent(
            "session_changed",
            lambda: setattr(self.gateway.client, "reader", threading.Thread()),
        )

    def test_reservation_rechecks_order_id(self):
        self._reservation()
        self._assert_unsent(
            "invalid_order_id", lambda: self.gateway.client.wrapper.nextValidId(11)
        )
        self.assertEqual(self.gateway.next_id, 11)

    def test_reservation_rechecks_market_rule(self):
        self._reservation()
        self._assert_unsent(
            "invalid_increment",
            lambda: self.gateway.client.wrapper.marketRule(
                26, [SimpleNamespace(lowEdge=0, increment=Decimal("0.05"))]
            ),
        )

    def test_reservation_rechecks_regular_session(self):
        self._reservation()

        def early_close():
            self.clock.now.return_value = datetime(2025, 11, 28, 13)

        self._assert_unsent("outside_regular_session", early_close)

    def test_reservation_rechecks_signal_age(self):
        self._reservation(native=True)

        def expire():
            self.enterContext(
                patch.object(
                    time,
                    "time_ns",
                    return_value=int(self.target.stamp) + 60_000_000_001,
                )
            )

        self._assert_unsent("stale_signal", expire)

    def test_reservation_rechecks_native_quote_age(self):
        self._reservation(native=True)

        def expire():
            self.enterContext(
                patch.object(
                    time,
                    "monotonic_ns",
                    return_value=time.monotonic_ns() + 3_000_000_001,
                )
            )

        self._assert_unsent("quote_changed", expire)

    def test_reservation_keeps_native_quote_subscribed(self):
        self._reservation(native=True)

        def change():
            self.trade.cancel_data.assert_not_called()
            assert isinstance(self.feed, paper_gateway.IBQuotes)
            session = self.feed.session
            assert session is not None
            session.client.wrapper.tickSize(session.request_id, 3, Decimal(19))

        self._assert_unsent("quote_changed", change)

    def test_reservation_uncertain_send_blocks_restart_until_reconciled(self):
        self._reservation()
        send = self.gateway.client.placeOrder

        def lost(*args):
            send(*args)
            raise TimeoutError

        with (
            patch.object(self.gateway.client, "placeOrder", lost),
            self.assertRaises(TimeoutError),
        ):
            self._paper()
        self.assertEqual(self._journal(), [("pending", None)])
        with (
            closing(sqlite3.connect(self.ledger_path)) as db,
            paper_gateway.Gateway(ACCOUNT) as restarted,
        ):
            with self.assertRaisesRegex(Halt, "order_unconfirmed"):
                execution.paper(self.source, db, self.policy, restarted, self.feed)
        self.assertEqual(len(self.messages), 1)
        self.assertEqual(self._journal(), [("pending", None)])

    def test_reservation_abort_write_failure_stays_pending(self):
        self._reservation()
        self.ledger.executescript("""
            CREATE TRIGGER failed_abort BEFORE UPDATE ON executions WHEN NEW.status='not_sent'
            BEGIN SELECT RAISE(ABORT, 'write failed'); END;
        """)
        with self.assertRaisesRegex(sqlite3.IntegrityError, "write failed"):
            self._paper(self.gateway.client.wrapper.connectionClosed)
        self.assertFalse(self.messages)
        self.assertEqual(self._journal(), [("pending", None)])

    def test_reservation_rechecks_account_confirmation(self):
        self._reservation()
        self._assert_unsent(
            "session_changed",
            lambda: self.gateway.client.wrapper.managedAccounts(ACCOUNT + ",other"),
        )

    def test_reservation_releases_native_quote_once_per_book(self):
        with paper_gateway.IBQuotes(ACCOUNT, {SYMBOL: 37}) as feed:
            first = feed.book(SYMBOL)
            first.verify()
            first.verify()
            self.trade.cancel_data.assert_not_called()
            other = feed.book(SYMBOL)
            self.trade.cancel_data.assert_called_once()
            with self.assertRaisesRegex(Halt, "quote_changed"):
                first.verify()
            other.verify()
        self.assertEqual(self.trade.cancel_data.call_count, 2)
        self.assertEqual(
            len({entry.args[0] for entry in self.trade.cancel_data.call_args_list}), 2
        )

    def _late_quote_read(self, change):
        read = Snapshot._read

        def delayed(feed, symbol):
            row = read(feed, symbol)
            change()
            return row

        self.enterContext(patch.object(Snapshot, "_read", delayed))

    def _late_session_check(self, change):
        session = paper_gateway.regular_session

        def delayed(info):
            result = session(info)
            change()
            return result

        self.enterContext(patch.object(paper_gateway, "regular_session", delayed))

    def _at_age_limit(self):
        self._reservation()
        instant = int(self.target.stamp) + 60_000_000_000
        publish(self.path, observed_ns=str(instant - 3_000_000_000))
        return self.enterContext(patch.object(time, "time_ns", return_value=instant))

    def test_reservation_exact_age_limits_remain_valid(self):
        self._at_age_limit()
        self.assertEqual(self._paper(), 1)
        self.assertEqual(self._journal(), [("Filled", 3)])

    def test_reservation_checkpoint_advances_during_final_file_read(self):
        self._reservation()

        def advance():
            with closing(sqlite3.connect(self.source_path)) as writer, writer:
                writer.execute("UPDATE decision_checkpoint SET replay_offset=8")

        self._assert_unsent("superseded", lambda: self._late_quote_read(advance))

    def test_reservation_signal_expires_during_final_file_read(self):
        clock = self._at_age_limit()
        publish(self.path)

        def expire():
            clock.return_value += 1

        self._assert_unsent("stale_signal", lambda: self._late_quote_read(expire))

    def test_reservation_signal_expires_during_final_session_check(self):
        clock = self._at_age_limit()
        publish(self.path)

        def expire():
            clock.return_value += 1

        self._assert_unsent("stale_signal", lambda: self._late_session_check(expire))

    def test_reservation_file_quote_expires_during_final_session_check(self):
        self._reservation()
        clock = self.enterContext(
            patch.object(time, "time_ns", return_value=int(self.target.stamp))
        )
        publish(self.path)

        def expire():
            clock.return_value += 3_000_000_001

        self._assert_unsent("stale_quote", lambda: self._late_session_check(expire))

    def test_reservation_native_quote_expires_during_final_session_check(self):
        self._reservation(native=True)
        clock = self.enterContext(patch.object(time, "monotonic_ns", return_value=0))

        def expire():
            clock.return_value = 3_000_000_001

        self._assert_unsent("quote_changed", lambda: self._late_session_check(expire))
