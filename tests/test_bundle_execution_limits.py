"""Cash exposure at the decision close, using real compiled plans and local ledgers."""

from contextlib import closing
from decimal import Decimal
from hashlib import sha256
import json
import os
from pathlib import Path
import sqlite3
import subprocess
from tempfile import TemporaryDirectory
import unittest
from unittest.mock import Mock, patch

from config_strategy_replay_fixture import INSTRUMENTS
from test_bundle_decision import SESSION_SCHEMA, _encode, _plan
from fertile_finance.data_layer.research_catalog import nyse
from fertile_finance.domain.strategy_indicators import BUILTIN_EVALUATOR_ID
from fertile_finance.domain.strategy_plan import canonical_sha256
from fertile_finance.runtime import decision, execution
from fertile_finance.runtime.execution_checks import Halt

A, B, _ = INSTRUMENTS
DAYS = ("2024-03-01", "2024-03-04", "2024-03-05", "2024-03-06", "2024-03-07")


def compile_plan(*, asset="1", gross="1", sleeves=(("rank", 10, "1"),), costs=False):
    bundle = _plan(ranking=True)["bundle"]
    spec = bundle["spec"]
    spec["clock"]["warmup_sessions"] = 1
    spec["factors"]["momentum"]["params"]["lookback_sessions"] = 1
    recipe = spec["recipes"]["topTwo"]
    spec["recipes"] = {name: recipe for name, _, _ in sleeves}
    portfolio = spec["portfolio"]
    portfolio["initial_cash"]["amount"] = "100000"
    portfolio["max_weight_per_asset"] = asset
    portfolio["max_gross_weight"] = gross
    portfolio["sleeves"] = [
        dict(recipe=name, priority=priority, budget_weight=weight)
        for name, priority, weight in sleeves
    ]
    if costs:
        spec["execution"].update(commission_bps="2", slippage_bps="5")
    compiler = os.environ.get("FINANCE_STRATEGY_BIN", "finance-strategy")
    return json.loads(
        subprocess.check_output(
            [compiler, "compile", "--format", "json", "-"],
            input=json.dumps(bundle).encode(),
            timeout=20,
        )
    )


def session(
    plan,
    day,
    *,
    members=(A,),
    cash="100000",
    held=None,
    exited=None,
    pending=(),
    missing=(),
):
    stamp = str(nyse().schedule.at[day, "close"].value)
    sleeves = {}
    symbols = set(members)
    for row in plan["sleeves"]:
        name = row["recipe"]
        shares = (held or {}).get(name, {})
        symbols.update(shares)
        sleeves[name] = {
            "shares": {key: str(qty) for key, qty in shares.items()},
            "sessions_held": dict.fromkeys(shares, "3"),
            "exited": (exited or {}).get(name, []),
        }
    bar: dict[str, str] = dict.fromkeys(("open", "high", "low", "close"), "100")
    bar.update(volume="1000", first_available_ts=stamp)
    return _encode(
        {
            "schema": SESSION_SCHEMA,
            "session": day,
            "warmup": day == DAYS[0],
            "members": sorted(members),
            "bars": dict.fromkeys(sorted(symbols - set(missing)), bar),
            "cash": cash,
            "sleeves": sleeves,
            "pending_reductions": [
                dict(instrument_id=symbol, recipe=recipe, quantity=str(delta))
                for symbol, recipe, delta in pending
            ],
        }
    )


class BundleExecutionLimitsTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory()))
        self.path = self.root / "replay"
        self.db = self.root / decision.STATE_DIRECTORY / decision.DATABASE_NAME

    def consume(self, plan, data):
        self.path.write_bytes(data)
        decision._consume(plan, self.path, self.db, follow=False, stopped=lambda: False)

    def source(self):
        return self.enterContext(closing(sqlite3.connect(self.db)))

    def ledger(self):
        db = self.enterContext(closing(sqlite3.connect(":memory:")))
        execution.initialize(db)
        return db

    def frame(self, plan, **kwargs):
        prefix = session(plan, DAYS[0], members=(A, B))
        data = prefix + session(plan, DAYS[1], **kwargs)
        self.consume(plan, data)
        db = self.source()
        self.assertEqual(execution.checkpoint(db), len(data))
        self.assertEqual(execution.batch(db, len(prefix)), [])
        return db

    def raw(self, db):
        return {
            (symbol, recipe): qty
            for symbol, recipe, qty in db.execute(
                "SELECT instrument_id,recipe,target_shares FROM bundle_decisions WHERE replay_offset=?",
                (execution.checkpoint(db),),
            )
        }

    def net(self, db):
        rows = execution.batch(db, execution.checkpoint(db))
        self.assertEqual([t.symbol for t in rows], sorted({t.symbol for t in rows}))
        return {t.symbol: t.shares for t in rows}

    def paper_policy(self, plan):
        return execution.Limits(
            canonical_sha256(plan), {A: 11, B: 12}, 2000, "100000", 100, 60
        )

    def test_single_asset_cap_preserves_raw_decision_and_limits_both_ledgers(self):
        plan = compile_plan(asset="0.25")
        source = self.frame(plan)
        self.assertEqual(self.raw(source), {(A, "rank"): "1000"})
        self.assertEqual(self.net(source), {A: 250})
        local = self.ledger()
        self.assertEqual(execution.simulate(source, local), 1)
        self.assertEqual(execution.simulate(source, local), 0)
        self.assertEqual(
            local.execute("SELECT target,delta FROM executions").fetchall(),
            [(250, 250)],
        )

        # The selected venue still measures the delta against its own holdings.
        paper = self.ledger()
        broker, market = Mock(), Mock()
        broker.positions.return_value = {11: Decimal(20)}
        broker.tick_size.return_value = Decimal("0.01")
        market.book.return_value = execution.Book(
            Decimal("100"), Decimal("100"), Mock()
        )

        def submit(ref, cid, delta, price, previous, reserve):
            reserve()
            return "Filled", abs(delta)

        broker.submit.side_effect = submit
        stamp = int(nyse().schedule.at[DAYS[1], "close"].value)
        with patch.object(execution.time, "time_ns", return_value=stamp + 1):
            for count in (1, 0):
                self.assertEqual(
                    execution.paper(
                        source, paper, self.paper_policy(plan), broker, market
                    ),
                    count,
                )
        broker.submit.assert_called_once()
        self.assertEqual(
            paper.execute("SELECT previous,target,delta FROM executions").fetchall(),
            [(20, 250, 230)],
        )

    def test_gross_limit_is_shared_by_all_rows_in_the_same_frame(self):
        source = self.frame(compile_plan(gross="0.4"), members=(B, A))
        self.assertEqual(self.raw(source), {(A, "rank"): "500", (B, "rank"): "500"})
        self.assertEqual(self.net(source), {A: 200, B: 200})

    def test_asset_cap_applies_across_overlapping_recipes(self):
        plan = compile_plan(
            asset="0.25", sleeves=(("one", 1, "0.5"), ("two", 1, "0.5"))
        )
        source = self.frame(plan, cash="85000", held={"one": {A: 100}, "two": {A: 50}})
        self.assertEqual(self.raw(source), {(A, "one"): "500", (A, "two"): "500"})
        self.assertEqual(self.net(source), {A: 250})

    def test_retained_shares_only_consume_capacity_once(self):
        source = self.frame(
            compile_plan(gross="0.4"),
            members=(A, B),
            cash="75000",
            held={"rank": {A: 250}},
        )
        # Of the remaining 150 shares, requests 250:500 get 50:100.
        self.assertEqual(self.net(source), {A: 300, B: 100})

    def test_pending_reduction_is_fixed_before_admitting_new_risk(self):
        source = self.frame(
            compile_plan(gross="0.4"),
            members=(A, B),
            cash="70000",
            held={"rank": {A: 300}},
            pending=((A, "rank", -100),),
        )
        self.assertEqual(self.raw(source), {(A, "rank"): "200", (B, "rank"): "500"})
        self.assertEqual(self.net(source), {A: 200, B: 200})

    def test_universe_exit_keeps_explicit_zero_and_frees_capacity(self):
        source = self.frame(
            compile_plan(gross="0.4"),
            members=(B,),
            cash="70000",
            held={"rank": {A: 300}},
        )
        self.assertEqual(self.raw(source), {(A, "rank"): "0", (B, "rank"): "1000"})
        self.assertEqual(self.net(source), {A: 0, B: 400})

    def test_missing_valuation_keeps_exit_without_inventing_a_price_or_buy(self):
        plan = compile_plan(asset="0.25")
        source = self.frame(
            plan, members=(B,), cash="70000", held={"rank": {A: 300}}, missing=(A,)
        )
        self.assertEqual(self.net(source), {A: 0})
        (exit_target,) = execution.batch(source, execution.checkpoint(source))
        self.assertIsNone(exit_target.reference)
        local = self.ledger()
        previous = execution.Target(1, exit_target.plan, A, "1", 300, "100", "1")
        with local:
            execution.journal(local, previous, 0, Decimal(100), "simulated", 300)
        with self.assertRaisesRegex(Halt, "invalid_price"):
            execution.simulate(source, local)
        self.assertEqual(
            local.execute("SELECT target FROM executions").fetchall(), [(300,)]
        )

    def test_unpriced_partial_reduction_survives_without_new_risk(self):
        source = self.frame(
            compile_plan(gross="0.4"),
            members=(A, B),
            cash="70000",
            held={"rank": {A: 300}},
            pending=((A, "rank", -100),),
            missing=(A,),
        )
        self.assertEqual(self.net(source), {A: 200})
        self.assertIsNone(
            execution.batch(source, execution.checkpoint(source))[0].reference
        )

    def test_relaxed_caps_preserve_full_target(self):
        source = self.frame(compile_plan())
        self.assertEqual(self.net(source), {A: 1000})

    def test_close_exposure_does_not_predict_next_session_fees(self):
        source = self.frame(compile_plan(asset="0.25", costs=True))
        self.assertEqual(self.net(source), {A: 250})

    def test_fraction_just_below_one_more_share_rounds_down(self):
        source = self.frame(compile_plan(asset="0.249999999999999999"))
        self.assertEqual(self.net(source), {A: 249})

    def test_equal_priority_uses_budget_ratio_then_stable_instrument_order(self):
        plan = compile_plan(
            gross="0.301", sleeves=(("second", 1, "0.6"), ("first", 1, "0.3"))
        )
        source = self.frame(plan, members=(B, A), exited={"first": [B], "second": [A]})
        self.assertEqual(self.net(source), {A: 101, B: 200})

    def test_higher_priority_is_fixed_before_lower_priority(self):
        # Only one eligible name per sleeve. Half the gross limit is left
        # after the first sleeve receives its entire 15% allocation.
        plan = compile_plan(
            gross="0.3", sleeves=(("second", 2, "0.3"), ("first", 1, "0.15"))
        )
        source = self.frame(plan, members=(A, B), exited={"first": [B], "second": [A]})
        self.assertEqual(
            self.raw(source),
            {
                (A, "first"): "150",
                (B, "first"): "0",
                (A, "second"): "0",
                (B, "second"): "300",
            },
        )
        self.assertEqual(self.net(source), {A: 150, B: 150})

    def test_same_session_exits_do_not_dilute_the_higher_priority_target(self):
        plan = compile_plan(
            gross="0.3", sleeves=(("second", 2, "0.6"), ("first", 1, "0.3"))
        )
        source = self.frame(plan, members=(A, B), exited={"first": [B], "second": [A]})
        self.assertEqual(
            self.raw(source),
            {
                (A, "first"): "300",
                (B, "first"): "0",
                (A, "second"): "0",
                (B, "second"): "600",
            },
        )
        self.assertEqual(self.net(source), {A: 300, B: 0})

    def test_partial_publication_failure_rolls_back_raw_and_executable_rows(self):
        plan = compile_plan(gross="0.4")
        prefix = session(plan, DAYS[0], members=(A, B))
        data = prefix + session(plan, DAYS[1], members=(A, B))
        self.consume(plan, prefix)
        db = self.source()
        db.execute("""CREATE TRIGGER reject_second BEFORE INSERT ON execution_targets
                   WHEN (SELECT count(*) FROM execution_targets) = 1
                   BEGIN SELECT RAISE(ABORT,'second target failed'); END""")
        with self.assertRaisesRegex(sqlite3.IntegrityError, "second target failed"):
            self.consume(plan, data)
        self.assertEqual(execution.checkpoint(db), len(prefix))
        self.assertEqual(
            db.execute("SELECT count(*) FROM bundle_decisions").fetchone(), (0,)
        )
        self.assertEqual(
            db.execute("SELECT count(*) FROM execution_targets").fetchone(), (0,)
        )
        db.execute("DROP TRIGGER reject_second")
        self.consume(plan, data)
        self.consume(plan, data)
        self.assertEqual(self.net(db), {A: 200, B: 200})
        self.assertEqual(
            db.execute("SELECT count(*) FROM bundle_decisions").fetchone(), (2,)
        )

    def test_retired_sleeve_exits_while_another_keeps_the_same_instrument(self):
        plan = compile_plan(asset="0.25", sleeves=(("out", 1, "0"), ("in", 2, "0.8")))
        source = self.frame(plan, cash="80000", held={"out": {A: 200}})
        self.assertEqual(self.raw(source), {(A, "out"): "0", (A, "in"): "800"})
        self.assertEqual(self.net(source), {A: 250})

    def test_reduction_to_cap_is_preserved_even_without_new_claims(self):
        source = self.frame(
            compile_plan(asset="0.25"), cash="60000", held={"rank": {A: 400}}
        )
        self.assertEqual(self.raw(source), {(A, "rank"): "250"})
        self.assertEqual(self.net(source), {A: 250})

    def test_one_frame_across_multiple_execution_pages_keeps_explicit_zeros(self):
        plan = compile_plan(gross="0.4")
        symbols = tuple(f"S{index:03}.XNYS" for index in range(260))
        data = b"".join(session(plan, day, members=symbols) for day in DAYS[:2])
        self.consume(plan, data)
        db = self.source()
        expected = dict.fromkeys(symbols, 0)
        expected.update(dict.fromkeys(symbols[:2], 200))
        self.assertEqual(self.net(db), expected)
        ledger = self.ledger()
        self.assertEqual(execution.simulate(db, ledger), 2)
        self.assertEqual(
            dict(ledger.execute("SELECT instrument,target FROM executions")), expected
        )

    def _check_damaged_second_frame(self, symbols):
        plan = compile_plan(gross="0.4")
        raw = [session(plan, day, members=symbols) for day in DAYS[:3]]
        self.consume(plan, b"".join(raw))
        db = self.source()
        first = len(raw[0]) + len(raw[1])
        second = execution.checkpoint(db)
        counts = "SELECT replay_offset,count(*) FROM executions GROUP BY 1 ORDER BY 1"
        for symbol, shares in (
            (symbols[0], "invalid"),
            (symbols[0], "201"),
            (symbols[-1], "invalid"),
            (symbols[-1], "201"),
        ):
            with self.subTest(symbol=symbol, shares=shares):
                ledger = self.ledger()
                db.execute(
                    "UPDATE execution_targets SET shares=? WHERE replay_offset=? AND instrument_id=?",
                    (shares, second, symbol),
                )
                try:
                    with self.assertRaisesRegex(Halt, "inconsistent_bundle_frame"):
                        execution.simulate(db, ledger)
                    self.assertEqual(
                        ledger.execute(counts).fetchall(), [(first, len(symbols))]
                    )
                finally:
                    db.rollback()
                # The repaired frame has unchanged targets. Only it needs journaling.
                self.assertEqual(execution.simulate(db, ledger), 0)
                self.assertEqual(
                    ledger.execute(counts).fetchall(),
                    [(first, len(symbols)), (second, len(symbols))],
                )
                self.assertEqual(execution.simulate(db, ledger), 0)

    def test_bad_next_frame_does_not_undo_the_previous_frame(self):
        self._check_damaged_second_frame((A, B))

    def test_bad_next_frame_across_pages_preserves_the_previous_frame(self):
        self._check_damaged_second_frame(tuple(f"S{i:03}.XNYS" for i in range(260)))

    def legacy_write(self, plan, index):
        """A pre-upgrade Bundle writer publishes the raw quantity and no limit proof."""
        self.db.parent.mkdir(parents=True, exist_ok=True)
        db = self.source()
        db.executescript("""
            CREATE TABLE IF NOT EXISTS decision_checkpoint(
                id INTEGER PRIMARY KEY, plan_sha256 TEXT, replay_offset INTEGER, replay_sha256 TEXT);
            CREATE TABLE IF NOT EXISTS bundle_decisions(
                replay_offset INTEGER, plan_sha256 TEXT, session TEXT, signal_ts TEXT, recipe TEXT,
                instrument_id TEXT, target_shares TEXT, reason TEXT,
                PRIMARY KEY (replay_offset, recipe, instrument_id));
            CREATE TABLE IF NOT EXISTS execution_targets(
                replay_offset INTEGER, plan_sha256 TEXT, instrument_id TEXT, signal_ns TEXT,
                shares TEXT, reference TEXT, available_ns TEXT,
                PRIMARY KEY (replay_offset, instrument_id)) WITHOUT ROWID;
        """)
        data = b"".join(session(plan, day) for day in DAYS[: index + 1])
        digest = canonical_sha256(plan)
        identity = canonical_sha256(
            {"plan_sha256": digest, "indicator_evaluator": BUILTIN_EVALUATOR_ID}
        )
        stamp = str(nyse().schedule.at[DAYS[index], "close"].value)
        with db:
            db.execute(
                "INSERT OR REPLACE INTO decision_checkpoint VALUES (1,?,?,?)",
                (identity, len(data), sha256(data).hexdigest()),
            )
            db.execute(
                "INSERT INTO bundle_decisions VALUES (?,?,?,?,?,?,?,?)",
                (
                    len(data),
                    digest,
                    DAYS[index],
                    stamp,
                    "rank",
                    A,
                    "1000",
                    "target_weight",
                ),
            )
            db.execute(
                "INSERT INTO execution_targets VALUES (?,?,?,?,?,?,?)",
                (len(data), digest, A, stamp, "1000", "100", stamp),
            )
        return db, data

    def test_legacy_targets_are_audit_only_even_before_decision_restart(self):
        plan = compile_plan(asset="0.25")
        db, data = self.legacy_write(plan, 1)
        self.assertEqual(self.raw(db), {(A, "rank"): "1000"})
        self.assertEqual(execution.batch(db, len(data)), [])
        local = self.ledger()
        self.assertEqual(execution.simulate(db, local), 0)
        self.assertEqual(
            local.execute("SELECT count(*) FROM executions").fetchone(), (0,)
        )

        # Reconcile an earlier uncertain order, even though the latest frame is skipped.
        paper = self.ledger()
        prior = execution.Target(1, canonical_sha256(plan), A, "1", 3, "100", "1")
        with paper:
            execution.journal(paper, prior, 0, Decimal(100), "pending", None, 11)
        broker, market = Mock(), Mock()
        broker.reconcile.return_value = ("Filled", 3)
        self.assertEqual(
            execution.paper(db, paper, self.paper_policy(plan), broker, market), 0
        )
        broker.reconcile.assert_called_once_with(prior.key(), 11, 3)
        broker.submit.assert_not_called()
        market.book.assert_not_called()
        self.assertEqual(
            paper.execute("SELECT status,filled FROM executions").fetchall(),
            [("Filled", 3)],
        )

    def test_partial_or_changed_frame_cannot_publish_a_buy_without_its_reduction(self):
        plan = compile_plan(gross="0.4")
        db = self.frame(plan, members=(B,), held={"rank": {A: 300}}, cash="70000")
        offset = execution.checkpoint(db)
        self.assertEqual(self.net(db), {A: 0, B: 400})
        for mutation in (
            "UPDATE execution_targets SET plan_sha256='mismatch' WHERE instrument_id=?",
            "UPDATE execution_targets SET shares='300' WHERE instrument_id=?",
            "DELETE FROM execution_targets WHERE instrument_id=?",
        ):
            with self.subTest(mutation=mutation):
                db.execute(mutation, (A,))
                try:
                    with self.assertRaisesRegex(Halt, "inconsistent_bundle_frame"):
                        execution.batch(db, offset)
                    local = self.ledger()
                    with self.assertRaisesRegex(Halt, "inconsistent_bundle_frame"):
                        execution.simulate(db, local)
                    self.assertEqual(
                        local.execute("SELECT count(*) FROM executions").fetchone(),
                        (0,),
                    )
                    broker, market = Mock(), Mock()
                    with self.assertRaisesRegex(Halt, "inconsistent_bundle_frame"):
                        execution.paper(
                            db, self.ledger(), self.paper_policy(plan), broker, market
                        )
                    broker.positions.assert_not_called()
                    broker.submit.assert_not_called()
                    market.book.assert_not_called()
                finally:
                    db.rollback()
        self.assertEqual(self.net(db), {A: 0, B: 400})

    def test_other_plan_and_unknown_version_are_ignored_in_current_schema(self):
        db = self.frame(compile_plan(asset="0.25"))
        self.assertEqual(self.net(db), {A: 250})
        for column, value in (("plan_sha256", "b" * 64), ("limits_version", 2)):
            db.execute(f"UPDATE bundle_execution_frames SET {column}=?", (value,))
            self.assertEqual(execution.batch(db, execution.checkpoint(db)), [])
            db.rollback()
        self.assertEqual(self.net(db), {A: 250})

    def test_upgrade_and_rollback_skip_unverified_rows_between_verified_frames(self):
        plan = compile_plan(asset="0.25")
        db, old = self.legacy_write(plan, 1)
        self.consume(plan, old)
        self.assertEqual(execution.batch(db, len(old)), [])
        current = old + session(plan, DAYS[2])
        self.consume(plan, current)
        self.assertEqual(self.net(db), {A: 250})
        self.assertEqual(execution.batch(db, len(old)), [])
        _, rollback = self.legacy_write(plan, 3)
        self.assertEqual(execution.batch(db, len(rollback)), [])
        latest = rollback + session(plan, DAYS[4])
        self.consume(plan, latest)
        self.assertEqual(self.net(db), {A: 250})
        local = self.ledger()
        self.assertEqual(execution.simulate(db, local), 1)
        self.assertEqual(
            local.execute(
                "SELECT replay_offset,target FROM executions ORDER BY replay_offset"
            ).fetchall(),
            [(len(current), 250), (len(latest), 250)],
        )
        self.assertEqual(
            db.execute(
                "SELECT shares FROM execution_targets ORDER BY replay_offset"
            ).fetchall(),
            [("1000",), ("250",), ("1000",), ("250",)],
        )

    def test_other_plan_cannot_certify_legacy_frame(self):
        self.assert_unverified(version=1, wrong_plan=True)

    def test_unknown_version_cannot_certify_legacy_frame(self):
        self.assert_unverified(version=2, wrong_plan=False)

    def assert_unverified(self, *, version, wrong_plan):
        plan = compile_plan(asset="0.25")
        db, old = self.legacy_write(plan, 1)
        db.execute("""CREATE TABLE bundle_execution_frames(
            replay_offset INTEGER PRIMARY KEY, plan_sha256 TEXT NOT NULL, limits_version INTEGER NOT NULL)""")
        digest = "b" * 64 if wrong_plan else canonical_sha256(plan)
        with db:
            db.execute(
                "INSERT INTO bundle_execution_frames VALUES(?,?,?)",
                (len(old), digest, version),
            )
        self.assertEqual(execution.batch(db, len(old)), [])

    def test_missing_only_exit_stops_before_later_buy_and_resumes(self):
        plan = compile_plan(gross="0.4")
        parts = [
            session(plan, DAYS[0], members=(A, B)),
            session(plan, DAYS[1], members=(A,)),
            session(plan, DAYS[2], members=(), cash="60000", held={"rank": {A: 400}}),
            session(plan, DAYS[3], members=(B,)),
            session(plan, DAYS[4], members=(B,)),
        ]
        self.consume(plan, b"".join(parts))
        db = self.source()
        start, exit_at = len(parts[0] + parts[1]), len(b"".join(parts[:3]))
        row = db.execute(
            "SELECT * FROM execution_targets WHERE replay_offset=?", (exit_at,)
        ).fetchone()
        self.assertEqual((row[2], row[4]), (A, "0"))
        with db:
            db.execute(
                "DELETE FROM execution_targets WHERE replay_offset=?", (exit_at,)
            )
        ledger = self.ledger()
        history = "SELECT instrument,target FROM executions ORDER BY replay_offset"
        for _ in range(2):
            with self.assertRaisesRegex(Halt, "inconsistent_bundle_frame"):
                execution.simulate(db, ledger)
            self.assertEqual(ledger.execute(history).fetchall(), [(A, 400)])
        # The bad frame lies outside either explicitly requested interval.
        self.assertEqual(execution.simulate(db, ledger, end=start), 0)
        self.assertEqual(self.net(db), {B: 400})
        with db:
            db.execute("INSERT INTO execution_targets VALUES(?,?,?,?,?,?,?)", row)
        self.assertEqual(execution.simulate(db, ledger), 2)
        self.assertEqual(
            ledger.execute(history).fetchall(), [(A, 400), (A, 0), (B, 400)]
        )
        self.assertEqual(execution.simulate(db, ledger), 0)

    def test_missing_entire_frame_after_exact_page_or_wide_frame(self):
        plan = compile_plan(gross="0.4")
        for size in (256, 260):
            with self.subTest(size=size):
                symbols = tuple(f"S{i:03}.XNYS" for i in range(size))
                data = [session(plan, day, members=symbols) for day in DAYS[:3]]
                path = self.root / str(size)
                path.mkdir()
                replay = path / "replay"
                replay.write_bytes(b"".join(data))
                store = path / decision.STATE_DIRECTORY / decision.DATABASE_NAME
                decision._consume(
                    plan, replay, store, follow=False, stopped=lambda: False
                )
                db = self.enterContext(closing(sqlite3.connect(store)))
                offset = execution.checkpoint(db)
                db.execute(
                    "DELETE FROM execution_targets WHERE replay_offset=?", (offset,)
                )
                ledger = self.ledger()
                with self.assertRaisesRegex(Halt, "inconsistent_bundle_frame"):
                    execution.simulate(db, ledger)
                counts = "SELECT count(*) FROM executions"
                self.assertEqual(ledger.execute(counts).fetchone(), (size,))
                db.rollback()
                self.assertEqual(execution.simulate(db, ledger), 0)
                self.assertEqual(ledger.execute(counts).fetchone(), (2 * size,))

    def test_missing_latest_targets_reconcile_before_rejecting_paper_frame(self):
        plan = compile_plan(asset="0.25")
        db = self.frame(plan, members=(A, B))
        db.execute("DELETE FROM execution_targets")
        with self.assertRaisesRegex(Halt, "inconsistent_bundle_frame"):
            execution.batch(db, execution.checkpoint(db))
        ledger = self.ledger()
        prior = execution.Target(1, canonical_sha256(plan), A, "1", 3, "100", "1")
        with ledger:
            execution.journal(ledger, prior, 0, Decimal(100), "pending", None, 11)
        broker, market = Mock(), Mock()
        broker.reconcile.return_value = ("Filled", 3)
        with self.assertRaisesRegex(Halt, "inconsistent_bundle_frame"):
            execution.paper(db, ledger, self.paper_policy(plan), broker, market)
        broker.reconcile.assert_called_once_with(prior.key(), 11, 3)
        broker.positions.assert_not_called()
        broker.submit.assert_not_called()
        market.book.assert_not_called()
        self.assertEqual(
            ledger.execute("SELECT status,filled FROM executions").fetchall(),
            [("Filled", 3)],
        )
        with self.assertRaisesRegex(Halt, "inconsistent_bundle_frame"):
            execution.simulate(db, self.ledger(), market=market)
        market.book.assert_not_called()

    def test_registered_noop_only_accepts_the_empty_digest(self):
        plan = compile_plan()
        db = self.frame(plan, members=())
        offset = execution.checkpoint(db)
        self.assertEqual(execution.batch(db, offset), [])
        self.assertEqual(execution.simulate(db, self.ledger()), 0)
        db.execute(
            "INSERT INTO bundle_execution_frames VALUES(?,?,1,?)",
            (offset, canonical_sha256(plan), sha256(b"").hexdigest()),
        )
        self.assertEqual(execution.batch(db, offset), [])
        self.assertEqual(execution.simulate(db, self.ledger()), 0)
        db.execute("UPDATE bundle_execution_frames SET targets_sha256=?", ("a" * 64,))
        with self.assertRaisesRegex(Halt, "inconsistent_bundle_frame"):
            execution.batch(db, offset)

    def test_unknown_version_or_other_plan_with_no_targets_is_not_executable(self):
        db = self.frame(compile_plan())
        offset = execution.checkpoint(db)
        for column, value in (("plan_sha256", "b" * 64), ("limits_version", 2)):
            with self.subTest(column=column):
                db.execute("DELETE FROM execution_targets")
                db.execute(f"UPDATE bundle_execution_frames SET {column}=?", (value,))
                self.assertEqual(execution.batch(db, offset), [])
                self.assertEqual(execution.simulate(db, self.ledger()), 0)
                db.rollback()

    def test_extra_targets_cannot_hide_in_another_plan(self):
        plan = compile_plan(asset="0.25")
        db = self.frame(plan, members=(A, B))
        offset = execution.checkpoint(db)
        for other in (canonical_sha256(plan), "b" * 64):
            for symbol in ("A.XNYS", "ZZZ.XNYS"):
                with self.subTest(other=other, symbol=symbol):
                    db.execute(
                        """INSERT INTO execution_targets
                           SELECT replay_offset,?, ?,signal_ns,'1',reference,available_ns
                           FROM execution_targets WHERE instrument_id=?""",
                        (other, symbol, A),
                    )
                    try:
                        with self.assertRaisesRegex(Halt, "inconsistent_bundle_frame"):
                            execution.batch(db, offset)
                        ledger = self.ledger()
                        with self.assertRaisesRegex(Halt, "inconsistent_bundle_frame"):
                            execution.simulate(db, ledger)
                        self.assertEqual(
                            ledger.execute(
                                "SELECT count(*) FROM executions"
                            ).fetchone(),
                            (0,),
                        )
                    finally:
                        db.rollback()

    def test_replacing_every_target_plan_is_detected_by_the_original_decision(self):
        db = self.frame(compile_plan(), members=(A, B))
        db.execute("UPDATE execution_targets SET plan_sha256=?", ("b" * 64,))
        with self.assertRaisesRegex(Halt, "inconsistent_bundle_frame"):
            execution.batch(db, execution.checkpoint(db))
