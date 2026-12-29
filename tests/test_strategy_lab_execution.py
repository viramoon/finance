"""Isolated Strategy Lab to execution ledger. No real accounts or SDK sessions."""

from contextlib import closing
from datetime import date, timedelta
from decimal import Decimal
from hashlib import sha256
import os
from types import SimpleNamespace
from pathlib import Path
import sqlite3
import tempfile
import time
import unittest
from unittest.mock import Mock, patch

from fertile_finance.runtime import strategy_lab_execution as worker
from fertile_finance.runtime.strategy_lab import Refused, dispatch, load, store
from fertile_finance.runtime.strategy_lab_setup import register
from test_strategy_lab import config, series

SECOND = 10**9
DAY = 86400 * SECOND


def prepare(root, *, stop="0.1", instrument: str | None = "BTCUSDT"):
    """One offline synthetic fixture ending on the UTC day before the test clock."""
    cfg = config(stop_loss=stop)
    book = dict(
        schema="strategy-lab.v1",
        documents=[],
        factors=[
            dict(id=k, version="1", title=k, summary="", formula="x")
            for k in ("one", "two")
        ],
        strategies=[
            dict(
                id="pair",
                version="1",
                factor_ids=["one", "two"],
                config=cfg,
                title="Example",
                summary="Example",
            )
        ],
        links=[
            {
                "from": "strategy:pair@1",
                "to": f"factor:{k}@1",
                "relation": "uses",
                "anchor": "",
            }
            for k in ("one", "two")
        ],
    )
    rows = series(100, 98, 102, 105, 97, 106, 98, 104, 105, 92, 103, 104, 98)
    now = time.time_ns()
    day = date(1970, 1, 1) + timedelta(days=now // DAY)
    for i, row in enumerate(rows):
        row["date"] = (day - timedelta(days=len(rows) - i)).isoformat()
    panel = dict(
        schema="strategy-panel.v1",
        id="fixture",
        version="1",
        annual_periods=365,
        partition="development",
        provenance="synthetic",
        factor_versions={"one": "1", "two": "1"},
        rows=rows,
    )
    store(root, "catalog.json", book)
    register(root, panel, instrument=instrument)
    identity = dict(strategy_id="pair", version="1")
    run = dispatch(root, "backtest", dict(identity, config=cfg))
    return dict(
        identity,
        schema="strategy-execution.v1",
        run_id=run["run_id"],
        channel="simulate",
        instrument="BTCUSDT",
        lot_size="0.001",
        equity="1000",
        expires_ns=str(now + 2 * DAY),
        max_shares=20000,
        max_order_usd="1100",
        max_deviation_bps=500,
        max_signal_age_seconds=86400,
        max_session_buys=1,
        max_session_buy_usd="1000",
    )


def quote(root, price="100", *, offset=0):
    row = dict(
        bid=price,
        ask=price,
        bid_size="20",
        ask_size="20",
        realtime=True,
        observed_ns=str(time.time_ns() + offset),
    )
    store(
        root,
        "execution-quote.json",
        dict(source="lab_sim", quotes={"BTCUSDT": row}),
        replace=True,
    )


def confirm(view):
    return {
        k: view[k]
        for k in ("channel", "strategy_id", "version", "run_id", "binding_revision")
    } | {"confirm": True}


class ExecutionTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.clock = self.enterContext(
            patch.object(time, "time_ns", return_value=18276 * DAY + 120 * SECOND)
        )
        self.enterContext(patch.dict(os.environ, {}, clear=True))
        self.gateway = self.enterContext(
            patch(
                "fertile_finance.runtime.paper_gateway.Gateway",
                side_effect=AssertionError("network forbidden"),
            )
        )
        self.spec = prepare(self.root)

    def call(self, action="execution", request=None):
        return dispatch(self.root, action, request or {})

    def arm(self):
        view = worker.bind(self.root, self.spec)
        return self.call("execution-start", confirm(view))

    def records(self):
        (db_path,) = self.root.glob("simulate-*.sqlite3")
        with closing(sqlite3.connect(db_path)) as db:
            return db.execute(
                "SELECT instrument,target,previous,price,status FROM executions ORDER BY replay_offset"
            ).fetchall()

    def test_unbound_and_no_start_from_signal_permission_or_old_confirmation(self):
        self.assertEqual(self.call()["status"], "unbound")
        view = worker.bind(self.root, self.spec)
        self.assertFalse(self.call("catalog")["can_activate"])
        token = confirm(view)
        for extra in (
            {"confirm": False},
            {"run_id": "0" * 64},
            {"equity": "123"},
            {"binding_revision": "a" * 64},
            {"channel": "paper"},
        ):
            with self.assertRaises(Refused):
                self.call("execution-start", token | extra)
        started = self.call("execution-start", token)
        self.assertTrue(started["enabled"])
        self.assertNotEqual(token["binding_revision"], started["binding_revision"])
        stopped = self.call("execution-stop", confirm(started))
        self.assertFalse(stopped["enabled"])
        with self.assertRaises(Refused):
            self.call("execution-start", token)
        quote(self.root)
        self.assertEqual(worker.run_once(self.root)["status"], "stopped")
        self.assertFalse(list(self.root.glob("simulate-*.sqlite3")))

    def test_real_simulator_entry_stop_and_idempotent_receipts(self):
        self.arm()
        quote(self.root)
        entered = worker.run_once(self.root)
        self.assertEqual(entered["last_receipt"]["status"], "simulated")
        self.assertEqual(self.records(), [("BTCUSDT", 10000, 0, "0.100", "simulated")])
        self.assertEqual(worker.run_once(self.root), entered)
        self.clock.return_value += SECOND
        quote(self.root, "89")
        exited = worker.run_once(self.root)
        self.assertFalse(exited["enabled"])
        self.assertEqual(exited["last_receipt"]["phase"], "stop")
        self.assertEqual(worker.run_once(self.root), exited)
        self.assertEqual(
            self.records()[-1], ("BTCUSDT", 0, 10000, "0.089", "simulated")
        )
        self.assertEqual(len(self.records()), 2)
        self.assertEqual(
            len(list((self.root / "execution-receipts").glob("*.json"))), 2
        )
        with self.assertRaises(Refused):
            worker.bind(self.root, self.spec)
        self.gateway.assert_not_called()

    def test_regular_close_and_no_entry_after_terminal(self):
        self.arm()
        quote(self.root)
        worker.run_once(self.root)
        self.clock.return_value = (
            self.clock.return_value // DAY + 1
        ) * DAY - 59 * SECOND
        quote(self.root)
        closed = worker.run_once(self.root)
        self.assertEqual(closed["last_receipt"]["phase"], "close")
        self.assertFalse(closed["ready"])
        self.assertEqual(self.records()[-1][1], 0)

    def test_stop_does_not_liquidate_or_forget_open_risk(self):
        self.arm()
        quote(self.root)
        entered = worker.run_once(self.root)
        stopped = self.call("execution-stop", confirm(entered))
        self.assertFalse(stopped["enabled"])
        self.assertEqual(stopped["status"], "reconcile_required")
        self.assertEqual(worker.run_once(self.root), stopped)
        self.assertEqual(len(self.records()), 1)

    def test_stale_quote_cannot_be_replayed_after_recovery(self):
        self.arm()
        quote(self.root, offset=-4 * SECOND)
        blocked = worker.run_once(self.root)
        self.assertEqual(blocked["status"], "blocked")
        quote(self.root)
        self.assertEqual(worker.run_once(self.root), blocked)
        self.assertFalse(list(self.root.glob("simulate-*.sqlite3")))

    def test_late_signal_is_not_retimed(self):
        self.arm()
        self.clock.return_value += DAY
        quote(self.root)
        self.assertFalse(self.call()["enabled"])
        self.assertEqual(worker.run_once(self.root)["status"], "blocked")

    def test_changed_review_and_order_risk_fail_closed(self):
        self.spec["max_order_usd"] = "100"
        self.arm()
        quote(self.root)
        self.assertEqual(worker.run_once(self.root)["status"], "blocked")
        self.assertFalse(list(self.root.glob("simulate-*.sqlite3")))

    def test_panel_rebinding_revokes_armed_run(self):
        self.arm()
        old = load(self.root / "binding.json")
        store(self.root, "binding.json", dict(old, generation="changed"), replace=True)
        quote(self.root)
        self.assertEqual(worker.run_once(self.root)["status"], "blocked")
        self.assertFalse(list(self.root.glob("simulate-*.sqlite3")))

    def test_unsupported_channels_and_underlyings(self):
        for override in (
            dict(channel="live"),
            dict(channel="paper"),
            dict(instrument="SYN.XNYS", lot_size="1"),
            dict(expires_ns=str(time.time_ns() - 1)),
            dict(max_signal_age_seconds=1),
        ):
            with self.assertRaises(Refused):
                worker.bind(self.root, self.spec | override)
        self.gateway.assert_not_called()

    def test_no_implicit_instrument_or_cross_asset_mapping(self):
        for instrument in (None, "SYN.XNYS"):
            spec = prepare(self.root, instrument=instrument)
            with self.assertRaises(Refused):
                worker.bind(self.root, spec)
        self.gateway.assert_not_called()

    def _paper(self):
        # No SDK import, local sockets, gateway or real calendar in this test.
        instrument = "SYN.XNYS"
        spec = prepare(self.root, instrument=instrument)
        opened = time.time_ns() - SECOND

        def calendar(start, end):
            return [
                SimpleNamespace(
                    day=start + timedelta(days=i),
                    opens=opened + (i - 14) * DAY,
                    closes=opened + (i - 14) * DAY + 6 * 3600 * SECOND,
                )
                for i in range((end - start).days + 1)
            ]

        self.enterContext(patch.object(worker, "_equity_sessions", calendar))
        account = "DU" + str(7)
        os.environ.update(
            FERTILE_ENABLE_ACCOUNTS="1",
            IB_ALLOWED_ACCOUNT=account,
            IB_ACCOUNT_MODE="paper",
            FERTILE_DATA_ROOT=str(self.root),
        )
        directory = self.root / "finance-state/decisions"
        directory.mkdir(parents=True, mode=0o700)
        store(self.root, "execution-grant.json", {"synthetic": True})
        grant = sha256((self.root / "execution-grant.json").read_bytes()).hexdigest()
        feed = SimpleNamespace(
            digest=grant,
            book=lambda symbol: worker.execution.Book(
                Decimal("100"), Decimal("100"), lambda: None
            ),
        )
        self.enterContext(
            patch.object(worker.pretrade_quotes.Equity, "open", return_value=feed)
        )
        spec.update(
            channel="paper",
            instrument=instrument,
            lot_size="1",
            contract_id=17,
            account_sha256=sha256(account.encode()).hexdigest(),
            quote_sha256=grant,
            data_root_sha256=sha256(str(self.root).encode()).hexdigest(),
        )
        plan = worker.bind(self.root, spec, preview=True)
        limits = worker._risk(spec, plan["plan_sha256"])
        store(self.root, "execution-policy.json", vars(limits))
        view = worker.bind(self.root, spec)
        broker = Mock()
        broker.positions.return_value = {}
        broker.tick_size.return_value = Decimal("0.01")

        def submit(ref, cid, delta, price, previous, reserve):
            reserve().check_fresh()
            return "Filled", abs(delta)

        broker.submit.side_effect = submit
        self.gateway.side_effect = None
        self.gateway.return_value.__enter__.return_value = broker
        return view, broker

    def test_paper_requires_separate_authority_and_guarded_target(self):
        view, broker = self._paper()
        os.environ.pop("FERTILE_ENABLE_ACCOUNTS")
        with self.assertRaises(Refused):
            self.call("execution-start", confirm(view))
        os.environ["FERTILE_ENABLE_ACCOUNTS"] = "1"
        self.call("execution-start", confirm(view))
        self.gateway.assert_not_called()
        result = worker.run_once(self.root)
        self.assertEqual(result["last_receipt"]["status"], "filled")
        broker.submit.assert_called_once()
        self.assertEqual(broker.submit.call_args.args[1:5], (17, 10, Decimal("100"), 0))

    def test_wrong_paper_account_or_revocation_never_opens_gateway(self):
        view, _ = self._paper()
        self.call("execution-start", confirm(view))
        os.environ["IB_ALLOWED_ACCOUNT"] = "DU" + str(8)
        self.assertEqual(worker.run_once(self.root)["status"], "blocked")
        self.gateway.assert_not_called()

    def test_unexpected_paper_position_blocks_without_adopting_it(self):
        view, broker = self._paper()
        broker.positions.return_value = {17: 3}
        self.call("execution-start", confirm(view))
        self.assertEqual(worker.run_once(self.root)["status"], "reconcile_required")
        broker.submit.assert_not_called()

    def test_crash_after_commit_blocks_replay(self):
        self.arm()
        quote(self.root)
        original = worker._consume

        def crash(*args):
            original(*args)
            raise OSError("synthetic interruption")

        with patch.object(worker, "_consume", crash):
            interrupted = worker.run_once(self.root)
        self.assertEqual(interrupted["status"], "reconcile_required")
        self.assertEqual(interrupted["last_receipt"]["status"], "pending")
        self.assertEqual(worker.run_once(self.root), interrupted)
        self.assertEqual(len(self.records()), 1)

    def test_stop_recovers_full_precision_internal_basis(self):
        self.spec["lot_size"] = "0.0010000000000000"
        self.arm()
        quote(self.root, "100.0000000000000000")
        self.assertEqual(worker.run_once(self.root)["status"], "executed")
        self.assertEqual(self.records()[0][1], 10000)
        self.assertGreater(len(self.records()[0][3]), 28)
        self.clock.return_value += SECOND
        quote(self.root, "89")
        self.assertEqual(worker.run_once(self.root)["last_receipt"]["phase"], "stop")
        self.assertEqual(self.records()[-1][1], 0)

    def test_nonzero_low_digits_survive_until_stop(self):
        self.spec["lot_size"] = "0.0010000000000001"
        self.arm()
        quote(self.root, "100.0000000000000001")
        self.assertEqual(worker.run_once(self.root)["status"], "executed")
        value = self.records()[0][3]
        self.assertGreater(len(value.rstrip("0")), 28)
        self.assertEqual(
            worker._basis(value), Decimal("0.10000000000001000010000000000001")
        )
        self.clock.return_value += SECOND
        quote(self.root, "90.0000000000000001")
        self.assertEqual(worker.run_once(self.root)["status"], "executed")
        self.assertEqual(len(self.records()), 1)
        self.clock.return_value += SECOND
        quote(self.root, "90.0000000000000000")
        self.assertEqual(worker.run_once(self.root)["last_receipt"]["phase"], "stop")

    def test_basis_bound_does_not_relax_external_money_contract(self):
        for raw in ("-1", "1e2", "0", "0." + "2" * 56, "01", "nan", "1."):
            with self.subTest(raw=raw), self.assertRaises(Refused):
                worker._basis(raw)
        self.assertEqual(worker._basis("0." + "1" * 55), Decimal("0." + "1" * 55))
        with self.assertRaises(worker.Halt):
            worker.money("0." + "1" * 55)

    def _other_window(self):
        state = load(self.root / worker.EXECUTION_STATE)
        _, path, _, _ = worker._paper_authority(self.root, state)
        with worker._ledger(path) as db:
            for i, (before, after) in enumerate(((0, 10), (10, 0)), 1):
                t = worker.execution.Target(
                    i, "a" * 64, "SYN.XNYS", str(i), after, "100", str(i)
                )
                worker.execution.journal(
                    db, t, before, Decimal("100"), "Filled", 10, 17
                )
            db.commit()
        return path

    def test_flat_previous_account_window_rejected_by_bind(self):
        _, broker = self._paper()
        state = load(self.root / worker.EXECUTION_STATE)
        path = self._other_window()
        with self.assertRaises(Refused):
            worker.bind(self.root, state["plan"]["spec"])
        self.assertEqual(load(self.root / worker.EXECUTION_STATE), state)
        with closing(sqlite3.connect(path)) as db:
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM executions").fetchone(), (2,)
            )
        broker.submit.assert_not_called()
        self.gateway.assert_not_called()

    def test_ledger_changed_after_binding_never_marks_pending(self):
        view, broker = self._paper()
        self.call("execution-start", confirm(view))
        path = self._other_window()
        result = worker.run_once(self.root)
        self.assertEqual(result["status"], "blocked")
        self.assertEqual(result["last_receipt"]["status"], "blocked")
        self.assertEqual(worker.run_once(self.root), result)
        with closing(sqlite3.connect(path)) as db:
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM executions").fetchone(), (2,)
            )
        broker.submit.assert_not_called()
        self.gateway.assert_not_called()
