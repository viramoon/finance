"""Synthetic Live session. No actual broker connection, credentials or orders."""

from contextlib import closing
from decimal import Decimal
from importlib.util import find_spec
import json
import os
from pathlib import Path
import sqlite3
import subprocess
import sys
from tempfile import TemporaryDirectory
import time
from types import SimpleNamespace
import unittest
from unittest.mock import call, patch

from fertile_finance.runtime import execution, live_execution, paper_gateway, trial
from fertile_finance.runtime.execution_checks import Halt
from fertile_finance.runtime.execution_layer import Book
import test_target_execution as fixtures

ACCOUNT = fixtures.ACCOUNT[1:]
PLAN = fixtures.PLAN
SYMBOL = fixtures.SYMBOL


class LiveTests(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.private = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.policy = self.private / "policy"
        self.plan = self.private / "plan"
        self.limits = execution.Limits(PLAN, {SYMBOL: 37}, 5, "100", 100, 90, 2, "200")
        self.policy.write_text(json.dumps(vars(self.limits)))
        self.policy.chmod(0o600)
        self.env = dict(
            FERTILE_DATA_ROOT=str(self.root),
            FERTILE_MARKET_SOURCE="ib",
            IB_ALLOWED_ACCOUNT=ACCOUNT,
            IB_ACCOUNT_MODE="live",
            IB_LIVE_GATEWAY_ADDRESS="127.0.0.1:4004",
        )
        self.enterContext(patch.dict(os.environ, self.env, clear=True))
        self.channel = live_execution.Live(self.policy)

    def arm(self, **changes):
        read, write = os.pipe()
        self.addCleanup(os.close, read)
        sender = self.enterContext(os.fdopen(write, "wb", buffering=0))
        grant = dict(
            action="authorize_live_orders",
            account=ACCOUNT,
            plan_sha256=PLAN,
            policy_sha256=self.channel.digest,
            issued_ns=time.time_ns(),
        )
        grant.update(changes)
        sender.write((json.dumps(grant) + "\n").encode())
        self.channel.authorize(read)
        return sender

    def test_live_requires_explicit_dedicated_connection_before_sdk(self):
        with patch.object(paper_gateway, "_native") as sdk:
            for invalid in [
                dict(IB_ACCOUNT_MODE="paper"),
                dict(IB_ALLOWED_ACCOUNT=fixtures.ACCOUNT),
                dict(FERTILE_MARKET_SOURCE="replay"),
                dict(IB_LIVE_GATEWAY_ADDRESS=""),
                dict(IB_PAPER_GATEWAY_ADDRESS="127.0.0.1:4003"),
                dict(IB_GATEWAY_ADDRESS="127.0.0.1:4004"),
                *(
                    dict(IB_LIVE_GATEWAY_ADDRESS=f"127.0.0.1:{p}")
                    for p in [4001, 4002, 4003]
                ),
            ]:
                with patch.dict(os.environ, invalid), self.assertRaises(Halt):
                    live_execution.Live(self.policy)
            with self.assertRaisesRegex(Halt, "paper_account_required"):
                paper_gateway.Gateway(ACCOUNT)
            sdk.assert_not_called()

    def test_approval_is_temporary_specific_and_revocable(self):
        for invalid in [
            dict(account=fixtures.ACCOUNT),
            dict(plan_sha256="b" * 64),
            dict(action="paper"),
            dict(policy_sha256="0" * 64),
            dict(issued_ns=time.time_ns() - 31 * 10**9),
            dict(issued_ns=True),
            dict(extra=True),
        ]:
            with self.assertRaisesRegex(Halt, "live_approval_required"):
                self.arm(**invalid)
        sender = self.arm()
        self.channel.guard()
        with (
            patch.object(time, "monotonic_ns", return_value=self.channel.deadline_ns),
            self.assertRaises(Halt),
        ):
            self.channel.guard()
        sender.close()
        with self.assertRaises(Halt):
            self.channel.guard()
        with self.assertRaises(Halt):
            self.arm()
        with self.assertRaises(Halt):
            live_execution.Live(self.policy).guard()

    def test_missing_limits_wrong_file_modes_and_extra_contracts(self):
        self.policy.chmod(0o644)
        with self.assertRaises(Halt):
            live_execution.Live(self.policy)
        self.policy.chmod(0o600)
        for changes in [
            dict(max_session_buys=None, max_session_buy_usd=None),
            dict(max_signal_age_seconds=181),
            dict(contracts={SYMBOL: 37, "OTHER.XNYS": 38}),
        ]:
            self.policy.write_text(json.dumps(dict(vars(self.limits), **changes)))
            with self.assertRaises(Halt):
                live_execution.Live(self.policy)

    def test_live_cannot_start_from_account_or_redirected_file(self):
        script = Path(__file__).resolve().parents[1] / "scripts/finance-execute-live"
        with self.policy.open("rb") as source:
            result = subprocess.run(
                [
                    script,
                    "--policy",
                    self.policy,
                    "--minute-plan",
                    self.plan,
                    "--follow",
                ],
                stdin=source,
                env={**self.env, "FINANCE_EXECUTION_PYTHON": sys.executable},
                capture_output=True,
                text=True,
                timeout=10,
            )
        self.assertNotEqual(result.returncode, 0)
        self.assertEqual(result.stderr.strip(), "live_approval_required")
        self.assertFalse(result.stdout)

    def test_verified_historical_binding_and_pending_gate(self):
        approved = SimpleNamespace(
            content_sha256=PLAN,
            instrument_id=SYMBOL,
            match="synthetic",
            instruments={"target": SYMBOL},
        )
        path = self.root / "private-strategies" / (PLAN + ".json")
        path.parent.mkdir()
        path.touch()

        def check():
            return execution.preflight(
                self.root, self.policy, None, minute_plan=self.plan, live=self.channel
            )

        with (
            patch(
                "fertile_finance.runtime.strategy_library.checked_file",
                return_value=approved,
            ),
            patch.object(paper_gateway, "_native") as native,
        ):
            with self.assertRaisesRegex(Halt, "live_history_required"):
                check()
            native.assert_not_called()
            approved.match = "historical"
            self.assertEqual(
                check(),
                dict(
                    mode="live",
                    port=4004,
                    approved=1,
                    check="offline",
                    minute_plan="verified",
                    order_permission="unverified",
                    orders=0,
                ),
            )
            ledger = (
                self.root
                / "finance-state/decisions"
                / (self.channel.identity[1] + ".sqlite3")
            )
            self.assertTrue(ledger.name.startswith("live-"))
            ledger.parent.mkdir(parents=True)
            with closing(sqlite3.connect(ledger)) as db, db:
                db.execute("CREATE TABLE executions(status TEXT)")
                db.execute("INSERT INTO executions VALUES ('pending')")
            with self.assertRaisesRegex(Halt, "order_unconfirmed"):
                check()

    def test_live_does_not_release_old_signals(self):
        self.arm()
        with closing(sqlite3.connect(":memory:")) as source:
            trial.setup(source, decisions=True)
            for n, (kind, stamp) in enumerate(
                [("ib_minutes", 1), ("ib_strategy", 0), ("ib_strategy", 1)], 1
            ):
                source.execute(
                    "INSERT INTO trial_frames VALUES(?,?,?,?,?,?,?)",
                    (n, 0, PLAN, str(self.channel.armed_ns + stamp), kind, 1, 1),
                )
            for n in (1, 2):
                with self.assertRaisesRegex(Halt, "preapproval_signal"):
                    self.channel.check_frame(source, n)
            self.channel.check_frame(source, 3)

    @unittest.skipUnless(find_spec("ibapi"), "needs locked SDK")
    def test_approval_revoked_while_checking_last_quote_never_reaches_sdk(self):
        self.enterContext(patch.object(fixtures, "ACCOUNT", ACCOUNT))
        fixture = fixtures.PaperAdapterTests()
        self.addCleanup(fixture.doCleanups)
        fixture.setUp()
        self.enterContext(patch.dict(os.environ, self.env, clear=True))
        sender = self.arm()
        with (
            self.channel.gateway(ACCOUNT) as gw,
            patch.object(gw.client, "placeOrder") as send,
        ):
            gw.positions()
            gw.prepare(SYMBOL, 37)
            ask = Decimal("10.01")
            book = Book(Decimal("9.99"), ask, lambda: None, sender.close)
            aborted = []
            reserve = book.guard(
                3, ask, lambda: None, abort=lambda: aborted.append(True)
            )
            with self.assertRaisesRegex(Halt, "live_approval_required"):
                gw.submit("synthetic", 37, 3, ask, 2, reserve)
            send.assert_not_called()
            self.assertEqual(aborted, [True])

    @unittest.skipUnless(find_spec("ibapi"), "needs locked SDK")
    def test_two_independent_sdk_sessions_and_last_moment_revocation(self):
        # Reuse the Paper tests' SDK replacement, including real protobuf encoding.
        self.enterContext(patch.object(fixtures, "ACCOUNT", ACCOUNT))
        fixture = fixtures.PaperAdapterTests()
        self.addCleanup(fixture.doCleanups)
        fixture.setUp()
        self.enterContext(patch.dict(os.environ, self.env, clear=True))
        sender = self.arm()
        with (
            self.channel.gateway(ACCOUNT) as gw,
            self.channel.quotes(ACCOUNT, {SYMBOL: 37}) as feed,
        ):
            gw.check_open_orders()
            gw.positions()
            gw.prepare(SYMBOL, 37)
            feed.book(SYMBOL).verify()
            self.assertEqual(
                fixture.trade.connect.call_args_list,
                [call("127.0.0.1", 4004, 95), call("127.0.0.1", 4001, 96)],
            )
            ask = Decimal("10.01")

            def submit(reserve):
                return gw.submit(
                    "synthetic",
                    37,
                    3,
                    ask,
                    2,
                    Book(Decimal("9.99"), ask, lambda: None).guard(3, ask, reserve),
                )

            def reply(msg):
                fixture.messages.append(msg)
                gw.client.wrapper.orderStatus(
                    msg.orderId, "Filled", Decimal(3), Decimal(0), 0, 0, 0, 0, 95, "", 0
                )

            with patch.object(gw.client, "placeOrderProtoBuf", side_effect=reply):
                self.assertEqual(submit(lambda: None), ("Filled", 3))
                with self.assertRaisesRegex(Halt, "live_approval_required"):
                    submit(sender.close)
            self.assertEqual(len(fixture.messages), 1)
            self.assertEqual(fixture.messages[0].order.account, ACCOUNT)
        fixture.session = "D" + ACCOUNT
        with (
            self.assertRaisesRegex(Halt, "account_mismatch"),
            self.channel.gateway(ACCOUNT),
        ):
            self.fail("wrong account accepted")
