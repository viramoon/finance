"""Offline managed channel, broker snapshot and first-registration boundaries."""

from contextlib import redirect_stdout
from dataclasses import asdict
from decimal import Decimal
from importlib.util import find_spec
from io import BytesIO, StringIO
import json
import logging
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import threading
from types import SimpleNamespace as NS
import unittest
from unittest.mock import patch

from fertile_finance.domain.accounting import Balance, Invalid, token
from fertile_finance.runtime.accounts import ibkr, inputs, managed, sdk_worker, store
from fertile_finance.runtime.accounts.__main__ import collect

PAPER = "DU" + "TEST123"
LIVE = "U" + "7654321"
MODE = {"paper": PAPER, "live": LIVE}
USD = "241.380001"
WHEN = 1_700_000_000_000


def channel(mode):
    return dict(
        account=MODE[mode],
        id="ibkr_" + mode[0] + "_" + "a" * 16,
        currency="USD",
        type="cash",
    )


class Gateway:
    """Only methods needed for read-only balance and trade collection exist."""

    readonly = True
    version = 219
    currency = "USD"
    kind = "CASH"
    amount = USD
    settled = USD
    available = USD
    orders = False
    held = False
    foreign = False
    complete = True
    barrier = None

    def __init__(self, wrapper):
        self.wrapper = wrapper
        self.stop = threading.Event()

    def connect(self, host, port, client):
        if host != "127.0.0.1" or client not in (97, 98):
            raise AssertionError("unexpected endpoint")
        self.name = {4002: PAPER, 4001: LIVE}[port]
        if self.barrier is not None:
            self.barrier.wait(timeout=2)
        self.wrapper.managedAccounts(self.name)
        self.wrapper.nextValidId(1)

    def run(self):
        self.stop.wait(3)

    def disconnect(self):
        self.stop.set()

    def serverVersion(self):
        return self.version

    def reqConfigProtoBuf(self, query):
        settings = NS(
            HasField=lambda key: key == "readOnlyApi", readOnlyApi=self.readonly
        )
        self.wrapper.configResponseProtoBuf(
            NS(reqId=query.reqId, api=NS(settings=settings))
        )

    def reqExecutions(self, request, query):
        if query.acctCode != self.name:
            raise AssertionError("wrong account")
        self.wrapper.execDetailsEnd(request)

    def reqAllOpenOrders(self):
        if self.orders:
            self.wrapper.openOrder(1, None, NS(account=self.name), None)
        if self.complete:
            self.wrapper.openOrderEnd()

    def reqAccountSummary(self, reqId, names, tags):
        if self.kind:
            self.wrapper.accountSummary(reqId, self.name, "AccountType", self.kind, "")
        if self.settled:
            self.wrapper.accountSummary(
                reqId, self.name, "SettledCash", self.settled, self.currency
            )
        self.wrapper.accountSummaryEnd(reqId)

    def reqAccountUpdates(self, enabled, account):
        if enabled is not True or account != self.name:
            raise AssertionError("wrong account")
        update = self.wrapper.updateAccountValue
        update("Currency", self.currency, "BASE", account)
        if self.amount:
            update("NetLiquidation", self.amount, self.currency, account)
            update("TotalCashValue", self.amount, self.currency, account)
        if self.available:
            update("AvailableFunds", self.available, self.currency, account)
        if self.held:
            self.wrapper.updatePortfolio(
                NS(conId=123), Decimal("1"), 1, 1, 1, 0, 0, account
            )
        if self.foreign:
            update("CashBalance", "20", "CAD", account)
        self.wrapper.accountDownloadEnd(account)


def sdk(**params):
    return object, type("Reader", (Gateway,), params), NS, NS


class Onboarding(unittest.TestCase):
    def facts(self, **params):
        return ibkr.onboarding("paper", PAPER, timeout=1, sdk=sdk(**params))

    def test_cash_needs_complete_independent_evidence(self):
        for mode, name in MODE.items():
            result = ibkr.onboarding(mode, name, sdk=sdk())
            self.assertEqual(result.subject, token("ibkr", name))
            self.assertEqual(
                (result.mode, result.currency, result.account_type),
                (mode, "USD", "cash"),
            )
            self.assertEqual(result.verified_capital, Decimal(USD))
            self.assertNotIn(name, str(asdict(result)))
        for change in [
            dict(kind="INDIVIDUAL"),
            dict(kind="MARGIN"),
            dict(kind=None),
            dict(amount=None),
            dict(available=None),
            dict(settled=None),
            dict(available="80"),
            dict(settled="240"),
            dict(currency="CAD"),
            dict(orders=True),
            dict(held=True),
            dict(foreign=True),
            dict(version=218),
        ]:
            with self.subTest(change=change):
                result = self.facts(**change)
                self.assertIsNone(result.verified_capital)
                self.assertEqual(result.subject, token("ibkr", PAPER))
        self.assertEqual(self.facts(kind="MARGIN").account_type, "margin")
        self.assertIsNone(self.facts(kind="JOINT").account_type)
        self.assertEqual(self.facts(orders=True).open_order_count, 1)
        self.assertEqual(self.facts(held=True).position_count, 1)
        self.assertFalse(self.facts(version=218).read_only)

    def test_missing_facts_and_contradictions(self):
        def updates(extra):
            def send(reader, enabled, account):
                Gateway.reqAccountUpdates(reader, enabled, account)
                reader.wrapper.updateAccountValue(*extra, account)

            return send

        result = self.facts(kind=None, amount=None, available=None, settled=None)
        self.assertEqual(result.currency, "USD")
        self.assertIsNone(result.account_type)
        self.assertIsNone(result.cash)
        self.assertIsNone(result.verified_capital)
        for change in [
            ("CashBalance", "1", "USD"),
            ("InitMarginReq", "1", "USD"),
            ("AccountReady", "false", ""),
        ]:
            self.assertIsNone(
                self.facts(reqAccountUpdates=updates(change)).verified_capital
            )
        for change, reason in [
            (("NetLiquidation", "1", "CAD"), "currency_mismatch"),
            (("SettledCash", "1", "USD"), "conflicting_record"),
            (("AccountType", "MARGIN", "BASE"), "unsupported_margin"),
        ]:
            with self.assertRaisesRegex(Invalid, reason):
                self.facts(reqAccountUpdates=updates(change))

    def test_no_incomplete_or_cross_channel_admission(self):
        with self.assertRaisesRegex(Invalid, "gateway_timeout"):
            ibkr.onboarding("live", LIVE, sdk=sdk(complete=False), timeout=0.2)
        for name, change, reason in [
            (PAPER, {}, "account_mismatch"),
            (LIVE + "1", {}, "account_mismatch"),
            (LIVE, dict(readonly=False), "read_only_required"),
            (LIVE, dict(version=218), "read_only_required"),
        ]:
            with self.assertRaisesRegex(Invalid, reason):
                ibkr.onboarding("live", name, sdk=sdk(**change))

    def test_locked_sdk_does_not_treat_incomplete_order_as_empty_book(self):
        if find_spec("ibapi") is None:
            self.skipTest("run with the locked Paper SDK")
        from importlib import import_module

        codec = import_module("ibapi.decoder")

        def orders(reader):
            payload = codec.OpenOrderProto(orderId=12)
            codec.Decoder(reader.wrapper, 219).processOpenOrderMsgProtoBuf(
                payload.SerializeToString()
            )
            reader.wrapper.openOrderEnd()

        with self.assertRaisesRegex(Invalid, "invalid_data"):
            self.facts(reqAllOpenOrders=orders)

    def test_registration_pipe_serializes_only_facts_and_fixed_failure_codes(self):
        # The production worker owns its process. This call shares the test runner.
        self.addCleanup(logging.disable, logging.root.manager.disable)
        facts = self.facts()
        request = inputs.encode({"mode": "paper", "account": PAPER}).encode()
        output = StringIO()
        with (
            patch.object(sys, "stdin", NS(buffer=BytesIO(request))),
            patch.object(ibkr, "onboarding", return_value=facts) as capture,
            redirect_stdout(output),
        ):
            self.assertEqual(sdk_worker.main(["--onboard"]), 0)
        capture.assert_called_once_with("paper", PAPER)
        self.assertNotIn(PAPER, output.getvalue())
        self.assertEqual(json.loads(output.getvalue())["verified_capital"], USD)
        # Deliberate cross-mode mismatch fails before SDK import or connection.
        result = subprocess.run(
            [sys.executable, "-I", "-B", sdk_worker.__file__, "--onboard"],
            input=inputs.encode({"mode": "live", "account": PAPER}).encode(),
            capture_output=True,
            timeout=10,
            env={"PATH": os.environ["PATH"]},
        )
        self.assertEqual(result.returncode, 2)
        self.assertEqual(json.loads(result.stdout), {"failure": "account_mismatch"})
        self.assertFalse(result.stderr)


class Channels(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.manifest = store.private_dir(self.root) / "channels.json"
        self.paper = channel("paper")
        self.live = channel("live")
        self.static = inputs.Account("other", "statement", "simulation", "cash", "USD")
        self.enterContext(
            patch.dict(os.environ, {"PATH": os.environ["PATH"]}, clear=True)
        )
        self.out = self.enterContext(redirect_stdout(StringIO()))

    def publish(self, **rows):
        tmp = self.manifest.with_suffix(".tmp")
        tmp.touch(mode=0o600)
        tmp.write_text(json.dumps(rows))
        tmp.replace(self.manifest)

    def run_once(self, fetch, static=()):
        return collect(
            self.root, 30, list(static), False, threading.Event(), fetch=fetch, hot=True
        )

    def views(self):
        with store.writer(self.root) as db:
            return {
                name: json.loads(payload)
                for name, payload in db.execute(
                    "SELECT id,payload FROM account_view WHERE active=1"
                )
            }

    def test_concurrent_sessions_and_one_writer(self):
        self.publish(paper=self.paper, live=self.live)
        fake = sdk(barrier=threading.Barrier(2))
        before = dict(os.environ)

        def fetch(plan, start, end):
            return ibkr.read(plan, end, account=MODE[plan.mode], sdk=fake)

        self.assertEqual(self.run_once(fetch), 0)
        self.assertEqual(before, dict(os.environ))
        views = self.views()
        self.assertEqual(set(views), {self.paper["id"], self.live["id"]})
        for name in MODE.values():
            self.assertNotIn(name, json.dumps(views) + self.out.getvalue())
        with store.writer(self.root) as db:
            self.assertEqual(
                dict(db.execute("SELECT id,subject FROM sources")),
                {channel(k)["id"]: token("ibkr", v) for k, v in MODE.items()},
            )

    def test_one_failure_and_non_ib_source(self):
        self.publish(paper=self.paper, live=self.live)

        def fetch(p, start, end):
            if p.source != "ibkr":
                return inputs.Snapshot(
                    "demo", Balance(end, "USD", Decimal(5), Decimal(5), [])
                )
            return ibkr.read(p, end, sdk=sdk(readonly=p.mode != "live"))

        self.assertEqual(self.run_once(fetch, [self.static]), 1)
        views = self.views()
        self.assertEqual(views[self.live["id"]]["failure"], "read_only_required")
        self.assertNotEqual(views[self.paper["id"]]["state"], "error")
        self.assertEqual(views["other"]["state"], "ready")
        self.publish(paper=dict(self.paper, password="never"), live=self.live)
        self.assertEqual(self.run_once(fetch, [self.static]), 1)
        self.assertEqual(set(self.views()), {"other", self.live["id"]})
        self.assertNotIn("never", self.out.getvalue())

    def test_remove_while_rendering_rolls_back_old_response(self):
        self.publish(paper=self.paper)
        render = store._render

        def removed(*args):
            result = render(*args)
            self.publish()
            return result

        with patch.object(store, "_render", removed):
            self.assertEqual(
                self.run_once(lambda p, _, end: ibkr.read(p, end, sdk=sdk())), 0
            )
        self.assertEqual(self.views(), {})
        with store.writer(self.root) as db:
            self.assertEqual(
                db.execute("SELECT count(*) FROM sources").fetchone()[0], 0
            )

    def test_reactivation_and_resolving_an_unknown_account_type(self):
        def fetch(p, _, end):
            return ibkr.read(p, end, sdk=sdk())

        alias = self.paper["id"]
        self.publish(paper=dict(self.paper, type="unknown"))
        self.assertEqual(self.run_once(fetch), 0)
        old = self.views()[alias]
        self.assertEqual(old["account_type"], "unknown")
        self.publish()
        self.assertEqual(self.run_once(fetch), 0)
        self.assertEqual(self.views(), {})
        self.publish(paper=dict(self.paper, type="unknown"))
        self.assertEqual(self.run_once(fetch), 0)
        self.assertNotEqual(self.views()[alias]["view_id"], old["view_id"])
        self.publish(paper=self.paper)
        self.assertEqual(self.run_once(fetch), 0)
        self.assertEqual(self.views()[alias]["account_type"], "cash")
        self.publish(paper=dict(self.paper, type="margin"))
        self.assertEqual(self.run_once(fetch), 1)
        self.assertEqual(self.views()[alias]["failure"], "source_changed")

    def test_hot_arrival_after_start_and_sdk_unavailable(self):
        stop = threading.Event()

        def step(delay):
            if self.manifest.exists():
                stop.set()
            else:
                self.publish(live=self.live)

        os.environ["FINANCE_ACCOUNTS_SDK"] = str(self.root / "missing")
        with patch.object(stop, "wait", step):
            self.assertEqual(collect(self.root, 30, [], True, stop, hot=True), 0)
        self.assertEqual(self.views()[self.live["id"]]["failure"], "sdk_version")

    def test_static_plan_and_migration(self):
        path = self.root / "config"
        path.touch(mode=0o600)
        rows = [
            dict(id=m, source="ibkr", mode=m, type="cash", currency="USD") for m in MODE
        ]
        path.write_text(json.dumps(dict(accounts=rows)))
        _, plans = inputs.configuration(path)
        self.assertEqual(len(plans), 2)
        for bad in [
            dict(rows[0], id="another"),
            dict(rows[0], id="test", type="unknown"),
        ]:
            path.write_text(json.dumps(dict(accounts=[*rows, bad])))
            with self.assertRaises(Invalid):
                inputs.configuration(path)
        os.environ.update(
            IB_ALLOWED_ACCOUNT=PAPER,
            IB_ACCOUNT_MODE="paper",
            IB_GATEWAY_ADDRESS="127.0.0.1:4002",
        )
        self.publish(paper=self.paper, live=dict(self.live, type="unknown"))
        _, merged, invalid = managed.selections(self.root, [plans[0]])
        self.assertFalse(invalid)
        self.assertEqual(merged[0].name, "paper")
        self.assertEqual(merged[1].kind, "unknown")
        self.assertEqual([p.ibkr_account for p in merged], [PAPER, LIVE])
        self.assertEqual(store.binding(merged[0]), store.binding(plans[0]))

    def test_cli_empty_manifest_check_and_generation(self):
        env = dict(
            os.environ,
            FINANCE_ACCOUNTS_ROOT=str(self.root),
            FINANCE_ACCOUNTS_PYTHON=sys.executable,
            FINANCE_ACCOUNTS_GENERATION="b" * 64,
            FINANCE_ACCOUNTS_SDK=str(self.root / "missing"),
        )
        for action in ("--check", "--once"):
            result = subprocess.run(
                ["scripts/finance-accounts", "--managed", action],
                env=env,
                capture_output=True,
                timeout=10,
            )
            self.assertEqual(result.returncode, 0, result.stdout + result.stderr)
            if action == "--check":
                self.assertFalse((self.manifest.parent / "ledger.sqlite3").exists())
        with store.writer(self.root) as db:
            self.assertEqual(
                db.execute("SELECT generation FROM account_configuration").fetchone()[
                    0
                ],
                "b" * 64,
            )

    def test_sdk_transport_checks_identity_without_credentials_in_arguments(self):
        self.publish(paper=self.paper)
        _, plans, _ = managed.selections(self.root, [])
        p = plans[0]
        with self.assertRaisesRegex(Invalid, "sdk_version"):
            sdk_worker.run(self.root / "missing", p)
        if find_spec("ibapi"):
            sdk_worker.run(sys.executable, p, check=True)
        batch = ibkr.read(p, WHEN, sdk=sdk())
        data = asdict(batch)
        data["warnings"] = sorted(batch.warnings)
        with patch.object(subprocess, "run") as run:
            run.return_value = NS(returncode=0, stdout=inputs.encode(data))
            self.assertEqual(sdk_worker.run(sys.executable, p), batch)
            self.assertNotIn(PAPER, str(run.call_args.args))
            self.assertNotIn(PAPER, str(run.call_args.kwargs["env"]))
            data["subject"] = token("ibkr", LIVE)
            run.return_value.stdout = inputs.encode(data)
            with self.assertRaisesRegex(Invalid, "account_mismatch"):
                sdk_worker.run(sys.executable, p)


if __name__ == "__main__":
    unittest.main()
