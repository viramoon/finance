"""Synthetic-only account runner rehearsal with an in-process, non-networked SDK."""

from datetime import date, datetime, timezone
from dataclasses import replace
from decimal import Decimal
from importlib import import_module
from importlib.util import find_spec
from io import StringIO
import os
from pathlib import Path
import sys
import subprocess
from tempfile import TemporaryDirectory
from threading import Event
import time
from types import SimpleNamespace
import unittest
from unittest.mock import Mock, patch
from zoneinfo import ZoneInfo

from fertile_finance.data_layer import databento_l1
from fertile_finance.data_layer.databento_hot import quote
from fertile_finance.data_layer.history_partitions import Series, sessions
from fertile_finance.runtime import account_execution as worker, paper_gateway
from fertile_finance.runtime.account_authority import identity
from fertile_finance.runtime.lab_files import digest, encode, load, store
from fertile_finance.runtime.strategy_lab import dispatch
from fertile_finance.runtime.strategy_lab_setup import register
from fertile_finance.runtime.strategy_lab_execution import approve
from fertile_finance.runtime.subaccount_coordinator import (
    BrokerFillFact,
    CoordinatorError,
    SubAccountCoordinator,
    default_subaccounts_db_path,
)
from test_strategy_lab import config
from test_strategy_lab_execution import prepare
from test_subaccount_coordinator_and_reconcile import _parent_profile, _child_profile

SECOND = 10**9
CALENDAR = sessions(date(2025, 10, 1), date(2025, 11, 28))
DAY = CALENDAR[-1]
ACCOUNTS = {"paper": "DU12345", "live": "U12345"}
SYMBOL = "SYN.XNYS"


def _offline(fixture):
    wrapper, base, contract, order = paper_gateway._native()

    class Offline(base):
        def connect(self, host, port, client_id):
            self.closed = Event()
            self.account = ACCOUNTS[{4003: "paper", 4004: "live"}[port]]
            self.cid = client_id
            fixture.connections.append((host, port, self.account, client_id))
            self.wrapper.managedAccounts(self.account)
            self.wrapper.nextValidId(4)

        def run(self):
            self.closed.wait(10)

        def isConnected(self):
            return not self.closed.is_set()

        def disconnect(self):
            self.closed.set()

        def reqPositions(self):
            qty = fixture.positions.get(self.account, 0)
            if qty:
                self.wrapper.position(
                    self.account, SimpleNamespace(conId=37), Decimal(qty), 0
                )
            for key, qty in fixture.positions.items():
                if isinstance(key, tuple) and key[0] == self.account and qty:
                    self.wrapper.position(
                        self.account, SimpleNamespace(conId=key[1]), Decimal(qty), 0
                    )
            self.wrapper.positionEnd()

        def reqAllOpenOrders(self):
            self.wrapper.openOrderEnd()

        def reqContractDetails(self, req, query):
            eastern = ZoneInfo("America/New_York")
            start = datetime.fromtimestamp(DAY.opens // SECOND, eastern)
            end = datetime.fromtimestamp(DAY.closes // SECOND, eastern)
            query.secType = "STK"
            secondary = query.conId == 38
            self.contract_id = query.conId = 38 if secondary else fixture.contract
            query.symbol = "ALT" if secondary else "SYN"
            query.currency = "USD"
            query.primaryExchange = "NASDAQ" if secondary else "NYSE"
            self.wrapper.contractDetails(
                req,
                SimpleNamespace(
                    contract=query,
                    timeZoneId="US/Eastern",
                    liquidHours=f"{start:%Y%m%d:%H%M}-{end:%Y%m%d:%H%M}",
                    validExchanges="SMART,NYSE",
                    marketRuleIds="26,10",
                ),
            )
            self.wrapper.contractDetailsEnd(req)
            fixture.before_send()

        def reqMarketRule(self, rule):
            self.wrapper.marketRule(
                rule, [SimpleNamespace(lowEdge=0, increment=Decimal("0.01"))]
            )

        def useProtoBuf(self, msg):
            return True

        def placeOrderProtoBuf(self, msg):
            item = msg.order
            fixture.messages.append(item)
            qty = Decimal(item.totalQuantity)
            amt = min(qty, fixture.partial) if fixture.partial is not None else qty
            perm = 1000 + len(fixture.messages)
            status = "Filled" if amt == qty else "Cancelled"
            action = item.action
            key = (
                self.account
                if self.contract_id == 37
                else (self.account, self.contract_id)
            )
            fixture.positions[key] = fixture.positions.get(key, 0) + (
                amt if action == "BUY" else -amt
            )
            current = datetime.fromtimestamp(time.time_ns() // SECOND, timezone.utc)
            report = SimpleNamespace(
                execId=f"offline.{perm}",
                orderRef=item.orderRef,
                acctNumber=self.account,
                clientId=self.cid,
                orderId=msg.orderId,
                side="BOT" if action == "BUY" else "SLD",
                shares=amt,
                price=Decimal(str(item.lmtPrice)),
                time=current.strftime("%Y%m%d-%H:%M:%S"),
                permId=perm,
                pendingPriceRevision=False,
                contract_id=self.contract_id,
            )
            fee = SimpleNamespace(
                execId=report.execId, currency="USD", commissionAndFees=Decimal("0.15")
            )
            fixture.completed.append(
                (
                    SimpleNamespace(conId=self.contract_id),
                    SimpleNamespace(
                        account=self.account,
                        orderRef=item.orderRef,
                        action=action,
                        totalQuantity=qty,
                        filledQuantity=amt,
                    ),
                    SimpleNamespace(status=status),
                )
            )
            fixture.fills.append((report, fee))
            if fixture.drop:
                raise OSError("synthetic disconnect")
            if amt:
                self.wrapper.execDetails(
                    -1, SimpleNamespace(conId=self.contract_id), report
                )
                if hasattr(fixture, "wire_fee"):
                    codec = import_module("ibapi.decoder")
                    raw = codec.CommissionAndFeesReportProto(
                        execId=fee.execId, currency="USD"
                    )
                    if fixture.wire_fee is not None:
                        raw.commissionAndFees = fixture.wire_fee
                    codec.Decoder(
                        self.wrapper, 219
                    ).processCommissionAndFeesReportMsgProtoBuf(raw.SerializeToString())
                else:
                    self.wrapper.commissionAndFeesReport(fee)
            self.wrapper.orderStatus(
                msg.orderId, status, amt, qty - amt, 0, perm, 0, 0, self.cid, "", 0
            )

        def reqCompletedOrders(self, api_only):
            for rec in fixture.completed:
                self.wrapper.completedOrder(*rec)
            self.wrapper.completedOrdersEnd()

        def reqExecutions(self, req, selection):
            for report, fee in fixture.fills:
                if report.acctNumber == self.account:
                    self.wrapper.execDetails(
                        req, SimpleNamespace(conId=report.contract_id), report
                    )
                    self.wrapper.commissionAndFeesReport(fee)
            self.wrapper.execDetailsEnd(req)

    return wrapper, Offline, contract, order


def offline_process():
    """Replace only the IB transport and the clock in the real shell entry point."""
    if sys.argv[1:4] != ["-B", "-m", "fertile_finance.runtime.account_execution"]:
        raise ValueError("unexpected command")
    now = DAY.opens + SECOND
    venue = SimpleNamespace(
        messages=[],
        connections=[],
        positions={},
        completed=[],
        fills=[],
        drop=False,
        contract=37,
        partial=None,
        before_send=Mock(),
    )
    with (
        patch.object(time, "time_ns", return_value=now),
        patch.object(databento_l1, "time_ns", return_value=now),
        patch.object(paper_gateway, "_native", return_value=_offline(venue)),
        patch.object(paper_gateway, "datetime") as clock,
        patch.object(worker, "_follow", lambda w: w.tick()),
    ):
        clock.now.side_effect = lambda zone: datetime.fromtimestamp(now // SECOND, zone)
        result = worker.main(sys.argv[4:])
    channel = sys.argv[4]
    if (
        result
        or len(venue.messages) != 1
        or venue.messages[0].account != ACCOUNTS[channel]
    ):
        raise SystemExit(1)


@unittest.skipUnless(find_spec("ibapi"), "dedicated execution SDK")
class AccountWorker(unittest.TestCase):
    def setUp(self):
        self.root = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.lab = self.root / "lab"
        self.lab.mkdir(mode=0o700)
        self.enterContext(
            patch.dict(
                os.environ,
                dict(
                    FERTILE_ENABLE_ACCOUNTS="1",
                    FERTILE_LAB_ROOT=str(self.lab),
                    FERTILE_DATA_ROOT=str(self.root),
                    FINANCE_EXECUTION_PYTHON=sys.executable,
                    **{
                        k: os.environ[k]
                        for k in ("FINANCE_STRATEGY_BIN", "LD_LIBRARY_PATH")
                        if k in os.environ
                    },
                ),
                clear=True,
            )
        )
        self.now = DAY.opens - SECOND
        self.enterContext(patch.object(time, "time_ns", side_effect=lambda: self.now))
        self.enterContext(
            patch.object(databento_l1, "time_ns", side_effect=lambda: self.now)
        )
        clock = self.enterContext(patch.object(paper_gateway, "datetime"))
        clock.now.side_effect = lambda zone: datetime.fromtimestamp(
            self.now // SECOND, zone
        )
        self.messages, self.connections, self.positions = [], [], {}
        self.completed, self.fills = [], []
        self.drop, self.contract, self.partial = False, 37, None
        self.before_send = Mock()
        self.native = self.enterContext(
            patch.object(paper_gateway, "_native", return_value=_offline(self))
        )
        self.enterContext(patch.object(sys, "path", list(sys.path)))
        self.maxDiff = None
        self.dispatch = lambda op, data: dispatch(self.lab, op, data)
        prepare(self.lab, instrument=SYMBOL)
        self.panel = load(next((self.lab / "panels").glob("*.json")))
        rows = self.panel["rows"]
        for row, session in zip(rows, CALENDAR[-len(rows) - 1 : -1], strict=True):
            row["date"] = str(session.day)
        self.panel["annual_periods"] = 252
        self.run_id = self.choose(SYMBOL)
        self.db = default_subaccounts_db_path(self.root)
        self.coordinator = self.enterContext(SubAccountCoordinator(self.db))
        self.grant = dict(
            directory=str(self.root),
            non_display_execution=True,
            schema="mbp-1",
            license="synthetic",
            version="v1",
        )
        store(self.lab, "execution-grant.json", self.grant)
        self.series = Series(
            "databento", "equs.mini", "bars.1m", "synthetic", "v1", 30, "raw_unadjusted"
        )
        self.push = self.enterContext(databento_l1.book(self.root, self.series, Mock()))

    def choose(self, symbol):
        register(self.lab, self.panel, allow_signals=True, instrument=symbol)
        cfg = config(mode="neural", stop_loss="0.1", percent="0.2")
        ident = dict(strategy_id="pair", version="1")
        run = self.dispatch("backtest", dict(ident, config=cfg))
        self.dispatch("activate", dict(ident, run_id=run["run_id"], confirm=True))
        return run["run_id"]

    def publish(self, symbol="SYN", price=100, *, age=0, instrument_id=42):
        value = price * SECOND
        row = quote(
            "mbp-1",
            dict(
                ts_event=self.now - age,
                side="B",
                action="T",
                instrument_id=instrument_id,
                sequence=7,
                price=value,
                size=100,
                bid_px_00=value,
                ask_px_00=value,
                bid_sz_00=500,
                ask_sz_00=500,
            ),
        )
        self.push(symbol, "mbp-1", row)

    def entity(self, channel, *, key=None, ident="pair", version="1"):
        alias = channel + "_desk"
        c = self.coordinator
        c.register_entity_account(
            alias, environment=channel, currency="USD", verified_capital="100000"
        )
        c.register_sub_account(
            alias,
            "alpha",
            allocated_capital="10000",
            strategy_id=ident,
            strategy_version=version,
            strategy_digest=key or self.run_id,
        )
        c.bind_entity_risk_profile(alias, _parent_profile("parent-" + channel))
        c.bind_subaccount_risk_profile(
            alias, "alpha", _child_profile("sub-" + channel, "10000")
        )
        c.record_preflight_check(alias, passed=True, preflight_digest="d" * 64)
        return alias

    def permit(self, channel, *, enable=True, contracts=None):
        alias = channel + "_desk"
        c = self.coordinator
        grant = None
        if channel == "live":
            active = c.authorize_live_execution(
                alias, operator="operator", issued_ns=self.now
            )
            grant = dict(
                accountId=alias,
                reference="operator",
                issuedNs=str(self.now),
                expiresNs=str(active.expires_ns),
            )
        if enable:
            c.set_entity_execution_mode(alias, "execution_enabled")
            c.set_subaccount_execution_mode(alias, "alpha", "execution_enabled")
        routes = dict(
            schema="account-routes.v1",
            channel=channel,
            account_id=alias,
            contracts=contracts or {SYMBOL: 37},
            quote_sha256=digest(self.grant),
        )
        store(self.db.parent, f"routes-{channel}.json", routes, replace=True)
        with c.risk_engine._immediate_tx() as db:
            target = digest(identity(db, channel, alias))
        return dict(
            schema="account-worker.v1",
            channel=channel,
            account_id=alias,
            account=ACCOUNTS[channel],
            issued_ns=self.now,
            target_sha256=target,
            route_sha256=digest(routes),
            live_grant=grant,
        )

    def run_once(self, channel, permit=None, *, follow=None, ok=True):
        reader, writer = os.pipe()
        out, err = StringIO(), StringIO()
        with (
            os.fdopen(reader, "rb") as src,
            os.fdopen(writer, "wb", buffering=0) as self.pipe,
        ):
            if permit:
                self.pipe.write(encode(permit))
            with (
                patch.object(sys, "stdin", src),
                patch.object(sys, "stdout", out),
                patch.object(sys, "stderr", err),
                patch.object(worker, "_follow", follow or (lambda w: w.tick())),
            ):
                code = worker.main([channel, "--execute" if permit else "--watch"])
        self.assertEqual(code, 0 if ok else 1, err.getvalue())
        self.assertNotIn(ACCOUNTS[channel], err.getvalue())
        if ok:
            self.assertEqual(out.getvalue(), "ready\n" if permit else "")
            return next(
                r
                for r in self.dispatch("account-strategies", {})["receipts"]
                if r["channel"] == channel
            )
        return {}

    def test_original_shell_launchers_feed_anonymous_pipe_and_actual_ledger(self):
        runner = self.root / "offline"
        tests = Path(__file__).resolve().parent
        runner.write_text(
            f"#!{sys.executable}\nimport sys\nsys.path.insert(0, {str(tests)!r})\n"
            "from test_accounts_execution import offline_process\noffline_process()\n"
        )
        runner.chmod(0o700)
        self.entity("paper")
        self.entity("live")
        permits = {ch: self.permit(ch) for ch in ACCOUNTS}
        self.now = DAY.opens + SECOND
        self.publish()
        for ch, suffix in (("paper", ""), ("live", "-live")):
            script = tests.parent / "scripts" / ("finance-execute" + suffix)
            with subprocess.Popen(
                [str(script), "--subaccounts", "--execute"],
                stdin=subprocess.PIPE,
                stdout=subprocess.PIPE,
                stderr=subprocess.PIPE,
                env=dict(
                    os.environ, FINANCE_PYTHON=str(runner), PYTHONDONTWRITEBYTECODE="1"
                ),
            ) as proc:
                assert proc.stdin and proc.stdout and proc.stderr
                try:
                    proc.stdin.write(encode(permits[ch]))
                    proc.stdin.flush()
                    result = proc.wait(timeout=30)
                finally:
                    if proc.poll() is None:
                        proc.kill()
                self.assertEqual(result, 0, proc.stderr.read())
                self.assertEqual(proc.stdout.read(), b"ready\n")
            page = load(self.lab / "account-receipts" / (ch + ".json"))
            self.assertEqual((page[0]["status"], page[0]["held"]), ("filled", 20))
            self.assertNotIn(ACCOUNTS[ch].encode(), encode(page))

    def test_both_channels_use_exact_run_and_isolated_ioc_fills(self):
        self.entity("paper")
        self.entity("live")
        permits = {ch: self.permit(ch) for ch in ACCOUNTS}
        self.now = DAY.opens + SECOND
        self.publish()
        for ch in ACCOUNTS:
            page = self.run_once(ch, permits[ch])
            self.assertEqual(page["status"], "filled", page)
            self.assertEqual(
                (page["held"], page["target"], Decimal(page["stop_price"])),
                (20, 20, Decimal(90)),
            )
            self.assertEqual(page["strategy_digest"], self.run_id)
            observed = self.run_once(ch, permits[ch])
            self.assertEqual(observed["status"], "holding", observed)
        self.assertEqual([o.account for o in self.messages], list(ACCOUNTS.values()))
        self.assertEqual([c[1] for c in self.connections], [4003, 4004])
        for o in self.messages:
            self.assertEqual(
                (o.action, o.tif, o.orderType, o.totalQuantity),
                ("BUY", "IOC", "LMT", "20"),
            )
        self.assertNotEqual(self.messages[0].orderRef, self.messages[1].orderRef)

    def test_typed_etf_keeps_its_identity_through_the_normalized_broker_route(self):
        key = self.choose("etf:SYN:XNYS")
        alias = self.entity("paper", key=key)
        permit = self.permit("paper")
        self.now = DAY.opens + SECOND
        self.publish()
        page = self.run_once("paper", permit)
        self.assertEqual((page["instrument"], page["held"]), (SYMBOL, 20), page)
        position = (
            self.coordinator.risk_engine.load_entity_ledger(alias)
            .sub_accounts["alpha"]
            .positions[SYMBOL]
        )
        self.assertEqual(position.instrument.asset, "etf")
        self.assertTrue(all(lot.instrument.asset == "etf" for lot in position.lots))

    def test_observation_and_disabled_switches_never_open_a_broker(self):
        alias = self.entity("paper")
        permit = self.permit("paper", enable=False)
        self.now = DAY.opens + SECOND
        self.publish()
        receipt = self.run_once("paper")
        self.assertEqual(
            (receipt["status"], receipt["target"]), ("signal_only", 20), receipt
        )
        self.native.assert_not_called()
        self.assertEqual(self.run_once("paper", permit)["status"], "signal_only")
        self.coordinator.set_subaccount_execution_mode(alias, "alpha", "disabled")
        self.assertEqual(self.run_once("paper", permit)["status"], "disabled")
        self.assertFalse(self.connections)

    def test_no_credentials_on_watch_and_no_late_entry_after_arm(self):
        self.entity("paper")
        self.now = DAY.opens + SECOND
        self.publish()
        permit = self.permit("paper")
        self.assertEqual(self.run_once("paper")["reason"], "authorization_required")
        self.assertEqual(self.run_once("paper", permit)["reason"], "expired")
        self.run_once("paper", dict(permit, target_sha256="0" * 64), ok=False)
        self.assertFalse(self.connections)

    def test_reenabled_child_does_not_consume_a_previously_observed_entry(self):
        alias = self.entity("paper")
        permit = self.permit("paper", enable=False)
        self.now = DAY.opens + SECOND
        self.publish()
        self.assertEqual(self.run_once("paper", permit)["status"], "signal_only")
        self.coordinator.set_entity_execution_mode(alias, "execution_enabled")
        self.coordinator.set_subaccount_execution_mode(
            alias, "alpha", "execution_enabled"
        )
        self.assertEqual(self.run_once("paper", permit)["reason"], "expired")
        self.assertFalse(self.connections)

    def test_cancelled_ioc_without_fills_is_terminal_and_not_resent(self):
        alias = self.entity("paper")
        permit = self.permit("paper")
        self.now = DAY.opens + SECOND
        self.publish()
        self.partial = Decimal(0)
        result = self.run_once("paper", permit)
        self.assertEqual(
            (result["reason"], result["held"]), ("ioc_remainder_cancelled", 0)
        )
        self.assertFalse(self.coordinator.list_parent_orders(alias, active_only=True))
        self.run_once("paper", permit)
        self.assertEqual(len(self.messages), 1)

    def test_actual_stop_exit_and_partial_fee_recovery(self):
        alias = self.entity("paper")
        permit = self.permit("paper")
        self.now = DAY.opens + SECOND
        self.publish()
        self.partial = Decimal(7)
        first = self.run_once("paper", permit)
        self.assertEqual(
            (first["held"], first["target"], first["status"]),
            (7, 20, "partially_filled_cancelled"),
            first,
        )
        self.assertEqual(
            first["last_order"],
            dict(
                status="partially_filled_cancelled",
                side="buy",
                requested=20,
                filled=7,
                at_ns=str(self.now),
            ),
        )
        self.assertFalse(self.coordinator.list_parent_orders(alias, active_only=True))
        sub = self.coordinator.risk_engine.load_entity_ledger(alias).sub_accounts[
            "alpha"
        ]
        self.assertEqual(sub.fees_paid, Decimal("0.15"))
        self.partial = None
        self.now += SECOND
        self.publish(price=89)
        exit_receipt = self.run_once("paper", permit)
        self.assertEqual(
            (exit_receipt["held"], exit_receipt["reason"], exit_receipt["stop_price"]),
            (0, "stop_loss", None),
            exit_receipt,
        )
        self.assertEqual(
            [(o.action, o.totalQuantity) for o in self.messages],
            [("BUY", "20"), ("SELL", "7")],
        )
        self.run_once("paper", permit)
        self.assertEqual(len(self.messages), 2)

    def test_reconcile_previous_accepted_order_obtains_reports_before_resuming(self):
        self.entity("live")
        permit = self.permit("live")
        self.now = DAY.opens + SECOND
        self.publish()
        self.drop = True
        with patch.object(time, "sleep", side_effect=AssertionError) as retry:
            self.run_once("live", permit, follow=worker._follow, ok=False)
            retry.assert_not_called()
        before = self.run_once("live")
        self.assertEqual(before["status"], "reconcile_required", before)
        self.assertEqual(len(self.connections), 1)
        self.now += SECOND
        self.publish()
        recovered = self.run_once("live", self.permit("live"))
        self.assertEqual(
            (recovered["status"], recovered["held"]), ("holding", 20), recovered
        )
        self.assertEqual(len(self.messages), 1)

    def test_legacy_channels_do_not_bypass_disabled_account_or_watch(self):
        from fertile_finance.runtime.strategy_lab_execution import _paper_authority
        from fertile_finance.runtime.execution import require_standalone

        for channel in ACCOUNTS:
            require_standalone(self.root, channel)
        alias = self.entity("paper")
        require_standalone(self.root, "live")
        for mode in ("signal_only", "disabled"):
            self.coordinator.set_subaccount_execution_mode(alias, "alpha", mode)
            with self.assertRaisesRegex(worker.Halt, "account_binding_required"):
                require_standalone(self.root, "paper")
            with self.assertRaisesRegex(worker.Halt, "account_binding_required"):
                _paper_authority(self.lab, {"plan": {"spec": {"channel": "paper"}}})
        self.entity("live")
        with self.assertRaisesRegex(worker.Halt, "account_binding_required"):
            require_standalone(self.root, "live")
        self.assertFalse(self.connections)

    def test_replacement_of_even_identical_route_or_grant_requires_rearming(self):
        self.entity("paper")
        permit = self.permit("paper")
        self.now = DAY.opens + SECOND
        self.publish()
        for path in (
            self.db.parent / "routes-paper.json",
            self.lab / "execution-grant.json",
        ):

            def changed(w):
                store(path.parent, path.name, load(path), replace=True)
                w.tick()

            self.run_once("paper", permit, follow=changed, ok=False)
        self.assertFalse(self.connections)

    def test_local_switch_cannot_overwrite_a_handoff_or_reuse_the_old_confirmation(
        self,
    ):
        alias = self.entity("paper")
        coordinator = self.coordinator

        def begin(key):
            return coordinator.begin_strategy_switch(
                alias,
                "alpha",
                new_strategy_id="pair",
                new_strategy_version="1",
                new_strategy_digest=key,
                operator="ops",
            )

        first = begin("b" * 64)
        with self.assertRaisesRegex(
            CoordinatorError, "switch_state_changed_read_first"
        ):
            begin("c" * 64)
        pending = coordinator.inspect_strategy_switch(alias, "alpha")
        self.assertEqual(pending.pending_strategy_digest, "b" * 64)
        self.assertFalse(pending.execution_enabled)
        restored = coordinator.abort_strategy_switch(alias, "alpha", operator="ops")
        self.assertEqual(restored.binding_revision, first.binding_revision + 1)
        self.assertEqual(restored.execution_mode, "signal_only")
        self.assertFalse(restored.execution_enabled)
        self.assertIsNone(restored.pending_strategy_digest)

    def test_signal_only_switch_and_stop_follow_new_reference(self):
        pages = []
        self.now = DAY.opens + SECOND
        self.publish()

        def watch(w):
            def sample():
                w.tick()
                pages.append(load(self.lab / "account-receipts/paper.json"))

            sample()
            alias = self.entity("paper")
            sample()
            new = self.choose("ALT.XNAS")
            self.coordinator.begin_strategy_switch(
                alias,
                "alpha",
                new_strategy_id="pair",
                new_strategy_version="1",
                new_strategy_digest=new,
                operator="ops",
            )
            self.coordinator.complete_strategy_switch(
                alias, "alpha", handoff_mode="retain_legacy", operator="ops"
            )
            sample()
            self.publish("ALT", price=50)
            sample()
            self.dispatch(
                "deactivate",
                dict(strategy_id="pair", version="1", run_id=new, confirm=True),
            )
            sample()
            self.coordinator.set_subaccount_execution_mode(alias, "alpha", "disabled")
            sample()

        with patch.object(
            worker.pretrade_quotes.Equity,
            "book",
            autospec=True,
            side_effect=worker.pretrade_quotes.Equity.book,
        ) as book:
            self.run_once("paper", follow=watch)
        self.assertEqual(
            [call.args[1] for call in book.call_args_list],
            [SYMBOL, "ALT.XNAS", "ALT.XNAS"],
        )
        empty, initial, missing, switched, revoked, disabled = pages
        self.assertEqual(empty, [])
        self.assertEqual((initial[0]["inputs"], initial[0]["target"]), ([SYMBOL], 20))
        self.assertEqual(
            (missing[0]["inputs"], missing[0]["reason"]),
            (["ALT.XNAS"], "local_quote_unavailable"),
        )
        self.assertEqual(
            (switched[0]["binding_revision"], switched[0]["target"]), (2, 40)
        )
        self.assertEqual(
            switched[0]["reason"], "pre_switch_or_replayed_signal_timestamp"
        )
        self.assertEqual(revoked[0]["reason"], "approval_required")
        self.assertEqual(
            (disabled[0]["status"], disabled[0]["inputs"]), ("disabled", [])
        )
        self.assertFalse(self.connections)

    def test_revoke_during_contract_preparation_is_checked_again_at_submit(self):
        alias = self.entity("live")
        permit = self.permit("live")
        self.now = DAY.opens + SECOND
        self.publish()
        self.before_send.side_effect = lambda: self.coordinator.revoke_live_execution(
            alias
        )
        receipt = self.run_once("live", permit)
        self.assertEqual(receipt["status"], "blocked", receipt)
        self.assertFalse(self.messages)
        self.run_once("live", permit, ok=False)

    def test_authority_eof_during_contract_preparation_cannot_write(self):
        self.entity("paper")
        permit = self.permit("paper")
        self.now = DAY.opens + SECOND
        self.publish()
        self.before_send.side_effect = lambda: self.pipe.close()
        receipt = self.run_once("paper", permit)
        self.assertEqual(receipt["reason"], "authorization_required", receipt)
        self.assertFalse(self.messages)

    def test_mismatched_route_or_holdings_and_stale_quote_cannot_write(self):
        self.entity("live")
        permit = self.permit("live", contracts={"ALT.XNAS": 88})
        self.now = DAY.opens + 5 * SECOND
        self.publish(age=4 * SECOND)
        self.assertEqual(
            self.run_once("live", permit)["reason"], "contract_not_approved"
        )
        self.assertEqual(self.run_once("live")["status"], "blocked")
        self.publish()
        self.positions[ACCOUNTS["paper"]] = 4
        self.now = DAY.opens - SECOND
        self.entity("paper")
        permit = self.permit("paper")
        self.now = DAY.opens + 5 * SECOND
        receipt = self.run_once("paper", permit)
        self.assertEqual(receipt["reason"], "position_mismatch", receipt)
        self.assertFalse(self.messages)

    def declaration(self):
        import unified_fixture as fixture
        from test_unified_workflow import CHOICE, DECISION
        from fertile_finance.runtime.unified import (
            Evaluation,
            Workspace,
            indicator,
            expression,
            strategy,
        )
        from fertile_finance.runtime.unified.cleaning import publish_cleaning

        self.enterContext(
            patch.object(fixture, "time_ns", side_effect=lambda: self.now)
        )
        ws = Workspace(self.lab)
        calendar = sessions(date(2025, 1, 1), DAY.day)[-123:-1]

        def sources(version, n, *, changed=False):
            data = {}
            for alias, name in (("asset", SYMBOL), ("peer", "ALT.XNAS")):
                domain = "synthetic/" + alias

                def alter(rows):
                    for i, (row, session) in enumerate(zip(rows, calendar)):
                        row.update(
                            timezone="America/New_York",
                            calendar="XNYS",
                            exchange_ts_ns=session.closes,
                            first_available_ts_ns=session.closes,
                            recorded_ts_ns=session.closes,
                        )
                        if alias == "peer":
                            for field in ("open_px", "high_px", "low_px", "close_px"):
                                row[field] += 7
                            if changed and i == 20:
                                row["close_px"] += 1

                fixture.seed(
                    self.lab,
                    n=n,
                    domain=domain,
                    instrument=name,
                    mutate=alter,
                    version=version,
                )
                q = ws.query(
                    domain,
                    instrument=name,
                    start=str(calendar[0].day),
                    end=str(calendar[n - 1].day),
                    version=version,
                )
                publish_cleaning(
                    ws.transport,
                    q.manifest,
                    input_rows=n,
                    excluded={},
                    checks=["calendar"],
                    input_sha256="c" * 64,
                )
                data[alias] = ws.source(domain, name, version=version)
            return data

        request = fixture.idea(
            data=sources("1", 121),
            documents=[],
            steps=[
                indicator("r", "return", "asset.close", period=7),
                indicator("other", "return", "peer.close", period=7),
                expression("gap", ("sub", "other", ("mul", "r", "0.5")), unit="ratio"),
            ],
            evaluate=Evaluation(
                "gap",
                horizons=(2, 7),
                holding_bars=3,
                strategies=(
                    strategy(
                        "control",
                        {"gap": "1"},
                        threshold="-1",
                        holding_bars=2,
                        cost_bps="5",
                        stop_loss="0.1",
                        percent="0.2",
                    ),
                ),
                focus="control",
            ),
        )
        result = ws.test(request)
        result.review(**DECISION)
        info = ws.propose("momentum", 1, **CHOICE)
        ws.replay_candidate(info["sha256"])

        def pins(version, *, changed=False):
            updates = sources(version, 122, changed=changed)
            fields = info["candidate"]["inputs"]
            from dataclasses import replace

            return dict(
                strategy_digest=info["sha256"],
                inputs={
                    k: ws.query(replace(v, fields=tuple(fields[k]["fields"]))).pin()
                    for k, v in updates.items()
                },
            )

        return info["sha256"], pins

    def test_independent_multi_input_approval_extension_and_multiday_holding(self):
        from fertile_finance.runtime import account_strategies as rules
        from fertile_finance.runtime.execution_checks import Halt

        key, pins = self.declaration()
        self.run_id = self.choose("ALT.XNAS")
        self.entity("live")
        self.entity("paper", key=key, ident="momentum-rule")
        self.assertNotIn(
            key,
            [
                v["strategy_digest"]
                for v in self.dispatch("account-strategies", {})["strategies"]
            ],
        )
        choice = approve(self.lab, key, "declaration")
        self.assertEqual(
            (choice["holding_bars"], choice["inputs"]), (2, [SYMBOL, "ALT.XNAS"])
        )
        permit = self.permit("paper")
        self.now = DAY.opens + SECOND
        self.publish()
        self.publish("ALT", price=50)
        get_book = worker.pretrade_quotes.Equity.book
        with patch.object(
            worker.pretrade_quotes.Equity, "book", autospec=True, side_effect=get_book
        ) as book:
            live = self.run_once("live")
            self.assertEqual((live["inputs"], live["target"]), (["ALT.XNAS"], 40))
            self.assertEqual(
                [call.args[1] for call in book.call_args_list], ["ALT.XNAS"]
            )
            book.reset_mock()
            self.assertEqual(self.run_once("paper", permit)["reason"], "stale_input")
            self.assertEqual([call.args[1] for call in book.call_args_list], [SYMBOL])
        update = pins("2")
        rules.extend(self.lab, update, digest(update))
        bad = pins("3", changed=True)
        with self.assertRaises(Halt):
            rules.extend(self.lab, bad, digest(bad))
        receipt = self.run_once("paper", permit)
        self.assertEqual((receipt["status"], receipt["held"]), ("filled", 19), receipt)
        self.now = DAY.closes - SECOND
        self.publish()
        holding = self.run_once("paper")
        self.assertEqual((holding["held"], holding["target"]), (19, 19))
        self.assertEqual(len(self.messages), 1)
        rules.revoke(self.lab, key)
        self.assertEqual(self.run_once("paper")["reason"], "approval_required")

    def test_supervisor_restart_old_locks_and_invalid_receipts(self):
        from hashlib import sha256
        from fertile_finance.runtime.strategy_lab_execution import _ledger
        from fertile_finance.runtime.lab_files import Refused

        self.entity("live")
        permit = self.permit("live")
        self.now = DAY.opens + SECOND
        self.publish()
        folder = self.root / "finance-state" / "decisions"
        folder.mkdir(mode=0o700, parents=True)
        name = "live-" + sha256(ACCOUNTS["live"].encode()).hexdigest()[:24]
        with _ledger(folder / (name + ".sqlite3")):
            self.run_once("live", permit, ok=False)
        with SubAccountCoordinator(self.db):
            self.run_once("live", permit, ok=False)

        def parent_lost(w):
            self.pipe.close()
            w.tick()

        self.run_once("live", follow=parent_lost, ok=False)
        self.assertFalse(self.connections)
        page = self.run_once("live")
        store(
            self.lab,
            "account-receipts/live.json",
            [dict(page, private="not a public field")],
            replace=True,
        )
        with self.assertRaises(Refused):
            self.dispatch("account-strategies", {})

    def test_no_unapproved_asset_route_or_mutated_target(self):
        key = self.choose("UNROUTED.XXYZ")
        self.entity("paper", key=key)
        permit = self.permit("paper")
        self.now = DAY.opens + SECOND
        receipt = self.run_once("paper", permit)
        self.assertEqual(receipt["reason"], "unsupported_execution_asset")
        store(
            self.lab,
            "execution-grant.json",
            dict(self.grant, non_display_execution=False),
            replace=True,
        )
        self.run_once("paper", permit, ok=False)
        self.assertFalse(self.connections)

    def _selection(self):
        return dict(strategy_id="pair", version="1", run_id=self.run_id, confirm=True)

    def test_independent_lab_scopes_and_stops_across_channels(self):
        self.entity("paper")
        paper = self.permit("paper")
        key = self.choose("ALT.XNAS")
        self.entity("live", key=key)
        live = self.permit("live", contracts={"ALT.XNAS": 38})
        self.assertEqual(
            {
                s["strategy_digest"]
                for s in self.dispatch("account-strategies", {})["strategies"]
            },
            {self.run_id, key},
        )
        self.now = DAY.opens + SECOND
        self.publish()
        self.publish("ALT", 50)
        first = self.run_once("paper", paper)
        second = self.run_once("live", live)
        self.assertEqual((first["inputs"], first["held"]), ([SYMBOL], 20), first)
        self.assertEqual((second["inputs"], second["held"]), (["ALT.XNAS"], 40), second)
        self.now += SECOND
        self.publish(price=88)
        self.publish("ALT", 49)
        self.assertEqual(self.run_once("paper", paper)["reason"], "stop_loss")
        self.assertEqual(self.run_once("live", live)["held"], 40)
        self.now += SECOND
        self.publish("ALT", 44)
        self.assertEqual(self.run_once("live", live)["reason"], "stop_loss")
        self.assertEqual(
            [o.totalQuantity for o in self.messages], ["20", "40", "20", "40"]
        )

    def test_adding_a_second_lab_symbol_keeps_first_stop_and_exact_revocation(self):
        self.entity("paper")
        permit = self.permit("paper")
        self.now = DAY.opens + SECOND
        self.publish()
        self.assertEqual(self.run_once("paper", permit)["held"], 20)
        second = self.choose("ALT.XNAS")
        self.now += SECOND
        self.publish(price=88)
        result = self.run_once("paper", permit)
        self.assertEqual((result["reason"], result["held"]), ("stop_loss", 0), result)
        self.dispatch("deactivate", self._selection())
        self.assertEqual(self.run_once("paper", permit)["reason"], "approval_required")
        self.assertEqual(
            [
                s["strategy_digest"]
                for s in self.dispatch("account-strategies", {})["strategies"]
            ],
            [second],
        )
        self.assertEqual(len(self.messages), 2)

    def test_registration_retires_same_identity_across_venue_aliases(self):
        self.entity("paper")
        permit = self.permit("paper")
        for name in ("stock:SYN:XNYS", "SYN.NYSE", SYMBOL):
            new = self.choose(name)
            self.assertEqual(
                [
                    s["strategy_digest"]
                    for s in self.dispatch("account-strategies", {})["strategies"]
                ],
                [new],
            )
        register(self.lab, self.panel, allow_signals=False, instrument=SYMBOL)
        self.choose("ALT.XNAS")
        self.now = DAY.opens + SECOND
        self.publish()
        self.assertEqual(self.run_once("paper", permit)["reason"], "approval_required")
        self.assertFalse(self.messages)

    def test_reactivating_both_channels_cannot_trade_during_withdrawal(self):
        for channel in ACCOUNTS:
            self.entity(channel)
        permits = {ch: self.permit(ch) for ch in ACCOUNTS}
        self.dispatch("deactivate", self._selection())
        self.now = DAY.opens + SECOND
        self.publish()
        for ch in ACCOUNTS:
            self.assertEqual(
                self.run_once(ch, permits[ch])["reason"], "approval_required"
            )
        self.now += SECOND
        self.dispatch("activate", self._selection())
        self.publish()
        for ch in ACCOUNTS:
            self.assertEqual(self.run_once(ch, permits[ch])["reason"], "expired")
        self.assertFalse(self.messages)

    def test_repeat_selection_is_idempotent_but_reactivation_at_preflight_blocks(self):
        for ch in ACCOUNTS:
            self.entity(ch)
        permits = {ch: self.permit(ch) for ch in ACCOUNTS}
        self.now = DAY.opens + SECOND
        self.dispatch("activate", self._selection())
        self.publish()
        self.assertEqual(self.run_once("live", permits["live"])["held"], 20)

        def reselect():
            self.now += SECOND
            self.dispatch("deactivate", self._selection())
            self.dispatch("activate", self._selection())

        self.before_send.side_effect = reselect
        result = self.run_once("paper", permits["paper"])
        self.assertEqual(result["reason"], "binding_changed", result)
        self.before_send.side_effect = None
        self.now += SECOND
        self.publish(price=88)
        self.assertEqual(self.run_once("live", permits["live"])["reason"], "stop_loss")
        self.assertEqual([o.account for o in self.messages], [ACCOUNTS["live"]] * 2)

    def test_unobserved_entry_during_disabled_parent_does_not_replay(self):
        alias = self.entity("paper")
        permit = self.permit("paper")
        self.coordinator.set_entity_execution_mode(alias, "disabled")
        self.now = DAY.opens + SECOND
        self.publish()
        self.coordinator.set_entity_execution_mode(alias, "execution_enabled")
        self.assertEqual(self.run_once("paper", permit)["reason"], "expired")
        self.assertFalse(self.connections)

    def test_off_on_during_preflight_blocks_parent_and_child(self):
        c = self.coordinator
        for ch in ACCOUNTS:
            self.entity(ch)
        permits = {ch: self.permit(ch) for ch in ACCOUNTS}
        self.now = DAY.opens + SECOND

        def toggle():
            self.now += SECOND
            for mode in ("disabled", "execution_enabled"):
                if ch == "paper":
                    c.set_entity_execution_mode("paper_desk", mode)
                else:
                    c.set_subaccount_execution_mode("live_desk", "alpha", mode)

        self.before_send.side_effect = toggle
        for ch in ACCOUNTS:
            self.publish()
            result = self.run_once(ch, permits[ch])
            self.assertEqual(result["reason"], "stale_signal_before_send", result)
        self.assertFalse(self.messages)

    def test_enabled_again_allows_new_protective_exit(self):
        alias = self.entity("paper")
        permit = self.permit("paper")
        self.now = DAY.opens + SECOND
        self.publish()
        self.assertEqual(self.run_once("paper", permit)["held"], 20)
        for mode in ("disabled", "execution_enabled"):
            self.now += SECOND
            self.coordinator.set_entity_execution_mode(alias, mode)
            self.coordinator.set_subaccount_execution_mode(alias, "alpha", mode)
        self.now += SECOND
        self.publish(price=88)
        result = self.run_once("paper", permit)
        self.assertEqual((result["reason"], result["held"]), ("stop_loss", 0), result)

    def test_disabled_sibling_only_contributes_required_mark(self):
        alias = self.entity("paper")
        key = self.choose("ALT.XNAS")
        c = self.coordinator
        c.register_sub_account(
            alias,
            "beta",
            allocated_capital="10000",
            strategy_id="pair",
            strategy_version="1",
            strategy_digest=key,
        )
        c.bind_subaccount_risk_profile(
            alias, "beta", _child_profile("beta-profile", "10000")
        )
        permit = self.permit("paper", contracts={SYMBOL: 37, "ALT.XNAS": 38})
        c.set_subaccount_execution_mode(alias, "beta", "execution_enabled")
        self.now = DAY.opens + SECOND
        self.publish()
        self.publish("ALT", 50)
        self.run_once("paper", permit)
        self.assertEqual(
            c.risk_engine.load_entity_ledger(alias).aggregated_positions(),
            {SYMBOL: 20, "ALT.XNAS": 40},
        )
        c.set_subaccount_execution_mode(alias, "beta", "disabled")
        self.now += 5 * SECOND
        self.publish(price=88)
        self.publish("ALT", 44)
        result = self.run_once("paper", permit)
        self.assertEqual((result["reason"], result["held"]), ("stop_loss", 0), result)
        sibling = self.dispatch("account-strategies", {})["receipts"][1]
        self.assertEqual(
            (sibling["status"], sibling["inputs"], sibling["target"]),
            ("disabled", [], None),
        )
        self.assertEqual(
            c.risk_engine.load_entity_ledger(alias).aggregated_positions(),
            {"ALT.XNAS": 40},
        )
        self.assertEqual(len(self.messages), 3)

    def test_off_target_position_change_at_contract_preflight_blocks(self):
        self.entity("paper")
        permit = self.permit("paper")
        self.now = DAY.opens + SECOND
        self.publish()
        venue = self.native.return_value[1]
        original = venue.reqContractDetails

        def changed(client, request, item):
            original(client, request, item)
            client.wrapper.position(
                client.account, SimpleNamespace(conId=38), Decimal(3), 0
            )

        with patch.object(venue, "reqContractDetails", changed):
            result = self.run_once("paper", permit)
        self.assertEqual(result["reason"], "position_changed", result)
        self.assertFalse(self.messages)

    def test_new_quote_at_same_price_blocks_and_preserves_cause_across_restart(self):
        self.entity("paper")
        permit = self.permit("paper")
        self.now = DAY.opens + SECOND
        self.publish()

        def refresh():
            self.now += SECOND
            self.publish()

        self.before_send.side_effect = refresh
        self.assertEqual(self.run_once("paper", permit)["reason"], "quote_changed")
        refresh()
        self.assertEqual(self.run_once("paper", permit)["reason"], "quote_changed")
        self.assertFalse(self.messages)

    def _full_budget(self):
        ident = dict(strategy_id="pair", version="1")
        cfg = config(mode="neural", stop_loss="0.1", percent="1")
        run = self.dispatch("backtest", dict(ident, config=cfg))
        self.dispatch("activate", dict(ident, run_id=run["run_id"], confirm=True))
        alias = self.entity("paper", key=run["run_id"])
        c = self.coordinator
        c.bind_entity_risk_profile(
            alias,
            replace(_parent_profile("p2"), max_symbol_weight=Decimal(1), digest=""),
        )
        c.bind_subaccount_risk_profile(
            alias,
            "alpha",
            replace(
                _child_profile("c2", "10000"), max_symbol_weight=Decimal(1), digest=""
            ),
        )
        permit = self.permit("paper")
        self.now = DAY.opens + SECOND
        self.publish()
        return alias, permit

    def test_zero_research_cost_full_budget_leaves_real_commission_room(self):
        alias, permit = self._full_budget()
        receipt = self.run_once("paper", permit)
        self.assertEqual((receipt["held"], receipt["target"]), (99, 99), receipt)
        sub = self.coordinator.risk_engine.load_entity_ledger(alias).sub_accounts[
            "alpha"
        ]
        self.assertEqual(sub.available_cash, Decimal("99.85"))
        self.assertEqual(sub.fees_paid, Decimal("0.15"))
        self.assertEqual(self.positions[ACCOUNTS["paper"]], 99)

    def test_private_fee_override_can_reduce_entry_but_never_prevent_exit(self):
        _, permit = self._full_budget()
        name = "account-fee-reserve.json"
        store(self.lab, name, dict(minimum_usd="102", per_share_usd="0.01"))
        self.assertEqual(self.run_once("paper", permit)["held"], 98)
        store(self.lab, name, dict(minimum_usd="0", per_share_usd="0.01"), replace=True)
        self.now += SECOND
        self.publish(price=88)
        self.assertEqual(self.run_once("paper", permit)["reason"], "stop_loss")

    def test_missing_commission_stays_unknown_until_actual_recovery(self):
        alias = self.entity("live")
        permit = self.permit("live")
        self.now = DAY.opens + SECOND
        self.publish()
        self.wire_fee = None
        result = self.run_once("live", permit)
        self.assertEqual(result["status"], "reconcile_required", result)
        c = self.coordinator
        with c.risk_engine._immediate_tx() as db:
            self.assertFalse(
                db.execute(
                    "SELECT 1 FROM attribution_snapshots WHERE fee_known=1"
                ).fetchall()
            )
        self.now += SECOND
        self.publish()
        recovered = self.run_once("live", permit)
        self.assertEqual(recovered["held"], 20, recovered)
        self.assertEqual(
            c.risk_engine.load_entity_ledger(alias).sub_accounts["alpha"].fees_paid,
            Decimal("0.15"),
        )
        self.assertEqual(len(self.messages), 1)

    def test_explicit_zero_commission_can_be_attributed(self):
        self.entity("paper")
        permit = self.permit("paper")
        self.now = DAY.opens + SECOND
        self.publish()
        self.wire_fee = 0.0
        self.assertEqual(self.run_once("paper", permit)["status"], "filled")
        with self.coordinator.risk_engine._immediate_tx() as db:
            fee = db.execute(
                "SELECT fee,fee_known FROM attribution_snapshots WHERE filled_shares>0"
            ).fetchone()
            self.assertEqual(tuple(fee), ("0", 1))

    def test_actual_commission_above_reserve_is_attributed_and_paused(self):
        alias, permit = self._full_budget()
        self.wire_fee = 2.0
        result = self.run_once("paper", permit)
        self.assertEqual(
            (result["status"], result["held"]), ("reconcile_required", 99), result
        )
        self.assertEqual(result["reason"], "commission_over_reserve")
        c = self.coordinator
        sub = c.risk_engine.load_entity_ledger(alias).sub_accounts["alpha"]
        self.assertEqual((sub.available_cash, sub.fees_paid), (98, 2))
        self.assertFalse(c.list_parent_orders(alias, active_only=True))
        with c.risk_engine._immediate_tx() as db:
            state = db.execute(
                "SELECT reconciliation_clean,reconciliation_reason FROM entity_accounts"
            ).fetchone()
            self.assertEqual(tuple(state), (0, "commission_over_reserve"))
        self.run_once("paper", permit, ok=False)
        watch = self.run_once("paper")
        self.assertEqual(
            (watch["status"], watch["reason"]),
            ("reconcile_required", "commission_over_reserve"),
        )
        self.assertEqual(len(self.messages), 1)

    def test_commission_above_all_cash_retains_exact_fact_for_controlled_repair(self):
        alias, permit = self._full_budget()
        self.wire_fee = 101.0
        result = self.run_once("paper", permit)
        self.assertEqual(
            (result["status"], result["held"]), ("reconcile_required", None)
        )
        c = self.coordinator
        with c.risk_engine._immediate_tx() as db:
            row = db.execute(
                "SELECT reason,evidence FROM coordinator_conflicts"
            ).fetchone()
            self.assertEqual(row["reason"], "insufficient_available_cash")
            fact = BrokerFillFact(**worker.decode(row["evidence"])[0])
        self.assertEqual((fact.filled_quantity, fact.broker_fee), (99, 101))
        self.assertEqual(len(c.list_parent_orders(alias, active_only=True)), 1)
        self.run_once("paper", permit, ok=False)
        # Model the owner's explicit allocation after verifying the real fill.
        c.allocate_fixed(alias, {"alpha": "10100"})
        settled = c.handle_broker_fill(alias, fact, check_fee_reserve=True)
        self.assertTrue(settled.fee_over_reserve)
        self.assertTrue(c.handle_broker_fill(alias, fact).duplicate_ignored)
        sub = c.risk_engine.load_entity_ledger(alias).sub_accounts["alpha"]
        self.assertEqual((sub.available_cash, sub.fees_paid), (99, 101))
        self.assertEqual(
            sub.position_quantity(SYMBOL), self.positions[ACCOUNTS["paper"]]
        )
        self.assertFalse(c.list_parent_orders(alias, active_only=True))
        self.assertEqual(len(self.messages), 1)

    def test_latest_switch_check_before_submit(self):
        alias = self.entity("paper")
        permit = self.permit("paper")
        self.now = DAY.opens + SECOND
        self.publish()
        self.before_send.side_effect = lambda: (
            self.coordinator.set_subaccount_execution_mode(alias, "alpha", "disabled")
        )
        receipt = self.run_once("paper", permit)
        self.assertEqual(receipt["status"], "blocked")
        self.assertFalse(self.messages)

    def test_same_strategy_two_exact_settings_share_one_quote_and_parent(self):
        alias = self.entity("paper")
        config2 = config(mode="linear", percent="0.1", stop_loss="0.2")
        ident = dict(strategy_id="pair", version="1")
        run = self.dispatch("backtest", dict(ident, config=config2))
        key = run["run_id"]
        confirmation = dict(ident, run_id=key, confirm=True)
        self.dispatch("activate", confirmation)
        self.assertEqual(
            [
                s["strategy_digest"]
                for s in self.dispatch("account-strategies", {})["strategies"]
            ],
            [self.run_id, key],
        )
        c = self.coordinator
        c.register_sub_account(
            alias,
            "beta",
            allocated_capital="10000",
            strategy_id="pair",
            strategy_version="1",
            strategy_digest=key,
        )
        c.bind_subaccount_risk_profile(
            alias, "beta", _child_profile("beta-profile", "10000")
        )
        permit = self.permit("paper")
        c.set_subaccount_execution_mode(alias, "beta", "execution_enabled")
        self.now = DAY.opens + SECOND
        self.publish()
        get_book = worker.pretrade_quotes.Equity.book
        with patch.object(
            worker.pretrade_quotes.Equity, "book", autospec=True, side_effect=get_book
        ) as book:
            receipt = self.run_once("paper", permit)
            self.assertEqual(receipt["status"], "filled", receipt)
            self.assertEqual(book.call_count, 1)
        receipts = self.dispatch("account-strategies", {})["receipts"]
        self.assertEqual(
            [
                (r["sub_account_id"], r["held"], Decimal(r["stop_price"]))
                for r in receipts
            ],
            [("alpha", 20, Decimal(90)), ("beta", 10, Decimal(80))],
        )
        self.assertEqual([msg.totalQuantity for msg in self.messages], ["30"])
        self.assertEqual(
            [
                (r["last_order"]["requested"], r["last_order"]["filled"])
                for r in receipts
            ],
            [(20, 20), (10, 10)],
        )
        self.dispatch("deactivate", confirmation)
        receipt = self.run_once("paper", permit)
        self.assertEqual(receipt["status"], "holding", receipt)
        self.assertEqual(
            self.dispatch("account-strategies", {})["receipts"][1]["reason"],
            "approval_required",
        )
        self.assertEqual(len(self.messages), 1)

    def test_bound_minute_plan_reads_current_complete_reference_bar_before_order(self):
        from fertile_finance.runtime import strategy_library as library
        from fertile_finance.data_layer import databento_store as market
        from test_minute_strategy import document
        from test_minute_roles import digest as canonical_sha, encoded, template

        doc = document()
        doc["apiVersion"] = "fertile.finance/paper-strategy/v2"
        spec = doc["spec"]
        spec.pop("instrument_id")
        spec.pop("asset")
        spec["inputs"] = {"target": "stock", "benchmark": "stock"}
        spec["factors"]["x"]["input"] = "benchmark"
        names = {"target": SYMBOL, "benchmark": "ALT.XNAS"}
        # Synthetic historical-match fixture, never a production registration.
        trial = template()["evidence"]["backtests"][0]
        trial.update(
            kind="historical", instruments=names, spec_sha256=canonical_sha(spec)
        )
        doc["evidence"] = dict(development=list(names.values()), backtests=[trial])
        req: dict = dict(
            apiVersion="fertile.finance/paper-binding/v1",
            kind="PaperBinding",
            id="test.minute",
            version="1.2.3",
            strategy_sha256=canonical_sha(doc),
            instruments=names,
            backtest_id=trial["id"],
        )
        raw = encoded(req)
        key = canonical_sha(req)
        if "FINANCE_STRATEGY_BIN" in os.environ:
            private = Path(self.enterContext(TemporaryDirectory())).resolve()
            mounted = Path(self.enterContext(TemporaryDirectory())).resolve()
            library.compiler(
                "register-paper", "--format", "json", "-", raw=encoded(doc)
            )
            library.sync(library.Mounted(mounted))
            library._write(private / "request", raw)
            receipt = library.bind(private / "request", private / "plan")
            self.assertEqual(
                (receipt["plan_sha256"], receipt["evidence"]), (key, "historical")
            )
        else:
            (self.root / "private-strategies").mkdir(mode=0o700)
            library._write(library._binding_path(key, create=True), raw)
            bound = dict(
                plan_sha256=key,
                canonical=raw.decode(),
                evidence="historical",
                strategy=dict(
                    canonical=encoded(doc).decode(), strategy=dict(warmup_bars=3)
                ),
            )
            self.enterContext(patch.object(library, "compiler", return_value=bound))
        self.assertEqual(
            approve(self.lab, key, "minute")["inputs"], [SYMBOL, "ALT.XNAS"]
        )
        self.entity("paper", key=key, ident=req["id"], version=req["version"])
        minute = 60 * SECOND
        self.now = DAY.opens + 3 * minute - SECOND
        permit = self.permit("paper")
        self.now += 2 * SECOND
        self.publish()

        def add(symbol, venue, values):
            listing = self.root / (symbol + ".csv")
            text = (
                "symbol,venue,asset,since,until,available_ns,version\n"
                f"{symbol},{venue},stock,{DAY.day},,{DAY.opens},v1\n"
            )
            library._write(listing, text.encode())
            with market.store(self.root, create=True) as db:
                market.references(db, listing, "definitions", b"fixture")
                for slot, px in enumerate(values):
                    start = DAY.opens + slot * minute
                    row = dict(
                        dataset="EQUS.MINI",
                        ts_event=start,
                        symbol=symbol,
                        instrument_id=42 if symbol == "SYN" else 43,
                        volume=20,
                        **{k: px * SECOND for k in ("open", "close", "low", "high")},
                    )
                    self.assertEqual(
                        market.stage(
                            db,
                            self.series,
                            b"fixture",
                            [row],
                            now=start + minute,
                        ),
                        1,
                    )

        add("SYN", "NYSE", [100, 100, 100])
        self.assertEqual(self.run_once("paper", permit)["reason"], "source_unavailable")
        self.assertFalse(self.messages)
        add("ALT", "NASDAQ", [100, 100, 101])
        self.now += SECOND
        self.publish(instrument_id=777)
        self.assertEqual(self.run_once("paper", permit)["reason"], "wrong_quote_source")
        self.assertFalse(self.messages)
        self.now += SECOND
        self.publish()
        receipt = self.run_once("paper", permit)
        self.assertEqual((receipt["status"], receipt["held"]), ("filled", 2), receipt)
        self.assertEqual(Decimal(receipt["stop_price"]), Decimal("98.5"))
        self.run_once("paper", permit)
        self.assertEqual(len(self.messages), 1)


class FrozenRules(unittest.TestCase):
    def test_multi_period_kelly_only_observes_closed_training_positions(self):
        from fertile_finance.domain.research_execution import next_decision
        from test_strategy_lab import series

        data = series(*([50, 110] * 4 + [50, 90] + [50, 10] * 4))
        for sizing, fraction in (("kelly", "0.6"), ("half_kelly", "0.3")):
            cfg = config(sizing=sizing)
            for rows in (data, data[:13]):
                decision = next_decision(
                    rows, cfg, training_periods=10, holding_bars=2, equity=Decimal(1000)
                )
                self.assertEqual(decision["percent"], fraction)
        data[-1]["factors"]["one"] = None
        result = next_decision(
            data,
            config(),
            training_periods=10,
            holding_bars=2,
            equity=Decimal(1000),
            sparse=True,
        )
        self.assertFalse(result["enter"])

    def test_exact_holding_session_counts_include_the_fill_day(self):
        from fertile_finance.runtime.account_signals import evaluate

        chosen = SimpleNamespace(
            metadata={"frequency": "1d", "holding_bars": 2},
            config=config(stop_loss="0.1"),
            plan=None,
        )
        sub = SimpleNamespace(
            positions={
                SYMBOL: SimpleNamespace(
                    quantity=Decimal(20),
                    cost_basis=Decimal(2000),
                    lots=[SimpleNamespace(at_ms=CALENDAR[-2].opens // 10**6)],
                )
            }
        )
        for session, reason in ((CALENDAR[-2], "holding"), (DAY, "holding_period")):
            now = session.closes - SECOND
            book = SimpleNamespace(symbol=SYMBOL, bid=Decimal(99), observed_ns=now)
            self.assertEqual(evaluate(chosen, sub, None, book, now).reason, reason)
