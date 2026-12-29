"""Rehearse both account workers with the in-process SDK from the account suite."""

from types import SimpleNamespace
from importlib.util import find_spec
from unittest import TestCase, skipUnless
from unittest.mock import Mock

import test_accounts_execution as harness
from fertile_finance.runtime.account_gateway import _Gateway, AccountBroker
from fertile_finance.runtime.execution import Halt
from fertile_finance.runtime.pretrade_quotes import Equity


class WorkerBoundary(TestCase):
    @skipUnless(find_spec("ibapi"), "dedicated execution SDK")
    def test_new_authority_cannot_label_a_future_as_an_equity(self):
        fixture = harness.AccountWorker()
        self.addCleanup(fixture.doCleanups)
        fixture.setUp()
        for channel in ("paper", "live"):
            fixture.entity(channel)
            permit = fixture.permit(channel, contracts={"ES-20270319.XNYS": 37})
            fixture.run_once(channel, permit, ok=False)
        self.assertFalse(fixture.connections)
        self.assertFalse(fixture.messages)

    def test_untyped_symbol_cannot_acquire_an_equity_book(self):
        for name in (
            "ES-20270319.XNYS",
            "SOFR-202703.XNAS",
            "SPX.XNYS",
            "SPXW270319C06000000.XNYS",
        ):
            self.assertFalse(Equity.supports(name))
            with self.assertRaisesRegex(Halt, "unsupported_execution_asset"):
                AccountBroker.validate_instrument(name)
        self.assertTrue(Equity.supports("SYN.XNYS"))

    def test_conflicting_native_report_never_enters_stock_fill_queue(self):
        gateway = Mock(spec=_Gateway)
        for meta in [
            dict(secType="FUT"),
            dict(secType="OPT"),
            dict(currency="CAD"),
            dict(multiplier="50"),
        ]:
            _Gateway.execution_report(
                gateway, SimpleNamespace(conId=37, **meta), SimpleNamespace()
            )
            gateway._fail.assert_called_with("order_mismatch")
        self.assertEqual(gateway._fail.call_count, 4)
        gateway._collect.assert_not_called()


@skipUnless(find_spec("ibapi"), "dedicated execution SDK")
class CallbackBoundary(TestCase):
    def start(self, channel):
        self.fixture = f = harness.AccountWorker()
        self.addCleanup(f.doCleanups)
        f.setUp()
        f.entity(channel)
        permit = f.permit(channel)
        f.now = harness.DAY.opens + harness.SECOND
        f.publish()
        return f.native.return_value[1], permit

    def test_live_ioc_conflicting_execution_halts_posting(self):
        from unittest.mock import patch

        transport, permit = self.start("live")
        send = transport.placeOrderProtoBuf

        def mismatch(client, msg):
            callback = client.wrapper.execDetails

            def receive(req, contract, report):
                contract.secType = "FUT"
                contract.multiplier = "50"
                callback(req, contract, report)

            with patch.object(client.wrapper, "execDetails", receive):
                send(client, msg)

        with patch.object(transport, "placeOrderProtoBuf", mismatch):
            out = self.fixture.run_once("live", permit)
        self.assertEqual(out["status"], "reconcile_required", out)
        self.assertEqual(len(self.fixture.messages), 1)
        with self.fixture.coordinator.risk_engine._immediate_tx() as db:
            self.assertEqual(
                db.execute("SELECT COUNT(*) FROM coordinated_fill_receipts").fetchone()[
                    0
                ],
                0,
            )

    def test_paper_details_with_conflicting_multiplier_never_reach_adapter(self):
        from unittest.mock import patch

        transport, permit = self.start("paper")
        details = transport.reqContractDetails

        def bad(client, req, spec):
            spec.multiplier = "50"
            details(client, req, spec)

        with patch.object(transport, "reqContractDetails", bad):
            result = self.fixture.run_once("paper", permit)
        self.assertEqual(result["reason"], "contract_mismatch", result)
        self.assertFalse(self.fixture.messages)
