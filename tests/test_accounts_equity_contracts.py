"""Offline route discovery across the same verified channel and SDK pipe as onboarding."""

from contextlib import redirect_stdout
from io import BytesIO, StringIO
import json
import logging
import sys
from types import SimpleNamespace as NS
import unittest
from unittest.mock import patch

from fertile_finance.domain.accounting import Invalid, token
from fertile_finance.runtime.accounts import ibkr, sdk_worker
from test_accounts_channels import Gateway, LIVE, MODE, PAPER


class Lookup(Gateway):
    complete = True
    ambiguous = False
    currency = "USD"
    endpoint = None

    def connect(self, host, port, client):
        if client != 99 or host != "127.0.0.1":
            raise AssertionError("wrong lookup endpoint")
        type(self).endpoint = (host, port)
        self.wrapper.managedAccounts({4002: PAPER, 4001: LIVE}[port])
        self.wrapper.nextValidId(1)

    def reqContractDetails(self, req_id, query):
        if (query.secType, query.currency, query.exchange) != ("STK", "USD", "SMART"):
            raise AssertionError("wrong query")
        if query.symbol != "NONE":
            for cid in [17, 18] if self.ambiguous else [17]:
                c = NS(
                    symbol=query.symbol,
                    secType="STK",
                    currency=self.currency,
                    primaryExchange="ARCA",
                    conId=cid,
                )
                self.wrapper.contractDetails(req_id, NS(contract=c))
        if self.complete:
            self.wrapper.contractDetailsEnd(req_id)

    def reqAccountUpdates(self, *args):
        raise AssertionError("no account subscription")

    def reqAllOpenOrders(self):
        raise AssertionError("no order requests")

    def reqExecutions(self, *args):
        raise AssertionError("no executions")


class Contracts(unittest.TestCase):
    def lookup(self, **changes):
        client = type("Reader", (Lookup,), changes)
        return ibkr.equity_contracts(
            "live", LIVE, ["SPY"], timeout=0.2, sdk=(object, client, NS, NS)
        )

    def test_pipe_requires_the_correct_read_only_port_and_returns_candidates_only(self):
        lookup = ibkr.equity_contracts
        self.addCleanup(logging.disable, logging.root.manager.disable)
        for mode, account in MODE.items():
            payload = dict(mode=mode, account=account, symbols=["SPY", "NONE"])
            stream = NS(buffer=BytesIO(json.dumps(payload).encode()))
            output = StringIO()
            with (
                patch.object(sys, "stdin", stream),
                patch.object(
                    ibkr,
                    "equity_contracts",
                    side_effect=lambda *a: lookup(*a, sdk=(object, Lookup, NS, NS)),
                ),
                redirect_stdout(output),
            ):
                self.assertEqual(sdk_worker.main(["--equity-contracts"]), 0)
            self.assertEqual(Lookup.endpoint, ("127.0.0.1", ibkr.PORTS[mode]))
            self.assertNotIn(account, output.getvalue())
            self.assertEqual(
                json.loads(output.getvalue()),
                {
                    "mode": mode,
                    "subject": token("ibkr", account),
                    "contracts": {
                        "NONE": [],
                        "SPY": [
                            dict(
                                symbol="SPY",
                                venue="ARCA",
                                con_id=17,
                                currency="USD",
                                asset="stk",
                            )
                        ],
                    },
                },
            )

    def test_ambiguous_remains_ambiguous_and_no_partial_or_invalid_result_escapes(self):
        self.assertEqual(
            [row["con_id"] for row in self.lookup(ambiguous=True)["contracts"]["SPY"]],
            [17, 18],
        )
        for change, code in [
            (dict(readonly=False), "read_only_required"),
            (dict(version=218), "read_only_required"),
            (dict(currency="EUR"), "invalid_data"),
            (dict(complete=False), "gateway_timeout"),
        ]:
            with self.subTest(change=change), self.assertRaisesRegex(Invalid, code):
                self.lookup(**change)
        for names in [
            [],
            ["SPY"] * 2,
            ["SPY.ARCX"],
            ["SPY", None],
            [f"T{n}" for n in range(33)],
        ]:
            with self.assertRaisesRegex(Invalid, "invalid_configuration"):
                ibkr.equity_contracts("paper", PAPER, names)
        with self.assertRaisesRegex(Invalid, "account_mismatch"):
            ibkr.equity_contracts("live", PAPER, ["SPY"], sdk=(object, Lookup, NS, NS))
