"""Provider contracts with public examples and local fakes. Never connect."""

from contextlib import closing
from dataclasses import replace
from decimal import Decimal as D
from hashlib import sha256
from importlib.util import find_spec
from pathlib import Path
import json
import os
import sqlite3
import tempfile
from types import SimpleNamespace as NS
import unittest
from unittest.mock import patch

from fertile_finance.domain.accounting import DAY, Invalid, token
from fertile_finance.runtime.accounts import (
    binance,
    hyperliquid,
    ibkr,
    inputs,
    paper,
    transport,
)

END = 1_700_000_000_000
START = END - 5_000
KEY = "test" * 6
ADDRESS = "0x" + "7" * 40
IB_PLAN = inputs.Account("reader", "ibkr", "paper", "margin", "USD", start=DAY)
PAPER_ACCOUNT = "DU" + "31415926"
ENV = {
    "IB_ACCOUNT_MODE": "paper",
    "IB_ALLOWED_ACCOUNT": PAPER_ACCOUNT,
    "IB_GATEWAY_ADDRESS": "127.0.0.1:4002",
}


class TransportTest(unittest.TestCase):
    def test_rate_limit_no_follow_and_allowlist(self):
        with patch.object(transport, "HTTPSConnection") as tls:
            connection = tls.return_value
            connection.getresponse.return_value.status = 429
            reader = transport.Reader(
                {"api_key": KEY, "api_secret": KEY, "address": ADDRESS}
            )
            for path in (
                "/api/v3/order",
                "/sapi/v1/asset/transfer?type=x",
                "https://localhost",
                "/exchange",
            ):
                with self.assertRaisesRegex(Invalid, "unsupported_operation"):
                    reader.get(path)
            with self.assertRaisesRegex(Invalid, "unsupported_operation"):
                reader.info("order")
            tls.assert_not_called()
            with self.assertRaisesRegex(Invalid, "rate_limit"):
                reader.get("/fapi/v3/account")
            self.assertEqual(tls.call_args.args[0], "fapi.binance.com")
            self.assertEqual(connection.request.call_args.args[0], "GET")
            self.assertNotIn(KEY, connection.request.call_args.args[1])
            connection.getresponse.return_value.status = 302
            with self.assertRaisesRegex(Invalid, "provider_response"):
                reader.info("allMids")
            self.assertEqual(connection.request.call_args.args, ("POST", "/info"))
            self.assertEqual(
                json.loads(connection.request.call_args.kwargs["body"]),
                {"type": "allMids"},
            )
            self.assertEqual(tls.call_count, 2)
            self.assertEqual(connection.close.call_count, 2)

    def test_saturated_pages_never_skip_equal_timestamps(self):
        def page(a, b):
            return [t for t in range(a, b + 1)][:2]

        self.assertEqual(list(transport.windows(1, 7, 5, 2, page)), list(range(1, 8)))
        with self.assertRaisesRegex(Invalid, "history_limit"):
            list(transport.windows(1, 1, 5, 2, lambda *_: [1, 1]))

    def test_invalid_configuration_and_wallet_secret_rejected_offline(self):
        good = dict(
            id="safe",
            mode="live",
            source="hyperliquid",
            type="perpetual",
            currency="USDC",
            credentials=dict(address=ADDRESS),
        )
        with tempfile.TemporaryDirectory() as d:
            p = Path(d).resolve() / "accounts"
            for bad in [
                dict(url="https://local"),
                dict(type="spot"),
                dict(credentials=dict(address=ADDRESS, key=KEY)),
                dict(mode="paper"),
                dict(id=ADDRESS),
                dict(currency="USD"),
                dict(options={"custom": 1}),
            ]:
                p.write_text(json.dumps(dict(accounts=[{**good, **bad}])))
                p.chmod(0o600)
                with self.assertRaises(Invalid):
                    inputs.configuration(p)
            p.write_text(json.dumps(dict(accounts=[good])))
            _, plans = inputs.configuration(p)
            self.assertNotIn(ADDRESS, repr(plans))


class Exchange:
    def __init__(self, values):
        self.values = values
        self.calls = []

    def get(self, path, **kwargs):
        self.calls.append((path, kwargs))
        return self.values[path]

    info = get


class CryptoTest(unittest.TestCase):
    def setUp(self):
        self.trades = [
            dict(
                symbol="DEMOUSDT",
                id=1,
                orderId=123,
                time=START + 1,
                qty="1.01",
                price="100",
                isBuyer=True,
                commission="0.01",
                commissionAsset="DEMO",
            )
        ]
        self.values = {
            "/sapi/v1/account/apiRestrictions": dict(
                enableReading=True,
                enableSpotAndMarginTrading=False,
                enableWithdrawals=False,
                permitsUniversalTransfer=False,
            ),
            "/api/v3/account": dict(
                uid=1234,
                balances=[
                    dict(asset="USDT", free="2", locked="3"),
                    dict(asset="DEMO", free="1", locked="0"),
                ],
            ),
            "/api/v3/myTrades": self.trades,
            "/api/v3/ticker/price": dict(symbol="DEMOUSDT", price="120"),
            "/sapi/v1/capital/deposit/hisrec": [
                dict(id=12, status=1, insertTime=START, amount="1", coin="USDT")
            ],
            "/sapi/v1/capital/withdraw/history": [],
            "/sapi/v1/asset/transfer": {"total": 0},
        }
        self.plan = inputs.Account(
            "example",
            "binance_spot",
            "live",
            "spot",
            "USDT",
            options={"symbols": ["DEMOUSDT"]},
        )
        self.perps = inputs.Account(
            "alt",
            "hyperliquid",
            "live",
            "perpetual",
            "USDC",
            credentials={"address": ADDRESS},
        )

    def read_binance(self):
        snapshot = binance.read(self.plan, Exchange(self.values), START, END)
        assert isinstance(snapshot, inputs.Snapshot)
        return snapshot

    def test_spot_fee_and_permissions(self):
        snapshot = self.read_binance()
        self.assertEqual((snapshot.balance.equity, snapshot.balance.cash), (125, 5))
        self.assertEqual((snapshot.fills[0].change, snapshot.fills[0].cost), (1, 1))
        self.assertEqual(snapshot.moves[0].category, "deposit")
        for cap in [
            "enableFutures",
            "enableWithdrawals",
            "enableMargin",
            "enableSpotAndMarginTrading",
            "permitsUniversalTransfer",
            "enableNewAction",
        ]:
            limits = self.values["/sapi/v1/account/apiRestrictions"]
            previous = limits.copy()
            limits[cap] = True
            with self.assertRaisesRegex(Invalid, "read_only_required"):
                self.read_binance()
            self.values["/sapi/v1/account/apiRestrictions"] = previous

    def test_usdm_funding_transfers_and_no_duplicate_commission(self):
        self.plan = replace(self.plan, source="binance_usdm", kind="perpetual")
        self.values.update(
            {
                "/fapi/v1/multiAssetsMargin": {"multiAssetsMargin": False},
                "/fapi/v3/account": dict(
                    assets=[{"asset": "USDT", "walletBalance": "100"}],
                    totalMarginBalance="110",
                    totalWalletBalance="100",
                    totalInitialMargin="50",
                    availableBalance="60",
                    totalUnrealizedProfit="10",
                ),
                "/fapi/v3/positionRisk": [
                    dict(
                        positionAmt="-1",
                        positionSide="SHORT",
                        symbol="DEMOUSDT",
                        entryPrice="110",
                        markPrice="100",
                        unRealizedProfit="10",
                    )
                ],
                "/fapi/v1/income": [
                    dict(
                        incomeType=k,
                        time=START + 2,
                        symbol="DEMOUSDT",
                        tranId=i,
                        income="-1",
                        asset="USDT",
                    )
                    for i, k in enumerate(
                        ["FUNDING_FEE", "COMMISSION", "REALIZED_PNL", "TRANSFER"]
                    )
                ],
                "/fapi/v1/userTrades": [
                    dict(
                        self.trades[0],
                        side="SELL",
                        positionSide="SHORT",
                        commissionAsset="USDT",
                    )
                ],
            }
        )
        b = self.read_binance()
        self.assertEqual((b.balance.equity, b.balance.positions[0].value), (110, -100))
        self.assertEqual(
            (b.fills[0].instrument.bucket, b.fills[0].change), ("short", D("-1.01"))
        )
        self.assertEqual([m.category for m in b.moves], ["funding", "transfer"])
        self.values["/fapi/v1/multiAssetsMargin"]["multiAssetsMargin"] = True
        with self.assertRaisesRegex(Invalid, "unsupported_margin"):
            self.read_binance()

    def test_hyperliquid_legacy_wallets_no_shared_collateral(self):
        perp = dict(
            coin="DEMO",
            szi="2",
            positionValue="200",
            entryPx="97.75",
            unrealizedPnl="4.50",
        )
        buy = dict(
            coin="DEMO",
            side="B",
            sz="2",
            px="97.75",
            startPosition="0",
            tid=7,
            oid=9,
            time=START,
            feeToken="USDC",
            fee="0.05",
        )
        values = {
            "userAbstraction": "disabled",
            "clearinghouseState": dict(
                marginSummary=dict(accountValue="104.50", totalMarginUsed="50"),
                withdrawable="50",
                assetPositions=[dict(position=perp)],
            ),
            "allMids": {"DEMO": "100"},
            "spotMetaAndAssetCtxs": [
                {
                    "tokens": [dict(name="UNIT", index=1), dict(name="USDC", index=0)],
                    "universe": [dict(tokens=[1, 0], name="@1")],
                },
                [dict(markPx="102")],
            ],
            "spotClearinghouseState": dict(
                balances=[
                    dict(coin="USDC", total="10"),
                    dict(coin="UNIT", total="2", entryNtl="195.5"),
                ]
            ),
            "userFillsByTime": [buy, dict(buy, coin="@1")],
            "userNonFundingLedgerUpdates": [
                dict(
                    hash="test",
                    time=START + 1,
                    delta=dict(type="accountClassTransfer", usdc="1", toPerp=False),
                )
            ],
            "userFunding": [dict(time=END, delta=dict(coin="DEMO", usdc="-0.01"))],
        }
        perp_batch = hyperliquid.read(self.perps, Exchange(values), START, END)
        self.assertEqual(
            (perp_batch.balance.equity, perp_batch.balance.cash), (D("104.5"), 100)
        )
        self.assertEqual([m.amount for m in perp_batch.moves], [D("-1"), D("-0.01")])
        spot = replace(self.perps, source="hyperliquid_spot", kind="spot")
        spot_batch = hyperliquid.read(spot, Exchange(values), START, END)
        self.assertEqual(spot_batch.balance.equity, 214)
        self.assertEqual([f.instrument.symbol for f in spot_batch.fills], ["UNIT/USDC"])
        self.assertEqual([m.amount for m in spot_batch.moves], [1])
        self.assertNotEqual(perp_batch.subject, spot_batch.subject)
        values["userAbstraction"] = "unifiedAccount"
        with self.assertRaisesRegex(Invalid, "unsupported_margin"):
            hyperliquid.read(spot, Exchange(values), START, END)


class FakeGateway:
    """Only the API calls that the reader may ever make are implemented."""

    managed = PAPER_ACCOUNT
    readonly = True
    version = 219
    executed = PAPER_ACCOUNT
    ref = "local"
    calls = []

    def __init__(self, wrapper):
        self.wrapper = wrapper
        import threading

        self.stop = threading.Event()

    def connect(self, *args):
        self.calls.append(args)
        self.wrapper.managedAccounts(self.managed)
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

    def reqExecutions(self, key, f):
        self.calls.append((f.acctCode, f.lastNDays))
        self.c = NS(
            secType="STK",
            symbol="DEMO",
            localSymbol="DEMO",
            conId=100,
            multiplier="",
            currency="USD",
        )
        x = NS(
            execId="synthetic.0.01.01",
            time="20231114 22:13:16 UTC",
            acctNumber=self.executed,
            side="BOT",
            shares=D(2),
            price=100.25,
            orderRef=self.ref,
        )
        self.wrapper.execDetails(key, self.c, x)
        self.wrapper.execDetailsEnd(key)
        self.wrapper.commissionAndFeesReport(
            NS(execId=x.execId, commissionAndFees=0.15, currency="USD")
        )

    def reqAccountUpdates(self, subscribe, account):
        self.calls.append((subscribe, account))
        self.wrapper.updateAccountValue("NetLiquidation", "1300.12345", "USD", account)
        self.wrapper.updateAccountValue("TotalCashValue", "1099.62345", "USD", account)
        self.wrapper.updatePortfolio(self.c, D(2), 101.25, 202.5, 100.25, 2, 0, account)
        self.wrapper.accountDownloadEnd(account)


@patch.dict(os.environ, ENV, clear=True)
class IBTest(unittest.TestCase):
    def fetch(self, plan=IB_PLAN, **options):
        self.calls = []
        stub = type("Fake", (FakeGateway,), {**options, "calls": self.calls})
        return ibkr.read(plan, END, sdk=(object, stub, NS, NS), timeout=1)

    def test_real_sdk_surface_without_connect(self):
        if find_spec("ibapi") is None:
            self.skipTest("run with the locked Paper SDK")
        wrapper, client, execution_filter, cfg = ibkr._native()
        self.assertTrue(hasattr(client, "reqConfigProtoBuf"))
        self.assertTrue(hasattr(wrapper, "configResponseProtoBuf"))
        self.assertTrue(hasattr(wrapper, "commissionAndFeesReport"))
        self.assertTrue(hasattr(execution_filter(), "lastNDays"))
        self.assertEqual(cfg(reqId=1).reqId, 1)

    def test_reject_multiple_other_writable_and_unattested_live(self):
        for options in [
            dict(managed=PAPER_ACCOUNT + ",extra"),
            dict(executed="other"),
            dict(readonly=False),
        ]:
            with self.assertRaises(Invalid):
                self.fetch(**options)
        with self.assertRaisesRegex(Invalid, "invalid_configuration"):
            ibkr.identity(replace(IB_PLAN, options={"client_id": 93}))
        live = replace(IB_PLAN, mode="live")
        with self.assertRaisesRegex(Invalid, "account_mismatch"):
            self.fetch(live)
        account = "U" + "1234567"
        os.environ.update(
            IB_ACCOUNT_MODE="live",
            IB_ALLOWED_ACCOUNT=account,
            IB_GATEWAY_ADDRESS="127.0.0.1:4001",
        )
        with self.assertRaisesRegex(Invalid, "read_only_required"):
            self.fetch(live, managed=account, version=218)
        self.fetch(live, managed=account, executed=account)
        self.assertEqual(self.calls[0], ("127.0.0.1", 4001, 97))

    def test_join_execution_fee_and_paper_ledger(self):
        plan = "a" * 64
        stamp = str((END - 60_000) * 1_000_000)
        ref = "ft-" + sha256(f"{plan}/DEMO.XNAS/{stamp}".encode()).hexdigest()[:28]
        b = self.fetch(ref=ref)
        self.assertEqual(
            self.calls,
            [("127.0.0.1", 4002, 97), (PAPER_ACCOUNT, 1), (True, PAPER_ACCOUNT)],
        )
        self.assertEqual(b.balance.equity, D("1300.12345"))
        self.assertEqual(b.fills[0].price, D("100.25"))
        self.assertEqual(b.fills[0].fee, D("0.15"))
        self.assertNotIn(PAPER_ACCOUNT, repr(b))
        with tempfile.TemporaryDirectory() as d:
            root = Path(d).resolve()
            folder = root / "finance-state/decisions"
            folder.mkdir(parents=True)
            name = sha256(PAPER_ACCOUNT.encode()).hexdigest()[:24]
            with closing(sqlite3.connect(folder / f"paper-{name}.sqlite3")) as db, db:
                db.execute(
                    "CREATE TABLE executions(ref,plan,signal_ns,created_ns,instrument,delta,previous,target,replay_offset,con_id,price,status,filled)"
                )
                db.execute(
                    "INSERT INTO executions VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)",
                    (
                        ref,
                        plan,
                        stamp,
                        stamp,
                        "DEMO.XNAS",
                        2,
                        0,
                        2,
                        9,
                        100,
                        "101",
                        "Filled",
                        2,
                    ),
                )
            with closing(sqlite3.connect(folder / "decisions.sqlite3")) as db, db:
                db.execute(
                    "CREATE TABLE execution_targets(replay_offset,plan_sha256,instrument_id,signal_ns,shares,reference)"
                )
                db.execute(
                    "INSERT INTO execution_targets VALUES(?,?,?,?,?,?)",
                    (9, plan, "DEMO.XNAS", stamp, "2", "100.10"),
                )
            orders = paper.load(root, PAPER_ACCOUNT)
            warnings = set()
            fills, rows, comparison = paper.reconcile(
                b.fills, orders, b.balance.positions, warnings
            )
            self.assertFalse(warnings)
            self.assertEqual(rows[0]["price"], "100.25")
            self.assertEqual(rows[0]["limit_price"], "101")
            self.assertEqual(rows[0]["trace"], token("decision", plan, stamp))
            self.assertEqual(rows[0]["slippage"], "0.3")
            self.assertEqual(fills[0].reference, D("100.10"))
            self.assertEqual(comparison["confirmed"], 1)
            for changed in [
                replace(fills[0], quantity=D(1)),
                replace(fills[0], price=D(102)),
                replace(
                    fills[0], instrument=replace(fills[0].instrument, currency="EUR")
                ),
            ]:
                _, rows, result = paper.reconcile([changed], orders, [], warnings)
                self.assertEqual(rows[0]["check"], "mismatch")
                self.assertEqual(result["confirmed"], 0)
                self.assertEqual(result["position_differences"], 1)
            _, rows, result = paper.reconcile(
                [replace(fills[0], fee=None)], orders, b.balance.positions, warnings
            )
            self.assertEqual(rows[0]["check"], "fee_missing")
            self.assertEqual(result["confirmed"], 0)

    def test_offline_flex_fills_merge_with_gateway_without_double_counting(self):
        from fertile_finance.runtime.accounts import store

        doc = f'''<FlexQueryResponse><FlexStatements><FlexStatement accountId="{PAPER_ACCOUNT}"
            fromDate="20231111" toDate="20231113"><Trades>
            <Trade accountId="{PAPER_ACCOUNT}" levelOfDetail="EXECUTION" buySell="BUY" assetCategory="STK"
              ibExecID="synthetic.0.01.01" currency="USD" conid="100" symbol="DEMO" quantity="2"
              dateTime="20231114;221316" tradePrice="100.25" ibCommission="-0.15" ibCommissionCurrency="USD"/>
            </Trades><CashTransactions>
              <CashTransaction accountId="{PAPER_ACCOUNT}" type="Deposits &amp; Withdrawals"
                  transactionID="tx1" amount="250" currency="USD" dateTime="20231112;09:30:00"/>
              <CashTransaction accountId="{PAPER_ACCOUNT}" type="Dividends"
                  transactionID="tx2" amount="2.10" currency="USD" dateTime="20231113;091001"/>
            </CashTransactions></FlexStatement></FlexStatements></FlexQueryResponse>'''
        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            path = root / "statement.xml"
            path.write_text(doc)
            path.chmod(0o600)
            plan = replace(IB_PLAN, options=dict(timezone="UTC", flex_xml=str(path)))
            batch = self.fetch(plan)
            self.assertEqual(len(batch.fills), 2)
            self.assertEqual(len(batch.cash_coverage), 1)
            with store.writer(root) as db:
                store.configure(db, [plan], 120)
                for _ in range(2):
                    report = store.commit(db, plan, batch, root, END)
                    self.assertEqual(
                        (
                            report["fills"],
                            report["flows"],
                            report["known_fees"],
                            report["realized"],
                        ),
                        (1, 2, "0.15", "2.1"),
                    )
                    self.assertNotIn(PAPER_ACCOUNT, json.dumps(report))
            path.write_text(doc.replace(PAPER_ACCOUNT, "OTHER"))
            with self.assertRaisesRegex(Invalid, "account_mismatch"):
                ibkr.flex(plan, PAPER_ACCOUNT, END)
            path.write_text("<!DOCTYPE FlexQueryResponse>" + doc)
            with self.assertRaises(Invalid):
                ibkr.flex(plan, PAPER_ACCOUNT, END)

    def test_sdk_decoder_presence_and_pending_revisions(self):
        if find_spec("ibapi") is None:
            self.skipTest("run with the locked Paper SDK")
        from importlib import import_module

        codec = import_module("ibapi.decoder")

        def read(extra):
            class ProtoGateway(FakeGateway):
                def reqAccountUpdates(self, subscribe, account):
                    super().reqAccountUpdates(subscribe, account)
                    extra(codec.Decoder(self.wrapper, 219))

            return ibkr.read(
                IB_PLAN, END, sdk=(object, ProtoGateway, NS, NS), timeout=1
            )

        def incomplete(d):
            p = codec.PortfolioValueProto(position="2", accountName=PAPER_ACCOUNT)
            p.contract.conId = 100
            p.contract.secType = "STK"
            p.contract.symbol = "DEMO"
            p.contract.currency = "USD"
            d.processPortfolioValueMsgProtoBuf(p.SerializeToString())
            fee = codec.CommissionAndFeesReportProto(
                execId="synthetic.0.01.01", currency="USD"
            )
            d.processCommissionAndFeesReportMsgProtoBuf(fee.SerializeToString())

        snapshot = read(incomplete)
        self.assertEqual(snapshot.fills[0].fee, D("0.15"))
        holding = snapshot.balance.positions[0]
        self.assertIsNone(holding.mark)
        self.assertIsNone(holding.unrealized)
        self.assertIsNone(holding.cost)

        def missing(d):
            d.processExecutionDataMsgProtoBuf(
                codec.ExecutionDetailsProto(reqId=ibkr.REQUEST).SerializeToString()
            )

        with self.assertRaisesRegex(Invalid, "invalid_data"):
            read(missing)

        def pending(d):
            p = codec.ExecutionDetailsProto(reqId=ibkr.REQUEST)
            p.contract.CopyFrom(
                codec.PortfolioValueProto(
                    contract=dict(
                        conId=100, secType="STK", symbol="DEMO", currency="USD"
                    )
                ).contract
            )
            x = p.execution
            x.execId = "other"
            x.side = "BOT"
            x.shares = "2"
            x.price = 100
            x.isPriceRevisionPending = True
            x.acctNumber = PAPER_ACCOUNT
            x.time = "20231114-22:13:16"
            d.processExecutionDataMsgProtoBuf(p.SerializeToString())
            fee = codec.CommissionAndFeesReportProto(
                execId="other", commissionAndFees=0.0, currency="USD"
            )
            d.processCommissionAndFeesReportMsgProtoBuf(fee.SerializeToString())

        with self.assertRaisesRegex(Invalid, "price_revision_pending"):
            read(pending)

    def test_repeated_execution_fee_report_does_not_erase_or_overwrite_cost(self):
        def repeated(amount):
            def account(gateway, subscribe, name):
                FakeGateway.reqAccountUpdates(gateway, subscribe, name)
                gateway.wrapper.commissionAndFeesReport(
                    NS(
                        execId="synthetic.0.01.01",
                        currency="USD",
                        commissionAndFees=amount,
                    )
                )

            return self.fetch(reqAccountUpdates=account)

        for amount in [None, "1.7976931348623157e+308", "0.15"]:
            self.assertEqual(repeated(amount).fills[0].fee, D("0.15"))
        with self.assertRaisesRegex(Invalid, "conflicting_record"):
            repeated("0.23")
        with self.assertRaisesRegex(Invalid, "invalid_currency"):
            self.fetch(replace(IB_PLAN, currency="BASE"))

    def test_time_identity_and_flex_cancellations(self):
        for reserved in [91, 92, 93, 94, 95, 96]:
            with self.assertRaisesRegex(Invalid, "invalid_configuration"):
                ibkr.identity(replace(IB_PLAN, options={"client_id": reserved}))
        with (
            patch.dict(os.environ, IB_PROBE_CLIENT_ID="97"),
            self.assertRaises(Invalid),
        ):
            ibkr.identity(IB_PLAN)
        self.assertEqual(
            ibkr._time("20231114-22:13:16", "America/New_York"),
            ibkr._time("20231114 17:13:16 US/Eastern", "UTC"),
        )
        with self.assertRaises(Invalid):
            ibkr._time("20231105 01:05:00 US/Eastern", "UTC")
        row = dict(
            levelOfDetail="EXECUTION",
            buySell="BUY",
            quantity="2",
            transactionType="ExchTrade",
            ibExecID="test",
            tradePrice="1",
            currency="USD",
            symbol="DEMO",
            assetCategory="STK",
            conid="12",
            dateTime="20231114;221316",
        )
        for modification in [
            dict(quantity="-2"),
            dict(transactionType="TradeCorrect"),
            dict(transactionType="TradeCancel"),
            dict(transactionType="FracShareCancel"),
            dict(notes="P; Ca."),
        ]:
            with self.assertRaises(Invalid):
                ibkr._flex_fill(IB_PLAN, {**row, **modification})
        self.assertEqual(
            ibkr._flex_fill(IB_PLAN, dict(row, buySell="SELL", quantity="-2")).quantity,
            -2,
        )

    def test_mismatched_or_pending_fills_do_not_inherit_plan_or_slippage(self):
        b = self.fetch()
        f = b.fills[0]
        order = dict(
            plan="2" * 64,
            delta=2,
            previous=0,
            filled=2,
            con_id=100,
            created_ns=START * 1_000_000,
            signal_ns=1,
            price="102",
            status="Filled",
            reference=D(95),
            instrument="DEMO.XNAS",
        )
        marked = self.fetch(
            replace(IB_PLAN, options={"instruments": {"DEMO": {"asset": "other"}}})
        )
        confirmed = paper.reconcile(
            marked.fills, {f.order: order}, marked.balance.positions, set()
        )[2]
        self.assertEqual(confirmed["confirmed"], 1)
        opening = replace(f, opening=True)
        result, rows, rec = paper.reconcile(
            [opening], {f.order: order}, marked.balance.positions, set()
        )
        self.assertEqual(rec["confirmed"], 0)
        self.assertIsNone(result[0].reference)
        self.assertIsNone(rows[0]["slippage"])
        for change in [
            dict(con_id=101),
            dict(delta=-2),
            dict(status="pending"),
            dict(created_ns=END * 1_000_000),
            dict(price="99"),
        ]:
            fills, rows, comparison = paper.reconcile(
                [f], {f.order: {**order, **change}}, b.balance.positions, set()
            )
            self.assertEqual(comparison["confirmed"], 0)
            self.assertEqual(fills[0].strategy, "unassigned")
            self.assertIsNone(fills[0].slippage)
            self.assertIsNone(rows[0]["slippage"])
            self.assertIsNone(rows[0]["fee"])


class ExtendedExchangeTest(unittest.TestCase):
    def setUp(self):
        sample = CryptoTest()
        sample.setUp()
        self.values = sample.values
        self.plan = sample.plan
        self.perps = sample.perps

    def test_90_days_40_pairs_restart_between_all_pages(self):
        from fertile_finance.runtime.accounts import store

        plan = replace(
            self.plan,
            options={"symbols": [f"A{i}USDT" for i in range(40)]},
            start=90 * DAY,
        )
        initial = END - plan.start
        self.values["/api/v3/account"]["balances"] = [
            dict(asset="USDT", free="100", locked="0")
        ]
        self.values["/sapi/v1/capital/deposit/hisrec"] = []
        self.values["/api/v3/myTrades"] = []

        class Historical(Exchange):
            def get(self, path, **kwargs):
                data = super().get(path, **kwargs)
                if path == "/api/v3/myTrades" and kwargs["symbol"] == "A0USDT":
                    stamp = kwargs["startTime"]
                    return [
                        dict(
                            symbol="A0USDT",
                            id=(stamp - initial) // DAY + 1,
                            orderId=3,
                            time=stamp,
                            qty="1",
                            price="5",
                            isBuyer=(stamp - initial) // DAY % 2 == 0,
                            commission="0",
                            commissionAsset="USDT",
                        )
                    ]
                return data

        with tempfile.TemporaryDirectory() as directory:
            root = Path(directory).resolve()
            for i in range(46):
                with store.writer(root) as db:
                    store.configure(db, [plan], 120)
                    start = store.start_time(db, plan, END)
                    self.assertEqual(start, initial + 2 * i * DAY)
                    remote = Historical(self.values)
                    cut = binance.read(plan, remote, start, END)
                    self.assertLess(len(remote.calls), 110)
                    if i < 45:
                        self.assertIsInstance(cut, inputs.HistoryPage)
                        store.stage(db, plan, cut)
                        store.failure(db, plan, END, "history_backfill")
                        self.assertEqual(
                            db.execute("SELECT count(*) FROM sources").fetchone()[0], 0
                        )
                        empty = json.loads(
                            db.execute("SELECT payload FROM account_view").fetchone()[0]
                        )
                        self.assertEqual(empty["failure"], "history_backfill")
                        self.assertIsNone(empty.get("equity"))
                        if i == 0:
                            for modified, issue in [
                                (replace(plan, name="second"), "duplicate_account"),
                                (replace(plan, kind="perpetual"), "source_changed"),
                            ]:
                                with self.assertRaisesRegex(Invalid, issue):
                                    store.stage(db, modified, cut)
                            with self.assertRaisesRegex(Invalid, "source_changed"):
                                store.stage(db, plan, replace(cut, subject="another"))
                            with self.assertRaisesRegex(Invalid, "invalid_time"):
                                store.stage(db, plan, cut)
                        continue
                    self.assertIsInstance(cut, inputs.Snapshot)
                    with self.assertRaisesRegex(Invalid, "source_changed"):
                        store.commit(db, plan, replace(cut, subject="wrong"), root, END)
                    self.assertEqual(store.start_time(db, plan, END), start)
                    summary = store.commit(db, plan, cut, root, END)
                    self.assertEqual(summary["fills"], 91)
                    self.assertEqual(summary["equity"], "100")
                    self.assertEqual(store.start_time(db, plan, END), END - DAY)
                    self.assertEqual(
                        db.execute("SELECT count(*) FROM backfill").fetchone()[0], 0
                    )

    def test_cutoff_and_funding(self):
        class Sampled(Exchange):
            def now_ms(self):
                return END + 321

            def get(self, path, **kwargs):
                value = super().get(path, **kwargs)
                if kwargs.get("type") == "MAIN_FUNDING":
                    return {
                        "total": 1,
                        "rows": [
                            dict(
                                tranId=37,
                                timestamp=END + 300,
                                status="CONFIRMED",
                                amount="100",
                                asset="USDT",
                            )
                        ],
                    }
                return value

        remote = Sampled(self.values)
        batch = binance.read(self.plan, remote, START, END)
        assert isinstance(batch, inputs.Snapshot)
        self.assertEqual(batch.balance.at, END + 321)
        self.assertEqual(batch.moves[-1].amount, -100)
        self.assertIn("cash_history", batch.warnings)
        self.assertEqual(
            {kwargs["endTime"] for _, kwargs in remote.calls if "endTime" in kwargs},
            {END + 321},
        )

        class Changing(Sampled):
            def get(self, path, **kwargs):
                value = super().get(path, **kwargs)
                if path == "/api/v3/account" and len(self.calls) > 2:
                    return dict(value, balances=[])
                return value

        with self.assertRaisesRegex(Invalid, "snapshot_changed"):
            binance.read(self.plan, Changing(self.values), START, END)

    def test_indexed_spot_duplicate_identity_and_signed_marks(self):
        values = {
            "spotMetaAndAssetCtxs": [
                {
                    "tokens": [
                        dict(name=x, index=i)
                        for i, x in enumerate(["USDC", "DUPE", "DUPE", "USDC", "SOLO"])
                    ],
                    "universe": [
                        dict(name="@" + str(i), tokens=[i, 0]) for i in range(1, 5)
                    ],
                },
                [dict(markPx=str(v)) for v in [1, 500, 1, 100]],
            ],
            "spotClearinghouseState": dict(
                balances=[
                    dict(coin="DUPE", token=1, total="3"),
                    dict(coin="USDC", token=0, total="15"),
                    dict(coin="USDC", token=3, total="999"),
                    dict(coin="SOLO", token=4, total="3", entryNtl="302"),
                ]
            ),
        }
        warnings = set()
        b, names, assets = hyperliquid._spot(Exchange(values), END, warnings)
        self.assertEqual((b.equity, b.cash, len(b.positions)), (None, 15, 1))
        self.assertEqual(b.positions[0].unrealized, -2)
        self.assertIn("unpriced_asset", warnings)
        self.assertNotIn("@1", names)
        self.assertEqual(assets, {"SOLO": "SOLO/USDC"})
        perp = dict(
            coin="DEMO",
            szi="-3",
            positionValue="302",
            entryPx="100",
            unrealizedPnl="-2",
        )
        values = {
            "clearinghouseState": dict(
                marginSummary=dict(accountValue="98", totalMarginUsed="2"),
                withdrawable="48",
                assetPositions=[dict(position=perp)],
            ),
            "allMids": {"DEMO": "10000"},
        }
        p = hyperliquid._perps(Exchange(values), END, set()).positions[0]
        self.assertEqual(p.value, -302)
        assert p.mark is not None
        self.assertEqual(p.mark.quantize(D("0.00001")), D("100.66667"))

    def test_named_dex_and_history_500_cap(self):
        rows = [
            dict(
                time=START,
                hash="demo",
                delta=dict(
                    type="send",
                    amount="45",
                    token="USDC",
                    user=ADDRESS,
                    destination=ADDRESS,
                    sourceDex="",
                    destinationDex="named",
                ),
            )
        ]
        self.assertEqual(
            [m.amount for m in hyperliquid._moves(rows, False, ADDRESS, set())], [-45]
        )
        self.assertEqual(list(hyperliquid._moves(rows, True, ADDRESS, set())), [])

        class Page(Exchange):
            def info(self, kind, **kwargs):
                if kind == "userNonFundingLedgerUpdates":
                    return [
                        dict(
                            time=START + i,
                            hash=str(i),
                            delta=dict(type="deposit", usdc="2"),
                        )
                        for i in range(601)
                        if kwargs["startTime"] <= START + i <= kwargs["endTime"]
                    ][:500]
                return self.values[kind]

        values = {
            "userAbstraction": "disabled",
            "userFillsByTime": [],
            "userFunding": [],
            "clearinghouseState": dict(
                marginSummary=dict(accountValue="100", totalMarginUsed="0"),
                withdrawable="100",
                assetPositions=[],
            ),
        }
        b = hyperliquid.read(self.perps, Page(values), START, END)
        self.assertEqual(len(b.moves), 601)

    def test_reject_raw_reports_inside_common_backup_tree(self):
        with (
            tempfile.TemporaryDirectory() as d,
            patch.dict(os.environ, FERTILE_ROOT=d, FERTILE_DATA_ROOT=d + "/data"),
        ):
            root = Path(d).resolve()
            for folder in (
                "config",
                "data/catalog",
                "data/research",
                "data/finance-state",
            ):
                file = root / folder / "private.xml"
                file.parent.mkdir(parents=True)
                file.write_text("example")
                file.chmod(0o600)
                with self.assertRaisesRegex(Invalid, "unsafe_file"):
                    inputs.private_bytes(file)

    def test_changing_pair_selection_rewinds_initial_and_incremental_history(self):
        from fertile_finance.runtime.accounts import store

        first = replace(
            self.plan,
            options={"symbols": [f"A{i}USDT" for i in range(39)]},
            start=4 * DAY,
        )
        more = replace(
            first, options={"symbols": [*first.options["symbols"], "BCCUSDT"]}
        )
        with tempfile.TemporaryDirectory() as d, store.writer(Path(d).resolve()) as db:
            store.configure(db, [first], 60)
            page = inputs.HistoryPage(
                "subject", END - first.start, END - 2 * DAY - 1, [], [], set()
            )
            store.stage(db, first, page)
            self.assertEqual(store.start_time(db, first, END), END - 2 * DAY)
            self.assertEqual(
                store.start_time(db, more, END + 60_000), END - first.start
            )
            store.stage(db, more, page)
            ordered = replace(
                more, options={"symbols": list(reversed(more.options["symbols"]))}
            )
            self.assertEqual(store.start_time(db, ordered, END), END - 2 * DAY)
            b = inputs.Snapshot(
                "subject",
                binance.Balance(END, "USDT", D(10), D(10), []),
                history_start=END - 2 * DAY,
            )
            store.commit(db, more, b, Path(d), END)
            self.assertEqual(store.start_time(db, more, END), END - DAY)
            self.assertEqual(store.start_time(db, first, END), END - first.start)
            longer = replace(first, start=8 * DAY)
            self.assertEqual(store.start_time(db, longer, END), END - 8 * DAY)

    def test_dynamic_usdm_pairs_are_queried_in_bounded_intervals(self):
        plan = replace(
            self.plan, source="binance_usdm", kind="perpetual", start=90 * DAY
        )
        self.values.update(
            {
                "/fapi/v1/multiAssetsMargin": {"multiAssetsMargin": False},
                "/fapi/v1/userTrades": [],
                "/fapi/v1/income": [
                    dict(incomeType="COMMISSION", symbol=f"A{i}USDT") for i in range(55)
                ],
            }
        )
        remote = Exchange(self.values)
        batch = binance.read(plan, remote, END - plan.start, END)
        assert isinstance(batch, inputs.HistoryPage)
        self.assertEqual(batch.until - batch.start + 1, 7 * DAY)
        self.assertEqual(
            len([p for p, q in remote.calls if p.endswith("userTrades")]), 56
        )

    def test_usdm_known_trade_id_missing_in_trades_never_advances_backfill(self):
        plan = replace(
            self.plan, source="binance_usdm", kind="perpetual", start=90 * DAY
        )
        self.values.update(
            {
                "/fapi/v1/multiAssetsMargin": {"multiAssetsMargin": False},
                "/fapi/v1/userTrades": [],
                "/fapi/v1/income": [
                    dict(incomeType="COMMISSION", symbol="AAAUSDT", tradeId="17")
                ],
            }
        )
        with self.assertRaisesRegex(Invalid, "history_limit"):
            binance.read(plan, Exchange(self.values), END - plan.start, END)

    def test_hyperliquid_cutoff_prevents_phantom_opening_inventory(self):
        class Changing(Exchange):
            def now_ms(self):
                return END

            def info(self, key, **kwargs):
                if key == "spotClearinghouseState" and len(self.calls) >= 2:
                    return dict(balances=[dict(coin="DEMO", token=1, total="1")])
                return self.get(key, **kwargs)

        values = {
            "spotMetaAndAssetCtxs": [
                {
                    "tokens": [dict(name="USDC", index=0), dict(name="DEMO", index=1)],
                    "universe": [dict(name="@1", tokens=[1, 0])],
                },
                [dict(markPx="100")],
            ],
            "spotClearinghouseState": dict(balances=[]),
        }
        with self.assertRaisesRegex(Invalid, "snapshot_changed"):
            hyperliquid._spot(Changing(values), START, set())
        values = {
            "clearinghouseState": dict(
                time=END - 100,
                marginSummary=dict(accountValue="20", totalMarginUsed="0"),
                withdrawable="20",
                assetPositions=[],
            )
        }
        self.assertEqual(
            hyperliquid._perps(Changing(values), START, set()).at, END - 100
        )
