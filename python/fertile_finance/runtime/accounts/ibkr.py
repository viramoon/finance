"""Bounded, single-account portfolio and execution download on the read-only IB endpoint."""

from datetime import datetime, timezone
from importlib import import_module
from importlib.metadata import version
import os
import re
import threading
import time
from types import SimpleNamespace
from xml.etree.ElementTree import fromstring
from zoneinfo import ZoneInfo

from ...domain.accounting import (
    Balance,
    DAY,
    Fill,
    Instrument,
    Invalid,
    Movement,
    maybe,
    ONE,
    Position,
    dec,
    derived,
    ensure,
    token,
)
from .inputs import Snapshot, private_bytes

REQUEST = 8101
CONFIG = 8102


def identity(plan):
    address = os.environ.get("IB_GATEWAY_ADDRESS", "")
    account = os.environ.get("IB_ALLOWED_ACCOUNT", "")
    ensure(plan.currency != "BASE", "invalid_currency")
    paper = plan.mode == "paper"
    ensure(
        plan.mode == os.environ.get("IB_ACCOUNT_MODE")
        and plan.mode in ("live", "paper")
        and re.fullmatch(r"DU[0-9]+" if paper else r"U[0-9]+", account),
        "account_mismatch",
    )
    port = 4002 if paper else 4001
    ensure(address == f"127.0.0.1:{port}", "read_only_required")
    ensure(
        plan.options.get("client_id", 97)
        not in {
            int(os.environ.get("IB_PROBE_CLIENT_ID", "91")),
            int(os.environ.get("IB_COLLECTOR_CLIENT_ID", "92")),
            int(os.environ.get("IB_TRADER_CLIENT_ID", "93")),
            95,
            96,  # dedicated options and scanner clients
            int(os.environ.get("IB_QUOTE_CLIENT_ID", "94")),
        },
        "invalid_configuration",
    )
    return account, port


def _time(raw, default):
    if re.fullmatch(r"[0-9]{8}-[0-9]{2}:[0-9]{2}:[0-9]{2}", raw):
        raw = raw.replace("-", " ") + " UTC"
    fields = raw.split()
    ensure(len(fields) in (2, 3), "invalid_time")
    tz = fields[2] if len(fields) == 3 else default
    zone = ZoneInfo("America/New_York" if tz == "US/Eastern" else tz)
    naive = datetime.strptime(" ".join(fields[:2]), "%Y%m%d %H:%M:%S")
    dt = naive.replace(tzinfo=zone)
    ensure(dt.utcoffset() == dt.replace(fold=1).utcoffset(), "invalid_time")
    return int(dt.astimezone(timezone.utc).timestamp()) * 1000


def _value(raw):
    # IB's generated SDK exposes some fields as binary doubles. Convert
    # immediately to its decimal representation. Never calculate with them.
    if raw is None or str(raw) in {
        "",
        "1.7976931348623157e+308",
        "-1.7976931348623157e+308",
    }:
        return None
    return dec(str(raw))


def contract(plan, c):
    kinds = {
        "STK": "stock",
        "OPT": "option",
        "FOP": "option",
        "FUT": "future",
        "CASH": "forex",
        "CRYPTO": "spot",
        "IND": "other",
        "BOND": "other",
        "CFD": "other",
    }
    ensure(
        c.secType in kinds and type(c.conId) is int and 0 < c.conId < 2147483647,
        "unsupported_instrument",
    )
    security = kinds[c.secType]
    asset, sector = plan.attributes(c.symbol, security)
    if security != "stock":
        asset = security
    name = (c.localSymbol or c.symbol).strip()
    ensure(bool(name))
    multiplier = dec(c.multiplier) if c.multiplier else ONE
    if security in ("option", "future"):
        ensure(bool(c.multiplier), "missing_multiplier")
    return Instrument(
        f"{name}:{c.conId}",
        asset,
        c.currency,
        multiplier,
        sector,
        stock_symbol=c.symbol if security == "stock" else None,
    )


def _trade(plan, c, x, fee):
    ensure(not getattr(x, "pendingPriceRevision", False), "price_revision_pending")
    item = contract(plan, c)
    # IB correction ids differ only in the digits following the final period.
    key = x.execId
    ensure(key and len(key) < 256)
    prefix, sep, suffix = key.rpartition(".")
    corrected = bool(sep and suffix.isdigit() and prefix.count(".") >= 2)
    revision = int(suffix) if corrected else 0
    at = _time(x.time, plan.options.get("timezone", "America/New_York"))
    qty = dec(str(x.shares))
    px = _value(x.price)
    if px is None:
        raise Invalid("invalid_number")
    ensure(qty > 0 and px > 0 and x.side in ("BOT", "SLD", "BUY", "SELL"))
    commission = None if not fee else _value(fee.commissionAndFees)
    unit = item.currency if not fee or not fee.currency else fee.currency
    if commission and not fee.currency:
        commission = None
    ref = (
        token("order", x.orderRef)
        if x.orderRef
        else (
            token("perm", x.permId) if x.permId and 0 < x.permId < 2147483647 else None
        )
    )
    seq = 0
    if corrected and prefix.rsplit(".", 1)[-1].isdigit():
        seq = int(prefix.rsplit(".", 1)[-1])
    return Fill(
        token("ibkr", prefix if corrected else key),
        at,
        item,
        qty if x.side in ("BOT", "BUY") else -qty,
        px,
        commission,
        unit,
        order=ref,
        revision=revision,
        sequence=seq,
    )


def _native():
    ensure(
        version("nautilus-ibapi") == "10.45.1" and version("protobuf") == "5.29.6",
        "sdk_version",
    )
    client = import_module("ibapi.client")
    return (
        import_module("ibapi.wrapper").EWrapper,
        client.EClient,
        import_module("ibapi.execution").ExecutionFilter,
        client.ConfigRequestProto,
    )


def read(plan, end, *, sdk=None, timeout=12):
    account, port = identity(plan)
    wrapper, client, filter_type, config_type = sdk or _native()
    condition = threading.Condition()
    done = set()
    failures = []
    values = {}
    positions = {}
    trades = []
    fees = {}
    warnings = {"ibkr_history", "cash_history"}

    def mark(value, ok=True):
        with condition:
            if ok:
                done.add(value)
            else:
                failures.append(value)
            condition.notify_all()

    def wait(predicate, seconds=timeout, *, required=True):
        with condition:
            ok = condition.wait_for(lambda: failures or predicate(), seconds)
            if failures:
                raise Invalid(failures[0])
            ensure(ok or not required, "gateway_timeout")

    class Reports(wrapper):
        # SDK 219 processes each message synchronously on its decoder thread.
        # Capture presence before the regular callbacks substitute numeric zeros.
        portfolio_fields = None
        ignore_fee = False

        def updatePortfolioProtoBuf(self, value):
            if not all(
                value.HasField(k) for k in ("accountName", "contract", "position")
            ) or not value.contract.HasField("conId"):
                mark("invalid_data", False)
            self.portfolio_fields = tuple(
                value.HasField(k)
                for k in (
                    "marketPrice",
                    "marketValue",
                    "averageCost",
                    "unrealizedPNL",
                    "realizedPNL",
                )
            )

        def commissionAndFeesReportProtoBuf(self, value):
            if not value.HasField("execId") or not value.execId:
                mark("invalid_data", False)
            self.ignore_fee = not value.HasField("commissionAndFees")

        def executionDetailsProtoBuf(self, value):
            if not value.HasField("reqId") or (
                value.reqId == REQUEST
                and (
                    not all(value.HasField(k) for k in ("contract", "execution"))
                    or not all(
                        value.execution.HasField(k)
                        for k in (
                            "execId",
                            "time",
                            "acctNumber",
                            "side",
                            "shares",
                            "price",
                        )
                    )
                )
            ):
                mark("invalid_data", False)

        def error(
            self, reqId, errorTime, errorCode, errorString, advancedOrderRejectJson=""
        ):
            if errorCode not in (2104, 2106, 2107, 2108, 2158):
                mark("gateway_error", False)

        def connectionClosed(self):
            mark("gateway_offline", False)

        def nextValidId(self, orderId):
            mark("ready")

        def managedAccounts(self, accountsList):
            if accountsList.rstrip(",") == account:
                mark("account")
            else:
                mark("account_mismatch", False)

        def configResponseProtoBuf(self, response):
            if (
                response.reqId == CONFIG
                and response.api.settings.HasField("readOnlyApi")
                and response.api.settings.readOnlyApi is True
            ):
                mark("readonly")
            else:
                mark("read_only_required", False)

        def updateAccountValue(self, key, val, currency, accountName):
            if accountName != account:
                mark("account_mismatch", False)
            elif key in {
                "NetLiquidation",
                "TotalCashValue",
                "InitMarginReq",
                "AvailableFunds",
                "UnrealizedPnL",
                "Currency",
            }:
                with condition:
                    values[key, currency] = val

        def updatePortfolio(
            self,
            c,
            position,
            marketPrice,
            marketValue,
            averageCost,
            unrealizedPNL,
            realizedPNL,
            accountName,
        ):
            if accountName != account:
                mark("account_mismatch", False)
                return
            with condition:
                amounts = (
                    marketPrice,
                    marketValue,
                    averageCost,
                    unrealizedPNL,
                    realizedPNL,
                )
                if self.portfolio_fields is not None:
                    amounts = tuple(
                        val if present else None
                        for val, present in zip(
                            amounts, self.portfolio_fields, strict=True
                        )
                    )
                    self.portfolio_fields = None
                positions[c.conId] = (c, position, *amounts)

        def accountDownloadEnd(self, accountName):
            if accountName == account:
                mark("balance")
            else:
                mark("account_mismatch", False)

        def execDetails(self, reqId, c, x):
            if reqId != REQUEST:
                return
            if x.acctNumber != account:
                mark("account_mismatch", False)
            elif c.secType != "BAG":
                with condition:
                    trades.append((c, x))

        def execDetailsEnd(self, reqId):
            if reqId == REQUEST:
                mark("executions")

        def commissionAndFeesReport(self, report):
            if self.ignore_fee:
                self.ignore_fee = False
                return
            with condition:
                try:
                    amount = _value(report.commissionAndFees)
                    if amount is None or not report.currency:
                        return
                    prior = fees.get(report.execId)
                    if prior is not None and (
                        prior.currency != report.currency
                        or _value(prior.commissionAndFees) != amount
                    ):
                        mark("conflicting_record", False)
                        return
                    fees[report.execId] = report
                    condition.notify_all()
                except (ValueError, TypeError, AttributeError):
                    mark("invalid_data", False)

    reader = client(Reports())

    def run():
        try:
            reader.connect("127.0.0.1", port, plan.options.get("client_id", 97))
            reader.run()
        except Exception:
            mark("gateway_offline", False)
        finally:
            mark("gateway_offline", False)

    thread = threading.Thread(target=run, daemon=True)
    thread.start()
    try:
        wait(lambda: {"account", "ready"} <= done)
        server = reader.serverVersion()
        if server >= 219:
            reader.reqConfigProtoBuf(config_type(reqId=CONFIG))
            wait(lambda: "readonly" in done)
        else:
            # Legacy Gateways cannot attest the write lock. Only the managed
            # Paper reader is supported there. Live must confirm server-side.
            ensure(plan.mode == "paper", "read_only_required")
            warnings.add("legacy_gateway")
        f = filter_type()
        f.acctCode = account
        if server >= 200:
            f.lastNDays = min(7, max(1, plan.start // DAY))
        reader.reqExecutions(REQUEST, f)
        wait(lambda: "executions" in done)
        reader.reqAccountUpdates(True, account)
        wait(lambda: "balance" in done)
        if sdk is None:
            end = time.time_ns() // 1_000_000
        wait(
            lambda: all(x.execId in fees for _, x in trades),
            min(2, timeout),
            required=False,
        )
        with condition:
            ensure(not failures, "gateway_offline")
            frozen = (dict(values), list(positions.values()), list(trades), dict(fees))
    finally:
        reader.disconnect()
        thread.join(timeout=2)
    values_snapshot, book, executions, charges = frozen
    currency = plan.currency
    base = values_snapshot.get(("Currency", "BASE"))
    ensure(base in (None, "BASE", currency), "currency_mismatch")

    def value(name):
        # NLV/TotalCashValue normally use the base currency code. Do not
        # accept a BASE-only amount without identifying that base currency.
        raw = values_snapshot.get((name, currency))
        if base == currency and (name, "BASE") in values_snapshot:
            raw = values_snapshot[name, "BASE"]
        return _value(raw)

    equity = value("NetLiquidation")
    ensure(equity is not None, "currency_mismatch")
    holdings = []
    for c, qty, mark, market, cost, unrealized, realized in book:
        if not qty:
            continue
        item = contract(plan, c)
        same = item.currency == currency
        if not same:
            warnings.add("foreign_currency")
        basis = _value(cost)
        holdings.append(
            Position(
                item,
                dec(str(qty)),
                None if basis is None else derived(basis / item.multiplier),
                _value(mark),
                _value(market) if same else None,
                _value(unrealized) if same else None,
                _value(realized) if same else None,
            )
        )
    balance = Balance(
        end,
        currency,
        equity,
        value("TotalCashValue"),
        holdings,
        value("InitMarginReq"),
        value("AvailableFunds"),
        value("UnrealizedPnL"),
    )
    items = [_trade(plan, c, x, charges.get(x.execId)) for c, x in executions]
    batch = Snapshot(token("ibkr", account), balance, items, [], warnings)
    if plan.options.get("flex_xml"):
        prior, movements, coverage, issues = flex(plan, account, end)
        batch.fills.extend(prior)
        batch.moves.extend(movements)
        batch.cash_coverage.extend(coverage)
        batch.warnings.update(issues)
    return batch


_CASH = {
    "Withholding Tax": "tax",
    "Other Fees": "commission",
    "Advisor Fees": "commission",
    "Commission Adjustments": "commission",
    "Dividends": "dividend",
    "Payment In Lieu Of Dividends": "dividend",
    "Broker Interest Paid": "interest",
    "Broker Interest Received": "interest",
    "Bond Interest Paid": "interest",
    "Bond Interest Received": "interest",
}


def _flex_date(text):
    # A query must use the YYYYMMDD and HHmmss or HH:mm:ss formats.
    fields = re.fullmatch(r"([0-9]{8})[; ]([0-9]{2}):?([0-9]{2}):?([0-9]{2})", text)
    if not fields:
        raise Invalid("invalid_time")
    return fields[1] + " " + ":".join(fields.groups()[1:])


def _flex_fill(plan, row):
    ensure(
        row["levelOfDetail"] == "EXECUTION"
        and row["buySell"] in ("BUY", "SELL")
        and row["ibExecID"]
        and row.get("transactionType", "ExchTrade") in ("ExchTrade", "FracShare")
        and not {"CA", "CO"}.intersection(
            s.strip().rstrip(".").upper()
            for s in re.split("[;,]", row.get("notes", ""))
        )
        and (row["buySell"] == "SELL" or dec(row["quantity"]) > 0),
        "unsupported_instrument",
    )
    instrument = SimpleNamespace(
        secType=row["assetCategory"],
        currency=row["currency"],
        conId=int(row["conid"]),
        symbol=row.get("underlyingSymbol") or row["symbol"],
        localSymbol=row["symbol"],
        multiplier=row.get("multiplier"),
    )
    execution = SimpleNamespace(
        execId=row["ibExecID"],
        time=_flex_date(
            row.get("dateTime") or row["tradeDate"] + ";" + row["tradeTime"]
        ),
        side=row["buySell"],
        shares=dec(row["quantity"]).copy_abs(),
        price=row["tradePrice"],
        orderRef=row.get("orderReference"),
        permId=None,
    )
    fee = maybe(row.get("ibCommission"))
    # Flex expresses commissions as a cash delta. TWS reports a charge.
    charge = (
        None
        if fee is None
        else SimpleNamespace(
            commissionAndFees=-fee, currency=row.get("ibCommissionCurrency")
        )
    )
    return _trade(plan, instrument, execution, charge)


def flex(plan, account, end):
    """A local, bounded Activity Flex export. No token, web login or background download."""
    source = private_bytes(plan.options["flex_xml"]).decode("utf-8-sig")
    ensure("<!" not in source and "\x00" not in source)
    root = fromstring(source)
    reports = root.findall("./FlexStatements/FlexStatement")
    ensure(root.tag == "FlexQueryResponse" and 1 <= len(reports) <= 366)
    zone = plan.options.get("timezone", "America/New_York")
    fills = []
    flows = []
    coverage = []
    warnings = set()
    for r in reports:
        ensure(r.get("accountId") == account, "account_mismatch")
        for node in r.findall("./Trades/Trade"):
            row = node.attrib
            ensure(row.get("accountId") == account, "account_mismatch")
            fills.append(_flex_fill(plan, row))
        cash = r.find("./CashTransactions")
        if cash is None:
            continue
        start = _time(r.attrib["fromDate"] + " 00:00:00", zone)
        finish = _time(r.attrib["toDate"] + " 23:59:59", zone) + 999
        ensure(start < finish)
        if finish <= end:
            coverage.append((start, finish))
        for node in cash:
            row = node.attrib
            ensure(row.get("accountId") == account, "account_mismatch")
            ensure(
                node.tag == "CashTransaction"
                and row.get("levelOfDetail", "DETAIL") == "DETAIL"
                and row["transactionID"]
            )
            amount = dec(row["amount"])
            at = _time(_flex_date(row["dateTime"]), zone)
            category = _CASH.get(row["type"], "adjustment")
            if row["type"] in ("Deposits & Withdrawals", "Deposits/Withdrawals"):
                category = "deposit" if amount > 0 else "withdrawal"
            if category == "adjustment":
                warnings.add("unclassified_flow")
            flows.append(
                Movement(
                    token("ibkr-cash", row["transactionID"]),
                    at,
                    category,
                    amount,
                    row["currency"],
                    row.get("symbol") or None,
                )
            )
    return fills, flows, coverage, warnings
