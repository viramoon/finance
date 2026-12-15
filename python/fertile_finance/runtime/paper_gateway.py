"""Short-lived IB paper session. No SDK client or callback is shared with market readers."""

from contextlib import ExitStack
from datetime import datetime
from decimal import Decimal
from importlib import import_module
from importlib.metadata import version
import os
import re
import threading
import time
from zoneinfo import ZoneInfo

from .execution_checks import Halt, require
from .execution_layer import Book


def _native():
    require(
        version("nautilus-ibapi") == "10.45.1" and version("protobuf") == "5.29.6",
        "paper_sdk_version",
    )
    return (
        import_module("ibapi.wrapper").EWrapper,
        import_module("ibapi.client").EClient,
        import_module("ibapi.contract").Contract,
        import_module("ibapi.order").Order,
    )


def regular_session(info):
    # IB contract details include holiday closures and short sessions.
    require(
        info.timeZoneId in ("US/Eastern", "America/New_York", "EST"), "unknown_timezone"
    )
    now = datetime.now(ZoneInfo("America/New_York")).strftime("%Y%m%d:%H%M")
    return any(
        start <= now < end
        for start, end in re.findall(r"(\d{8}:\d{4})-(\d{8}:\d{4})", info.liquidHours)
    )


class _Session:
    def __init__(self, account, *, quotes=False):
        require(
            re.fullmatch("DU[0-9]+", account)
            and os.environ.get("IB_ACCOUNT_MODE") == "paper"
            and account == os.environ.get("IB_ALLOWED_ACCOUNT"),
            "paper_account_required",
        )
        self.account = account
        trader = int(os.environ.get("IB_TRADER_CLIENT_ID", "93"))
        self.client_id = (
            int(os.environ.get("IB_QUOTE_CLIENT_ID", "94")) if quotes else trader
        )
        require(not quotes or self.client_id != trader, "client_id_conflict")
        require(0 < self.client_id < 2**31, "invalid_client_id")
        wrapper, client, self.contract, self.order = _native()
        self.cv = threading.Condition()
        self.failure = None
        self.next_id = None
        self.confirmed = False
        self.held = {}
        self.open = set()
        self.completed = {}
        self.orders = {}
        self.done = set()
        self.request_id = 1000000
        self.details = []
        self.increments = {}
        self.sizes = {}
        self.prices = {}
        self.live = False
        gateway = self

        class Callbacks(wrapper):
            def connectionClosed(self):
                gateway._fail("disconnected")

            def error(
                self,
                reqId,
                errorTime,
                errorCode,
                errorString,
                advancedOrderRejectJson="",
            ):
                if errorCode not in (2104, 2106, 2107, 2108, 2158, 202):
                    gateway._fail("broker_error")

            def managedAccounts(self, accountsList):
                if accountsList.rstrip(",") != gateway.account:
                    gateway._fail("account_mismatch")
                else:
                    gateway._set("confirmed", True)

            def nextValidId(self, orderId):
                gateway._set("next_id", orderId)

            def position(self, account, contract, position, avgCost):
                if account != gateway.account:
                    gateway._fail("account_mismatch")
                    return
                with gateway.cv:
                    gateway.held[contract.conId] = position

            def positionEnd(self):
                gateway._done("positions")

            def openOrder(self, orderId, contract, order, orderState):
                with gateway.cv:
                    if orderId not in gateway.orders:
                        gateway.open.add(orderId)

            def openOrderEnd(self):
                gateway._done("open")

            def completedOrder(self, contract, order, orderState):
                if order.account == gateway.account and order.orderRef:
                    with gateway.cv:
                        gateway.completed.setdefault(order.orderRef, []).append(
                            (
                                contract.conId,
                                order.action,
                                order.totalQuantity,
                                orderState.status,
                                order.filledQuantity,
                            )
                        )

            def completedOrdersEnd(self):
                gateway._done("completed")

            def contractDetails(self, reqId, contractDetails):
                with gateway.cv:
                    if reqId == gateway.request_id:
                        gateway.details.append(contractDetails)

            def contractDetailsEnd(self, reqId):
                gateway._done(("contract", reqId))

            def marketRule(self, marketRuleId, priceIncrements):
                with gateway.cv:
                    gateway.increments[marketRuleId] = priceIncrements
                    gateway.cv.notify_all()

            def marketDataType(self, reqId, marketDataType):
                with gateway.cv:
                    if reqId == gateway.request_id:
                        if marketDataType != 1:
                            gateway._fail("non_realtime_quote")
                        gateway.live = marketDataType == 1
                        gateway.cv.notify_all()

            def tickPrice(self, reqId, tickType, price, attrib):
                with gateway.cv:
                    if reqId == gateway.request_id and tickType in (1, 2):
                        gateway.prices[tickType] = (
                            Decimal(str(price)),
                            time.monotonic_ns(),
                        )
                        gateway.cv.notify_all()

            def tickSize(self, reqId, tickType, size):
                with gateway.cv:
                    if reqId == gateway.request_id and tickType in (0, 3):
                        gateway.sizes[tickType] = (size, time.monotonic_ns())
                        gateway.cv.notify_all()

            def orderStatus(
                self,
                orderId,
                status,
                filled,
                remaining,
                avgFillPrice,
                permId,
                parentId,
                lastFillPrice,
                clientId,
                whyHeld,
                mktCapPrice,
            ):
                with gateway.cv:
                    if (
                        clientId == gateway.client_id
                        and orderId in gateway.orders
                        and status
                        in ("Filled", "Cancelled", "ApiCancelled", "Inactive")
                    ):
                        gateway.orders[orderId] = (status, filled)
                        gateway.cv.notify_all()

        self.client = client(Callbacks())

    def _set(self, name, value):
        with self.cv:
            setattr(self, name, value)
            self.cv.notify_all()

    def _done(self, key):
        with self.cv:
            self.done.add(key)
            self.cv.notify_all()

    def _fail(self, code):
        self._set("failure", code)

    def _wait(self, predicate):
        with self.cv:
            ready = self.cv.wait_for(lambda: self.failure or predicate(), timeout=12)
            if self.failure:
                raise Halt(self.failure)
            require(ready, "gateway_timeout")

    def _serve(self):
        try:
            self.client.connect("127.0.0.1", 4002, self.client_id)
            self.client.run()
        except Exception:
            self._fail("gateway_unavailable")
        finally:
            self._fail("disconnected")

    def __enter__(self):
        self.thread = threading.Thread(target=self._serve, daemon=True)
        self.thread.start()
        try:
            self._wait(lambda: self.confirmed and self.next_id is not None)
            return self
        except BaseException:
            self.close()
            raise

    def close(self):
        self.client.disconnect()
        self.thread.join(timeout=2)

    def __exit__(self, *args):
        self.close()


class IBQuotes:
    """Open the quote connection only if a reconciled order needs a price."""

    def __init__(self, account, contracts):
        self.account = account
        self.contracts = contracts
        self.stack = ExitStack()
        self.subscription = ExitStack()
        self.session = None

    def __enter__(self):
        return self

    def __exit__(self, *args):
        self.stack.close()

    def book(self, symbol: str):
        if self.session is None:
            self.session = self.stack.enter_context(_Session(self.account, quotes=True))
            self.stack.enter_context(self.subscription)
        # Keep the captured book live through the final check. Cancel it on
        # the next request or before disconnecting, never while reserving.
        self.subscription.close()
        contract = self.session.contract()
        contract.conId = self.contracts[symbol]
        contract.exchange = "SMART"
        return _subscribe(self.session, contract, self.subscription)


def _subscribe(session, contract, subscription):
    with session.cv:
        session.request_id += 1
        req = session.request_id
        session.live = False
        session.sizes.clear()
        session.prices.clear()
    session.client.reqMarketDataType(1)
    session.client.reqMktData(req, contract, "", False, False, [])
    subscription.callback(session.client.cancelMktData, req)
    session._wait(
        lambda: session.live and len(session.prices) == len(session.sizes) == 2
    )
    with session.cv:
        prices = session.prices.copy()
        sizes = session.sizes.copy()

    def verify():
        with session.cv:
            now = time.monotonic_ns()
            require(
                session.live
                and not session.failure
                and session.request_id == req
                and session.client.isConnected()
                and prices == session.prices
                and sizes == session.sizes
                and all(
                    0 <= now - ts <= 3_000_000_000
                    for _, ts in (*prices.values(), *sizes.values())
                ),
                "quote_changed",
            )
            require(
                all(size > 0 for size, _ in sizes.values()),
                "empty_quote",
            )

    return Book(prices[1][0], prices[2][0], verify, verify)


class Gateway(_Session):
    def check_open_orders(self):
        self.client.reqAllOpenOrders()
        self._wait(lambda: "open" in self.done)
        require(not self.open, "open_orders")

    def positions(self):
        self.client.reqPositions()
        self._wait(lambda: "positions" in self.done)
        with self.cv:
            return self.held.copy()

    def reconcile(self, ref, cid, delta):
        if "completed" not in self.done:
            self.client.reqCompletedOrders(True)
            self._wait(lambda: "completed" in self.done)
        matches = self.completed.get(ref, [])
        require(len(matches) == 1, "order_unconfirmed")
        con_id, side, amount, status, filled = matches[0]
        require(
            con_id == cid
            and side == ("BUY" if delta > 0 else "SELL")
            and amount == abs(delta),
            "order_mismatch",
        )
        return status, filled

    def prepare(self, symbol, cid):
        self.request_id += 1
        query = self.contract()
        query.conId = cid
        query.exchange = "SMART"
        self.details.clear()
        self.client.reqContractDetails(self.request_id, query)
        self._wait(lambda: ("contract", self.request_id) in self.done)
        require(len(self.details) == 1, "ambiguous_contract")
        info = self.details[0]
        contract = info.contract
        require(
            contract.conId == cid
            and contract.symbol == symbol.removesuffix(".XNYS")
            and contract.currency == "USD"
            and contract.secType == "STK"
            and contract.primaryExchange == "NYSE",
            "contract_mismatch",
        )
        require(regular_session(info), "outside_regular_session")
        self.info = info
        exchanges = info.validExchanges.split(",")
        rules = info.marketRuleIds.split(",")
        require(
            len(rules) == len(exchanges) and exchanges.count("SMART") == 1,
            "missing_market_rule",
        )
        rule_id = int(rules[exchanges.index("SMART")])
        if rule_id not in self.increments:
            self.client.reqMarketRule(rule_id)
            self._wait(lambda: rule_id in self.increments)

        contract.exchange = "SMART"
        self.selected = contract
        self.rule_id = rule_id

    def tick_size(self, limit):
        bands = [
            (Decimal(str(b.lowEdge)), Decimal(str(b.increment)))
            for b in self.increments[self.rule_id]
        ]
        eligible = [band for band in bands if band[0] <= limit]
        require(eligible, "missing_market_rule")
        return max(eligible)[1]

    def _check_submission(self, cid, previous, limit):
        require(
            self.confirmed
            and not self.failure
            and not self.open
            and self.client.isConnected(),
            "session_changed",
        )
        require(
            self.held.get(cid, 0) == previous and self.selected.conId == cid,
            "position_changed",
        )
        require(regular_session(self.info), "outside_regular_session")
        tick = self.tick_size(limit)
        require(tick > 0 and limit % tick == 0, "invalid_increment")

    def submit(self, ref, cid, delta, limit, previous, reserve):
        order = self.order()
        order.account = self.account
        order.orderRef = ref
        order.action = "BUY" if delta > 0 else "SELL"
        order.orderType = "LMT"
        order.totalQuantity = Decimal(abs(delta))
        order.tif = "IOC"
        order.outsideRth = False
        order.transmit = True
        # IB's protobuf price field is a double. Accept only exact decimal
        # round trips, with no binary arithmetic in sizing or price checks.
        order.lmtPrice = limit
        proto = import_module("ibapi.client_utils").createPlaceOrderRequestProto
        with self.cv:
            self._check_submission(cid, previous, limit)
            oid = self.next_id
            if oid is None or not 0 <= oid < 2**31 - 1:
                raise Halt("invalid_order_id")
            message = proto(oid, self.selected, order)
            require(
                Decimal(str(message.order.lmtPrice)) == limit, "unsupported_precision"
            )

        # Callbacks must be able to update positions and session state during
        # the durable write and the final decision/quote reads.
        with ExitStack() as unsent:
            reservation = reserve()
            if reservation.abort is not None:
                unsent.callback(reservation.abort)
            with self.cv:
                self._check_submission(cid, previous, limit)
                require(self.next_id == oid, "invalid_order_id")
                reservation.check_fresh()
                self.next_id = oid + 1
                self.orders[oid] = None
                # Once the SDK is invoked even an exception can mean sent.
                unsent.pop_all()
                self.client.placeOrder(oid, self.selected, order)
        self._wait(lambda: self.orders[oid] is not None)
        return self.orders[oid]
