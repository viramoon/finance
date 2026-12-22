"""Short-lived IB sessions. The default transport accepts Paper accounts only."""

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


def endpoint():
    # The normal collector can only point to its paper reader.  A writable
    # peer has an independent opt-in address and no fallback on failure.
    default = "127.0.0.1:4002"
    target = os.environ.get("IB_PAPER_GATEWAY_ADDRESS", default)
    require(
        os.environ.get("IB_GATEWAY_ADDRESS", default) == default
        and target in (default, "127.0.0.1:4003"),
        "paper_endpoint_required",
    )
    return int(target.rsplit(":", 1)[1])


def clients():
    trader, quote = (
        os.environ.get("IB_TRADER_CLIENT_ID", "93"),
        os.environ.get("IB_QUOTE_CLIENT_ID", "94"),
    )
    require(
        all(
            re.fullmatch("[0-9]{1,10}", s) and 0 < int(s) < 2**31 - 1
            for s in (trader, quote)
        ),
        "invalid_client_id",
    )
    require(int(trader) != int(quote), "client_id_conflict")
    return int(trader), int(quote)


def regular_session(info):
    # IB contract details include holiday closures and short sessions.
    require(
        info.timeZoneId in ("US/Eastern", "America/New_York", "EST"), "unknown_timezone"
    )
    now = datetime.now(ZoneInfo("America/New_York"))
    today = now.strftime("%Y%m%d")
    schedule = getattr(info, "liquidHours", None)
    if not isinstance(schedule, str):
        raise Halt("unknown_session")
    hours = [entry for entry in schedule.split(";") if entry.startswith(today + ":")]
    require(len(hours) == 1, "unknown_session")
    if hours[0] == today + ":CLOSED":
        return False
    # Only support US equity RTH with an explicit same-day interval.
    # An absent, stale or malformed schedule must not loop as a holiday.
    period = re.fullmatch(
        today + r":([01]\d[0-5]\d)-" + today + r":([01]\d[0-5]\d)", hours[0]
    )
    if period is None:
        raise Halt("unknown_session")
    start, end = period.groups()
    require(now.weekday() < 5 and "0930" <= start < end <= "1600", "unknown_session")
    return start <= now.strftime("%H%M") < end


class _Session:
    def _connection(self, account, quotes):
        require(
            re.fullmatch("DU[0-9]+", account)
            and os.environ.get("IB_ACCOUNT_MODE") == "paper"
            and account == os.environ.get("IB_ALLOWED_ACCOUNT"),
            "paper_account_required",
        )
        trader, quote = clients()
        return endpoint(), quote if quotes else trader

    def __init__(self, account, *, quotes=False):
        self.account = account
        self.port, self.client_id = self._connection(account, quotes)
        wrapper, client, self.contract, self.order = _native()
        constants = import_module("ibapi.const")
        unset_price = Decimal(str(constants.UNSET_DOUBLE))
        self.cv = threading.Condition()
        self.failure = None
        self.next_id = None
        self.confirmed = False
        self.held = {}
        self.open = set()
        self.completed = {}
        self.orders = {}
        self.sent = {}
        self.permanent = {}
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
                    gateway._fail(
                        {
                            103: "duplicate_order_id",
                            201: "order_rejected",
                            326: "client_id_in_use",
                            354: "quote_permission",
                            502: "gateway_unavailable",
                            504: "disconnected",
                            10167: "quote_permission",
                            10168: "quote_permission",
                            10089: "quote_permission",
                            10090: "quote_permission",
                            10091: "quote_permission",
                            1100: "disconnected",
                            1101: "disconnected",
                            1300: "disconnected",
                        }.get(errorCode, "broker_error")
                    )

            def managedAccounts(self, accountsList):
                if accountsList.rstrip(",") != gateway.account:
                    gateway._fail("account_mismatch")
                else:
                    gateway._set("confirmed", True)

            # SDK 219 calls these hooks before silently dropping incomplete
            # messages or replacing a missing order/conId with zero.
            def nextValidIdProtoBuf(self, nextValidIdProto):
                if not nextValidIdProto.HasField("orderId"):
                    gateway._fail("invalid_order_id")

            def positionProtoBuf(self, positionProto):
                if not all(
                    positionProto.HasField(field)
                    for field in ("account", "contract", "position")
                ) or not positionProto.contract.HasField("conId"):
                    gateway._fail("invalid_position")

            def openOrderProtoBuf(self, openOrderProto):
                if not all(
                    openOrderProto.HasField(field)
                    for field in ("orderId", "contract", "order", "orderState")
                ):
                    gateway._fail("invalid_open_order")

            def nextValidId(self, orderId):
                with gateway.cv:
                    if type(orderId) is not int or not 0 <= orderId < 2**31 - 1:
                        gateway._fail("invalid_order_id")
                    else:
                        gateway._set("next_id", max(gateway.next_id or 0, orderId))

            def position(self, account, contract, position, avgCost):
                if account != gateway.account:
                    gateway._fail("account_mismatch")
                    return
                con_id = getattr(contract, "conId", None)
                if type(con_id) is not int or not 0 < con_id < 2**31 - 1:
                    gateway._fail("invalid_position")
                    return
                with gateway.cv:
                    gateway.held[con_id] = position

            def positionEnd(self):
                gateway._done("positions")

            def openOrder(self, orderId, contract, order, orderState):
                with gateway.cv:
                    expected = gateway.sent.get(orderId)
                    if expected is None:
                        gateway.open.add(orderId)
                    elif (
                        getattr(order, "clientId", None) != gateway.client_id
                        or getattr(order, "account", None) != gateway.account
                        or (
                            getattr(order, "orderRef", None),
                            getattr(contract, "conId", None),
                            getattr(order, "action", None),
                            getattr(order, "totalQuantity", None),
                        )
                        != expected
                    ):
                        gateway.open.add(orderId)
                        gateway._fail("order_mismatch")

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
                        amount = Decimal(str(price))
                        if not amount.is_finite() or amount == unset_price:
                            gateway.prices.pop(tickType, None)
                        else:
                            gateway.prices[tickType] = (amount, time.monotonic_ns())
                        gateway.cv.notify_all()

            def tickSize(self, reqId, tickType, size):
                with gateway.cv:
                    if reqId == gateway.request_id and tickType in (0, 3):
                        # A missing protobuf size is a large *positive*
                        # sentinel. It also invalidates the last good size.
                        amount = Decimal(size)
                        if not amount.is_finite() or amount == constants.UNSET_DECIMAL:
                            gateway.sizes.pop(tickType, None)
                        else:
                            gateway.sizes[tickType] = (amount, time.monotonic_ns())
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
                    if orderId not in gateway.sent:
                        return
                    if clientId != gateway.client_id:
                        gateway._fail("order_mismatch")
                        return
                    # A missing protobuf permId is UNSET_LONG until IB assigns it.
                    if permId not in (0, constants.UNSET_LONG) and (
                        type(permId) is not int
                        or not 0 < permId < constants.UNSET_LONG
                        or gateway.permanent.setdefault(orderId, permId) != permId
                    ):
                        gateway._fail("order_mismatch")
                        return
                    if status not in (
                        "Filled",
                        "Cancelled",
                        "ApiCancelled",
                        "Inactive",
                    ):
                        return
                    quantity = gateway.sent[orderId][3]
                    result = (status, filled)
                    if (
                        not Decimal(filled).is_finite()
                        or not Decimal(remaining).is_finite()
                        or not 0 <= filled <= quantity
                        or int(filled) != filled
                        or remaining not in (0, quantity - filled)
                        or (status == "Filled" and (remaining or filled != quantity))
                        or gateway.orders[orderId] not in (None, result)
                    ):
                        gateway._fail("inconsistent_fill")
                        return
                    gateway.orders[orderId] = result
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
        with self.cv:
            if self.failure is None:
                self._set("failure", code)

    def _wait(self, predicate):
        with self.cv:
            ready = self.cv.wait_for(lambda: self.failure or predicate(), timeout=12)
            if self.failure:
                raise Halt(self.failure)
            require(ready, "gateway_timeout")

    def _serve(self):
        try:
            self.client.connect("127.0.0.1", self.port, self.client_id)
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

    session_type = _Session

    def book(self, symbol: str):
        if self.session is None:
            self.session = self.stack.enter_context(
                self.session_type(self.account, quotes=True)
            )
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
        code, _, venue = symbol.rpartition(".")
        exchanges_by_venue = {
            "XNYS": "NYSE",
            "XNAS": "NASDAQ",
            "ARCX": "ARCA",
            "ARCA": "ARCA",
            "NASDAQ": "NASDAQ",
            "NYSE": "NYSE",
        }
        require(
            contract.conId == cid
            and contract.symbol == code
            and venue in exchanges_by_venue
            and contract.currency == "USD"
            and contract.secType == "STK"
            and contract.primaryExchange == exchanges_by_venue[venue],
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
            if oid is None or not 0 <= oid < 2**31 - 1 or oid in self.orders:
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
                self.sent[oid] = (ref, cid, order.action, order.totalQuantity)
                # Once the SDK is invoked even an exception can mean sent.
                unsent.pop_all()
                self.client.placeOrder(oid, self.selected, order)
        self._wait(lambda: self.orders[oid] is not None)
        return self.orders[oid]
