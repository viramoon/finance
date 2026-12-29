"""Shared IBKR order lifecycle. Live and Paper supply separate connection guards."""

from contextlib import ExitStack
from datetime import datetime
from decimal import Decimal
from importlib import import_module
from importlib.metadata import version
import os
import queue
import re
import threading
import time
from zoneinfo import ZoneInfo

from .execution_checks import Halt, require
from .execution_layer import Book
from .ibkr_reports import Execution, Reports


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


class _Inbox:
    """Bound the pinned SDK's EReader → EClient handoff, including decoding."""

    MAX_MESSAGES = 4096
    MAX_BYTES = 16 * 1024 * 1024

    def __init__(self, fail):
        self._fail = fail
        self._queue = queue.SimpleQueue()
        self._lock = threading.Lock()
        self._pending = self._bytes = self._decoding = 0
        self._overflow = False
        self.received_ns = None

    def put(self, message):
        # The reader must never wait for callback processing or a durable
        # reservation. On overflow, fail the session and stop the reader.
        received = time.monotonic_ns()
        with self._lock:
            if (
                not self._overflow
                and self._pending < self.MAX_MESSAGES
                and self._bytes + len(message) <= self.MAX_BYTES
            ):
                self._pending += 1
                self._bytes += len(message)
                self._queue.put((received, message))
                return
            self._overflow = True
        self._fail("gateway_backlog")
        raise queue.Full

    def get(self, block=True, timeout=None):
        # EClient.run skips msgLoopRec on a decoder error. Do not silently
        # process subsequent messages after an incomplete callback sequence.
        if self.received_ns is not None:
            self._fail("invalid_gateway_message")
            raise Halt("invalid_gateway_message")
        self.received_ns, message = self._queue.get(block, timeout)
        self._decoding = len(message)
        return message

    def decoded(self):
        with self._lock:
            self._bytes -= self._decoding
            self._pending -= 1
            self.received_ns = None
            return self._pending == 0

    def caught_up(self):
        with self._lock:
            return not self._overflow and self._pending == 0

    def timestamp(self):
        # The SDK can also invoke callbacks directly outside EClient.run.
        return self.received_ns if self.received_ns is not None else time.monotonic_ns()

    def empty(self):
        return self._queue.empty()

    def qsize(self):
        return self._queue.qsize()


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
        self.reports = Reports()
        self.queried_executions = False
        self.orders = {}
        self.sent = {}
        self.permanent = {}
        self.averages = {}
        self.done = set()
        self.request_id = 1000000
        self.details = []
        self.increments = {}
        self.sizes = {}
        self.prices = {}
        self.live = False
        self.inbox = _Inbox(self._fail)
        gateway = self

        class Client(client):
            def msgLoopRec(self):
                # A single SDK message can deliver both price and size.
                # Only release a waiting consumer after the last callback.
                if gateway.inbox.decoded():
                    with gateway.cv:
                        gateway.cv.notify_all()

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
                                None
                                if getattr(order, "filledQuantity", None)
                                == constants.UNSET_DECIMAL
                                else getattr(order, "filledQuantity", None),
                                getattr(order, "permId", None),
                            )
                        )

            def completedOrdersEnd(self):
                gateway._done("completed")

            def execDetails(self, reqId, contract, execution):
                if quotes or reqId not in (-1, gateway.request_id):
                    return
                with gateway.cv:
                    try:
                        gateway.execution_report(
                            contract, execution, constants.UNSET_DECIMAL
                        )
                    except (
                        Halt,
                        AttributeError,
                        ValueError,
                        TypeError,
                        ArithmeticError,
                    ):
                        gateway._fail("inconsistent_fill")
                    gateway._notify()

            def execDetailsEnd(self, reqId):
                if reqId == gateway.request_id:
                    gateway._done(("executions", reqId))

            def commissionAndFeesReportProtoBuf(self, value):
                # The pinned decoder supplies 0.0 to its second callback even
                # when the wire field is absent. Keep absence distinct from zero.
                self.incomplete_fee = not all(
                    value.HasField(k)
                    for k in ("execId", "commissionAndFees", "currency")
                )

            def commissionAndFeesReport(self, commissionAndFeesReport):
                receiver = getattr(gateway, "fee_report", None)
                if receiver is not None:
                    if getattr(self, "incomplete_fee", False):
                        self.incomplete_fee = False
                        gateway._fail("missing_fee_report")
                    else:
                        receiver(commissionAndFeesReport)

            def contractDetails(self, reqId, contractDetails):
                with gateway.cv:
                    if reqId == gateway.request_id:
                        gateway.details.append(contractDetails)

            def contractDetailsEnd(self, reqId):
                gateway._done(("contract", reqId))

            def marketRule(self, marketRuleId, priceIncrements):
                with gateway.cv:
                    gateway.increments[marketRuleId] = priceIncrements
                    gateway._notify()

            def marketDataType(self, reqId, marketDataType):
                with gateway.cv:
                    if reqId == gateway.request_id:
                        if marketDataType != 1:
                            gateway._fail("non_realtime_quote")
                        gateway.live = marketDataType == 1
                        gateway._notify()

            def tickPrice(self, reqId, tickType, price, attrib):
                with gateway.cv:
                    if reqId == gateway.request_id and tickType in (1, 2):
                        amount = Decimal(str(price))
                        if not amount.is_finite() or amount == unset_price:
                            gateway.prices.pop(tickType, None)
                        else:
                            gateway.prices[tickType] = (
                                amount,
                                gateway.inbox.timestamp(),
                            )
                        gateway._notify()

            def tickSize(self, reqId, tickType, size):
                with gateway.cv:
                    if reqId == gateway.request_id and tickType in (0, 3):
                        # A missing protobuf size is a large *positive*
                        # sentinel. It also invalidates the last good size.
                        amount = Decimal(size)
                        if not amount.is_finite() or amount == constants.UNSET_DECIMAL:
                            gateway.sizes.pop(tickType, None)
                        else:
                            gateway.sizes[tickType] = (
                                amount,
                                gateway.inbox.timestamp(),
                            )
                        gateway._notify()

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
                    if filled and avgFillPrice not in (0, constants.UNSET_DOUBLE):
                        average = Decimal(str(avgFillPrice))
                        if (
                            not average.is_finite()
                            or average <= 0
                            or gateway.averages.setdefault(orderId, average) != average
                        ):
                            gateway._fail("inconsistent_fill")
                            return
                    gateway.orders[orderId] = result
                    gateway._notify()

        self.client = Client(Callbacks())
        self.client.msg_queue = self.inbox

    def _current(self):
        reader = self.client.reader
        return (
            not self.failure
            and self.client.isConnected()
            and (reader is None or reader.is_alive())
            and self.inbox.caught_up()
        )

    def _notify(self):
        # For queued callbacks msgLoopRec wakes the waiter once per burst.
        if self.failure or self.inbox.received_ns is None:
            self.cv.notify_all()

    def _set(self, name, value):
        with self.cv:
            setattr(self, name, value)
            self._notify()

    def _done(self, key):
        with self.cv:
            self.done.add(key)
            self._notify()

    def _fail(self, code):
        with self.cv:
            if self.failure is None:
                self._set("failure", code)

    def _wait(self, predicate, *, timeout=12):
        with self.cv:
            ready = self.cv.wait_for(
                lambda: self.failure or (self.inbox.caught_up() and predicate()),
                timeout=timeout,
            )
            if self.failure:
                raise Halt(self.failure)
            require(ready, "gateway_timeout")
            require(self._current(), "session_changed")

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
    with session.cv:
        session._wait(
            lambda: session.live and len(session.prices) == len(session.sizes) == 2
        )
        prices = session.prices.copy()
        sizes = session.sizes.copy()

    def verify():
        with session.cv:
            now = time.monotonic_ns()
            require(
                session.live
                and not session.failure
                and session.request_id == req
                and session._current()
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

    def execution_report(self, contract, report, unset=None):
        # Compact callbacks may carry only the bound conId. Reject any
        # additional evidence conflicting with the approved USD STK route,
        # including on reconnect and on corrected execution revisions.
        if (
            getattr(contract, "secType", "") not in ("", "STK")
            or getattr(contract, "currency", "") not in ("", "USD")
            or getattr(contract, "multiplier", "") not in ("", "1")
        ):
            self._fail("order_mismatch")
            return
        self._collect(contract, report, unset)

    def _collect(self, contract, report, unset):
        self.reports.add(Execution.read(contract, report, unset))

    def load_executions(self):
        if self.queried_executions:
            return
        query = import_module("ibapi.execution").ExecutionFilter()
        query.acctCode = self.account
        query.clientId = self.client_id
        self.request_id += 1
        self.client.reqExecutions(self.request_id, query)
        self._wait(lambda: ("executions", self.request_id) in self.done)
        self.queried_executions = True

    def _full_execution(self, ref, cid, action, amount, oid=None):
        rows = self.reports.rows(ref)
        if sum(x.quantity for x in rows) < amount or any(x.pending for x in rows):
            return False
        self.reports.validate(
            rows,
            self.account,
            self.client_id,
            cid,
            action,
            amount,
            order=oid,
            perm=self.permanent.get(oid),
        )
        return True

    def reconcile(self, ref, cid, delta):
        if "completed" not in self.done:
            self.client.reqCompletedOrders(True)
            try:
                self._wait(lambda: "completed" in self.done)
            except Halt as exc:
                # No end marker: never trust a partial completed-order list.
                # A complete execution snapshot can independently prove a fill.
                if (
                    str(exc) != "gateway_timeout"
                    or ref in self.completed
                    or not self._current()
                ):
                    raise
        with self.cv:
            matches = self.completed.get(ref, []).copy()
        if not matches:
            # A Gateway can have execution history but no completed-order row.
            # Only the full requested quantity proves a terminal state by itself.
            self.load_executions()
            with self.cv:
                require(
                    self._current()
                    and ref not in self.completed
                    and self._full_execution(
                        ref, cid, "BUY" if delta > 0 else "SELL", abs(delta)
                    ),
                    "order_unconfirmed",
                )
                return "Filled", Decimal(abs(delta))
        require(len(matches) == 1, "order_unconfirmed")
        con_id, side, amount, status, filled, _ = matches[0]
        require(
            con_id == cid
            and side == ("BUY" if delta > 0 else "SELL")
            and amount == abs(delta),
            "order_mismatch",
        )
        # Some completed-order payloads omit filledQuantity. Never turn
        # an omitted field into a zero-fill cancellation.
        if filled is None:
            require(status == "Filled", "order_unconfirmed")
            self.load_executions()
            with self.cv:
                require(
                    self._current() and self._full_execution(ref, cid, side, amount),
                    "order_unconfirmed",
                )
            filled = amount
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
            and getattr(contract, "multiplier", "") in ("", "1")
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
            self.confirmed and not self.failure and not self.open and self._current(),
            "session_changed",
        )
        require(
            self.held.get(cid, 0) == previous and self.selected.conId == cid,
            "position_changed",
        )
        require(regular_session(self.info), "outside_regular_session")
        tick = self.tick_size(limit)
        require(tick > 0 and limit % tick == 0, "invalid_increment")

    def _before_send(self):
        require(self._current(), "session_changed")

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
                self._before_send()
                self.next_id = oid + 1
                self.orders[oid] = None
                self.sent[oid] = (ref, cid, order.action, order.totalQuantity)
                # Once the SDK is invoked even an exception can mean sent.
                unsent.pop_all()
                self.client.placeOrder(oid, self.selected, order)

        # IB may omit the final orderStatus, especially for immediately filled
        # orders. Never resubmit. A partial fill still needs a terminal callback.
        def finished():
            return self.orders[oid] is not None or self._full_execution(
                ref, cid, order.action, order.totalQuantity, oid
            )

        try:
            self._wait(finished, timeout=2)
        except Halt as exc:
            if str(exc) != "gateway_timeout":
                raise
            with self.cv:
                self.queried_executions = False
                self.done.discard("completed")
                self.completed.clear()
            self.load_executions()
            with self.cv:
                if self._current() and finished():
                    return self.orders[oid] or ("Filled", order.totalQuantity)
            result = self.reconcile(ref, cid, delta)
            with self.cv:
                require(self._current(), "session_changed")
                require(self.orders[oid] in (None, result), "inconsistent_fill")
                return result
        with self.cv:
            require(self._current() and finished(), "session_changed")
            return self.orders[oid] or ("Filled", order.totalQuantity)
