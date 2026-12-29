"""IBKR transport for coordinated parents, using the original dedicated IOC gateway."""

from datetime import datetime, timezone
from decimal import Decimal
from importlib import import_module
import time
from zoneinfo import ZoneInfo

from . import execution, paper_gateway, pretrade_quotes
from .execution_checks import Halt, FINAL_STATUSES, require
from .subaccount_coordinator import (
    BrokerDisconnectError,
    BrokerFillFact,
    BrokerOrderRejectedError,
    QuoteSnapshot,
)


def _fill_ms(value):
    # Never replace the execution clock with a receipt or polling timestamp.
    parts = value.split()
    if len(parts) == 1:
        dt = datetime.strptime(value, "%Y%m%d-%H:%M:%S").replace(tzinfo=timezone.utc)
    else:
        day, clock, zone = parts
        require(
            zone in ("UTC", "US/Eastern", "America/New_York"), "invalid_execution_time"
        )
        dt = datetime.strptime(day + " " + clock, "%Y%m%d %H:%M:%S").replace(
            tzinfo=ZoneInfo(zone)
        )
    delta = dt - datetime(1970, 1, 1, tzinfo=timezone.utc)
    return (delta.days * 86400 + delta.seconds) * 1000


class _Gateway(paper_gateway.Gateway):
    """The managed 4001/4002 gateways cannot be selected through this adapter."""

    def __init__(self, authority):
        self.authority = authority
        self.reports = {}
        self.fees = {}
        self.expected_positions = None
        self.attempted = False
        super().__init__(authority.account)

    def _connection(self, account, quotes):
        self.authority.guard()
        require(not quotes and account == self.authority.account, "account_mismatch")
        return {"paper": (4003, 93), "live": (4004, 95)}[self.authority.channel]

    def _before_send(self):
        super()._before_send()
        self.authority.guard()
        require(
            self.expected_positions == {i: n for i, n in self.held.items() if n},
            "position_changed",
        )
        self.attempted = True

    def _collect(self, records, key, value):
        with self.cv:
            if (
                not key
                or records.setdefault(key, value) != value
                or len(records) > 10000
            ):
                self._fail("inconsistent_fill")
            self._notify()

    def execution_report(self, contract, report):
        # Older compact callbacks only carry the bound conId. Any additional
        # contract fields must agree with the already verified USD STK route.
        if (
            getattr(contract, "secType", "") not in ("", "STK")
            or getattr(contract, "currency", "") not in ("", "USD")
            or getattr(contract, "multiplier", "") not in ("", "1")
        ):
            self._fail("order_mismatch")
            return
        self._collect(
            self.reports,
            report.execId,
            (
                report.orderRef,
                report.acctNumber,
                report.clientId,
                report.orderId,
                contract.conId,
                report.side,
                report.shares,
                str(report.price),
                report.time,
                report.permId,
                report.pendingPriceRevision,
            ),
        )

    def fee_report(self, report):
        self._collect(
            self.fees, report.execId, (report.currency, str(report.commissionAndFees))
        )

    def fills(self, ref, cid, side, filled, *, recovery=False):
        if recovery:
            query = import_module("ibapi.execution").ExecutionFilter()
            query.acctCode = self.account
            query.clientId = self.client_id
            self.request_id += 1
            self.client.reqExecutions(self.request_id, query)
            self._wait(lambda: ("executions", self.request_id) in self.done)

        def ready():
            rows = [(k, v) for k, v in self.reports.items() if v[0] == ref]
            return sum(v[6] for k, v in rows) >= filled and all(
                k in self.fees for k, v in rows
            )

        self._wait(ready)
        with self.cv:
            rows = [(k, v) for k, v in self.reports.items() if v[0] == ref]
            require(sum(v[6] for k, v in rows) == filled, "inconsistent_fill")
            facts = []
            ids = set()
            for key, entry in rows:
                (
                    _,
                    account,
                    client,
                    oid,
                    contract,
                    direction,
                    qty,
                    price,
                    stamp,
                    perm,
                    revised,
                ) = entry
                currency, fee = self.fees[key]
                require(
                    account == self.account
                    and client == self.client_id
                    and contract == cid
                    and direction == ("BOT" if side == "buy" else "SLD")
                    and not revised
                    and currency == "USD"
                    and type(perm) is int
                    and 0 < perm < 2**63 - 1
                    and qty > 0
                    and qty == int(qty)
                    and (
                        recovery
                        or (
                            oid in self.sent
                            and self.sent[oid][0] == ref
                            and self.permanent.get(oid, perm) == perm
                        )
                    ),
                    "order_mismatch",
                )
                ids.add(perm)
                facts.append(
                    (key, int(qty), Decimal(price), _fill_ms(stamp), Decimal(fee))
                )
            require(len(ids) <= 1, "order_mismatch")
            return next(iter(ids), None), sorted(facts, key=lambda row: row[3])


def snapshot(symbol, quote):
    require(
        not quote.diagnostic_only
        and quote.observed_ns
        and quote.bid_size
        and quote.ask_size,
        "invalid_quote",
    )
    return QuoteSnapshot(
        symbol,
        quote.bid,
        quote.ask,
        int(quote.bid_size),
        int(quote.ask_size),
        quote.observed_ns,
        instrument_id=quote.instrument_id,
    )


class AccountBroker:
    """Bind one host-authorized account. No session is opened for observation."""

    venue_name = "ibkr"
    read_only_market_gateway = True

    @staticmethod
    def validate_instrument(symbol, authority=None):
        require(pretrade_quotes.Equity.supports(symbol), "unsupported_execution_asset")
        if authority is not None:
            require(symbol in authority.contracts, "contract_not_approved")

    def __init__(self, coordinator, authority, review):
        self.coordinator = coordinator
        self.authority = authority
        self.review = review
        self.account_id = authority.alias
        self.environment = authority.channel
        self.books = {}
        self.failures = {}

    def current_quote(self, symbol):
        try:
            book, quote = self.books[symbol]
            book.verify()
            return quote
        except (Halt, OSError, ValueError, KeyError):
            return None

    def _recheck(self, parent):
        self.authority.check()
        deadline = self.review(parent)
        risk = self.coordinator.risk_engine
        with risk._immediate_tx() as db:
            legs = [
                (
                    child.binding_revision,
                    risk._require_reservation_tx(db, child.child_tracking_id),
                )
                for child in parent.children
            ]
        err = self.coordinator._reverify_before_send(
            self.account_id,
            parent,
            approved_legs=legs,
            initial_quote=self.books[parent.symbol][1],
            adapter=self,
            now_ns=None,
        )
        require(not err, err or "authorization_required")
        return deadline

    def _positions(self, gateway):
        expected = self.coordinator.risk_engine.load_entity_ledger(
            self.account_id
        ).aggregated_positions()
        routes = self.authority.contracts
        require(expected.keys() <= routes.keys(), "contract_not_approved")
        actual = {i: n for i, n in gateway.positions().items() if n}
        require(
            actual == {routes[s]: n for s, n in expected.items()}, "position_mismatch"
        )
        gateway.expected_positions = actual
        return actual

    def _settle(self, gateway, parent, status, filled, *, recovery=False):
        ref = parent.parent_tracking_id
        require(
            status in FINAL_STATUSES
            and 0 <= filled <= parent.total_quantity
            and int(filled) == filled
            and (status != "Filled" or filled == parent.total_quantity),
            "order_unconfirmed",
        )
        cid = self.authority.contracts[parent.symbol]
        perm, facts = gateway.fills(ref, cid, parent.side, filled, recovery=recovery)
        # Zero-fill cancellation has no execution ID. Use the persisted IB orderRef.
        oid = f"ib-{perm}" if perm is not None else ref
        for key, qty, price, stamp, fee in facts:
            require(
                price.is_finite()
                and price > 0
                and (
                    price <= parent.limit_price
                    if parent.side == "buy"
                    else price >= parent.limit_price
                ),
                "order_mismatch",
            )
            require(
                parent.created_ns // 10**9 <= stamp // 1000 <= time.time_ns() // 10**9,
                "invalid_execution_time",
            )
            receipt = self.coordinator.handle_broker_fill(
                self.account_id,
                BrokerFillFact(
                    key, parent.symbol, parent.side, qty, price, stamp, fee, ref, oid
                ),
                check_fee_reserve=True,
            )
            if receipt.fee_over_reserve:
                self.failures[ref] = "reconcile_required"
        if status != "Filled":
            self.coordinator.handle_order_cancelled(
                self.account_id, ref, broker_cumulative_filled=int(filled)
            )
        return oid

    def recover(self):
        """Query completed orders and actual fills before any new reservation."""
        pending = self.coordinator.list_parent_orders(self.account_id, active_only=True)
        if not pending:
            return
        for parent in pending:
            require(parent.environment == self.environment, "route_unavailable")
            self.validate_instrument(parent.symbol, self.authority)
        self.authority.check()
        with execution.quiet_sdk(), _Gateway(self.authority) as gateway:
            gateway.check_open_orders()
            for parent in pending:
                status, filled = gateway.reconcile(
                    parent.parent_tracking_id,
                    self.authority.contracts[parent.symbol],
                    parent.total_quantity * (1 if parent.side == "buy" else -1),
                )
                self._settle(gateway, parent, status, filled, recovery=True)
            self._positions(gateway)

    def submit_order(self, order):
        gateway = None
        try:
            require(
                "reconcile_required" not in self.failures.values(), "reconcile_required"
            )
            self.validate_instrument(order.symbol, self.authority)
            require(
                order.account_id == self.account_id
                and order.environment == self.environment
                and order.multiplier == 1
                and order.symbol in self.authority.contracts,
                "contract_not_approved",
            )
            parent = self.coordinator.get_parent_order(order.tracking_id)
            deadline = self._recheck(parent)
            book = self.books[order.symbol][0]
            cid = self.authority.contracts[order.symbol]
            delta = order.quantity * (1 if order.side == "buy" else -1)
            with execution.quiet_sdk(), _Gateway(self.authority) as gateway:
                gateway.check_open_orders()
                held = self._positions(gateway).get(cid, 0)
                gateway.prepare(order.symbol, cid)

                def fresh():
                    self.authority.guard()
                    require(time.time_ns() < deadline, "expired")

                checked = book.guard(
                    delta,
                    order.limit_price,
                    lambda: None,  # the coordinator already committed every reservation
                    check_signal=fresh,
                )

                def reserve():
                    reservation = checked()
                    self._recheck(parent)
                    return reservation

                status, filled = gateway.submit(
                    order.tracking_id, cid, delta, order.limit_price, held, reserve
                )
                return self._settle(gateway, parent, status, filled)
        except Exception as exc:
            if gateway is not None and gateway.attempted:
                # An exception after placeOrder is never an implicit cancellation.
                self.failures[order.tracking_id] = "reconcile_required"
                raise BrokerDisconnectError() from None
            self.failures[order.tracking_id] = (
                str(exc) if isinstance(exc, Halt) else "route_unavailable"
            )
            raise BrokerOrderRejectedError() from None
