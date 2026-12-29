"""IBKR transport for coordinated parents, using the original dedicated IOC gateway."""

from decimal import Decimal
import time

from . import execution, paper_gateway, pretrade_quotes
from .ibkr_reports import milliseconds
from .execution_checks import Halt, FINAL_STATUSES, require
from .subaccount_coordinator import (
    BrokerDisconnectError,
    BrokerFillFact,
    BrokerOrderRejectedError,
    QuoteSnapshot,
)


def _fill_ms(value):
    # Never replace the execution clock with a receipt or polling timestamp.
    try:
        return milliseconds(value)
    except (KeyError, TypeError, ValueError, OSError):
        raise Halt("invalid_execution_time") from None


class _Gateway(paper_gateway.Gateway):
    """The managed 4001/4002 gateways cannot be selected through this adapter."""

    def __init__(self, authority):
        self.authority = authority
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

    def fee_report(self, report):
        key = report.execId
        value = report.currency, str(report.commissionAndFees)
        with self.cv:
            if (
                not key
                or self.fees.setdefault(key, value) != value
                or len(self.fees) > 10000
            ):
                self._fail("inconsistent_fill")
            self._notify()

    def fills(self, ref, cid, side, filled, *, recovery=False):
        def ready():
            rows = self.reports.rows(ref)
            return sum(x.quantity for x in rows) >= filled and all(
                not x.pending and x.key in self.fees for x in rows
            )

        if not self.queried_executions:
            try:
                self._wait(ready, timeout=2)
            except Halt as exc:
                if str(exc) != "gateway_timeout":
                    raise
                self.load_executions()
        with self.cv:
            # An ended snapshot with fewer shares cannot establish settlement.
            require(
                sum(x.quantity for x in self.reports.rows(ref)) >= filled,
                "inconsistent_fill",
            )
        self._wait(ready)
        with self.cv:
            rows = self.reports.rows(ref)
            order = None
            if not recovery:
                order = next(oid for oid, sent in self.sent.items() if sent[0] == ref)
                terminal = self.orders[order]
                require(
                    terminal is None
                    or (terminal[0] in FINAL_STATUSES and terminal[1] == filled),
                    "inconsistent_fill",
                )
            require(self._current(), "session_changed")
            perm = self.permanent.get(order)
            if ref in self.completed:
                completed_perm = self.completed[ref][0][-1]
                if completed_perm not in (None, 0, 2**63 - 1):
                    require(perm in (None, completed_perm), "order_mismatch")
                    perm = completed_perm
            self.reports.validate(
                rows,
                self.account,
                self.client_id,
                cid,
                side.upper(),
                filled,
                order=order,
                perm=perm,
            )
            average = self.averages.get(order)
            if average is not None:
                # TWS rounds the displayed average. Ledger prices always come
                # from the individual, corrected executions.
                value = sum(x.price * x.quantity for x in rows)
                require(
                    abs(value - average * filled) <= Decimal("0.0001") * filled,
                    "inconsistent_fill",
                )
            facts = []
            for x in rows:
                currency, fee = self.fees[x.key]
                require(currency == "USD", "order_mismatch")
                # The holder supplies the separate writable gateway. Its
                # operator timezone can differ from the host's read-only feed.
                stamp = _fill_ms(x.stamp)
                facts.append((x.key, int(x.quantity), x.price, stamp, Decimal(fee)))
            return rows[0].perm if rows else None, sorted(facts, key=lambda row: row[3])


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
        confirmed = []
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
            confirmed.append(
                BrokerFillFact(
                    key, parent.symbol, parent.side, qty, price, stamp, fee, ref, oid
                )
            )
        if recovery and parent.filled_quantity:
            # A revision of an already posted execution needs reconciliation.
            # Never book its replacement on top of the old cash/fee movements.
            with self.coordinator.risk_engine._immediate_tx() as db:
                posted = db.execute(
                    "SELECT broker_fill_id FROM coordinated_fill_receipts "
                    "WHERE account_id=? AND parent_tracking_id=?",
                    (self.account_id, ref),
                ).fetchall()
            require(
                {row[0] for row in posted}
                <= {fact.broker_fill_id for fact in confirmed},
                "reconcile_required",
            )
        for fact in confirmed:
            receipt = self.coordinator.handle_broker_fill(
                self.account_id,
                fact,
                check_fee_reserve=True,
            )
            if receipt.fee_over_reserve:
                self.failures[ref] = "reconcile_required"
        if filled < parent.total_quantity:
            self.coordinator.handle_order_cancelled(
                self.account_id, ref, broker_cumulative_filled=int(filled)
            )
        return oid

    def recover(self):
        """Return the affected children after reconciling prior reservations."""
        pending = self.coordinator.list_parent_orders(self.account_id, active_only=True)
        if not pending:
            return set()
        for parent in pending:
            require(parent.environment == self.environment, "route_unavailable")
            self.validate_instrument(parent.symbol, self.authority)
        self.authority.check()
        with execution.quiet_sdk(), _Gateway(self.authority) as gateway:
            gateway.check_open_orders()
            gateway.load_executions()
            for parent in pending:
                status, filled = gateway.reconcile(
                    parent.parent_tracking_id,
                    self.authority.contracts[parent.symbol],
                    parent.total_quantity * (1 if parent.side == "buy" else -1),
                )
                self._settle(gateway, parent, status, filled, recovery=True)
            self._positions(gateway)
        return {leg.sub_account_id for parent in pending for leg in parent.children}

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
