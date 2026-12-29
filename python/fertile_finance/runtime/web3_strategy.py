"""Serialized event callbacks shared by the cross-account coordinators."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, localcontext
from hashlib import sha256
from importlib import import_module

from ..core.web3_types import Web3Environment, Web3RiskError, Web3VenueProduct
from ..domain.subaccount_ledger import (
    LEDGER_CONTEXT,
    ZERO,
    exact_bool,
    exact_decimal,
    exact_int,
)
from .web3_execution_gate import Web3Order


def _ns(value):
    return exact_int(value, min_value=0, max_value=2**63 - 1)


def _positive(value):
    return exact_decimal(value, allow_negative=False, allow_zero=False)


def _levels(values, *, buy):
    levels = tuple((_positive(price), _positive(qty)) for price, qty in values)
    for (a, _), (b, _) in zip(levels, levels[1:]):
        if a <= b if buy else a >= b:
            raise Web3RiskError("invalid_book_order")
    return levels


@dataclass(frozen=True)
class Book:
    bids: tuple[tuple[Decimal, Decimal], ...]
    asks: tuple[tuple[Decimal, Decimal], ...]
    observed_ns: int

    def __post_init__(self):
        _ns(self.observed_ns)
        object.__setattr__(self, "bids", _levels(self.bids, buy=True))
        object.__setattr__(self, "asks", _levels(self.asks, buy=False))
        if not self.bids or not self.asks or self.bids[0][0] >= self.asks[0][0]:
            raise Web3RiskError("invalid_book")


@dataclass(frozen=True)
class FundingView:
    rate: Decimal
    observed_ns: int
    next_funding_ns: int | None


class CrossAccountStrategyBase:
    """One event loop per group. Orders and confirmations use the same persistent gate."""

    def __init__(self, router, supervisor):
        if supervisor.router is not router or router.supervisor is not supervisor:
            raise Web3RiskError("supervisor_mismatch")
        self.router = router
        self.supervisor = supervisor
        self.group = router.group
        self.gate = router.gate
        self.books: dict[str, Book] = {}
        self.funding: dict[str, FundingView] = {}
        self._mark_times: dict[str, int] = {}
        # A more permissive supervisor must never outlive the quote TTL.
        supervisor.max_book_age_ns = min(
            supervisor.max_book_age_ns, self.group.profile.max_quote_age_ns
        )

    def _slot(self, sid):
        if sid not in self.group.slots:
            raise Web3RiskError("unknown_slot")
        return self.group.slots[sid]

    def snapshot(self):
        return {
            "net_base_delta": self.group.net_base_delta(),
            "fenced": self.gate.is_fenced(self.group),
            "paused": self.supervisor.paused,
            "reduce_only_warning": self.group.reduce_only_warning,
            "pending": self.gate.pending(self.group),
            "slots": {
                sid: {
                    "position_qty": s.position_qty,
                    "mark_price": s.mark_price,
                    "margin_ratio_bps": s.margin_ratio_bps,
                    "equity": s.slot_equity,
                    "funding_pnl": s.funding_pnl,
                }
                for sid, s in self.group.slots.items()
            },
        }

    def ready(self, now_ns):
        _ns(now_ns)
        if not self.supervisor.tick(now_ns):
            return False
        return all(
            sid in self.books
            and self.supervisor.books.get(sid) == self.books[sid].observed_ns
            and 0
            <= now_ns - self.books[sid].observed_ns
            <= self.group.profile.max_quote_age_ns
            for sid in self.group.slots
        )

    def ticket(self, sid, side, price, qty, *, post_only=False, reduce_only=False):
        self._slot(sid)
        if sid not in self.books:
            raise Web3RiskError("missing_book")
        ts = self.books[sid].observed_ns
        self.router.order_sequence += 1
        # The same sequence from the same observation cannot be silently resent
        # on restart: duplicate references stay in the gate after finalization.
        ref = sha256(
            f"{self.group.group_id}|{sid}|{ts}|{self.router.order_sequence}".encode()
        ).hexdigest()[:28]
        return Web3Order("w3_" + ref, sid, side, price, qty, ts, post_only, reduce_only)

    def freeze(self, reason, now_ns):
        self.gate.stop_new_orders(
            "group", self.group.group_id, "coordinator", reason, _ns(now_ns)
        )
        self.router.cancel_all_quotes(now_ns)

    def handle_market(self, now_ns):
        """Process a book, mark, funding update, or timer."""

    def handle_fill(self, order, qty, price, now_ns):
        """Apply strategy transitions after the confirmed ledger update."""

    def handle_terminal(self, order, reason, now_ns):
        """Apply strategy transitions once a venue has finalized a remainder."""

    def on_timer(self, now_ns):
        with localcontext(LEDGER_CONTEXT):
            self.ready(now_ns)
            self.handle_market(now_ns)

    def _book(self, sid, bids, asks, observed_ns, snapshot):
        slot = self._slot(sid)
        _ns(observed_ns)
        exact_bool(snapshot)
        if sid in self.books and observed_ns < self.books[sid].observed_ns:
            return
        try:
            book = Book(bids, asks, observed_ns)
        except (ValueError, TypeError):
            self.on_disconnect(sid, observed_ns, "invalid_book")
            raise
        self.supervisor.on_book(sid, observed_ns, snapshot=snapshot)
        if self.supervisor.books.get(sid) != observed_ns:
            return
        self.books[sid] = book
        if not slot.mark_price or (
            not slot.venue_product.is_perpetual
            and observed_ns >= self._mark_times.get(sid, -1)
        ):
            with localcontext(LEDGER_CONTEXT):
                slot.update_mark((book.bids[0][0] + book.asks[0][0]) / 2)
                self._mark_times[sid] = observed_ns
        return True

    def on_book(self, slot_id, bids, asks, now_ns, *, snapshot=True):
        if self._book(slot_id, bids, asks, now_ns, snapshot):
            self.on_timer(now_ns)

    def on_marks(self, marks, now_ns):
        if self._marks(marks, now_ns):
            self.on_timer(now_ns)

    def _marks(self, marks, observed_ns):
        _ns(observed_ns)
        parsed = [(self._slot(sid), _positive(px)) for sid, px in marks.items()]
        changed = False
        for slot, px in parsed:
            if self._mark_times.get(slot.slot_id, -1) <= observed_ns:
                slot.update_mark(px)
                self._mark_times[slot.slot_id] = observed_ns
                changed = True
        return changed

    def on_mark(self, slot_id, price, now_ns):
        self.on_marks({slot_id: price}, now_ns)

    def on_funding_rate(self, slot_id, rate, now_ns, next_funding_ns=None):
        if self._rate(slot_id, rate, now_ns, next_funding_ns):
            self.on_timer(now_ns)

    def _rate(self, sid, rate, ts, due):
        _ns(ts)
        if due is not None:
            _ns(due)
        rate = exact_decimal(rate)
        if not self._slot(sid).venue_product.is_perpetual:
            raise Web3RiskError("invalid_funding_instrument")
        previous = self.funding.get(sid)
        if previous is None or ts >= previous.observed_ns:
            self.funding[sid] = FundingView(rate, ts, due)
            return True
        return False

    def on_funding(
        self, sid, settlement_id, at_ms, position_qty, mark_price, funding_rate, now_ns
    ):
        amount = self.gate.record_funding(
            self.group,
            sid,
            settlement_id,
            at_ms,
            position_qty,
            mark_price,
            funding_rate,
            now_ns,
        )
        self.on_timer(now_ns)
        return amount

    def on_disconnect(self, slot_id, now_ns, reason="disconnected"):
        self._slot(slot_id)
        self.books.clear()
        self.funding.clear()
        self.supervisor.disconnect(slot_id, now_ns, reason)
        self.on_timer(now_ns)

    def on_frame(self, frame):
        """Dispatch a normalized F3 frame once to all matching slots."""
        sids = [
            sid
            for sid, slot in self.group.slots.items()
            if (slot.spec.instrument_id, slot.venue_product)
            == (frame.instrument_id, frame.venue_product)
        ]
        if not sids:
            return
        ts = _ns(frame.observed_ns)
        if frame.kind in ("gap", "reset") or (
            frame.kind == "status" and frame.reason != "connected"
        ):
            self.on_disconnect(sids[0], ts, frame.reason or frame.kind)
            return
        for sid in sids:
            if frame.kind in ("snapshot", "delta"):
                self._book(sid, frame.bids, frame.asks, ts, frame.kind == "snapshot")
            if frame.funding_rate is not None:
                self._rate(sid, frame.funding_rate, ts, frame.next_funding_ts)
        if frame.mark_price is not None:
            self.on_marks(dict.fromkeys(sids, frame.mark_price), ts)
        else:
            self.on_timer(ts)

    def _resolve(self, order_id, slot_id, now_ns):
        try:
            order, status = self.gate.lookup_order(self.group, order_id)
            if slot_id is not None and slot_id != order.slot_id:
                raise Web3RiskError("client_binding_mismatch")
            return order, status
        except Web3RiskError:
            self.freeze("unreconciled_order", now_ns)
            raise

    def on_fill(self, order_id, fill_id, qty, price, now_ns, fee=None, *, slot_id=None):
        _ns(now_ns)
        qty, price = _positive(qty), _positive(price)
        if fee is not None:
            fee = exact_decimal(fee)
        with localcontext(LEDGER_CONTEXT):
            order, status = self._resolve(order_id, slot_id, now_ns)
            try:
                fresh = self.gate.record_fill(
                    self.group, order_id, fill_id, qty, price, now_ns, fee
                )
            except ValueError:
                self.freeze("unreconciled_fill", now_ns)
                raise
            if not fresh:
                return False
            if status is not None:
                self.freeze("late_fill", now_ns)
                return True
            self.handle_fill(order, qty, price, now_ns)
            return True

    def on_terminal(self, order_id, reason, now_ns, *, slot_id=None):
        _ns(now_ns)
        with localcontext(LEDGER_CONTEXT):
            order, status = self._resolve(order_id, slot_id, now_ns)
            if status is not None:
                return False
            if not self.gate.release(self.group, order_id, now_ns, reason):
                return False
            self.handle_terminal(order, reason, now_ns)
            return True


def nautilus_slot_strategy(
    slot_id, instrument_id, config, *, interval_ms=100, data_client_id=None
):
    """Create one native Strategy per slot, then bind the assembled coordinator."""
    exact_int(interval_ms, min_value=1, max_value=2**31 - 1)
    strategy = import_module("nautilus_trader.trading.strategy").Strategy

    class SlotStrategy(strategy):
        def bind(self, coordinator):
            coordinator._slot(slot_id)
            transport = coordinator.router.transport
            if hasattr(transport, "strategies") and (
                transport.strategies[slot_id] is not self
                or transport.instruments[slot_id] != instrument_id
            ):
                raise Web3RiskError("client_binding_mismatch")
            self.coordinator = coordinator

        def on_start(self):
            slot = self.coordinator.group.slots[slot_id]
            if slot.environment == Web3Environment.SIMULATE:
                # The offline F3 replay engine still delivers archived book deltas.
                self.subscribe_order_book_at_interval(
                    instrument_id, interval_ms=interval_ms, client_id=data_client_id
                )
            else:
                self.subscribe_quote_ticks(instrument_id, client_id=data_client_id)
            self.clock.set_timer_ns(
                f"web3-watch-{slot_id}",
                interval_ms * 1_000_000,
                start_time_ns=0,
                stop_time_ns=0,
                callback=self._watch,
            )
            product = self.coordinator.group.slots[slot_id].venue_product
            self._binance_update = None
            if product == Web3VenueProduct.BINANCE_USDM:
                # The locked Binance adapter publishes the two fields together.
                self._binance_update = import_module(
                    "nautilus_trader.adapters.binance.futures.types"
                ).BinanceFuturesMarkPriceUpdate
                data_type = import_module("nautilus_trader.model.data").DataType
                self.subscribe_data(
                    data_type(
                        self._binance_update, metadata={"instrument_id": instrument_id}
                    ),
                    instrument_id=instrument_id,
                    client_id=data_client_id,
                )
            elif product.is_perpetual:
                self.subscribe_mark_prices(instrument_id, client_id=data_client_id)
                self.subscribe_funding_rates(instrument_id, client_id=data_client_id)

        def on_data(self, data):
            if (
                self._binance_update is not None
                and isinstance(data, self._binance_update)
                and data.instrument_id == instrument_id
            ):
                with localcontext(LEDGER_CONTEXT):
                    self.coordinator._rate(
                        slot_id, data.funding_rate, data.ts_init, data.next_funding_ns
                    )
                    self.coordinator._marks(
                        {slot_id: data.mark.as_decimal()}, data.ts_init
                    )
                    # Keep source ordering, but never rewind risk checks to
                    # the time a queued update was originally received.
                    self.coordinator.on_timer(self.clock.timestamp_ns())

        def _watch(self, event):
            self.coordinator.on_timer(self.clock.timestamp_ns())

        def on_stop(self):
            self.clock.cancel_timer(f"web3-watch-{slot_id}")
            self.coordinator.supervisor.stop(self.clock.timestamp_ns())

        def on_quote_tick(self, tick):
            if tick.instrument_id != instrument_id:
                return
            with localcontext(LEDGER_CONTEXT):
                self.coordinator._book(
                    slot_id,
                    ((tick.bid_price.as_decimal(), tick.bid_size.as_decimal()),),
                    ((tick.ask_price.as_decimal(), tick.ask_size.as_decimal()),),
                    tick.ts_event,
                    True,
                )
                self.coordinator.on_timer(self.clock.timestamp_ns())

        def on_order_book(self, order_book):
            slot = self.coordinator.group.slots[slot_id]
            if slot.environment != Web3Environment.SIMULATE:
                return
            if order_book.instrument_id != instrument_id:
                return

            def levels(side):
                # BookLevel.size() returns a double. Sum the exact resting sizes.
                return tuple(
                    (
                        level.price.as_decimal(),
                        sum((o.size.as_decimal() for o in level.orders()), ZERO),
                    )
                    for level in side
                )

            with localcontext(LEDGER_CONTEXT):
                self.coordinator._book(
                    slot_id,
                    levels(order_book.bids()),
                    levels(order_book.asks()),
                    order_book.ts_last,
                    True,
                )
                self.coordinator.on_timer(self.clock.timestamp_ns())

        def on_mark_price(self, mark_price):
            if mark_price.instrument_id == instrument_id:
                with localcontext(LEDGER_CONTEXT):
                    self.coordinator._marks(
                        {slot_id: mark_price.value.as_decimal()}, mark_price.ts_init
                    )
                    self.coordinator.on_timer(self.clock.timestamp_ns())

        def on_funding_rate(self, funding_rate):
            if funding_rate.instrument_id == instrument_id:
                self.coordinator._rate(
                    slot_id,
                    funding_rate.rate,
                    funding_rate.ts_init,
                    funding_rate.next_funding_ns,
                )
                self.coordinator.on_timer(self.clock.timestamp_ns())

        def on_order_filled(self, event):
            slot = self.coordinator.group.slots[slot_id]
            now = self.clock.timestamp_ns()
            order, _ = self.coordinator._resolve(
                str(event.client_order_id), slot_id, now
            )
            sides = import_module("nautilus_trader.model.enums").OrderSide
            if (
                event.instrument_id != instrument_id
                or event.order_side
                != (sides.BUY if order.side == "buy" else sides.SELL)
                or event.account_id is None
                or event.account_id.get_issuer() != slot_id
                or event.commission.currency.code != slot.spec.settlement_currency
            ):
                self.coordinator.freeze("unreconciled_fill", now)
                raise Web3RiskError("unreconciled_fill")
            with localcontext(LEDGER_CONTEXT):
                self.coordinator.on_fill(
                    str(event.client_order_id),
                    str(event.trade_id),
                    event.last_qty.as_decimal(),
                    event.last_px.as_decimal(),
                    now,
                    event.commission.as_decimal(),
                    slot_id=slot_id,
                )

        def on_order_cancel_rejected(self, event):
            # A cancel rejection does not prove the original order is terminal.
            self.coordinator.freeze("cancel_rejected", self.clock.timestamp_ns())

        def _terminal(self, event, reason):
            account = getattr(event, "account_id", None)
            if event.instrument_id != instrument_id or (
                account is not None and account.get_issuer() != slot_id
            ):
                self.coordinator.freeze(
                    "client_binding_mismatch", self.clock.timestamp_ns()
                )
                raise Web3RiskError("client_binding_mismatch")
            self.coordinator.on_terminal(
                str(event.client_order_id),
                reason,
                self.clock.timestamp_ns(),
                slot_id=slot_id,
            )

        def on_order_canceled(self, event):
            self._terminal(event, "canceled")

        def on_order_expired(self, event):
            self._terminal(event, "canceled")

        def on_order_denied(self, event):
            self._terminal(event, "rejected")

        def on_order_rejected(self, event):
            reason = event.reason.upper()
            post_only = event.due_post_only or any(
                s in reason
                for s in ("POST_ONLY", "POST ONLY", "GTX", "WOULD_MATCH", "-5022")
            )
            self._terminal(event, "post_only" if post_only else "rejected")

    return SlotStrategy(config)
