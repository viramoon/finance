"""Public coordinator primitives. Targets and inventory policy belong to the caller."""

from __future__ import annotations

from decimal import Decimal, localcontext
from typing import Protocol

from ..core.web3_types import Web3RiskError
from ..domain.arbitrage_state import (
    CancelQuoteAction,
    InventorySkewOutput,
    KeepQuoteAction,
    Quote,
    QuoteKey,
    diff_quotes,
)
from ..domain.cross_account_group import AccountSlotLedger
from ..domain.subaccount_ledger import LEDGER_CONTEXT, ZERO, exact_decimal, exact_int
from .web3_execution_gate import Web3Order
from .web3_carry import DeltaNeutralCarryCoordinator
from .web3_spread import MakerTakerSpreadCoordinator
from .web3_strategy import CrossAccountStrategyBase, nautilus_slot_strategy

__all__ = [
    "CrossAccountStrategyBase",
    "DeltaNeutralCarryCoordinator",
    "InventorySkewHook",
    "MakerTakerSpreadCoordinator",
    "TwoSidedQuoter",
    "nautilus_slot_strategy",
]


class InventorySkewHook(Protocol):
    def __call__(self, slot: AccountSlotLedger, /) -> InventorySkewOutput: ...


class TwoSidedQuoter(CrossAccountStrategyBase):
    """One ladder per slot. Never replace an order on an unconfirmed cancel."""

    def __init__(
        self,
        router,
        supervisor,
        slot_id,
        *,
        min_reprice_ticks=1,
        min_resize_ratio=ZERO,
        inventory_skew_hook: InventorySkewHook | None = None,
    ):
        super().__init__(router, supervisor)
        if self.group.archetype != "market_making":
            raise Web3RiskError("invalid_archetype")
        self.slot = self._slot(slot_id)
        self.ticks = exact_int(min_reprice_ticks, min_value=0)
        self.resize = exact_decimal(min_resize_ratio, allow_negative=False)
        self.hook = inventory_skew_hook
        self._targets: tuple[Quote, ...] = ()
        self._working: dict[QuoteKey, str] = {}
        self._canceling: set[str] = set()
        self._rejected: dict[QuoteKey, Decimal] = {}

    def quote(self, targets, now_ns) -> tuple[Web3Order, ...]:
        with localcontext(LEDGER_CONTEXT):
            targets = tuple(targets)
            if targets != self._targets:
                self._rejected.clear()
            self._targets = targets
            return self._refresh(now_ns)

    def handle_market(self, now_ns):
        if self._targets or self._working:
            self._refresh(now_ns)

    def handle_fill(self, order, qty, price, now_ns):
        if order.slot_id == self.slot.slot_id:
            self._refresh(now_ns)

    def handle_terminal(self, order, reason, now_ns):
        for key, oid in tuple(self._working.items()):
            if oid != order.order_id:
                continue
            del self._working[key]
            self._canceling.discard(oid)
            if any(
                code in reason.upper()
                for code in ("POST_ONLY", "POST ONLY", "WOULD_MATCH", "GTX", "-5022")
            ):
                self._rejected[key] = order.price
            elif reason == "canceled":
                self._refresh(now_ns)
            else:
                # A non-price rejection must not trigger an automatic submit loop.
                self._targets = ()
                self._refresh(now_ns)
            break

    def _adjust(self, skew, reducing):
        spec = self.slot.spec
        book = self.books[self.slot.slot_id]
        position = self.slot.position_qty
        remaining = abs(position)
        ranks = {"buy": 0, "sell": 0}
        for q in self._targets:
            key = q.side, ranks[q.side]
            ranks[q.side] += 1
            buy = q.side == "buy"
            qty = q.qty * (skew.bid_qty_ratio if buy else skew.ask_qty_ratio)
            price = q.price + (skew.bid_offset if buy else skew.ask_offset)
            if key in self._rejected:
                old = self._rejected[key]
                if buy:
                    price = min(price, old - spec.tick_size, book.bids[0][0])
                else:
                    price = max(price, old + spec.tick_size, book.asks[0][0])
            if reducing or (not spec.venue_product.is_perpetual and not buy):
                if (position > ZERO and not buy) or (position < ZERO and buy):
                    qty = min(qty, remaining)
                    remaining -= qty
                else:
                    qty = ZERO
            yield Quote(q.side, price, qty)

    def _inventory_ladder(self, targets, pending, now_ns):
        """Budget each side independently. An unfilled sell cannot fund a bid."""
        spec = self.slot.spec
        group = self.group
        prices = {sid: s.mark_price for sid, s in group.slots.items()}
        for order in pending.values():
            prices[order.slot_id] = max(prices[order.slot_id], order.price)
        for q in targets:
            prices[self.slot.slot_id] = max(
                prices[self.slot.slot_id], spec.normalize_price(q.price, q.side)
            )
        reference = max(
            prices[sid] * group.valuation.rate(s.spec.settlement_currency, now_ns)
            for sid, s in group.slots.items()
            if s.spec.base_asset == spec.base_asset
        )
        owned = set(self._working.values())
        capacity = {}
        for side, sign in (("buy", 1), ("sell", -1)):
            reserved = {}
            for oid, o in pending.items():
                if oid not in owned and o.side == side:
                    leg = group.slots[o.slot_id]
                    reserved[o.slot_id] = (
                        reserved.get(o.slot_id, ZERO)
                        + o.signed_qty * leg.spec.contract_multiplier
                    )
            delta = group.net_base_delta(reserved)[spec.base_asset]
            other = (
                group.unhedged_notional_usd(now_ns, reserved, prices=prices)
                - abs(delta) * reference
            )
            budget = (
                group.profile.max_net_inventory_usd - other - sign * delta * reference
            )
            capacity[side] = (
                max(ZERO, budget // (spec.base_step * reference)) * spec.step_size
            )
        for q in targets:
            qty = min(capacity[q.side], q.qty // spec.step_size * spec.step_size)
            capacity[q.side] -= qty
            yield Quote(q.side, q.price, qty)

    def _refresh(self, now_ns) -> tuple[Web3Order, ...]:
        if not self.ready(now_ns):
            if (
                self._working
                and not self.supervisor.paused
                and self.gate.pending(self.group)
            ):
                # MTM can put the existing bids over the cap. The supervisor
                # already pulled them; wait for every ACK before reducing.
                try:
                    self.gate.preflight(self.group, now_ns)
                except Web3RiskError as exc:
                    if exc.code == "max_net_inventory_exceeded":
                        self._canceling.update(self._working.values())
                        return ()
            self._targets = ()
            return ()
        sid = self.slot.slot_id
        pending = {o.order_id: o for o in self.gate.pending(self.group)}
        self._canceling.intersection_update(pending)
        self._working = {k: v for k, v in self._working.items() if v in pending}
        working = {}
        for key, ref in self._working.items():
            order = pending[ref]
            working[key] = Quote(order.side, order.price, order.qty)
        reducing = (
            self.group.reduce_only_warning
            or self.group.unhedged_notional_usd(now_ns)
            >= self.group.profile.max_net_inventory_usd
        )
        skew = self.hook(self.slot) if self.hook else InventorySkewOutput()
        targets = tuple(self._adjust(skew, reducing))
        if targets and not reducing:
            targets = tuple(self._inventory_ladder(targets, pending, now_ns))
        actions = diff_quotes(
            self.slot.spec,
            targets,
            working,
            min_reprice_ticks=self.ticks,
            min_resize_ratio=ZERO if reducing else self.resize,
        )
        place = {}
        for action in actions:
            key = action.key
            ref = self._working.get(key)
            if (
                isinstance(action, KeepQuoteAction)
                and ref is not None
                and pending[ref].reduce_only == reducing
            ):
                continue
            if ref is not None and ref not in self._canceling:
                self._canceling.add(ref)
                try:
                    ack = self.router.cancel_order_for_slot(sid, ref, now_ns)
                except Exception:
                    self.freeze("cancel_unknown", now_ns)
                    raise Web3RiskError("cancel_unknown") from None
                if ack:
                    self._canceling.discard(ref)
                    del self._working[key]
            if not isinstance(action, CancelQuoteAction):
                place[key] = action.quote
        if self._canceling or not place:
            return ()
        orders = {
            k: self.ticket(
                sid, q.side, q.price, q.qty, post_only=True, reduce_only=reducing
            )
            for k, q in place.items()
        }
        sent = self.router.submit_batch(tuple(orders.values()), now_ns)
        self._working.update({k: o.order_id for k, o in orders.items()})
        return sent
