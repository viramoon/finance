"""One resting leg and independently protected, per-fill hedge attempts."""

from dataclasses import dataclass, replace
from decimal import Decimal, localcontext

from ..core.web3_types import LeggingRecoveryPolicy, Web3RiskError
from ..domain.arbitrage_state import protective_price, protective_quote, safe_maker_qty
from ..domain.subaccount_ledger import (
    BPS_DIVISOR,
    LEDGER_CONTEXT,
    ZERO,
    LedgerError,
    exact_bool,
    exact_decimal,
    exact_int,
)
from .web3_execution_gate import Web3Order, _check_margin
from .web3_strategy import CrossAccountStrategyBase, _ns, _positive


@dataclass(frozen=True)
class _Attempt:
    fill_price: Decimal
    deadline_ns: int
    retries: int = 0


class MakerTakerSpreadCoordinator(CrossAccountStrategyBase):
    """Serialize clips, including fills racing an asynchronous Maker cancellation.

    A retry inherits the original Maker price and deadline. Only a confirmed
    terminal event gives us permission to reuse the unfilled IOC quantity.
    """

    def __init__(
        self,
        router,
        supervisor,
        maker_slot,
        hedge_slot,
        *,
        max_legging_loss_bps,
        max_slippage_bps,
        depth_haircut_ratio,
        max_levels,
        recovery_policy=LeggingRecoveryPolicy.RETRY_THEN_UNWIND,
        max_retries=1,
        retry_window_ns=1_000_000_000,
    ):
        super().__init__(router, supervisor)
        self.maker = self._slot(maker_slot)
        self.hedge = self._slot(hedge_slot)
        if (
            self.maker is self.hedge
            or self.maker.spec.base_asset != self.hedge.spec.base_asset
        ):
            raise Web3RiskError("invalid_spread_pair")
        self.max_legging_loss_bps = exact_decimal(
            max_legging_loss_bps, allow_negative=False
        )
        self.max_slippage_bps = exact_decimal(max_slippage_bps, allow_negative=False)
        self.depth_haircut_ratio = exact_decimal(
            depth_haircut_ratio, allow_negative=False
        )
        if (
            max(self.max_legging_loss_bps, self.max_slippage_bps) >= BPS_DIVISOR
            or self.depth_haircut_ratio > 1
        ):
            raise Web3RiskError("invalid_spread_limits")
        self.max_levels = exact_int(max_levels, min_value=1)
        self.recovery_policy = LeggingRecoveryPolicy(recovery_policy)
        self.max_retries = exact_int(max_retries, min_value=0)
        self.retry_window_ns = min(
            exact_int(retry_window_ns, min_value=1),
            self.group.profile.max_unhedged_duration_ns,
        )
        self._maker_id: str | None = None
        self._canceling: str | None = None
        self._hedges: dict[str, _Attempt] = {}
        self._limited: set[str] = set()

    @property
    def busy(self) -> bool:
        # A synchronous cancel can release the Maker without a callback. An
        # uncertain send stays busy even after we have stopped trying to hedge.
        return bool(self.gate.pending(self.group))

    def on_rate_limited(self, slot_id, now_ns):
        self.set_rate_limited(slot_id, True, now_ns)

    def set_rate_limited(self, slot_id, limited, now_ns):
        """A new book does not establish that the venue's order quota recovered."""
        self._slot(slot_id)
        _ns(now_ns)
        if exact_bool(limited):
            self._limited.add(slot_id)
        else:
            self._limited.discard(slot_id)
        self.on_timer(now_ns)

    def _levels_in_budget(self, side, limit):
        book = self.books[self.hedge.slot_id]
        if side == "buy":
            return tuple(
                level for level in book.asks[: self.max_levels] if level[0] <= limit
            )
        return tuple(
            level for level in book.bids[: self.max_levels] if level[0] >= limit
        )

    def _capacity(self, side, price, qty, reduce_only) -> Decimal:
        if self._limited or (not reduce_only and self.group.reduce_only_warning):
            return ZERO
        opposite = "sell" if side == "buy" else "buy"
        spec = self.hedge.spec
        limit = protective_price(spec, opposite, price, self.max_legging_loss_bps)
        levels = self._levels_in_budget(opposite, limit)
        if not levels:
            return ZERO
        size = safe_maker_qty(
            self.maker.spec,
            spec,
            qty,
            price,
            opposite,
            levels,
            max_slippage_bps=self.max_slippage_bps,
            depth_haircut_ratio=self.depth_haircut_ratio,
            max_levels=self.max_levels,
        )
        if not size:
            return ZERO
        # Preview the same collateral check as the gate, including resting
        # reservations, fees, mark-to-limit losses and spot inventory.
        sid = self.hedge.slot_id
        contracts = (
            size * self.maker.spec.contract_multiplier / spec.contract_multiplier
        )
        try:
            spec.validate_price_and_qty(limit, contracts)
            candidate = Web3Order(
                "preview",
                sid,
                opposite,
                limit,
                contracts,
                self.books[sid].observed_ns,
                reduce_only=reduce_only,
            )
            outstanding = [o for o in self.gate.pending(self.group) if o.slot_id == sid]
            _check_margin(
                self.hedge,
                [*outstanding, candidate],
                (candidate,),
                self.group.reduce_only_warning,
            )
        except (Web3RiskError, LedgerError):
            return ZERO
        return size

    def quote(self, side, price, qty, now_ns, *, reduce_only=False) -> Web3Order | None:
        """Submit at most one protected Maker clip. An existing order is never stacked."""
        with localcontext(LEDGER_CONTEXT):
            price = self.maker.spec.normalize_price(_positive(price), side)
            qty = _positive(qty)
            exact_bool(reduce_only)
            if (
                not self.ready(now_ns)
                or self.busy
                or any(self.group.net_base_delta().values())
            ):
                return None
            size = self._capacity(side, price, qty, reduce_only)
            if not size:
                return None
            order = self.ticket(
                self.maker.slot_id,
                side,
                price,
                size,
                post_only=True,
                reduce_only=reduce_only,
            )
            self._maker_id = order.order_id
            self.router.submit_order_for_slot(order.slot_id, order, now_ns)
            return order

    def _cancel(self, order, now_ns):
        try:
            return self.router.cancel_order_for_slot(
                order.slot_id, order.order_id, now_ns
            )
        except Exception:
            self.freeze("cancel_unknown", now_ns)
            return False

    def pull_quote(self, now_ns: int) -> None:
        """Cancel the resting Maker once, even while its acknowledgment is pending."""
        _ns(now_ns)
        if self._maker_id is None or self._maker_id == self._canceling:
            return
        for order in self.gate.pending(self.group):
            if order.order_id == self._maker_id:
                self._canceling = order.order_id
                self._cancel(order, now_ns)
                return

    def handle_market(self, now_ns):
        if not self._maker_id:
            return
        ready = self.ready(now_ns)
        pending = {o.order_id: o for o in self.gate.pending(self.group)}
        maker = pending.get(self._maker_id)
        if maker is not None and (
            not ready
            or self._capacity(maker.side, maker.price, maker.qty, maker.reduce_only)
            < maker.qty
        ):
            self.pull_quote(now_ns)
        for oid, attempt in tuple(self._hedges.items()):
            # A paused venue, stale input, quota exhaustion or a timeout is
            # never evidence that an outstanding IOC was canceled.
            order = pending.get(oid)
            if (
                order is not None
                and ready
                and not self._limited
                and now_ns < attempt.deadline_ns
            ):
                continue
            self._hedges.pop(oid, None)
            if order is None or not self._cancel(order, now_ns):
                self.freeze("hedge_unconfirmed", now_ns)
                return
            self._recover(order, attempt, now_ns, retry=False)

    def handle_fill(self, order, qty, price, now_ns):
        if order.order_id == self._maker_id:
            base = qty * self.maker.spec.contract_multiplier
            attempt = _Attempt(price, now_ns + self.retry_window_ns)
            self._protect(
                base if order.side == "buy" else -base,
                attempt,
                order.reduce_only,
                now_ns,
            )
            if qty < order.qty:
                self.pull_quote(now_ns)
        elif qty == order.qty:
            self._hedges.pop(order.order_id, None)

    def handle_terminal(self, order, reason, now_ns):
        attempt = self._hedges.pop(order.order_id, None)
        if attempt is not None:
            self._recover(
                order, attempt, now_ns, retry=reason in ("canceled", "expired")
            )

    def _recover(self, order, attempt, now_ns, *, retry):
        # The gate supplies the remaining quantity, never the original ticket.
        base = -order.signed_qty * self.hedge.spec.contract_multiplier
        if (
            retry
            and self.recovery_policy == LeggingRecoveryPolicy.RETRY_THEN_UNWIND
            and attempt.retries < self.max_retries
            and now_ns < attempt.deadline_ns
        ):
            self._protect(
                base,
                replace(attempt, retries=attempt.retries + 1),
                order.reduce_only,
                now_ns,
            )
        else:
            self._unwind(base, attempt.fill_price, now_ns)

    def _protect(self, base, attempt, reduce_only, now_ns):
        order = None
        try:
            if not self._limited and self.ready(now_ns):
                q = protective_quote(
                    self.hedge.spec, attempt.fill_price, base, self.max_legging_loss_bps
                )
                if self._levels_in_budget(q.side, q.price):
                    order = self.ticket(
                        self.hedge.slot_id,
                        q.side,
                        q.price,
                        q.qty,
                        reduce_only=reduce_only,
                    )
                    self._hedges[order.order_id] = attempt
                    self.router.submit_order_for_slot(order.slot_id, order, now_ns)
                    return
        except (Web3RiskError, LedgerError) as exc:
            if order is not None:
                self._hedges.pop(order.order_id, None)
            if exc.code in ("send_unknown", "cancel_unknown"):
                self.freeze("hedge_unconfirmed", now_ns)
                return
            # No valid hedge lot, no margin, or an explicit pre-send denial.
        self._unwind(base, attempt.fill_price, now_ns)

    def _unwind(self, base, fill_price, now_ns):
        """One bounded rollback before the group fence. Never retry a rollback."""
        try:
            if (
                self.recovery_policy == LeggingRecoveryPolicy.FREEZE_ONLY
                or self.maker.slot_id in self._limited
                or self.gate.is_fenced(self.group)
            ):
                return
            # A resting Maker on this slot could both cross the rollback and
            # cause a later cancel_all to cancel the protective order itself.
            self.router.cancel_all_quotes(now_ns)
            if any(
                o.slot_id == self.maker.slot_id for o in self.gate.pending(self.group)
            ):
                return
            q = protective_quote(
                self.maker.spec, fill_price, base, self.max_legging_loss_bps
            )
            order = self.ticket(
                self.maker.slot_id, q.side, q.price, q.qty, reduce_only=True
            )
            self.router.submit_order_for_slot(order.slot_id, order, now_ns)
        except (Web3RiskError, LedgerError):
            # Authorization, STP, a minimum lot, or uncertain transport can
            # prevent the rollback. The snapshot still reports actual Delta.
            return
        finally:
            self.freeze("legging_failure", now_ns)
