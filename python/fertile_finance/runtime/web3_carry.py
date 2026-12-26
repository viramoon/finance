"""Paired base-unit targets and automatic margin relief for an isolated carry pair."""

from dataclasses import dataclass, field
from decimal import Decimal, ROUND_CEILING, localcontext

from ..core.web3_types import Web3RiskError, common_step
from ..domain.arbitrage_state import protective_price, protective_quote, safe_maker_qty
from ..domain.subaccount_ledger import (
    BPS_DIVISOR,
    LEDGER_CONTEXT,
    ONE,
    ZERO,
    LedgerError,
    exact_decimal,
    exact_int,
)
from .web3_execution_gate import Web3Order
from .web3_spread import MakerTakerSpreadCoordinator
from .web3_strategy import CrossAccountStrategyBase


@dataclass
class _PairedIOC:
    sent_ns: int
    outstanding: set[str]
    worst: dict[str, Decimal] = field(default_factory=dict)
    canceled: bool = False
    rejected: bool = False
    halted: bool = False

    def record(self, order: Web3Order, qty: Decimal, price: Decimal):
        # Either venue may report first. Bound a reversal even if only the
        # least favorable execution on that side is left unmatched.
        adverse = max if order.side == "buy" else min
        self.worst[order.side] = adverse(price, self.worst.get(order.side, price))
        if qty == order.qty:
            self.outstanding.remove(order.order_id)


class DeltaNeutralCarryCoordinator(CrossAccountStrategyBase):
    """One long/short pair. Only confirmed neutral clips may advance the target.

    In maker_ioc mode the long slot is the passive leg on entry and exit.
    Emergency reductions always use paired reduce-only IOC submissions.
    """

    def __init__(
        self,
        router,
        supervisor,
        long_slot: str,
        short_slot: str,
        *,
        clip_base_qty: Decimal,
        max_legging_loss_bps: Decimal,
        max_slippage_bps: Decimal,
        depth_haircut_ratio: Decimal,
        max_levels: int,
        mode: str = "dual_ioc",
    ):
        super().__init__(router, supervisor)
        self.long = self._slot(long_slot)
        self.short = self._slot(short_slot)
        if (
            long_slot == short_slot
            or len(self.group.slots) != 2
            or self.long.spec.base_asset != self.short.spec.base_asset
            or not self.short.venue_product.is_perpetual
            or mode not in ("dual_ioc", "maker_ioc")
        ):
            raise Web3RiskError("invalid_carry_pair")
        self._step = common_step(self.long.spec.base_step, self.short.spec.base_step)
        clip = exact_decimal(clip_base_qty, allow_negative=False, allow_zero=False)
        with localcontext(LEDGER_CONTEXT):
            self.clip_base_qty = clip // self._step * self._step
        self.max_levels = exact_int(max_levels, min_value=1)
        self.haircut = exact_decimal(depth_haircut_ratio, allow_negative=False)
        self.slippage = exact_decimal(max_slippage_bps, allow_negative=False)
        self.loss = exact_decimal(max_legging_loss_bps, allow_negative=False)
        if (
            not self.clip_base_qty
            or self.haircut > ONE
            or max(self.slippage, self.loss) >= BPS_DIVISOR
        ):
            raise Web3RiskError("invalid_carry_limits")
        self._spread = None
        if mode == "maker_ioc":
            self._spread = MakerTakerSpreadCoordinator(
                router,
                supervisor,
                long_slot,
                short_slot,
                max_legging_loss_bps=self.loss,
                max_slippage_bps=self.slippage,
                depth_haircut_ratio=self.haircut,
                max_levels=self.max_levels,
            )
            # Only the outer coordinator receives raw events and posts fills.
            self._spread.books = self.books
        self._pair: _PairedIOC | None = None
        self._reversal: str | None = None
        self._target: Decimal | None = None
        self._risk_target: Decimal | None = None

    @property
    def busy(self) -> bool:
        return self._pair is not None or bool(self.gate.pending(self.group))

    def set_target(self, target_base_qty: Decimal, now_ns: int):
        """Set an absolute base quantity. Zero closes the pair."""
        target = exact_decimal(target_base_qty, allow_negative=False)
        with localcontext(LEDGER_CONTEXT):
            if target % self._step:
                raise Web3RiskError("invalid_target_step")
            if not self.ready(now_ns):
                self._target = None
                return
            if target != self._target and self._spread is not None:
                self._spread.pull_quote(now_ns)
            self._target = target
            self.handle_market(now_ns)

    def _drawdown_only(self, now_ns: int) -> bool:
        # A single new mark can breach group drawdown before the other mark
        # arrives. The gate exempts only reduce-only orders from that limit.
        if self.supervisor.paused or any(
            sid not in self.books
            or self.supervisor.books.get(sid) != self.books[sid].observed_ns
            or not 0
            <= now_ns - self.books[sid].observed_ns
            <= self.supervisor.max_book_age_ns
            for sid in self.group.slots
        ):
            return False
        try:
            self.gate.preflight(self.group, now_ns)
        except Web3RiskError as exc:
            return exc.code == "max_drawdown_breached"
        return False

    def handle_market(self, now_ns):
        warning = self.group.reduce_only_warning
        current = self.long.current_signed_base_qty
        if warning and self._target is not None and self._target >= current:
            # Do not recreate an opening target after margin relief.
            self._target = None
        if self._pair is not None:
            if not self.ready(now_ns):
                self._target = None
            if not self._pair.halted and (
                self.supervisor.paused
                or now_ns - self._pair.sent_ns
                > self.group.profile.max_unhedged_duration_ns
            ):
                self.freeze("unconfirmed_pair", now_ns)
                self._pair.halted = True
            return
        if self._spread is not None:
            self._spread.handle_market(now_ns)
            # Even a passive close cannot delay emergency paired reductions.
            if warning and any(
                slot.venue_product.is_perpetual
                and (ratio := slot.margin_ratio_bps) is not None
                and ratio <= self.group.profile.margin_derisk_ratio_bps
                for slot in self.group.slots.values()
            ):
                self._spread.pull_quote(now_ns)
        if not self.ready(now_ns):
            self._target = None
            if not warning or not self._drawdown_only(now_ns):
                return
        if self.busy:
            return
        if current < ZERO or any(self.group.net_base_delta().values()):
            self.freeze("unreconciled_carry", now_ns)
            return

        # Retain an intent between clips even after crossing the lower line.
        # Re-evaluate from confirmed inventory, never subtract a submitted qty.
        if warning:
            try:
                intents = self.group.derisk_intents()
            except Web3RiskError as exc:
                self.freeze(exc.code, now_ns)
                return
            if intents:
                self._risk_target = current - sum(
                    (i.reduce_base_qty for i in intents), ZERO
                )
        else:
            self._risk_target = None
        if self._risk_target is not None:
            if self._target is not None and self._target >= self._risk_target:
                self._target = None
            self._dual_ioc(current - self._risk_target, True, now_ns)
        elif self._target is not None:
            change = self._target - current
            if not change:
                self._target = None
            elif self._spread is None:
                self._dual_ioc(abs(change), change < ZERO, now_ns)
            else:
                book = self.books[self.long.slot_id]
                self._spread.quote(
                    "buy" if change > ZERO else "sell",
                    book.bids[0][0] if change > ZERO else book.asks[0][0],
                    min(abs(change), self.clip_base_qty)
                    / self.long.spec.contract_multiplier,
                    now_ns,
                    reduce_only=change < ZERO,
                )

    def _dual_ioc(self, remaining: Decimal, closing: bool, now_ns: int):
        buy, sell = (self.short, self.long) if closing else (self.long, self.short)
        asks = self.books[buy.slot_id].asks
        bids = self.books[sell.slot_id].bids
        buy_px = protective_price(buy.spec, "buy", asks[0][0], self.slippage)
        sell_px = protective_price(sell.spec, "sell", bids[0][0], self.slippage)
        asks = tuple(row for row in asks[: self.max_levels] if row[0] <= buy_px)
        bids = tuple(row for row in bids[: self.max_levels] if row[0] >= sell_px)
        if not asks or not bids:
            return
        minimum = max(
            self._step,
            buy.spec.min_qty * buy.spec.contract_multiplier,
            sell.spec.min_qty * sell.spec.contract_multiplier,
            buy.spec.min_notional / asks[0][0],
            sell.spec.min_notional / sell_px,
        )
        minimum = (minimum / self._step).to_integral_value(
            rounding=ROUND_CEILING
        ) * self._step
        if self._risk_target is not None:
            # A worse-than-mark close can leave a small shortfall above the
            # derisk line but below the buffer. Finish with one tradable lot.
            remaining = min(self.long.current_signed_base_qty, max(remaining, minimum))
            if min(remaining, self.clip_base_qty) < minimum:
                self.freeze("unpairable_derisk", now_ns)
                return
        base = min(remaining, self.clip_base_qty)
        for leg, other, price, side, depth in (
            (buy, sell, sell_px, "buy", asks),
            (sell, buy, buy_px, "sell", bids),
        ):
            multiplier = other.spec.contract_multiplier
            base = multiplier * safe_maker_qty(
                other.spec,
                leg.spec,
                base / multiplier,
                price,
                side,
                depth,
                max_slippage_bps=self.slippage,
                depth_haircut_ratio=self.haircut,
                max_levels=self.max_levels,
            )
            if base < minimum:
                return
        if ZERO < remaining - base < minimum and remaining >= 2 * minimum:
            base = remaining - minimum
        orders = tuple(
            self.ticket(
                leg.slot_id,
                side,
                price,
                base / leg.spec.contract_multiplier,
                reduce_only=closing,
            )
            for leg, side, price in ((buy, "buy", buy_px), (sell, "sell", sell_px))
        )
        self._pair = _PairedIOC(now_ns, {o.order_id for o in orders})
        try:
            self.router.submit_batch(orders, now_ns, paired=True)
        except Web3RiskError as exc:
            self._pair = None
            self._target = None
            if self._risk_target is not None:
                self.freeze(exc.code, now_ns)
            raise

    def handle_fill(self, order, qty, price, now_ns):
        if order.order_id == self._reversal:
            return
        if self._pair is not None:
            self._pair.record(order, qty, price)
            self._check_pair(now_ns)
        elif self._spread is not None:
            self._spread.handle_fill(order, qty, price, now_ns)
            self.handle_market(now_ns)

    def handle_terminal(self, order, reason, now_ns):
        if order.order_id == self._reversal:
            return
        if self._pair is not None:
            if reason in ("canceled", "expired"):
                self._pair.canceled = True
            else:
                self._pair.rejected = True
            self._pair.outstanding.remove(order.order_id)
            self._check_pair(now_ns)
        elif self._spread is not None:
            self._spread.handle_terminal(order, reason, now_ns)
            if self.group.reduce_only_warning:
                self.handle_market(now_ns)

    def _check_pair(self, now_ns):
        pair = self._pair
        if pair is None:
            return
        if pair.outstanding:
            self.handle_market(now_ns)
            return
        self._pair = None
        delta = self.group.net_base_delta()[self.long.spec.base_asset]
        if not delta:
            # Avoid immediately retrying a canceled pair on the same book.
            if pair.rejected:
                self._target = None
                if self._risk_target is not None:
                    self.freeze("derisk_rejected", now_ns)
            elif not pair.canceled:
                self.handle_market(now_ns)
            return

        # Both outcomes are final. Roll back the unmatched opening leg, or
        # finish the lagging reduction. Neither path may increase a position.
        self._target = None
        leg = self.long if delta > ZERO else self.short
        try:
            reference = pair.worst["buy" if delta > ZERO else "sell"]
            reverse = protective_quote(leg.spec, reference, delta, self.loss)
            order = self.ticket(
                leg.slot_id, reverse.side, reverse.price, reverse.qty, reduce_only=True
            )
            self._reversal = order.order_id
            self.router.submit_order_for_slot(leg.slot_id, order, now_ns)
        except (Web3RiskError, LedgerError) as exc:
            self.freeze(exc.code, now_ns)
        else:
            self.freeze("paired_ioc_unwind", now_ns)
