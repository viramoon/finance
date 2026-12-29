"""One isolated simulated venue and exact funding clock per Web3 slot."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from contextlib import ExitStack, contextmanager
from dataclasses import dataclass
from decimal import Decimal, localcontext
from importlib import import_module
from itertools import groupby
from typing import TYPE_CHECKING

from ..core.web3_types import Web3Environment, Web3RiskError, Web3VenueProduct
from ..domain.cross_account_group import AccountSlotLedger, StrategyAccountGroup
from ..domain.subaccount_ledger import (
    LEDGER_CONTEXT,
    exact_bool,
    exact_decimal,
    exact_int,
)

if TYPE_CHECKING:
    from ..data_layer.f3_nautilus_loader import F3Frame


HOUR_NS = 3_600_000_000_000
_NS_PER_MS = 1_000_000
# v1.231 high-precision MONEY_MAX. Rust money_from_raw panics outside this bound.
_MAX_NATIVE_MONEY = 17_014_118_346_046


def _ns(value: int) -> int:
    return exact_int(value, min_value=0, max_value=2**64 - 1)


def _positive(value: Decimal) -> Decimal:
    return exact_decimal(value, allow_negative=False, allow_zero=False)


@dataclass
class SimulatedSlotAccount:
    venue: str
    cash: Decimal


class CryptoFundingSimulationModule:
    """Forward-only replay. A position change always settles earlier periods first."""

    def __init__(self, slot: AccountSlotLedger):
        if slot.environment != Web3Environment.SIMULATE:
            raise Web3RiskError("simulation_only")
        self.slot = slot
        self.account = SimulatedSlotAccount(str(slot.slot_id), slot.cash)
        self._period = (
            HOUR_NS
            if slot.venue_product == Web3VenueProduct.HYPERLIQUID_PERP
            else 8 * HOUR_NS
        )
        self.now_ns: int | None = None
        self.next_funding_ns: int | None = None
        self._last_funding_ns: int | None = None
        self._mark: Decimal | None = None
        self._rate: Decimal | None = None
        self.adjust_account: Callable[[Decimal], None] | None = None

    @contextmanager
    def _checkpoint(self, *, include_fills: bool):
        before = (
            self.now_ns,
            self.next_funding_ns,
            self._last_funding_ns,
            self._mark,
            self._rate,
            self.account.cash,
        )
        with self.slot.posting_checkpoint(include_fills=include_fills):
            try:
                yield
            except BaseException:
                (
                    self.now_ns,
                    self.next_funding_ns,
                    self._last_funding_ns,
                    self._mark,
                    self._rate,
                    self.account.cash,
                ) = before
                raise

    def _next_hour(self, ts: int) -> int:
        return (ts // self._period + 1) * self._period

    def _settle(self, ts: int) -> None:
        slot = self.slot
        if not slot.position_qty:
            return
        if self._rate is None or self._mark is None:
            raise Web3RiskError("missing_funding_context")
        settlement_id = f"funding_{ts}"
        before = slot.funding_pnl
        amount = slot.record_funding_settlement(
            settlement_id,
            ts // _NS_PER_MS,
            slot.spec.instrument_id,
            slot.position_qty,
            self._mark,
            self._rate,
        )
        if amount and self.adjust_account is not None:
            try:
                self.adjust_account(amount)
            except Exception:
                # A failed native conversion or posting must not consume this payment.
                del slot.funding_settlements[settlement_id]
                slot.funding_pnl = before
                raise
        with localcontext(LEDGER_CONTEXT):
            self.account.cash += amount

    def _advance(self, ts: int, *, inclusive: bool) -> None:
        _ns(ts)
        if self.now_ns is not None and ts < self.now_ns:
            raise Web3RiskError("backtest_clock_regressed")
        if self.now_ns is None and self.slot.venue_product.is_perpetual:
            self.next_funding_ns = self._next_hour(ts)
        self.now_ns = ts
        end = ts if inclusive else ts - 1
        while self.next_funding_ns is not None and self.next_funding_ns <= end:
            due = self.next_funding_ns
            self._settle(due)
            self._last_funding_ns = due
            self.next_funding_ns = self._next_hour(due)

    def process(self, ts_now: int) -> None:
        self._advance(ts_now, inclusive=True)

    def update_context(
        self,
        observed_ns: int,
        *,
        mark_price: Decimal | None = None,
        funding_rate: Decimal | None = None,
        next_funding_ts: int | None = None,
    ) -> None:
        """Install only visible observations. Finish a same-time batch with process()."""
        _ns(observed_ns)
        if mark_price is not None:
            mark_price = _positive(mark_price)
        if funding_rate is not None:
            funding_rate = exact_decimal(funding_rate)
            if not self.slot.venue_product.is_perpetual:
                raise Web3RiskError("invalid_funding_instrument")
        if next_funding_ts is not None:
            _ns(next_funding_ts)
            if (
                funding_rate is None
                or self.slot.venue_product != Web3VenueProduct.BINANCE_USDM
            ):
                raise Web3RiskError("invalid_funding_schedule")
        self._advance(observed_ns, inclusive=False)
        if mark_price is not None:
            self.slot.update_mark(mark_price)
            self._mark = mark_price
        if next_funding_ts is not None:
            # Late observations for an expired period cannot price another period.
            if (
                next_funding_ts < observed_ns
                or next_funding_ts == self._last_funding_ns
            ):
                return
            if self.next_funding_ns == observed_ns and next_funding_ts > observed_ns:
                self.process(observed_ns)
            self.next_funding_ns = next_funding_ts
        if funding_rate is not None:
            self._rate = funding_rate

    def observe(self, frame: F3Frame) -> None:
        disconnected = frame.kind == "status" and frame.reason != "connected"
        if (frame.kind in ("gap", "reset") or disconnected) and frame.event.channel in (
            "perpetual_context",
            "funding_rate",
        ):
            self._advance(frame.observed_ns, inclusive=False)
            self._rate = None
            self._mark = None
        elif frame.funding_rate is not None or frame.mark_price is not None:
            self.update_context(
                frame.observed_ns,
                mark_price=frame.mark_price,
                funding_rate=frame.funding_rate,
                next_funding_ts=frame.next_funding_ts,
            )

    def record_fill(
        self,
        side: str,
        qty: Decimal,
        price: Decimal,
        *,
        observed_ns: int,
        maker: bool = False,
        fee: Decimal | None = None,
    ) -> None:
        qty, price = _positive(qty), _positive(price)
        exact_bool(maker)
        if fee is not None:
            fee = exact_decimal(fee)
        self.process(observed_ns)
        before = self.slot.cash
        self.slot.record_fill(
            side,
            qty,
            price,
            maker=maker,
            fee=fee,
            at_ms=max(1, observed_ns // _NS_PER_MS),
        )
        with localcontext(LEDGER_CONTEXT):
            self.account.cash += self.slot.cash - before


class Web3Backtest:
    """Dispatch F3 frames by product and original instrument, including duplicate venues."""

    def __init__(self, group: StrategyAccountGroup):
        self.group = group
        self.modules = {
            sid: CryptoFundingSimulationModule(slot)
            for sid, slot in group.slots.items()
        }
        self.accounts = {sid: module.account for sid, module in self.modules.items()}
        self._native = False

    def _offline(self) -> None:
        if self._native:
            raise Web3RiskError("engine_owns_backtest_clock")

    @contextmanager
    def _batch(self, fill_slot: str | None = None):
        self._offline()
        with ExitStack() as stack:
            for sid, module in self.modules.items():
                stack.enter_context(module._checkpoint(include_fills=sid == fill_slot))
            yield

    def _advance(self, ts: int, *, inclusive: bool) -> None:
        for module in self.modules.values():
            module._advance(ts, inclusive=inclusive)

    def advance_to(self, timestamp_ns: int) -> None:
        with self._batch():
            self._advance(timestamp_ns, inclusive=True)

    def update_mark(self, slot_id: str, mark_price: Decimal, observed_ns: int) -> None:
        """Leave this timestamp open for sibling marks and a same-time rate frame."""
        with self._batch():
            self._advance(observed_ns, inclusive=False)
            self.modules[slot_id].update_context(
                observed_ns, mark_price=_positive(mark_price)
            )

    def record_fill(
        self,
        slot_id: str,
        side: str,
        qty: Decimal,
        price: Decimal,
        *,
        observed_ns: int,
        maker: bool = False,
        fee: Decimal | None = None,
    ) -> None:
        with self._batch(fill_slot=slot_id):
            # Settle every slot on the pre-fill inventory before accepting a fill.
            self._advance(observed_ns, inclusive=True)
            self.modules[slot_id].record_fill(
                side,
                qty,
                price,
                observed_ns=observed_ns,
                maker=maker,
                fee=fee,
            )

    def replay(
        self,
        frames: Iterable[F3Frame],
        *,
        on_frame: Callable[[F3Frame], None] | None = None,
    ) -> None:
        self._offline()
        for ts, events in groupby(frames, key=lambda event: event.observed_ns):
            batch = tuple(events)
            with self._batch():
                self._advance(ts, inclusive=False)
                for frame in batch:
                    for module in self.modules.values():
                        slot = module.slot
                        if (
                            frame.venue_product == slot.venue_product
                            and frame.instrument_id == slot.spec.instrument_id
                        ):
                            module.observe(frame)
                self._advance(ts, inclusive=True)
            if on_frame is not None:
                for frame in batch:
                    on_frame(frame)

    def add_venues(self, engine) -> dict:
        """Install L2 venues, instruments and native modules on a fresh BacktestEngine."""
        self._offline()
        if any(
            m.now_ns is not None
            or m.slot.position_qty
            or m.slot.cash != m.slot.initial_cash
            or m.slot.funding_settlements
            for m in self.modules.values()
        ):
            raise Web3RiskError("fresh_backtest_required")
        objects = import_module("nautilus_trader.model.objects")
        enums = import_module("nautilus_trader.model.enums")
        if not objects.HIGH_PRECISION:
            raise Web3RiskError("high_precision_required")
        self._native = True
        instruments = {}
        for sid, model in self.modules.items():
            slot = model.slot
            instrument = _instrument(model)
            currency = objects.Currency.from_str(slot.spec.settlement_currency)
            perpetual = slot.venue_product.is_perpetual
            engine.add_venue(
                venue=instrument.id.venue,
                oms_type=enums.OmsType.NETTING,
                account_type=enums.AccountType.MARGIN
                if perpetual
                else enums.AccountType.CASH,
                base_currency=currency if perpetual else None,
                starting_balances=[_money(slot.initial_cash, currency)],
                default_leverage=slot.configured_leverage,
                book_type=enums.BookType.L2_MBP,
                modules=[_native_module(self, sid, instrument.id, currency)],
                fee_model=_fee_model(currency),
            )
            engine.add_instrument(instrument)
            instruments[sid] = instrument
        return instruments


def _money(amount: Decimal, currency):
    # Money(value, currency) in v1.231 goes through double even for Decimal.
    objects = import_module("nautilus_trader.model.objects")
    with localcontext(LEDGER_CONTEXT):
        raw = amount.scaleb(objects.FIXED_PRECISION)
        if amount.copy_abs() > _MAX_NATIVE_MONEY or raw != int(raw):
            raise Web3RiskError("unsupported_nautilus_precision")
        result = objects.Money.from_raw(int(raw), currency)
        if result.as_decimal() != amount:
            raise Web3RiskError("unsupported_nautilus_precision")
        return result


def _instrument(model: CryptoFundingSimulationModule):
    identifiers = import_module("nautilus_trader.model.identifiers")
    instruments = import_module("nautilus_trader.model.instruments")
    objects = import_module("nautilus_trader.model.objects")
    spec = model.slot.spec
    symbol = identifiers.Symbol(spec.instrument_id.rsplit(".", 1)[0])
    venue = identifiers.Venue(model.account.venue)
    currency = objects.Currency.from_str(spec.settlement_currency)
    tick = objects.Price.from_str(format(spec.tick_size, "f"))
    step = objects.Quantity.from_str(format(spec.step_size, "f"))
    # LeveragedMarginModel divides both rates by the configured leverage.
    with localcontext(LEDGER_CONTEXT):
        maintenance = spec.maintenance_margin_rate * model.slot.configured_leverage
    params = dict(
        instrument_id=identifiers.InstrumentId(symbol, venue),
        raw_symbol=symbol,
        base_currency=objects.Currency.from_str(spec.base_asset),
        # Linear collateral units also for USD-quoted Hyperliquid contracts.
        quote_currency=currency,
        price_precision=tick.precision,
        size_precision=step.precision,
        price_increment=tick,
        size_increment=step,
        multiplier=objects.Quantity.from_str(format(spec.contract_multiplier, "f")),
        min_quantity=objects.Quantity.from_str(format(spec.min_qty, "f")),
        min_notional=_money(spec.min_notional, currency),
        maker_fee=spec.maker_fee_rate,
        taker_fee=spec.taker_fee_rate,
        margin_init=Decimal(1),
        margin_maint=maintenance,
        ts_init=0,
        ts_event=0,
        info={"f3_instrument_id": spec.instrument_id, "f3_quote": spec.quote_asset},
    )
    if spec.venue_product.is_perpetual:
        return instruments.CryptoPerpetual(
            **params, settlement_currency=currency, is_inverse=False
        )
    return instruments.CurrencyPair(**params)


def _fee_model(currency):
    base = import_module("nautilus_trader.backtest.models.fee").FeeModel
    liquidity = import_module("nautilus_trader.model.enums").LiquiditySide

    class ExactFees(base):
        def get_commission(self, order, fill_qty, fill_px, instrument):
            rate = (
                instrument.maker_fee
                if order.liquidity_side == liquidity.MAKER
                else instrument.taker_fee
            )
            with localcontext(LEDGER_CONTEXT):
                amount = (
                    fill_qty.as_decimal()
                    * fill_px.as_decimal()
                    * instrument.multiplier.as_decimal()
                    * rate
                )
                return _money(amount, currency)

    return ExactFees()


def _native_module(backtest: Web3Backtest, sid: str, instrument_id, currency):
    """Bridge the locked Cython extension points without importing them on light nodes."""
    base = import_module("nautilus_trader.backtest.modules").SimulationModule
    config = import_module("nautilus_trader.backtest.config").SimulationModuleConfig
    enums = import_module("nautilus_trader.model.enums")
    topics = import_module("nautilus_trader.common.data_topics").TopicCache()
    timer_name = f"funding_{sid}"

    class NativeFunding(base):
        def __init__(self):
            super().__init__(config())
            self.model = backtest.modules[sid]
            self.model.adjust_account = self._adjust
            self.scheduled = None

        def register_venue(self, exchange):
            super().register_venue(exchange)
            # The data engine publishes marks and rates without calling pre_process.
            self.msgbus.subscribe(
                topics.get_mark_prices_topic(instrument_id), self._mark
            )
            self.msgbus.subscribe(
                topics.get_funding_rates_topic(instrument_id), self._rate
            )
            self.msgbus.subscribe(f"events.fills.{instrument_id}", self._fill)

        def _adjust(self, amount):
            account = self.cache.account_for_venue(self.exchange.id)
            if (
                account is None
                or account.balance(currency) is None
                or self.exchange.is_frozen_account
            ):
                raise Web3RiskError("backtest_account_unavailable")
            with localcontext(LEDGER_CONTEXT):
                balance = account.balance(currency)
                target = balance.total.as_decimal() + amount
                if (
                    max(abs(target), abs(balance.free.as_decimal() + amount))
                    > _MAX_NATIVE_MONEY
                ):
                    raise Web3RiskError("unsupported_nautilus_precision")
                self.exchange.adjust_account(_money(amount, currency))
                if account.balance(currency).total.as_decimal() != target:
                    raise Web3RiskError("backtest_adjustment_failed")

        def _mark(self, data):
            with localcontext(LEDGER_CONTEXT):
                self.model.update_context(
                    data.ts_init, mark_price=data.value.as_decimal()
                )

        def _rate(self, data):
            self.model.update_context(
                data.ts_init,
                funding_rate=data.rate,
                next_funding_ts=data.next_funding_ns,
            )

        def _fill(self, event):
            if (
                event.account_id != self.exchange.exec_client.account_id
                or event.commission.currency != currency
            ):
                raise Web3RiskError("backtest_account_mismatch")
            with localcontext(LEDGER_CONTEXT):
                self.model.record_fill(
                    "buy" if event.order_side == enums.OrderSide.BUY else "sell",
                    event.last_qty.as_decimal(),
                    event.last_px.as_decimal(),
                    observed_ns=self.clock.timestamp_ns(),
                    maker=event.liquidity_side == enums.LiquiditySide.MAKER,
                    fee=event.commission.as_decimal(),
                )

        def pre_process(self, data):
            self.model._advance(data.ts_init, inclusive=False)

        def _on_timer(self, event):
            self.model.process(event.ts_event)
            self.process(event.ts_event)

        def process(self, ts_now):
            # The engine calls process() after each datum, but fires same-time
            # alerts after the full batch. Wait for both mark and rate unless a
            # fill arrives first (record_fill settles before changing quantity).
            self.model._advance(ts_now, inclusive=self.scheduled != ts_now)
            due = self.model.next_funding_ns
            if due is not None and self.scheduled != due:
                if timer_name in self.clock.timer_names:
                    self.clock.cancel_timer(timer_name)
                self.clock.set_time_alert_ns(timer_name, due, self._on_timer)
                self.scheduled = due

        def log_diagnostics(self, logger):
            logger.info(f"{sid} funding PnL {self.model.slot.funding_pnl} {currency}")

        def reset(self):
            if timer_name in self.clock.timer_names:
                self.clock.cancel_timer(timer_name)
            self.scheduled = None
            slot = self.model.slot
            fresh = AccountSlotLedger(
                sid,
                slot.spec,
                slot.environment,
                slot.initial_cash,
                slot.configured_leverage,
            )
            self.model = CryptoFundingSimulationModule(fresh)
            self.model.adjust_account = self._adjust
            backtest.group.slots[sid] = fresh
            backtest.modules[sid] = self.model
            backtest.accounts[sid] = self.model.account

    return NativeFunding()
