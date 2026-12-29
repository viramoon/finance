"""Point-in-time XNYS portfolio research using one Nautilus BacktestEngine."""

from collections import defaultdict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, ROUND_DOWN, localcontext
from fractions import Fraction
from typing import Literal

from .contract_backtest import (
    run_contract_portfolio_backtest as run_contract_portfolio_backtest,
)
from ..domain.capital import require_cash_model, whole_units
from ..core.research_decimal import EXACT_RESEARCH_CONTEXT, RESEARCH_CONTEXT

# Nautilus computes its fixed-point Decimal scale when loading its native types.
with localcontext(RESEARCH_CONTEXT):
    from nautilus_trader.backtest.engine import BacktestEngine
    from nautilus_trader.backtest.models import PerContractFeeModel
    from nautilus_trader.config import (
        BacktestEngineConfig,
        LoggingConfig,
        RiskEngineConfig,
    )
    from nautilus_trader.core.data import Data
    from nautilus_trader.model.currencies import USD
    from nautilus_trader.model.data import CustomData, DataType, QuoteTick
    from nautilus_trader.model.enums import AccountType, OmsType, OrderSide, TimeInForce
    from nautilus_trader.model.identifiers import ClientId
    from nautilus_trader.model.objects import QUANTITY_MAX, Money, Price, Quantity
    from nautilus_trader.trading.strategy import Strategy

    from .fill_audit import FillSignal, audit_logical_fills
    from ..data_layer.portfolio_inputs import (
        DataGap,
        FactorValue,
        PortfolioAsset,
        TargetFunction,
        TargetWeights,
        UniverseSnapshot,
        prepare_portfolio,
        native_session,
    )
    from ..data_layer.research_catalog import ResearchError
    from ..data_layer.replay_session import FrozenSeries, RatePoint, ReplaySession
    from ..domain.backtest_account import (
        MarginCarryAudit,
        MarginParameters,
        account_metadata,
        account_parameters,
        carry_costs,
        margin_status,
    )
    from ..domain.backtest_liquidity import VolumeAudit, clip_volume
    from ..domain.research_metrics import RiskFreeSeries, daily_risk_free
    from ..domain.research_windows import coverage_windows


FillTiming = Literal["next_open", "next_close"]
_CLOCK_CLIENT = ClientId("PORTFOLIO-CLOCK")
_MAX_SHARES = int(QUANTITY_MAX)
_QUOTE_SIZE = Quantity.from_int(_MAX_SHARES)
_FIXTURE_SIZE = Quantity.from_int(1)


def _native_cash(amount):
    with localcontext(EXACT_RESEARCH_CONTEXT):
        money = Money.from_decimal(amount, USD)
        if money.as_decimal() != amount:
            raise ValueError("USD balance is not representable at cent precision")
    return money


def _cash_after_order(
    instrument, quantity, price, side, cash, day, commission=Decimal(0)
):
    with localcontext(EXACT_RESEARCH_CONTEXT):
        description = f"{instrument.id} {day}: {quantity} shares at {price} USD"
        try:
            exact = quantity.as_decimal() * price.as_decimal()
            projected = (
                cash - exact if side == OrderSide.BUY else cash + exact
            ) - commission
        except ArithmeticError as exc:
            raise ResearchError(
                "native_cash_precision",
                f"{description}: cash arithmetic exceeds exact range",
            ) from exc
        try:
            native = instrument.notional_value(quantity, price).as_decimal()
            # USD risk and settlement rewrap the notional in Money. The pinned
            # constructor rounds either sign symmetrically to currency precision.
            rewrapped = Money(native, USD).as_decimal()
        except (ArithmeticError, ValueError) as exc:
            raise ResearchError(
                "native_cash_precision",
                f"{description}: {exact} USD is outside native notional range",
            ) from exc
        if native != exact or rewrapped != exact:
            raise ResearchError(
                "native_cash_precision",
                f"{description}: exact notional {exact} USD, native {native} USD, cash impact magnitude {rewrapped} USD",
            )
        try:
            _native_cash(projected)
        except (ArithmeticError, ValueError) as exc:
            raise ResearchError(
                "native_cash_precision",
                f"{description}: projected cash {projected} USD is outside native balance range",
            ) from exc
    return projected


@dataclass(frozen=True)
class PortfolioConfig:
    fill_timing: FillTiming = "next_open"
    rebalance_every: int = 1
    weight_drift_threshold: Decimal = Decimal(0)
    initial_cash: Decimal = Decimal("100000.00")
    fill_missing: bool = False
    account_type: Literal["cash", "margin"] = "cash"
    margin: MarginParameters | Mapping[str, Decimal | str] | None = None
    enforce_volume: bool = False

    def __post_init__(self):
        if self.fill_timing not in ("next_open", "next_close"):
            raise ResearchError(
                "invalid_parameters", "fill_timing must be next_open or next_close"
            )
        if type(self.rebalance_every) is not int or self.rebalance_every < 1:
            raise ResearchError(
                "invalid_parameters", "rebalance_every must be a positive session count"
            )
        threshold = self.weight_drift_threshold
        if (
            not isinstance(threshold, Decimal)
            or not threshold.is_finite()
            or not 0 <= threshold <= 1
        ):
            raise ResearchError(
                "invalid_parameters",
                "weight_drift_threshold must be a Decimal in [0, 1]",
            )
        cash = self.initial_cash
        if not isinstance(cash, Decimal) or not cash.is_finite() or cash <= 0:
            raise ResearchError(
                "invalid_parameters", "initial_cash must be positive Decimal USD"
            )
        try:
            _native_cash(cash)
        except (ArithmeticError, ValueError) as exc:
            raise ResearchError(
                "invalid_parameters",
                "initial_cash must fit in Nautilus Money at cent precision",
            ) from exc
        if type(self.fill_missing) is not bool:
            raise ResearchError("invalid_parameters", "fill_missing must be a boolean")
        if type(self.enforce_volume) is not bool or (
            self.enforce_volume and self.fill_timing != "next_close"
        ):
            raise ResearchError(
                "invalid_parameters",
                "enforce_volume must be a boolean and requires next_close",
            )
        object.__setattr__(
            self, "margin", account_parameters(self.account_type, self.margin)
        )


@dataclass(frozen=True)
class FillAudit:
    instrument_id: str
    signal_date: date
    signal_ts: int
    fill_date: date
    fill_ts: int
    side: Literal["buy", "sell"]
    quantity: Decimal
    price: Decimal
    order_id: str
    trade_id: str

    @property
    def notional(self) -> Decimal:
        with localcontext(EXACT_RESEARCH_CONTEXT):
            return self.quantity * self.price


@dataclass(frozen=True)
class RebalanceAudit:
    date: date
    signal_ts: int
    targets: dict[str, Decimal]


@dataclass(frozen=True)
class PortfolioResult:
    fill_timing: FillTiming
    fill_missing: bool
    equity: dict[date, Decimal | None]
    positions: dict[str, Decimal]
    fills: tuple[FillAudit, ...]
    rebalances: tuple[RebalanceAudit, ...]
    gaps: tuple[DataGap, ...]
    total_orders: int
    total_positions: int
    windows: list[dict]
    risk_free: dict
    cash: Decimal
    account: dict
    margin_carry: tuple[MarginCarryAudit, ...]
    volume_audit: tuple[VolumeAudit, ...]
    liquidity_model: str
    impact_model: str
    input_manifest: dict

    @property
    def longest_sample(self) -> dict:
        """The longest_sample row in the unified windows report."""
        return self.windows[-1]


class _SessionEvent(Data):
    def __init__(self, day, when, *, closing):
        self.date = day
        self.when = when
        self.closing = closing

    @property
    def ts_event(self):
        return self.when

    @property
    def ts_init(self):
        return self.when


_SESSION_EVENT = DataType(_SessionEvent)


@dataclass
class _ExpectedFill:
    instrument_id: str
    signal_date: date
    signal_ts: int
    fill_date: date
    fill_ts: int
    side: OrderSide
    quantity: int
    parts: tuple[tuple[Quantity, Price], ...]
    cash_after: Decimal
    commission: Decimal = Decimal(0)
    received: int = 0


class _PortfolioStrategy(Strategy):
    def __init__(self, inputs, config, *, research_details):
        super().__init__()
        self.inputs = inputs
        self.settings = config
        self.cash = config.initial_cash
        self.shares = defaultdict(int)
        self.equity = {}
        self.carried_valuation_dates = set()
        self.gaps = []
        self.rebalances = []
        self.fills = []
        self.raw_fills = [] if research_details else None
        self.weights = {} if research_details else None
        self.orders = {}
        self.quotes = {}
        self.pending = None
        self.margin = account_parameters(config.account_type, config.margin)
        self.margin_carry = []
        self.volume_audit = []
        self._prior_margin_mark = None
        self._confirmed_margin_cash = config.initial_cash

    def on_start(self):
        self.subscribe_data(_SESSION_EVENT, client_id=_CLOCK_CLIENT)
        for asset in self.inputs.assets.values():
            self.subscribe_quote_ticks(asset.id)

    def on_quote_tick(self, tick):
        self.quotes[str(tick.instrument_id)] = tick

    def on_data(self, event):
        if event.closing == (self.settings.fill_timing == "next_close"):
            self._accrue_margin(event.date)
            self.execute(event)
        if event.closing:
            self.mark_and_signal(event)

    def _accrue_margin(self, day):
        if self.margin is None or self._prior_margin_mark is None:
            return
        previous, prices = self._prior_margin_mark
        costs = carry_costs(
            self.margin, self.cash, self.shares, prices, (day - previous).days
        )
        with localcontext(EXACT_RESEARCH_CONTEXT):
            self.cash -= costs.total
            self._confirmed_margin_cash -= costs.total
        self.margin_carry.append(MarginCarryAudit(day, costs))

    def _mark_margin(self, day, *, prices):
        if self.margin is None:
            raise ResearchError(
                "execution_audit_failed", "Expected a margin account for this valuation"
            )
        holdings = {key: qty for key, qty in self.shares.items() if qty}
        missing = holdings.keys() - prices.keys()
        if missing:
            raise ResearchError(
                "margin_mark_unavailable",
                f"{day}: missing closing marks for {', '.join(sorted(missing))}",
            )
        status = margin_status(self.margin, self.cash, holdings, prices, initial=False)
        if not status.satisfied:
            raise ResearchError(
                "margin_maintenance_breach",
                f"{day}: equity {status.equity} is below required {status.required_equity}",
            )
        self._prior_margin_mark = (day, {key: prices[key] for key in holdings})
        return status.equity

    def _margin_execution_prices(self, event):
        day = event.date
        prices = {
            key: (bar.close if event.closing else bar.open).as_decimal()
            for key, bar in self.inputs.bars[day].items()
            if bar.volume.raw > 0 or self.inputs.fixture_zero_volume
        }
        if self.settings.fill_missing:
            for key, qty in self.shares.items():
                if qty and key not in prices:
                    bar, _ = self.inputs.signal_bar(day, key, fill_missing=True)
                    if bar is not None:
                        prices[key] = bar.close.as_decimal()
        return prices

    def _holding_bar(self, day, key):
        if self.margin is not None and key not in self.inputs.members[day]:
            bar = self.inputs.bars[day].get(key)
            if bar is not None and (
                bar.volume.raw > 0 or self.inputs.fixture_zero_volume
            ):
                return bar, day
        return self.inputs.signal_bar(day, key, fill_missing=self.settings.fill_missing)

    def _mark_equity(self, day):
        equity = self.cash
        closing_prices = {}
        weights = self.weights
        marked_positions = {} if weights is not None else None
        members = self.inputs.members[day]
        for key, shares in sorted(self.shares.items()):
            if not shares:
                continue
            if key not in members and self.margin is None:
                self.gaps.append(DataGap(day, key, "valuation_inactive"))
                equity = None
                continue
            bar, source_day = self._holding_bar(day, key)
            if bar is None:
                self.gaps.append(DataGap(day, key, "valuation_price"))
                equity = None
                continue
            if source_day != day:
                self.gaps.append(DataGap(day, key, "valuation_price", source_day))
                self.carried_valuation_dates.add(day)
            close = bar.close.as_decimal()
            closing_prices[key] = close
            if equity is not None:
                value = shares * close
                equity += value
                if marked_positions is not None:
                    marked_positions[key] = value

        if self.margin is not None:
            equity = self._mark_margin(day, prices=closing_prices)

        # A cash balance alone is not a market observation. A carried holding
        # mark can still be used by the strategy and is excluded from coverage.
        if (
            not (self.margin is not None and closing_prices)
            and day not in self.carried_valuation_dates
            and not any(
                self.inputs.signal_bar(day, key)[0] is not None
                for key in self.inputs.bars[day]
            )
        ):
            equity = None

        if weights is not None and marked_positions is not None:
            with localcontext(RESEARCH_CONTEXT):
                weights[day] = (
                    None
                    if equity is None or not equity
                    else {
                        key: value / equity for key, value in marked_positions.items()
                    }
                )
        return equity

    def mark_and_signal(self, event):
        day = event.date
        try:
            with localcontext(EXACT_RESEARCH_CONTEXT):
                equity = self._mark_equity(day)
        except ArithmeticError as exc:
            raise ResearchError(
                "valuation_precision",
                f"Portfolio equity for {day} exceeds exact Decimal range",
            ) from exc
        due = len(self.equity) % self.settings.rebalance_every == 0
        self.equity[day] = equity
        if not due:
            return
        targets, gaps = self.inputs.resolve_targets(
            day, fill_missing=self.settings.fill_missing, equity=equity
        )
        self.gaps.extend(gaps)
        # A repeating equal weight is rounded only for the public Decimal audit.
        with localcontext(RESEARCH_CONTEXT, prec=28, rounding=ROUND_DOWN):
            audit_targets = {
                key: Decimal(weight.numerator) / Decimal(weight.denominator)
                if isinstance(weight, Fraction)
                else weight
                for key, weight in targets.items()
            }
        self.rebalances.append(RebalanceAudit(day, event.ts_event, audit_targets))
        if equity is None:
            return

        exact_equity = Fraction(equity)
        drift_limit = exact_equity * Fraction(self.settings.weight_drift_threshold)
        changes = {}
        held = {key for key, shares in self.shares.items() if shares}
        for key in sorted(set(targets) | held):
            bar, _ = self._holding_bar(day, key)
            if bar is None:
                continue
            price = Fraction(bar.close.as_decimal())
            current = self.shares[key]
            target_value = exact_equity * Fraction(targets.get(key, 0))
            if abs(current * price - target_value) <= drift_limit:
                continue
            require_cash_model(key)
            quantity = whole_units(target_value, price) - current
            if quantity:
                changes[key] = quantity
        self.pending = (day, event.ts_event, changes)

    def execute(self, event):
        if self.pending is None:
            return
        signal_day, signal_ts, changes = self.pending
        self.pending = None
        day = event.date
        prices = self._margin_execution_prices(event) if self.margin is not None else {}

        # An apparent reversal can become a pure reduction after membership
        # or volume limits. Classify only the executable leg for margin checks.
        orders = []
        for key, change in changes.items():
            requested = abs(change)
            size = requested
            if key not in self.inputs.members[day]:
                held = self.shares[key]
                size = (
                    min(abs(held), requested)
                    if self.margin is not None and held * change < 0
                    else 0
                )
                if size < requested:
                    self.gaps.append(DataGap(day, key, "execution_inactive"))
                if not size:
                    continue
            bar = self.inputs.bars[day].get(key)
            volume_limit = size
            if self.settings.enforce_volume and bar is not None:
                volume_limit = clip_volume(size, int(bar.volume.as_decimal()))
            orders.append((key, change, size, volume_limit))

        def execution_order(order):
            key, change, _, volume_limit = order
            held = self.shares[key]
            reduces = (
                self.margin is not None
                and held * change < 0
                and volume_limit <= abs(held)
            )
            return (not reduces, change > 0, key)

        for key, change, size, volume_limit in sorted(orders, key=execution_order):
            side = OrderSide.BUY if change > 0 else OrderSide.SELL
            filled = (
                self._execute_order(
                    key, side, volume_limit, prices, event, signal_day, signal_ts
                )
                if volume_limit
                else 0
            )
            if volume_limit < size:
                self.volume_audit.append(
                    VolumeAudit(
                        day, key, abs(change), filled, volume_limit=volume_limit
                    )
                )
                self.gaps.append(DataGap(day, key, "insufficient_volume"))

    def _execute_order(self, key, side, size, prices, event, signal_day, signal_ts):
        day = event.date
        quote = self.quotes.get(key)
        if quote is None or quote.ts_event != event.ts_event:
            kind = (
                "execution_zero_volume"
                if key in self.inputs.bars[day]
                else "execution_price"
            )
            self.gaps.append(DataGap(day, key, kind))
            return 0
        instrument = self.inputs.assets[key]
        is_buy = side == OrderSide.BUY
        price = quote.ask_price if is_buy else quote.bid_price
        fixture_execution = (
            self.inputs.fixture_zero_volume and quote.bid_size == _FIXTURE_SIZE
        )
        if self.margin is None and is_buy:
            first_price = Fraction(price.as_decimal())
            cash = Fraction(self.cash)
            affordable = cash // first_price
            if fixture_execution and affordable:
                next_price = first_price + Fraction(
                    instrument.price_increment.as_decimal()
                )
                affordable = 1 + (cash - first_price) // next_price
            if affordable < size:
                self.gaps.append(DataGap(day, key, "execution_cash"))
                size = affordable
        if not size:
            return 0
        if size > _MAX_SHARES:
            raise ResearchError(
                "invalid_parameters", "Order size exceeds Nautilus Quantity range"
            )
        quantity = Quantity.from_int(size)
        parts = _execution_parts(instrument, price, quantity, side, fixture_execution)
        cash_after = self.cash
        for part_quantity, part_price in parts:
            cash_after = _cash_after_order(
                instrument, part_quantity, part_price, side, cash_after, day
            )
        if self.margin is not None:
            reason = self._margin_rejection(
                key, size if is_buy else -size, cash_after, prices
            )
            if reason is not None:
                self.gaps.append(DataGap(day, key, reason))
                return 0
        plan = _ExpectedFill(
            key,
            signal_day,
            signal_ts,
            day,
            event.ts_event,
            side,
            size,
            parts,
            cash_after,
        )
        self._submit_fill(
            plan, quantity, TimeInForce.GTC if fixture_execution else None
        )
        return size

    def _margin_rejection(self, key, change, cash_after, prices):
        if self.margin is None:
            raise ResearchError(
                "execution_audit_failed", "Expected a margin account for this order"
            )
        holdings = {instrument: qty for instrument, qty in self.shares.items() if qty}
        before = holdings.get(key, 0)
        after = before + change
        projected = holdings.copy()
        if after:
            projected[key] = after
        else:
            projected.pop(key, None)
        if projected.keys() - prices.keys():
            return "margin_mark_unavailable"
        initial = margin_status(
            self.margin, cash_after, projected, prices, initial=True
        )
        if initial.satisfied:
            return None
        if before * change >= 0 or abs(change) > abs(before):
            return initial.reason
        maintenance = margin_status(
            self.margin, cash_after, projected, prices, initial=False
        )
        if maintenance.satisfied:
            return None
        if holdings.keys() - prices.keys():
            return "margin_mark_unavailable"
        current = margin_status(self.margin, self.cash, holdings, prices, initial=False)
        # Multiple reductions can repair a deficit in the same session.
        # Every intermediate reduction must improve it; the close still checks maintenance.
        with localcontext(EXACT_RESEARCH_CONTEXT):
            if (
                maintenance.required_equity - maintenance.equity
                < current.required_equity - current.equity
            ):
                return None
        return initial.reason

    def _submit_fill(self, plan, quantity, time_in_force=None):
        if time_in_force is None:
            time_in_force = (
                TimeInForce.IOC if self.settings.enforce_volume else TimeInForce.FOK
            )
        order = self.order_factory.market(
            self.inputs.assets[plan.instrument_id].id,
            plan.side,
            quantity,
            time_in_force=time_in_force,
        )
        self.orders[order.client_order_id] = plan
        self.submit_order(order)
        if plan.received != len(plan.parts):
            raise ResearchError(
                "execution_audit_failed",
                f"Expected an immediate full fill of {plan.instrument_id} at {plan.fill_date}",
            )
        return order.client_order_id

    def on_order_filled(self, event):
        plan = self.orders.get(event.client_order_id)
        if (
            plan is None
            or plan.received >= len(plan.parts)
            or str(event.instrument_id) != plan.instrument_id
            or not plan.signal_ts < plan.fill_ts == event.ts_event
            or plan.side != event.order_side
            or (event.last_qty, event.last_px) != plan.parts[plan.received]
            or event.commission.as_decimal() != plan.commission
        ):
            raise ResearchError(
                "execution_audit_failed",
                "Unexpected time, size, price or fee for portfolio fill",
            )
        if self.raw_fills is not None:
            self.raw_fills.append(event)
        if self.margin is not None:
            with localcontext(EXACT_RESEARCH_CONTEXT):
                notional = event.last_qty.as_decimal() * event.last_px.as_decimal()
                self._confirmed_margin_cash += (
                    -notional if event.order_side == OrderSide.BUY else notional
                )
                self._confirmed_margin_cash -= event.commission.as_decimal()
        plan.received += 1
        if plan.received != len(plan.parts):
            return
        change = plan.quantity if plan.side == OrderSide.BUY else -plan.quantity
        self.shares[plan.instrument_id] += change
        self.cash = plan.cash_after
        if self.margin is None and (
            self.cash < 0 or self.shares[plan.instrument_id] < 0
        ):
            raise ResearchError(
                "execution_audit_failed",
                "Portfolio incurred borrowing or a short position",
            )
        if self.margin is not None and self.cash != self._confirmed_margin_cash:
            raise ResearchError(
                "execution_audit_failed", "Margin ledger cash and native fills disagree"
            )
        if self.raw_fills is None:
            self.fills.append(
                FillAudit(
                    plan.instrument_id,
                    plan.signal_date,
                    plan.signal_ts,
                    plan.fill_date,
                    event.ts_event,
                    "buy" if change > 0 else "sell",
                    event.last_qty.as_decimal(),
                    event.last_px.as_decimal(),
                    str(event.client_order_id),
                    str(event.trade_id),
                )
            )


def _execution_parts(instrument, price, quantity, side, fixture_execution):
    if not fixture_execution or quantity == _FIXTURE_SIZE:
        return ((quantity, price),)
    # The pinned L1 engine exhausts the one-share quote, then continues a
    # market order one tick away. Require that exact pattern for fixture fills.
    try:
        with localcontext(EXACT_RESEARCH_CONTEXT):
            initial = price.as_decimal()
            tick = instrument.price_increment.as_decimal()
            continuation = initial + tick if side == OrderSide.BUY else initial - tick
            if continuation <= 0:
                raise ValueError("fixture continuation price must be positive")
            next_price = Price.from_decimal(continuation)
            if next_price.as_decimal() != continuation:
                raise ValueError("fixture continuation is outside native price range")
    except (ArithmeticError, ValueError) as exc:
        raise ResearchError("fixture_price", f"{instrument.id}: {exc}") from exc
    return (
        (_FIXTURE_SIZE, price),
        (Quantity.from_int(int(quantity.as_decimal()) - 1), next_price),
    )


def _simulate(
    inputs,
    config,
    *,
    research_details=False,
    strategy=None,
    execution_prices=None,
    fee_model=None,
    quote_nonmembers=False,
):
    using_margin = config.account_type == "margin"
    if config.enforce_volume and inputs.fixture_zero_volume:
        raise ResearchError(
            "invalid_parameters", "Volume enforcement requires real bar volume"
        )
    # The finance margin checks use the caller's rules, signed market values,
    # settled equity cash flows and carry. Nautilus supplies execution events
    # and signed positions. Its collateral balance is not the equity cash ledger.
    engine = BacktestEngine(
        BacktestEngineConfig(
            logging=LoggingConfig(bypass_logging=True),
            risk_engine=RiskEngineConfig(bypass=using_margin),
        )
    )
    if strategy is None:
        strategy = _PortfolioStrategy(inputs, config, research_details=research_details)
    if fee_model is None:
        fee_model = PerContractFeeModel(Money.from_decimal(Decimal(0), USD))
    venue = next(iter(inputs.assets.values())).id.venue
    try:
        engine.add_venue(
            venue=venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.MARGIN if using_margin else AccountType.CASH,
            base_currency=USD,
            starting_balances=[_native_cash(config.initial_cash)],
            fee_model=fee_model,
            frozen_account=using_margin,
            bar_execution=False,
            trade_execution=False,
            use_message_queue=False,
        )
        for instrument in inputs.assets.values():
            engine.add_instrument(instrument)
        bars_by_asset = defaultdict(list)
        quotes_by_asset = defaultdict(list)
        clocks = []
        for day, close in inputs.closes.items():
            opening = inputs.opens[day]
            execution_at_close = config.fill_timing == "next_close"
            for key, bar in sorted(inputs.bars[day].items()):
                bars_by_asset[key].append(bar)
                if (
                    using_margin or quote_nonmembers or key in inputs.members[day]
                ) and (
                    bar.volume.raw > 0
                    or inputs.fixture_zero_volume
                    or (config.enforce_volume and quote_nonmembers)
                ):
                    when = close if execution_at_close else opening
                    price = bar.close if execution_at_close else bar.open
                    bid, ask = (
                        execution_prices(price)
                        if execution_prices is not None
                        else (price, price)
                    )
                    if bar.volume.raw == 0:
                        # Configured sleeves can use the mark to cross internally.
                        # The volume planner permits no external order on this quote.
                        size = _FIXTURE_SIZE
                    elif config.enforce_volume:
                        size = Quantity.from_int(
                            min(int(bar.volume.as_decimal()), _MAX_SHARES)
                        )
                    else:
                        size = _QUOTE_SIZE
                    quotes_by_asset[key].append(
                        QuoteTick(
                            inputs.assets[key].id,
                            bid,
                            ask,
                            size,
                            size,
                            when,
                            when,
                        )
                    )
            if not execution_at_close:
                clocks.append(
                    CustomData(
                        _SESSION_EVENT, _SessionEvent(day, opening, closing=False)
                    )
                )
            clocks.append(
                CustomData(_SESSION_EVENT, _SessionEvent(day, close, closing=True))
            )

        # Stable time sorting puts both real bars and all executable quotes before the session marker.
        for stream in (*bars_by_asset.values(), *quotes_by_asset.values()):
            engine.add_data(stream, sort=False)
        engine.add_data(clocks, client_id=_CLOCK_CLIENT, sort=False)
        engine.sort_data()
        engine.add_strategy(strategy)
        engine.run()
        result = engine.get_result()
        native_orders = {
            order.client_order_id: order.filled_qty.as_decimal()
            for order in engine.cache.orders()
        }
        audited_orders = {key: plan.quantity for key, plan in strategy.orders.items()}
        open_positions = engine.cache.positions_open()
        positions = {
            str(position.instrument_id): position.quantity.as_decimal()
            * (1 if position.is_long else -1)
            for position in open_positions
            if using_margin or position.is_long
        }
        if using_margin:
            verified_cash = strategy._confirmed_margin_cash
        else:
            account = engine.cache.account_for_venue(venue)
            verified_cash = account.balance_total(USD).as_decimal()
        held = {key: shares for key, shares in strategy.shares.items() if shares}
        fill_count = (
            len(strategy.fills) if strategy.raw_fills is None else len(strategy.orders)
        )
        if (
            set(inputs.closes) != strategy.equity.keys()
            or native_orders != audited_orders
            or result.total_orders != fill_count
            or positions != held
            or len(positions) != len(open_positions)
            or verified_cash != strategy.cash
        ):
            raise ResearchError(
                "execution_audit_failed",
                "Engine orders, positions, cash or session marks disagree",
            )
        return strategy, positions, result.total_orders, result.total_positions
    finally:
        engine.dispose()


def _performance(equity, closes, fills, rf, *, carried_valuation_dates):
    observed = {
        day: value
        for day, value in equity.items()
        if value is not None and value > 0 and day not in carried_valuation_dates
    }
    aligned_rf = daily_risk_free(closes, rf) if rf is not None else None
    risk_free = (
        {"source": rf.source, "basis": rf.basis}
        if rf is not None
        else {"source": "rf=0", "basis": "daily"}
    )
    turnover = dict.fromkeys(closes, Decimal(0))
    with localcontext(RESEARCH_CONTEXT):
        for fill in fills:
            signal_equity = equity[fill.signal_date]
            if signal_equity is not None and signal_equity > 0:
                turnover[fill.fill_date] += fill.notional / signal_equity
        windows = coverage_windows(
            observed,
            next(reversed(closes)),
            rf=aligned_rf,
            rf_source=rf.source if rf is not None else None,
            turnover=turnover,
            longest_through_end=True,
        )
    return windows, risk_free


def rate_binding(rf: RiskFreeSeries) -> FrozenSeries:
    return FrozenSeries(
        "risk_free",
        "RF",
        "rate",
        rf.source,
        1,
        tuple(
            RatePoint(row.observation_date, row.available_ts, None, row.rate)
            for row in rf.rates
        ),
        price_basis=rf.basis,
        corporate_actions="none",
    )


def run_portfolio_backtest(
    *,
    assets: Sequence[PortfolioAsset],
    universe: Sequence[UniverseSnapshot],
    start: date,
    end: date,
    config: PortfolioConfig = PortfolioConfig(),
    targets: Sequence[TargetWeights] | None = None,
    factors: Sequence[FactorValue] | None = None,
    top_n: int | None = None,
    rf: RiskFreeSeries | None = None,
) -> PortfolioResult:
    """Run a cash or explicitly configured margin portfolio from weights or ranked factors."""
    result, _, _, _ = _run_portfolio_backtest(
        assets=assets,
        universe=universe,
        start=start,
        end=end,
        config=config,
        targets=targets,
        factors=factors,
        top_n=top_n,
        rf=rf,
    )
    return result


def _run_portfolio_backtest(
    *,
    assets,
    universe,
    start,
    end,
    config,
    targets=None,
    factors=None,
    top_n=None,
    rf=None,
    target_fn: TargetFunction | None = None,
    research_details=False,
    fixture_zero_volume=False,
    session: ReplaySession | None = None,
):
    # The engine invokes Python callbacks synchronously and also converts native
    # fixed-point objects through Decimal on this thread.
    with localcontext(RESEARCH_CONTEXT):
        assets = tuple(assets)
        inputs = prepare_portfolio(
            assets,
            start=start,
            end=end,
            universe=universe,
            target_weights=targets,
            factors=factors,
            top_n=top_n,
            target_fn=target_fn,
            min_assets=1 if research_details else 2,
            fixture_zero_volume=fixture_zero_volume,
            signed_weights=config.account_type == "margin",
        )
        if session is None:
            # Native injections enter the same immutable ledger after the
            # instrument, tick, lot and exact close-time checks above.
            session = native_session(
                inputs, assets, start, end, rate_binding(rf) if rf is not None else None
            )
        strategy, positions, orders, total_positions = _simulate(
            inputs, config, research_details=research_details
        )
        logical_fills = ()
        if strategy.raw_fills is not None:
            signals = {
                str(order_id): FillSignal(
                    plan.signal_date, plan.signal_ts, plan.fill_date
                )
                for order_id, plan in strategy.orders.items()
            }
            logical_fills = audit_logical_fills(strategy.raw_fills, signals)
            if len(logical_fills) != orders:
                raise ResearchError(
                    "execution_audit_failed",
                    "Expected one logical fill per portfolio order",
                )
        windows, risk_free = _performance(
            strategy.equity,
            inputs.closes,
            logical_fills if research_details else strategy.fills,
            rf,
            carried_valuation_dates=strategy.carried_valuation_dates,
        )
        result = PortfolioResult(
            config.fill_timing,
            config.fill_missing,
            strategy.equity,
            positions,
            tuple(strategy.fills),
            tuple(strategy.rebalances),
            tuple(strategy.gaps),
            orders,
            total_positions,
            windows,
            risk_free,
            strategy.cash,
            account_metadata(config.account_type, strategy.margin),
            tuple(strategy.margin_carry),
            tuple(strategy.volume_audit),
            "bar_volume"
            if config.enforce_volume
            else "fixture_one_share"
            if fixture_zero_volume
            else "unlimited",
            "none",
            session.manifest,
        )
        return result, strategy.weights, logical_fills, strategy.cash
