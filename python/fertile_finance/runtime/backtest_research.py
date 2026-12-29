"""Single-asset daily SMA research on the source-built Nautilus backtest engine."""

from collections import Counter, deque
from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR, localcontext
from itertools import pairwise

from nautilus_trader.backtest.engine import BacktestEngine
from nautilus_trader.backtest.models import FixedFeeModel
from nautilus_trader.config import BacktestEngineConfig, LoggingConfig
from nautilus_trader.model.currencies import USD
from nautilus_trader.model.data import Bar, QuoteTick
from nautilus_trader.model.enums import AccountType, OmsType, OrderSide, TimeInForce
from nautilus_trader.model.objects import Money, Price, Quantity
from nautilus_trader.trading.strategy import Strategy

from .backtest_sample import timestamp
from .backtest_review import (
    blocked_order,
    decimal_text,
    decision_snapshot,
    review_payload,
)
from ..core.epoch import require_bar_timestamps, unix_nanos
from ..core.research_decimal import EXACT_RESEARCH_CONTEXT, RESEARCH_CONTEXT
from ..data_layer.research_catalog import CENT, ResearchError, iso_date
from ..data_layer.replay_session import research_interval
from ..domain.research_windows import (
    coverage_windows as daily_coverage_windows,
    metrics,
)
from ..domain.strategy_evaluation import (
    ClosedBar,
    Decision,
    SMA_STRATEGY,
    SmaCrossoverPlan,
    open_evaluator,
)


STRATEGY = SMA_STRATEGY
STARTING_CASH = Decimal("100000.00")
COMMISSION = Decimal("1.00")
SLIPPAGE_BPS = 5
RF = Decimal(0)


def coverage_windows(equity, end):
    """Compatibility entry point for callers expecting the three fixed windows."""
    return daily_coverage_windows(equity, end)[:3]


def design_price(close, side):
    slip = (close * SLIPPAGE_BPS / 10_000).quantize(CENT, rounding=ROUND_CEILING)
    if side == OrderSide.BUY:
        return (close + slip).quantize(CENT, rounding=ROUND_CEILING)
    return max(CENT, (close - slip).quantize(CENT, rounding=ROUND_FLOOR))


@dataclass
class ExpectedFill:
    decision: Decision
    session: int
    size: int
    px: Decimal
    volume: int
    side: OrderSide
    filled: int = 0


class DailySma(Strategy):
    def __init__(self, instrument, bars, days, plan, backend):
        super().__init__()
        self.instrument = instrument
        by_close = {bar.ts_event: bar for bar in bars}

        def closed(when):
            if when > self.clock.timestamp_ns():
                raise ResearchError("future_bar", "Unclosed execution bar")
            return by_close[when]

        self.closed = closed
        self.days = days
        self.evaluator = open_evaluator(
            plan, backend=backend, capture_observations=True
        )
        self.shares = plan.shares
        self.bar_type = bars[0].bar_type
        self.intent = None
        self.shares_held = 0
        self.cash = STARTING_CASH
        self.equity = {}
        self.traded_notional = {}
        self.orders = {}
        self.fill_ids = set()
        self.recent_fills = deque(maxlen=20)
        self.recent_blocked = deque(maxlen=20)
        self.review_fills = []
        self.review_blocked = []
        self.audit = Counter()

    def on_start(self):
        self.subscribe_quote_ticks(self.instrument)
        self.subscribe_bars(self.bar_type)

    def block(self, signal, session, size, volume, reason, *, cash_shortfall=None):
        self.audit[reason] += 1
        self.recent_blocked.append(
            {
                "signal_session": str(self.days[signal]),
                "execution_session": str(self.days[session]),
                "bar_volume": str(volume),
                "requested_shares": self.shares,
                "reason": reason,
            }
        )
        self.review_blocked.append(
            blocked_order(
                instrument_id=str(self.instrument),
                signal_session=self.days[signal],
                execution_session=self.days[session],
                reason=reason,
                status="blocked",
                requested_quantity=size,
                filled_quantity=0,
                available_volume=volume,
                cash_shortfall=cash_shortfall,
            )
        )

    def on_quote_tick(self, tick):
        if self.intent is None:
            return
        decision = self.intent
        self.intent = None
        quantity = int(decision.target_shares) - self.shares_held
        if not quantity:
            return
        side = OrderSide.BUY if quantity > 0 else OrderSide.SELL
        size = abs(quantity)
        bar = self.closed(tick.ts_event)
        volume = int(bar.volume.as_decimal())
        if size > volume:
            self.block(
                decision.ts_event, tick.ts_event, size, volume, "insufficient_volume"
            )
            return
        px = (tick.ask_price if side == OrderSide.BUY else tick.bid_price).as_decimal()
        with localcontext(EXACT_RESEARCH_CONTEXT, prec=80):
            # quantity is signed: a sale can cost more than its proceeds.
            shortfall = px * quantity + COMMISSION - self.cash
        if shortfall > 0:
            self.block(
                decision.ts_event,
                tick.ts_event,
                size,
                volume,
                "insufficient_cash",
                cash_shortfall=shortfall,
            )
            return
        order = self.order_factory.market(
            self.instrument,
            side,
            Quantity.from_int(size),
            time_in_force=TimeInForce.FOK,
        )
        self.orders[order.client_order_id] = ExpectedFill(
            decision, tick.ts_event, size, px, volume, side
        )
        self.submit_order(order)

    def on_bar(self, bar):
        if self.intent is not None:
            # No quote is published for a zero-volume day. Keep the bar for the
            # signal/equity and explicitly account for the blocked order intent.
            decision = self.intent
            if bar.volume.as_decimal() != 0:
                raise ResearchError(
                    "execution_audit_failed", "Missing simulated closing quote"
                )
            size = abs(int(decision.target_shares) - self.shares_held)
            if size:
                self.block(decision.ts_event, bar.ts_event, size, 0, "zero_volume")
            self.intent = None
        close = bar.close.as_decimal()
        if bar.volume.as_decimal() == 0:
            self.audit["zero_volume_bars"] += 1
        instrument_id = str(bar.bar_type.instrument_id)
        decision = self.evaluator.evaluate(
            ClosedBar(instrument_id, bar.ts_event, close)
        )
        if decision is not None:
            if (
                decision.instrument_id != instrument_id
                or decision.ts_event != bar.ts_event
                or not isinstance(decision.target_shares, Decimal)
                or not decision.target_shares.is_finite()
                or decision.target_shares not in (0, self.shares)
            ):
                raise ResearchError(
                    "execution_audit_failed",
                    "Invalid target from the strategy evaluator",
                )
            day = self.days[bar.ts_event]
            with localcontext(EXACT_RESEARCH_CONTEXT, prec=80):
                self.equity[day] = self.cash + self.shares_held * close
            self.intent = decision

    def record_pending_intent(self):
        if self.intent is None:
            return
        decision, self.intent = self.intent, None
        size = abs(int(decision.target_shares) - self.shares_held)
        if size:
            self.review_blocked.append(
                blocked_order(
                    instrument_id=str(self.instrument),
                    signal_session=self.days[decision.ts_event],
                    execution_session=None,
                    reason="run_ended",
                    status="blocked",
                    requested_quantity=size,
                    filled_quantity=0,
                )
            )

    def on_order_filled(self, event):
        plan = self.orders[event.client_order_id]
        key = (event.client_order_id, event.trade_id)
        quantity = event.last_qty.as_decimal()
        price = event.last_px.as_decimal()
        fee = event.commission.as_decimal()
        signal = plan.decision.ts_event
        # FOK over a single quoted level implies exactly one complete fill.
        if (
            key in self.fill_ids
            or plan.filled
            or signal >= plan.session
            or event.ts_event != plan.session
            or not 0 < quantity == plan.size <= plan.volume
            or price != plan.px
            or event.order_side != plan.side
            or fee != COMMISSION
        ):
            raise ResearchError(
                "execution_audit_failed",
                "Duplicate, early, oversize or mispriced engine fill",
            )
        self.fill_ids.add(key)
        plan.filled = int(quantity)
        change = plan.filled if plan.side == OrderSide.BUY else -plan.filled
        self.shares_held += change
        with localcontext(EXACT_RESEARCH_CONTEXT, prec=80):
            self.traded_notional[self.days[event.ts_event]] = quantity * price
            self.cash -= change * price + fee
        if self.cash < 0 or self.shares_held not in (0, self.shares):
            raise ResearchError(
                "execution_audit_failed", "Simulated position or cash is inconsistent"
            )
        recent = {
            "order_id": str(event.client_order_id),
            "signal_session": str(self.days[signal]),
            "execution_session": str(self.days[event.ts_event]),
            "executed_at": timestamp(event.ts_event),
            "side": "buy" if change > 0 else "sell",
            "shares": int(quantity),
            "price": format(price, ".2f"),
            "commission": format(fee, ".2f"),
        }
        self.recent_fills.append(recent)
        close = self.closed(event.ts_event).close.as_decimal()
        with localcontext(EXACT_RESEARCH_CONTEXT, prec=80):
            slippage = quantity * abs(price - close)
        indicators = {
            key: value
            for key, value in (
                ("fast_sma", plan.decision.fast_sma),
                ("slow_sma", plan.decision.slow_sma),
            )
            if value is not None
        }
        self.review_fills.append(
            {
                "instrument_id": str(self.instrument),
                "order_id": recent["order_id"],
                "execution_session": recent["execution_session"],
                "executed_at": recent["executed_at"],
                "side": recent["side"],
                "quantity": decimal_text(quantity),
                "price": recent["price"],
                "commission": recent["commission"],
                "slippage_cost": decimal_text(slippage),
                "decision": decision_snapshot(
                    signal_session=self.days[signal],
                    signal_ts=signal,
                    signal_close=self.closed(signal).close.as_decimal(),
                    close_price=close,
                    execution_price=price,
                    commission=fee,
                    slippage_cost=slippage,
                    target_quantity=plan.decision.target_shares,
                    requested_quantity=plan.size,
                    filled_quantity=quantity,
                    indicators=indicators,
                ),
            }
        )


def simulate(instrument, bars, days, fast, slow, shares, *, backend=None):
    require_bar_timestamps(bars)
    plan = SmaCrossoverPlan(str(instrument.id), fast, slow, shares)
    strategy = DailySma(instrument.id, bars, days, plan, backend)
    engine = BacktestEngine(
        BacktestEngineConfig(logging=LoggingConfig(bypass_logging=True))
    )
    try:
        engine.add_venue(
            venue=instrument.id.venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            starting_balances=[Money(STARTING_CASH, USD)],
            base_currency=USD,
            fee_model=FixedFeeModel(Money(COMMISSION, USD)),
            bar_execution=False,
            trade_execution=False,
            liquidity_consumption=True,
        )
        engine.add_instrument(instrument)
        feed = []
        for bar in bars:
            time = bar.ts_event
            volume = int(bar.volume.as_decimal())
            close = bar.close.as_decimal()
            if volume:
                size = Quantity.from_int(min(1000, volume))
                feed.append(
                    QuoteTick(
                        instrument.id,
                        Price.from_str(str(design_price(close, OrderSide.SELL))),
                        Price.from_str(str(design_price(close, OrderSide.BUY))),
                        size,
                        size,
                        time,
                        time,
                    )
                )
            # Process the executable closing quote before evaluating this bar's signal.
            feed.append(
                Bar(
                    bar.bar_type,
                    bar.open,
                    bar.high,
                    bar.low,
                    bar.close,
                    bar.volume,
                    time,
                    unix_nanos(time + 1),
                )
            )
        engine.add_data(feed)
        engine.add_strategy(strategy)
        engine.run()
        result = engine.get_result()
        native_orders = {
            order.client_order_id: order.filled_qty.as_decimal()
            for order in engine.cache.orders()
        }
        audited_orders = {
            key: Decimal(plan.size) for key, plan in strategy.orders.items()
        }
        if (
            len(strategy.orders) != result.total_orders
            or native_orders != audited_orders
            or any(plan.filled != plan.size for plan in strategy.orders.values())
        ):
            raise ResearchError(
                "execution_audit_failed",
                "An engine order did not produce exactly its audited fill",
            )
        strategy.record_pending_intent()
        return result, strategy
    finally:
        engine.dispose()


def run_research(root, request, *, backend=None):
    with localcontext(RESEARCH_CONTEXT):
        return _run_research(root, request, backend=backend)


def _run_research(root, request, *, backend=None):
    def request_day(value):
        try:
            instant = datetime.fromisoformat(value)
            if (
                offset := instant.utcoffset()
            ) is not None and offset.total_seconds() == 0:
                day = instant.date()
                if instant == datetime.combine(day, datetime.min.time(), timezone.utc):
                    return iso_date(day.isoformat())
        except (TypeError, ValueError):
            pass
        raise ResearchError("invalid_date", "Research dates must be UTC midnight")

    if request.get("strategy") != STRATEGY:
        raise ResearchError("invalid_parameters", "Unsupported research strategy")
    start, end = (request_day(request[key]) for key in ("start", "end"))
    params = request["params"]
    fast, slow, shares = (
        params.get(key) for key in ("fast_period", "slow_period", "shares")
    )
    if any(type(value) is not int for value in (fast, slow, shares)) or not (
        2 <= fast < slow <= 250 and 1 <= shares <= 1000 and start < end
    ):
        raise ResearchError(
            "invalid_parameters", "Require 2 <= fast < slow <= 250 and 1..1000 shares"
        )
    metadata, instrument, bars, days, manifest = research_interval(
        root,
        request["instrument"],
        start,
        end,
        binding=request.get("catalog_binding"),
        warmup=slow,
    )
    if len(bars) < slow + 1:
        raise ResearchError(
            "insufficient_history",
            f"Require at least {slow + 1} consecutive XNYS sessions",
        )
    result, strategy = simulate(
        instrument, bars, days, fast, slow, shares, backend=backend
    )
    ending_equity = strategy.equity[days[bars[-1].ts_event]]
    actual_start, actual_end = days[bars[0].ts_event], days[bars[-1].ts_event]
    turnover = {
        day: strategy.traded_notional[day] / strategy.equity[prior]
        if day in strategy.traded_notional
        else Decimal(0)
        for prior, day in pairwise(sorted(strategy.equity))
    }
    report = {
        "dataset": metadata,
        "input_manifest": manifest,
        "requested_start": str(start),
        "requested_end": str(end),
        "actual_start": str(actual_start),
        "actual_end": str(actual_end),
        "observations": len(bars),
        "warmup_sessions": slow,
        "performance_start": str(min(strategy.equity)),
        "initial_equity": format(STARTING_CASH, ".2f"),
        "ending_equity": format(ending_equity, ".2f"),
        "commission_per_order": format(COMMISSION, ".2f"),
        "slippage_bps": SLIPPAGE_BPS,
        "risk_free_rate": str(RF),
        "execution": "signal_at_close_next_session_close",
        "metrics": metrics(strategy.equity),
        "windows": daily_coverage_windows(
            {day: value for day, value in strategy.equity.items() if value > 0},
            actual_end,
            turnover=turnover,
            longest_through_end=True,
        ),
        "audit": {
            "fills": len(strategy.fill_ids),
            "zero_volume_bars": strategy.audit["zero_volume_bars"],
            "blocked_zero_volume": strategy.audit["zero_volume"],
            "blocked_insufficient_volume": strategy.audit["insufficient_volume"],
            "blocked_insufficient_cash": strategy.audit["insufficient_cash"],
            "recent_fills": list(strategy.recent_fills),
            "recent_blocked": list(strategy.recent_blocked),
        },
    }
    return {
        "run_id": result.run_id,
        "strategy": STRATEGY,
        "instrument": request["instrument"],
        "start": timestamp(bars[0].ts_event),
        "end": timestamp(bars[-1].ts_event),
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "pnl": format(ending_equity - STARTING_CASH, ".2f"),
        "currency": "USD",
        "total_orders": result.total_orders,
        "total_positions": result.total_positions,
        "research": report,
        "review": review_payload(
            account_kind="cash",
            price_basis=metadata["price_basis"],
            equity=dict.fromkeys(days.values()) | strategy.equity,
            fills=strategy.review_fills,
            blocked=strategy.review_blocked,
            bars_allowed=metadata.get("review_bars_allowed") is True,
            instrument_bars=((request["instrument"], bars),),
            days=days,
        ),
    }
