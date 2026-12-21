"""Synthetic high-precision, multi-instrument acceptance and replay load fixture."""

from dataclasses import asdict
from decimal import Decimal
import json
from pathlib import Path
import sys
import time

from nautilus_trader.backtest.engine import BacktestEngine
from nautilus_trader.backtest.models import FixedFeeModel, FillModel
from nautilus_trader.config import BacktestEngineConfig, LoggingConfig
from nautilus_trader.model.currencies import USD
from nautilus_trader.model.data import QuoteTick
from nautilus_trader.model.enums import AccountType, OmsType, OrderSide
from nautilus_trader.model.events import OrderFilled
from nautilus_trader.model.objects import Money, Price, Quantity
from nautilus_trader.model.position import Position
from nautilus_trader.test_kit.providers import TestInstrumentProvider
from nautilus_trader.trading.strategy import Strategy

sys.path.insert(0, str(Path(__file__).resolve().parent))
from nautilus_inputs import require

# The sample option was active throughout this synthetic session.
START = 1_638_370_800_000_000_000
STEP = 1_000_000_000
ALPHA = TestInstrumentProvider.equity("ALPHA")
BETA = TestInstrumentProvider.equity("BETA")
OPTION = TestInstrumentProvider.aapl_option()
SEED = 137
EXCLUDED = ("machine_id", "instance_id", "run_id", "run_started", "run_finished")


def money(value):
    return format(value.as_decimal(), ".2f")


def tick(instrument, index, bid, ask, size=20):
    ts = START + index * STEP
    return QuoteTick(
        instrument.id,
        Price.from_str(bid),
        Price.from_str(ask),
        Quantity.from_int(size),
        Quantity.from_int(size),
        ts,
        ts,
    )


def engine_for(instruments):
    engine = BacktestEngine(
        config=BacktestEngineConfig(
            logging=LoggingConfig(bypass_logging=True), run_analysis=True
        )
    )
    for venue in sorted({i.id.venue for i in instruments}, key=str):
        engine.add_venue(
            venue=venue,
            oms_type=OmsType.NETTING,
            account_type=AccountType.CASH,
            base_currency=USD,
            starting_balances=[Money.from_str("100000.00 USD")],
            fee_model=FixedFeeModel(
                commission=Money.from_str("1.00 USD"), charge_commission_once=False
            ),
            fill_model=FillModel(random_seed=SEED),
            use_market_order_acks=True,
            use_random_ids=False,
            liquidity_consumption=True,
        )
    for instrument in instruments:
        engine.add_instrument(instrument)
    return engine


class Lifecycle(Strategy):
    def __init__(self):
        super().__init__()
        self.events = []
        self.signals = []
        self.options = []
        self.fills = []
        self.journal = []
        self.curve = []
        self.balances = []
        self.ticket = None

    def on_start(self):
        for instrument in (ALPHA, BETA, OPTION):
            self.subscribe_quote_ticks(instrument.id)

    def on_quote_tick(self, quote):
        step = (quote.ts_event - START) // STEP
        if quote.instrument_id == OPTION.id:
            self.options.append(
                [quote.ts_event, str(quote.bid_price), str(quote.ask_price)]
            )
        if step in (0, 5, 6, 8, 9):
            self.curve.append([step, money(self.portfolio.equity(ALPHA.id.venue)[USD])])
            account = self.portfolio.account(ALPHA.id.venue)
            self.balances.append(
                [
                    step,
                    money(account.balance_total(USD)),
                    *[
                        format(self.portfolio.net_position(i.id), "f")
                        for i in (ALPHA, BETA)
                    ],
                ]
            )
        if step == 0:
            self.ticket = self.order_factory.limit(
                ALPHA.id, OrderSide.BUY, Quantity.from_int(1), Price.from_str("90.00")
            )
            self.submit_order(self.ticket)
        elif step == 1:
            self.modify_order(self.ticket, price=Price.from_str("91.00"))
        elif step == 2:
            self.cancel_order(self.ticket)
        elif step == 3 and quote.ask_price.as_decimal() <= Decimal("100"):
            self.signals.append([step, "ALPHA", "BUY", 10])
            self.submit_order(
                self.order_factory.limit(
                    ALPHA.id,
                    OrderSide.BUY,
                    Quantity.from_int(10),
                    Price.from_str("100.00"),
                )
            )
        elif step == 5 and quote.ask_price.as_decimal() == Decimal("50"):
            self.signals.append([step, "BETA", "BUY", 5])
            self.submit_order(
                self.order_factory.market(BETA.id, OrderSide.BUY, Quantity.from_int(5))
            )
        elif step == 7 and quote.bid_price.as_decimal() >= Decimal("101"):
            self.signals.append([step, "ALPHA", "SELL", 10])
            self.submit_order(
                self.order_factory.market(
                    ALPHA.id, OrderSide.SELL, Quantity.from_int(10)
                )
            )

    def on_order_event(self, event):
        # Only generated event UUIDs are omitted. Preserve order/trade IDs,
        # order and event timestamps, amended terms and partial fill sequence.
        row = {
            "kind": type(event).__name__,
            "instrument": str(event.instrument_id),
            "order": str(event.client_order_id),
            "ts_event": event.ts_event,
            "ts_init": event.ts_init,
        }
        for key in ("quantity", "price", "venue_order_id", "order_side", "order_type"):
            if hasattr(event, key):
                row[key] = str(getattr(event, key))
        if isinstance(event, OrderFilled):
            self.journal.append(OrderFilled.to_dict(event))
            fill = [
                event.ts_event,
                str(event.instrument_id),
                event.order_side.name,
                str(event.last_qty),
                str(event.last_px),
                money(event.commission),
            ]
            self.fills.append(fill)
            row.update(
                fill=fill,
                trade=str(event.trade_id),
                currency=str(event.commission.currency),
                liquidity=event.liquidity_side.name,
            )
        self.events.append(row)


def order_history(order):
    records = []
    for event in order.events:
        row = type(event).to_dict(event)
        del row["event_id"]
        records.append(row)
    return records


def replay(journal=None):
    engine = engine_for([ALPHA, BETA, OPTION])
    try:
        strategy = Lifecycle()
        engine.add_strategy(strategy)
        engine.add_data(
            [
                tick(ALPHA, i, "99.00", "100.00", size)
                for i, size in enumerate((20, 20, 20, 4, 6))
            ]
            + [tick(ALPHA, 7, "101.00", "102.00")]
        )
        engine.add_data([tick(BETA, i, "49.00", "50.00") for i in (5, 8)])
        engine.add_data(
            [tick(OPTION, 6, "1.99", "2.00"), tick(OPTION, 9, "2.19", "2.20")]
        )
        engine.run()
        portfolio = engine.portfolio
        venue = ALPHA.id.venue
        report = asdict(engine.get_result())
        for k in EXCLUDED:
            report.pop(k)
        # Keep floating statistical output, including NaN, in a canonical
        # textual representation. It never enters accounting calculations.
        for key in ("stats_pnls", "stats_returns", "elapsed_time"):
            report[key] = canonical_stats(report[key])
        curve = [Decimal(v) for _, v in strategy.curve]
        peak = curve[0]
        drawdowns = []
        for v in curve:
            peak = max(peak, v)
            drawdowns.append(peak - v)
        positions = {}
        for asset in (ALPHA, BETA):
            positions[str(asset.id)] = {
                "quantity": format(portfolio.net_position(asset.id), "f"),
                "realized": money(portfolio.realized_pnl(asset.id)),
                "unrealized": money(portfolio.unrealized_pnl(asset.id)),
            }
        if journal is not None:
            journal.write_text(json.dumps(strategy.journal, allow_nan=False))
        return {
            "seed": SEED,
            "signals": strategy.signals,
            "events": strategy.events,
            "history": {
                str(o.client_order_id): order_history(o) for o in engine.cache.orders()
            },
            "fills": strategy.fills,
            "options": strategy.options,
            "positions": positions,
            "cash": money(portfolio.account(venue).balance_total(USD)),
            "equity": money(portfolio.equity(venue)[USD]),
            "equity_curve": strategy.curve,
            "balance_curve": strategy.balances,
            "max_drawdown_usd": format(max(drawdowns), ".2f"),
            "fees": format(sum(Decimal(f[-1]) for f in strategy.fills), ".2f"),
            "precision": [
                str(Price.from_str("0.0000000000000001")),
                str(Quantity.from_str("9000.1234567890123456")),
            ],
            "report": report,
        }
    finally:
        engine.dispose()


def recover(journal):
    """Rehydrate positions from an exited process. Do not resubmit orders."""
    instruments = {str(i.id): i for i in (ALPHA, BETA)}
    marks = {str(ALPHA.id): "101.00", str(BETA.id): "49.00"}
    history = json.loads(journal.read_bytes())
    require(len(history) == 4, "incomplete fill journal")
    seen = set()
    positions = {}
    balance = Decimal("100000.00")
    for row in history:
        fill = OrderFilled.from_dict(row)
        require(fill.trade_id not in seen, "duplicate fill during recovery")
        seen.add(fill.trade_id)
        key = str(fill.instrument_id)
        if key not in positions:
            positions[key] = Position(instruments[key], fill)
        else:
            positions[key].apply(fill)
        value = fill.last_qty.as_decimal() * fill.last_px.as_decimal()
        balance += -value if fill.order_side == OrderSide.BUY else value
        balance -= fill.commission.as_decimal()
    return {
        "cash": format(balance, ".2f"),
        "positions": {
            key: {
                "quantity": str(p.quantity),
                "realized": money(p.realized_pnl),
                "unrealized": money(p.unrealized_pnl(Price.from_str(marks[key]))),
            }
            for key, p in positions.items()
        },
    }


def canonical_stats(obj):
    if isinstance(obj, dict):
        return {k: canonical_stats(v) for k, v in obj.items()}
    return str(obj)


class Throughput(Strategy):
    def __init__(self):
        super().__init__()
        self.compute_ns = []
        self.dispatch_ns = []
        self.last = None
        self.matches = 0

    def on_start(self):
        self.subscribe_quote_ticks(ALPHA.id)

    def on_quote_tick(self, quote):
        start = time.perf_counter_ns()
        if self.last is not None:
            self.dispatch_ns.append(start - self.last)
        self.last = start
        self.matches += int(quote.bid_price.as_decimal() >= Decimal("100.00"))
        self.compute_ns.append(time.perf_counter_ns() - start)


def load_trial(count):
    engine = engine_for([ALPHA])
    try:
        strategy = Throughput()
        engine.add_strategy(strategy)
        engine.add_data(
            [tick(ALPHA, i, ("99.00", "100.00")[i % 2], "101.00") for i in range(count)]
        )
        start = time.perf_counter_ns()
        cpu = time.process_time_ns()
        engine.run()
        elapsed = time.perf_counter_ns() - start
        used = time.process_time_ns() - cpu
        require(
            strategy.matches == count // 2
            and len(strategy.compute_ns) == count
            and engine.get_result().iterations == count,
            "lost, duplicate or altered quote",
        )
        return elapsed, used, strategy.compute_ns, strategy.dispatch_ns
    finally:
        engine.dispose()


if __name__ == "__main__":
    action, path, output = sys.argv[1:]
    require(action in ("record", "restore"), "expected record or restore")
    result = replay(Path(path)) if action == "record" else recover(Path(path))
    Path(output).write_text(json.dumps(result, allow_nan=False, sort_keys=True))
