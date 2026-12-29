"""Run an F2 compiled StrategyBundle in Nautilus' cash or margin simulation."""

from collections import defaultdict
from collections.abc import Callable, Sequence
from contextlib import closing
from dataclasses import dataclass, field, replace
from datetime import date
from decimal import Decimal, ROUND_HALF_UP, localcontext
from fractions import Fraction
from ..domain.capital import require_cash_model, notional
from itertools import groupby

from .portfolio_backtest import (
    DataGap,
    FillSignal,
    OrderSide,
    PortfolioAsset,
    PortfolioConfig,
    Price,
    Quantity,
    ResearchError,
    UniverseSnapshot,
    _ExpectedFill,
    _MAX_SHARES,
    _PortfolioStrategy,
    _cash_after_order,
    _native_cash,
    _performance,
    _simulate,
    audit_logical_fills,
)
from ..data_layer.portfolio_inputs import native_session, prepare_cash_equity_inputs
from ..data_layer.research_catalog import CENT
from ..core.research_decimal import EXACT_RESEARCH_CONTEXT, RESEARCH_CONTEXT
from ..domain.backtest_account import MarginCarryAudit, account_metadata, margin_status
from ..domain.backtest_liquidity import VolumeAudit, clip_volume
from ..domain.strategy_allocation import Claim, Limit, allocate
from ..domain.strategy_fee_search import largest_cash_feasible_fee_total
from ..domain.strategy_indicators import IndicatorEvaluator
from ..domain.strategy_plan import (
    BUNDLE_PLAN_VERSION,
    plan_decimal,
    strategy_account_settings,
)
from ..domain.strategy_signals import (
    BundleSession,
    BundleSignal,
    BundleSignalEvaluator,
    SleeveState,
    mark_equity,
    reduction_quantity,
)

from nautilus_trader.backtest.models import FeeModel


@dataclass(frozen=True)
class ConfigStrategyResult:
    initial_cash: Decimal
    cash: Decimal
    equity: dict[date, Decimal | None]
    positions: dict[str, Decimal]
    total_orders: int
    total_positions: int
    fills: tuple[dict, ...]
    attribution: tuple[dict, ...]
    sleeves: tuple[dict, ...]
    gaps: tuple[DataGap, ...]
    windows: list[dict]
    account: dict
    volume_audit: tuple[VolumeAudit, ...]
    margin_carry: tuple[MarginCarryAudit, ...]
    liquidity_model: str
    review_observations: tuple[dict, ...] = ()
    input_manifest: dict = field(default_factory=dict, kw_only=True)


@dataclass
class _Sleeve:
    cash: Decimal
    shares: dict[str, int] = field(default_factory=dict)
    first_fill: dict[str, int] = field(default_factory=dict)
    exited: set[str] = field(default_factory=set)


@dataclass(frozen=True)
class _Intent:
    quantity: int
    day: date
    ts: int
    reason: str
    signal_close: Decimal | None = None
    target_quantity: int | None = None
    indicators: dict[str, Decimal | None] = field(default_factory=dict)
    factor_rank: int | None = None


@dataclass(frozen=True)
class _ExternalOrder:
    quantity: int
    price: Price
    commission: Decimal


@dataclass(frozen=True)
class _ProjectedFill:
    quantity: int
    netted: int
    external: int
    close: Decimal
    price: Decimal
    commission: Decimal

    @property
    def cash_delta(self):
        value = self.netted * self.close + self.external * self.price
        return (-value if self.quantity > 0 else value) - self.commission

    @property
    def slippage(self):
        return self.external * abs(self.price - self.close)


@dataclass(frozen=True)
class _Settlement:
    fills: dict[Claim, _ProjectedFill]
    balances: dict[str, Fraction]


def _last_passing_quantity(low, high, feasible):
    """Tighten an integer interval, keeping the known passing lower end."""
    while high - low > 1:
        midpoint = (low + high) // 2
        if feasible(midpoint):
            low = midpoint
        else:
            high = midpoint
    return low


def _affordable_cents(upper, feasible):
    """Find a feasible whole-cent headroom below a failed projection."""
    cent = Fraction(CENT)
    return (
        _last_passing_quantity(
            0, int(upper / cent) + 1, lambda qty: feasible(qty * cent)
        )
        * cent
    )


class _CashEquityCosts(FeeModel):
    def __init__(self, execution):
        self.commission_rate = plan_decimal(execution["commission_bps"]) / 10_000
        self.slippage_rate = plan_decimal(execution["slippage_bps"]) / 10_000

    def prices(self, price):
        mid = price.as_decimal()
        sell = max(
            CENT,
            (mid * (1 - self.slippage_rate)).quantize(CENT, rounding=ROUND_HALF_UP),
        )
        buy = (mid * (1 + self.slippage_rate)).quantize(CENT, rounding=ROUND_HALF_UP)
        return Price.from_decimal(sell), Price.from_decimal(buy)

    def commission(self, shares, price):
        return (shares * price * self.commission_rate).quantize(
            CENT, rounding=ROUND_HALF_UP
        )

    def get_commission(self, order, fill_qty, fill_px, instrument):
        return _native_cash(
            self.commission(fill_qty.as_decimal(), fill_px.as_decimal())
        )


class _ConfiguredStrategy(_PortfolioStrategy):
    def __init__(
        self, inputs, config, plan, start, evaluator, costs, *, signal_observer=None
    ):
        super().__init__(inputs, config, research_details=True)
        self.first_decision = start
        self.signals = BundleSignalEvaluator(
            plan,
            indicator_evaluator=evaluator,
            allow_margin=True,
            capture_observations=True,
        )
        self.priorities = self.signals.priorities
        self.budgets = self.signals.budgets
        self.signal_observer = signal_observer
        self.costs = costs
        self.days = {day: index for index, day in enumerate(inputs.closes)}
        self.sleeves = {
            row["recipe"]: _Sleeve(
                config.initial_cash * plan_decimal(row["budget_weight"])
            )
            for row in plan["sleeves"]
        }
        self.pending = {}
        self.attribution = []
        self.review_observations = []
        self.residual = config.initial_cash - sum(
            sleeve.cash for sleeve in self.sleeves.values()
        )

    def mark_and_signal(self, event):
        day = event.date
        bars = self.inputs.bars[day]
        if self.margin is not None:
            self._mark_margin(
                day, prices={key: bar.close.as_decimal() for key, bar in bars.items()}
            )
        outstanding = {
            key: intent.quantity
            for key, intent in self.pending.items()
            if intent.quantity < 0
        }
        if self.margin is not None:
            outstanding = {
                key: reduction_quantity(
                    self.sleeves[key[1]].shares.get(key[0], 0), intent.quantity
                )
                for key, intent in self.pending.items()
            }
            outstanding = {
                key: quantity for key, quantity in outstanding.items() if quantity
            }
        session = BundleSession(
            day,
            self.inputs.opens[day],
            event.ts_event,
            bars,
            self.inputs.members[day],
            self.cash,
            {
                name: SleeveState(
                    dict(sleeve.shares),
                    {
                        key: self.days[day] - first
                        for key, first in sleeve.first_fill.items()
                    },
                    frozenset(sleeve.exited),
                )
                for name, sleeve in self.sleeves.items()
            },
            outstanding,
            day >= self.first_decision,
        )
        signal = self.signals.evaluate(session)
        self.equity[day] = signal.equity
        if session.emit:
            self.gaps.extend(signal.gaps)
            for key in sorted(set(signal.targets) | self.pending.keys()):
                current = signal.holdings.get(key, 0)
                target = signal.targets.get(key, current)
                change = target - current
                existing = self.pending.get(key)
                if not change:
                    if existing is not None:
                        self._audit(
                            key,
                            existing,
                            day,
                            event.ts_event,
                            status="cancelled",
                            reason="deferred_entry_invalidated",
                        )
                        del self.pending[key]
                    continue
                if existing is None or existing.quantity != change:
                    bar = bars.get(key[0])
                    self.pending[key] = _Intent(
                        change,
                        day,
                        event.ts_event,
                        signal.reasons.get(key, "deferred_reduction"),
                        signal_close=bar.close.as_decimal()
                        if bar is not None
                        else None,
                        target_quantity=target,
                        indicators=self.signals.observed_indicators(key),
                        factor_rank=self.signals.factor_ranks.get(key),
                    )
        if self.signal_observer is not None:
            self.signal_observer(session, signal)

    def _execution_candidates(self, event):
        day = event.date
        executable = {}
        retained = {}
        for key, intent in sorted(self.pending.items()):
            instrument, recipe = key
            quote = self.quotes.get(instrument)
            adds_risk = (
                intent.quantity > 0
                if self.margin is None
                else (
                    reduction_quantity(
                        self.sleeves[recipe].shares.get(instrument, 0), intent.quantity
                    )
                    != intent.quantity
                )
            )
            if adds_risk and instrument not in self.inputs.members[day]:
                self._audit(
                    key,
                    intent,
                    day,
                    event.ts_event,
                    status="rejected",
                    reason="execution_inactive",
                )
            elif quote is None or quote.ts_event != event.ts_event:
                bar = self.inputs.bars[day].get(instrument)
                volume = bar.volume.as_decimal() if bar is not None else None
                self._audit(
                    key,
                    intent,
                    day,
                    event.ts_event,
                    status="deferred",
                    reason="execution_price_missing",
                    available_volume=volume,
                )
                retained[key] = intent
            else:
                executable[key] = intent
        self.pending = retained
        return executable

    def _project_fills(self, accepted, closes):
        by_instrument = defaultdict(list)
        for key, quantity in accepted.items():
            if quantity:
                by_instrument[key[0]].append(key)

        fills, external_orders = {}, {}
        for instrument, keys in sorted(by_instrument.items()):
            close = closes[instrument]
            buys = {key: accepted[key] for key in keys if accepted[key] > 0}
            sells = {key: -accepted[key] for key in keys if accepted[key] < 0}
            bought, sold = sum(buys.values()), sum(sells.values())
            net = bought - sold
            matched = min(bought, sold)
            netted = {}
            if matched:
                for claims, total in ((buys, bought), (sells, sold)):
                    if matched == total:
                        netted.update(claims)
                    else:
                        split, _ = allocate(
                            claims,
                            {instrument: Fraction(close)},
                            self.priorities,
                            self.budgets,
                            [
                                Limit(
                                    "internal_liquidity",
                                    Fraction(matched),
                                    dict.fromkeys(claims, Fraction(1)),
                                )
                            ],
                        )
                        netted.update(split)
            external = {key: abs(accepted[key]) - netted.get(key, 0) for key in keys}

            price, commissions = close, {}
            if net:
                quote = self.quotes[instrument]
                execution_price = quote.ask_price if net > 0 else quote.bid_price
                price = execution_price.as_decimal()
                commission = self.costs.commission(abs(net), price)
                external_orders[instrument] = _ExternalOrder(
                    net, execution_price, commission
                )
                commissions = self._split_commission(external, price)
            for key in keys:
                fills[key] = _ProjectedFill(
                    accepted[key],
                    netted.get(key, 0),
                    external[key],
                    close,
                    price if external[key] else close,
                    commissions.get(key, Decimal(0)),
                )
        return fills, external_orders

    def _split_commission(self, external, price):
        def priority(key):
            return self.priorities[key[1]]

        keys = sorted(
            (key for key, qty in external.items() if qty),
            key=lambda key: (priority(key), key),
        )
        commissions = {}
        cumulative = paid_cents = 0
        for _, tier in groupby(keys, key=priority):
            claims = tuple(tier)
            quantity = sum(external[key] for key in claims)
            cumulative += quantity
            cumulative_cents = int(self.costs.commission(cumulative, price) / CENT)
            fee = cumulative_cents - paid_cents
            paid_cents = cumulative_cents
            cents = {key: fee * external[key] // quantity for key in claims}
            remainder = fee - sum(cents.values())
            commissions.update(
                {
                    key: (cents[key] + (index < remainder)) * CENT
                    for index, key in enumerate(claims)
                }
            )
        return commissions

    def _execution_risk_breach(self, holdings, prices, equity, fills, *, affected=None):
        after = holdings.copy()
        cost = Fraction()
        for key, fill in fills.items():
            after[key] = after.get(key, 0) + fill.quantity
            cost += Fraction(fill.commission + fill.slippage)
        after = {key: qty for key, qty in after.items() if qty}
        for limit in self.signals.limits(after, prices, {}, equity - cost):
            if affected is not None and affected not in limit.unit_costs:
                continue
            used = sum(
                abs(after[key]) * price for key, price in limit.unit_costs.items()
            )
            if used > limit.available:
                return limit.reason
        return None

    def _clip_cash(
        self, recipe, projected, additions, prices, cash_headroom, claim_caps, settle
    ):
        buys = {
            key: projected.fills[key]
            for key, qty in additions.items()
            if key[1] == recipe and qty
        }
        external = {key: fill.external for key, fill in buys.items() if fill.external}
        after_internal = projected.balances[recipe] + sum(
            qty * Fraction(buys[key].price) + Fraction(buys[key].commission)
            for key, qty in external.items()
        )
        if after_internal < 0:
            internal_cost = sum(
                fill.netted * Fraction(fill.close) for fill in buys.values()
            )
            cash_headroom[recipe] = max(Fraction(), internal_cost + after_internal)
            return

        # The ask is a lower bound on external cost. Use it to reflow the
        # proportional proposal, then always test its actual net order fee.
        admitted, _ = allocate(
            external,
            prices,
            self.priorities,
            self.budgets,
            [
                Limit(
                    "sleeve_cash",
                    after_internal,
                    {key: Fraction(buys[key].price) for key in external},
                )
            ],
        )
        if admitted != external:
            for key, qty in admitted.items():
                if qty < external[key]:
                    claim_caps[key] = buys[key].netted + qty
            return

        # If all the asks fit, the deficit comes from the rounded fee. Clip
        # the last external claim, pricing each trial as an actual net order.
        key = max(external)
        internal = buys[key].netted

        def fits(qty):
            return settle(additions | {key: qty}).balances[recipe] >= 0

        claim_caps[key] = (
            _last_passing_quantity(internal, additions[key], fits)
            if fits(internal)
            else internal
        )

    def _settle(self, quantities, closes):
        fills, _ = self._project_fills(quantities, closes)
        balances = {
            name: Fraction(sleeve.cash) for name, sleeve in self.sleeves.items()
        }
        for key, fill in fills.items():
            balances[key[1]] += Fraction(fill.cash_delta)
        return _Settlement(fills, balances)

    def _execution_rejection(
        self, holdings, prices, equity, projected, *, affected=None
    ):
        balances = (
            projected.balances.values()
            if affected is None
            else (projected.balances[affected[1]],)
        )
        if any(cash < 0 for cash in balances):
            return "sleeve_cash"
        if any(fill.quantity > 0 for fill in projected.fills.values()):
            return self._execution_risk_breach(
                holdings, prices, equity, projected.fills, affected=affected
            )
        return None

    def _largest_fixed_match(self, key, low, high, projected):
        """Check exact cent shares where the internal allocations stay fixed."""
        instrument, recipe = key
        priority = self.priorities[recipe]
        buyer = projected.fills[key]
        cent = Fraction(CENT)
        prefix = 0
        peers = []
        focal_index = 0
        changing = {recipe}
        for other, fill in sorted(projected.fills.items()):
            if other == key or other[0] != instrument or not fill.external:
                continue
            peer = other[1]
            if self.priorities[peer] < priority:
                prefix += fill.external
            else:
                peer_cents = (
                    projected.balances[peer] + Fraction(fill.commission)
                ) // cent
                peers.append((fill.external, peer_cents))
                focal_index += other < key
                changing.add(peer)
        if any(
            balance < 0
            for name, balance in projected.balances.items()
            if name not in changing
        ):
            return None

        ask = Fraction(buyer.price) / cent
        available = (
            projected.balances[recipe]
            + buyer.external * Fraction(buyer.price)
            + Fraction(buyer.commission)
        )
        offset = sum(qty for qty, _ in peers) - buyer.netted
        total = largest_cash_feasible_fee_total(
            low + offset,
            high + offset,
            ask * Fraction(self.costs.commission_rate),
            prefix,
            tuple(peers),
            focal_index,
            focal=(available // cent, int(ask)),
        )
        return None if total is None else total - offset

    def _refill_quantity(
        self, key, current, requested, crossing, trial, rejection, fits_risk
    ):
        """Maximize this single buy with all other chosen quantities fixed."""
        largest = trial(requested)
        if rejection(largest) is None:
            return requested

        fill = largest.fills[key]
        wallet = largest.balances[key[1]] - Fraction(fill.cash_delta)
        upper = min(requested - 1, wallet // Fraction(fill.close))
        external_low = max(current + 1, crossing + 1)
        if upper >= external_low:
            # In the net-buy region, increasing aggregate cost reduces equity
            # while marked exposure rises. Cash splits need not be monotone.
            high = _last_passing_quantity(
                external_low - 1, upper + 1, lambda qty: fits_risk(trial(qty))
            )
            if high >= external_low:
                projected = trial(high)
                if rejection(projected) is None:
                    return high
                # Above the variable buyer's rounded matched count, its
                # continuous matching target is uncapped. All matches stay
                # fixed as more external shares are added in this range.
                fixed_low = max(external_low, projected.fills[key].netted + 1)
                if fixed_low <= high:
                    best = self._largest_fixed_match(key, fixed_low, high, projected)
                    if best is None:
                        high = fixed_low - 1
                    elif rejection(trial(best)) is None:
                        return best
                for qty in range(high, external_low - 1, -1):
                    if rejection(trial(qty)) is None:
                        return qty

        upper = min(upper, crossing)
        if upper <= current:
            return current
        # Below the crossing, the buyer pays the close. Increased buys add
        # exposure and save at most the same amount in aggregate sell costs.
        # Check the affected limits as upper bounds, then settle all sleeves.
        high = _last_passing_quantity(
            current, upper + 1, lambda qty: rejection(trial(qty), key) is None
        )
        if high == current:
            return current
        projected = trial(high)
        if rejection(projected) is None:
            return high
        if not fits_risk(projected):
            return current
        sellers = sum(
            other[0] == key[0] and fill.quantity < 0
            for other, fill in projected.fills.items()
        )
        if sellers > 1:
            # Multiple sellers can exchange a matched share or a fee cent as
            # the crossing changes. Test feasible-risk candidates in descending order.
            for qty in range(high - 1, current, -1):
                projected = trial(qty)
                if not fits_risk(projected):
                    break
                if rejection(projected) is None:
                    return qty
        return current

    def _choose_cash_executions(self, day, candidates, closes, cash_shortfalls):
        reductions = {
            key: row.quantity for key, row in candidates.items() if row.quantity < 0
        }
        buys = {
            key: row.quantity for key, row in candidates.items() if row.quantity > 0
        }
        equity = (
            mark_equity(
                self.cash, self.inputs.bars[day], self.inputs.members[day], self.shares
            )
            if buys
            else None
        )
        if equity is None:
            fills, orders = self._project_fills(reductions, closes)
            return fills, orders, dict.fromkeys(buys, "execution_valuation_missing")

        equity = Fraction(equity)
        prices = {key: Fraction(price) for key, price in closes.items()}
        holdings = {
            (instrument, recipe): shares
            for recipe, sleeve in self.sleeves.items()
            for instrument, shares in sleeve.shares.items()
        }
        cash_at_close = {
            name: Fraction(sleeve.cash) for name, sleeve in self.sleeves.items()
        }
        supplied = defaultdict(int)
        for (instrument, recipe), quantity in reductions.items():
            require_cash_model(instrument)
            cash_at_close[recipe] -= notional(quantity, prices[instrument])
            supplied[instrument] -= quantity
        tiers = defaultdict(dict)
        for key, qty in sorted(buys.items()):
            tiers[self.priorities[key[1]]][key] = qty

        fixed = reductions.copy()
        for _, claims in sorted(tiers.items()):
            admitted = self._allocate_tier(
                claims,
                fixed,
                closes,
                prices,
                equity,
                holdings,
                cash_at_close,
                supplied,
            )
            fixed.update(admitted)

        # Attribute the first omitted share against the final batch. Trial
        # limits can stop binding after other claims or fees change.
        reasons = {}
        for key, requested in sorted(buys.items()):
            accepted = fixed.get(key, 0)
            if accepted < requested:
                extra = self._settle(fixed | {key: accepted + 1}, closes)
                reason = self._execution_rejection(holdings, prices, equity, extra)
                reasons[key] = reason or "allocation_order"
                balance = extra.balances[key[1]]
                if reason == "sleeve_cash" and balance < 0:
                    with localcontext(EXACT_RESEARCH_CONTEXT, prec=80):
                        cash_shortfalls[key] = (
                            Decimal(-balance.numerator) / balance.denominator
                        )
        fills, orders = self._project_fills(fixed, closes)
        return fills, orders, reasons

    def _choose_margin_executions(self, day, candidates, closes, cash_shortfalls):
        margin = self.margin
        assert margin is not None
        holdings = {
            (instrument, recipe): quantity
            for recipe, sleeve in self.sleeves.items()
            for instrument, quantity in sleeve.shares.items()
        }
        requested = {key: intent.quantity for key, intent in candidates.items()}
        prices = {key: Fraction(price) for key, price in closes.items()}
        equity = mark_equity(
            self.cash,
            self.inputs.bars[day],
            self.inputs.members[day],
            self.shares,
        )
        reductions = {
            key: reduction_quantity(holdings.get(key, 0), quantity)
            for key, quantity in requested.items()
        }
        cash_only = {
            name for name, rules in self.signals.sleeves.items() if rules.cash_only
        }

        def rejection(quantities, *, review_key=None, cash_recipe=None):
            fills, orders = self._project_fills(quantities, closes)
            balances = {name: self.sleeves[name].cash for name in cash_only}
            for key, fill in fills.items():
                if key[1] in cash_only:
                    balances[key[1]] += fill.cash_delta
            if cash_recipe is not None:
                return "sleeve_cash" if balances[cash_recipe] < 0 else None
            if any(cash < 0 for cash in balances.values()):
                if (
                    review_key is not None
                    and balances.get(review_key[1], Decimal(0)) < 0
                ):
                    cash_shortfalls[review_key] = -balances[review_key[1]]
                return "sleeve_cash"

            adds_virtual_risk = any(
                fill.quantity != reduction_quantity(holdings.get(key, 0), fill.quantity)
                for key, fill in fills.items()
            )
            adds_account_risk = any(
                order.quantity != reduction_quantity(self.shares[key], order.quantity)
                for key, order in orders.items()
            )
            if not adds_virtual_risk and not adds_account_risk:
                return None
            if equity is None or any(key[0] not in closes for key in holdings):
                return "execution_valuation_missing"

            projected_cash = self.cash + sum(
                (fill.cash_delta for fill in fills.values()), Decimal(0)
            )
            projected_positions = {
                key: Decimal(quantity) for key, quantity in self.shares.items()
            }
            for key, order in orders.items():
                projected_positions[key] = (
                    projected_positions.get(key, Decimal(0)) + order.quantity
                )
            status = margin_status(
                margin,
                projected_cash,
                projected_positions,
                closes,
                initial=adds_account_risk,
            )
            if not status.satisfied:
                return status.reason
            if adds_virtual_risk:
                return self._execution_risk_breach(
                    holdings, prices, Fraction(equity), fills
                )
            return None

        accepted = requested
        if rejection(requested) is not None:
            accepted = self._admit_margin_phase({}, reductions, prices, rejection)
            # Another sleeve can reduce the actual position while opening a
            # virtual position of its own. Admit that cover before searching
            # the remaining order size where its direction adds exposure.
            covers = self._physical_reductions(accepted, requested, prices)
            accepted = self._admit_margin_phase(accepted, covers, prices, rejection)
            accepted = self._admit_margin_phase(accepted, requested, prices, rejection)
        reasons = {}
        for key, quantity in requested.items():
            current = accepted.get(key, 0)
            if current != quantity:
                reasons[key] = (
                    rejection(
                        accepted | {key: current + (1 if quantity > 0 else -1)},
                        review_key=key,
                    )
                    or "allocation_order"
                )
        fills, orders = self._project_fills(accepted, closes)
        return fills, orders, reasons

    def _physical_reductions(self, accepted, requested, prices):
        positions = self.shares.copy()
        by_instrument = defaultdict(dict)
        for key, quantity in requested.items():
            current = accepted.get(key, 0)
            positions[key[0]] += current
            by_instrument[key[0]][key] = quantity - current

        covers = {}
        for instrument, deltas in by_instrument.items():
            direction = reduction_quantity(positions[instrument], sum(deltas.values()))
            if not direction:
                continue
            claims = {
                key: abs(delta)
                for key, delta in deltas.items()
                if delta * direction > 0
            }
            quantities, _ = allocate(
                claims,
                prices,
                self.priorities,
                self.budgets,
                [
                    Limit(
                        "physical_position_reduction",
                        Fraction(abs(direction)),
                        dict.fromkeys(claims, Fraction(1)),
                    )
                ],
            )
            covers.update(
                {
                    key: accepted.get(key, 0)
                    + (quantity if direction > 0 else -quantity)
                    for key, quantity in quantities.items()
                    if quantity
                }
            )
        return covers

    def _admit_margin_phase(self, accepted, phase, prices, rejection):
        for priority in sorted(set(self.priorities.values())):
            tier = {
                key: quantity
                for key, quantity in phase.items()
                if self.priorities[key[1]] == priority
                and quantity != accepted.get(key, 0)
            }
            accepted = self._admit_margin_tier(accepted, tier, prices, rejection)
        return accepted

    def _admit_margin_tier(self, accepted, tier, prices, rejection):
        if not tier:
            return accepted
        full = accepted | tier
        if rejection(full) is None:
            return full
        # Apply independent cash constraints before sharing account margin.
        # Keep other sleeves in the pricing trial so internal crosses and
        # rounded fees are charged exactly as in the proposed batch.
        for recipe in sorted({key[1] for key in tier}):
            if not self.signals.sleeves[recipe].cash_only:
                continue
            buys = {
                key: quantity
                for key, quantity in tier.items()
                if key[1] == recipe and quantity > accepted.get(key, 0)
            }
            if not buys or rejection(full, cash_recipe=recipe) is None:
                continue
            fixed = accepted | {
                key: qty for key, qty in tier.items() if key not in buys
            }
            full = self._scale_margin_tier(
                fixed, buys, prices, lambda batch: rejection(batch, cash_recipe=recipe)
            )
            for key in buys:
                tier[key] = full.get(key, accepted.get(key, 0))
        if rejection(full) is None:
            return full
        return self._scale_margin_tier(accepted, tier, prices, rejection)

    def _scale_margin_tier(self, accepted, tier, prices, rejection):
        deltas = {
            key: quantity - accepted.get(key, 0)
            for key, quantity in tier.items()
            if quantity != accepted.get(key, 0)
        }
        if not deltas:
            return accepted
        claims = {key: abs(quantity) for key, quantity in deltas.items()}
        uses = {key: prices[key[0]] for key in claims}
        total = sum((claims[key] * price for key, price in uses.items()), Fraction())

        def project(headroom):
            quantities, _ = allocate(
                claims,
                prices,
                self.priorities,
                self.budgets,
                [Limit("margin_headroom", headroom, uses)],
            )
            return accepted | {
                key: accepted.get(key, 0) + (quantity if deltas[key] > 0 else -quantity)
                for key, quantity in quantities.items()
            }

        headroom = _affordable_cents(
            total, lambda amount: rejection(project(amount)) is None
        )
        return project(headroom)

    def _choose_executions(self, day, candidates, closes):
        capped = candidates.copy()
        omitted = set()
        volume_requests = {}
        while True:
            cash_shortfalls = {}
            if self.margin is None:
                fills, orders, reasons = self._choose_cash_executions(
                    day, capped, closes, cash_shortfalls
                )
            else:
                fills, orders, reasons = self._choose_margin_executions(
                    day, capped, closes, cash_shortfalls
                )
            if not self.settings.enforce_volume:
                break

            constrained = {}
            for instrument, order in orders.items():
                requested = abs(order.quantity)
                available = int(self.inputs.bars[day][instrument].volume.as_decimal())
                allowed = clip_volume(requested, available)
                if requested == allowed:
                    continue
                constrained[instrument] = allowed
                earlier = volume_requests.get(instrument)
                if earlier is None or requested > earlier[0]:
                    volume_requests[instrument] = requested, allowed
            if not constrained:
                break
            # First settle reduced sale proceeds. A cash-constrained buyer
            # can free capacity for any other original claim, even a claim
            # that received zero shares in a previous allocation round.
            sales = {
                instrument: allowed
                for instrument, allowed in constrained.items()
                if orders[instrument].quantity < 0
            }
            if sales:
                for key in tuple(omitted):
                    if candidates[key].quantity > 0:
                        capped[key] = candidates[key]
                        omitted.remove(key)
            for instrument, allowed in (sales or constrained).items():
                external = {
                    key: fill.external
                    for key, fill in fills.items()
                    if key[0] == instrument and fill.external
                }
                split, _ = allocate(
                    external,
                    {instrument: Fraction(closes[instrument])},
                    self.priorities,
                    self.budgets,
                    [
                        Limit(
                            "insufficient_volume",
                            Fraction(allowed),
                            dict.fromkeys(external, Fraction(1)),
                        )
                    ],
                )
                # Reprice the reduced batch. Removing a sale can change the cash
                # available for a buy, and reallocation can change the external net.
                for key, quantity in split.items():
                    if quantity == external[key]:
                        continue
                    omitted.add(key)
                    fill = fills[key]
                    capped_quantity = (fill.netted + quantity) * (
                        1 if fill.quantity > 0 else -1
                    )
                    if capped_quantity:
                        capped[key] = replace(capped[key], quantity=capped_quantity)
                    else:
                        del capped[key]
        for instrument, (requested, limit) in sorted(volume_requests.items()):
            filled = abs(orders[instrument].quantity) if instrument in orders else 0
            self.volume_audit.append(
                VolumeAudit(day, instrument, requested, filled, volume_limit=limit)
            )
        # Repricing a capped sale can leave a buyer short of cash even below
        # the volume limit. Keep the final rejection and the separate audit.
        for key in omitted:
            reasons.setdefault(key, "insufficient_volume")
        self.review_cash_shortfalls = cash_shortfalls
        return fills, orders, reasons

    def _allocate_tier(
        self, claims, fixed, closes, prices, equity, holdings, cash_at_close, supplied
    ):
        """Admit this priority tier with priced reductions and earlier tiers fixed."""
        retained = holdings.copy()
        for key, quantity in fixed.items():
            retained[key] = retained.get(key, 0) + quantity
        by_sleeve = defaultdict(dict)
        for key in claims:
            by_sleeve[key[1]][key] = prices[key[0]]
        cash_headroom = {recipe: cash_at_close[recipe] for recipe in by_sleeve}
        claim_caps = {}

        def settle(additions):
            return self._settle(fixed | additions, closes)

        def rejection(projected, affected=None):
            return self._execution_rejection(
                holdings, prices, equity, projected, affected=affected
            )

        def project(risk_headroom):
            limits = self.signals.limits(claims, prices, retained, risk_headroom)
            limits.extend(
                Limit("sleeve_cash", cash_headroom[recipe], uses)
                for recipe, uses in by_sleeve.items()
            )
            limits.extend(
                Limit("sleeve_cash", Fraction(qty), {key: Fraction(1)})
                for key, qty in sorted(claim_caps.items())
            )
            additions, _ = allocate(
                claims, prices, self.priorities, self.budgets, limits
            )
            return additions, settle(additions)

        def notional(additions):
            return sum(qty * prices[key[0]] for key, qty in additions.items())

        headroom = equity
        current = project(headroom)
        while True:
            additions, projected = current
            if rejection(projected) is None:
                break
            insolvent = next(
                (
                    recipe
                    for recipe in sorted(cash_headroom)
                    if projected.balances[recipe] < 0
                ),
                None,
            )
            if insolvent is not None:
                self._clip_cash(
                    insolvent,
                    projected,
                    additions,
                    prices,
                    cash_headroom,
                    claim_caps,
                    settle,
                )
                current = project(headroom)
            else:
                headroom = _affordable_cents(
                    headroom, lambda limit: rejection(project(limit)[1]) is None
                )
                current = project(headroom)
                # A smaller bound may leave an expensive residual sell. Try
                # the matched portion of the old tier as a separate candidate.
                matches = dict.fromkeys(claims, 0)
                matches.update(
                    (key, fill.netted)
                    for key, fill in projected.fills.items()
                    if key in claims
                )
                if notional(matches) >= notional(current[0]):
                    crossed = settle(matches)
                    if rejection(crossed) is None:
                        current = matches, crossed

        # Revisit clipped claims in stable order after removing trial bounds.
        # Freeze peers on each trial and price the resulting net orders again.
        for key, requested in claims.items():
            current_qty = additions[key]
            if current_qty == requested:
                continue

            def trial(qty):
                return settle(additions | {key: qty})

            def fits_risk(projected):
                return (
                    self._execution_risk_breach(
                        holdings, prices, equity, projected.fills
                    )
                    is None
                )

            instrument, _ = key
            other_buys = sum(
                qty
                for (asset, _), qty in (fixed | additions).items()
                if asset == instrument and qty > 0
            )
            cross = supplied[instrument] - (other_buys - current_qty)
            additions[key] = self._refill_quantity(
                key, current_qty, requested, cross, trial, rejection, fits_risk
            )

        return {key: qty for key, qty in additions.items() if qty}

    def _audit(self, key, intent, day, ts, *, status, reason, **details):
        instrument, recipe = key
        if details.get("order_id") is not None:
            self.review_observations.append(
                {
                    "instrument_id": instrument,
                    "recipe": recipe,
                    "signal_ts": str(intent.ts),
                    "signal_close": intent.signal_close,
                    "target_quantity": intent.target_quantity,
                    "indicators": intent.indicators,
                    "factor_rank": intent.factor_rank,
                }
            )
        self.attribution.append(
            {
                "recipe": recipe,
                "instrument_id": instrument,
                "signal_date": intent.day,
                "signal_ts": str(intent.ts),
                "execution_date": day,
                "execution_ts": str(ts) if ts is not None else None,
                "phase": "execution",
                "status": status,
                "reason": reason,
                "intent_reason": intent.reason,
                "requested_quantity": Decimal(intent.quantity),
                "components": self.signals.sleeves[recipe].components,
                **details,
            }
        )

    def _native_fill(self, instrument, order, event, intent):
        size = abs(order.quantity)
        if size > _MAX_SHARES:
            raise ResearchError(
                "invalid_parameters", "Order size exceeds Nautilus Quantity range"
            )
        side = OrderSide.BUY if order.quantity > 0 else OrderSide.SELL
        qty = Quantity.from_int(size)
        cash_after = _cash_after_order(
            self.inputs.assets[instrument],
            qty,
            order.price,
            side,
            self.cash,
            event.date,
            order.commission,
        )
        if self.margin is None and cash_after < 0:
            raise ResearchError(
                "execution_audit_failed", "Planned external fill would borrow cash"
            )
        plan = _ExpectedFill(
            instrument,
            intent.day,
            intent.ts,
            event.date,
            event.ts_event,
            side,
            size,
            ((qty, order.price),),
            cash_after,
            order.commission,
        )
        return str(self._submit_fill(plan, qty))

    def _accrue_margin(self, day):
        prior_cash = self.cash
        super()._accrue_margin(day)
        self.residual += self.cash - prior_cash

    def execute(self, event):
        for sleeve in self.sleeves.values():
            sleeve.exited.clear()
        day = event.date
        candidates = self._execution_candidates(event)
        if not candidates:
            return
        closes = {
            key: bar.close.as_decimal() for key, bar in self.inputs.bars[day].items()
        }
        fills, orders, reasons = self._choose_executions(day, candidates, closes)
        first_intents = {}
        for key, fill in sorted(fills.items()):
            if fill.external:
                instrument = key[0]
                previous = first_intents.get(instrument)
                if previous is None or candidates[key].ts < previous.ts:
                    first_intents[instrument] = candidates[key]
        native = {}

        def execution_order(instrument):
            change = orders[instrument].quantity
            if self.margin is not None:
                return reduction_quantity(
                    self.shares.get(instrument, 0), change
                ) != change, instrument
            return change > 0, instrument

        for instrument in sorted(orders, key=execution_order):
            native[instrument] = self._native_fill(
                instrument, orders[instrument], event, first_intents[instrument]
            )

        with localcontext(EXACT_RESEARCH_CONTEXT, prec=80):
            self._apply_fills(event, candidates, fills, reasons, native)

    def _apply_fills(self, event, candidates, fills, reasons, native):
        day = event.date
        for key, intent in sorted(candidates.items()):
            instrument, recipe = key
            fill = fills.get(key)
            reason = reasons.get(key)
            unfilled = {}
            if reason == "sleeve_cash" and key in self.review_cash_shortfalls:
                unfilled["cash_shortfall"] = self.review_cash_shortfalls[key]
            if reason == "insufficient_volume":
                unfilled["unfilled_quantity"] = Decimal(
                    abs(intent.quantity - (fill.quantity if fill else 0))
                )
            if fill is None:
                self._audit(
                    key,
                    intent,
                    day,
                    event.ts_event,
                    status="rejected",
                    reason=reasons[key],
                    accepted_quantity=Decimal(0),
                    **unfilled,
                )
                continue
            quantity = fill.quantity
            sleeve = self.sleeves[recipe]
            old = sleeve.shares.get(instrument, 0)
            new = old + quantity
            if new:
                sleeve.shares[instrument] = new
                if old * new <= 0:
                    sleeve.first_fill[instrument] = self.days[day]
            else:
                del sleeve.shares[instrument]
                del sleeve.first_fill[instrument]
                sleeve.exited.add(instrument)
            order_id = native[instrument] if fill.external else None
            sleeve.cash += fill.cash_delta
            status = "clipped" if quantity != intent.quantity else "accepted"
            self._audit(
                key,
                intent,
                day,
                event.ts_event,
                status=status,
                reason=reason or ("internal_netting" if fill.netted else "native_fill"),
                accepted_quantity=Decimal(quantity),
                netted_quantity=Decimal(fill.netted),
                external_quantity=Decimal(fill.external),
                cash_delta=fill.cash_delta,
                commission=fill.commission,
                slippage_cost=fill.slippage,
                close_price=fill.close,
                execution_price=fill.price,
                order_id=order_id,
                **unfilled,
            )

        holdings = defaultdict(int)
        for recipe, sleeve in self.sleeves.items():
            if (self.margin is None or self.signals.sleeves[recipe].cash_only) and (
                sleeve.cash < 0
                or any(quantity <= 0 for quantity in sleeve.shares.values())
            ):
                raise ResearchError(
                    "execution_audit_failed",
                    "A virtual sleeve borrowed cash or held a short position",
                )
            for key, quantity in sleeve.shares.items():
                holdings[key] += quantity
        if {key: qty for key, qty in holdings.items() if qty} != {
            key: qty for key, qty in self.shares.items() if qty
        } or self.cash != self.residual + sum(
            sleeve.cash for sleeve in self.sleeves.values()
        ):
            raise ResearchError(
                "execution_audit_failed",
                "Virtual positions or cash disagree with Nautilus",
            )


def run_config_strategy_backtest(
    *,
    plan: dict,
    assets: Sequence[PortfolioAsset],
    universe: Sequence[UniverseSnapshot],
    start: date,
    end: date,
    history_start: date | None = None,
    indicator_evaluator: IndicatorEvaluator | None = None,
    signal_observer: Callable[[BundleSession, BundleSignal], None] | None = None,
) -> ConfigStrategyResult:
    """Replay pinned point-in-time inputs and optionally observe each close-time decision."""
    if plan.get("plan_version") != BUNDLE_PLAN_VERSION:
        raise ResearchError(
            "unsupported_strategy_plan",
            "Supply a trusted version 1 compiled strategy plan",
        )
    with localcontext(RESEARCH_CONTEXT, prec=80):
        spec = plan["bundle"]["spec"]
        cash = plan_decimal(spec["portfolio"]["initial_cash"]["amount"])
        account_type, margin, enforce_volume = strategy_account_settings(spec)
        config = PortfolioConfig(
            fill_timing="next_close",
            initial_cash=cash,
            account_type=account_type,
            margin=margin,
            enforce_volume=enforce_volume,
        )
        universe = tuple(universe)
        if history_start is None:
            history_start = min(
                start, min((row.date for row in universe), default=start)
            )
        assets = tuple(assets)
        inputs = prepare_cash_equity_inputs(
            assets, start=history_start, end=end, universe=universe, min_assets=1
        )
        session = native_session(
            inputs,
            assets,
            start,
            end,
            rate=None,
            history_start=history_start,
            bars_ref=spec.get("data", {}).get("bars"),
            universe=universe,
            universe_ref=spec.get("universe", {}).get("ref"),
        )
        closes = {day: ts for day, ts in inputs.closes.items() if day >= start}
        if len(closes) < 2:
            raise ResearchError(
                "no_data",
                "Require at least two XNYS sessions in the requested interval",
            )
        if len(inputs.closes) - len(closes) < spec["clock"]["warmup_sessions"]:
            raise ResearchError(
                "insufficient_history",
                "Replay does not cover the required preceding warmup sessions",
            )
        costs = _CashEquityCosts(spec["execution"])
        strategy = _ConfiguredStrategy(
            inputs,
            config,
            plan,
            start,
            indicator_evaluator,
            costs,
            signal_observer=signal_observer,
        )
        with closing(strategy.signals):
            strategy, positions, orders, total_positions = _simulate(
                inputs,
                config,
                strategy=strategy,
                execution_prices=costs.prices,
                fee_model=costs,
                quote_nonmembers=True,
            )
        signals = {
            str(order_id): FillSignal(row.signal_date, row.signal_ts, row.fill_date)
            for order_id, row in strategy.orders.items()
        }
        audited = audit_logical_fills(strategy.raw_fills, signals)
        if len(audited) != orders:
            raise ResearchError(
                "execution_audit_failed",
                "Expected one logical fill per configured order",
            )
        fills = tuple(
            {
                "instrument_id": str(row.fill.instrument_id),
                "signal_date": row.signal_date,
                "signal_ts": str(row.signal_ts),
                "fill_date": row.fill_date,
                "fill_ts": str(row.fill_ts),
                "side": "buy" if row.fill.side == OrderSide.BUY else "sell",
                "quantity": row.fill.quantity,
                "price": row.fill.parts[0].price,
                "commission": row.fill.commission,
                "order_id": str(row.fill.order_id),
                "trade_id": str(row.fill.parts[0].trade_id),
            }
            for row in audited
        )
        for key, intent in sorted(strategy.pending.items()):
            strategy._audit(
                key, intent, None, None, status="unfilled", reason="run_ended"
            )
        equity = {day: strategy.equity[day] for day in closes}
        windows, _ = _performance(
            equity, closes, audited, None, carried_valuation_dates=set()
        )
        sleeves = tuple(
            {
                "recipe": name,
                "cash": sleeve.cash,
                "priority": strategy.priorities[name],
                "positions": {
                    key: Decimal(quantity)
                    for key, quantity in sorted(sleeve.shares.items())
                },
            }
            for name, sleeve in sorted(strategy.sleeves.items())
        )
        return ConfigStrategyResult(
            cash,
            strategy.cash,
            equity,
            positions,
            orders,
            total_positions,
            fills,
            tuple(strategy.attribution),
            sleeves,
            tuple(strategy.gaps),
            windows,
            account_metadata(account_type, margin),
            tuple(strategy.volume_audit),
            tuple(row for row in strategy.margin_carry if row.session >= start),
            "bar_volume" if enforce_volume else "unlimited",
            tuple(strategy.review_observations),
            input_manifest=session.manifest,
        )


def run_contract_strategy_backtest(initial, catalog, timeline, *, evidence=None):
    """Run explicit contract signals, reported fills and observations in strategy order."""
    from .portfolio_backtest import run_contract_portfolio_backtest

    return run_contract_portfolio_backtest(
        initial, catalog, timeline, evidence=evidence
    )
