"""Generate close-time StrategyBundle targets from explicit state snapshots."""

from collections import Counter, OrderedDict, defaultdict
from collections.abc import Callable, Mapping
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, localcontext
from fractions import Fraction
from graphlib import TopologicalSorter
from typing import TYPE_CHECKING

from ..core.portfolio_contracts import DataGap
from ..core.research_decimal import EXACT_RESEARCH_CONTEXT
from ..core.research_errors import ResearchError
from ..core.contract_spec import require, amount
from .contract_ledger import Event
from .capital import whole_units, require_cash_model
from .strategy_allocation import Claim, Limit, allocate
from .strategy_indicators import IndicatorEvaluator, RustIndicatorEvaluator
from .strategy_plan import BUNDLE_PLAN_VERSION, CASH_RISK, SHORT_ALLOCATOR, plan_decimal

if TYPE_CHECKING:
    from nautilus_trader.model.data import Bar


@dataclass(frozen=True, slots=True)
class SleeveState:
    """Virtually attributed holdings, their holding age, and this session's exits."""

    shares: Mapping[str, int]
    sessions_held: Mapping[str, int]
    exited: frozenset[str]


@dataclass(frozen=True, slots=True)
class BundleSession:
    """The bars, membership and portfolio snapshot visible at a session close."""

    day: date
    open_ts: int
    ts_event: int
    bars: Mapping[str, "Bar"]
    members: frozenset[str]
    cash: Decimal
    sleeves: Mapping[str, SleeveState]
    pending_reductions: Mapping[Claim, int]
    emit: bool


@dataclass(frozen=True, slots=True)
class BundleSignal:
    """Absolute per-sleeve targets before execution-time pricing and allocation."""

    equity: Decimal | None
    holdings: dict[Claim, int]
    targets: dict[Claim, int]
    reasons: dict[Claim, str]
    gaps: tuple[DataGap, ...]


@dataclass(frozen=True, slots=True)
class _SleeveRules:
    recipe: dict
    budget: Fraction
    priority: int
    maximum_gross: Fraction
    maximum_asset: Fraction
    cash_only: bool
    components: tuple[str, ...]
    factors: tuple[str, ...]


def mark_equity(cash, bars, members, holdings):
    for key in set(members) | set(holdings):
        require_cash_model(key)
    if any(shares and key not in bars for key, shares in holdings.items()):
        return None
    if not any(key in bars for key in members) and not any(holdings.values()):
        return None
    with localcontext(EXACT_RESEARCH_CONTEXT, prec=80):
        return cash + sum(
            shares * bars[key].close.as_decimal()
            for key, shares in holdings.items()
            if shares
        )


def reduction_quantity(current, change):
    if current * change >= 0:
        return 0
    return change if abs(change) <= abs(current) else -current


class BundleSignalEvaluator:
    """Keep indicator history and accept the portfolio state at each closed session."""

    def __init__(
        self,
        plan: dict,
        *,
        indicator_evaluator: IndicatorEvaluator | None = None,
        stopped: Callable[[], bool] | None = None,
        allow_margin: bool = False,
        capture_observations: bool = False,
    ):
        if plan.get("plan_version") != BUNDLE_PLAN_VERSION:
            raise ResearchError(
                "unsupported_strategy_plan",
                "Supply a trusted version 1 compiled strategy plan",
            )
        spec = plan["bundle"]["spec"]
        self.margin = spec["portfolio"].get("account_type") == "margin"
        if self.margin and not allow_margin:
            raise ResearchError(
                "unsupported_strategy_plan",
                "Margin StrategyBundles require backtest execution",
            )
        self.reentry = spec["policy"]["same_session_reentry"]
        self.factors = spec["factors"]
        self.modules = spec["modules"]
        self.capture_observations = capture_observations
        self.filter_counts: Counter[str] = Counter()
        self.allocation_counts: Counter[str] = Counter()
        self.indicator_evaluator = indicator_evaluator
        self.indicator_backend = (
            RustIndicatorEvaluator(stopped=stopped)
            if indicator_evaluator is None
            else None
        )
        # External observations also load compiler plans from a local file.
        # Reject malformed cyclic graphs before an observation traverses them.
        TopologicalSorter(
            {
                name: component.get("depends_on", ())
                for name, component in self.factors.items()
            }
        ).prepare()
        self.history = {}
        self.session_times = OrderedDict()
        self.factor_values = {}
        self.factor_ranks: dict[Claim, int] = {}
        self.gross_cap = Fraction(plan_decimal(spec["portfolio"]["max_gross_weight"]))
        self.asset_cap = Fraction(
            plan_decimal(spec["portfolio"]["max_weight_per_asset"])
        )
        self.sleeves = {}
        for row in plan["sleeves"]:
            name = row["recipe"]
            recipe = spec["recipes"][name]
            budget = Fraction(plan_decimal(row["budget_weight"]))
            gross = budget * self.gross_cap if self.margin else budget
            risk_caps = [
                Fraction(plan_decimal(self.modules[key]["params"]["max_gross_weight"]))
                for key in recipe["risk"]
            ]
            sizing = self.modules.get(recipe.get("sizing"))
            cap = self.asset_cap if self.margin else Fraction(1)
            if sizing:
                cap = Fraction(plan_decimal(sizing["params"]["max_weight_per_asset"]))
            cash_only = any(
                self.modules[key]["use"] == CASH_RISK for key in recipe["risk"]
            )
            allocator = self.modules.get(recipe.get("allocator"))
            if (
                allocator
                and allocator["use"] == SHORT_ALLOCATOR
                and (not self.margin or cash_only)
            ):
                raise ResearchError(
                    "unsupported_strategy_plan",
                    "Short allocation requires a margin sleeve",
                )
            component_keys = [
                recipe[key]
                for key in ("entry", "exit", "sizing", "allocator")
                if key in recipe
            ]
            component_keys += recipe["filters"] + recipe["risk"]
            components = {self.modules[key]["use"] for key in component_keys}
            factor_ids = [
                self.modules[key]["params"]["factor"]
                for key in component_keys
                if "factor" in self.modules[key]["params"]
            ]
            audited_factors = set()
            while factor_ids:
                factor_id = factor_ids.pop()
                if factor_id in audited_factors:
                    continue
                audited_factors.add(factor_id)
                component = self.factors[factor_id]
                components.add(component["use"])
                factor_ids.extend(component.get("depends_on", ()))
            self.sleeves[name] = _SleeveRules(
                recipe,
                budget,
                row["priority"],
                min(gross, *risk_caps) if risk_caps else gross,
                cap,
                cash_only,
                tuple(sorted(components | {plan["execution"]})),
                tuple(sorted(audited_factors)),
            )
        self.priorities = {key: sleeve.priority for key, sleeve in self.sleeves.items()}
        self.budgets = {key: sleeve.budget for key, sleeve in self.sleeves.items()}
        self.required_factors = frozenset(
            factor
            for sleeve in self.sleeves.values()
            if sleeve.budget
            for factor in sleeve.factors
        )

    def close(self):
        if self.indicator_backend is not None:
            self.indicator_backend.close()

    def _update_history(self, session):
        bars = session.bars
        previous = self.history
        self.history = {
            key: previous.get(key, []) for key in session.members if key in bars
        }
        backend = self.indicator_backend
        for key, history in self.history.items():
            if backend is not None:
                backend.release_consumed(key, history, self.required_factors)
            history.append(bars[key])
        if backend is not None:
            for key in previous.keys() - self.history.keys():
                backend.discard(key)
            self.session_times[session.ts_event] = (session.day, session.open_ts)
            # Every retained history is a contiguous suffix ending at this close.
            depth = max(map(len, self.history.values()), default=0)
            while len(self.session_times) > depth:
                self.session_times.popitem(last=False)
        self.factor_values.clear()
        self.factor_ranks.clear()

    def observed_indicators(self, key: Claim) -> dict[str, Decimal | None]:
        instrument, recipe = key
        return {
            factor: self.factor_values[factor, instrument]
            for factor in self.sleeves[recipe].factors
            if (factor, instrument) in self.factor_values
        }

    def _value(self, factor, key):
        history = self.history.get(key)
        pending = [factor]
        # The compiler rejects cycles. Walk the dependency graph without using
        # the Python call stack and cache each observation for this close.
        while pending:
            current = pending.pop()
            cache_key = (current, key)
            if cache_key in self.factor_values:
                continue
            component = self.factors[current]
            dependencies = component.get("depends_on", ())
            unresolved = [
                dep for dep in dependencies if (dep, key) not in self.factor_values
            ]
            if history and unresolved:
                pending.append(current)
                pending.extend(reversed(unresolved))
                continue
            value = None
            if history and all(
                self.factor_values[dep, key] is not None for dep in dependencies
            ):
                if self.indicator_evaluator is not None:
                    value = self.indicator_evaluator(
                        history, component["use"], component["params"]
                    )
                elif self.indicator_backend is not None:
                    value = self.indicator_backend.value(
                        key,
                        current,
                        history,
                        component["use"],
                        component["params"],
                        component.get("output", "value"),
                        self.session_times,
                    )
                if value is not None and (
                    not isinstance(value, Decimal) or not value.is_finite()
                ):
                    raise ResearchError(
                        "invalid_factor",
                        "Configured indicator must return a finite Decimal or None",
                    )
            self.factor_values[cache_key] = value
        return self.factor_values[factor, key]

    def _filter_allows(self, recipe, bar):
        return bar is not None and all(
            not self.modules[key]["params"]["require_positive_volume"]
            or bar.volume.raw > 0
            for key in recipe["filters"]
        )

    def _entry_targets(self, sleeve, state, session, equity, *, recipe_id):
        recipe = sleeve.recipe
        exit_module = self.modules[recipe["exit"]]
        entry = self.modules[recipe["entry"]]
        targets, reasons = dict(state.shares), {}
        for key, shares in state.shares.items():
            if not shares:
                continue
            if exit_module["use"] == "exit.holding_sessions@1.0.0":
                exits = state.sessions_held[key] >= exit_module["params"]["sessions"]
            else:
                parameters = exit_module["params"]
                observed = self._value(parameters["factor"], key)
                exits = observed is not None and observed < plan_decimal(
                    parameters["threshold"]
                )
            if exits:
                targets[key], reasons[key] = 0, "recipe_exit"
            if key not in session.members:
                targets[key], reasons[key] = 0, "universe_exit"
            elif not exits:
                targets[key] += session.pending_reductions.get((key, recipe_id), 0)
        if equity is None:
            return targets, reasons
        parameters = entry["params"]
        threshold = plan_decimal(parameters["threshold"])
        bars = session.bars
        candidates = []
        for key in sorted(session.members):
            if state.shares.get(key) or (key in state.exited and not self.reentry):
                self.filter_counts["held_or_no_reentry"] += 1
                continue
            if not self._filter_allows(recipe, bars.get(key)):
                self.filter_counts["filter_blocked"] += 1
                continue
            observed = self._value(parameters["factor"], key)
            if observed is None:
                continue
            is_above = entry["use"] == "entry.above_when_flat@1.0.0"
            if (is_above and observed > threshold) or (
                not is_above and observed < threshold
            ):
                candidates.append(key)
            else:
                self.filter_counts["threshold_miss"] += 1
        if candidates:
            held_value = sum(
                abs(shares) * Fraction(bars[key].close.as_decimal())
                for key, shares in targets.items()
                if shares
            )
            budget = max(
                Fraction(), Fraction(equity) * sleeve.maximum_gross - held_value
            )
            value = min(
                budget / len(candidates), Fraction(equity) * sleeve.maximum_asset
            )
            for key in candidates:
                targets[key] = whole_units(value, bars[key].close.as_decimal())
                if not targets[key]:
                    self.filter_counts["budget_too_small"] += 1
                reasons[key] = "recipe_entry"
        return targets, reasons

    def _weight_targets(self, sleeve, state, session, equity, *, recipe_id):
        targets, reasons = dict(state.shares), {}
        if equity is None:
            return targets, reasons
        recipe = sleeve.recipe
        allocator = self.modules[recipe["allocator"]]
        short = allocator["use"] == SHORT_ALLOCATOR
        parameters = allocator["params"]
        bars = session.bars
        values = {
            key: self._value(parameters["factor"], key)
            for key in sorted(session.members)
        }
        ranked = sorted(
            (key for key, value in values.items() if value is not None),
            key=values.__getitem__,
            reverse=not short,
        )
        eligible = []
        for key in ranked:
            if state.shares.get(key):
                eligible.append(key)
            elif key in state.exited and not self.reentry:
                self.filter_counts["held_or_no_reentry"] += 1
            elif self._filter_allows(recipe, bars[key]):
                eligible.append(key)
            else:
                self.filter_counts["filter_blocked"] += 1
        if self.capture_observations:
            self.factor_ranks.update(
                ((instrument, recipe_id), rank)
                for rank, instrument in enumerate(eligible, start=1)
            )
        selected = set(eligible[: parameters["top_n"]])
        if len(eligible) > len(selected):
            self.filter_counts["outside_rank"] += len(eligible) - len(selected)
        value = (
            Fraction(equity) * sleeve.maximum_gross / len(selected)
            if selected
            else Fraction()
        )
        for key in ranked:
            current = state.shares.get(key, 0)
            target = (
                whole_units(value, bars[key].close.as_decimal())
                if key in selected
                else 0
            )
            add_risk = self._filter_allows(recipe, bars[key]) and (
                key not in state.exited or self.reentry
            )
            if short:
                targets[key] = -target if add_risk else max(-target, current)
            else:
                targets[key] = target if add_risk else min(target, current)
            reasons[key] = "target_weight"
        return targets, reasons

    def limits(self, claims, prices, holdings, equity):
        equity = Fraction(equity)
        uses = {}
        by_asset = defaultdict(dict)
        by_sleeve = defaultdict(dict)
        for key in claims:
            instrument, recipe = key
            price = prices[instrument]
            uses[key] = price
            by_asset[instrument][key] = price
            by_sleeve[recipe][key] = price
        used_by_asset = defaultdict(Fraction)
        used_by_sleeve = defaultdict(Fraction)
        for (instrument, recipe), quantity in holdings.items():
            value = prices[instrument] * abs(quantity)
            used_by_asset[instrument] += value
            used_by_sleeve[recipe] += value
        limits = [
            Limit(
                "portfolio_gross_limit",
                max(Fraction(), equity * self.gross_cap - sum(used_by_asset.values())),
                uses,
            )
        ]
        for instrument in sorted(by_asset):
            limits.append(
                Limit(
                    "portfolio_asset_limit",
                    max(
                        Fraction(), equity * self.asset_cap - used_by_asset[instrument]
                    ),
                    by_asset[instrument],
                )
            )
        for recipe in sorted(by_sleeve):
            sleeve = self.sleeves[recipe]
            limits.append(
                Limit(
                    "sleeve_gross_limit",
                    max(
                        Fraction(),
                        equity * sleeve.maximum_gross - used_by_sleeve[recipe],
                    ),
                    by_sleeve[recipe],
                )
            )
            if self.margin or sleeve.maximum_asset < 1:
                for key in by_sleeve[recipe]:
                    limit = (
                        equity * sleeve.maximum_asset
                        - abs(holdings.get(key, 0)) * uses[key]
                    )
                    limits.append(
                        Limit(
                            "sleeve_asset_limit",
                            max(Fraction(), limit),
                            {key: uses[key]},
                        )
                    )
        return limits

    def cash_targets(
        self, session: BundleSession, signal: BundleSignal
    ) -> dict[Claim, int]:
        """Size new long exposure at the close, without changing the raw signal."""
        if self.margin:
            raise ValueError("Cash execution requires a cash portfolio")
        self.allocation_counts.clear()
        # evaluate() already applied exits, pending reductions and any reductions
        # required by the caps. Only the retained shares use capacity at this point.
        retained = {
            key: min(held, signal.targets.get(key, held))
            for key, held in signal.holdings.items()
        }
        additions = {
            key: target - signal.holdings.get(key, 0)
            for key, target in signal.targets.items()
            if target > signal.holdings.get(key, 0)
        }
        if not additions:
            return signal.targets

        result = {key: retained.get(key, 0) for key in signal.targets}
        if signal.equity is None:
            return result

        prices = {
            instrument: Fraction(session.bars[instrument].close.as_decimal())
            for instrument in {key[0] for key in retained.keys() | additions.keys()}
        }
        admitted, blocks = allocate(
            additions,
            prices,
            self.priorities,
            self.budgets,
            self.limits(additions, prices, retained, signal.equity),
        )
        self.allocation_counts.update(blocks.values())
        for key, shares in admitted.items():
            result[key] += shares
        return result

    def evaluate(self, session: BundleSession) -> BundleSignal:
        self.filter_counts.clear()
        day, bars, members = session.day, session.bars, session.members
        holdings = {
            (key, recipe): shares
            for recipe, state in session.sleeves.items()
            for key, shares in state.shares.items()
            if shares
        }
        held = defaultdict(int)
        for (instrument, _), shares in holdings.items():
            held[instrument] += shares
        equity = mark_equity(session.cash, bars, members, held)
        if self.margin and any(instrument not in bars for instrument, _ in holdings):
            equity = None
        self._update_history(session)
        if not session.emit:
            return BundleSignal(equity, holdings, {}, {}, ())

        gaps = []
        for key in sorted(members | held.keys()):
            if key not in bars:
                gaps.append(
                    DataGap(
                        day, key, "valuation_price" if key in held else "missing_price"
                    )
                )
            elif bars[key].volume.raw == 0:
                gaps.append(DataGap(day, key, "zero_volume"))

        targets, reasons = {}, {}
        for recipe, sleeve in self.sleeves.items():
            state = session.sleeves[recipe]
            if not sleeve.budget:
                # An external snapshot may still hold shares after the budget
                # has been set to zero. Exits don't need marks or allocation.
                target = dict.fromkeys(state.shares, 0)
                recipe_reasons = dict.fromkeys(state.shares, "sleeve_gross_limit")
            elif sleeve.recipe["type"] == "entry_exit":
                target, recipe_reasons = self._entry_targets(
                    sleeve, state, session, equity, recipe_id=recipe
                )
            else:
                target, recipe_reasons = self._weight_targets(
                    sleeve, state, session, equity, recipe_id=recipe
                )
            for key, shares in state.shares.items():
                if shares and key not in members:
                    target[key], recipe_reasons[key] = 0, "universe_exit"
            targets.update({(key, recipe): qty for key, qty in target.items()})
            reasons.update(
                {(key, recipe): reason for key, reason in recipe_reasons.items()}
            )

        # Apply reductions that remain outstanding before sizing any new risk.
        for key, reduction in session.pending_reductions.items():
            combine = min if reduction < 0 else max
            targets[key] = combine(targets[key], holdings[key] + reduction)
        retained = {
            key: min(abs(qty), abs(holdings[key]))
            for key, qty in targets.items()
            if qty and qty * holdings.get(key, 0) > 0
        }
        if equity is not None and retained:
            prices = {
                key: Fraction(bar.close.as_decimal()) for key, bar in bars.items()
            }
            allowed, limits = allocate(
                retained,
                prices,
                self.priorities,
                self.budgets,
                self.limits(retained, prices, {}, equity),
            )
            for key, reason in limits.items():
                targets[key], reasons[key] = (
                    (allowed[key] if targets[key] > 0 else -allowed[key]),
                    reason,
                )

        for key in sorted(
            {key for (_, key), value in self.factor_values.items() if value is None}
        ):
            gaps.append(DataGap(day, key, "missing_factor"))
        return BundleSignal(equity, holdings, targets, reasons, tuple(gaps))


@dataclass(frozen=True, kw_only=True)
class ContractSignal:
    """Explicit target model for the contract event runner. The ticket carries no quantity."""

    request: Event
    capital: Decimal
    weight: Decimal
    model: str
    buffer: Decimal = Decimal(0)

    def __post_init__(self):
        require(
            self.request.kind == "reserve"
            and self.request.order is not None
            and self.request.order.target == 0
            and self.request.margin is None,
            "signal_ticket",
        )
        amount(self.capital, positive=True)
        require(
            abs(amount(self.weight)) <= 1 and amount(self.buffer) >= 0, "signal_budget"
        )
        require(self.model in {"notional", "stop", "premium"}, "budget_model")
