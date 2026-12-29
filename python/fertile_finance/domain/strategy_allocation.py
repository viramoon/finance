"""Deterministic whole-share allocation under shared cash and exposure constraints."""

from collections import defaultdict
from dataclasses import dataclass
from fractions import Fraction
from heapq import heapify, heappop, heappush
from decimal import localcontext
from ..core.contract_spec import MONEY, amount
from .capital import require_cash_model, target


type Claim = tuple[str, str]  # instrument ID, recipe ID
type Uses = dict[Claim, list[tuple[int, Fraction]]]
type Shares = dict[Claim, int | Fraction]


@dataclass
class Limit:
    reason: str
    available: Fraction
    unit_costs: dict[Claim, Fraction]


def _shares(
    keys: list[Claim],
    claims: dict[Claim, int],
    prices: dict[str, Fraction],
    budgets: dict[str, Fraction],
    limits: list[Limit],
    uses: Uses,
) -> tuple[Shares, dict[Claim, str]]:
    """Allocate a single priority tier before rounding or spending capacity."""
    demand: dict[int, Fraction] = {}
    for key in keys:
        for index, cost in uses[key]:
            amount = claims[key] * cost
            demand[index] = demand[index] + amount if index in demand else amount
    # A limit that covers even the full requests cannot block a partial claim.
    capacity = {
        i: limits[i].available
        for i, total in demand.items()
        if total > limits[i].available
    }
    shares: Shares = {}
    blocked: dict[Claim, str] = {}
    if len(keys) == 1 or all(len(limits[i].unit_costs) == 1 for i in capacity):
        # No competition. Each claim can directly take its tightest bound.
        for key in keys:
            shares[key] = claims[key]
            for i, cost in uses[key]:
                if i in capacity and (bound := capacity[i] / cost) < shares[key]:
                    shares[key] = bound
                    blocked[key] = limits[i].reason
        return shares, blocked

    # Use absolute time within the tier. Every still-active claim grows at
    # its constant rate from t=0, so all claims of a recipe finish together.
    recipes: dict[str, list[Claim]] = defaultdict(list)
    for key in keys:
        recipes[key[1]].append(key)

    # Limits precede recipe completions. Equal-time limits are processed in
    # declaration order, preserving the first cause of a partial fill.
    events: list[tuple[Fraction, int]] = []
    members: dict[int, list[Claim]] = defaultdict(list)
    active: Shares = {}
    usage: dict[int, Fraction] = defaultdict(Fraction)
    if len(recipes) == 1:
        # Normalize this tier to finish at t=1. Demand already gives the
        # exact consumption rates, independent of this sole recipe's weight.
        active = {key: claims[key] for key in keys}
        usage = demand
        members[len(limits)] = keys
        events.append((Fraction(1), len(limits)))
    else:
        for i, (recipe, group) in enumerate(recipes.items(), len(limits)):
            if len(group) == 1:
                # A single instrument gets the entire recipe's spending rate.
                key = group[0]
                rate = budgets[recipe] / prices[key[0]]
                active[key] = rate
                finish = claims[key] / rate
            else:
                value = sum(claims[key] * prices[key[0]] for key in group)
                finish = value / budgets[recipe]
                for key in group:
                    active[key] = claims[key] / finish
            members[i] = group
            events.append((finish, i))
    for key in keys:
        for i, cost in uses[key]:
            if i in capacity:
                members[i].append(key)
                if len(recipes) > 1:
                    usage[i] += active[key] * cost
    events.extend((available / usage[i], i) for i, available in capacity.items())
    return _freeze(events, active, capacity, usage, members, uses, limits)


def _freeze(
    events: list[tuple[Fraction, int]],
    active: Shares,
    capacity: dict[int, Fraction],
    usage: dict[int, Fraction],
    members: dict[int, list[Claim]],
    uses: Uses,
    limits: list[Limit],
) -> tuple[Shares, dict[Claim, str]]:
    """Fix each claim at its first exhaustion or completion event."""
    shares: Shares = {}
    blocked: dict[Claim, str] = {}
    heapify(events)
    while active:
        time, index = heappop(events)
        if index in capacity:
            if not usage[index]:
                continue
            # Freezing contributors can only delay exhaustion. A stale time
            # is a lower bound, so only reprice it when it reaches the front.
            updated = capacity[index] / usage[index]
            if updated > time:
                heappush(events, (updated, index))
                continue

        for key in members[index]:
            rate = active.pop(key, None)
            if rate is None:
                continue
            amount = rate * time
            shares[key] = amount
            if index in capacity:
                blocked[key] = limits[index].reason
            # A singleton constraint has no other claim to reschedule.
            for i, cost in uses[key]:
                if i != index and i in capacity and len(members[i]) > 1:
                    capacity[i] -= amount * cost
                    usage[i] -= rate * cost
    return shares, blocked


def allocate(
    claims: dict[Claim, int],
    prices: dict[str, Fraction],
    priorities: dict[str, int],
    budgets: dict[str, Fraction],
    limits: list[Limit],
) -> tuple[dict[Claim, int], dict[Claim, str]]:
    """Fill claims by priority and budget weight, then round in stable ID order."""
    by_priority = defaultdict(list)
    uses = defaultdict(list)
    for key in sorted(claims):
        require_cash_model(key[0])
        by_priority[priorities[key[1]]].append(key)
    for i, limit in enumerate(limits):
        for key, unit_cost in limit.unit_costs.items():
            uses[key].append((i, unit_cost))

    admitted = {}
    reasons = {}

    def consume(key, quantity):
        for i, cost in uses[key]:
            limits[i].available -= quantity * cost
        admitted[key] = admitted.get(key, 0) + quantity

    for priority in sorted(by_priority):
        keys = by_priority[priority]
        shares, blocked = _shares(keys, claims, prices, budgets, limits, uses)
        # Reserve every floor before awarding a single extra share. The next
        # priority sees the actual whole-share cost, never the fractional one.
        for key in keys:
            consume(key, int(shares[key]))
        for key in keys:
            if shares[key] > admitted[key] and all(
                limits[i].available >= cost for i, cost in uses[key]
            ):
                consume(key, 1)
            if admitted[key] < claims[key]:
                reasons[key] = blocked.get(key, "whole_share_rounding")
    return admitted, reasons


def contract_target(spec, order, at, currency, capital, weight, *, kind, buffer):
    """Round a signed claim once, before testing exact portfolio candidates."""
    with localcontext(MONEY):
        price = order.quote.price(spec, at)
        fx = order.fx.checked(spec, currency, at)
        stop = spec.normalize(order.stop, at) if order.stop is not None else None
        return target(
            spec,
            price,
            fx,
            amount(capital, positive=True) * amount(weight),
            kind=kind,
            fee=order.fee,
            stop=stop,
            buffer=buffer,
        )
