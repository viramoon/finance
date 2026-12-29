"""Portfolio-level event backtest for actual contracts and explicit broker evidence."""

from __future__ import annotations

from collections.abc import Callable, Iterable
from dataclasses import asdict, dataclass, replace
from decimal import Decimal, localcontext
from typing import Any
import json

from ..core.contract_spec import MONEY, Unverified, canonical, fingerprint, require
from ..data_layer.contract_catalog import ContractCatalog
from ..domain.capital import Fx, Margin, Quote
from ..domain.contract_ledger import ClearingBook, Event
from ..domain.strategy_allocation import contract_target
from ..domain.strategy_signals import ContractSignal
from .contract_account import step


type Evidence = Callable[[str, Event], Margin | None]


@dataclass(frozen=True, kw_only=True)
class Crossing:
    """An executable side observed after the decision. Depth is remaining at this tick."""

    id: str
    session: str
    now: int
    order_id: str
    side: str
    quote: Quote
    fx: Fx
    latency_ns: int
    evidence: str

    def match(self, book: ClearingBook, catalog: ContractCatalog) -> Event:
        r = book.orders.get(self.order_id)
        if r is None:
            raise Unverified("missing_reservation")
        spec = catalog.unique(self.now, contract_id=r.order.contract_id)
        require(
            self.evidence
            and spec.version == r.order.version
            and self.now < spec.market_end,
            "match_identity",
        )
        require(
            type(self.latency_ns) is int
            and self.latency_ns >= 0
            and self.quote.observed >= r.placed_ns + self.latency_ns,
            "execution_latency",
        )
        price = self.quote.price(spec, self.now)
        require(
            price > 0
            and self.side == ("ask" if r.leaves > 0 else "bid")
            and (price - r.price) * r.leaves <= 0,
            "not_crossed",
        )
        self.fx.checked(spec, book.currency, self.now)
        size = min(abs(r.leaves), self.quote.depth) // spec.step * spec.step
        require(size > 0, "insufficient_depth")
        qty = size if r.leaves > 0 else -size
        with localcontext(MONEY):
            # Minimum once per order. Later fills pay only the incremental schedule.
            fee = max(Decimal(0), r.order.fee.total(r.filled + qty) - r.fees)
        return Event(
            id=self.id,
            kind="fill",
            now=self.now,
            session=self.session,
            order_id=self.order_id,
            contract_id=spec.contract_id,
            version=spec.version,
            quantity=qty,
            price=self.quote.raw,
            fx=self.fx,
            fee=fee,
            evidence=self.evidence,
        )


@dataclass(frozen=True)
class ContractResult:
    events: list[Event]
    receipts: list[dict[str, Any]]
    sizing: list[dict[str, Any]]
    skipped: list[dict[str, Any]]
    final: ClearingBook

    @property
    def comparable(self):
        return (
            bool(self.receipts)
            and not self.skipped
            and all(
                row["status"] == "applied" and row["after"]["comparable"]
                for row in self.receipts
            )
        )


def _with_evidence(book, event, evidence: Evidence | None):
    if evidence is None or event.margin is not None:
        return event
    return replace(event, margin=evidence(book.portfolio, event))


def allocate_signal(
    book: ClearingBook,
    catalog: ContractCatalog,
    signal: ContractSignal,
    evidence: Evidence | None,
):
    event = signal.request
    order = event.order
    if order is None:
        raise Unverified("missing_order")
    spec = catalog.unique(event.now, contract_id=order.contract_id)
    require(spec.version == order.version, "spec_conflict")
    plan = contract_target(
        spec,
        order,
        event.now,
        book.currency,
        signal.capital,
        signal.weight,
        kind=signal.model,
        buffer=signal.buffer,
    )
    held = book.positions.get((order.sleeve, spec.contract_id))
    position = held.units if held else 0
    desired = plan.units
    # Size only new exposure. Never shrink a requested reduction into an opening.
    smallest = (
        abs(position) + spec.step
        if position * desired >= 0 and abs(desired) > abs(position)
        else abs(desired)
    )
    sign = -1 if desired < 0 else 1
    rejected = {}
    audit = dict(
        event_id=event.id,
        contract=spec.contract_id,
        version=spec.version,
        model=signal.model,
        weight=signal.weight,
        capital=signal.capital,
        unit_value=plan.unit_value,
        raw=str(plan.raw),
        rounded=plan.rounded,
        reason=plan.reason,
        rejected=rejected,
    )
    first = None
    for i, n in enumerate(range(abs(desired), smallest - 1, -spec.step)):
        require(i < 4096, "candidate_budget")
        request = replace(event, order=replace(order, target=n * sign))
        request = _with_evidence(book, request, evidence)
        if first is None:
            first = request
        _, result = step(book, request, catalog)
        if result["status"] == "applied":
            return request, dict(audit, accepted=n * sign)
        reason = result["details"]["reason"]
        rejected[str(n * sign)] = reason
        if reason not in {
            "order_limit",
            "gross_limit",
            "net_limit",
            "concentration_limit",
            "turnover_limit",
            "stress_limit",
            "insufficient_depth",
            "insufficient_margin",
            "insufficient_cash",
            "missing_margin",
        }:
            break
    # Keep a failed risk decision in the event log, including its reason.
    if first is None:
        raise Unverified("quantity_range")
    return first, dict(audit, accepted=None)


def run_contract_portfolio_backtest(
    initial: ClearingBook,
    catalog: ContractCatalog,
    timeline: Iterable[ContractSignal | Crossing | Event],
    *,
    evidence: Evidence | None = None,
) -> ContractResult:
    book = initial
    seen = {}
    events = []
    receipts = []
    sizing = []
    skipped = []
    for item in timeline:
        base = item.request if isinstance(item, ContractSignal) else item
        key = base.id
        source = fingerprint(asdict(item))
        require(key not in seen or seen[key] == source, "conflicting_event")
        if key in seen:
            continue
        seen[key] = source
        try:
            if isinstance(item, ContractSignal):
                event, plan = allocate_signal(book, catalog, item, evidence)
                sizing.append(plan)
            else:
                event = (
                    item.match(book, catalog) if isinstance(item, Crossing) else item
                )
                event = _with_evidence(book, event, evidence)
        except Unverified as exc:
            skipped.append(
                dict(event_id=key, session=base.session, now=base.now, reason=str(exc))
            )
            continue
        book, result = step(book, event, catalog)
        events.append(event)
        receipts.append(json.loads(canonical(result)))
        if result["status"] != "applied" or not result["after"]["comparable"]:
            skipped.append(
                dict(
                    event_id=key,
                    session=event.session,
                    now=event.now,
                    reason=result["details"].get("reason")
                    or book.margin_status
                    or "no_comparable_evidence",
                )
            )
    return ContractResult(events, receipts, sizing, skipped, book)
