"""FIFO clearing for evidence-bound decisions. No wire or account credentials here."""

from __future__ import annotations

from dataclasses import asdict, dataclass, field, replace
from decimal import Decimal, localcontext
from typing import Any

from ..core.contract_spec import (
    ContractSpec,
    MONEY,
    Unverified,
    amount,
    fingerprint,
    require,
    time_ns,
)
from .capital import (
    RULES,
    ZERO,
    Fee,
    Fx,
    Limits,
    Margin,
    Pending,
    Quote,
    effective,
    notional,
    supported,
)

D = Decimal


@dataclass(frozen=True, kw_only=True)
class Order:
    id: str
    sleeve: str
    contract_id: str
    version: str
    target: int
    quote: Quote
    fx: Fx
    fee: Fee
    stress_per_unit: Decimal
    stop: Decimal | None = None
    multiplier: Decimal | None = None
    reduce_only: bool = False


@dataclass(frozen=True, kw_only=True)
class Event:
    id: str
    kind: str
    now: int
    session: str
    order: Order | None = None
    order_id: str = ""
    contract_id: str = ""
    version: str = ""
    quantity: int = 0
    price: Decimal | None = None
    fee: Decimal = ZERO
    fx: Fx | None = None
    evidence: str = ""
    invalid: str = ""
    cash: Decimal = ZERO
    margin: Margin | None = None

    def candidate(self):
        return fingerprint(asdict(replace(self, margin=None)))


@dataclass
class Lot:
    quantity: int
    price: Decimal
    fx: Decimal


@dataclass
class Reservation:
    order: Order
    signed: int
    price: Decimal
    fx: Decimal
    point: Decimal
    placed_ns: int
    filled: int = 0
    fees: Decimal = ZERO

    @property
    def leaves(self):
        return self.signed - self.filled

    @property
    def fee_left(self):
        return max(ZERO, self.order.fee.total(self.signed) - self.fees)


@dataclass
class Position:
    spec: ContractSpec
    mark: Decimal
    fx: Decimal
    lots: list[Lot] = field(default_factory=list)

    @property
    def units(self):
        return sum(lot.quantity for lot in self.lots)

    @property
    def basis(self):
        return sum(
            (
                notional(lot.quantity, lot.price, self.spec.point(), lot.fx)
                for lot in self.lots
            ),
            ZERO,
        )

    @property
    def exposure(self):
        return notional(self.units, self.mark, self.spec.point(), self.fx)

    @property
    def unrealized(self):
        if self.spec.asset != "future":
            return self.exposure - self.basis
        return sum(
            (
                notional(
                    lot.quantity, self.mark - lot.price, self.spec.point(), self.fx
                )
                for lot in self.lots
            ),
            ZERO,
        )

    def apply(self, qty, px, fx):
        pnl = currency = ZERO
        self.mark, self.fx = px, fx
        while qty and self.lots and qty * self.lots[0].quantity < 0:
            lot = self.lots[0]
            closed = min(abs(qty), abs(lot.quantity)) * (1 if lot.quantity > 0 else -1)
            pnl += notional(closed, px - lot.price, self.spec.point(), fx)
            if self.spec.asset != "future":
                currency += notional(closed, lot.price, self.spec.point(), fx - lot.fx)
            lot.quantity -= closed
            qty += closed
            if not lot.quantity:
                self.lots.pop(0)
        if qty:
            self.lots.append(Lot(qty, px, fx))
        return pnl, currency


@dataclass
class ClearingBook:
    account: str
    currency: str
    initial_cash: Decimal
    parent: Limits
    children: dict[str, Limits]
    strict: bool = True
    positions: dict[tuple[str, str], Position] = field(default_factory=dict)
    orders: dict[str, Reservation] = field(default_factory=dict)
    cash: Decimal = field(init=False)
    settled: Decimal = ZERO
    realized: Decimal = ZERO
    currency_pnl: Decimal = ZERO
    fees: Decimal = ZERO
    carry: Decimal = ZERO
    external: Decimal = ZERO
    initial: Decimal = ZERO
    maintenance: Decimal = ZERO
    available_cap: Decimal | None = None
    excess_cap: Decimal | None = None
    margin_status: str | None = None
    margin_expiry: int = 0
    margin_session: str = ""
    turnover: dict[str, Decimal] = field(default_factory=dict)
    day_start: dict[str, Decimal] = field(default_factory=dict)
    sleeve_pnl: dict[str, Decimal] = field(default_factory=dict)
    session: str = ""
    last_ns: int = 0
    quarantine: dict[str, str] = field(default_factory=dict)
    settlements: set[tuple[str, str]] = field(default_factory=set)
    simulated: bool = False
    margin_rule: str = ""
    margin_source: str = ""
    used_orders: set[str] = field(default_factory=set)
    fees_expected: Decimal = ZERO

    def __post_init__(self):
        self.cash = amount(self.initial_cash, positive=True)
        require(
            self.account
            and self.children
            and "" not in self.children
            and type(self.strict) is bool,
            "invalid_account",
        )

    def _reserved(self):
        return sum(
            (
                r.fee_left
                + (
                    r.price * r.fx * r.point * max(0, r.leaves)
                    if self.positions[r.order.sleeve, r.order.contract_id].spec.asset
                    != "future"
                    else ZERO
                )
                for r in self.orders.values()
            ),
            ZERO,
        )

    def _pnl(self, sleeve=""):
        return sum(
            (
                p.unrealized
                for (sid, _), p in self.positions.items()
                if not sleeve or sid == sleeve
            ),
            ZERO,
        ) + (
            self.sleeve_pnl.get(sleeve, ZERO)
            if sleeve
            else self.realized
            + self.settled
            + self.currency_pnl
            - self.fees
            + self.carry
        )

    def snapshot(self) -> dict[str, Any]:
        with localcontext(MONEY):
            equity = self.cash + sum(
                (
                    p.unrealized if p.spec.asset == "future" else p.exposure
                    for p in self.positions.values()
                ),
                ZERO,
            )
            require(
                equity - self.external - self.initial_cash == self._pnl(),
                "equity_mismatch",
            )
            reserved = self._reserved()
            available = self.cash - self.initial - reserved
            excess = equity - self.maintenance - reserved
            if self.available_cap is not None:
                available = min(available, self.available_cap - reserved)
            if self.excess_cap is not None:
                excess = min(excess, self.excess_cap - reserved)
            return dict(
                rules=RULES,
                account=self.account,
                currency=self.currency,
                cash=self.cash,
                reserved=reserved,
                initial=self.initial,
                maintenance=self.maintenance,
                available=available,
                excess=excess,
                equity=equity,
                realized=self.realized,
                settled=self.settled,
                unrealized=sum((p.unrealized for p in self.positions.values()), ZERO),
                fees=self.fees,
                fx_pnl=self.currency_pnl,
                external=self.external,
                carry=self.carry,
                net=self._pnl(),
                positions=[
                    dict(
                        sleeve=s,
                        id=key,
                        version=p.spec.version,
                        quantity=p.units,
                        basis=p.basis,
                        exposure=p.exposure,
                        mark=p.mark,
                        fx=p.fx,
                        lots=[asdict(x) for x in p.lots],
                    )
                    for (s, key), p in sorted(self.positions.items())
                    if p.units
                ],
                pending=[
                    dict(
                        id=i,
                        contract_id=r.order.contract_id,
                        version=r.order.version,
                        sleeve=r.order.sleeve,
                        leaves=r.leaves,
                        requested=r.signed,
                        placed_ns=r.placed_ns,
                        filled=r.filled,
                        request=fingerprint(asdict(r.order)),
                        limit=r.price,
                        fx=r.fx,
                        fee=r.fee_left,
                    )
                    for i, r in sorted(self.orders.items())
                ],
                margin_status=self.margin_status,
                margin_rule=self.margin_rule,
                margin_source=self.margin_source,
                available_cap=self.available_cap,
                excess_cap=self.excess_cap,
                fees_expected=self.fees_expected,
                last_ns=self.last_ns,
                day_start=dict(self.day_start),
                sleeve_pnl=dict(self.sleeve_pnl),
                settlements=sorted(self.settlements),
                consumed=fingerprint(sorted(self.used_orders)),
                margin_expiry=self.margin_expiry,
                margin_session=self.margin_session,
                turnover=dict(self.turnover),
                session=self.session,
                quarantine=dict(self.quarantine),
                comparable=not self.simulated
                and not self.quarantine
                and self.margin_status is None,
            )

    @property
    def portfolio(self):
        return fingerprint(self.snapshot())

    def _check_limits(self, order, delta, unit, stress):
        for scope, limits in (
            (order.sleeve, self.children[order.sleeve]),
            ("", self.parent),
        ):
            # Do not grant a spread offset between independently executable sleeves.
            gross = net_low = net_high = concentration = ZERO
            for (sid, cid), position in self.positions.items():
                if scope and sid != scope:
                    continue
                is_target = (sid, cid) == (order.sleeve, order.contract_id)
                base = position.units * (
                    unit
                    if is_target
                    else position.mark * position.fx * position.spec.point()
                )
                risk = [
                    r.leaves * r.price * r.point * r.fx
                    for r in self.orders.values()
                    if (r.order.sleeve, r.order.contract_id) == (sid, cid)
                ]
                if is_target:
                    risk.append(delta * unit)
                low = base + sum(min(ZERO, v) for v in risk)
                high = base + sum(max(ZERO, v) for v in risk)
                worst = max(abs(low), abs(high))
                gross += worst
                net_low += low
                net_high += high
                if cid == order.contract_id:
                    concentration += worst
            open_turnover = sum(
                (
                    abs(r.leaves) * r.price * r.fx * r.point
                    for r in self.orders.values()
                    if not scope or r.order.sleeve == scope
                ),
                ZERO,
            )
            limits.check(
                value=abs(delta) * unit,
                gross=gross,
                net=max(abs(net_low), abs(net_high)),
                concentration=concentration,
                turnover=self.turnover.get(scope, ZERO) + open_turnover,
                loss=max(ZERO, self.day_start.get(scope, ZERO) - self._pnl(scope)),
                stress=stress,
            )

    def _margin(self, event: Event, before: str, *, require_funds: bool):
        margin = event.margin
        if margin is None:
            raise Unverified("missing_margin")
        margin.verify(
            self.account,
            self.currency,
            before,
            event.candidate(),
            event.session,
            event.now,
            strict=self.strict,
        )
        require(
            margin.initial_before == self.initial
            and margin.maintenance_before == self.maintenance,
            "margin_conflict",
        )
        exposed = any(
            position.units and position.spec.asset == "future"
            for position in self.positions.values()
        ) or any(
            self.positions[o.order.sleeve, o.order.contract_id].spec.asset == "future"
            for o in self.orders.values()
        )
        require(
            not exposed or (margin.initial_after > 0 and margin.maintenance_after > 0),
            "invalid_margin",
        )
        if require_funds:
            cushion = self.parent.cushion
            if event.order is not None:
                cushion = max(cushion, self.children[event.order.sleeve].cushion)
            require(
                min(
                    margin.available_before,
                    margin.excess_before,
                    margin.worst_excess,
                    margin.worst_available,
                )
                >= cushion + self._reserved()
                and self.cash - margin.worst_initial >= cushion + self._reserved()
                and self.snapshot()["equity"] - margin.worst_maintenance
                >= cushion + self._reserved(),
                "insufficient_margin",
            )
        self.initial = margin.initial_after
        self.maintenance = margin.maintenance_after
        self.available_cap = margin.available_after
        self.excess_cap = margin.excess_after
        self.margin_rule = margin.rule
        self.margin_source = margin.source
        self.margin_expiry = margin.until
        self.margin_session = event.session
        self.simulated |= margin.source == "simulation"
        self.margin_status = (
            "margin_deficit"
            if min(
                margin.available_after,
                margin.excess_after,
                self.cash - self.initial,
                self.snapshot()["equity"] - self.maintenance,
            )
            < self._reserved()
            else None
        )

    def _reserve(self, event: Event, spec: ContractSpec, before: str):
        order = event.order
        if order is None:
            raise Unverified("missing_order")
        require(
            order.id
            and order.id not in self.used_orders
            and order.id not in self.orders
            and order.sleeve in self.children,
            "order_conflict",
        )
        require(
            order.version == spec.version and order.contract_id == spec.contract_id,
            "spec_conflict",
        )
        supported(spec)
        point = spec.point()
        require(
            order.multiplier is None
            or amount(order.multiplier, positive=True) == point,
            "instrument_multiplier_mismatch",
        )
        px = order.quote.price(spec, event.now)
        require(px > 0, "unsupported_price")
        fx = order.fx.checked(spec, self.currency, event.now)
        key = (order.sleeve, spec.contract_id)
        pos = self.positions.get(key)
        if pos is None or not pos.units:
            pos = Position(spec, px, fx)
            self.positions[key] = pos
        require(
            all(
                p.spec.version == spec.version
                for (_, cid), p in self.positions.items()
                if cid == spec.contract_id and p.units
            )
            and all(
                r.order.version == spec.version
                for r in self.orders.values()
                if r.order.contract_id == spec.contract_id
            ),
            "spec_conflict",
        )
        pending = tuple(
            Pending(r.order.id, r.leaves)
            for r in self.orders.values()
            if (r.order.sleeve, r.order.contract_id) == key
        )
        change = effective(order.target, pos.units, pending)
        require(
            order.target % spec.step == 0 and abs(order.target) < 2**63, "quantity_step"
        )
        self.used_orders.add(order.id)
        if not change.delta:
            return dict(target=order.target, delta=0, reason="already_covered")
        require(not pending, "in_flight_order_exists")
        # Never submit a reversal as a single risk-reducing instruction.
        delta = change.close or change.open
        reducing = bool(change.close)
        require(
            type(order.reduce_only) is bool and (not order.reduce_only or reducing),
            "not_reducing",
        )
        require(
            event.now < spec.market_end
            and (event.now < spec.open_end or reducing and order.reduce_only),
            "opening_cutoff",
        )
        require(not self.quarantine, "unreconciled_fill")
        if self.margin_status and not (
            self.margin_status == "stale_margin"
            and spec.asset == "future"
            and event.margin is not None
        ):
            require(reducing and order.reduce_only, "margin_block")
        require(abs(delta) <= order.quote.depth, "insufficient_depth")
        require(spec.asset == "future" or pos.units + delta >= 0, "unsupported_short")
        fee = order.fee.total(delta)
        unit = px * point * fx
        stress = amount(order.stress_per_unit)
        require(
            stress >= 0 and (reducing or spec.asset != "future" or stress > 0),
            "missing_stress",
        )
        if order.stop is not None:
            stress = max(
                stress, abs(px - spec.normalize(order.stop, event.now)) * point * fx
            )
        if not (reducing and order.reduce_only):
            self._check_limits(order, delta, unit, stress * abs(delta) + fee)
        self.fees_expected += fee
        self.orders[order.id] = Reservation(order, delta, px, fx, point, event.now)
        if spec.asset == "future":
            self._margin(event, before, require_funds=not reducing)
        elif not reducing:
            require(
                self.snapshot()["available"]
                >= max(self.parent.cushion, self.children[order.sleeve].cushion),
                "insufficient_cash",
            )
        return dict(
            target=order.target,
            delta=delta,
            remaining_target=change.delta - delta,
            worst_low=change.low,
            worst_high=change.high,
            notional=abs(delta) * unit,
            estimated_fee=fee,
            tick_value=spec.tick(px, event.now) * point * fx,
            stress=stress * abs(delta) + fee,
            raw_quote=order.quote.raw,
            normalized_price=px,
            point=point,
            fx=fx,
            risk="reduce" if reducing else "open",
            effective=change.expected,
            route=dict(
                contract_id=spec.contract_id,
                source_id=spec.source_id,
                version=spec.version,
                quantity=abs(delta),
                side="buy" if delta > 0 else "sell",
                limit=order.quote.raw,
            ),
        )

    def _fill(self, event: Event, spec: ContractSpec):
        r = self.orders.get(event.order_id)
        if r is None:
            raise Unverified("orphan_fill")
        qty = event.quantity
        require(
            r.order.version == event.version == spec.version
            and event.contract_id == r.order.contract_id == spec.contract_id,
            "fill_identity",
        )
        require(
            type(qty) is int
            and 0 < abs(qty) <= abs(r.leaves)
            and qty * r.leaves > 0
            and qty % spec.step == 0,
            "fill_quantity",
        )
        px = spec.normalize(amount(event.price), event.now)
        require(event.evidence, "fill_evidence")
        require(px > 0 and (px - r.price) * qty <= 0, "fill_price")
        if event.fx is None:
            raise Unverified("fx_evidence")
        fx = event.fx.checked(spec, self.currency, event.now)
        fee = amount(event.fee)
        require(fee >= 0, "invalid_fee")
        pos = self.positions[r.order.sleeve, spec.contract_id]
        pnl, currency = pos.apply(qty, px, fx)
        value = notional(qty, px, spec.point(), fx)
        self.cash += (pnl if spec.asset == "future" else -value) - fee
        self.realized += pnl
        self.currency_pnl += currency
        self.fees += fee
        self._attribute(r.order.sleeve, pnl + currency - fee)
        for scope in ("", r.order.sleeve):
            self.turnover[scope] = self.turnover.get(scope, ZERO) + abs(value)
        r.filled += qty
        r.fees += fee
        if not r.leaves:
            del self.orders[event.order_id]
        return dict(
            filled=qty,
            realized_delta=pnl,
            fx_delta=currency,
            fee=fee,
            amount=abs(value),
            raw_quote=event.price,
            normalized_price=px,
            fx=fx,
            point=spec.point(),
            slippage=notional(qty, px - r.price, spec.point(), fx),
        )

    def _attribute(self, sleeve, value):
        self.sleeve_pnl[sleeve] = self.sleeve_pnl.get(sleeve, ZERO) + value

    def _mark(self, event: Event, spec: ContractSpec):
        require(
            event.version == spec.version
            and event.contract_id == spec.contract_id
            and event.evidence,
            "mark_identity",
        )
        if event.fx is None:
            raise Unverified("fx_evidence")
        fx = event.fx.checked(spec, self.currency, event.now)
        px = spec.normalize(amount(event.price), event.now)
        settling = event.kind == "settlement"
        key = (spec.contract_id, event.session)
        if settling:
            require(
                spec.asset == "future" and key not in self.settlements,
                "duplicate_settlement",
            )
        variation = ZERO
        matching = [
            (s, p)
            for (s, c), p in self.positions.items()
            if c == spec.contract_id and p.units
        ]
        require(
            matching and all(p.spec.version == spec.version for _, p in matching),
            "mark_identity",
        )
        for sleeve, p in matching:
            p.mark = px
            p.fx = fx
            if settling:
                value = p.unrealized
                variation += value
                self._attribute(sleeve, value)
                for lot in p.lots:
                    lot.price, lot.fx = px, fx
        if settling:
            self.cash += variation
            self.settled += variation
            self.settlements.add(key)
        return dict(variation=variation)

    def apply(self, event: Event, spec: ContractSpec | None) -> dict[str, Any]:
        """Called on a transaction copy. Invalid broker facts are retained by the journal."""
        with localcontext(MONEY):
            require(
                event.id and event.session and time_ns(event.now) >= self.last_ns,
                "out_of_order",
            )
            before = self.portfolio
            if self.session != event.session:
                self.turnover.clear()
                self.day_start = {key: self._pnl(key) for key in ("", *self.children)}
                self.session = event.session
            self.last_ns = event.now
            if (
                self.initial
                and self.margin_status is None
                and (
                    self.margin_session != event.session
                    or event.now >= self.margin_expiry
                )
            ):
                self.margin_status = "stale_margin"
            details: dict[str, Any] = {}
            if event.kind == "cash" or event.kind in (
                "financing",
                "dividend",
                "borrow",
            ):
                require(event.evidence and event.margin is None, "cash_evidence")
                net = amount(event.cash)
                self.cash += net
                if event.kind == "cash":
                    self.external += net
                else:
                    self.carry += net
            elif event.kind == "margin":
                self._margin(event, before, require_funds=False)
            elif event.kind == "cancel":
                require(
                    event.order_id in self.orders and event.evidence,
                    "cancel_unconfirmed",
                )
                r = self.orders.pop(event.order_id)
                spec = self.positions[r.order.sleeve, r.order.contract_id].spec
                details["released_leaves"] = r.leaves
            elif event.kind in {"assignment", "exercise", "delivery"}:
                raise Unverified("unsupported_lifecycle")
            elif spec is None:
                raise Unverified("missing_spec")
            elif event.kind == "reserve":
                details = self._reserve(event, spec, before)
            elif event.kind == "fill":
                details = self._fill(event, spec)
            elif event.kind in ("mark", "settlement"):
                details = self._mark(event, spec)
            else:
                raise Unverified("unsupported_event")
            if (
                spec
                and spec.asset == "future"
                and event.kind in {"fill", "cancel", "settlement", "mark"}
            ):
                # A confirmed fact survives missing or stale margin evidence. Keep the
                # last freeze and stop further risk until a fresh snapshot arrives.
                try:
                    self._margin(event, before, require_funds=False)
                except Unverified as exc:
                    self.margin_status = str(exc)
            if (
                self.initial
                and not self.margin_status
                and min(self.snapshot()["available"], self.snapshot()["excess"]) < 0
            ):
                self.margin_status = "margin_deficit"
            return dict(
                event_id=event.id,
                kind=event.kind,
                status="applied",
                details=details,
                before=before,
                after=self.snapshot(),
            )
