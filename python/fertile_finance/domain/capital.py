"""Exact unit conversions for targets, orders, risk, execution and replay."""

from __future__ import annotations

from dataclasses import dataclass
from decimal import Decimal, localcontext
from fractions import Fraction

from ..core.contract_spec import (
    MONEY,
    SECOND,
    ContractSpec,
    Unverified,
    amount,
    require,
    time_ns,
)
from ..core.market_policy import FUTURES, REFERENCE_INDEX_ROOTS, POLICY

D = Decimal
ZERO = D(0)
ONE = D(1)
RULES = "capital.v1"


def notional(
    quantity,
    price,
    point: int | Decimal | Fraction = 1,
    fx: int | Decimal | Fraction = 1,
):
    """Inputs already checked by the boundary. Keep Fraction and Decimal exact."""
    return quantity * price * point * fx


def whole_units(budget, unit_value, step=1) -> int:
    require(type(step) is int and step > 0 and unit_value > 0, "unsupported_price")
    return int(Fraction(budget) / Fraction(unit_value) / step) * step


def require_cash_model(key: object):
    """Old equity engines must reject a dated leg even if a caller strips its venue."""
    raw = str(key).rsplit(".", 1)[0] if "." in str(key) else str(key)
    root, sep, tail = raw.partition("-")
    require(
        raw not in REFERENCE_INDEX_ROOTS
        and ":" not in raw
        and not (sep and (root in FUTURES or (tail.isdigit() and len(tail) in (6, 8)))),
        "unsupported_cash_model",
    )


@dataclass(frozen=True)
class Fee:
    per_unit: Decimal = ZERO
    minimum: Decimal = ZERO
    exchange: Decimal = ZERO

    def __post_init__(self):
        for x in (self.per_unit, self.minimum, self.exchange):
            require(amount(x) >= 0, "invalid_fee")

    def total(self, quantity: int) -> Decimal:
        with localcontext(MONEY):
            n = abs(quantity)
            return (
                (max(self.minimum, self.per_unit * n) + self.exchange * n)
                if n
                else ZERO
            )


@dataclass(frozen=True, kw_only=True)
class Quote:
    contract_id: str
    version: str
    currency: str
    unit: str
    product: str
    observed: int
    available: int
    raw: Decimal
    realtime: bool
    source_id: str
    authorization: str
    depth: int
    ttl_ns: int = 3 * SECOND

    def price(self, spec: ContractSpec, now: int) -> Decimal:
        require(
            self.contract_id == spec.contract_id
            and self.version == spec.version
            and self.source_id == spec.source_id,
            "quote_identity",
        )
        require(
            self.currency == spec.currency and self.unit == spec.unit, "quote_units"
        )
        require(
            self.realtime is True
            and self.authorization
            and self.product
            == {
                "stock": "EQUS.MINI",
                "etf": "EQUS.MINI",
                "future": "ibkr.l1",
                "option": "thetadata.nbbo",
            }.get(spec.asset),
            "quote_license",
        )
        require(type(self.depth) is int and 0 < self.depth <= 2**63 - 1, "quote_depth")
        require(
            type(self.ttl_ns) is int
            and 0 < self.ttl_ns <= 60 * SECOND
            and time_ns(self.observed)
            <= time_ns(self.available)
            <= time_ns(now)
            < self.observed + self.ttl_ns,
            "stale_quote",
        )
        require(
            spec.visible(now) and spec.visible(self.observed, known_at=now),
            "stale_spec",
        )
        return spec.normalize(self.raw, now)


@dataclass(frozen=True)
class Fx:
    source: str
    target: str
    rate: Decimal
    observed: int
    until: int
    evidence: str

    def checked(self, spec: ContractSpec, currency: str, now: int) -> Decimal:
        require(
            self.source == spec.currency
            and self.target == currency
            and self.evidence
            and time_ns(self.observed) <= now < time_ns(self.until),
            "fx_evidence",
        )
        if self.source == self.target:
            require(self.rate == 1, "fx_direction")
        return amount(self.rate, positive=True)


@dataclass(frozen=True)
class Target:
    raw: Fraction
    rounded: int
    units: int
    reason: str | None
    unit_value: Decimal


def target(
    spec: ContractSpec,
    price: Decimal,
    fx: Decimal,
    budget: Decimal,
    *,
    kind="notional",
    cash: Decimal | None = None,
    fee=Fee(),
    stop: Decimal | None = None,
    buffer: Decimal = ZERO,
) -> Target:
    """No inversion of a broker portfolio margin function. Evaluate those candidates separately."""
    with localcontext(MONEY):
        supported(spec)
        principal = (
            amount(price, positive=True) * spec.point() * amount(fx, positive=True)
        )
        budget = amount(budget)
        if kind == "stop":
            require(stop is not None and amount(buffer) >= 0, "stop_required")
            value = abs(price - amount(stop)) * spec.point() * fx + buffer
            require(value > 0, "stop_required")
        elif kind == "premium":
            require(spec.asset == "option" and budget >= 0, "unsupported_premium")
            value = principal
        else:
            require(kind == "notional" and spec.asset != "option", "budget_model")
            value = principal
        raw = Fraction(budget) / Fraction(value)
        rounded = whole_units(budget, value, spec.step)
        require(abs(rounded) < 2**63, "quantity_range")
        units = rounded
        reason = None
        if kind == "stop":
            units = min(abs(units), _affordable(abs(budget), value, fee, spec.step)) * (
                -1 if units < 0 else 1
            )
            if units != rounded:
                reason = "fees"
        if cash is not None and units > 0 and spec.asset in {"option", "stock", "etf"}:
            available = amount(cash)
            affordable = _affordable(available, principal, fee, spec.step)
            if units > affordable:
                units = affordable
                reason = "insufficient_cash"
        return Target(raw, rounded, units, reason, principal)


def _affordable(cash: Decimal, price: Decimal, fee: Fee, step: int) -> int:
    # Enforce BOTH the minimum and per-unit schedule without rounding either.
    return max(
        0,
        min(
            whole_units(cash - fee.minimum, price + fee.exchange, step),
            whole_units(cash, price + fee.per_unit + fee.exchange, step),
        ),
    )


@dataclass(frozen=True)
class Pending:
    id: str
    signed_leaves: int
    in_transit: int = 0

    def __post_init__(self):
        require(
            self.id
            and type(self.signed_leaves) is int
            and type(self.in_transit) is int
            and self.signed_leaves * self.in_transit >= 0,
            "pending_quantity",
        )


@dataclass(frozen=True)
class Change:
    expected: int
    delta: int
    low: int
    high: int
    close: int
    open: int


def effective(target_qty: int, held: int, pending: tuple[Pending, ...] = ()) -> Change:
    """Transit is confirmed executed but not yet in held. Leaves exclude it."""
    require(type(target_qty) is int and type(held) is int, "invalid_quantity")
    require(len({p.id for p in pending}) == len(pending), "duplicate_pending")
    fixed = held + sum(p.in_transit for p in pending)
    expected = fixed + sum(p.signed_leaves for p in pending)
    change = target_qty - expected
    possible = [p.signed_leaves for p in pending] + [change]
    close = 0
    if change * expected < 0:
        close = min(abs(change), abs(expected)) * (1 if change > 0 else -1)
    return Change(
        expected,
        change,
        fixed + sum(min(0, q) for q in possible),
        fixed + sum(max(0, q) for q in possible),
        close,
        change - close,
    )


@dataclass(frozen=True, kw_only=True)
class Margin:
    """Complete account before/after evidence for exactly one proposed transition."""

    account: str
    currency: str
    portfolio: str
    candidate: str
    session: str
    rule: str
    source: str
    valid_from: int
    available: int
    until: int
    initial_before: Decimal
    maintenance_before: Decimal
    initial_after: Decimal
    maintenance_after: Decimal
    available_before: Decimal
    available_after: Decimal
    excess_before: Decimal
    excess_after: Decimal
    worst_initial: Decimal
    worst_maintenance: Decimal
    worst_available: Decimal
    worst_excess: Decimal

    def verify(self, account, currency, portfolio, candidate, session, now, *, strict):
        require(
            self.source in {"what_if", "historical_rule", "simulation"} and self.rule,
            "margin_source",
        )
        require(not strict or self.source != "simulation", "simulation_only")
        require(
            self.account == account
            and self.currency == currency
            and self.portfolio == portfolio
            and self.candidate == candidate
            and self.session == session,
            "margin_scope",
        )
        require(
            max(time_ns(self.valid_from), time_ns(self.available))
            <= now
            < time_ns(self.until),
            "stale_margin",
        )
        for value in (
            self.initial_before,
            self.initial_after,
            self.maintenance_before,
            self.maintenance_after,
            self.worst_initial,
            self.worst_maintenance,
        ):
            require(amount(value) >= 0, "invalid_margin")
        for value in (
            self.available_before,
            self.available_after,
            self.excess_before,
            self.excess_after,
            self.worst_available,
            self.worst_excess,
        ):
            amount(value)
        require(
            self.worst_initial >= self.initial_after
            and self.worst_maintenance >= self.maintenance_after
            and self.worst_available <= self.available_after
            and self.worst_excess <= self.excess_after,
            "margin_conflict",
        )


@dataclass(frozen=True, kw_only=True)
class Limits:
    per_order: Decimal
    gross: Decimal
    net: Decimal
    per_contract: Decimal
    turnover: Decimal
    daily_loss: Decimal
    stress: Decimal
    cushion: Decimal = ZERO

    def __post_init__(self):
        for value in (
            self.per_order,
            self.gross,
            self.net,
            self.per_contract,
            self.turnover,
            self.daily_loss,
            self.stress,
        ):
            amount(value, positive=True)
        require(amount(self.cushion) >= 0, "invalid_cushion")

    def check(
        self,
        *,
        value: Decimal,
        gross: Decimal,
        net: Decimal,
        concentration: Decimal,
        turnover: Decimal,
        loss: Decimal,
        stress: Decimal,
    ):
        for actual, maximum, reason in (
            (value, self.per_order, "order_limit"),
            (gross, self.gross, "gross_limit"),
            (abs(net), self.net, "net_limit"),
            (concentration, self.per_contract, "concentration_limit"),
            (turnover + value, self.turnover, "turnover_limit"),
            (loss, self.daily_loss, "daily_loss"),
            (stress, self.stress, "stress_limit"),
        ):
            require(actual <= maximum, reason)


def supported(spec: ContractSpec):
    if spec.asset in {"index", "fop"}:
        raise Unverified("unsupported_asset")
    if spec.asset == "option":
        require(
            spec.series == "standard"
            and spec.settlement == "physical"
            and spec.exercise == "american"
            and POLICY["aliases"].get(spec.root, spec.root) not in REFERENCE_INDEX_ROOTS
            and spec.underlying_id.startswith(("US.EQ.", "US.ETF."))
            and spec.scale == 1
            and spec.unit == "premium"
            and spec.currency == "USD"
            and spec.root == spec.trading_class
            and spec.multiplier
            == spec.exercise_multiplier
            == spec.deliverable_shares
            == 100
            and spec.deliverable_cash == 0,
            "unsupported_option",
        )
    if spec.asset == "future":
        require(
            FUTURES[spec.root].get("risk") == "linear"
            and spec.unit == "points"
            and spec.scale == 1,
            "unsupported_risk_model",
        )
        require(
            spec.settlement in {"physical", "cash"}
            and (
                spec.settlement == "cash"
                or (
                    spec.notice_ns is not None
                    and spec.delivery_ns is not None
                    and spec.broker_close_ns is not None
                )
            ),
            "delivery_evidence",
        )
    spec.point()
