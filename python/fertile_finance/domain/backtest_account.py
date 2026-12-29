"""Explicit USD equity margin and carrying costs for backtest simulation."""

from collections.abc import Mapping
from dataclasses import asdict, dataclass, fields
from datetime import date
from decimal import Decimal, localcontext
from fractions import Fraction
import re
from typing import Hashable, TypeVar

from .capital import notional, require_cash_model
from ..core.research_decimal import EXACT_RESEARCH_CONTEXT
from ..data_layer.research_catalog import ResearchError


_Instrument = TypeVar("_Instrument", bound=Hashable)
_DECIMAL = re.compile(r"(?:0|[1-9][0-9]*)(?:\.[0-9]+)?")
_CARRY_MODEL = "calendar_days_act_365_prior_close_half_up_usd_cent"


@dataclass(frozen=True)
class MarginParameters:
    initial_margin_rate: Decimal
    maintenance_margin_rate: Decimal
    financing_annual_rate: Decimal
    short_borrow_annual_rate: Decimal
    max_leverage: Decimal

    def __post_init__(self):
        for field in fields(self):
            value = getattr(self, field.name)
            if not isinstance(value, Decimal) or not value.is_finite() or value < 0:
                raise ResearchError(
                    "invalid_margin_parameter",
                    f"{field.name} must be a finite nonnegative Decimal",
                )
        if not 0 < self.initial_margin_rate <= 1:
            raise ResearchError(
                "invalid_margin_parameter", "initial_margin_rate must be in (0, 1]"
            )
        if self.maintenance_margin_rate > self.initial_margin_rate:
            raise ResearchError(
                "invalid_margin_parameter",
                "maintenance_margin_rate must not exceed initial_margin_rate",
            )
        if self.max_leverage == 0:
            raise ResearchError(
                "invalid_margin_parameter", "max_leverage must be positive"
            )


def account_parameters(
    account_type: str,
    margin: object,
) -> MarginParameters | None:
    if account_type == "cash":
        if margin is not None:
            raise ResearchError(
                "invalid_account_type",
                "Margin parameters require account_type='margin'",
            )
        return None
    if account_type != "margin":
        raise ResearchError(
            "invalid_account_type", "account_type must be cash or margin"
        )
    if isinstance(margin, MarginParameters):
        return margin
    if margin is not None and not isinstance(margin, Mapping):
        raise ResearchError(
            "invalid_margin_parameter", "margin must contain explicit named parameters"
        )
    supplied = {} if margin is None else margin
    names = [field.name for field in fields(MarginParameters)]
    missing = [name for name in names if supplied.get(name) is None]
    if missing:
        raise ResearchError(
            "missing_margin_parameters",
            "Missing margin parameters: " + ", ".join(missing),
        )
    if supplied.keys() - set(names):
        raise ResearchError(
            "invalid_margin_parameter", "Unexpected margin parameter names"
        )
    values = {}
    for name in names:
        value = supplied[name]
        if isinstance(value, str) and _DECIMAL.fullmatch(value):
            value = Decimal(value)
        if not isinstance(value, Decimal):
            raise ResearchError(
                "invalid_margin_parameter", f"{name} must be an exact decimal"
            )
        values[name] = value
    return MarginParameters(**values)


def account_metadata(account_type: str, margin: MarginParameters | None) -> dict:
    if margin is None:
        return {"account_type": account_type}
    return {
        "account_type": account_type,
        "margin": asdict(margin),
        "carry_model": _CARRY_MODEL,
    }


@dataclass(frozen=True)
class MarginStatus:
    equity: Decimal
    gross_exposure: Decimal
    required_equity: Decimal
    reason: str | None

    @property
    def satisfied(self) -> bool:
        return self.reason is None


def margin_status(
    margin: MarginParameters,
    cash: Decimal,
    positions: Mapping[_Instrument, Decimal | int],
    prices: Mapping[_Instrument, Decimal],
    *,
    initial: bool,
) -> MarginStatus:
    with localcontext(EXACT_RESEARCH_CONTEXT):
        for instrument in positions:
            require_cash_model(instrument)
        values = [
            notional(quantity, prices[key])
            for key, quantity in positions.items()
            if quantity
        ]
        equity = cash + sum(values, Decimal(0))
        gross = sum((abs(value) for value in values), Decimal(0))
        rate = margin.initial_margin_rate if initial else margin.maintenance_margin_rate
        # Direct Python callers can supply more significant digits than the
        # compiled plan's decimal grammar. Keep the required amount exact.
        precision = max(
            len(gross.as_tuple().digits) + len(rate.as_tuple().digits),
            len(equity.as_tuple().digits) + len(margin.max_leverage.as_tuple().digits),
        )
        with localcontext(EXACT_RESEARCH_CONTEXT, prec=precision):
            required = gross * rate
            leverage_notional = equity * margin.max_leverage if initial else None
        reason = None
        if equity < required:
            reason = (
                "insufficient_initial_margin"
                if initial
                else "insufficient_maintenance_margin"
            )
        elif leverage_notional is not None and gross > leverage_notional:
            reason = "max_leverage_exceeded"
        return MarginStatus(equity, gross, required, reason)


@dataclass(frozen=True)
class MarginCarryCosts:
    financing: Decimal
    short_borrow: Decimal

    @property
    def total(self) -> Decimal:
        with localcontext(EXACT_RESEARCH_CONTEXT):
            return self.financing + self.short_borrow


@dataclass(frozen=True)
class MarginCarryAudit:
    session: date
    costs: MarginCarryCosts


def _carry_charge(balance: Decimal, rate: Decimal, elapsed_days: int) -> Decimal:
    # Round exact rational cents only once, including on ACT/365 ties.
    cents = Fraction(balance) * Fraction(rate) * elapsed_days * 100 / 365
    whole, remainder = divmod(cents.numerator, cents.denominator)
    return Decimal(whole + (2 * remainder >= cents.denominator)).scaleb(-2)


def carry_costs(
    margin: MarginParameters,
    cash: Decimal,
    positions: Mapping[_Instrument, Decimal | int],
    prices: Mapping[_Instrument, Decimal],
    elapsed_days: int,
) -> MarginCarryCosts:
    if type(elapsed_days) is not int or elapsed_days < 0:
        raise ValueError("Margin carry requires nonnegative calendar days")
    with localcontext(EXACT_RESEARCH_CONTEXT):
        debit = max(Decimal(0), -cash)
        short_value = sum(
            (
                -quantity * prices[key]
                for key, quantity in positions.items()
                if quantity < 0
            ),
            Decimal(0),
        )
        return MarginCarryCosts(
            _carry_charge(debit, margin.financing_annual_rate, elapsed_days),
            _carry_charge(short_value, margin.short_borrow_annual_rate, elapsed_days),
        )
