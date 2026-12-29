"""Exact Decimal internal ledger from one Entity Account to Virtual Sub-Accounts.

All capital amounts, allocation ratios, share quantities, prices, reserved cash,
fees, PnL, and exposures use exact Decimal or int arithmetic. Floating-point
inputs are rejected across all ledger methods; research floating/tensor weights
may only cross into exact target intents through convert_research_weights_to_targets.
"""

from collections import deque
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from decimal import (
    Context,
    Decimal,
    InvalidOperation,
    ROUND_DOWN,
    ROUND_HALF_EVEN,
    localcontext,
)
import math
import re
from typing import Any

from ..core.market_policy import cash_instrument
from .capital import notional, whole_units, target
from .accounting import (
    ALIAS,
    ASSETS,
    MOVES,
    Instrument,
    Invalid,
    Position,
    fmt,
    label,
    stamp,
    unit,
)

ZERO = Decimal(0)
ONE = Decimal(1)
BPS_DIVISOR = Decimal(10_000)
MAX_MAGNITUDE = Decimal("1e30")
MIN_EXPONENT = -32
MAX_SHARE_ABS = 2**63 - 1
ENVIRONMENTS = frozenset({"simulate", "paper", "live"})
LEDGER_CONTEXT = Context(prec=64, rounding=ROUND_HALF_EVEN)
_PLAIN_DECIMAL = re.compile(
    r"[+-]?(?:0|[1-9]\d{0,34})(?:\.\d{1,32})?(?:[Ee][+-]?\d{1,2})?",
    re.ASCII,
)
_REF_TOKEN = re.compile(r"[A-Za-z0-9][A-Za-z0-9_./:@-]{0,78}", re.ASCII)


class LedgerError(ValueError):
    """Domain ledger failure carrying a fixed machine-readable reason code."""

    def __init__(self, code: str, detail: str | None = None) -> None:
        self.code = code
        self.detail = detail or code
        super().__init__(f"{code}: {detail}" if detail else code)


class OverAllocationError(LedgerError):
    """Raised when virtual sub-account allocations exceed entity verified capital."""

    def __init__(self, detail: str | None = None) -> None:
        super().__init__("over_allocation", detail)


class AllocationFloorError(LedgerError):
    """Raised when reducing an allocation breaches reserved cash or open positions."""

    def __init__(self, detail: str | None = None) -> None:
        super().__init__("allocation_below_committed", detail)


class TargetConversionError(LedgerError):
    """Raised when research weights fail finite, bound, sum, or lot checks."""


def reject_float(value: object, *, field: str = "value") -> None:
    if isinstance(value, float):
        raise TypeError(f"{field}: float is forbidden; pass Decimal, int, or str")
    if isinstance(value, bool):
        raise TypeError(f"{field}: bool is not a numeric value")


def exact_bool(value: object, *, field: str = "flag") -> bool:
    if type(value) is not bool:
        raise TypeError(f"{field}: expected a strict bool")
    return value


def require_mapping(value: object, *, field: str) -> Mapping[Any, Any]:
    if not isinstance(value, Mapping):
        raise TypeError(f"{field}: expected a mapping")
    return value


def exact_int(
    value: object,
    *,
    field: str = "value",
    min_value: int | None = None,
    max_value: int | None = None,
) -> int:
    reject_float(value, field=field)
    if type(value) is not int:
        raise TypeError(f"{field}: expected int")
    if min_value is not None and value < min_value:
        raise LedgerError("invalid_integer", f"{field} must be >= {min_value}")
    if max_value is not None and value > max_value:
        raise LedgerError("invalid_integer", f"{field} must be <= {max_value}")
    return value


def exact_decimal(
    value: object,
    *,
    field: str = "value",
    allow_negative: bool = True,
    allow_zero: bool = True,
) -> Decimal:
    reject_float(value, field=field)
    if isinstance(value, Decimal):
        parsed = value
    elif type(value) is int:
        parsed = Decimal(value)
    elif isinstance(value, str):
        if not value or value != value.strip() or not _PLAIN_DECIMAL.fullmatch(value):
            raise LedgerError("invalid_decimal", f"{field}: invalid decimal string")
        try:
            parsed = Decimal(value)
        except InvalidOperation as exc:
            raise LedgerError("invalid_decimal", f"{field}: invalid decimal") from exc
    else:
        raise TypeError(f"{field}: expected Decimal, int, or decimal str")

    if (
        not parsed.is_finite()
        or parsed.copy_abs() >= MAX_MAGNITUDE
        or int(parsed.as_tuple().exponent) < MIN_EXPONENT
    ):
        raise LedgerError("invalid_decimal", f"{field}: out of supported decimal range")
    if not allow_negative and parsed < ZERO:
        raise LedgerError("negative_not_allowed", f"{field} must be >= 0")
    if not allow_zero and parsed == ZERO:
        raise LedgerError("zero_not_allowed", f"{field} must be non-zero")
    return ZERO if parsed == ZERO else parsed


def validate_account_alias(value: object, *, field: str = "account_id") -> str:
    if not isinstance(value, str) or not ALIAS.fullmatch(value):
        raise LedgerError("invalid_identifier", f"{field}: expected lowercase alias")
    try:
        label(value)
    except Invalid as exc:
        raise LedgerError("invalid_identifier", f"{field}: unsafe alias") from exc
    return value


def validate_ref(value: object, *, field: str = "ref") -> str:
    if not isinstance(value, str) or not _REF_TOKEN.fullmatch(value):
        raise LedgerError("invalid_reference", f"{field}: invalid reference token")
    try:
        label(value)
    except Invalid as exc:
        raise LedgerError("invalid_reference", f"{field}: unsafe reference") from exc
    return value


def validate_strategy_ref(value: object) -> str:
    """Composite references can exceed the limit on one opaque token."""
    if isinstance(value, str) and "@v" in value:
        ident, version = value.rsplit("@v", 1)
        if re.fullmatch(r"[a-z][a-z0-9_.-]{0,78}", ident) and re.fullmatch(
            r"[A-Za-z0-9][A-Za-z0-9_.-]{0,31}", version
        ):
            validate_ref(ident, field="strategy_id")
            validate_ref(version, field="strategy_version")
            return value
    return validate_ref(value, field="strategy_version_ref")


def validate_symbol(value: object, *, field: str = "symbol") -> str:
    if not isinstance(value, str):
        raise TypeError(f"{field}: expected symbol str")
    try:
        return label(value)
    except Invalid as exc:
        raise LedgerError("invalid_symbol", f"{field}: invalid symbol") from exc


def validate_currency(value: object, *, field: str = "currency") -> str:
    if not isinstance(value, str):
        raise TypeError(f"{field}: expected currency str")
    try:
        return unit(value)
    except Invalid as exc:
        raise LedgerError("invalid_currency", f"{field}: invalid currency") from exc


def validate_environment(value: object) -> str:
    if not isinstance(value, str) or value not in ENVIRONMENTS:
        raise LedgerError(
            "invalid_environment", "environment must be simulate, paper, or live"
        )
    return value


@dataclass(frozen=True)
class SubAccountLot:
    """Single FIFO inventory lot carrying exact Decimal cost basis and entry fee."""

    fill_id: str
    at_ms: int
    instrument: Instrument
    remaining_quantity: Decimal
    entry_price: Decimal
    entry_fee_remaining: Decimal = ZERO

    def __post_init__(self) -> None:
        validate_ref(self.fill_id, field="fill_id")
        try:
            stamp(self.at_ms)
        except Invalid as exc:
            raise LedgerError("invalid_timestamp", "at_ms out of range") from exc
        qty = exact_decimal(
            self.remaining_quantity, field="remaining_quantity", allow_zero=False
        )
        px = exact_decimal(
            self.entry_price,
            field="entry_price",
            allow_negative=False,
            allow_zero=False,
        )
        fee = exact_decimal(
            self.entry_fee_remaining,
            field="entry_fee_remaining",
            allow_negative=False,
        )
        object.__setattr__(self, "remaining_quantity", qty)
        object.__setattr__(self, "entry_price", px)
        object.__setattr__(self, "entry_fee_remaining", fee)

    @property
    def cost_basis(self) -> Decimal:
        with localcontext(LEDGER_CONTEXT):
            return (
                self.remaining_quantity * self.entry_price * self.instrument.multiplier
            )

    @property
    def locked_cost(self) -> Decimal:
        with localcontext(LEDGER_CONTEXT):
            return (
                self.remaining_quantity.copy_abs()
                * self.entry_price
                * self.instrument.multiplier
            )


@dataclass(frozen=True)
class ClosedLotMatch:
    """Exact FIFO match produced when reducing or closing an open lot."""

    entry_fill_id: str
    exit_fill_id: str
    at_ms: int
    symbol: str
    closed_quantity: Decimal
    entry_price: Decimal
    exit_price: Decimal
    multiplier: Decimal
    gross_pnl: Decimal
    allocated_fees: Decimal
    net_pnl: Decimal


@dataclass(frozen=True)
class SubAccountPositionSnapshot:
    """Immutable snapshot of a virtual sub-account or external bucket position."""

    instrument: Instrument
    quantity: Decimal
    cost_basis: Decimal
    locked_cost: Decimal
    open_fees: Decimal
    lots: tuple[SubAccountLot, ...]
    mark_price: Decimal | None
    mark_ts_ns: int | None
    market_value: Decimal | None
    unrealized_pnl: Decimal | None

    def to_accounting_position(self) -> Position:
        avg_cost: Decimal | None = None
        if self.quantity != ZERO:
            with localcontext(LEDGER_CONTEXT):
                avg_cost = Decimal(
                    fmt(self.cost_basis / (self.quantity * self.instrument.multiplier))
                    or "0"
                )
        return Position(
            instrument=self.instrument,
            quantity=self.quantity,
            cost=avg_cost,
            mark=self.mark_price,
            value=self.market_value,
            unrealized=self.unrealized_pnl,
        )


class _FifoPositionBook:
    """Internal FIFO queue per symbol aligned with domain.accounting rules."""

    def __init__(self, instrument: Instrument) -> None:
        self.instrument = instrument
        self._lots: deque[SubAccountLot] = deque()
        self.mark_price: Decimal | None = None
        self.mark_ts_ns: int | None = None

    @property
    def lots(self) -> tuple[SubAccountLot, ...]:
        return tuple(self._lots)

    @property
    def quantity(self) -> Decimal:
        with localcontext(LEDGER_CONTEXT):
            return sum((lot.remaining_quantity for lot in self._lots), ZERO)

    @property
    def cost_basis(self) -> Decimal:
        with localcontext(LEDGER_CONTEXT):
            return sum((lot.cost_basis for lot in self._lots), ZERO)

    @property
    def locked_cost(self) -> Decimal:
        with localcontext(LEDGER_CONTEXT):
            return sum((lot.locked_cost for lot in self._lots), ZERO)

    @property
    def open_fees(self) -> Decimal:
        with localcontext(LEDGER_CONTEXT):
            return sum((lot.entry_fee_remaining for lot in self._lots), ZERO)

    @property
    def market_value(self) -> Decimal | None:
        qty = self.quantity
        if qty == ZERO:
            return ZERO
        if self.mark_price is None:
            return None
        with localcontext(LEDGER_CONTEXT):
            return qty * self.mark_price * self.instrument.multiplier

    @property
    def unrealized_pnl(self) -> Decimal | None:
        val = self.market_value
        if val is None:
            return None
        with localcontext(LEDGER_CONTEXT):
            return val - self.cost_basis

    def set_mark(self, mark: Decimal, observed_ns: int | None = None) -> None:
        self.mark_price = exact_decimal(
            mark, field="mark_price", allow_negative=False, allow_zero=False
        )
        if observed_ns is not None:
            self.mark_ts_ns = exact_int(observed_ns, field="observed_ns", min_value=1)

    def restore_lot(self, lot: SubAccountLot) -> None:
        if (
            lot.instrument.currency != self.instrument.currency
            or lot.instrument.multiplier != self.instrument.multiplier
            or lot.instrument.asset != self.instrument.asset
        ):
            raise LedgerError("instrument_changed", lot.instrument.symbol)
        self._lots.append(lot)

    def apply_fill(
        self,
        *,
        fill_id: str,
        at_ms: int,
        quantity: Decimal,
        fill_price: Decimal,
        fee: Decimal,
        allow_short: bool,
    ) -> list[ClosedLotMatch]:
        with localcontext(LEDGER_CONTEXT):
            current_qty = self.quantity
            if not allow_short and current_qty + quantity < ZERO:
                raise LedgerError(
                    "short_position_forbidden",
                    f"{self.instrument.symbol}: fill would result in negative shares",
                )
            remaining_in = quantity
            remaining_in_fee = fee
            total_in_abs = quantity.copy_abs()
            closed_matches: list[ClosedLotMatch] = []

            while self._lots and remaining_in != ZERO:
                head = self._lots[0]
                if (head.remaining_quantity > ZERO) == (remaining_in > ZERO):
                    break
                head_abs = head.remaining_quantity.copy_abs()
                in_abs = remaining_in.copy_abs()
                match_abs = min(head_abs, in_abs)
                signed_closed = (
                    match_abs if head.remaining_quantity > ZERO else -match_abs
                )

                if match_abs == head_abs:
                    entry_fee_part = head.entry_fee_remaining
                    self._lots.popleft()
                else:
                    entry_fee_part = (
                        head.entry_fee_remaining * match_abs / head_abs
                    ).quantize(Decimal("1e-16"), rounding=ROUND_HALF_EVEN)
                    new_head_qty = (
                        head.remaining_quantity - match_abs
                        if head.remaining_quantity > ZERO
                        else head.remaining_quantity + match_abs
                    )
                    self._lots[0] = SubAccountLot(
                        fill_id=head.fill_id,
                        at_ms=head.at_ms,
                        instrument=head.instrument,
                        remaining_quantity=new_head_qty,
                        entry_price=head.entry_price,
                        entry_fee_remaining=head.entry_fee_remaining - entry_fee_part,
                    )

                if remaining_in.copy_abs() == match_abs:
                    exit_fee_part = remaining_in_fee
                else:
                    exit_fee_part = (fee * match_abs / total_in_abs).quantize(
                        Decimal("1e-16"), rounding=ROUND_HALF_EVEN
                    )
                remaining_in_fee -= exit_fee_part
                remaining_in = (
                    remaining_in + match_abs
                    if remaining_in < ZERO
                    else remaining_in - match_abs
                )

                gross = (
                    (fill_price - head.entry_price)
                    * signed_closed
                    * self.instrument.multiplier
                )
                matched_fees = entry_fee_part + exit_fee_part
                net = gross - matched_fees
                closed_matches.append(
                    ClosedLotMatch(
                        entry_fill_id=head.fill_id,
                        exit_fill_id=fill_id,
                        at_ms=at_ms,
                        symbol=self.instrument.symbol,
                        closed_quantity=signed_closed,
                        entry_price=head.entry_price,
                        exit_price=fill_price,
                        multiplier=self.instrument.multiplier,
                        gross_pnl=gross,
                        allocated_fees=matched_fees,
                        net_pnl=ZERO if net == ZERO else net,
                    )
                )

            if remaining_in != ZERO:
                if not allow_short and remaining_in < ZERO:
                    raise LedgerError(
                        "short_position_forbidden", self.instrument.symbol
                    )
                self._lots.append(
                    SubAccountLot(
                        fill_id=fill_id,
                        at_ms=at_ms,
                        instrument=self.instrument,
                        remaining_quantity=remaining_in,
                        entry_price=fill_price,
                        entry_fee_remaining=remaining_in_fee,
                    )
                )

            return closed_matches

    def snapshot(self) -> SubAccountPositionSnapshot:
        return SubAccountPositionSnapshot(
            instrument=self.instrument,
            quantity=self.quantity,
            cost_basis=self.cost_basis,
            locked_cost=self.locked_cost,
            open_fees=self.open_fees,
            lots=self.lots,
            mark_price=self.mark_price,
            mark_ts_ns=self.mark_ts_ns,
            market_value=self.market_value,
            unrealized_pnl=self.unrealized_pnl,
        )


@dataclass(frozen=True)
class ExternalLedgerEvent:
    """Audit entry inside the isolated external_unassigned bucket."""

    event_id: str
    at_ms: int
    kind: str
    category: str
    amount: Decimal
    symbol: str | None = None
    quantity: Decimal | None = None
    fill_price: Decimal | None = None
    fee: Decimal | None = None
    note: str | None = None


class ExternalUnassignedBucket:
    """Isolated bucket for broker manual trades or unattributed cash adjustments."""

    def __init__(self, currency: str) -> None:
        self.currency = validate_currency(currency)
        self.cash: Decimal = ZERO
        self.realized_pnl: Decimal = ZERO
        self.gross_realized_pnl: Decimal = ZERO
        self.fees_paid: Decimal = ZERO
        self.net_adjustments: Decimal = ZERO
        self._books: dict[str, _FifoPositionBook] = {}
        self.events: list[ExternalLedgerEvent] = []
        self.matches: list[ClosedLotMatch] = []

    @property
    def positions(self) -> dict[str, SubAccountPositionSnapshot]:
        return {
            sym: book.snapshot()
            for sym, book in sorted(self._books.items())
            if book.quantity != ZERO
        }

    @property
    def cost_basis(self) -> Decimal:
        with localcontext(LEDGER_CONTEXT):
            return sum((book.cost_basis for book in self._books.values()), ZERO)

    @property
    def locked_position_cost(self) -> Decimal:
        with localcontext(LEDGER_CONTEXT):
            return sum((book.locked_cost for book in self._books.values()), ZERO)

    @property
    def cash_plus_cost_basis(self) -> Decimal:
        with localcontext(LEDGER_CONTEXT):
            return self.cash + self.cost_basis

    @property
    def is_fully_marked(self) -> bool:
        return all(
            book.mark_price is not None
            for book in self._books.values()
            if book.quantity != ZERO
        )

    @property
    def unrealized_pnl(self) -> Decimal:
        with localcontext(LEDGER_CONTEXT):
            total = ZERO
            for book in self._books.values():
                if book.quantity != ZERO and book.unrealized_pnl is not None:
                    total += book.unrealized_pnl
            return total

    @property
    def gross_position_value(self) -> Decimal:
        with localcontext(LEDGER_CONTEXT):
            total = ZERO
            for book in self._books.values():
                if book.quantity != ZERO:
                    val = book.market_value
                    total += val.copy_abs() if val is not None else book.locked_cost
            return total

    @property
    def equity_contribution(self) -> Decimal | None:
        if not self.is_fully_marked:
            return None
        with localcontext(LEDGER_CONTEXT):
            return self.cash + sum(
                (
                    book.market_value or ZERO
                    for book in self._books.values()
                    if book.quantity != ZERO
                ),
                ZERO,
            )

    @property
    def has_activity(self) -> bool:
        return (
            bool(self.events)
            or self.cash != ZERO
            or any(book.quantity != ZERO for book in self._books.values())
        )


class VirtualSubAccount:
    """Isolated virtual sub-account within one Entity Account."""

    def __init__(
        self,
        *,
        sub_account_id: str,
        currency: str,
        allocated_capital: Decimal | int | str = ZERO,
        strategy_version_ref: str | None = None,
        risk_profile_ref: str | None = None,
        execution_enabled: bool = False,
    ) -> None:
        self.sub_account_id = validate_account_alias(
            sub_account_id, field="sub_account_id"
        )
        self.currency = validate_currency(currency)
        alloc = exact_decimal(
            allocated_capital, field="allocated_capital", allow_negative=False
        )
        self.allocated_capital: Decimal = alloc
        self.available_cash: Decimal = alloc
        self.reserved_cash: Decimal = ZERO
        self.strategy_version_ref: str | None = (
            None
            if strategy_version_ref is None
            else validate_strategy_ref(strategy_version_ref)
        )
        self.risk_profile_ref: str | None = (
            None
            if risk_profile_ref is None
            else validate_ref(risk_profile_ref, field="risk_profile_ref")
        )
        self.execution_enabled: bool = exact_bool(
            execution_enabled, field="execution_enabled"
        )
        self.realized_pnl: Decimal = ZERO
        self.gross_realized_pnl: Decimal = ZERO
        self.fees_paid: Decimal = ZERO
        self._books: dict[str, _FifoPositionBook] = {}
        self.matches: list[ClosedLotMatch] = []

    @property
    def positions(self) -> dict[str, SubAccountPositionSnapshot]:
        return {
            sym: book.snapshot()
            for sym, book in sorted(self._books.items())
            if book.quantity != ZERO
        }

    @property
    def cost_basis(self) -> Decimal:
        with localcontext(LEDGER_CONTEXT):
            return sum((book.cost_basis for book in self._books.values()), ZERO)

    @property
    def locked_position_cost(self) -> Decimal:
        with localcontext(LEDGER_CONTEXT):
            return sum((book.locked_cost for book in self._books.values()), ZERO)

    @property
    def committed_capital(self) -> Decimal:
        with localcontext(LEDGER_CONTEXT):
            return self.reserved_cash + self.locked_position_cost

    @property
    def cash_plus_cost_basis(self) -> Decimal:
        with localcontext(LEDGER_CONTEXT):
            return self.available_cash + self.reserved_cash + self.cost_basis

    @property
    def unmarked_symbols(self) -> tuple[str, ...]:
        return tuple(
            sorted(
                sym
                for sym, book in self._books.items()
                if book.quantity != ZERO and book.mark_price is None
            )
        )

    @property
    def is_fully_marked(self) -> bool:
        return not self.unmarked_symbols

    @property
    def unrealized_pnl(self) -> Decimal:
        with localcontext(LEDGER_CONTEXT):
            total = ZERO
            for book in self._books.values():
                if book.quantity != ZERO:
                    pnl = book.unrealized_pnl
                    if pnl is not None:
                        total += pnl
            return total

    @property
    def gross_position_value(self) -> Decimal:
        with localcontext(LEDGER_CONTEXT):
            total = ZERO
            for book in self._books.values():
                if book.quantity != ZERO:
                    val = book.market_value
                    total += val.copy_abs() if val is not None else book.locked_cost
            return total

    @property
    def equity(self) -> Decimal | None:
        if not self.is_fully_marked:
            return None
        with localcontext(LEDGER_CONTEXT):
            return (
                self.available_cash
                + self.reserved_cash
                + sum(
                    (
                        book.market_value or ZERO
                        for book in self._books.values()
                        if book.quantity != ZERO
                    ),
                    ZERO,
                )
            )

    def strict_equity(self) -> Decimal:
        eq = self.equity
        if eq is None:
            raise LedgerError(
                "unmarked_positions",
                f"{self.sub_account_id}: missing marks for {','.join(self.unmarked_symbols)}",
            )
        return eq

    def position_quantity(self, symbol: str) -> Decimal:
        sym = validate_symbol(symbol)
        book = self._books.get(sym)
        return ZERO if book is None else book.quantity


@dataclass(frozen=True)
class ReconciliationReport:
    """Explicit penny-for-penny reconciliation report against entity broker facts."""

    is_clean: bool
    invariant_holds: bool
    entity_cash: Decimal
    broker_cash: Decimal
    cash_discrepancy: Decimal
    entity_cost_basis: Decimal
    broker_cost_basis: Decimal | None
    cost_basis_discrepancy: Decimal | None
    position_discrepancies: dict[str, tuple[Decimal, Decimal]]
    has_external_unassigned: bool
    external_unassigned_cash: Decimal
    external_unassigned_positions: dict[str, Decimal]
    reasons: tuple[str, ...]


@dataclass(frozen=True)
class ConvertedTargetIntent:
    """Validated research-to-execution target share intent."""

    symbol: str
    exact_weight: Decimal
    target_notional: Decimal
    reference_price: Decimal
    multiplier: Decimal
    lot_size: int
    target_shares: int


class EntityLedger:
    """Entity Account internal ledger managing 0..N Virtual Sub-Accounts."""

    def __init__(
        self,
        *,
        account_id: str,
        environment: str,
        currency: str,
        verified_capital: Decimal | int | str,
        execution_enabled: bool = False,
        risk_profile_ref: str | None = None,
    ) -> None:
        self.account_id = validate_account_alias(account_id, field="account_id")
        self.environment = validate_environment(environment)
        self.currency = validate_currency(currency)
        cap = exact_decimal(
            verified_capital, field="verified_capital", allow_negative=False
        )
        self.verified_capital: Decimal = cap
        self.unallocated_cash: Decimal = cap
        self.execution_enabled: bool = exact_bool(
            execution_enabled, field="execution_enabled"
        )
        self.risk_profile_ref: str | None = (
            None
            if risk_profile_ref is None
            else validate_ref(risk_profile_ref, field="risk_profile_ref")
        )
        self.sub_accounts: dict[str, VirtualSubAccount] = {}
        self.external_unassigned = ExternalUnassignedBucket(self.currency)
        self.verify_invariant()

    @property
    def is_whole_account_mode(self) -> bool:
        """True when unsplit (0 virtual sub-accounts configured)."""
        return len(self.sub_accounts) == 0

    @property
    def portfolio_mode(self) -> str:
        return "whole_account" if self.is_whole_account_mode else "virtual_subaccounts"

    @property
    def total_allocated_capital(self) -> Decimal:
        with localcontext(LEDGER_CONTEXT):
            return sum(
                (sub.allocated_capital for sub in self.sub_accounts.values()), ZERO
            )

    @property
    def entity_cash(self) -> Decimal:
        with localcontext(LEDGER_CONTEXT):
            sub_cash = sum(
                (
                    sub.available_cash + sub.reserved_cash
                    for sub in self.sub_accounts.values()
                ),
                ZERO,
            )
            return sub_cash + self.unallocated_cash + self.external_unassigned.cash

    @property
    def entity_cost_basis(self) -> Decimal:
        with localcontext(LEDGER_CONTEXT):
            sub_basis = sum(
                (sub.cost_basis for sub in self.sub_accounts.values()), ZERO
            )
            return sub_basis + self.external_unassigned.cost_basis

    @property
    def entity_cash_plus_cost_basis(self) -> Decimal:
        with localcontext(LEDGER_CONTEXT):
            return self.entity_cash + self.entity_cost_basis

    @property
    def expected_accounting_cash_plus_cost_basis(self) -> Decimal:
        with localcontext(LEDGER_CONTEXT):
            sub_net_delta = sum(
                (
                    sub.gross_realized_pnl - sub.fees_paid
                    for sub in self.sub_accounts.values()
                ),
                ZERO,
            )
            ext = self.external_unassigned
            ext_net_delta = ext.gross_realized_pnl - ext.fees_paid + ext.net_adjustments
            return self.verified_capital + sub_net_delta + ext_net_delta

    @property
    def total_realized_pnl(self) -> Decimal:
        with localcontext(LEDGER_CONTEXT):
            return (
                sum((sub.realized_pnl for sub in self.sub_accounts.values()), ZERO)
                + self.external_unassigned.realized_pnl
            )

    @property
    def total_unrealized_pnl(self) -> Decimal:
        with localcontext(LEDGER_CONTEXT):
            return (
                sum((sub.unrealized_pnl for sub in self.sub_accounts.values()), ZERO)
                + self.external_unassigned.unrealized_pnl
            )

    @property
    def total_fees_paid(self) -> Decimal:
        with localcontext(LEDGER_CONTEXT):
            return (
                sum((sub.fees_paid for sub in self.sub_accounts.values()), ZERO)
                + self.external_unassigned.fees_paid
            )

    @property
    def is_fully_marked(self) -> bool:
        return self.external_unassigned.is_fully_marked and all(
            sub.is_fully_marked for sub in self.sub_accounts.values()
        )

    @property
    def entity_equity(self) -> Decimal | None:
        if not self.is_fully_marked:
            return None
        with localcontext(LEDGER_CONTEXT):
            total = self.unallocated_cash
            for sub in self.sub_accounts.values():
                eq = sub.equity
                if eq is None:
                    return None
                total += eq
            ext_eq = self.external_unassigned.equity_contribution
            if ext_eq is None:
                return None
            return total + ext_eq

    def strict_entity_equity(self) -> Decimal:
        eq = self.entity_equity
        if eq is None:
            raise LedgerError("unmarked_positions", "entity has unmarked positions")
        return eq

    def aggregated_positions(
        self, *, include_external: bool = True
    ) -> dict[str, Decimal]:
        with localcontext(LEDGER_CONTEXT):
            totals: dict[str, Decimal] = {}
            for sub in self.sub_accounts.values():
                for sym, snap in sub.positions.items():
                    totals[sym] = totals.get(sym, ZERO) + snap.quantity
            if include_external:
                for sym, snap in self.external_unassigned.positions.items():
                    totals[sym] = totals.get(sym, ZERO) + snap.quantity
            return {sym: qty for sym, qty in sorted(totals.items()) if qty != ZERO}

    def verify_invariant(self) -> Decimal:
        """Verify penny-for-penny capital conservation across all sub-accounts."""
        with localcontext(LEDGER_CONTEXT):
            if self.verified_capital < ZERO or self.unallocated_cash < ZERO:
                raise LedgerError(
                    "negative_entity_pool",
                    "verified_capital and unallocated_cash must stay >= 0",
                )
            allocated_sum = ZERO
            lhs = ZERO
            for sub in self.sub_accounts.values():
                if sub.available_cash < ZERO or sub.reserved_cash < ZERO:
                    raise LedgerError(
                        "negative_subaccount_cash",
                        f"{sub.sub_account_id} cash became negative",
                    )
                expected_sub = (
                    sub.allocated_capital + sub.gross_realized_pnl - sub.fees_paid
                )
                if sub.cash_plus_cost_basis != expected_sub:
                    raise LedgerError(
                        "subaccount_ledger_imbalance",
                        f"{sub.sub_account_id}: {sub.cash_plus_cost_basis} != {expected_sub}",
                    )
                allocated_sum += sub.allocated_capital
                lhs += sub.cash_plus_cost_basis

            if allocated_sum > self.verified_capital:
                raise OverAllocationError(
                    f"allocated {allocated_sum} exceeds verified {self.verified_capital}"
                )
            if allocated_sum + self.unallocated_cash != self.verified_capital:
                raise LedgerError(
                    "allocation_pool_imbalance",
                    f"{allocated_sum} + {self.unallocated_cash} != {self.verified_capital}",
                )

            lhs += self.unallocated_cash + self.external_unassigned.cash_plus_cost_basis
            rhs = self.entity_cash_plus_cost_basis
            accounting_rhs = self.expected_accounting_cash_plus_cost_basis
            if lhs != rhs or rhs != accounting_rhs:
                raise LedgerError(
                    "entity_ledger_imbalance",
                    f"lhs={lhs} entity={rhs} expected={accounting_rhs}",
                )
            return rhs

    def register_sub_account(
        self,
        sub_account_id: str,
        allocated_capital: Decimal | int | str = ZERO,
        *,
        strategy_version_ref: str | None = None,
        risk_profile_ref: str | None = None,
        execution_enabled: bool = False,
    ) -> VirtualSubAccount:
        sid = validate_account_alias(sub_account_id, field="sub_account_id")
        if sid in self.sub_accounts:
            raise LedgerError("duplicate_sub_account", sid)
        alloc = exact_decimal(
            allocated_capital, field="allocated_capital", allow_negative=False
        )
        with localcontext(LEDGER_CONTEXT):
            if self.total_allocated_capital + alloc > self.verified_capital:
                raise OverAllocationError(
                    f"adding {alloc} for {sid} exceeds verified_capital {self.verified_capital}"
                )
            if alloc > self.unallocated_cash:
                raise OverAllocationError(
                    f"adding {alloc} for {sid} exceeds unallocated_cash {self.unallocated_cash}"
                )
            sub = VirtualSubAccount(
                sub_account_id=sid,
                currency=self.currency,
                allocated_capital=alloc,
                strategy_version_ref=strategy_version_ref,
                risk_profile_ref=risk_profile_ref,
                execution_enabled=execution_enabled,
            )
            self.unallocated_cash -= alloc
            self.sub_accounts[sid] = sub
            self.verify_invariant()
            return sub

    def set_subaccount_allocation(
        self,
        sub_account_id: str,
        new_allocated_capital: Decimal | int | str,
    ) -> VirtualSubAccount:
        self.allocate_fixed({sub_account_id: new_allocated_capital}, merge=True)
        return self.sub_accounts[sub_account_id]

    def allocate_fixed(
        self,
        allocations: Mapping[str, Decimal | int | str],
        *,
        merge: bool = False,
    ) -> dict[str, Decimal]:
        """Atomically apply exact fixed-amount allocations across sub-accounts."""
        alloc_map = require_mapping(allocations, field="allocations")

        with localcontext(LEDGER_CONTEXT):
            parsed: dict[str, Decimal] = {}
            for raw_id, raw_amount in alloc_map.items():
                sid = validate_account_alias(raw_id, field="sub_account_id")
                parsed[sid] = exact_decimal(
                    raw_amount, field=f"allocations[{sid}]", allow_negative=False
                )

            target_allocs: dict[str, Decimal] = {
                sid: sub.allocated_capital for sid, sub in self.sub_accounts.items()
            }
            if not merge:
                for existing_id, existing_sub in self.sub_accounts.items():
                    if (
                        existing_id not in parsed
                        and existing_sub.committed_capital > ZERO
                    ):
                        raise AllocationFloorError(
                            f"{existing_id} omitted while holding committed capital"
                        )
                    if existing_id not in parsed:
                        target_allocs[existing_id] = ZERO
            target_allocs.update(parsed)

            proposed_total = sum(target_allocs.values(), ZERO)
            if proposed_total > self.verified_capital:
                raise OverAllocationError(
                    f"sum(allocated)={proposed_total} > verified_capital={self.verified_capital}"
                )

            deltas: dict[str, Decimal] = {}
            for sid, new_alloc in target_allocs.items():
                existing = self.sub_accounts.get(sid)
                old_alloc = ZERO if existing is None else existing.allocated_capital
                delta = new_alloc - old_alloc
                if existing is not None and delta < ZERO:
                    reduction = -delta
                    if new_alloc < existing.committed_capital:
                        raise AllocationFloorError(
                            f"{sid}: new allocation {new_alloc} < committed {existing.committed_capital}"
                        )
                    if reduction > existing.available_cash:
                        raise AllocationFloorError(
                            f"{sid}: reduction {reduction} > available_cash {existing.available_cash}"
                        )
                deltas[sid] = delta

            for sid, new_alloc in target_allocs.items():
                existing = self.sub_accounts.get(sid)
                delta = deltas[sid]
                if existing is None:
                    self.sub_accounts[sid] = VirtualSubAccount(
                        sub_account_id=sid,
                        currency=self.currency,
                        allocated_capital=new_alloc,
                        execution_enabled=False,
                    )
                else:
                    existing.allocated_capital = new_alloc
                    existing.available_cash += delta

            self.unallocated_cash = self.verified_capital - proposed_total
            self.verify_invariant()
            return {
                sid: sub.allocated_capital
                for sid, sub in sorted(self.sub_accounts.items())
            }

    def allocate_ratios(
        self,
        ratios: Mapping[str, Decimal | int | str],
        *,
        quantum: Decimal | int | str = Decimal("0.01"),
        merge: bool = False,
    ) -> dict[str, Decimal]:
        """Convert exact Decimal ratios into conservative floor-rounded allocations."""
        ratio_map = require_mapping(ratios, field="ratios")
        step = exact_decimal(
            quantum, field="quantum", allow_negative=False, allow_zero=False
        )
        with localcontext(LEDGER_CONTEXT):
            parsed_ratios: dict[str, Decimal] = {}
            ratio_sum = ZERO
            for raw_id, raw_ratio in ratio_map.items():
                sid = validate_account_alias(raw_id, field="sub_account_id")
                r = exact_decimal(
                    raw_ratio, field=f"ratios[{sid}]", allow_negative=False
                )
                if r > ONE:
                    raise OverAllocationError(f"ratios[{sid}]={r} > 1")
                parsed_ratios[sid] = r
                ratio_sum += r

            if ratio_sum > ONE:
                raise OverAllocationError(f"sum(ratios)={ratio_sum} > 1")

            fixed: dict[str, Decimal] = {}
            for sid, r in parsed_ratios.items():
                raw_target = self.verified_capital * r
                units = (raw_target / step).to_integral_value(rounding=ROUND_DOWN)
                fixed[sid] = units * step

            return self.allocate_fixed(fixed, merge=merge)

    def transfer_allocation(
        self,
        source_sub_account_id: str,
        target_sub_account_id: str,
        amount: Decimal | int | str,
    ) -> None:
        src_id = validate_account_alias(
            source_sub_account_id, field="source_sub_account_id"
        )
        dst_id = validate_account_alias(
            target_sub_account_id, field="target_sub_account_id"
        )
        if src_id == dst_id:
            raise LedgerError("same_sub_account", src_id)
        if src_id not in self.sub_accounts or dst_id not in self.sub_accounts:
            raise LedgerError("unknown_sub_account", f"{src_id}->{dst_id}")
        transfer = exact_decimal(
            amount, field="amount", allow_negative=False, allow_zero=False
        )
        src = self.sub_accounts[src_id]
        dst = self.sub_accounts[dst_id]
        self.allocate_fixed(
            {
                src_id: src.allocated_capital - transfer,
                dst_id: dst.allocated_capital + transfer,
            },
            merge=True,
        )

    def update_verified_capital(
        self, new_verified_capital: Decimal | int | str
    ) -> Decimal:
        new_cap = exact_decimal(
            new_verified_capital, field="new_verified_capital", allow_negative=False
        )
        with localcontext(LEDGER_CONTEXT):
            allocated = self.total_allocated_capital
            if new_cap < allocated:
                raise OverAllocationError(
                    f"new verified_capital {new_cap} < allocated {allocated}"
                )
            self.verified_capital = new_cap
            self.unallocated_cash = new_cap - allocated
            self.verify_invariant()
            return self.unallocated_cash

    def reserve_cash(self, sub_account_id: str, amount: Decimal | int | str) -> Decimal:
        sid = validate_account_alias(sub_account_id, field="sub_account_id")
        sub = self._require_sub(sid)
        delta = exact_decimal(
            amount, field="amount", allow_negative=False, allow_zero=False
        )
        with localcontext(LEDGER_CONTEXT):
            if sub.available_cash < delta:
                raise LedgerError(
                    "insufficient_available_cash",
                    f"{sid}: available {sub.available_cash} < required {delta}",
                )
            sub.available_cash -= delta
            sub.reserved_cash += delta
            self.verify_invariant()
            return sub.reserved_cash

    def release_reserved_cash(
        self, sub_account_id: str, amount: Decimal | int | str
    ) -> Decimal:
        sid = validate_account_alias(sub_account_id, field="sub_account_id")
        sub = self._require_sub(sid)
        delta = exact_decimal(
            amount, field="amount", allow_negative=False, allow_zero=False
        )
        with localcontext(LEDGER_CONTEXT):
            if sub.reserved_cash < delta:
                raise LedgerError(
                    "excess_reservation_release",
                    f"{sid}: reserved {sub.reserved_cash} < release {delta}",
                )
            sub.reserved_cash -= delta
            sub.available_cash += delta
            self.verify_invariant()
            return sub.reserved_cash

    def apply_subaccount_fill(
        self,
        sub_account_id: str,
        *,
        fill_id: str,
        at_ms: int,
        symbol: str,
        quantity: Decimal | int | str,
        fill_price: Decimal | int | str,
        fee: Decimal | int | str = ZERO,
        released_reservation_cash: Decimal | int | str = ZERO,
        asset: str = "stock",
        multiplier: Decimal | int | str = ONE,
        allow_short: bool = False,
    ) -> list[ClosedLotMatch]:
        sid = validate_account_alias(sub_account_id, field="sub_account_id")
        sub = self._require_sub(sid)
        fid = validate_ref(fill_id, field="fill_id")
        ts = exact_int(at_ms, field="at_ms", min_value=1)
        sym = validate_symbol(symbol)
        qty = exact_decimal(quantity, field="quantity", allow_zero=False)
        px = exact_decimal(
            fill_price, field="fill_price", allow_negative=False, allow_zero=False
        )
        fee_dec = exact_decimal(fee, field="fee", allow_negative=False)
        release = exact_decimal(
            released_reservation_cash,
            field="released_reservation_cash",
            allow_negative=False,
        )
        mult = exact_decimal(
            multiplier, field="multiplier", allow_negative=False, allow_zero=False
        )
        if asset not in ASSETS:
            raise LedgerError("invalid_asset", asset)
        if asset not in ("stock", "etf") or not cash_instrument(sym):
            raise LedgerError("unverified_instrument", sym)

        with localcontext(LEDGER_CONTEXT):
            if release > sub.reserved_cash:
                raise LedgerError(
                    "excess_reservation_release",
                    f"{sid}: release {release} > reserved {sub.reserved_cash}",
                )
            cash_delta = -notional(qty, px, mult) - fee_dec
            projected_available = sub.available_cash + release + cash_delta
            if projected_available < ZERO:
                raise LedgerError(
                    "insufficient_available_cash",
                    f"{sid}: post-fill cash would be {projected_available}",
                )

            instrument = Instrument(
                symbol=sym, asset=asset, currency=self.currency, multiplier=mult
            )
            book = sub._books.get(sym)
            if book is None:
                book = _FifoPositionBook(instrument)
                sub._books[sym] = book
            elif (
                book.instrument.asset != instrument.asset
                or book.instrument.multiplier != instrument.multiplier
                or book.instrument.currency != instrument.currency
            ):
                raise LedgerError("instrument_changed", sym)

            matches = book.apply_fill(
                fill_id=fid,
                at_ms=ts,
                quantity=qty,
                fill_price=px,
                fee=fee_dec,
                allow_short=allow_short,
            )

            sub.reserved_cash -= release
            sub.available_cash = projected_available
            sub.fees_paid += fee_dec
            for m in matches:
                sub.gross_realized_pnl += m.gross_pnl
                sub.realized_pnl += m.net_pnl
            sub.matches.extend(matches)
            self.verify_invariant()
            return matches

    def record_external_fill(
        self,
        *,
        fill_id: str,
        at_ms: int,
        symbol: str,
        quantity: Decimal | int | str,
        fill_price: Decimal | int | str,
        fee: Decimal | int | str = ZERO,
        asset: str = "stock",
        multiplier: Decimal | int | str = ONE,
        note: str | None = None,
    ) -> list[ClosedLotMatch]:
        """Isolate an unattributed/manual broker fill inside external_unassigned."""
        fid = validate_ref(fill_id, field="fill_id")
        ts = exact_int(at_ms, field="at_ms", min_value=1)
        sym = validate_symbol(symbol)
        qty = exact_decimal(quantity, field="quantity", allow_zero=False)
        px = exact_decimal(
            fill_price, field="fill_price", allow_negative=False, allow_zero=False
        )
        fee_dec = exact_decimal(fee, field="fee", allow_negative=False)
        mult = exact_decimal(
            multiplier, field="multiplier", allow_negative=False, allow_zero=False
        )
        if asset not in ASSETS:
            raise LedgerError("invalid_asset", asset)
        if asset not in ("stock", "etf") or not cash_instrument(sym):
            raise LedgerError("unverified_instrument", sym)

        with localcontext(LEDGER_CONTEXT):
            ext = self.external_unassigned
            instrument = Instrument(
                symbol=sym, asset=asset, currency=self.currency, multiplier=mult
            )
            book = ext._books.get(sym)
            if book is None:
                book = _FifoPositionBook(instrument)
                ext._books[sym] = book
            elif (
                book.instrument.asset != instrument.asset
                or book.instrument.multiplier != instrument.multiplier
                or book.instrument.currency != instrument.currency
            ):
                raise LedgerError("instrument_changed", sym)

            matches = book.apply_fill(
                fill_id=fid,
                at_ms=ts,
                quantity=qty,
                fill_price=px,
                fee=fee_dec,
                allow_short=True,
            )
            cash_delta = -notional(qty, px, mult) - fee_dec
            ext.cash += cash_delta
            ext.fees_paid += fee_dec
            for m in matches:
                ext.gross_realized_pnl += m.gross_pnl
                ext.realized_pnl += m.net_pnl
            ext.matches.extend(matches)
            ext.events.append(
                ExternalLedgerEvent(
                    event_id=fid,
                    at_ms=ts,
                    kind="external_fill",
                    category="manual_trade",
                    amount=cash_delta,
                    symbol=sym,
                    quantity=qty,
                    fill_price=px,
                    fee=fee_dec,
                    note=note,
                )
            )
            self.verify_invariant()
            return matches

    def record_external_cash_adjustment(
        self,
        *,
        event_id: str,
        at_ms: int,
        category: str,
        amount: Decimal | int | str,
        note: str | None = None,
    ) -> ExternalLedgerEvent:
        """Isolate an unattributed balance adjustment in external_unassigned."""
        eid = validate_ref(event_id, field="event_id")
        ts = exact_int(at_ms, field="at_ms", min_value=1)
        if category not in MOVES:
            raise LedgerError("invalid_adjustment_category", category)
        amt = exact_decimal(amount, field="amount", allow_zero=False)
        with localcontext(LEDGER_CONTEXT):
            ext = self.external_unassigned
            ext.cash += amt
            ext.net_adjustments += amt
            ev = ExternalLedgerEvent(
                event_id=eid,
                at_ms=ts,
                kind="external_adjustment",
                category=category,
                amount=amt,
                note=note,
            )
            ext.events.append(ev)
            self.verify_invariant()
            return ev

    def mark_to_market(
        self,
        marks: Mapping[str, Decimal | int | str],
        *,
        observed_ns: int | None = None,
    ) -> None:
        mark_map = require_mapping(marks, field="marks")
        ts_ns = (
            None
            if observed_ns is None
            else exact_int(observed_ns, field="observed_ns", min_value=1)
        )
        parsed: dict[str, Decimal] = {}
        for raw_sym, raw_mark in mark_map.items():
            sym = validate_symbol(raw_sym)
            parsed[sym] = exact_decimal(
                raw_mark,
                field=f"marks[{sym}]",
                allow_negative=False,
                allow_zero=False,
            )
        for sub in self.sub_accounts.values():
            for sym, mark in parsed.items():
                book = sub._books.get(sym)
                if book is not None:
                    book.set_mark(mark, ts_ns)
        for sym, mark in parsed.items():
            ext_book = self.external_unassigned._books.get(sym)
            if ext_book is not None:
                ext_book.set_mark(mark, ts_ns)

    def reconcile_broker_facts(
        self,
        *,
        broker_cash: Decimal | int | str,
        broker_positions: Mapping[str, Decimal | int | str],
        broker_cost_basis: Decimal | int | str | None = None,
    ) -> ReconciliationReport:
        """Compare internal entity ledger penny-for-penny against broker facts."""
        pos_map = require_mapping(broker_positions, field="broker_positions")
        b_cash = exact_decimal(broker_cash, field="broker_cash")
        b_basis = (
            None
            if broker_cost_basis is None
            else exact_decimal(broker_cost_basis, field="broker_cost_basis")
        )
        parsed_positions: dict[str, Decimal] = {}
        for raw_sym, raw_qty in pos_map.items():
            sym = validate_symbol(raw_sym)
            qty = exact_decimal(raw_qty, field=f"broker_positions[{sym}]")
            if qty != ZERO:
                parsed_positions[sym] = qty

        with localcontext(LEDGER_CONTEXT):
            self.verify_invariant()
            l_cash = self.entity_cash
            l_basis = self.entity_cost_basis
            cash_diff = b_cash - l_cash
            basis_diff = None if b_basis is None else b_basis - l_basis

            expected_positions = self.aggregated_positions(include_external=True)
            all_symbols = sorted(set(expected_positions) | set(parsed_positions))
            pos_diffs: dict[str, tuple[Decimal, Decimal]] = {}
            for sym in all_symbols:
                exp_qty = expected_positions.get(sym, ZERO)
                act_qty = parsed_positions.get(sym, ZERO)
                if exp_qty != act_qty:
                    pos_diffs[sym] = (exp_qty, act_qty)

            ext_positions = {
                sym: snap.quantity
                for sym, snap in self.external_unassigned.positions.items()
            }
            has_ext = self.external_unassigned.has_activity
            reasons: list[str] = []
            if cash_diff != ZERO:
                reasons.append("cash_discrepancy")
            if basis_diff is not None and basis_diff != ZERO:
                reasons.append("cost_basis_discrepancy")
            if pos_diffs:
                reasons.append("position_discrepancy")
            if has_ext:
                reasons.append("external_unassigned_activity")

            is_clean = not reasons
            return ReconciliationReport(
                is_clean=is_clean,
                invariant_holds=True,
                entity_cash=l_cash,
                broker_cash=b_cash,
                cash_discrepancy=cash_diff,
                entity_cost_basis=l_basis,
                broker_cost_basis=b_basis,
                cost_basis_discrepancy=basis_diff,
                position_discrepancies=pos_diffs,
                has_external_unassigned=has_ext,
                external_unassigned_cash=self.external_unassigned.cash,
                external_unassigned_positions=ext_positions,
                reasons=tuple(reasons),
            )

    def _require_sub(self, sub_account_id: str) -> VirtualSubAccount:
        sub = self.sub_accounts.get(sub_account_id)
        if sub is None:
            raise LedgerError("unknown_sub_account", sub_account_id)
        return sub


def _coerce_research_weight(
    raw_value: object, *, quantum: Decimal, field: str
) -> Decimal:
    """Explicit boundary coercion from a research scalar/0-d tensor to exact Decimal."""
    candidate: Any = raw_value
    if hasattr(candidate, "tolist") and callable(candidate.tolist):
        candidate = candidate.tolist()
        if isinstance(candidate, list):
            if len(candidate) != 1:
                raise TargetConversionError(
                    "invalid_weight_shape", f"{field}: expected scalar weight"
                )
            candidate = candidate[0]

    if isinstance(candidate, bool):
        raise TypeError(f"{field}: bool is not a valid weight")

    if isinstance(candidate, float):
        if not math.isfinite(candidate):
            raise TargetConversionError("non_finite_weight", field)
        text = format(candidate, ".15g")
        try:
            parsed = Decimal(text)
        except InvalidOperation as exc:
            raise TargetConversionError("invalid_weight", field) from exc
    elif isinstance(candidate, Decimal):
        if not candidate.is_finite():
            raise TargetConversionError("non_finite_weight", field)
        parsed = candidate
    elif type(candidate) is int:
        parsed = Decimal(candidate)
    elif isinstance(candidate, str):
        stripped = candidate.strip()
        if not stripped or not _PLAIN_DECIMAL.fullmatch(stripped):
            if stripped.lower() in {
                "nan",
                "+nan",
                "-nan",
                "inf",
                "+inf",
                "-inf",
                "infinity",
                "+infinity",
                "-infinity",
            }:
                raise TargetConversionError("non_finite_weight", field)
            raise TargetConversionError("invalid_weight", field)
        try:
            parsed = Decimal(stripped)
        except InvalidOperation as exc:
            raise TargetConversionError("invalid_weight", field) from exc
        if not parsed.is_finite():
            raise TargetConversionError("non_finite_weight", field)
    else:
        raise TypeError(f"{field}: unsupported research weight type")

    with localcontext(LEDGER_CONTEXT):
        quantized = parsed.quantize(quantum, rounding=ROUND_DOWN)
        return ZERO if quantized == ZERO else quantized


def convert_research_weights_to_targets(
    raw_weights: Mapping[str, object] | Sequence[tuple[str, object]],
    *,
    allocatable_capital: Decimal | int | str,
    reference_prices: Mapping[str, Decimal | int | str],
    multipliers: Mapping[str, Decimal | int | str] | None = None,
    catalog=None,
    decision_ns: int | None = None,
    quotes=None,
    fx_rates=None,
    account_currency: str = "USD",
    lot_size: int = 1,
    min_weight: Decimal | int | str = ZERO,
    max_weight: Decimal | int | str = ONE,
    max_gross_weight: Decimal | int | str = ONE,
    min_net_weight: Decimal | int | str | None = None,
    max_net_weight: Decimal | int | str | None = None,
    allow_short: bool = False,
    weight_quantum: Decimal | int | str = Decimal("0.00000001"),
    max_target_shares: int = MAX_SHARE_ABS,
) -> dict[str, ConvertedTargetIntent]:
    """Explicit boundary guard converting research weights into exact whole-share intents."""
    capital = exact_decimal(
        allocatable_capital, field="allocatable_capital", allow_negative=False
    )
    lot = exact_int(lot_size, field="lot_size", min_value=1, max_value=1_000_000)
    share_cap = exact_int(
        max_target_shares,
        field="max_target_shares",
        min_value=1,
        max_value=MAX_SHARE_ABS,
    )
    w_min = exact_decimal(min_weight, field="min_weight")
    w_max = exact_decimal(max_weight, field="max_weight")
    gross_cap = exact_decimal(
        max_gross_weight, field="max_gross_weight", allow_negative=False
    )
    quantum = exact_decimal(
        weight_quantum, field="weight_quantum", allow_negative=False, allow_zero=False
    )
    net_min = (
        None
        if min_net_weight is None
        else exact_decimal(min_net_weight, field="min_net_weight")
    )
    net_max = (
        None
        if max_net_weight is None
        else exact_decimal(max_net_weight, field="max_net_weight")
    )
    exact_bool(allow_short, field="allow_short")
    if w_min > w_max:
        raise TargetConversionError("invalid_weight_bounds", "min_weight > max_weight")
    if not allow_short and w_min < ZERO:
        raise TargetConversionError(
            "invalid_weight_bounds", "min_weight < 0 when allow_short=False"
        )
    price_map = require_mapping(reference_prices, field="reference_prices")
    raw_any: object = raw_weights
    if isinstance(raw_any, Mapping):
        items = list(raw_any.items())
    elif isinstance(raw_any, Sequence) and not isinstance(raw_any, (str, bytes)):
        items = list(raw_any)
    else:
        raise TypeError("raw_weights: expected a mapping or (symbol, weight) sequence")

    with localcontext(LEDGER_CONTEXT):
        exact_weights: dict[str, Decimal] = {}
        gross_sum = ZERO
        net_sum = ZERO
        for raw_sym, raw_w in items:
            sym = validate_symbol(raw_sym)
            if sym in exact_weights:
                raise TargetConversionError("duplicate_target_symbol", sym)
            w = _coerce_research_weight(raw_w, quantum=quantum, field=f"weights[{sym}]")
            if not allow_short and w < ZERO:
                raise TargetConversionError("negative_weight_forbidden", sym)
            if w < w_min or w > w_max:
                raise TargetConversionError(
                    "weight_out_of_bounds", f"{sym}: {w} outside [{w_min}, {w_max}]"
                )
            exact_weights[sym] = w
            gross_sum += w.copy_abs()
            net_sum += w

        if gross_sum > gross_cap:
            raise TargetConversionError(
                "gross_weight_exceeded", f"gross {gross_sum} > {gross_cap}"
            )
        if net_min is not None and net_sum < net_min:
            raise TargetConversionError(
                "net_weight_out_of_bounds", f"net {net_sum} < {net_min}"
            )
        if net_max is not None and net_sum > net_max:
            raise TargetConversionError(
                "net_weight_out_of_bounds", f"net {net_sum} > {net_max}"
            )

        intents: dict[str, ConvertedTargetIntent] = {}
        total_share_notional = ZERO
        for sym, w in sorted(exact_weights.items()):
            if sym not in price_map:
                raise TargetConversionError("missing_reference_price", sym)
            px = exact_decimal(
                price_map[sym],
                field=f"reference_prices[{sym}]",
                allow_negative=False,
                allow_zero=False,
            )
            mult = (
                ONE
                if multipliers is None or sym not in multipliers
                else exact_decimal(
                    multipliers[sym],
                    field=f"multipliers[{sym}]",
                    allow_negative=False,
                    allow_zero=False,
                )
            )
            target_notional = capital * w
            conversion = ONE
            if catalog is not None:
                if (
                    decision_ns is None
                    or not quotes
                    or sym not in quotes
                    or not fx_rates
                    or sym not in fx_rates
                ):
                    raise TargetConversionError("missing_conversion_evidence", sym)
                try:
                    spec = catalog.unique(decision_ns, name=sym)
                    if (
                        spec.asset not in ("stock", "etf", "future")
                        or spec.name != sym
                        or decision_ns >= spec.open_end
                    ):
                        raise TargetConversionError("unsupported_asset", sym)
                    if quotes[sym].price(spec, decision_ns) != px or lot % spec.step:
                        raise TargetConversionError("quote_or_step_mismatch", sym)
                    conversion = fx_rates[sym].checked(
                        spec, account_currency, decision_ns
                    )
                    if (
                        multipliers is not None
                        and sym in multipliers
                        and mult != spec.point()
                    ):
                        raise TargetConversionError(
                            "instrument_multiplier_mismatch", sym
                        )
                    mult = spec.point()
                    shares_abs = (
                        abs(target(spec, px, conversion, target_notional).units)
                        // lot
                        * lot
                    )
                except ValueError as exc:
                    raise TargetConversionError(
                        getattr(exc, "code", str(exc)), sym
                    ) from exc
            else:
                if not cash_instrument(sym) or mult < ONE:
                    raise TargetConversionError("unverified_instrument", sym)
                shares_abs = abs(whole_units(target_notional, px * mult, lot))
            if shares_abs > share_cap:
                raise TargetConversionError(
                    "target_shares_exceeded", f"{sym}: {shares_abs} > {share_cap}"
                )
            signed_shares = -shares_abs if w < ZERO else shares_abs
            total_share_notional += notional(Decimal(shares_abs), px, mult, conversion)
            intents[sym] = ConvertedTargetIntent(
                symbol=sym,
                exact_weight=w,
                target_notional=ZERO if target_notional == ZERO else target_notional,
                reference_price=px,
                multiplier=mult,
                lot_size=lot,
                target_shares=signed_shares,
            )

        if total_share_notional > capital * gross_cap:
            raise TargetConversionError(
                "target_notional_exceeded",
                f"share notional {total_share_notional} > {capital * gross_cap}",
            )
        return intents
