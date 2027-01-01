"""Per-Entity Multi-Strategy Execution Coordinator and Parallel Paper/Live Isolation.

Builds directly on EntityLedger (domain/subaccount_ledger.py) and SubAccountRiskEngine
(runtime/subaccount_risk.py). All prices, quantities, capital allocations, fees,
apportionments, PnL, and risk bounds use exact Decimal or int arithmetic (float is
strictly forbidden).

Key safety guarantees:
1. Configuration, signal observation, and order execution are strictly separated:
   every entity account, virtual sub-account, and strategy binding defaults to
   disabled / signal_only (execution_enabled=False), and restarts, recoveries,
   strategy syncs, or broker reconnects never auto-enable order execution.
2. Paper and Live run on completely isolated entity accounts, venue adapters,
   SQLite ledgers, and authorizations (Live requires preflight + ReadOnlyApi=yes
   market gateway + non-expired temporary LiveExecutionGrant).
3. Same-symbol multi-sub-account rules:
   - Target delta is computed strictly from each sub-account's own active holding.
   - Opposite-direction conflicts in the same cycle are deferred with structured
     reason "opposite_direction_conflict_deferred" (zero fabricated internal fills,
     zero cross-strategy share selling).
   - Compliant same-direction intents passing Child + Parent pre-order risk checks
     are aggregated into one entity broker order carrying a durable pre-persisted
     parent_tracking_id; partial fills are apportioned deterministically in whole
     shares and broker fees are apportioned to exact cents/sub-cents with
     sum(child_fees) == broker_fee.
4. Broker fills or open orders lacking a known coordinator tracking_id are routed
   into external_unassigned, flagging reconciliation discrepancy and quarantining
   only the affected symbol/account scope while unaffected accounts continue.
5. Safe Strategy Switch FSM pauses old binding orders first, surfaces in-flight
   orders, residual positions, and consumed intraday budget, requires explicit
   retain_legacy vs transfer_to_new_binding handoff once in-flight orders settle,
   and never silently liquidates, duplicates opens, replays old signal timestamps,
   resets intraday quotas, or disturbs sibling sub-accounts.
6. Disconnects and cancel races follow strict read-before-retry via
   reconcile_open_orders (never blind resend).
"""

from collections.abc import Callable, Mapping, Sequence
from dataclasses import asdict, dataclass
from decimal import Decimal, localcontext
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import time
from typing import Any, Protocol, runtime_checkable
import uuid

from ..core.market_policy import cash_instrument
from ..domain.capital import notional
from ..domain.accounting import fmt
from ..domain.subaccount_ledger import (
    LEDGER_CONTEXT,
    ONE,
    ZERO,
    EntityLedger,
    LedgerError,
    ReconciliationReport,
    exact_bool,
    exact_decimal,
    exact_int,
    require_mapping,
    validate_account_alias,
    validate_currency,
    validate_environment,
    validate_ref,
    validate_strategy_ref,
    validate_symbol,
)
from .subaccount_risk import (
    LiveExecutionGrant,
    OrderReservationRecord,
    PreOrderRequest,
    ProfilePreviewResult,
    RiskError,
    RiskProfile,
    StopFenceSnapshot,
    SubAccountRiskEngine,
    _canonical_json,
    _utc_day_key,
)

EXECUTION_MODES = frozenset({"disabled", "signal_only", "execution_enabled"})
SWITCH_STATES = frozenset({"steady", "pausing_old_binding", "awaiting_handoff"})
HANDOFF_MODES = frozenset({"retain_legacy", "transfer_to_new_binding"})
_MAX_BINDING_REVISION = 0xFFFF_FFFF  # Shared ledger revisions are u32 in the API.
QUARANTINE_SCOPES = frozenset({"symbol", "account"})
ATTRIBUTION_VENUES = frozenset(
    {"signal_hypothetical", "backtest", "simulation", "paper", "live"}
)
CONNECTION_STATES = frozenset(
    {
        "disconnected",
        "connected_read_only",
        "connected_execution_ready",
        "degraded",
    }
)
PARENT_ACTIVE_STATUSES = frozenset(
    {
        "reserved",
        "submitted_open",
        "partially_filled",
        "uncertain_disconnected",
    }
)
DEFAULT_BROKER_SNAPSHOT_MAX_AGE_MS = 360_000
_MAX_BROKER_TIMESTAMP_MS = 4_102_444_800_000
BROKER_VALUATION_CORE_FIELDS = (
    "account_type",
    "base_currency",
    "net_liquidation",
    "cash_balance",
    "available_funds",
    "excess_liquidity",
)
INITIAL_FUNDING_UNVERIFIED_MESSAGES: dict[str, str] = {
    "account_type_not_cash": (
        "Margin account is ineligible for automatic USD cash onboarding"
    ),
    "non_usd_base_currency": (
        "Non-USD base currency is ineligible for automatic USD cash onboarding"
    ),
    "read_only_unverified": (
        "Gateway read-only API attestation is missing or unverified"
    ),
    "snapshot_missing": "Broker account valuation snapshot has not been recorded yet",
    "snapshot_stale": "Broker account valuation snapshot is stale beyond max age",
    "snapshot_incomplete": (
        "Broker account snapshot is missing required type currency or balance tags"
    ),
    "account_not_ready": (
        "Broker reported account not ready during initial funding check"
    ),
    "foreign_currency_balance_present": (
        "Foreign currency balance prevents automatic USD cash onboarding"
    ),
    "existing_positions_present": (
        "Pre-existing broker positions prevent automatic cash capital seeding"
    ),
    "open_orders_present": (
        "Open broker orders prevent automatic initial cash capital seeding"
    ),
    "margin_requirement_present": (
        "Non-zero initial margin requirement prevents cash capital seeding"
    ),
    "zero_cash_balance": (
        "Broker reported zero cash balance so allocatable capital remains 0"
    ),
    "negative_cash_balance": (
        "Broker reported negative cash balance so allocatable capital remains 0"
    ),
    "cash_balances_unsettled_or_divergent": (
        "Net liquidation cash available funds and settled cash do not match"
    ),
    "unverified_placeholder": (
        "Initial allocatable cash capital has not been verified yet"
    ),
}
INITIAL_FUNDING_UNVERIFIED_REASONS = frozenset(INITIAL_FUNDING_UNVERIFIED_MESSAGES)
_UNSET = object()
_HEX64 = re.compile(r"[0-9a-f]{64}", re.ASCII)
_STRATEGY_ID = re.compile(r"[a-z][a-z0-9_.-]{0,78}", re.ASCII)
_STRATEGY_VERSION = re.compile(r"[A-Za-z0-9][A-Za-z0-9_.-]{0,31}", re.ASCII)

SUBACCOUNTS_PRIVATE_DIR = "private-subaccounts"
SUBACCOUNTS_DB_FILENAME = "subaccounts.sqlite3"


@dataclass(frozen=True)
class EntityValuationInspection:
    """Read-only broker valuation snapshot, funding verification, and split reconciliation status."""

    account_id: str
    environment: str
    currency: str
    verified_capital: Decimal
    allocated_capital: Decimal
    unallocated_cash: Decimal
    entity_cash: Decimal
    execution_enabled: bool
    freshness: str
    complete: bool
    missing_fields: tuple[str, ...]
    account_type: str | None
    base_currency: str | None
    as_of_ms: int | None
    max_age_ms: int
    net_liquidation: Decimal | None
    cash_balance: Decimal | None
    settled_cash: Decimal | None
    available_funds: Decimal | None
    excess_liquidity: Decimal | None
    unrealized_pnl: Decimal | None
    position_count: int | None
    open_order_count: int | None
    initial_funding_status: str
    initial_funding_verified: bool
    initial_funding_reason: str | None
    initial_funding_message: str
    invariant_holds: bool
    internal_tree_status: str
    broker_reconciled: bool
    broker_status: str


class CoordinatorError(ValueError):
    """Execution coordinator error carrying a fixed machine-readable reason code."""

    def __init__(self, code: str, detail: str | None = None) -> None:
        self.code = code
        self.detail = detail or code
        super().__init__(f"{code}: {detail}" if detail else code)


class BrokerDisconnectError(CoordinatorError):
    """Raised when venue transport drops and order acceptance is uncertain."""

    def __init__(self, detail: str | None = None) -> None:
        super().__init__("broker_transport_disconnected", detail)


class BrokerOrderRejectedError(CoordinatorError):
    """Raised when venue explicitly rejects an order prior to acceptance."""

    def __init__(self, detail: str | None = None) -> None:
        super().__init__("broker_order_rejected", detail)


def default_subaccounts_db_path(
    data_root: Path | str, *, create_dir: bool = True
) -> Path:
    """Resolve and validate $FERTILE_DATA_ROOT/private-subaccounts/subaccounts.sqlite3."""
    root = Path(data_root)
    if not root.is_absolute() or root.is_symlink() or not root.is_dir():
        raise CoordinatorError("unsafe_data_root", str(root))
    if root.resolve() != root:
        raise CoordinatorError("unsafe_data_root", str(root))
    folder = root / SUBACCOUNTS_PRIVATE_DIR
    if create_dir:
        folder.mkdir(mode=0o700, exist_ok=True)
    if folder.exists() or folder.is_symlink():
        st = folder.lstat()
        if (
            not stat.S_ISDIR(st.st_mode)
            or stat.S_IMODE(st.st_mode) != 0o700
            or st.st_uid != os.getuid()
        ):
            raise CoordinatorError("unsafe_private_directory", str(folder))
    return folder / SUBACCOUNTS_DB_FILENAME


def _validate_hex64(value: object, *, field: str) -> str:
    if not isinstance(value, str) or not _HEX64.fullmatch(value):
        raise CoordinatorError("invalid_digest", f"{field}: expected 64-char sha256")
    return value


def _validate_strategy_id(value: object, *, field: str = "strategy_id") -> str:
    if not isinstance(value, str) or not _STRATEGY_ID.fullmatch(value):
        raise CoordinatorError("invalid_strategy_id", field)
    validate_ref(value, field=field)
    return value


def _validate_strategy_version(
    value: object, *, field: str = "strategy_version"
) -> str:
    if not isinstance(value, str) or not _STRATEGY_VERSION.fullmatch(value):
        raise CoordinatorError("invalid_strategy_version", field)
    validate_ref(value, field=field)
    return value


def _format_strategy_ref(strategy_id: str, strategy_version: str) -> str:
    return validate_strategy_ref(f"{strategy_id}@v{strategy_version}")


@dataclass(frozen=True, init=False)
class QuoteSnapshot:
    """Exact two-sided top-of-book quote snapshot."""

    symbol: str
    bid: Decimal
    ask: Decimal
    bid_size: int
    ask_size: int
    observed_ns: int
    realtime: bool
    instrument_id: int | None

    def __init__(
        self,
        symbol: str,
        bid: Decimal | int | str,
        ask: Decimal | int | str,
        bid_size: int,
        ask_size: int,
        observed_ns: int,
        realtime: bool = True,
        instrument_id: int | None = None,
    ) -> None:
        sym = validate_symbol(symbol)
        bid_px = exact_decimal(bid, field="bid", allow_negative=False, allow_zero=False)
        ask_px = exact_decimal(ask, field="ask", allow_negative=False, allow_zero=False)
        if bid_px > ask_px:
            raise CoordinatorError(
                "crossed_quote", f"{sym}: bid {bid_px} > ask {ask_px}"
            )
        b_sz = exact_int(bid_size, field="bid_size", min_value=1)
        a_sz = exact_int(ask_size, field="ask_size", min_value=1)
        obs = exact_int(observed_ns, field="observed_ns", min_value=1)
        rt = exact_bool(realtime, field="realtime")
        if not rt:
            raise CoordinatorError("delayed_quote_rejected", sym)
        object.__setattr__(self, "symbol", sym)
        object.__setattr__(self, "bid", bid_px)
        object.__setattr__(self, "ask", ask_px)
        object.__setattr__(self, "bid_size", b_sz)
        object.__setattr__(self, "ask_size", a_sz)
        object.__setattr__(self, "observed_ns", obs)
        object.__setattr__(self, "realtime", rt)
        if instrument_id is not None:
            exact_int(
                instrument_id, field="instrument_id", min_value=1, max_value=2**32 - 1
            )
        object.__setattr__(self, "instrument_id", instrument_id)

    @property
    def mid_price(self) -> Decimal:
        with localcontext(LEDGER_CONTEXT):
            return (self.bid + self.ask) / Decimal(2)


@dataclass(frozen=True, init=False)
class SubAccountTargetIntent:
    """Target whole-share holding intent emitted for one virtual sub-account."""

    sub_account_id: str
    symbol: str
    target_shares: int
    signal_ts_ns: int
    reference_price: Decimal | None
    priority: int
    estimated_fee: Decimal
    multiplier: Decimal
    asset: str

    def __init__(
        self,
        sub_account_id: str,
        symbol: str,
        target_shares: int,
        signal_ts_ns: int,
        reference_price: Decimal | int | str | None = None,
        priority: int = 0,
        estimated_fee: Decimal | int | str = ZERO,
        multiplier: Decimal | int | str = ONE,
        asset: str = "stock",
    ) -> None:
        sid = validate_account_alias(sub_account_id, field="sub_account_id")
        sym = validate_symbol(symbol)
        if asset not in ("stock", "etf"):
            raise CoordinatorError("unverified_instrument")
        object.__setattr__(self, "asset", asset)
        tgt = exact_int(
            target_shares,
            field="target_shares",
            min_value=0,
            max_value=2**63 - 1,
        )
        sig_ns = exact_int(signal_ts_ns, field="signal_ts_ns", min_value=1)
        prio = exact_int(
            priority, field="priority", min_value=-1_000_000, max_value=1_000_000
        )
        ref_px = (
            None
            if reference_price is None
            else exact_decimal(
                reference_price,
                field="reference_price",
                allow_negative=False,
                allow_zero=False,
            )
        )
        est_fee = exact_decimal(
            estimated_fee, field="estimated_fee", allow_negative=False
        )
        mult = exact_decimal(
            multiplier,
            field="multiplier",
            allow_negative=False,
            allow_zero=False,
        )
        object.__setattr__(self, "sub_account_id", sid)
        object.__setattr__(self, "symbol", sym)
        object.__setattr__(self, "target_shares", tgt)
        object.__setattr__(self, "signal_ts_ns", sig_ns)
        object.__setattr__(self, "priority", prio)
        object.__setattr__(self, "reference_price", ref_px)
        object.__setattr__(self, "estimated_fee", est_fee)
        object.__setattr__(self, "multiplier", mult)


@dataclass(frozen=True)
class BrokerOrderRequest:
    """Entity-level aggregated order submitted to an isolated venue adapter."""

    tracking_id: str
    account_id: str
    environment: str
    symbol: str
    side: str
    quantity: int
    limit_price: Decimal
    multiplier: Decimal


@dataclass(frozen=True)
class BrokerOpenOrderFact:
    """Broker-reported open order for read-before-retry reconciliation."""

    broker_order_id: str
    symbol: str
    side: str
    quantity: int
    filled_quantity: int
    limit_price: Decimal
    tracking_id: str | None = None

    def __post_init__(self) -> None:
        validate_ref(self.broker_order_id, field="broker_order_id")
        sym = validate_symbol(self.symbol)
        if self.side not in {"buy", "sell"}:
            raise CoordinatorError("invalid_order_side", str(self.side))
        qty = exact_int(self.quantity, field="quantity", min_value=1)
        filled = exact_int(
            self.filled_quantity,
            field="filled_quantity",
            min_value=0,
            max_value=qty,
        )
        px = exact_decimal(
            self.limit_price,
            field="limit_price",
            allow_negative=False,
            allow_zero=False,
        )
        tid = (
            None
            if self.tracking_id is None
            else validate_ref(self.tracking_id, field="tracking_id")
        )
        object.__setattr__(self, "symbol", sym)
        object.__setattr__(self, "quantity", qty)
        object.__setattr__(self, "filled_quantity", filled)
        object.__setattr__(self, "limit_price", px)
        object.__setattr__(self, "tracking_id", tid)


@dataclass(frozen=True, init=False)
class BrokerFillFact:
    """Broker-reported execution fill callback or reconciliation record."""

    broker_fill_id: str
    symbol: str
    side: str
    filled_quantity: int
    fill_price: Decimal
    at_ms: int
    broker_fee: Decimal | None
    tracking_id: str | None
    broker_order_id: str | None

    def __init__(
        self,
        broker_fill_id: str,
        symbol: str,
        side: str,
        filled_quantity: int,
        fill_price: Decimal | int | str,
        at_ms: int,
        broker_fee: Decimal | int | str | None = ZERO,
        tracking_id: str | None = None,
        broker_order_id: str | None = None,
    ) -> None:
        validate_ref(broker_fill_id, field="broker_fill_id")
        sym = validate_symbol(symbol)
        if side not in {"buy", "sell"}:
            raise CoordinatorError("invalid_order_side", str(side))
        qty = exact_int(filled_quantity, field="filled_quantity", min_value=1)
        px = exact_decimal(
            fill_price,
            field="fill_price",
            allow_negative=False,
            allow_zero=False,
        )
        ts = exact_int(at_ms, field="at_ms", min_value=1)
        fee = (
            None
            if broker_fee is None
            else exact_decimal(broker_fee, field="broker_fee", allow_negative=False)
        )
        tid = (
            None
            if tracking_id is None
            else validate_ref(tracking_id, field="tracking_id")
        )
        oid = (
            None
            if broker_order_id is None
            else validate_ref(broker_order_id, field="broker_order_id")
        )
        object.__setattr__(self, "broker_fill_id", broker_fill_id)
        object.__setattr__(self, "symbol", sym)
        object.__setattr__(self, "side", side)
        object.__setattr__(self, "filled_quantity", qty)
        object.__setattr__(self, "fill_price", px)
        object.__setattr__(self, "at_ms", ts)
        object.__setattr__(self, "broker_fee", fee)
        object.__setattr__(self, "tracking_id", tid)
        object.__setattr__(self, "broker_order_id", oid)


def _require_quote(value: object) -> QuoteSnapshot:
    if not isinstance(value, QuoteSnapshot):
        raise TypeError("quote: expected QuoteSnapshot")
    return value


def _require_fill(value: object) -> BrokerFillFact:
    if not isinstance(value, BrokerFillFact):
        raise TypeError("fill: expected BrokerFillFact")
    return value


class OrderAdapter(Protocol):
    """Isolated per-entity execution venue adapter boundary."""

    @property
    def account_id(self) -> str: ...

    @property
    def environment(self) -> str: ...

    @property
    def venue_name(self) -> str: ...

    @property
    def read_only_market_gateway(self) -> bool: ...

    def current_quote(self, symbol: str) -> QuoteSnapshot | None: ...

    def submit_order(self, order: BrokerOrderRequest) -> str: ...


@runtime_checkable
class BrokerVenueAdapter(OrderAdapter, Protocol):
    """Venues supporting recovery by snapshot. IOC venues require final reports."""

    def fetch_open_orders(self) -> tuple[BrokerOpenOrderFact, ...]: ...

    def fetch_recent_fills(self) -> tuple[BrokerFillFact, ...]: ...


class IsolatedBrokerTestDouble:
    """Deterministic offline broker double for isolated Paper or Live testing."""

    def __init__(
        self,
        *,
        account_id: str,
        environment: str,
        venue_name: str | None = None,
        read_only_market_gateway: bool = True,
    ) -> None:
        self._account_id = validate_account_alias(account_id)
        self._environment = validate_environment(environment)
        self._venue_name = venue_name or f"ibkr_{self._environment}_double"
        self._read_only_market_gateway = exact_bool(
            read_only_market_gateway, field="read_only_market_gateway"
        )
        self._quotes: dict[str, QuoteSnapshot] = {}
        self._submitted_orders: list[BrokerOrderRequest] = []
        self._open_orders: dict[str, BrokerOpenOrderFact] = {}
        self._recent_fills: list[BrokerFillFact] = []
        self._confirmed_drops: set[str] = set()
        self._next_order_seq = 1
        self.fail_next_submit_disconnect = False
        self.drop_on_disconnect = False
        self.reject_next_submit_reason: str | None = None

    @property
    def account_id(self) -> str:
        return self._account_id

    @property
    def environment(self) -> str:
        return self._environment

    @property
    def venue_name(self) -> str:
        return self._venue_name

    @property
    def read_only_market_gateway(self) -> bool:
        return self._read_only_market_gateway

    @property
    def submitted_orders(self) -> tuple[BrokerOrderRequest, ...]:
        return tuple(self._submitted_orders)

    def set_quote(self, quote: QuoteSnapshot) -> None:
        checked = _require_quote(quote)
        self._quotes[checked.symbol] = checked

    def current_quote(self, symbol: str) -> QuoteSnapshot | None:
        return self._quotes.get(validate_symbol(symbol))

    def submit_order(self, order: BrokerOrderRequest) -> str:
        if order.account_id != self._account_id:
            raise CoordinatorError(
                "cross_account_submission_forbidden",
                f"order account {order.account_id} != adapter {self._account_id}",
            )
        if order.environment != self._environment:
            raise CoordinatorError(
                "cross_environment_submission_forbidden",
                f"order env {order.environment} != adapter {self._environment}",
            )
        if self.reject_next_submit_reason is not None:
            reason = self.reject_next_submit_reason
            self.reject_next_submit_reason = None
            raise BrokerOrderRejectedError(reason)
        if self.fail_next_submit_disconnect:
            self.fail_next_submit_disconnect = False
            if self.drop_on_disconnect:
                self._confirmed_drops.add(order.tracking_id)
            else:
                oid = f"{self._environment}-ord-{self._next_order_seq}"
                self._next_order_seq += 1
                self._submitted_orders.append(order)
                self._open_orders[oid] = BrokerOpenOrderFact(
                    broker_order_id=oid,
                    symbol=order.symbol,
                    side=order.side,
                    quantity=order.quantity,
                    filled_quantity=0,
                    limit_price=order.limit_price,
                    tracking_id=order.tracking_id,
                )
            raise BrokerDisconnectError("simulated_disconnect_during_send")

        oid = f"{self._environment}-ord-{self._next_order_seq}"
        self._next_order_seq += 1
        self._submitted_orders.append(order)
        self._open_orders[oid] = BrokerOpenOrderFact(
            broker_order_id=oid,
            symbol=order.symbol,
            side=order.side,
            quantity=order.quantity,
            filled_quantity=0,
            limit_price=order.limit_price,
            tracking_id=order.tracking_id,
        )
        return oid

    def confirmed_not_received(self, tracking_id: str) -> bool:
        return tracking_id in self._confirmed_drops

    def inject_broker_fill(self, fill: BrokerFillFact) -> BrokerFillFact:
        self._recent_fills.append(fill)
        if fill.broker_order_id and fill.broker_order_id in self._open_orders:
            cur = self._open_orders[fill.broker_order_id]
            new_filled = cur.filled_quantity + fill.filled_quantity
            if new_filled >= cur.quantity:
                self._open_orders.pop(fill.broker_order_id, None)
            else:
                self._open_orders[fill.broker_order_id] = BrokerOpenOrderFact(
                    broker_order_id=cur.broker_order_id,
                    symbol=cur.symbol,
                    side=cur.side,
                    quantity=cur.quantity,
                    filled_quantity=new_filled,
                    limit_price=cur.limit_price,
                    tracking_id=cur.tracking_id,
                )
        return fill

    def inject_external_open_order(self, order: BrokerOpenOrderFact) -> None:
        self._open_orders[order.broker_order_id] = order

    def cancel_broker_order(self, broker_order_id: str) -> None:
        self._open_orders.pop(broker_order_id, None)

    def fetch_open_orders(self) -> tuple[BrokerOpenOrderFact, ...]:
        return tuple(self._open_orders.values())

    def fetch_recent_fills(self) -> tuple[BrokerFillFact, ...]:
        return tuple(self._recent_fills)


@dataclass(frozen=True)
class ChildOrderLeg:
    """Child virtual sub-account leg inside one aggregated parent broker order."""

    sub_account_id: str
    child_tracking_id: str
    requested_quantity: int
    filled_quantity: int
    apportioned_fee: Decimal
    priority: int
    strategy_version_ref: str | None
    binding_revision: int

    @property
    def remaining_quantity(self) -> int:
        return self.requested_quantity - self.filled_quantity

    def to_dict(self) -> dict[str, object]:
        return {
            "apportioned_fee": fmt(self.apportioned_fee) or "0",
            "binding_revision": self.binding_revision,
            "child_tracking_id": self.child_tracking_id,
            "filled_quantity": self.filled_quantity,
            "priority": self.priority,
            "requested_quantity": self.requested_quantity,
            "strategy_version_ref": self.strategy_version_ref,
            "sub_account_id": self.sub_account_id,
        }

    @classmethod
    def from_dict(cls, payload: Mapping[str, Any]) -> "ChildOrderLeg":
        return cls(
            sub_account_id=str(payload["sub_account_id"]),
            child_tracking_id=str(payload["child_tracking_id"]),
            requested_quantity=int(payload["requested_quantity"]),
            filled_quantity=int(payload["filled_quantity"]),
            apportioned_fee=exact_decimal(payload["apportioned_fee"]),
            priority=int(payload["priority"]),
            strategy_version_ref=(
                None
                if payload.get("strategy_version_ref") is None
                else str(payload["strategy_version_ref"])
            ),
            binding_revision=int(payload["binding_revision"]),
        )


@dataclass(frozen=True)
class CoordinatedParentOrder:
    """Durable entity-level parent order aggregating 1..N same-side child legs."""

    parent_tracking_id: str
    account_id: str
    environment: str
    cycle_id: str
    symbol: str
    side: str
    total_quantity: int
    filled_quantity: int
    limit_price: Decimal
    multiplier: Decimal
    status: str
    broker_order_id: str | None
    children: tuple[ChildOrderLeg, ...]
    total_broker_fee: Decimal
    fee_remainder_log: tuple[dict[str, object], ...]
    created_ns: int
    updated_ns: int

    @property
    def remaining_quantity(self) -> int:
        return self.total_quantity - self.filled_quantity


@dataclass(frozen=True)
class CycleIntentOutcome:
    """Structured decision for one sub-account intent in a coordination cycle."""

    sub_account_id: str
    symbol: str
    signal_ts_ns: int
    target_shares: int
    held_shares: int
    delta_shares: int
    outcome: str
    reason: str
    parent_tracking_id: str | None = None
    child_tracking_id: str | None = None


@dataclass(frozen=True)
class CycleCoordinationReport:
    """Outcome of running one entity coordination cycle."""

    cycle_id: str
    account_id: str
    environment: str
    outcomes: tuple[CycleIntentOutcome, ...]
    parent_orders: tuple[CoordinatedParentOrder, ...]
    submitted_broker_order_count: int


@dataclass(frozen=True)
class ChildFillAllocation:
    """Exact share and cent/sub-cent fee slice allocated to one child leg."""

    sub_account_id: str
    child_tracking_id: str
    filled_shares: int
    apportioned_fee: Decimal
    received_fee_remainder_units: int


@dataclass(frozen=True)
class FillSettlementReceipt:
    """Durable receipt produced by settling a broker fill callback."""

    broker_fill_id: str
    account_id: str
    parent_tracking_id: str | None
    symbol: str
    side: str
    filled_quantity: int
    fill_price: Decimal
    broker_fee: Decimal | None
    fee_quantum: Decimal | None
    attribution_source: str
    duplicate_ignored: bool
    allocations: tuple[ChildFillAllocation, ...]
    fee_over_reserve: bool = False


@dataclass(frozen=True)
class StrategySwitchSnapshot:
    """Observable state of the Safe Strategy Switch FSM for a sub-account."""

    account_id: str
    sub_account_id: str
    switch_state: str
    execution_mode: str
    execution_enabled: bool
    binding_revision: int
    active_strategy_ref: str | None
    pending_strategy_ref: str | None
    pending_strategy_digest: str | None
    legacy_strategy_ref: str | None
    legacy_positions: dict[str, Decimal]
    in_flight_orders: tuple[OrderReservationRecord, ...]
    residual_positions: dict[str, Decimal]
    daily_orders_used: int
    daily_buy_notional_used: Decimal
    day_start_equity: Decimal
    equity_peak: Decimal
    handoff_options: tuple[str, ...]


@dataclass(frozen=True)
class OpenOrderReconcileReport:
    """Outcome of read-before-retry open-order and fill reconciliation."""

    account_id: str
    settled_fills: int
    confirmed_open_orders: int
    released_unaccepted_orders: int
    quarantined_external_fills: int
    quarantined_external_open_orders: int
    quarantined_symbols: tuple[str, ...]


def apportion_whole_shares(
    fill_quantity: int,
    active_legs: Sequence[tuple[str, int, int]],
) -> dict[str, int]:
    """Deterministically apportion whole shares across (sub_account_id, remaining_qty, priority).

    Uses exact pro-rata floor plus largest fractional remainder tie-broken by
    (-priority, sub_account_id). Guarantees 0 <= alloc_i <= remaining_i and
    sum(alloc_i) == fill_quantity.
    """
    f_qty = exact_int(fill_quantity, field="fill_quantity", min_value=1)
    if not active_legs:
        raise CoordinatorError("no_active_child_legs", "cannot apportion to empty legs")

    normalized: list[tuple[str, int, int]] = []
    seen: set[str] = set()
    total_rem = 0
    for sid, rem, prio in active_legs:
        v_sid = validate_account_alias(sid, field="sub_account_id")
        if v_sid in seen:
            raise CoordinatorError("duplicate_child_leg", v_sid)
        seen.add(v_sid)
        v_rem = exact_int(rem, field=f"remaining[{v_sid}]", min_value=1)
        v_prio = exact_int(prio, field=f"priority[{v_sid}]")
        normalized.append((v_sid, v_rem, v_prio))
        total_rem += v_rem

    if f_qty > total_rem:
        raise CoordinatorError(
            "overfill_rejected",
            f"fill_quantity {f_qty} exceeds total remaining {total_rem}",
        )
    if f_qty == total_rem:
        return {sid: rem for sid, rem, _ in normalized}

    base_map: dict[str, int] = {}
    remainders: list[tuple[int, int, str]] = []
    allocated_sum = 0
    for sid, rem, prio in normalized:
        num = f_qty * rem
        base = num // total_rem
        frac_num = num % total_rem
        base_map[sid] = base
        allocated_sum += base
        remainders.append((-frac_num, -prio, sid))

    leftover = f_qty - allocated_sum
    remainders.sort()
    for idx in range(leftover):
        winner_sid = remainders[idx][2]
        base_map[winner_sid] += 1

    return base_map


def apportion_broker_fee(
    broker_fee: Decimal | int | str,
    share_allocations: Sequence[tuple[str, int, int]],
) -> tuple[dict[str, Decimal], dict[str, int], Decimal]:
    """Apportion broker fee to exact cents (or sub-cent fee quantum) with zero drift.

    share_allocations is a sequence of (sub_account_id, filled_shares, priority)
    for children with filled_shares > 0. Returns (fee_by_sub, remainder_units_by_sub, quantum)
    satisfying sum(fee_by_sub.values()) == exact_decimal(broker_fee).
    """
    fee = exact_decimal(broker_fee, field="broker_fee", allow_negative=False)
    active = [
        (
            validate_account_alias(sid, field="sub_account_id"),
            exact_int(qty, field=f"filled_shares[{sid}]", min_value=1),
            exact_int(prio, field=f"priority[{sid}]"),
        )
        for sid, qty, prio in share_allocations
        if exact_int(qty, field=f"filled_shares[{sid}]", min_value=0) > 0
    ]
    if not active:
        raise CoordinatorError("no_filled_child_legs", "no positive share allocations")

    exp = int(fee.as_tuple().exponent)
    quantum = Decimal("0.01") if exp >= -2 else Decimal(1).scaleb(exp)
    if fee == ZERO:
        return (
            {sid: ZERO for sid, _, _ in active},
            {sid: 0 for sid, _, _ in active},
            quantum,
        )

    with localcontext(LEDGER_CONTEXT):
        total_units_dec = fee / quantum
        total_units = int(total_units_dec)
        if Decimal(total_units) * quantum != fee:
            raise CoordinatorError("non_integral_fee_units", str(fee))

        total_shares = sum(qty for _, qty, _ in active)
        units_map: dict[str, int] = {}
        rem_units_map: dict[str, int] = {sid: 0 for sid, _, _ in active}
        ranking: list[tuple[int, int, str]] = []
        base_sum = 0

        for sid, qty, prio in active:
            num = total_units * qty
            base_u = num // total_shares
            rem_num = num % total_shares
            units_map[sid] = base_u
            base_sum += base_u
            ranking.append((-rem_num, -prio, sid))

        leftover_units = total_units - base_sum
        ranking.sort()
        for idx in range(leftover_units):
            winner_sid = ranking[idx][2]
            units_map[winner_sid] += 1
            rem_units_map[winner_sid] += 1

        fee_map = {sid: Decimal(units_map[sid]) * quantum for sid, _, _ in active}
        if sum(fee_map.values(), ZERO) != fee:
            raise CoordinatorError("fee_conservation_violation", str(fee))
        return fee_map, rem_units_map, quantum


COORDINATOR_SCHEMA_SQL = """
CREATE TABLE IF NOT EXISTS ibkr_entity_bindings (
    subject TEXT PRIMARY KEY,
    account_id TEXT NOT NULL UNIQUE REFERENCES entity_accounts(account_id),
    enrollment_digest TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS entity_connection_status (
    account_id TEXT PRIMARY KEY,
    venue TEXT NOT NULL,
    connection_state TEXT NOT NULL DEFAULT 'disconnected',
    read_only_market_gateway INTEGER NOT NULL DEFAULT 1,
    preflight_passed INTEGER NOT NULL DEFAULT 0,
    preflight_digest TEXT,
    preflight_at_ns INTEGER,
    last_heartbeat_ns INTEGER,
    updated_ns INTEGER NOT NULL,
    FOREIGN KEY (account_id) REFERENCES entity_accounts(account_id)
);

CREATE TABLE IF NOT EXISTS entity_broker_snapshots (
    account_id TEXT PRIMARY KEY,
    account_type TEXT,
    base_currency TEXT,
    net_liquidation TEXT,
    cash_balance TEXT,
    settled_cash TEXT,
    available_funds TEXT,
    excess_liquidity TEXT,
    unrealized_pnl TEXT,
    position_count INTEGER,
    open_order_count INTEGER,
    as_of_ms INTEGER,
    max_age_ms INTEGER NOT NULL DEFAULT 360000,
    funding_verified INTEGER NOT NULL DEFAULT 0,
    funding_unverified_reason TEXT,
    broker_reconciled INTEGER NOT NULL DEFAULT 0,
    updated_ns INTEGER NOT NULL,
    FOREIGN KEY (account_id) REFERENCES entity_accounts(account_id)
);

CREATE TABLE IF NOT EXISTS entity_live_grants (
    account_id TEXT PRIMARY KEY,
    operator TEXT NOT NULL,
    parent_profile_digest TEXT NOT NULL,
    issued_ns INTEGER NOT NULL,
    armed_ns INTEGER NOT NULL,
    expires_ns INTEGER NOT NULL,
    persistent INTEGER NOT NULL DEFAULT 0,
    account_subject TEXT,
    revoked INTEGER NOT NULL DEFAULT 0,
    updated_ns INTEGER NOT NULL,
    FOREIGN KEY (account_id) REFERENCES entity_accounts(account_id)
);

CREATE TABLE IF NOT EXISTS entity_live_grant_history (
    history_id INTEGER PRIMARY KEY AUTOINCREMENT,
    action TEXT NOT NULL,
    account_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    operator TEXT NOT NULL,
    parent_profile_digest TEXT,
    account_subject TEXT,
    persistent INTEGER NOT NULL DEFAULT 0,
    issued_ns INTEGER,
    expires_ns INTEGER,
    reason TEXT NOT NULL,
    event_ns INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS subaccount_strategy_bindings (
    account_id TEXT NOT NULL,
    sub_account_id TEXT NOT NULL,
    binding_revision INTEGER NOT NULL DEFAULT 1,
    strategy_id TEXT,
    strategy_version TEXT,
    strategy_digest TEXT,
    execution_mode TEXT NOT NULL DEFAULT 'disabled',
    switch_state TEXT NOT NULL DEFAULT 'steady',
    pending_strategy_id TEXT,
    pending_strategy_version TEXT,
    pending_strategy_digest TEXT,
    legacy_strategy_ref TEXT,
    legacy_positions_json TEXT NOT NULL DEFAULT '{}',
    last_consumed_signal_ns INTEGER NOT NULL DEFAULT 0,
    last_signal_json TEXT,
    block_reason TEXT,
    updated_ns INTEGER NOT NULL,
    PRIMARY KEY (account_id, sub_account_id),
    FOREIGN KEY (account_id, sub_account_id)
        REFERENCES virtual_sub_accounts(account_id, sub_account_id)
);

CREATE TABLE IF NOT EXISTS strategy_catalog_sync (
    strategy_id TEXT NOT NULL,
    strategy_version TEXT NOT NULL,
    strategy_digest TEXT NOT NULL,
    synced_ns INTEGER NOT NULL,
    PRIMARY KEY (strategy_id, strategy_version)
);

CREATE TABLE IF NOT EXISTS coordinated_parent_orders (
    parent_tracking_id TEXT PRIMARY KEY,
    account_id TEXT NOT NULL,
    environment TEXT NOT NULL,
    cycle_id TEXT NOT NULL,
    instrument_symbol TEXT NOT NULL,
    side TEXT NOT NULL,
    total_quantity INTEGER NOT NULL,
    filled_quantity INTEGER NOT NULL DEFAULT 0,
    limit_price TEXT NOT NULL,
    multiplier TEXT NOT NULL,
    status TEXT NOT NULL,
    broker_order_id TEXT,
    children_json TEXT NOT NULL,
    total_broker_fee TEXT NOT NULL DEFAULT '0',
    fee_remainder_log_json TEXT NOT NULL DEFAULT '[]',
    created_ns INTEGER NOT NULL,
    updated_ns INTEGER NOT NULL,
    FOREIGN KEY (account_id) REFERENCES entity_accounts(account_id)
);

CREATE INDEX IF NOT EXISTS idx_parent_orders_account_status
    ON coordinated_parent_orders(account_id, status);

CREATE TABLE IF NOT EXISTS coordinated_fill_receipts (
    account_id TEXT NOT NULL,
    broker_fill_id TEXT NOT NULL,
    parent_tracking_id TEXT,
    instrument_symbol TEXT NOT NULL,
    side TEXT NOT NULL,
    filled_quantity INTEGER NOT NULL,
    fill_price TEXT NOT NULL,
    broker_fee TEXT,
    fee_quantum TEXT,
    at_ms INTEGER NOT NULL,
    attribution_source TEXT NOT NULL,
    apportionment_json TEXT NOT NULL,
    recorded_ns INTEGER NOT NULL,
    PRIMARY KEY (account_id, broker_fill_id),
    FOREIGN KEY (account_id) REFERENCES entity_accounts(account_id)
);

CREATE TABLE IF NOT EXISTS coordinator_conflicts (
    account_id TEXT NOT NULL,
    recorded_ns INTEGER NOT NULL,
    reason TEXT NOT NULL,
    evidence TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS symbol_quarantine_fences (
    account_id TEXT NOT NULL,
    instrument_symbol TEXT NOT NULL,
    active INTEGER NOT NULL DEFAULT 1,
    reason TEXT NOT NULL,
    detected_at_ns INTEGER NOT NULL,
    cleared_at_ns INTEGER,
    cleared_by TEXT,
    PRIMARY KEY (account_id, instrument_symbol),
    FOREIGN KEY (account_id) REFERENCES entity_accounts(account_id)
);

CREATE TABLE IF NOT EXISTS signal_watermarks (
    account_id TEXT NOT NULL,
    sub_account_id TEXT NOT NULL,
    symbol TEXT NOT NULL,
    consumed_ns INTEGER NOT NULL,
    PRIMARY KEY(account_id, sub_account_id, symbol)
);

CREATE TABLE IF NOT EXISTS coordinator_cycle_decisions (
    decision_id INTEGER PRIMARY KEY AUTOINCREMENT,
    cycle_id TEXT NOT NULL,
    account_id TEXT NOT NULL,
    sub_account_id TEXT NOT NULL,
    instrument_symbol TEXT NOT NULL,
    signal_ts_ns INTEGER NOT NULL,
    target_shares INTEGER NOT NULL,
    held_shares INTEGER NOT NULL,
    delta_shares INTEGER NOT NULL,
    reference_price TEXT,
    outcome TEXT NOT NULL,
    reason TEXT NOT NULL,
    parent_tracking_id TEXT,
    child_tracking_id TEXT,
    created_ns INTEGER NOT NULL
);

CREATE TABLE IF NOT EXISTS attribution_snapshots (
    record_id INTEGER PRIMARY KEY AUTOINCREMENT,
    account_id TEXT NOT NULL,
    sub_account_id TEXT,
    venue_bucket TEXT NOT NULL,
    strategy_version_ref TEXT,
    instrument_symbol TEXT NOT NULL,
    event_ref TEXT NOT NULL,
    at_ns INTEGER NOT NULL,
    target_shares INTEGER,
    filled_shares INTEGER NOT NULL DEFAULT 0,
    fill_price TEXT,
    fee TEXT,
    fee_known INTEGER NOT NULL DEFAULT 1,
    quote_known INTEGER NOT NULL DEFAULT 1,
    realized_pnl TEXT,
    note TEXT,
    UNIQUE(account_id, venue_bucket, event_ref)
);
"""


class SubAccountCoordinator:
    """Per-entity multi-sub-account order coordinator with Paper/Live isolation."""

    def __init__(
        self,
        db_path: Path | str,
        *,
        reset_execution_on_startup: bool = True,
    ) -> None:
        exact_bool(reset_execution_on_startup, field="reset_execution_on_startup")
        self.risk_engine = SubAccountRiskEngine(
            db_path, reset_execution_on_startup=reset_execution_on_startup
        )
        self._adapters: dict[str, OrderAdapter] = {}
        self._init_coordinator_tables(reset_on_startup=reset_execution_on_startup)

    @classmethod
    def _join_supervisor(cls, db_path: Path) -> "SubAccountCoordinator":
        """Attach a child to the running owner, without resetting its other channel.

        Only the host owns startup/reconnect resets. A child receives no adapter
        or grant here. A persisted Live grant is never sufficient to restore one
        without explicit Authority hand-off verification.
        """
        worker = cls.__new__(cls)
        worker.risk_engine = SubAccountRiskEngine.__new__(SubAccountRiskEngine)
        worker.risk_engine._connect(db_path)
        worker._adapters = {}
        worker.risk_engine._conn.executescript(COORDINATOR_SCHEMA_SQL)
        with worker.risk_engine._immediate_tx() as db:
            worker.risk_engine._ensure_live_grant_columns_tx(db)
        return worker

    def close(self) -> None:
        self._adapters.clear()
        self.risk_engine.close()

    def __enter__(self) -> "SubAccountCoordinator":
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        self.close()

    def _init_coordinator_tables(self, *, reset_on_startup: bool) -> None:
        now = time.time_ns()
        with self.risk_engine._lock:
            self.risk_engine._conn.executescript(COORDINATOR_SCHEMA_SQL)
        with self.risk_engine._immediate_tx() as db:
            self.risk_engine._ensure_live_grant_columns_tx(db)
            # Re-verify persistent Live grants now that ibkr_entity_bindings exists.
            for aid in list(self.risk_engine._live_grants):
                grant = self.risk_engine._live_grants[aid]
                if not grant.persistent:
                    continue
                bound = self.risk_engine._bound_account_subject_tx(db, aid)
                if (
                    grant.account_subject is not None and bound != grant.account_subject
                ) or (grant.account_subject is None and bound is not None):
                    self.risk_engine._live_grants.pop(aid, None)
            if reset_on_startup:
                db.execute(
                    """
                    UPDATE entity_live_grants
                       SET revoked = 1, updated_ns = ?
                     WHERE revoked = 0 AND persistent = 0
                    """,
                    (now,),
                )
                db.execute(
                    """
                    UPDATE subaccount_strategy_bindings
                       SET execution_mode = CASE
                               WHEN switch_state != 'steady' THEN 'pausing_old_binding'
                               WHEN strategy_id IS NOT NULL THEN 'signal_only'
                               ELSE 'disabled'
                           END,
                           updated_ns = ?
                     WHERE execution_mode = 'execution_enabled'
                    """,
                    (now,),
                )
            else:
                db.execute(
                    """
                    UPDATE entity_live_grants
                       SET revoked = 1, updated_ns = ?
                     WHERE revoked = 0 AND persistent = 0
                    """,
                    (now,),
                )
                loaded_persistent = sorted(
                    aid
                    for aid, g in self.risk_engine._live_grants.items()
                    if g.persistent
                )
                if loaded_persistent:
                    placeholders = ",".join("?" for _ in loaded_persistent)
                    db.execute(
                        f"""
                        UPDATE subaccount_strategy_bindings
                           SET execution_mode = CASE
                                   WHEN switch_state != 'steady' THEN 'pausing_old_binding'
                                   WHEN strategy_id IS NOT NULL THEN 'signal_only'
                                   ELSE 'disabled'
                               END,
                               updated_ns = ?
                         WHERE execution_mode = 'execution_enabled'
                           AND account_id IN (
                               SELECT account_id FROM entity_accounts
                                WHERE environment = 'live'
                                  AND account_id NOT IN ({placeholders})
                           )
                        """,
                        (now, *loaded_persistent),
                    )
                else:
                    db.execute(
                        """
                        UPDATE subaccount_strategy_bindings
                           SET execution_mode = CASE
                                   WHEN switch_state != 'steady' THEN 'pausing_old_binding'
                                   WHEN strategy_id IS NOT NULL THEN 'signal_only'
                                   ELSE 'disabled'
                               END,
                               updated_ns = ?
                         WHERE execution_mode = 'execution_enabled'
                           AND account_id IN (
                               SELECT account_id FROM entity_accounts WHERE environment = 'live'
                           )
                        """,
                        (now,),
                    )

    def attach_venue_adapter(self, account_id: str, adapter: OrderAdapter) -> None:
        """Bind an isolated venue adapter to one entity account without auto-arming."""
        aid = validate_account_alias(account_id)
        if adapter.account_id != aid:
            raise CoordinatorError(
                "adapter_account_mismatch",
                f"adapter {adapter.account_id} != entity {aid}",
            )
        now = time.time_ns()
        with self.risk_engine._immediate_tx() as db:
            ent = self.risk_engine._require_entity_row_tx(db, aid)
            env = str(ent["environment"])
            if adapter.environment != env:
                raise CoordinatorError(
                    "adapter_environment_mismatch",
                    f"adapter env {adapter.environment} != entity env {env}",
                )
            if env == "live" and not adapter.read_only_market_gateway:
                raise CoordinatorError(
                    "read_only_market_gateway_required",
                    f"{aid}: Live market gateway must enforce ReadOnlyApi=yes",
                )
            for other_aid, other_adapter in self._adapters.items():
                if other_aid != aid and other_adapter is adapter:
                    raise CoordinatorError(
                        "shared_adapter_forbidden",
                        f"adapter already bound to {other_aid}",
                    )
            self._adapters[aid] = adapter
            db.execute(
                """
                INSERT INTO entity_connection_status (
                    account_id, venue, connection_state, read_only_market_gateway,
                    preflight_passed, preflight_digest, preflight_at_ns,
                    last_heartbeat_ns, updated_ns
                ) VALUES (?, ?, 'connected_read_only', ?, 0, NULL, NULL, ?, ?)
                ON CONFLICT(account_id) DO UPDATE SET
                    venue = excluded.venue,
                    connection_state = 'connected_read_only',
                    read_only_market_gateway = excluded.read_only_market_gateway,
                    last_heartbeat_ns = excluded.last_heartbeat_ns,
                    updated_ns = excluded.updated_ns
                """,
                (
                    aid,
                    adapter.venue_name,
                    int(bool(adapter.read_only_market_gateway)),
                    now,
                    now,
                ),
            )

    def register_entity_account(
        self,
        account_id: str,
        *,
        environment: str,
        currency: str,
        verified_capital: Decimal | int | str,
        venue: str | None = None,
        read_only_market_gateway: bool = True,
        now_ns: int | None = None,
    ) -> EntityLedger:
        """Register an entity account; always defaults to disabled (execution_enabled=False)."""
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        ro_gw = exact_bool(read_only_market_gateway, field="read_only_market_gateway")
        if environment == "live" and not ro_gw:
            raise CoordinatorError(
                "read_only_market_gateway_required",
                "Live entity requires ReadOnlyApi=yes market gateway",
            )
        venue_label = f"ibkr_{environment}" if venue is None else venue
        validate_ref(venue_label, field="venue")
        with self.risk_engine._immediate_tx() as db:
            ledger = self.risk_engine.register_entity_account(
                account_id,
                environment=environment,
                currency=currency,
                verified_capital=verified_capital,
                execution_enabled=False,
                now_ns=ts,
            )
            db.execute(
                """
                INSERT INTO entity_connection_status (
                    account_id, venue, connection_state, read_only_market_gateway,
                    preflight_passed, preflight_digest, preflight_at_ns,
                    last_heartbeat_ns, updated_ns
                ) VALUES (?, ?, 'disconnected', ?, 0, NULL, NULL, NULL, ?)
                """,
                (ledger.account_id, venue_label, int(ro_gw), ts),
            )
        return ledger

    @staticmethod
    def _normalize_broker_account_type(account_type: str | None) -> str | None:
        if account_type is None or account_type == "unknown":
            return None
        if account_type in ("cash", "margin"):
            return account_type
        raise CoordinatorError("invalid_account_type", str(account_type))

    @staticmethod
    def _validate_unverified_reason(reason: str | None) -> str | None:
        if reason is None:
            return None
        if (
            not isinstance(reason, str)
            or reason not in INITIAL_FUNDING_UNVERIFIED_REASONS
        ):
            raise CoordinatorError("invalid_unverified_reason", str(reason))
        return reason

    def _upsert_broker_snapshot_tx(
        self,
        db: sqlite3.Connection,
        account_id: str,
        *,
        account_type: str | None,
        base_currency: str | None,
        net_liquidation: Decimal | int | str | None,
        cash_balance: Decimal | int | str | None,
        settled_cash: Decimal | int | str | None,
        available_funds: Decimal | int | str | None,
        excess_liquidity: Decimal | int | str | None,
        unrealized_pnl: Decimal | int | str | None,
        position_count: int | None,
        open_order_count: int | None,
        as_of_ms: int | None,
        max_age_ms: int,
        funding_verified: bool,
        funding_unverified_reason: str | None,
        broker_reconciled: bool | None,
        update_valuation: bool,
        ts: int,
    ) -> None:
        norm_type = self._normalize_broker_account_type(account_type)
        norm_ccy = None if base_currency is None else validate_currency(base_currency)
        norm_reason = (
            None
            if funding_verified
            else self._validate_unverified_reason(funding_unverified_reason)
        )
        age_cap = exact_int(
            max_age_ms, field="max_age_ms", min_value=1_000, max_value=86_400_000
        )

        def opt_money(value: Decimal | int | str | None, field: str) -> str | None:
            if value is None:
                return None
            parsed = exact_decimal(
                value, field=field, allow_negative=True, allow_zero=True
            )
            return fmt(parsed) or "0"

        nlv_s = opt_money(net_liquidation, "net_liquidation")
        cash_s = opt_money(cash_balance, "cash_balance")
        settled_s = opt_money(settled_cash, "settled_cash")
        avail_s = opt_money(available_funds, "available_funds")
        excess_s = opt_money(excess_liquidity, "excess_liquidity")
        unreal_s = opt_money(unrealized_pnl, "unrealized_pnl")
        pos_cnt = (
            None
            if position_count is None
            else exact_int(
                position_count,
                field="position_count",
                min_value=0,
                max_value=1_000_000,
            )
        )
        ord_cnt = (
            None
            if open_order_count is None
            else exact_int(
                open_order_count,
                field="open_order_count",
                min_value=0,
                max_value=1_000_000,
            )
        )
        stamp_ms: int | None = None
        if as_of_ms is not None:
            stamp_ms = exact_int(
                as_of_ms,
                field="as_of_ms",
                min_value=1,
                max_value=_MAX_BROKER_TIMESTAMP_MS - 1,
            )
            now_ms = ts // 1_000_000
            if stamp_ms > now_ms + 10_000:
                raise CoordinatorError("future_broker_snapshot", str(stamp_ms))

        existing = db.execute(
            """SELECT as_of_ms, funding_unverified_reason, broker_reconciled
                 FROM entity_broker_snapshots WHERE account_id = ?""",
            (account_id,),
        ).fetchone()
        if (
            update_valuation
            and stamp_ms is not None
            and existing is not None
            and existing["as_of_ms"] is not None
            and int(existing["as_of_ms"]) > stamp_ms
        ):
            raise CoordinatorError("regressed_broker_snapshot", str(stamp_ms))

        eff_reason = norm_reason
        if (
            not funding_verified
            and eff_reason is None
            and existing is not None
            and existing["funding_unverified_reason"] is not None
        ):
            eff_reason = str(existing["funding_unverified_reason"])
        eff_reconciled = (
            int(bool(existing["broker_reconciled"]))
            if broker_reconciled is None and existing is not None
            else int(bool(broker_reconciled))
        )
        if not funding_verified:
            eff_reconciled = 0

        if update_valuation:
            db.execute(
                """
                INSERT INTO entity_broker_snapshots (
                    account_id, account_type, base_currency,
                    net_liquidation, cash_balance, settled_cash,
                    available_funds, excess_liquidity, unrealized_pnl,
                    position_count, open_order_count, as_of_ms, max_age_ms,
                    funding_verified, funding_unverified_reason,
                    broker_reconciled, updated_ns
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(account_id) DO UPDATE SET
                    account_type = excluded.account_type,
                    base_currency = excluded.base_currency,
                    net_liquidation = excluded.net_liquidation,
                    cash_balance = excluded.cash_balance,
                    settled_cash = excluded.settled_cash,
                    available_funds = excluded.available_funds,
                    excess_liquidity = excluded.excess_liquidity,
                    unrealized_pnl = excluded.unrealized_pnl,
                    position_count = excluded.position_count,
                    open_order_count = excluded.open_order_count,
                    as_of_ms = excluded.as_of_ms,
                    max_age_ms = excluded.max_age_ms,
                    funding_verified = excluded.funding_verified,
                    funding_unverified_reason = excluded.funding_unverified_reason,
                    broker_reconciled = excluded.broker_reconciled,
                    updated_ns = excluded.updated_ns
                """,
                (
                    account_id,
                    norm_type,
                    norm_ccy,
                    nlv_s,
                    cash_s,
                    settled_s,
                    avail_s,
                    excess_s,
                    unreal_s,
                    pos_cnt,
                    ord_cnt,
                    stamp_ms,
                    age_cap,
                    int(bool(funding_verified)),
                    eff_reason,
                    eff_reconciled,
                    ts,
                ),
            )
        else:
            db.execute(
                """
                INSERT INTO entity_broker_snapshots (
                    account_id, max_age_ms, funding_verified,
                    funding_unverified_reason, broker_reconciled, updated_ns
                ) VALUES (?, ?, ?, ?, ?, ?)
                ON CONFLICT(account_id) DO UPDATE SET
                    funding_verified = excluded.funding_verified,
                    funding_unverified_reason = excluded.funding_unverified_reason,
                    broker_reconciled = excluded.broker_reconciled,
                    updated_ns = excluded.updated_ns
                """,
                (
                    account_id,
                    age_cap,
                    int(bool(funding_verified)),
                    eff_reason,
                    eff_reconciled,
                    ts,
                ),
            )

    def onboard_ibkr(
        self,
        *,
        environment: str,
        subject: str,
        currency: str,
        verified_capital: Decimal | str | None,
        evidence_digest: str,
        account_type: str | None = None,
        base_currency: Any = _UNSET,
        net_liquidation: Decimal | int | str | None = None,
        cash_balance: Decimal | int | str | None = None,
        settled_cash: Decimal | int | str | None = None,
        available_funds: Decimal | int | str | None = None,
        excess_liquidity: Decimal | int | str | None = None,
        unrealized_pnl: Decimal | int | str | None = None,
        position_count: int | None = None,
        open_order_count: int | None = None,
        as_of_ms: int | None = None,
        max_age_ms: int = DEFAULT_BROKER_SNAPSHOT_MAX_AGE_MS,
        unverified_reason: str | None = None,
        now_ns: int | None = None,
    ) -> tuple[str, bool]:
        """Bind a verified broker identity once. A reconnect is never a deposit."""
        if (
            environment not in ("paper", "live")
            or not re.fullmatch(r"[0-9a-f]{32}", subject)
            or not re.fullmatch(r"[A-Z]{3}", currency)
        ):
            raise CoordinatorError("invalid_broker_identity")
        digest = _validate_hex64(evidence_digest, field="evidence_digest")
        capital = (
            ZERO
            if verified_capital is None
            else exact_decimal(
                verified_capital,
                field="verified_capital",
                allow_negative=False,
                allow_zero=False,
            )
        )
        if capital and currency != "USD":
            raise CoordinatorError("unsupported_funding_currency")
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        has_valuation = any(
            v is not None
            for v in (
                account_type,
                net_liquidation,
                cash_balance,
                settled_cash,
                available_funds,
                excess_liquidity,
                unrealized_pnl,
                position_count,
                open_order_count,
                as_of_ms,
            )
        ) or (base_currency is not _UNSET)
        snap_ccy: str | None = (
            (currency if has_valuation else None)
            if base_currency is _UNSET
            else base_currency
        )
        inferred_reason = unverified_reason
        if not capital and inferred_reason is None:
            if account_type == "margin":
                inferred_reason = "account_type_not_cash"
            elif snap_ccy is not None and snap_ccy != "USD":
                inferred_reason = "non_usd_base_currency"
            elif currency != "USD":
                inferred_reason = "non_usd_base_currency"

        with self.risk_engine._immediate_tx() as db:
            row = db.execute(
                """SELECT b.account_id,e.environment,e.currency,e.verified_capital,
                          e.reconciliation_clean,e.external_quarantined,e.reconciliation_reason
                   FROM ibkr_entity_bindings b JOIN entity_accounts e USING(account_id)
                   WHERE b.subject=?""",
                (subject,),
            ).fetchone()
            if row is None:
                # Never expose a broker ID (or its enumerable digest) as a public alias.
                alias = f"ibkr_{environment[0]}_{uuid.uuid4().hex[:16]}"
                self.register_entity_account(
                    alias,
                    environment=environment,
                    currency=currency,
                    verified_capital=capital,
                    now_ns=ts,
                )
                db.execute(
                    "INSERT INTO ibkr_entity_bindings VALUES (?,?,?)",
                    (subject, alias, digest),
                )
                if not capital:
                    db.execute(
                        """UPDATE entity_accounts SET reconciliation_clean=0,
                           reconciliation_reason='initial_funding_unverified' WHERE account_id=?""",
                        (alias,),
                    )
                funded = bool(capital > ZERO)
                ready = funded
                reconciled_flag: bool | None = funded
            else:
                alias = row[0]
                if (row[1], row[2]) != (environment, currency):
                    raise CoordinatorError("broker_identity_changed")
                if row[6] != "initial_funding_unverified":
                    funded = exact_decimal(row[3]) > ZERO
                    ready = bool(row[4] and not row[5] and funded)
                    reconciled_flag = None
                elif not capital:
                    funded = False
                    ready = False
                    reconciled_flag = False
                else:
                    # A later complete snapshot may fund only an untouched placeholder.
                    amount = fmt(capital)
                    changed = db.execute(
                        """UPDATE entity_accounts SET verified_capital=?,unallocated_cash=?,
                                  day_start_equity=?,equity_peak=?,reconciliation_clean=1,
                                  reconciliation_reason=NULL,updated_ns=?
                           WHERE account_id=? AND verified_capital='0' AND unallocated_cash='0'
                             AND execution_enabled=0 AND external_quarantined=0 AND risk_profile_id IS NULL
                             AND NOT EXISTS (SELECT 1 FROM virtual_sub_accounts WHERE account_id=?)
                             AND EXISTS (SELECT 1 FROM external_unassigned_ledger
                                         WHERE account_id=? AND cash='0' AND events_json='[]')""",
                        (
                            amount,
                            amount,
                            amount,
                            amount,
                            ts,
                            alias,
                            alias,
                            alias,
                        ),
                    )
                    if changed.rowcount != 1:
                        funded = False
                        ready = False
                        reconciled_flag = False
                    else:
                        db.execute(
                            "UPDATE ibkr_entity_bindings SET enrollment_digest=? WHERE subject=?",
                            (digest, subject),
                        )
                        funded = True
                        ready = True
                        reconciled_flag = True

            self._upsert_broker_snapshot_tx(
                db,
                alias,
                account_type=account_type,
                base_currency=snap_ccy,
                net_liquidation=net_liquidation,
                cash_balance=cash_balance,
                settled_cash=settled_cash,
                available_funds=available_funds,
                excess_liquidity=excess_liquidity,
                unrealized_pnl=unrealized_pnl,
                position_count=position_count,
                open_order_count=open_order_count,
                as_of_ms=as_of_ms,
                max_age_ms=max_age_ms,
                funding_verified=funded,
                funding_unverified_reason=None if funded else inferred_reason,
                broker_reconciled=reconciled_flag,
                update_valuation=has_valuation,
                ts=ts,
            )
            # Read-only registration is not the separate, operator-initiated Live preflight.
            db.execute(
                """UPDATE entity_connection_status
                      SET connection_state = CASE
                              WHEN connection_state = 'disconnected' THEN 'connected_read_only'
                              ELSE connection_state
                          END,
                          last_heartbeat_ns = ?,
                          updated_ns = ?
                    WHERE account_id = ?""",
                (ts, ts, alias),
            )
            return alias, ready

    def onboard_ibkr_evidence(
        self,
        evidence: Any,
        *,
        evidence_digest: str,
        fallback_currency: str = "USD",
        max_age_ms: int = DEFAULT_BROKER_SNAPSHOT_MAX_AGE_MS,
        now_ns: int | None = None,
    ) -> tuple[str, bool]:
        """Onboard or refresh read-only valuation directly from an `ibkr.Evidence` snapshot."""
        ccy = evidence.currency if evidence.currency is not None else fallback_currency
        return self.onboard_ibkr(
            environment=evidence.mode,
            subject=evidence.subject,
            currency=ccy,
            verified_capital=evidence.verified_capital,
            evidence_digest=evidence_digest,
            account_type=evidence.account_type,
            base_currency=evidence.currency,
            net_liquidation=evidence.equity,
            cash_balance=evidence.cash,
            settled_cash=evidence.settled_cash,
            available_funds=evidence.available,
            excess_liquidity=getattr(evidence, "excess_liquidity", None),
            unrealized_pnl=getattr(evidence, "unrealized_pnl", None),
            position_count=evidence.position_count,
            open_order_count=evidence.open_order_count,
            as_of_ms=evidence.at_ms,
            max_age_ms=max_age_ms,
            unverified_reason=getattr(evidence, "unverified_reason", None),
            now_ns=now_ns,
        )

    def record_broker_valuation_snapshot(
        self,
        account_id: str,
        *,
        as_of_ms: int,
        account_type: str | None = None,
        base_currency: str | None = None,
        net_liquidation: Decimal | int | str | None = None,
        cash_balance: Decimal | int | str | None = None,
        settled_cash: Decimal | int | str | None = None,
        available_funds: Decimal | int | str | None = None,
        excess_liquidity: Decimal | int | str | None = None,
        unrealized_pnl: Decimal | int | str | None = None,
        position_count: int | None = None,
        open_order_count: int | None = None,
        max_age_ms: int = DEFAULT_BROKER_SNAPSHOT_MAX_AGE_MS,
        unverified_reason: str | None = None,
        now_ns: int | None = None,
    ) -> EntityValuationInspection:
        """Persist read-only broker valuation without modifying allocations or execution switches."""
        aid = validate_account_alias(account_id)
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        with self.risk_engine._immediate_tx() as db:
            ent = self.risk_engine._require_entity_row_tx(db, aid)
            verified_cap = exact_decimal(
                ent["verified_capital"], field="verified_capital"
            )
            rec_reason = ent["reconciliation_reason"]
            existing_snap = db.execute(
                "SELECT funding_verified FROM entity_broker_snapshots WHERE account_id = ?",
                (aid,),
            ).fetchone()
            snap_verified = (
                bool(existing_snap["funding_verified"])
                if existing_snap is not None
                else False
            )
            already_verified = rec_reason != "initial_funding_unverified" and (
                verified_cap > ZERO or snap_verified
            )
            if already_verified and unverified_reason is not None:
                raise CoordinatorError(
                    "initial_funding_already_verified",
                    f"{aid}: verified funding cannot be marked unverified by a read-only refresh",
                )
            self._upsert_broker_snapshot_tx(
                db,
                aid,
                account_type=account_type,
                base_currency=base_currency,
                net_liquidation=net_liquidation,
                cash_balance=cash_balance,
                settled_cash=settled_cash,
                available_funds=available_funds,
                excess_liquidity=excess_liquidity,
                unrealized_pnl=unrealized_pnl,
                position_count=position_count,
                open_order_count=open_order_count,
                as_of_ms=as_of_ms,
                max_age_ms=max_age_ms,
                funding_verified=already_verified,
                funding_unverified_reason=None
                if already_verified
                else unverified_reason,
                broker_reconciled=None,
                update_valuation=True,
                ts=ts,
            )
            return self._inspect_entity_broker_valuation_tx(db, aid, ts)

    def inspect_entity_broker_valuation(
        self,
        account_id: str,
        *,
        now_ns: int | None = None,
    ) -> EntityValuationInspection:
        """Read-only inspection of broker valuation, funding verification, and reconciliation status."""
        aid = validate_account_alias(account_id)
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        with self.risk_engine._immediate_tx() as db:
            return self._inspect_entity_broker_valuation_tx(db, aid, ts)

    def _inspect_entity_broker_valuation_tx(
        self,
        db: sqlite3.Connection,
        account_id: str,
        ts: int,
    ) -> EntityValuationInspection:
        ent = self.risk_engine._require_entity_row_tx(db, account_id)
        ledger = self.risk_engine._load_entity_ledger_tx(db, account_id)
        verified_cap = ledger.verified_capital
        unalloc_cash = ledger.unallocated_cash
        sum_alloc = sum(
            (s.allocated_capital for s in ledger.sub_accounts.values()), ZERO
        )
        entity_cash = ledger.entity_cash
        invariant_holds = (sum_alloc + unalloc_cash) == verified_cap
        rec_clean = bool(ent["reconciliation_clean"])
        rec_reason = (
            None
            if ent["reconciliation_reason"] is None
            else str(ent["reconciliation_reason"])
        )
        ext_quarantined = bool(ent["external_quarantined"])
        quarantined_symbols = [
            str(r["instrument_symbol"])
            for r in db.execute(
                """SELECT instrument_symbol FROM symbol_quarantine_fences
                    WHERE account_id = ? AND active = 1""",
                (account_id,),
            ).fetchall()
        ]
        active_res_count = int(
            db.execute(
                """SELECT COUNT(*) FROM order_reservations
                    WHERE account_id = ? AND status IN ('reserved', 'submitted_open')""",
                (account_id,),
            ).fetchone()[0]
        )
        internal_open_symbols = len(
            {
                sym
                for bucket in (
                    *ledger.sub_accounts.values(),
                    ledger.external_unassigned,
                )
                for sym, pos in bucket.positions.items()
                if pos.quantity != ZERO
            }
        )

        snap = db.execute(
            "SELECT * FROM entity_broker_snapshots WHERE account_id = ?",
            (account_id,),
        ).fetchone()

        def opt_dec(col: str) -> Decimal | None:
            if snap is None or snap[col] is None:
                return None
            return exact_decimal(snap[col], field=col, allow_negative=True)

        account_type = (
            None
            if snap is None or snap["account_type"] is None
            else str(snap["account_type"])
        )
        base_currency = (
            None
            if snap is None or snap["base_currency"] is None
            else str(snap["base_currency"])
        )
        as_of_ms = (
            None if snap is None or snap["as_of_ms"] is None else int(snap["as_of_ms"])
        )
        max_age_ms = (
            DEFAULT_BROKER_SNAPSHOT_MAX_AGE_MS
            if snap is None or snap["max_age_ms"] is None
            else int(snap["max_age_ms"])
        )
        net_liquidation = opt_dec("net_liquidation")
        cash_balance = opt_dec("cash_balance")
        settled_cash = opt_dec("settled_cash")
        available_funds = opt_dec("available_funds")
        excess_liquidity = opt_dec("excess_liquidity")
        unrealized_pnl = opt_dec("unrealized_pnl")
        position_count = (
            None
            if snap is None or snap["position_count"] is None
            else int(snap["position_count"])
        )
        open_order_count = (
            None
            if snap is None or snap["open_order_count"] is None
            else int(snap["open_order_count"])
        )
        snap_funding_verified = (
            bool(snap["funding_verified"]) if snap is not None else False
        )
        stored_reason = (
            None
            if snap is None or snap["funding_unverified_reason"] is None
            else str(snap["funding_unverified_reason"])
        )
        snap_broker_reconciled = (
            bool(snap["broker_reconciled"]) if snap is not None else False
        )

        now_ms = ts // 1_000_000
        if as_of_ms is None:
            freshness = "missing"
        elif as_of_ms > now_ms + 10_000 or now_ms - as_of_ms > max_age_ms:
            freshness = "stale"
        else:
            freshness = "fresh"

        present_map = {
            "account_type": account_type in ("cash", "margin"),
            "base_currency": base_currency is not None,
            "net_liquidation": net_liquidation is not None,
            "cash_balance": cash_balance is not None,
            "available_funds": available_funds is not None,
            "excess_liquidity": excess_liquidity is not None,
        }
        missing_fields = tuple(
            name for name in BROKER_VALUATION_CORE_FIELDS if not present_map[name]
        )
        complete = (as_of_ms is not None) and (len(missing_fields) == 0)

        initial_funding_verified = (rec_reason != "initial_funding_unverified") and (
            verified_cap > ZERO or snap_funding_verified
        )
        if initial_funding_verified:
            funding_status = "verified"
            funding_reason: str | None = None
            funding_message = (
                "Verified USD cash initial capital"
                if ledger.currency == "USD"
                else f"Verified {ledger.currency} initial capital"
            )
        else:
            funding_status = "unverified"
            if stored_reason is not None and stored_reason not in (
                "unverified_placeholder",
                "snapshot_missing",
            ):
                funding_reason = stored_reason
            elif account_type == "margin":
                funding_reason = "account_type_not_cash"
            elif base_currency is not None and base_currency != "USD":
                funding_reason = "non_usd_base_currency"
            elif freshness == "missing":
                funding_reason = "snapshot_missing"
            elif not complete:
                funding_reason = "snapshot_incomplete"
            elif freshness == "stale":
                funding_reason = "snapshot_stale"
            elif cash_balance is not None and cash_balance < ZERO:
                funding_reason = "negative_cash_balance"
            elif cash_balance is not None and cash_balance == ZERO:
                funding_reason = "zero_cash_balance"
            else:
                funding_reason = stored_reason or "unverified_placeholder"
            funding_message = INITIAL_FUNDING_UNVERIFIED_MESSAGES[funding_reason]

        if not invariant_holds:
            internal_tree_status = "imbalanced"
        elif not initial_funding_verified:
            internal_tree_status = "zero_capital_placeholder"
        else:
            internal_tree_status = "balanced"

        if ext_quarantined or quarantined_symbols:
            broker_reconciled = False
            broker_status = "quarantined"
        elif not initial_funding_verified:
            broker_reconciled = False
            broker_status = "unverified_funding"
        elif not rec_clean or not invariant_holds:
            broker_reconciled = False
            broker_status = "discrepancy"
        elif freshness == "missing":
            if snap_broker_reconciled:
                broker_reconciled = True
                broker_status = "reconciled"
            else:
                broker_reconciled = False
                broker_status = "pending_broker_snapshot"
        elif freshness == "stale":
            broker_reconciled = False
            broker_status = "stale_broker_snapshot"
        else:
            cash_mismatch = (
                active_res_count == 0
                and cash_balance is not None
                and cash_balance != entity_cash
            )
            pos_mismatch = (
                active_res_count == 0
                and position_count is not None
                and position_count != internal_open_symbols
            )
            if cash_mismatch or pos_mismatch:
                broker_reconciled = False
                broker_status = "discrepancy"
            elif not complete and not snap_broker_reconciled:
                broker_reconciled = False
                broker_status = "pending_broker_snapshot"
            else:
                broker_reconciled = True
                broker_status = "reconciled"

        return EntityValuationInspection(
            account_id=account_id,
            environment=ledger.environment,
            currency=ledger.currency,
            verified_capital=verified_cap,
            allocated_capital=sum_alloc,
            unallocated_cash=unalloc_cash,
            entity_cash=entity_cash,
            execution_enabled=bool(ent["execution_enabled"]),
            freshness=freshness,
            complete=complete,
            missing_fields=missing_fields,
            account_type=account_type,
            base_currency=base_currency,
            as_of_ms=as_of_ms,
            max_age_ms=max_age_ms,
            net_liquidation=net_liquidation,
            cash_balance=cash_balance,
            settled_cash=settled_cash,
            available_funds=available_funds,
            excess_liquidity=excess_liquidity,
            unrealized_pnl=unrealized_pnl,
            position_count=position_count,
            open_order_count=open_order_count,
            initial_funding_status=funding_status,
            initial_funding_verified=initial_funding_verified,
            initial_funding_reason=funding_reason,
            initial_funding_message=funding_message,
            invariant_holds=invariant_holds,
            internal_tree_status=internal_tree_status,
            broker_reconciled=broker_reconciled,
            broker_status=broker_status,
        )

    def record_preflight_check(
        self,
        account_id: str,
        *,
        passed: bool,
        preflight_digest: str,
        read_only_market_gateway: bool = True,
        connection_state: str = "connected_read_only",
        now_ns: int | None = None,
    ) -> None:
        """Record preflight verification without enabling order execution."""
        aid = validate_account_alias(account_id)
        ok = exact_bool(passed, field="passed")
        ro_gw = exact_bool(read_only_market_gateway, field="read_only_market_gateway")
        digest = _validate_hex64(preflight_digest, field="preflight_digest")
        if connection_state not in CONNECTION_STATES:
            raise CoordinatorError("invalid_connection_state", connection_state)
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        with self.risk_engine._immediate_tx() as db:
            ent = self.risk_engine._require_entity_row_tx(db, aid)
            if str(ent["environment"]) == "live" and not ro_gw:
                raise CoordinatorError("read_only_market_gateway_required", aid)
            db.execute(
                """
                INSERT INTO entity_connection_status (
                    account_id, venue, connection_state, read_only_market_gateway,
                    preflight_passed, preflight_digest, preflight_at_ns,
                    last_heartbeat_ns, updated_ns
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)
                ON CONFLICT(account_id) DO UPDATE SET
                    connection_state = excluded.connection_state,
                    read_only_market_gateway = excluded.read_only_market_gateway,
                    preflight_passed = excluded.preflight_passed,
                    preflight_digest = excluded.preflight_digest,
                    preflight_at_ns = excluded.preflight_at_ns,
                    last_heartbeat_ns = excluded.last_heartbeat_ns,
                    updated_ns = excluded.updated_ns
                """,
                (
                    aid,
                    f"ibkr_{ent['environment']}",
                    connection_state,
                    int(ro_gw),
                    int(ok),
                    digest,
                    ts,
                    ts,
                    ts,
                ),
            )

    def register_sub_account(
        self,
        account_id: str,
        sub_account_id: str,
        *,
        allocated_capital: Decimal | int | str = ZERO,
        strategy_id: str | None = None,
        strategy_version: str | None = None,
        strategy_digest: str | None = None,
        now_ns: int | None = None,
    ) -> EntityLedger:
        """Create a virtual sub-account defaulting to disabled / signal_only."""
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        s_ref: str | None = None
        v_sid: str | None = None
        v_sver: str | None = None
        v_sdig: str | None = None
        if (
            strategy_id is not None
            or strategy_version is not None
            or strategy_digest is not None
        ):
            if (
                strategy_id is None
                or strategy_version is None
                or strategy_digest is None
            ):
                raise CoordinatorError(
                    "incomplete_strategy_binding",
                    "strategy_id, strategy_version, and strategy_digest are all required",
                )
            v_sid = _validate_strategy_id(strategy_id)
            v_sver = _validate_strategy_version(strategy_version)
            v_sdig = _validate_hex64(strategy_digest, field="strategy_digest")
            s_ref = _format_strategy_ref(v_sid, v_sver)

        with self.risk_engine._immediate_tx() as db:
            ledger = self.risk_engine.register_sub_account(
                account_id,
                sub_account_id,
                allocated_capital=allocated_capital,
                strategy_version_ref=s_ref,
                execution_enabled=False,
                now_ns=ts,
            )
            mode = "signal_only" if v_sid is not None else "disabled"
            db.execute(
                """
                INSERT INTO subaccount_strategy_bindings (
                    account_id, sub_account_id, binding_revision,
                    strategy_id, strategy_version, strategy_digest,
                    execution_mode, switch_state, legacy_positions_json,
                    last_consumed_signal_ns, updated_ns
                ) VALUES (?, ?, 1, ?, ?, ?, ?, 'steady', '{}', 0, ?)
                """,
                (
                    validate_account_alias(account_id),
                    validate_account_alias(sub_account_id, field="sub_account_id"),
                    v_sid,
                    v_sver,
                    v_sdig,
                    mode,
                    ts,
                ),
            )
        return ledger

    def allocate_fixed(
        self,
        account_id: str,
        allocations: Mapping[str, Decimal | int | str],
        *,
        merge: bool = False,
        now_ns: int | None = None,
    ) -> EntityLedger:
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        ledger = self.risk_engine.allocate_fixed(
            account_id, allocations, merge=merge, now_ns=ts
        )
        self._ensure_binding_rows(account_id, ledger, ts)
        return ledger

    def allocate_ratios(
        self,
        account_id: str,
        ratios: Mapping[str, Decimal | int | str],
        *,
        quantum: Decimal | int | str = Decimal("0.01"),
        merge: bool = False,
        now_ns: int | None = None,
    ) -> EntityLedger:
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        ledger = self.risk_engine.allocate_ratios(
            account_id, ratios, quantum=quantum, merge=merge, now_ns=ts
        )
        self._ensure_binding_rows(account_id, ledger, ts)
        return ledger

    def _ensure_binding_rows(
        self, account_id: str, ledger: EntityLedger, ts: int
    ) -> None:
        aid = validate_account_alias(account_id)
        with self.risk_engine._immediate_tx() as db:
            for sid in ledger.sub_accounts:
                db.execute(
                    """
                    INSERT OR IGNORE INTO subaccount_strategy_bindings (
                        account_id, sub_account_id, binding_revision,
                        execution_mode, switch_state, legacy_positions_json,
                        last_consumed_signal_ns, updated_ns
                    ) VALUES (?, ?, 1, 'disabled', 'steady', '{}', 0, ?)
                    """,
                    (aid, sid, ts),
                )

    def preview_entity_risk_profile(
        self,
        account_id: str,
        profile: RiskProfile,
        *,
        mark_prices: Mapping[str, Decimal | int | str] | None = None,
    ) -> ProfilePreviewResult:
        return self.risk_engine.preview_entity_risk_profile(
            account_id, profile, mark_prices=mark_prices
        )

    def preview_subaccount_risk_profile(
        self,
        account_id: str,
        sub_account_id: str,
        profile: RiskProfile,
        *,
        mark_prices: Mapping[str, Decimal | int | str] | None = None,
    ) -> ProfilePreviewResult:
        return self.risk_engine.preview_subaccount_risk_profile(
            account_id, sub_account_id, profile, mark_prices=mark_prices
        )

    def bind_entity_risk_profile(
        self,
        account_id: str,
        profile: RiskProfile,
        *,
        now_ns: int | None = None,
    ) -> RiskProfile:
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        aid = validate_account_alias(account_id)
        bound = self.risk_engine.bind_entity_risk_profile(aid, profile, now_ns=ts)
        with self.risk_engine._immediate_tx() as db:
            db.execute(
                """
                UPDATE entity_live_grants
                   SET revoked = 1, updated_ns = ?
                 WHERE account_id = ? AND parent_profile_digest != ?
                """,
                (ts, aid, bound.digest),
            )
        return bound

    def bind_subaccount_risk_profile(
        self,
        account_id: str,
        sub_account_id: str,
        profile: RiskProfile,
        *,
        now_ns: int | None = None,
    ) -> RiskProfile:
        return self.risk_engine.bind_subaccount_risk_profile(
            account_id, sub_account_id, profile, now_ns=now_ns
        )

    def bind_initial_strategy(
        self,
        account_id: str,
        sub_account_id: str,
        *,
        strategy_id: str,
        strategy_version: str,
        strategy_digest: str,
        now_ns: int | None = None,
    ) -> str:
        """Bind an initial strategy in signal_only mode (never auto-enables execution)."""
        aid = validate_account_alias(account_id)
        sid = validate_account_alias(sub_account_id, field="sub_account_id")
        v_sid = _validate_strategy_id(strategy_id)
        v_sver = _validate_strategy_version(strategy_version)
        v_sdig = _validate_hex64(strategy_digest, field="strategy_digest")
        s_ref = _format_strategy_ref(v_sid, v_sver)
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        with self.risk_engine._immediate_tx() as db:
            self.risk_engine._require_entity_row_tx(db, aid)
            sub_row = db.execute(
                "SELECT 1 FROM virtual_sub_accounts WHERE account_id = ? AND sub_account_id = ?",
                (aid, sid),
            ).fetchone()
            if sub_row is None:
                raise LedgerError("unknown_sub_account", sid)
            cur = db.execute(
                """
                SELECT *
                  FROM subaccount_strategy_bindings
                 WHERE account_id = ? AND sub_account_id = ?
                """,
                (aid, sid),
            ).fetchone()
            if cur is not None and cur["strategy_id"] is not None:
                if (
                    cur["strategy_id"] == v_sid
                    and cur["strategy_version"] == v_sver
                    and cur["strategy_digest"] == v_sdig
                ):
                    return s_ref
                raise CoordinatorError(
                    "strategy_switch_required",
                    f"{aid}/{sid} already bound to {cur['strategy_id']}@v{cur['strategy_version']}; use begin_strategy_switch",
                )
            if cur is not None and (
                cur["switch_state"] != "steady"
                or any(
                    cur[field] is not None
                    for field in (
                        "strategy_version",
                        "strategy_digest",
                        "pending_strategy_id",
                        "pending_strategy_version",
                        "pending_strategy_digest",
                    )
                )
            ):
                raise CoordinatorError(
                    "switch_state_changed_read_first", f"{aid}/{sid}"
                )
            db.execute(
                """
                INSERT INTO subaccount_strategy_bindings (
                    account_id, sub_account_id, binding_revision,
                    strategy_id, strategy_version, strategy_digest,
                    execution_mode, switch_state, legacy_positions_json,
                    last_consumed_signal_ns, updated_ns
                ) VALUES (?, ?, 1, ?, ?, ?, 'signal_only', 'steady', '{}', 0, ?)
                ON CONFLICT(account_id, sub_account_id) DO UPDATE SET
                    strategy_id = excluded.strategy_id,
                    strategy_version = excluded.strategy_version,
                    strategy_digest = excluded.strategy_digest,
                    execution_mode = 'signal_only',
                    switch_state = 'steady',
                    updated_ns = excluded.updated_ns
                """,
                (aid, sid, v_sid, v_sver, v_sdig, ts),
            )
            db.execute(
                """
                UPDATE virtual_sub_accounts
                   SET strategy_version_ref = ?, execution_enabled = 0, updated_ns = ?
                 WHERE account_id = ? AND sub_account_id = ?
                """,
                (s_ref, ts, aid, sid),
            )
        return s_ref

    def sync_strategy_catalog(
        self,
        strategies: Sequence[tuple[str, str, str]],
        *,
        now_ns: int | None = None,
    ) -> int:
        """Sync immutable strategy versions without modifying bindings or enabling execution."""
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        synced = 0
        with self.risk_engine._immediate_tx() as db:
            for raw_id, raw_ver, raw_dig in strategies:
                v_id = _validate_strategy_id(raw_id)
                v_ver = _validate_strategy_version(raw_ver)
                v_dig = _validate_hex64(raw_dig, field="strategy_digest")
                existing = db.execute(
                    """
                    SELECT strategy_digest FROM strategy_catalog_sync
                     WHERE strategy_id = ? AND strategy_version = ?
                    """,
                    (v_id, v_ver),
                ).fetchone()
                if existing is not None:
                    if existing["strategy_digest"] != v_dig:
                        raise CoordinatorError(
                            "strategy_version_conflict", f"{v_id}@v{v_ver}"
                        )
                    continue
                db.execute(
                    """
                    INSERT INTO strategy_catalog_sync (
                        strategy_id, strategy_version, strategy_digest, synced_ns
                    ) VALUES (?, ?, ?, ?)
                    """,
                    (v_id, v_ver, v_dig, ts),
                )
                synced += 1
        return synced

    def handle_broker_reconnect(
        self, account_id: str | None = None, *, now_ns: int | None = None
    ) -> None:
        """Handle broker reconnect: revoke temporary grants, preserve persistent choice, disarm Live execution until re-verified."""
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        self.risk_engine.handle_reconnect(account_id, now_ns=ts)
        with self.risk_engine._immediate_tx() as db:
            if account_id is None:
                db.execute(
                    "UPDATE entity_live_grants SET revoked = 1, updated_ns = ? WHERE revoked = 0 AND persistent = 0",
                    (ts,),
                )
                db.execute(
                    """
                    UPDATE subaccount_strategy_bindings
                       SET execution_mode = CASE
                               WHEN strategy_id IS NOT NULL THEN 'signal_only'
                               ELSE 'disabled'
                           END,
                           updated_ns = ?
                     WHERE execution_mode = 'execution_enabled'
                       AND account_id IN (
                           SELECT account_id FROM entity_accounts WHERE environment = 'live'
                       )
                    """,
                    (ts,),
                )
            else:
                aid = validate_account_alias(account_id)
                db.execute(
                    "UPDATE entity_live_grants SET revoked = 1, updated_ns = ? WHERE account_id = ? AND revoked = 0 AND persistent = 0",
                    (ts, aid),
                )
                ent = db.execute(
                    "SELECT environment FROM entity_accounts WHERE account_id = ?",
                    (aid,),
                ).fetchone()
                if ent is not None and ent["environment"] == "live":
                    db.execute(
                        """
                        UPDATE subaccount_strategy_bindings
                           SET execution_mode = CASE
                                   WHEN strategy_id IS NOT NULL THEN 'signal_only'
                                   ELSE 'disabled'
                               END,
                               updated_ns = ?
                         WHERE account_id = ? AND execution_mode = 'execution_enabled'
                        """,
                        (ts, aid),
                    )

    def authorize_live_execution(
        self,
        account_id: str,
        *,
        operator: str,
        issued_ns: int,
        ttl_ns: int | None = 3_600 * 10**9,
        persistent: bool = False,
        now_ns: int | None = None,
    ) -> LiveExecutionGrant:
        """Authorize Live execution (temporary or persistent) after preflight + ReadOnlyApi=yes check."""
        aid = validate_account_alias(account_id)
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        with self.risk_engine._immediate_tx() as db:
            conn = db.execute(
                """
                SELECT preflight_passed, read_only_market_gateway
                  FROM entity_connection_status
                 WHERE account_id = ?
                """,
                (aid,),
            ).fetchone()
            if conn is None or not bool(conn["preflight_passed"]):
                raise CoordinatorError("live_preflight_required", aid)
            if not bool(conn["read_only_market_gateway"]):
                raise CoordinatorError("read_only_market_gateway_required", aid)
            return self.risk_engine.authorize_live_execution(
                aid,
                operator=operator,
                issued_ns=issued_ns,
                ttl_ns=ttl_ns,
                persistent=persistent,
                now_ns=ts,
            )

    def revoke_live_execution(
        self,
        account_id: str,
        *,
        operator: str = "operator",
        reason: str = "operator_revoked",
        now_ns: int | None = None,
    ) -> None:
        aid = validate_account_alias(account_id)
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        with self.risk_engine._immediate_tx() as db:
            self.risk_engine.revoke_live_execution(
                aid, operator=operator, reason=reason, now_ns=ts
            )
            db.execute(
                """
                UPDATE subaccount_strategy_bindings
                   SET execution_mode = CASE
                           WHEN strategy_id IS NOT NULL THEN 'signal_only'
                           ELSE 'disabled'
                       END,
                       updated_ns = ?
                 WHERE account_id = ? AND execution_mode = 'execution_enabled'
                """,
                (ts, aid),
            )

    def set_entity_execution_mode(
        self, account_id: str, mode: str, *, now_ns: int | None = None
    ) -> None:
        aid = validate_account_alias(account_id)
        if mode not in EXECUTION_MODES:
            raise CoordinatorError("invalid_execution_mode", str(mode))
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        enable = mode == "execution_enabled"
        with self.risk_engine._immediate_tx() as db:
            if enable:
                ent = self.risk_engine._require_entity_row_tx(db, aid)
                if not ent["risk_profile_digest"]:
                    raise CoordinatorError("missing_parent_risk_profile", aid)
                if not bool(ent["reconciliation_clean"]) or bool(
                    ent["external_quarantined"]
                ):
                    raise CoordinatorError("reconciliation_or_quarantine_block", aid)
                fences = self.risk_engine._matching_active_fences_tx(db, aid, None)
                if any(f.scope in {"global", "entity"} for f in fences):
                    raise CoordinatorError("stop_new_orders_active", aid)
                if str(ent["environment"]) == "live":
                    conn = db.execute(
                        """
                        SELECT preflight_passed, read_only_market_gateway
                          FROM entity_connection_status
                         WHERE account_id = ?
                        """,
                        (aid,),
                    ).fetchone()
                    if conn is None or not bool(conn["preflight_passed"]):
                        raise CoordinatorError("live_preflight_required", aid)
                    if not bool(conn["read_only_market_gateway"]):
                        raise CoordinatorError("read_only_market_gateway_required", aid)
            self.risk_engine.set_entity_execution_enabled(aid, enable, now_ns=ts)
            if enable:
                self._advance_execution_cutoff(
                    db, aid, None, ts if now_ns is not None else time.time_ns()
                )

    @staticmethod
    def _advance_execution_cutoff(db, aid, sid, ts):
        # An off/on transition can occur while a broker is preparing a contract.
        # Keep this floor separate from ordinary signal and accounting updates.
        db.execute(
            """
            UPDATE subaccount_strategy_bindings
               SET last_consumed_signal_ns = MAX(last_consumed_signal_ns, ?)
             WHERE account_id = ? AND (? IS NULL OR sub_account_id = ?)
            """,
            (ts, aid, sid, sid),
        )

    def set_subaccount_execution_mode(
        self,
        account_id: str,
        sub_account_id: str,
        mode: str,
        *,
        now_ns: int | None = None,
    ) -> None:
        aid = validate_account_alias(account_id)
        sid = validate_account_alias(sub_account_id, field="sub_account_id")
        if mode not in EXECUTION_MODES:
            raise CoordinatorError("invalid_execution_mode", str(mode))
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        enable = mode == "execution_enabled"
        with self.risk_engine._immediate_tx() as db:
            ent = self.risk_engine._require_entity_row_tx(db, aid)
            sub = db.execute(
                "SELECT * FROM virtual_sub_accounts WHERE account_id = ? AND sub_account_id = ?",
                (aid, sid),
            ).fetchone()
            if sub is None:
                raise LedgerError("unknown_sub_account", sid)
            b_row = db.execute(
                """
                SELECT strategy_id, switch_state
                  FROM subaccount_strategy_bindings
                 WHERE account_id = ? AND sub_account_id = ?
                """,
                (aid, sid),
            ).fetchone()
            if b_row is not None and str(b_row["switch_state"]) != "steady":
                raise CoordinatorError("strategy_switch_in_progress", f"{aid}/{sid}")
            if mode in {"signal_only", "execution_enabled"} and (
                b_row is None or b_row["strategy_id"] is None
            ):
                raise CoordinatorError("missing_strategy_binding", f"{aid}/{sid}")
            if enable:
                if not ent["risk_profile_digest"]:
                    raise CoordinatorError("missing_parent_risk_profile", aid)
                if not sub["risk_profile_digest"]:
                    raise CoordinatorError("missing_child_risk_profile", f"{aid}/{sid}")
                if not bool(ent["reconciliation_clean"]) or bool(
                    ent["external_quarantined"]
                ):
                    raise CoordinatorError("reconciliation_or_quarantine_block", aid)
                if self.risk_engine._matching_active_fences_tx(db, aid, sid):
                    raise CoordinatorError("stop_new_orders_active", f"{aid}/{sid}")

            self.risk_engine.set_subaccount_execution_enabled(
                aid, sid, enable, now_ns=ts
            )
            db.execute(
                """
                UPDATE subaccount_strategy_bindings
                   SET execution_mode = ?, block_reason = NULL, updated_ns = ?
                 WHERE account_id = ? AND sub_account_id = ?
                """,
                (mode, ts, aid, sid),
            )
            if enable:
                self._advance_execution_cutoff(
                    db, aid, sid, ts if now_ns is not None else time.time_ns()
                )

    def trigger_stop_new_orders(
        self,
        scope: str,
        *,
        operator: str,
        reason: str,
        account_id: str | None = None,
        sub_account_id: str | None = None,
        allow_close_only: bool = False,
        triggered_at_ns: int | None = None,
    ) -> StopFenceSnapshot:
        """Persist 3-tier stop_new_orders fence immediately, surfacing open orders & positions."""
        return self.risk_engine.trigger_stop_new_orders(
            scope,
            operator=operator,
            reason=reason,
            account_id=account_id,
            sub_account_id=sub_account_id,
            allow_close_only=allow_close_only,
            triggered_at_ns=triggered_at_ns,
        )

    def clear_stop_new_orders(
        self,
        scope: str,
        *,
        operator: str,
        reason: str,
        account_id: str | None = None,
        sub_account_id: str | None = None,
        cleared_at_ns: int | None = None,
    ) -> None:
        self.risk_engine.clear_stop_new_orders(
            scope,
            operator=operator,
            reason=reason,
            account_id=account_id,
            sub_account_id=sub_account_id,
            cleared_at_ns=cleared_at_ns,
        )

    # --- Safe Strategy Switch FSM ---

    def begin_strategy_switch(
        self,
        account_id: str,
        sub_account_id: str,
        *,
        new_strategy_id: str,
        new_strategy_version: str,
        new_strategy_digest: str,
        operator: str,
        now_ns: int | None = None,
    ) -> StrategySwitchSnapshot:
        """Pause new orders on old binding and surface open orders, positions & quotas."""
        aid = validate_account_alias(account_id)
        sid = validate_account_alias(sub_account_id, field="sub_account_id")
        v_sid = _validate_strategy_id(new_strategy_id, field="new_strategy_id")
        v_sver = _validate_strategy_version(
            new_strategy_version, field="new_strategy_version"
        )
        v_sdig = _validate_hex64(new_strategy_digest, field="new_strategy_digest")
        validate_ref(operator, field="operator")
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )

        with self.risk_engine._immediate_tx() as db:
            self.risk_engine._require_entity_row_tx(db, aid)
            sub_row = db.execute(
                "SELECT 1 FROM virtual_sub_accounts WHERE account_id = ? AND sub_account_id = ?",
                (aid, sid),
            ).fetchone()
            if sub_row is None:
                raise LedgerError("unknown_sub_account", sid)

            in_flight = self._active_subaccount_reservations_tx(db, aid, sid)
            next_state = "pausing_old_binding" if in_flight else "awaiting_handoff"
            db.execute(
                """
                UPDATE virtual_sub_accounts
                   SET execution_enabled = 0, updated_ns = ?
                 WHERE account_id = ? AND sub_account_id = ?
                """,
                (ts, aid, sid),
            )
            changed = db.execute(
                """
                UPDATE subaccount_strategy_bindings
                   SET execution_mode = 'pausing_old_binding',
                       switch_state = ?,
                       pending_strategy_id = ?,
                       pending_strategy_version = ?,
                       pending_strategy_digest = ?,
                       block_reason = 'strategy_switch_pausing',
                       updated_ns = ?
                 WHERE account_id = ? AND sub_account_id = ?
                   AND binding_revision >= 1 AND binding_revision < ?
                   AND switch_state = 'steady'
                   AND strategy_id IS NOT NULL AND strategy_version IS NOT NULL
                   AND strategy_digest IS NOT NULL
                   AND pending_strategy_id IS NULL AND pending_strategy_version IS NULL
                   AND pending_strategy_digest IS NULL
                """,
                (
                    next_state,
                    v_sid,
                    v_sver,
                    v_sdig,
                    ts,
                    aid,
                    sid,
                    _MAX_BINDING_REVISION,
                ),
            ).rowcount
            if changed != 1:
                raise CoordinatorError(
                    "switch_state_changed_read_first", f"{aid}/{sid}"
                )
            return self._load_switch_snapshot_tx(db, aid, sid, ts)

    def inspect_strategy_switch(
        self,
        account_id: str,
        sub_account_id: str,
        *,
        now_ns: int | None = None,
    ) -> StrategySwitchSnapshot:
        aid = validate_account_alias(account_id)
        sid = validate_account_alias(sub_account_id, field="sub_account_id")
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        with self.risk_engine._immediate_tx() as db:
            return self._load_switch_snapshot_tx(db, aid, sid, ts)

    def complete_strategy_switch(
        self,
        account_id: str,
        sub_account_id: str,
        *,
        handoff_mode: str,
        operator: str,
        now_ns: int | None = None,
    ) -> StrategySwitchSnapshot:
        """Complete strategy switch once in-flight orders settle, preserving quotas & attribution."""
        aid = validate_account_alias(account_id)
        sid = validate_account_alias(sub_account_id, field="sub_account_id")
        if handoff_mode not in HANDOFF_MODES:
            raise CoordinatorError("invalid_handoff_mode", str(handoff_mode))
        validate_ref(operator, field="operator")
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )

        with self.risk_engine._immediate_tx() as db:
            b_row = db.execute(
                """
                SELECT * FROM subaccount_strategy_bindings
                 WHERE account_id = ? AND sub_account_id = ?
                """,
                (aid, sid),
            ).fetchone()
            if b_row is None or str(b_row["switch_state"]) == "steady":
                raise CoordinatorError("no_active_strategy_switch", f"{aid}/{sid}")
            in_flight = self._active_subaccount_reservations_tx(db, aid, sid)
            if in_flight:
                raise CoordinatorError(
                    "in_flight_orders_pending",
                    f"{aid}/{sid} still has {len(in_flight)} open in-flight orders",
                )

            pending_id = b_row["pending_strategy_id"]
            pending_ver = b_row["pending_strategy_version"]
            pending_dig = b_row["pending_strategy_digest"]
            if not pending_id or not pending_ver or not pending_dig:
                raise CoordinatorError("missing_pending_strategy", f"{aid}/{sid}")

            ledger = self.risk_engine._load_entity_ledger_tx(db, aid)
            sub = ledger.sub_accounts[sid]
            old_ref = (
                None
                if b_row["strategy_id"] is None
                else _format_strategy_ref(
                    str(b_row["strategy_id"]), str(b_row["strategy_version"])
                )
            )
            new_ref = _format_strategy_ref(str(pending_id), str(pending_ver))

            existing_legacy = {
                sym: exact_decimal(qty)
                for sym, qty in json.loads(
                    str(b_row["legacy_positions_json"] or "{}")
                ).items()
            }
            current_positions = {
                sym: snap.quantity for sym, snap in sub.positions.items()
            }

            if handoff_mode == "retain_legacy":
                legacy_positions = {
                    sym: qty
                    for sym, qty in sorted(current_positions.items())
                    if qty != ZERO
                }
                if (
                    existing_legacy
                    and legacy_positions
                    and existing_legacy != legacy_positions
                ):
                    raise CoordinatorError("mixed_legacy_ownership", sid)
                legacy_ref = None
                if legacy_positions:
                    legacy_ref = (
                        b_row["legacy_strategy_ref"] if existing_legacy else old_ref
                    ) or "legacy"
            else:
                # transfer_to_new_binding: residual positions become active holdings of new binding
                legacy_positions = {}
                legacy_ref = None

            new_rev = int(b_row["binding_revision"]) + 1
            if not 1 < new_rev <= _MAX_BINDING_REVISION:
                raise CoordinatorError(
                    "switch_state_changed_read_first", f"{aid}/{sid}"
                )
            prev_signal_ns = int(b_row["last_consumed_signal_ns"])
            cutoff_ns = max(prev_signal_ns, ts)
            legacy_json = _canonical_json(
                {sym: fmt(qty) or "0" for sym, qty in sorted(legacy_positions.items())}
            )

            db.execute(
                """
                UPDATE subaccount_strategy_bindings
                   SET binding_revision = ?,
                       strategy_id = ?,
                       strategy_version = ?,
                       strategy_digest = ?,
                       execution_mode = 'signal_only',
                       switch_state = 'steady',
                       pending_strategy_id = NULL,
                       pending_strategy_version = NULL,
                       pending_strategy_digest = NULL,
                       legacy_strategy_ref = ?,
                       legacy_positions_json = ?,
                       last_consumed_signal_ns = ?,
                       last_signal_json = NULL,
                       block_reason = NULL,
                       updated_ns = ?
                 WHERE account_id = ? AND sub_account_id = ?
                """,
                (
                    new_rev,
                    pending_id,
                    pending_ver,
                    pending_dig,
                    legacy_ref,
                    legacy_json,
                    cutoff_ns,
                    ts,
                    aid,
                    sid,
                ),
            )
            db.execute(
                """
                UPDATE virtual_sub_accounts
                   SET strategy_version_ref = ?,
                       execution_enabled = 0,
                       updated_ns = ?
                 WHERE account_id = ? AND sub_account_id = ?
                """,
                (new_ref, ts, aid, sid),
            )
            return self._load_switch_snapshot_tx(db, aid, sid, ts)

    def abort_strategy_switch(
        self,
        account_id: str,
        sub_account_id: str,
        *,
        operator: str,
        now_ns: int | None = None,
    ) -> StrategySwitchSnapshot:
        aid = validate_account_alias(account_id)
        sid = validate_account_alias(sub_account_id, field="sub_account_id")
        validate_ref(operator, field="operator")
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        with self.risk_engine._immediate_tx() as db:
            b_row = db.execute(
                """
                SELECT strategy_id, switch_state, binding_revision FROM subaccount_strategy_bindings
                 WHERE account_id = ? AND sub_account_id = ?
                """,
                (aid, sid),
            ).fetchone()
            if b_row is None or str(b_row["switch_state"]) == "steady":
                raise CoordinatorError("no_active_strategy_switch", f"{aid}/{sid}")
            restored_mode = (
                "signal_only" if b_row["strategy_id"] is not None else "disabled"
            )
            if not 0 < int(b_row["binding_revision"]) < _MAX_BINDING_REVISION:
                raise CoordinatorError(
                    "switch_state_changed_read_first", f"{aid}/{sid}"
                )
            db.execute(
                """
                UPDATE subaccount_strategy_bindings
                   SET execution_mode = ?,
                       binding_revision = binding_revision + 1,
                       last_signal_json = NULL,
                       last_consumed_signal_ns = MAX(last_consumed_signal_ns, ?),
                       switch_state = 'steady',
                       pending_strategy_id = NULL,
                       pending_strategy_version = NULL,
                       pending_strategy_digest = NULL,
                       block_reason = NULL,
                       updated_ns = ?
                 WHERE account_id = ? AND sub_account_id = ?
                """,
                (restored_mode, ts, ts, aid, sid),
            )
            db.execute(
                """
                UPDATE virtual_sub_accounts SET execution_enabled = 0, updated_ns = ?
                 WHERE account_id = ? AND sub_account_id = ?
                """,
                (ts, aid, sid),
            )
            return self._load_switch_snapshot_tx(db, aid, sid, ts)

    def _active_subaccount_reservations_tx(
        self, db: sqlite3.Connection, account_id: str, sub_account_id: str
    ) -> tuple[OrderReservationRecord, ...]:
        all_res = self.risk_engine._load_active_reservations_tx(db, account_id)
        return tuple(r for r in all_res if r.sub_account_id == sub_account_id)

    def _load_switch_snapshot_tx(
        self, db: sqlite3.Connection, account_id: str, sub_account_id: str, now_ns: int
    ) -> StrategySwitchSnapshot:
        ledger = self.risk_engine._load_entity_ledger_tx(db, account_id)
        if sub_account_id not in ledger.sub_accounts:
            raise LedgerError("unknown_sub_account", sub_account_id)
        sub = ledger.sub_accounts[sub_account_id]
        sub_row = db.execute(
            "SELECT * FROM virtual_sub_accounts WHERE account_id = ? AND sub_account_id = ?",
            (account_id, sub_account_id),
        ).fetchone()
        b_row = db.execute(
            """
            SELECT * FROM subaccount_strategy_bindings
             WHERE account_id = ? AND sub_account_id = ?
            """,
            (account_id, sub_account_id),
        ).fetchone()
        in_flight = self._active_subaccount_reservations_tx(
            db, account_id, sub_account_id
        )
        day_key = _utc_day_key(now_ns)
        daily_orders, daily_buy = self.risk_engine._daily_usage_tx(
            db, account_id, day_key, sub_account_id=sub_account_id
        )
        if b_row is None:
            switch_state = "steady"
            exec_mode = "disabled"
            rev = 1
            active_ref = sub.strategy_version_ref
            pending_ref = None
            pending_dig = None
            legacy_ref = None
            legacy_pos: dict[str, Decimal] = {}
        else:
            switch_state = str(b_row["switch_state"])
            if switch_state == "pausing_old_binding" and not in_flight:
                switch_state = "awaiting_handoff"
            exec_mode = str(b_row["execution_mode"])
            rev = int(b_row["binding_revision"])
            active_ref = (
                None
                if b_row["strategy_id"] is None
                else _format_strategy_ref(
                    str(b_row["strategy_id"]), str(b_row["strategy_version"])
                )
            )
            pending_ref = (
                None
                if b_row["pending_strategy_id"] is None
                else _format_strategy_ref(
                    str(b_row["pending_strategy_id"]),
                    str(b_row["pending_strategy_version"]),
                )
            )
            pending_dig = b_row["pending_strategy_digest"]
            legacy_ref = b_row["legacy_strategy_ref"]
            legacy_pos = {
                sym: exact_decimal(qty)
                for sym, qty in json.loads(
                    str(b_row["legacy_positions_json"] or "{}")
                ).items()
            }

        residual = {sym: snap.quantity for sym, snap in sub.positions.items()}
        return StrategySwitchSnapshot(
            account_id=account_id,
            sub_account_id=sub_account_id,
            switch_state=switch_state,
            execution_mode=exec_mode,
            execution_enabled=bool(sub_row["execution_enabled"]),
            binding_revision=rev,
            active_strategy_ref=active_ref,
            pending_strategy_ref=pending_ref,
            pending_strategy_digest=pending_dig,
            legacy_strategy_ref=legacy_ref,
            legacy_positions=legacy_pos,
            in_flight_orders=in_flight,
            residual_positions=residual,
            daily_orders_used=daily_orders,
            daily_buy_notional_used=daily_buy,
            day_start_equity=exact_decimal(sub_row["day_start_equity"]),
            equity_peak=exact_decimal(sub_row["equity_peak"]),
            handoff_options=("retain_legacy", "transfer_to_new_binding"),
        )

    # --- Coordination Cycle, Same-Symbol Netting & Conflict Deferral ---

    @staticmethod
    def _last_signal(db, binding, symbol):
        # The binding floor covers handoffs and both execution switches.
        # Preserve the conservative cutoff on upgrade from a shared watermark.
        row = db.execute(
            "SELECT consumed_ns FROM signal_watermarks WHERE account_id=? AND sub_account_id=? AND symbol=?",
            (binding["account_id"], binding["sub_account_id"], symbol),
        ).fetchone()
        return max(binding["last_consumed_signal_ns"], row[0] if row else 0)

    @staticmethod
    def _consume_signal(db, account_id, intent):
        db.execute(
            """INSERT INTO signal_watermarks VALUES (?,?,?,?)
               ON CONFLICT(account_id,sub_account_id,symbol) DO UPDATE
               SET consumed_ns=MAX(consumed_ns, excluded.consumed_ns)""",
            (account_id, intent.sub_account_id, intent.symbol, intent.signal_ts_ns),
        )

    def coordinate_cycle(
        self,
        account_id: str,
        intents: Sequence[SubAccountTargetIntent],
        quotes: Mapping[str, QuoteSnapshot],
        *,
        cycle_id: str | None = None,
        now_ns: int | None = None,
        pre_send_hook: Callable[[CoordinatedParentOrder], None] | None = None,
        execution_scope: frozenset[str] | None = None,
        expected_bindings: Mapping[str, tuple[str, str, str, int]] | None = None,
    ) -> CycleCoordinationReport:
        """Coordinate one multi-sub-account target cycle for a single entity account."""
        aid = validate_account_alias(account_id)
        quote_map = require_mapping(quotes, field="quotes")
        parsed_quotes: dict[str, QuoteSnapshot] = {}
        for sym_key, q in quote_map.items():
            if not isinstance(q, QuoteSnapshot):
                raise TypeError("quotes values must be QuoteSnapshot")
            if validate_symbol(sym_key) != q.symbol:
                raise CoordinatorError("quote_symbol_mismatch", str(sym_key))
            parsed_quotes[q.symbol] = q

        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        cid = (
            validate_ref(cycle_id, field="cycle_id")
            if cycle_id is not None
            else f"cyc-{uuid.uuid4().hex[:16]}"
        )

        outcomes: list[CycleIntentOutcome] = []
        created_parents: list[CoordinatedParentOrder] = []
        submitted_count = 0

        seen_sub_sym: set[tuple[str, str]] = set()
        for intent in intents:
            if not isinstance(intent, SubAccountTargetIntent):
                raise TypeError("intent: expected SubAccountTargetIntent")
            pair = (intent.sub_account_id, intent.symbol)
            if pair in seen_sub_sym:
                raise CoordinatorError(
                    "duplicate_subaccount_symbol_intent",
                    f"{intent.sub_account_id}:{intent.symbol}",
                )
            seen_sub_sym.add(pair)

        # Stage 1: Evaluate sub-account holdings, mode, switch FSM, quarantine & group by symbol.
        @dataclass
        class _CandidateLeg:
            intent: SubAccountTargetIntent
            held_shares: int
            delta_shares: int
            strategy_ref: str | None
            binding_revision: int

        candidates_by_symbol: dict[str, list[_CandidateLeg]] = {}

        with self.risk_engine._immediate_tx() as db:
            ent_row = self.risk_engine._require_entity_row_tx(db, aid)
            environment = str(ent_row["environment"])
            entity_enabled = bool(ent_row["execution_enabled"])
            ledger = self.risk_engine._load_entity_ledger_tx(db, aid)

            # Each symbol has its own clock. Do not restamp the entire
            # portfolio with the current leg's quote during reservation.
            changed = False
            for sym, q in parsed_quotes.items():
                if q.observed_ns <= ts:
                    changed |= self.risk_engine._record_mark_tx(
                        db, aid, sym, q.mid_price, q.observed_ns
                    )
            if changed:
                ledger = self.risk_engine._load_entity_ledger_tx(db, aid)
                self.risk_engine._refresh_equity_peaks_and_day_tx(db, aid, ledger, ts)

            active_reservations = self.risk_engine._load_active_reservations_tx(db, aid)
            active_parent_rows = db.execute(
                """
                SELECT parent_tracking_id, instrument_symbol, status, children_json
                  FROM coordinated_parent_orders
                 WHERE account_id = ?
                   AND status IN ('reserved', 'submitted_open', 'partially_filled', 'uncertain_disconnected')
                """,
                (aid,),
            ).fetchall()
            uncertain_symbols = {
                str(r["instrument_symbol"])
                for r in active_parent_rows
                if str(r["status"]) == "uncertain_disconnected"
            }
            quarantined_symbols = {
                str(r["instrument_symbol"])
                for r in db.execute(
                    """
                    SELECT instrument_symbol FROM symbol_quarantine_fences
                     WHERE account_id = ? AND active = 1
                    """,
                    (aid,),
                ).fetchall()
            }

            for intent in intents:
                sid = intent.sub_account_id
                sym = intent.symbol
                if sid not in ledger.sub_accounts:
                    raise LedgerError("unknown_sub_account", sid)
                sub = ledger.sub_accounts[sid]
                sub_row = db.execute(
                    "SELECT * FROM virtual_sub_accounts WHERE account_id = ? AND sub_account_id = ?",
                    (aid, sid),
                ).fetchone()
                b_row = db.execute(
                    """
                    SELECT * FROM subaccount_strategy_bindings
                     WHERE account_id = ? AND sub_account_id = ?
                    """,
                    (aid, sid),
                ).fetchone()

                if expected_bindings is not None and (
                    b_row is None
                    or expected_bindings.get(sid)
                    != (
                        b_row["strategy_id"],
                        b_row["strategy_version"],
                        b_row["strategy_digest"],
                        b_row["binding_revision"],
                    )
                ):
                    raise CoordinatorError("binding_changed")

                total_held_dec = sub.position_quantity(sym)
                if total_held_dec != int(total_held_dec):
                    raise CoordinatorError(
                        "fractional_position_unsupported", f"{sid}:{sym}"
                    )
                total_held = int(total_held_dec)

                legacy_map: dict[str, Decimal] = {}
                switch_state = "steady"
                exec_mode = "disabled"
                last_sig_ns = 0
                binding_rev = 1
                strat_ref = sub.strategy_version_ref
                if b_row is not None:
                    switch_state = str(b_row["switch_state"])
                    exec_mode = str(b_row["execution_mode"])
                    last_sig_ns = self._last_signal(db, b_row, sym)
                    binding_rev = int(b_row["binding_revision"])
                    if b_row["strategy_id"] is not None:
                        strat_ref = _format_strategy_ref(
                            str(b_row["strategy_id"]), str(b_row["strategy_version"])
                        )
                    legacy_map = {
                        k: exact_decimal(v)
                        for k, v in json.loads(
                            str(b_row["legacy_positions_json"] or "{}")
                        ).items()
                    }

                legacy_held = int(legacy_map.get(sym, ZERO))
                active_held = max(0, total_held - legacy_held)
                delta = intent.target_shares - active_held

                signal_doc = _canonical_json(
                    {
                        "active_held_shares": active_held,
                        "cycle_id": cid,
                        "delta_shares": delta,
                        "reference_price": fmt(intent.reference_price),
                        "signal_ts_ns": intent.signal_ts_ns,
                        "symbol": sym,
                        "target_shares": intent.target_shares,
                    }
                )
                if b_row is not None:
                    db.execute(
                        """
                        UPDATE subaccount_strategy_bindings
                           SET last_signal_json = ?, updated_ns = ?
                         WHERE account_id = ? AND sub_account_id = ?
                        """,
                        (signal_doc, ts, aid, sid),
                    )

                def record_non_submit(
                    outcome_code: str, reason_code: str
                ) -> CycleIntentOutcome:
                    item = CycleIntentOutcome(
                        sub_account_id=sid,
                        symbol=sym,
                        signal_ts_ns=intent.signal_ts_ns,
                        target_shares=intent.target_shares,
                        held_shares=active_held,
                        delta_shares=delta,
                        outcome=outcome_code,
                        reason=reason_code,
                    )
                    self._insert_cycle_decision_tx(
                        db, cid, aid, item, intent.reference_price, ts
                    )
                    if outcome_code == "signal_only":
                        q_known = int(sym in parsed_quotes)
                        db.execute(
                            """
                            INSERT OR REPLACE INTO attribution_snapshots (
                                account_id, sub_account_id, venue_bucket,
                                strategy_version_ref, instrument_symbol, event_ref,
                                at_ns, target_shares, filled_shares, fill_price,
                                fee, fee_known, quote_known, realized_pnl, note
                            ) VALUES (?, ?, 'signal_hypothetical', ?, ?, ?, ?, ?, 0, NULL, NULL, 1, ?, NULL, ?)
                            """,
                            (
                                aid,
                                sid,
                                strat_ref,
                                sym,
                                f"{cid}:{sid}:{sym}:{intent.signal_ts_ns}",
                                intent.signal_ts_ns,
                                intent.target_shares,
                                q_known,
                                reason_code,
                            ),
                        )
                    return item

                if intent.signal_ts_ns > ts:
                    outcomes.append(
                        record_non_submit("blocked", "stale_or_invalid_signal")
                    )
                    continue
                if intent.signal_ts_ns <= last_sig_ns:
                    outcomes.append(
                        record_non_submit(
                            "blocked", "pre_switch_or_replayed_signal_timestamp"
                        )
                    )
                    continue

                if switch_state != "steady":
                    outcomes.append(
                        record_non_submit("blocked", "strategy_switch_in_progress")
                    )
                    continue

                # A worker observes all bound strategies. Enabling a child while
                # it computes an observation cannot turn that observation into an order.
                observe_only = (
                    execution_scope is not None and sid not in execution_scope
                )
                if (
                    observe_only
                    or not entity_enabled
                    or not bool(sub_row["execution_enabled"])
                    or exec_mode in {"disabled", "signal_only"}
                ):
                    why = (
                        "signal_only_mode"
                        if exec_mode == "signal_only" or observe_only
                        else (
                            "entity_execution_disabled"
                            if not entity_enabled
                            else "sub_account_execution_disabled"
                        )
                    )
                    outcomes.append(record_non_submit("signal_only", why))
                    continue

                if sym in quarantined_symbols:
                    outcomes.append(
                        record_non_submit(
                            "blocked", "external_unassigned_symbol_quarantine"
                        )
                    )
                    continue

                if sym in uncertain_symbols:
                    outcomes.append(
                        record_non_submit("blocked", "reconcile_open_orders_required")
                    )
                    continue

                if legacy_held > 0 and delta != 0:
                    outcomes.append(
                        record_non_submit(
                            "blocked", "legacy_position_retained_on_symbol"
                        )
                    )
                    continue

                if any(
                    r.sub_account_id == sid and r.symbol == sym
                    for r in active_reservations
                ):
                    outcomes.append(
                        record_non_submit("deferred", "in_flight_order_exists")
                    )
                    continue

                if delta == 0:
                    parent_profile = self.risk_engine._get_bound_entity_profile_tx(
                        db, aid
                    )
                    child_profile = self.risk_engine._get_bound_sub_profile_tx(
                        db, aid, sid
                    )
                    if (
                        not parent_profile
                        or not child_profile
                        or ts - intent.signal_ts_ns
                        > min(
                            parent_profile.max_signal_age_ns,
                            child_profile.max_signal_age_ns,
                        )
                    ):
                        outcomes.append(
                            record_non_submit("blocked", "stale_or_invalid_signal")
                        )
                        continue
                    self._consume_signal(db, aid, intent)
                    outcomes.append(record_non_submit("noop", "already_at_target"))
                    continue

                candidates_by_symbol.setdefault(sym, []).append(
                    _CandidateLeg(
                        intent=intent,
                        held_shares=active_held,
                        delta_shares=delta,
                        strategy_ref=strat_ref,
                        binding_revision=binding_rev,
                    )
                )

            # Check opposite-direction conflicts per symbol BEFORE reserving any risk/cash!
            non_conflicting_symbols: list[tuple[str, str, list[_CandidateLeg]]] = []
            for sym in sorted(candidates_by_symbol):
                legs = candidates_by_symbol[sym]
                buys = [leg for leg in legs if leg.delta_shares > 0]
                sells = [leg for leg in legs if leg.delta_shares < 0]
                if buys and sells:
                    for leg in legs:
                        item = CycleIntentOutcome(
                            sub_account_id=leg.intent.sub_account_id,
                            symbol=sym,
                            signal_ts_ns=leg.intent.signal_ts_ns,
                            target_shares=leg.intent.target_shares,
                            held_shares=leg.held_shares,
                            delta_shares=leg.delta_shares,
                            outcome="deferred",
                            reason="opposite_direction_conflict_deferred",
                        )
                        self._insert_cycle_decision_tx(
                            db, cid, aid, item, leg.intent.reference_price, ts
                        )
                        db.execute(
                            """
                            UPDATE subaccount_strategy_bindings
                               SET block_reason = 'opposite_direction_conflict_deferred',
                                   updated_ns = ?
                             WHERE account_id = ? AND sub_account_id = ?
                            """,
                            (ts, aid, leg.intent.sub_account_id),
                        )
                        outcomes.append(item)
                    continue

                side = "buy" if buys else "sell"
                legs.sort(
                    key=lambda item: (
                        -item.intent.priority,
                        item.intent.sub_account_id,
                    )
                )
                non_conflicting_symbols.append((sym, side, legs))

        # Stage 2: For each non-conflicting symbol, run Child+Parent pre-order risk checks,
        # persist durable parent_tracking_id, re-verify right before send, and submit via adapter.
        # Sell symbols first, then Buy symbols.
        non_conflicting_symbols.sort(
            key=lambda entry: (0 if entry[1] == "sell" else 1, entry[0])
        )

        for sym, side, legs in non_conflicting_symbols:
            quote = parsed_quotes.get(sym)
            if quote is None:
                with self.risk_engine._immediate_tx() as db:
                    for leg in legs:
                        item = CycleIntentOutcome(
                            sub_account_id=leg.intent.sub_account_id,
                            symbol=sym,
                            signal_ts_ns=leg.intent.signal_ts_ns,
                            target_shares=leg.intent.target_shares,
                            held_shares=leg.held_shares,
                            delta_shares=leg.delta_shares,
                            outcome="blocked",
                            reason="missing_quote",
                        )
                        self._insert_cycle_decision_tx(
                            db, cid, aid, item, leg.intent.reference_price, ts
                        )
                        outcomes.append(item)
                continue

            limit_px = quote.ask if side == "buy" else quote.bid
            mult = legs[0].intent.multiplier
            approved_legs: list[tuple[_CandidateLeg, OrderReservationRecord]] = []

            # Commit all child reservations, signal clocks and parent together.
            # Release the lock before any caller hook or broker I/O.
            with self.risk_engine._immediate_tx() as db:
                for leg in legs:
                    sid = leg.intent.sub_account_id
                    binding = db.execute(
                        "SELECT * FROM subaccount_strategy_bindings WHERE account_id=? AND sub_account_id=?",
                        (aid, sid),
                    ).fetchone()
                    # Stage 1 is a snapshot. Recheck against this write transaction
                    # before locking any funds, including orders from other workers.
                    reason = None
                    if leg.intent.multiplier != mult:
                        reason = "instrument_multiplier_mismatch"
                    elif (
                        binding is None
                        or binding["binding_revision"] != leg.binding_revision
                        or binding["switch_state"] != "steady"
                    ):
                        reason = "binding_changed_before_reservation"
                    elif self._last_signal(db, binding, sym) >= leg.intent.signal_ts_ns:
                        reason = "pre_switch_or_replayed_signal_timestamp"
                    elif any(
                        item.symbol == sym and item.sub_account_id == sid
                        for item in self.risk_engine._load_active_reservations_tx(
                            db, aid
                        )
                    ):
                        reason = "in_flight_order_exists"
                    elif (
                        self.risk_engine._load_entity_ledger_tx(db, aid)
                        .sub_accounts[sid]
                        .position_quantity(sym)
                        != leg.held_shares
                    ):
                        reason = "position_changed_before_reservation"
                    if reason:
                        with self.risk_engine._immediate_tx() as db:
                            item = CycleIntentOutcome(
                                sub_account_id=leg.intent.sub_account_id,
                                symbol=sym,
                                signal_ts_ns=leg.intent.signal_ts_ns,
                                target_shares=leg.intent.target_shares,
                                held_shares=leg.held_shares,
                                delta_shares=leg.delta_shares,
                                outcome="blocked",
                                reason=reason,
                            )
                            self._insert_cycle_decision_tx(
                                db, cid, aid, item, leg.intent.reference_price, ts
                            )
                            outcomes.append(item)
                        continue

                    child_digest = hashlib.sha256(
                        f"{cid}:{aid}:{leg.intent.sub_account_id}:{sym}:{side}:{leg.intent.signal_ts_ns}".encode(
                            "utf-8"
                        )
                    ).hexdigest()[:28]
                    child_tid = f"c-{child_digest}"
                    decision = self.risk_engine.evaluate_and_reserve(
                        PreOrderRequest(
                            tracking_id=child_tid,
                            account_id=aid,
                            sub_account_id=leg.intent.sub_account_id,
                            symbol=sym,
                            side=side,
                            quantity=abs(leg.delta_shares),
                            limit_price=limit_px,
                            quote_ts_ns=quote.observed_ns,
                            signal_ts_ns=leg.intent.signal_ts_ns,
                            now_ns=ts,
                            multiplier=mult,
                            estimated_fee=leg.intent.estimated_fee,
                            asset=leg.intent.asset,
                        )
                    )
                    if not decision.allowed or decision.reservation is None:
                        with self.risk_engine._immediate_tx() as db:
                            item = CycleIntentOutcome(
                                sub_account_id=leg.intent.sub_account_id,
                                symbol=sym,
                                signal_ts_ns=leg.intent.signal_ts_ns,
                                target_shares=leg.intent.target_shares,
                                held_shares=leg.held_shares,
                                delta_shares=leg.delta_shares,
                                outcome="blocked",
                                reason=decision.reason,
                                child_tracking_id=child_tid,
                            )
                            self._insert_cycle_decision_tx(
                                db, cid, aid, item, leg.intent.reference_price, ts
                            )
                            db.execute(
                                """
                                UPDATE subaccount_strategy_bindings
                                   SET block_reason = ?, updated_ns = ?
                                 WHERE account_id = ? AND sub_account_id = ?
                                """,
                                (decision.reason, ts, aid, leg.intent.sub_account_id),
                            )
                            outcomes.append(item)
                    else:
                        approved_legs.append((leg, decision.reservation))
                        self._consume_signal(db, aid, leg.intent)

                if not approved_legs:
                    continue

                total_qty = sum(res.quantity for _, res in approved_legs)
                parent_hash = hashlib.sha256(
                    (
                        f"{cid}:{aid}:{sym}:{side}:{total_qty}:"
                        + ",".join(res.tracking_id for _, res in approved_legs)
                    ).encode("utf-8")
                ).hexdigest()[:28]
                parent_tid = f"p-{parent_hash}"

                child_order_legs = tuple(
                    ChildOrderLeg(
                        sub_account_id=leg.intent.sub_account_id,
                        child_tracking_id=res.tracking_id,
                        requested_quantity=res.quantity,
                        filled_quantity=0,
                        apportioned_fee=ZERO,
                        priority=leg.intent.priority,
                        strategy_version_ref=leg.strategy_ref,
                        binding_revision=leg.binding_revision,
                    )
                    for leg, res in approved_legs
                )

                parent_order = CoordinatedParentOrder(
                    parent_tracking_id=parent_tid,
                    account_id=aid,
                    environment=environment,
                    cycle_id=cid,
                    symbol=sym,
                    side=side,
                    total_quantity=total_qty,
                    filled_quantity=0,
                    limit_price=limit_px,
                    multiplier=mult,
                    status="reserved",
                    broker_order_id=None,
                    children=child_order_legs,
                    total_broker_fee=ZERO,
                    fee_remainder_log=(),
                    created_ns=ts,
                    updated_ns=ts,
                )

                # Persist durable parent_tracking_id BEFORE calling venue adapter!
                with self.risk_engine._immediate_tx() as db:
                    db.execute(
                        """
                        INSERT INTO coordinated_parent_orders (
                            parent_tracking_id, account_id, environment, cycle_id,
                            instrument_symbol, side, total_quantity, filled_quantity,
                            limit_price, multiplier, status, broker_order_id,
                            children_json, total_broker_fee, fee_remainder_log_json,
                            created_ns, updated_ns
                        ) VALUES (?, ?, ?, ?, ?, ?, ?, 0, ?, ?, 'reserved', NULL, ?, '0', '[]', ?, ?)
                        """,
                        (
                            parent_tid,
                            aid,
                            environment,
                            cid,
                            sym,
                            side,
                            total_qty,
                            fmt(limit_px) or "0",
                            fmt(mult) or "1",
                            _canonical_json(
                                {"children": [c.to_dict() for c in child_order_legs]}
                            ),
                            ts,
                            ts,
                        ),
                    )

            if pre_send_hook is not None:
                pre_send_hook(parent_order)

            # Re-verify auth, quote freshness/immutability, fences, and binding revision right before send!
            adapter = self._adapters.get(aid)
            pre_send_err = self._reverify_before_send(
                aid,
                parent_order,
                approved_legs=[
                    (leg.binding_revision, res) for leg, res in approved_legs
                ],
                initial_quote=quote,
                adapter=adapter,
                now_ns=now_ns,
            )
            if pre_send_err is not None:
                self.handle_order_cancelled(
                    aid,
                    parent_tid,
                    broker_cumulative_filled=0,
                    terminal_status="not_sent",
                    now_ns=ts,
                )
                with self.risk_engine._immediate_tx() as db:
                    for leg, res in approved_legs:
                        item = CycleIntentOutcome(
                            sub_account_id=leg.intent.sub_account_id,
                            symbol=sym,
                            signal_ts_ns=leg.intent.signal_ts_ns,
                            target_shares=leg.intent.target_shares,
                            held_shares=leg.held_shares,
                            delta_shares=leg.delta_shares,
                            outcome="blocked",
                            reason=pre_send_err,
                            parent_tracking_id=parent_tid,
                            child_tracking_id=res.tracking_id,
                        )
                        self._insert_cycle_decision_tx(
                            db, cid, aid, item, leg.intent.reference_price, ts
                        )
                        outcomes.append(item)
                created_parents.append(self.get_parent_order(parent_tid))
                continue

            assert adapter is not None
            try:
                broker_oid = adapter.submit_order(
                    BrokerOrderRequest(
                        tracking_id=parent_tid,
                        account_id=aid,
                        environment=environment,
                        symbol=sym,
                        side=side,
                        quantity=total_qty,
                        limit_price=limit_px,
                        multiplier=mult,
                    )
                )
            except BrokerOrderRejectedError as exc:
                self.handle_order_cancelled(
                    aid,
                    parent_tid,
                    broker_cumulative_filled=0,
                    terminal_status="rejected",
                    now_ns=ts,
                )
                with self.risk_engine._immediate_tx() as db:
                    for leg, res in approved_legs:
                        item = CycleIntentOutcome(
                            sub_account_id=leg.intent.sub_account_id,
                            symbol=sym,
                            signal_ts_ns=leg.intent.signal_ts_ns,
                            target_shares=leg.intent.target_shares,
                            held_shares=leg.held_shares,
                            delta_shares=leg.delta_shares,
                            outcome="blocked",
                            reason=exc.code,
                            parent_tracking_id=parent_tid,
                            child_tracking_id=res.tracking_id,
                        )
                        self._insert_cycle_decision_tx(
                            db, cid, aid, item, leg.intent.reference_price, ts
                        )
                        outcomes.append(item)
                created_parents.append(self.get_parent_order(parent_tid))
                continue
            except BrokerDisconnectError:
                # Uncertain transport failure: keep reservation locked, NEVER blind resend!
                with self.risk_engine._immediate_tx() as db:
                    db.execute(
                        """
                        UPDATE coordinated_parent_orders
                           SET status = 'uncertain_disconnected', updated_ns = ?
                         WHERE parent_tracking_id = ? AND status='reserved'
                        """,
                        (ts, parent_tid),
                    )
                    filled = self.get_parent_order(parent_tid).status == "filled"
                    if filled:
                        submitted_count += 1
                    for leg, res in approved_legs:
                        if not filled:
                            db.execute(
                                """
                                UPDATE subaccount_strategy_bindings
                                   SET block_reason = 'uncertain_disconnected_reconcile_first',
                                       updated_ns = ?
                                 WHERE account_id = ? AND sub_account_id = ?
                                """,
                                (ts, aid, leg.intent.sub_account_id),
                            )
                        item = CycleIntentOutcome(
                            sub_account_id=leg.intent.sub_account_id,
                            symbol=sym,
                            signal_ts_ns=leg.intent.signal_ts_ns,
                            target_shares=leg.intent.target_shares,
                            held_shares=leg.held_shares,
                            delta_shares=leg.delta_shares,
                            outcome="submitted" if filled else "deferred",
                            reason="ok"
                            if filled
                            else "broker_disconnected_reconcile_required",
                            parent_tracking_id=parent_tid,
                            child_tracking_id=res.tracking_id,
                        )
                        self._insert_cycle_decision_tx(
                            db, cid, aid, item, leg.intent.reference_price, ts
                        )
                        outcomes.append(item)
                created_parents.append(self.get_parent_order(parent_tid))
                continue

            # Submission acknowledged!
            submitted_count += 1
            with self.risk_engine._immediate_tx() as db:
                acknowledged = self._acknowledge_tx(db, parent_tid, broker_oid, ts)
                for leg, res in approved_legs:
                    item = CycleIntentOutcome(
                        sub_account_id=leg.intent.sub_account_id,
                        symbol=sym,
                        signal_ts_ns=leg.intent.signal_ts_ns,
                        target_shares=leg.intent.target_shares,
                        held_shares=leg.held_shares,
                        delta_shares=leg.delta_shares,
                        outcome="submitted" if acknowledged else "deferred",
                        reason="ok" if acknowledged else "conflicting_order_ack",
                        parent_tracking_id=parent_tid,
                        child_tracking_id=res.tracking_id,
                    )
                    self._insert_cycle_decision_tx(
                        db, cid, aid, item, leg.intent.reference_price, ts
                    )
                    outcomes.append(item)
            created_parents.append(self.get_parent_order(parent_tid))

        return CycleCoordinationReport(
            cycle_id=cid,
            account_id=aid,
            environment=environment,
            outcomes=tuple(outcomes),
            parent_orders=tuple(created_parents),
            submitted_broker_order_count=submitted_count,
        )

    def _reverify_before_send(
        self,
        account_id: str,
        parent_order: CoordinatedParentOrder,
        *,
        approved_legs: Sequence[tuple[int, OrderReservationRecord]],
        initial_quote: QuoteSnapshot,
        adapter: OrderAdapter | None,
        now_ns: int | None,
    ) -> str | None:
        if adapter is None:
            return "venue_adapter_missing"
        if (
            adapter.account_id != account_id
            or adapter.environment != parent_order.environment
        ):
            return "adapter_scope_mismatch"
        if parent_order.environment == "live" and not adapter.read_only_market_gateway:
            return "read_only_market_gateway_required"

        live_quote = adapter.current_quote(parent_order.symbol)
        if live_quote is None:
            return "missing_quote_before_send"
        if live_quote != initial_quote:
            return "quote_changed_before_send"

        with self.risk_engine._immediate_tx() as db:
            # A fresh production clock after the read and lock wait. The
            # explicit clock remains deterministic for isolated replays.
            if now_ns is None:
                now_ns = time.time_ns()
            ent = self.risk_engine._require_entity_row_tx(db, account_id)
            if not bool(ent["execution_enabled"]):
                return "entity_execution_disabled_before_send"
            if not bool(ent["reconciliation_clean"]) or bool(
                ent["external_quarantined"]
            ):
                return "reconciliation_conflict_before_send"
            q_sym = db.execute(
                """
                SELECT 1 FROM symbol_quarantine_fences
                 WHERE account_id = ? AND instrument_symbol = ? AND active = 1
                """,
                (account_id, parent_order.symbol),
            ).fetchone()
            if q_sym is not None:
                return "external_unassigned_symbol_quarantine"

            parent_prof = self.risk_engine._get_bound_entity_profile_tx(db, account_id)
            if parent_prof is None:
                return "missing_parent_risk_profile"
            with localcontext(LEDGER_CONTEXT):
                if not cash_instrument(parent_order.symbol):
                    return "unverified_instrument"
                total_notional = notional(
                    parent_order.total_quantity,
                    parent_order.limit_price,
                    parent_order.multiplier,
                )
                if total_notional > parent_prof.max_order_notional:
                    return "parent_max_order_notional_exceeded"
            max_quote_age = parent_prof.max_quote_age_ns

            if parent_order.environment == "live":
                live_err = self.risk_engine._check_live_grant_for_order_tx(
                    db,
                    account_id,
                    now_ns,
                    min(res.signal_ns for _, res in approved_legs),
                )
                if live_err is not None:
                    return live_err

            for expected_rev, res in approved_legs:
                if parent_prof.digest != res.parent_profile_digest:
                    return "parent_profile_changed_before_send"
                sub_row = db.execute(
                    """
                    SELECT execution_enabled, risk_profile_digest
                      FROM virtual_sub_accounts
                     WHERE account_id = ? AND sub_account_id = ?
                    """,
                    (account_id, res.sub_account_id),
                ).fetchone()
                if sub_row is None or not bool(sub_row["execution_enabled"]):
                    return "sub_account_disabled_before_send"
                if sub_row["risk_profile_digest"] != res.child_profile_digest:
                    return "child_profile_changed_before_send"
                child_prof = self.risk_engine._get_bound_sub_profile_tx(
                    db, account_id, res.sub_account_id
                )
                if child_prof is None:
                    return "missing_child_risk_profile"
                max_quote_age = min(max_quote_age, child_prof.max_quote_age_ns)
                if (
                    not 0
                    <= now_ns - res.signal_ns
                    <= min(parent_prof.max_signal_age_ns, child_prof.max_signal_age_ns)
                ):
                    return "stale_signal_before_send"

                fences = self.risk_engine._matching_active_fences_tx(
                    db, account_id, res.sub_account_id
                )
                current = self.risk_engine._require_reservation_tx(db, res.tracking_id)
                if current.status != "reserved":
                    return "reservation_changed_before_send"
                if fences:
                    held = (
                        self.risk_engine._load_entity_ledger_tx(db, account_id)
                        .sub_accounts[res.sub_account_id]
                        .position_quantity(res.symbol)
                    )
                    pending_sells = sum(
                        other.remaining_quantity
                        for other in self.risk_engine._load_active_reservations_tx(
                            db, account_id
                        )
                        if other.sub_account_id == res.sub_account_id
                        and other.symbol == res.symbol
                        and other.side == "sell"
                    )
                    reducing = res.side == "sell" and 0 < pending_sells <= held
                    for fence in fences:
                        if not (reducing and fence.allow_close_only):
                            return f"stop_new_orders_{fence.scope}"

                b_row = db.execute(
                    """
                    SELECT binding_revision, switch_state, execution_mode, last_consumed_signal_ns
                      FROM subaccount_strategy_bindings
                     WHERE account_id = ? AND sub_account_id = ?
                    """,
                    (account_id, res.sub_account_id),
                ).fetchone()
                if b_row is not None:
                    if int(b_row["binding_revision"]) != expected_rev:
                        return "binding_revision_changed_before_send"
                    if str(b_row["switch_state"]) != "steady":
                        return "strategy_switch_started_before_send"
                    if str(b_row["execution_mode"]) != "execution_enabled":
                        return "execution_mode_disarmed_before_send"
                    if res.signal_ns <= b_row["last_consumed_signal_ns"]:
                        return "stale_signal_before_send"

            if (
                initial_quote.observed_ns > now_ns
                or now_ns - initial_quote.observed_ns > max_quote_age
            ):
                return "stale_quote_before_send"
            ledger = self.risk_engine._load_entity_ledger_tx(db, account_id)
            if not self.risk_engine._all_open_positions_freshly_marked_tx(
                db, account_id, ledger, now_ns, max_quote_age
            ):
                return "unknown_or_stale_position_mark"

        return None

    @staticmethod
    def _insert_cycle_decision_tx(
        db: sqlite3.Connection,
        cycle_id: str,
        account_id: str,
        item: CycleIntentOutcome,
        reference_price: Decimal | None,
        now_ns: int,
    ) -> None:
        db.execute(
            """
            INSERT INTO coordinator_cycle_decisions (
                cycle_id, account_id, sub_account_id, instrument_symbol,
                signal_ts_ns, target_shares, held_shares, delta_shares,
                reference_price, outcome, reason, parent_tracking_id,
                child_tracking_id, created_ns
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                cycle_id,
                account_id,
                item.sub_account_id,
                item.symbol,
                item.signal_ts_ns,
                item.target_shares,
                item.held_shares,
                item.delta_shares,
                fmt(reference_price),
                item.outcome,
                item.reason,
                item.parent_tracking_id,
                item.child_tracking_id,
                now_ns,
            ),
        )

    # --- Fill Apportionment, Manual Trade Quarantine, Cancel & Disconnect Recovery ---

    def handle_broker_fill(
        self,
        account_id: str,
        fill: BrokerFillFact,
        *,
        quarantine_scope: str = "symbol",
        now_ns: int | None = None,
        check_fee_reserve: bool = False,
    ) -> FillSettlementReceipt:
        """Idempotently settle a broker fill, apportioning partial fills & cent fees or quarantining unknown manual trades."""
        aid = validate_account_alias(account_id)
        fill = _require_fill(fill)
        if quarantine_scope not in QUARANTINE_SCOPES:
            raise CoordinatorError("invalid_quarantine_scope", quarantine_scope)
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )

        # One writer owns the receipt, parent, all children and attribution.
        # On a contradictory callback roll back *only* settlement, then commit
        # the conflict before notifying the caller.
        with self.risk_engine._immediate_tx() as db, localcontext(LEDGER_CONTEXT):
            try:
                with self.risk_engine._immediate_tx():
                    return self._settle_fill(
                        aid,
                        fill,
                        quarantine_scope,
                        ts,
                        check_fee_reserve=check_fee_reserve,
                    )
            except (CoordinatorError, LedgerError, RiskError) as exc:
                self._record_conflict(db, aid, ts, exc.code, [fill])
                error = exc
        raise error

    @staticmethod
    def _record_conflict(db, aid, ts, reason, facts):
        evidence = json.dumps(
            [asdict(fact) for fact in facts], default=str, sort_keys=True
        )
        db.execute(
            "INSERT INTO coordinator_conflicts VALUES (?, ?, ?, ?)",
            (aid, ts, reason, evidence),
        )
        db.execute(
            """UPDATE entity_accounts SET reconciliation_clean = 0,
                   reconciliation_reason = ?, updated_ns = ? WHERE account_id = ?""",
            (reason, ts, aid),
        )

    def _settle_fill(
        self,
        aid: str,
        fill: BrokerFillFact,
        quarantine_scope: str,
        ts: int,
        *,
        check_fee_reserve: bool = False,
    ) -> FillSettlementReceipt:
        # 1. Check duplicate broker_fill_id idempotency.
        with self.risk_engine._immediate_tx() as db:
            ent = self.risk_engine._require_entity_row_tx(db, aid)
            environment = str(ent["environment"])
            existing = db.execute(
                """
                SELECT * FROM coordinated_fill_receipts
                 WHERE account_id = ? AND broker_fill_id = ?
                """,
                (aid, fill.broker_fill_id),
            ).fetchone()
            if existing is not None:
                saved = json.loads(existing["apportionment_json"])
                if (
                    saved.get("tracking_id", existing["parent_tracking_id"])
                    != fill.tracking_id
                    or saved.get("broker_order_id") != fill.broker_order_id
                    or existing["at_ms"] != fill.at_ms
                    or (
                        None
                        if existing["broker_fee"] is None
                        else exact_decimal(existing["broker_fee"])
                    )
                    != fill.broker_fee
                    or str(existing["instrument_symbol"]) != fill.symbol
                    or str(existing["side"]) != fill.side
                    or int(existing["filled_quantity"]) != fill.filled_quantity
                    or exact_decimal(existing["fill_price"]) != fill.fill_price
                ):
                    raise CoordinatorError(
                        "conflicting_duplicate_fill_callback", fill.broker_fill_id
                    )
                saved_allocs = tuple(
                    ChildFillAllocation(
                        sub_account_id=str(item["sub_account_id"]),
                        child_tracking_id=str(item["child_tracking_id"]),
                        filled_shares=int(item["filled_shares"]),
                        apportioned_fee=exact_decimal(item["apportioned_fee"]),
                        received_fee_remainder_units=int(
                            item["received_fee_remainder_units"]
                        ),
                    )
                    for item in json.loads(str(existing["apportionment_json"])).get(
                        "allocations", []
                    )
                )
                return FillSettlementReceipt(
                    broker_fill_id=fill.broker_fill_id,
                    account_id=aid,
                    parent_tracking_id=existing["parent_tracking_id"],
                    symbol=fill.symbol,
                    side=fill.side,
                    filled_quantity=fill.filled_quantity,
                    fill_price=fill.fill_price,
                    broker_fee=(
                        None
                        if existing["broker_fee"] is None
                        else exact_decimal(existing["broker_fee"])
                    ),
                    fee_quantum=(
                        None
                        if existing["fee_quantum"] is None
                        else exact_decimal(existing["fee_quantum"])
                    ),
                    attribution_source=str(existing["attribution_source"]),
                    duplicate_ignored=True,
                    allocations=saved_allocs,
                )

            parent_row = None
            if fill.tracking_id is not None:
                parent_row = db.execute(
                    """
                    SELECT * FROM coordinated_parent_orders
                     WHERE account_id = ? AND parent_tracking_id = ?
                    """,
                    (aid, fill.tracking_id),
                ).fetchone()

        # 2. Unknown or missing tracking_id -> route to external_unassigned & quarantine scope!
        if parent_row is None or not cash_instrument(fill.symbol):
            # Record the original callback and quarantine it without inventing a
            # stock position/cash debit for a derivative or unknown identity.
            unresolved = not cash_instrument(fill.symbol)
            if unresolved:
                quarantine_scope = "account"
            signed_qty = (
                Decimal(fill.filled_quantity)
                if fill.side == "buy"
                else -Decimal(fill.filled_quantity)
            )
            if not unresolved:
                self.risk_engine.record_external_manual_fill(
                    aid,
                    fill_id=fill.broker_fill_id,
                    at_ms=fill.at_ms,
                    symbol=fill.symbol,
                    quantity=signed_qty,
                    fill_price=fill.fill_price,
                    fee=ZERO if fill.broker_fee is None else fill.broker_fee,
                    quarantine=(quarantine_scope == "account"),
                    now_ns=ts,
                )
            with self.risk_engine._immediate_tx() as db:
                db.execute(
                    """
                    INSERT INTO symbol_quarantine_fences (
                        account_id, instrument_symbol, active, reason,
                        detected_at_ns, cleared_at_ns, cleared_by
                    ) VALUES (?, ?, 1, 'external_unassigned_manual_fill', ?, NULL, NULL)
                    ON CONFLICT(account_id, instrument_symbol) DO UPDATE SET
                        active = 1,
                        reason = 'external_unassigned_manual_fill',
                        detected_at_ns = excluded.detected_at_ns,
                        cleared_at_ns = NULL,
                        cleared_by = NULL
                    """,
                    (aid, fill.symbol, ts),
                )
                if quarantine_scope == "account":
                    db.execute(
                        """
                        UPDATE entity_accounts
                           SET reconciliation_clean = 0,
                               reconciliation_reason = 'external_unassigned_manual_fill',
                               updated_ns = ?
                         WHERE account_id = ?
                        """,
                        (ts, aid),
                    )
                else:
                    db.execute(
                        """
                        UPDATE entity_accounts
                           SET reconciliation_reason = COALESCE(
                                   reconciliation_reason,
                                   'symbol_quarantined:' || ?
                               ),
                               updated_ns = ?
                         WHERE account_id = ?
                        """,
                        (fill.symbol, ts, aid),
                    )
                db.execute(
                    """
                    INSERT INTO coordinated_fill_receipts (
                        account_id, broker_fill_id, parent_tracking_id,
                        instrument_symbol, side, filled_quantity, fill_price,
                        broker_fee, fee_quantum, at_ms, attribution_source,
                        apportionment_json, recorded_ns
                    ) VALUES (?, ?, NULL, ?, ?, ?, ?, ?, NULL, ?, 'external_unassigned', ?, ?)
                    """,
                    (
                        aid,
                        fill.broker_fill_id,
                        fill.symbol,
                        fill.side,
                        fill.filled_quantity,
                        fmt(fill.fill_price) or "0",
                        fmt(fill.broker_fee),
                        fill.at_ms,
                        _canonical_json(
                            {
                                "allocations": [],
                                "tracking_id": fill.tracking_id,
                                "broker_order_id": fill.broker_order_id,
                            }
                        ),
                        ts,
                    ),
                )
            return FillSettlementReceipt(
                broker_fill_id=fill.broker_fill_id,
                account_id=aid,
                parent_tracking_id=None,
                symbol=fill.symbol,
                side=fill.side,
                filled_quantity=fill.filled_quantity,
                fill_price=fill.fill_price,
                broker_fee=fill.broker_fee,
                fee_quantum=None,
                attribution_source="external_unassigned",
                duplicate_ignored=False,
                allocations=(),
            )

        # 3. Known parent_tracking_id -> validate symbol/side, apportion whole shares & exact-cent/sub-cent fees!
        parent = self._row_to_parent_order(parent_row)
        if parent.symbol != fill.symbol or parent.side != fill.side:
            raise CoordinatorError("parent_fill_mismatch", parent.parent_tracking_id)
        if (
            parent.status
            not in {
                "reserved",
                "uncertain_disconnected",
                "submitted_open",
                "partially_filled",
            }
            or (
                fill.broker_order_id
                and parent.broker_order_id
                and parent.broker_order_id != fill.broker_order_id
            )
            or (fill.side == "buy" and fill.fill_price > parent.limit_price)
            or (fill.side == "sell" and fill.fill_price < parent.limit_price)
        ):
            raise CoordinatorError("parent_fill_mismatch", parent.parent_tracking_id)
        if fill.filled_quantity > parent.remaining_quantity:
            raise CoordinatorError("overfill_rejected", parent.parent_tracking_id)

        active_legs = [
            (c.sub_account_id, c.remaining_quantity, c.priority)
            for c in parent.children
            if c.remaining_quantity > 0
        ]
        share_split = apportion_whole_shares(fill.filled_quantity, active_legs)

        filled_share_legs = [
            (c.sub_account_id, share_split[c.sub_account_id], c.priority)
            for c in parent.children
            if share_split.get(c.sub_account_id, 0) > 0
        ]
        fee_known = fill.broker_fee is not None
        effective_broker_fee = ZERO if fill.broker_fee is None else fill.broker_fee
        fee_split, rem_units_map, quantum = apportion_broker_fee(
            effective_broker_fee, filled_share_legs
        )

        child_allocs: list[ChildFillAllocation] = []
        updated_children: list[ChildOrderLeg] = []
        venue_bucket = "simulation" if environment == "simulate" else environment

        for idx, child in enumerate(parent.children):
            got_shares = share_split.get(child.sub_account_id, 0)
            if got_shares == 0:
                updated_children.append(child)
                continue
            got_fee = fee_split[child.sub_account_id]
            rem_u = rem_units_map[child.sub_account_id]
            child_fill_id = (
                "leg-"
                + hashlib.sha256(
                    f"{fill.broker_fill_id}:{idx}".encode("ascii")
                ).hexdigest()
            )

            ledger_before = self.risk_engine.load_entity_ledger(aid)
            realized_before = ledger_before.sub_accounts[
                child.sub_account_id
            ].realized_pnl
            self.risk_engine.settle_reservation_fill(
                child.child_tracking_id,
                fill_id=child_fill_id,
                filled_quantity=got_shares,
                fill_price=fill.fill_price,
                fee=got_fee,
                at_ms=fill.at_ms,
                now_ns=ts,
            )
            ledger_after = self.risk_engine.load_entity_ledger(aid)
            realized_delta = (
                ledger_after.sub_accounts[child.sub_account_id].realized_pnl
                - realized_before
            )

            child_allocs.append(
                ChildFillAllocation(
                    sub_account_id=child.sub_account_id,
                    child_tracking_id=child.child_tracking_id,
                    filled_shares=got_shares,
                    apportioned_fee=got_fee,
                    received_fee_remainder_units=rem_u,
                )
            )
            updated_children.append(
                ChildOrderLeg(
                    sub_account_id=child.sub_account_id,
                    child_tracking_id=child.child_tracking_id,
                    requested_quantity=child.requested_quantity,
                    filled_quantity=child.filled_quantity + got_shares,
                    apportioned_fee=child.apportioned_fee + got_fee,
                    priority=child.priority,
                    strategy_version_ref=child.strategy_version_ref,
                    binding_revision=child.binding_revision,
                )
            )
            with self.risk_engine._immediate_tx() as db:
                db.execute(
                    """
                    INSERT OR REPLACE INTO attribution_snapshots (
                        account_id, sub_account_id, venue_bucket,
                        strategy_version_ref, instrument_symbol, event_ref,
                        at_ns, target_shares, filled_shares, fill_price,
                        fee, fee_known, quote_known, realized_pnl, note
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, NULL, ?, ?, ?, ?, 1, ?, NULL)
                    """,
                    (
                        aid,
                        child.sub_account_id,
                        venue_bucket,
                        child.strategy_version_ref,
                        fill.symbol,
                        child_fill_id,
                        fill.at_ms * 1_000_000,
                        got_shares if fill.side == "buy" else -got_shares,
                        fmt(fill.fill_price) or "0",
                        fmt(got_fee) if fee_known else None,
                        int(fee_known),
                        fmt(realized_delta) if fee_known else None,
                    ),
                )

        new_total_filled = parent.filled_quantity + fill.filled_quantity
        new_total_fee = parent.total_broker_fee + effective_broker_fee
        new_status = (
            "filled"
            if new_total_filled == parent.total_quantity
            else "partially_filled"
        )
        rem_entry = {
            "broker_fill_id": fill.broker_fill_id,
            "broker_fee": fmt(fill.broker_fee),
            "quantum": fmt(quantum) if fee_known else None,
            "remainder_recipients": {
                a.sub_account_id: a.received_fee_remainder_units
                for a in child_allocs
                if a.received_fee_remainder_units > 0
            },
        }
        new_rem_log = (*parent.fee_remainder_log, rem_entry)
        apportionment_payload = {
            "tracking_id": fill.tracking_id,
            "broker_order_id": fill.broker_order_id,
            "allocations": [
                {
                    "apportioned_fee": fmt(a.apportioned_fee) or "0",
                    "child_tracking_id": a.child_tracking_id,
                    "filled_shares": a.filled_shares,
                    "received_fee_remainder_units": a.received_fee_remainder_units,
                    "sub_account_id": a.sub_account_id,
                }
                for a in child_allocs
            ],
        }

        with self.risk_engine._immediate_tx() as db:
            db.execute(
                """
                UPDATE coordinated_parent_orders
                   SET filled_quantity = ?,
                       status = ?,
                       children_json = ?,
                       total_broker_fee = ?,
                       broker_order_id = COALESCE(broker_order_id, ?),
                       fee_remainder_log_json = ?,
                       updated_ns = ?
                 WHERE parent_tracking_id = ?
                """,
                (
                    new_total_filled,
                    new_status,
                    _canonical_json(
                        {"children": [c.to_dict() for c in updated_children]}
                    ),
                    fmt(new_total_fee) or "0",
                    fill.broker_order_id,
                    _canonical_json({"entries": list(new_rem_log)}),
                    ts,
                    parent.parent_tracking_id,
                ),
            )
            db.execute(
                """
                INSERT INTO coordinated_fill_receipts (
                    account_id, broker_fill_id, parent_tracking_id,
                    instrument_symbol, side, filled_quantity, fill_price,
                    broker_fee, fee_quantum, at_ms, attribution_source,
                    apportionment_json, recorded_ns
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    aid,
                    fill.broker_fill_id,
                    parent.parent_tracking_id,
                    fill.symbol,
                    fill.side,
                    fill.filled_quantity,
                    fmt(fill.fill_price) or "0",
                    fmt(fill.broker_fee),
                    fmt(quantum) if fee_known else None,
                    fill.at_ms,
                    venue_bucket,
                    _canonical_json(apportionment_payload),
                    ts,
                ),
            )
            # Advance any sub-account in 'pausing_old_binding' whose last in-flight order just completed.
            for child in updated_children:
                if new_status == "filled":
                    self._clear_disconnect_tx(db, aid, child.sub_account_id, ts)
                if not self._active_subaccount_reservations_tx(
                    db, aid, child.sub_account_id
                ):
                    db.execute(
                        """
                        UPDATE subaccount_strategy_bindings
                           SET switch_state = 'awaiting_handoff', updated_ns = ?
                         WHERE account_id = ? AND sub_account_id = ?
                           AND switch_state = 'pausing_old_binding'
                        """,
                        (ts, aid, child.sub_account_id),
                    )

            over_budget = False
            if check_fee_reserve and fill.side == "buy":
                # Preserve the realized quantity and fee. Compare total charges
                # against each leg's original budget even after a partial fill or
                # a supervisor restart, then fence the account in this same write.
                for leg in updated_children:
                    audit = db.execute(
                        """SELECT inputs_json FROM risk_audit_log
                           WHERE tracking_id = ? AND decision = 'allowed'
                           ORDER BY audit_id DESC LIMIT 1""",
                        (leg.child_tracking_id,),
                    ).fetchone()
                    if audit is None or leg.apportioned_fee > Decimal(
                        json.loads(audit["inputs_json"])["estimated_fee"]
                    ):
                        self._record_conflict(
                            db, aid, ts, "commission_over_reserve", [fill]
                        )
                        over_budget = True
                        break

        return FillSettlementReceipt(
            broker_fill_id=fill.broker_fill_id,
            account_id=aid,
            parent_tracking_id=parent.parent_tracking_id,
            symbol=fill.symbol,
            side=fill.side,
            filled_quantity=fill.filled_quantity,
            fill_price=fill.fill_price,
            broker_fee=fill.broker_fee,
            fee_quantum=quantum if fee_known else None,
            attribution_source=venue_bucket,
            duplicate_ignored=False,
            allocations=tuple(child_allocs),
            fee_over_reserve=over_budget,
        )

    @staticmethod
    def _clear_disconnect_tx(db, aid, sid, ts):
        # Only clear a transport warning after every reservation in this
        # sleeve has been accepted, filled, or confirmed not outstanding.
        db.execute(
            """UPDATE subaccount_strategy_bindings SET block_reason=NULL, updated_ns=?
               WHERE account_id=? AND sub_account_id=?
               AND block_reason='uncertain_disconnected_reconcile_first'
               AND NOT EXISTS (
                   SELECT 1 FROM order_reservations
                   WHERE account_id=? AND sub_account_id=? AND status='reserved'
               )""",
            (ts, aid, sid, aid, sid),
        )

    def _acknowledge_tx(self, db, ptid, broker_oid, ts):
        """Record transport identity without undoing a fill or cancellation."""
        parent = self.get_parent_order(ptid)
        try:
            validate_ref(broker_oid, field="broker_order_id")
        except LedgerError:
            self._record_conflict(
                db, parent.account_id, ts, "conflicting_order_ack", [parent]
            )
            return False
        if parent.broker_order_id and broker_oid != parent.broker_order_id:
            self._record_conflict(
                db, parent.account_id, ts, "conflicting_order_ack", [parent]
            )
            return False
        for child in parent.children:
            res = self.risk_engine._require_reservation_tx(db, child.child_tracking_id)
            if res.status == "reserved":
                self.risk_engine.mark_order_submitted(res.tracking_id, now_ns=ts)
            self._clear_disconnect_tx(db, parent.account_id, child.sub_account_id, ts)
        db.execute(
            """UPDATE coordinated_parent_orders SET broker_order_id=?,
               status=CASE WHEN status IN ('reserved','uncertain_disconnected')
                           THEN 'submitted_open' ELSE status END, updated_ns=?
               WHERE parent_tracking_id=?""",
            (broker_oid, ts, ptid),
        )
        return True

    def handle_order_cancelled(
        self,
        account_id: str,
        parent_tracking_id: str,
        *,
        broker_cumulative_filled: int | None = None,
        terminal_status: str = "cancelled",
        now_ns: int | None = None,
    ) -> CoordinatedParentOrder:
        """Handle cancel confirmation or IOC remainder expiry safely against late-fill races."""
        aid = validate_account_alias(account_id)
        ptid = validate_ref(parent_tracking_id, field="parent_tracking_id")
        if terminal_status not in {"cancelled", "not_sent", "rejected"}:
            raise CoordinatorError("invalid_terminal_status", terminal_status)
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        cum = (
            None
            if broker_cumulative_filled is None
            else exact_int(
                broker_cumulative_filled,
                field="broker_cumulative_filled",
                min_value=0,
            )
        )
        with self.risk_engine._immediate_tx() as db:
            parent = self.get_parent_order(ptid)
            if parent.account_id != aid:
                raise CoordinatorError("parent_account_mismatch", ptid)
            if parent.status in {"filled", "not_sent", "rejected", "cancelled"} and (
                cum is None or cum == parent.filled_quantity
            ):
                return parent
            if cum is None or cum != parent.filled_quantity:
                self._record_conflict(
                    db, aid, ts, "cancel_race_unsettled_fills", [parent]
                )
            else:
                # A rejected remainder cannot invalidate settled shares. Record
                # cancellation of the remainder and retain all accrued usage.
                if cum:
                    terminal_status = "cancelled"
                for child in parent.children:
                    if child.remaining_quantity:
                        self.risk_engine.release_reservation(
                            child.child_tracking_id,
                            terminal_status=terminal_status,
                            now_ns=ts,
                        )
                    self._clear_disconnect_tx(db, aid, child.sub_account_id, ts)
                    if not self._active_subaccount_reservations_tx(
                        db, aid, child.sub_account_id
                    ):
                        db.execute(
                            """UPDATE subaccount_strategy_bindings
                               SET switch_state='awaiting_handoff',updated_ns=?
                               WHERE account_id=? AND sub_account_id=?
                               AND switch_state='pausing_old_binding'""",
                            (ts, aid, child.sub_account_id),
                        )
                db.execute(
                    "UPDATE coordinated_parent_orders SET status=?,updated_ns=? WHERE parent_tracking_id=?",
                    (terminal_status, ts, ptid),
                )
                return self.get_parent_order(ptid)
        raise CoordinatorError("cancel_race_unsettled_fills", ptid)

    def reconcile_open_orders(
        self,
        account_id: str,
        *,
        quarantine_scope: str = "symbol",
        now_ns: int | None = None,
    ) -> OpenOrderReconcileReport:
        """Read-before-retry recovery: query venue fills & open orders, never blind resend."""
        aid = validate_account_alias(account_id)
        if quarantine_scope not in QUARANTINE_SCOPES:
            raise CoordinatorError("invalid_quarantine_scope", quarantine_scope)
        adapter = self._adapters.get(aid)
        if adapter is None:
            raise CoordinatorError("venue_adapter_missing", aid)
        if not isinstance(adapter, BrokerVenueAdapter):
            raise CoordinatorError("terminal_report_required", aid)
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )

        settled_fills = 0
        quarantined_fills = 0
        for fill in adapter.fetch_recent_fills():
            receipt = self.handle_broker_fill(
                aid, fill, quarantine_scope=quarantine_scope, now_ns=ts
            )
            if not receipt.duplicate_ignored:
                if receipt.attribution_source == "external_unassigned":
                    quarantined_fills += 1
                else:
                    settled_fills += 1

        open_facts = adapter.fetch_open_orders()
        known_parents: dict[str, CoordinatedParentOrder] = {}
        with self.risk_engine._immediate_tx() as db:
            for row in db.execute(
                "SELECT * FROM coordinated_parent_orders WHERE account_id = ?",
                (aid,),
            ).fetchall():
                p = self._row_to_parent_order(row)
                known_parents[p.parent_tracking_id] = p

        broker_open_by_tid: dict[str, BrokerOpenOrderFact] = {}
        conflicts: set[str] = set()
        quarantined_open = 0
        for fact in open_facts:
            if fact.tracking_id is None or fact.tracking_id not in known_parents:
                quarantined_open += 1
                with self.risk_engine._immediate_tx() as db:
                    db.execute(
                        """
                        INSERT INTO symbol_quarantine_fences (
                            account_id, instrument_symbol, active, reason,
                            detected_at_ns, cleared_at_ns, cleared_by
                        ) VALUES (?, ?, 1, 'external_unassigned_open_order', ?, NULL, NULL)
                        ON CONFLICT(account_id, instrument_symbol) DO UPDATE SET
                            active = 1,
                            reason = 'external_unassigned_open_order',
                            detected_at_ns = excluded.detected_at_ns,
                            cleared_at_ns = NULL,
                            cleared_by = NULL
                        """,
                        (aid, fact.symbol, ts),
                    )
                    if quarantine_scope == "account":
                        db.execute(
                            """
                            UPDATE entity_accounts
                               SET reconciliation_clean = 0,
                                   reconciliation_reason = 'external_unassigned_open_order',
                                   external_quarantined = 1,
                                   updated_ns = ?
                             WHERE account_id = ?
                            """,
                            (ts, aid),
                        )
            else:
                tid = fact.tracking_id
                parent = known_parents[tid]
                if (
                    tid in broker_open_by_tid
                    or tid in conflicts
                    or parent.status
                    not in {
                        "reserved",
                        "uncertain_disconnected",
                        "submitted_open",
                        "partially_filled",
                    }
                    or parent.symbol != fact.symbol
                    or parent.side != fact.side
                    or parent.total_quantity != fact.quantity
                    or parent.filled_quantity != fact.filled_quantity
                    or parent.limit_price != fact.limit_price
                    or (
                        parent.broker_order_id
                        and parent.broker_order_id != fact.broker_order_id
                    )
                ):
                    conflicts.add(tid)
                    evidence = [fact]
                    if tid in broker_open_by_tid:
                        evidence.append(broker_open_by_tid.pop(tid))
                    with self.risk_engine._immediate_tx() as db:
                        self._record_conflict(
                            db, aid, ts, "conflicting_open_order", evidence
                        )
                else:
                    broker_open_by_tid[tid] = fact

        confirmed_open = 0
        released_unaccepted = 0
        confirmed_absence = getattr(adapter, "confirmed_not_received", None)
        for ptid, parent in sorted(known_parents.items()):
            if ptid in conflicts:
                continue
            fact = broker_open_by_tid.get(ptid)
            if fact is not None:
                with self.risk_engine._immediate_tx() as db:
                    # A callback may have advanced the ledger during the query.
                    if self.get_parent_order(ptid) != parent:
                        continue
                    if self._acknowledge_tx(db, ptid, fact.broker_order_id, ts):
                        confirmed_open += 1
            elif (
                parent.status in {"reserved", "uncertain_disconnected"}
                and not parent.filled_quantity
            ):
                # The absence of recent facts does not prove non-delivery.
                if confirmed_absence and confirmed_absence(ptid) is True:
                    self.handle_order_cancelled(
                        aid,
                        ptid,
                        terminal_status="not_sent",
                        broker_cumulative_filled=0,
                        now_ns=ts,
                    )
                    released_unaccepted += 1

        with self.risk_engine._immediate_tx() as db:
            q_syms = tuple(
                str(r["instrument_symbol"])
                for r in db.execute(
                    """
                    SELECT instrument_symbol FROM symbol_quarantine_fences
                     WHERE account_id = ? AND active = 1
                     ORDER BY instrument_symbol ASC
                    """,
                    (aid,),
                ).fetchall()
            )

        return OpenOrderReconcileReport(
            account_id=aid,
            settled_fills=settled_fills,
            confirmed_open_orders=confirmed_open,
            released_unaccepted_orders=released_unaccepted,
            quarantined_external_fills=quarantined_fills,
            quarantined_external_open_orders=quarantined_open,
            quarantined_symbols=q_syms,
        )

    def clear_symbol_quarantine(
        self,
        account_id: str,
        symbol: str,
        *,
        operator: str,
        now_ns: int | None = None,
    ) -> None:
        aid = validate_account_alias(account_id)
        sym = validate_symbol(symbol)
        op = validate_ref(operator, field="operator")
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        with self.risk_engine._immediate_tx() as db:
            db.execute(
                """
                UPDATE symbol_quarantine_fences
                   SET active = 0, cleared_at_ns = ?, cleared_by = ?
                 WHERE account_id = ? AND instrument_symbol = ?
                """,
                (ts, op, aid, sym),
            )

    def reconcile_entity_facts(
        self,
        account_id: str,
        *,
        broker_cash: Decimal | int | str,
        broker_positions: Mapping[str, Decimal | int | str],
        broker_cost_basis: Decimal | int | str | None = None,
        now_ns: int | None = None,
    ) -> ReconciliationReport:
        return self.risk_engine.reconcile_entity(
            account_id,
            broker_cash=broker_cash,
            broker_positions=broker_positions,
            broker_cost_basis=broker_cost_basis,
            now_ns=now_ns,
        )

    def record_backtest_or_simulation_attribution(
        self,
        account_id: str,
        *,
        venue_bucket: str,
        sub_account_id: str | None,
        strategy_version_ref: str,
        symbol: str,
        event_ref: str,
        at_ns: int,
        filled_shares: int,
        fill_price: Decimal | int | str | None,
        fee: Decimal | int | str | None,
        realized_pnl: Decimal | int | str | None,
        quote_known: bool = True,
    ) -> None:
        aid = validate_account_alias(account_id)
        if venue_bucket not in {"backtest", "simulation"}:
            raise CoordinatorError("invalid_venue_bucket", venue_bucket)
        sid = (
            None
            if sub_account_id is None
            else validate_account_alias(sub_account_id, field="sub_account_id")
        )
        sref = validate_strategy_ref(strategy_version_ref)
        sym = validate_symbol(symbol)
        eref = validate_ref(event_ref, field="event_ref")
        ts = exact_int(at_ns, field="at_ns", min_value=1)
        shares = exact_int(filled_shares, field="filled_shares")
        px = (
            None
            if fill_price is None
            else exact_decimal(
                fill_price, field="fill_price", allow_negative=False, allow_zero=False
            )
        )
        fee_dec = (
            None
            if fee is None
            else exact_decimal(fee, field="fee", allow_negative=False)
        )
        pnl_dec = (
            None
            if realized_pnl is None
            else exact_decimal(realized_pnl, field="realized_pnl")
        )
        q_ok = exact_bool(quote_known, field="quote_known")
        with self.risk_engine._immediate_tx() as db:
            self.risk_engine._require_entity_row_tx(db, aid)
            db.execute(
                """
                INSERT OR REPLACE INTO attribution_snapshots (
                    account_id, sub_account_id, venue_bucket,
                    strategy_version_ref, instrument_symbol, event_ref,
                    at_ns, target_shares, filled_shares, fill_price,
                    fee, fee_known, quote_known, realized_pnl, note
                ) VALUES (?, ?, ?, ?, ?, ?, ?, NULL, ?, ?, ?, ?, ?, ?, NULL)
                """,
                (
                    aid,
                    sid,
                    venue_bucket,
                    sref,
                    sym,
                    eref,
                    ts,
                    shares,
                    fmt(px),
                    fmt(fee_dec),
                    int(fee_dec is not None),
                    int(q_ok),
                    fmt(pnl_dec),
                ),
            )

    def get_parent_order(self, parent_tracking_id: str) -> CoordinatedParentOrder:
        ptid = validate_ref(parent_tracking_id, field="parent_tracking_id")
        with self.risk_engine._immediate_tx() as db:
            row = db.execute(
                "SELECT * FROM coordinated_parent_orders WHERE parent_tracking_id = ?",
                (ptid,),
            ).fetchone()
            if row is None:
                raise CoordinatorError("unknown_parent_order", ptid)
            return self._row_to_parent_order(row)

    def list_parent_orders(
        self, account_id: str, *, active_only: bool = False
    ) -> tuple[CoordinatedParentOrder, ...]:
        aid = validate_account_alias(account_id)
        with self.risk_engine._immediate_tx() as db:
            if active_only:
                rows = db.execute(
                    """
                    SELECT * FROM coordinated_parent_orders
                     WHERE account_id = ?
                       AND status IN ('reserved', 'submitted_open', 'partially_filled', 'uncertain_disconnected')
                     ORDER BY created_ns ASC, parent_tracking_id ASC
                    """,
                    (aid,),
                ).fetchall()
            else:
                rows = db.execute(
                    """
                    SELECT * FROM coordinated_parent_orders
                     WHERE account_id = ?
                     ORDER BY created_ns ASC, parent_tracking_id ASC
                    """,
                    (aid,),
                ).fetchall()
            return tuple(self._row_to_parent_order(r) for r in rows)

    def list_cycle_decisions(
        self, account_id: str, *, sub_account_id: str | None = None
    ) -> tuple[CycleIntentOutcome, ...]:
        aid = validate_account_alias(account_id)
        with self.risk_engine._immediate_tx() as db:
            if sub_account_id is None:
                rows = db.execute(
                    """
                    SELECT * FROM coordinator_cycle_decisions
                     WHERE account_id = ?
                     ORDER BY decision_id ASC
                    """,
                    (aid,),
                ).fetchall()
            else:
                sid = validate_account_alias(sub_account_id, field="sub_account_id")
                rows = db.execute(
                    """
                    SELECT * FROM coordinator_cycle_decisions
                     WHERE account_id = ? AND sub_account_id = ?
                     ORDER BY decision_id ASC
                    """,
                    (aid, sid),
                ).fetchall()
            return tuple(
                CycleIntentOutcome(
                    sub_account_id=str(r["sub_account_id"]),
                    symbol=str(r["instrument_symbol"]),
                    signal_ts_ns=int(r["signal_ts_ns"]),
                    target_shares=int(r["target_shares"]),
                    held_shares=int(r["held_shares"]),
                    delta_shares=int(r["delta_shares"]),
                    outcome=str(r["outcome"]),
                    reason=str(r["reason"]),
                    parent_tracking_id=r["parent_tracking_id"],
                    child_tracking_id=r["child_tracking_id"],
                )
                for r in rows
            )

    @staticmethod
    def _row_to_parent_order(row: sqlite3.Row) -> CoordinatedParentOrder:
        raw_children = json.loads(str(row["children_json"])).get("children", [])
        parsed_rem = json.loads(str(row["fee_remainder_log_json"]))
        raw_rem = (
            parsed_rem.get("entries", [])
            if isinstance(parsed_rem, dict)
            else parsed_rem
        )
        return CoordinatedParentOrder(
            parent_tracking_id=str(row["parent_tracking_id"]),
            account_id=str(row["account_id"]),
            environment=str(row["environment"]),
            cycle_id=str(row["cycle_id"]),
            symbol=str(row["instrument_symbol"]),
            side=str(row["side"]),
            total_quantity=int(row["total_quantity"]),
            filled_quantity=int(row["filled_quantity"]),
            limit_price=exact_decimal(row["limit_price"]),
            multiplier=exact_decimal(row["multiplier"]),
            status=str(row["status"]),
            broker_order_id=row["broker_order_id"],
            children=tuple(ChildOrderLeg.from_dict(item) for item in raw_children),
            total_broker_fee=exact_decimal(row["total_broker_fee"]),
            fee_remainder_log=tuple(raw_rem),
            created_ns=int(row["created_ns"]),
            updated_ns=int(row["updated_ns"]),
        )


__all__ = [
    "ATTRIBUTION_VENUES",
    "BROKER_VALUATION_CORE_FIELDS",
    "BrokerDisconnectError",
    "BrokerFillFact",
    "BrokerOpenOrderFact",
    "BrokerOrderRejectedError",
    "BrokerOrderRequest",
    "BrokerVenueAdapter",
    "COORDINATOR_SCHEMA_SQL",
    "ChildFillAllocation",
    "ChildOrderLeg",
    "CoordinatedParentOrder",
    "CoordinatorError",
    "CycleCoordinationReport",
    "CycleIntentOutcome",
    "DEFAULT_BROKER_SNAPSHOT_MAX_AGE_MS",
    "EXECUTION_MODES",
    "EntityValuationInspection",
    "FillSettlementReceipt",
    "HANDOFF_MODES",
    "INITIAL_FUNDING_UNVERIFIED_MESSAGES",
    "INITIAL_FUNDING_UNVERIFIED_REASONS",
    "IsolatedBrokerTestDouble",
    "OpenOrderReconcileReport",
    "QuoteSnapshot",
    "SUBACCOUNTS_DB_FILENAME",
    "SUBACCOUNTS_PRIVATE_DIR",
    "SWITCH_STATES",
    "StrategySwitchSnapshot",
    "SubAccountCoordinator",
    "SubAccountTargetIntent",
    "apportion_broker_fee",
    "apportion_whole_shares",
    "default_subaccounts_db_path",
]
