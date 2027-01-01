"""Versioned Parent + Child pre-order risk engine and durable 3-tier stop-new-orders fence.

All thresholds, notionals, prices, cash reservations, fees, PnL, and drawdowns
use exact Decimal or int arithmetic (float inputs are strictly rejected).
Durable state is persisted in local SQLite (WAL + synchronous=FULL) so active
order reservations are committed before venue submission and restarts/reconnects
never auto-enable execution.
"""

from collections.abc import Mapping
from contextlib import contextmanager
from dataclasses import dataclass, replace
from datetime import datetime, timezone
from decimal import Decimal, ROUND_DOWN, localcontext
import hashlib
import json
import os
from pathlib import Path
import re
import sqlite3
import stat
import threading
import time
from typing import Iterator

from ..core.market_policy import cash_instrument
from ..domain.capital import notional
from ..domain.accounting import Instrument, fmt
from ..domain.subaccount_ledger import (
    BPS_DIVISOR,
    LEDGER_CONTEXT,
    ONE,
    ZERO,
    EntityLedger,
    LedgerError,
    ReconciliationReport,
    SubAccountLot,
    SubAccountPositionSnapshot,
    _FifoPositionBook,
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

FENCE_SCOPES = frozenset({"sub_account", "entity", "global"})
ORDER_SIDES = frozenset({"buy", "sell"})
ACTIVE_RESERVATION_STATUSES = frozenset({"reserved", "submitted_open"})
TERMINAL_RELEASE_STATUSES = frozenset({"cancelled", "rejected", "not_sent"})
MAX_LIVE_AUTH_TTL_NS = 8 * 3600 * 10**9
MAX_LIVE_AUTH_ISSUANCE_SKEW_NS = 30 * 10**9
_EXTERNAL_BUCKET_ID = "__external_unassigned__"
_PROFILE_ID = re.compile(r"[a-z][a-z0-9_.-]{0,63}", re.ASCII)
_HEX64 = re.compile(r"[0-9a-f]{64}", re.ASCII)


class RiskError(ValueError):
    """Risk configuration or invariant violation carrying a fixed reason code."""

    def __init__(self, code: str, detail: str | None = None) -> None:
        self.code = code
        self.detail = detail or code
        super().__init__(f"{code}: {detail}" if detail else code)


class DominanceViolationError(RiskError):
    """Raised when a child risk profile relaxes its parent ceiling or allocation."""

    def __init__(self, violations: tuple[str, ...]) -> None:
        self.violations = violations
        super().__init__("parent_child_dominance_violation", ",".join(violations))


def _validate_profile_id(value: object, *, field: str = "risk_profile_id") -> str:
    if not isinstance(value, str) or not _PROFILE_ID.fullmatch(value):
        raise RiskError("invalid_risk_profile_id", field)
    validate_ref(value, field=field)
    return value


def _utc_day_key(ns: int) -> str:
    return datetime.fromtimestamp(ns // 1_000_000_000, timezone.utc).date().isoformat()


def _canonical_json(payload: Mapping[str, object]) -> str:
    return json.dumps(payload, sort_keys=True, separators=(",", ":"), ensure_ascii=True)


@dataclass(frozen=True)
class RiskProfile:
    """Immutable, versioned, SHA-256-addressed pre-order risk profile."""

    risk_profile_id: str
    version: int
    max_order_notional: Decimal
    max_gross_exposure: Decimal
    max_daily_buy_notional: Decimal
    max_daily_orders: int
    max_daily_loss: Decimal
    max_drawdown_bps: Decimal
    max_quote_age_ns: int
    max_signal_age_ns: int
    max_symbol_notional: Decimal | None = None
    max_symbol_weight: Decimal | None = None
    emergency_disabled: bool = False
    digest: str = ""

    def __post_init__(self) -> None:
        pid = _validate_profile_id(self.risk_profile_id)
        ver = exact_int(self.version, field="version", min_value=1, max_value=1_000_000)
        order_cap = exact_decimal(
            self.max_order_notional,
            field="max_order_notional",
            allow_negative=False,
            allow_zero=False,
        )
        gross_cap = exact_decimal(
            self.max_gross_exposure,
            field="max_gross_exposure",
            allow_negative=False,
            allow_zero=False,
        )
        daily_buy_cap = exact_decimal(
            self.max_daily_buy_notional,
            field="max_daily_buy_notional",
            allow_negative=False,
        )
        daily_orders_cap = exact_int(
            self.max_daily_orders,
            field="max_daily_orders",
            min_value=0,
            max_value=1_000_000,
        )
        daily_loss_cap = exact_decimal(
            self.max_daily_loss, field="max_daily_loss", allow_negative=False
        )
        dd_bps = exact_decimal(
            self.max_drawdown_bps,
            field="max_drawdown_bps",
            allow_negative=False,
            allow_zero=False,
        )
        if dd_bps > BPS_DIVISOR:
            raise RiskError(
                "invalid_max_drawdown_bps", "max_drawdown_bps must be <= 10000"
            )
        quote_age = exact_int(
            self.max_quote_age_ns,
            field="max_quote_age_ns",
            min_value=1,
            max_value=86_400 * 10**9,
        )
        signal_age = exact_int(
            self.max_signal_age_ns,
            field="max_signal_age_ns",
            min_value=1,
            max_value=96 * 3600 * 10**9,
        )
        sym_notional = (
            None
            if self.max_symbol_notional is None
            else exact_decimal(
                self.max_symbol_notional,
                field="max_symbol_notional",
                allow_negative=False,
                allow_zero=False,
            )
        )
        sym_weight = (
            None
            if self.max_symbol_weight is None
            else exact_decimal(
                self.max_symbol_weight,
                field="max_symbol_weight",
                allow_negative=False,
                allow_zero=False,
            )
        )
        if sym_weight is not None and sym_weight > ONE:
            raise RiskError(
                "invalid_max_symbol_weight", "max_symbol_weight must be <= 1"
            )
        if sym_notional is None and sym_weight is None:
            raise RiskError(
                "missing_symbol_limit",
                "at least one of max_symbol_notional or max_symbol_weight is required",
            )
        disabled = exact_bool(self.emergency_disabled, field="emergency_disabled")

        object.__setattr__(self, "risk_profile_id", pid)
        object.__setattr__(self, "version", ver)
        object.__setattr__(self, "max_order_notional", order_cap)
        object.__setattr__(self, "max_gross_exposure", gross_cap)
        object.__setattr__(self, "max_daily_buy_notional", daily_buy_cap)
        object.__setattr__(self, "max_daily_orders", daily_orders_cap)
        object.__setattr__(self, "max_daily_loss", daily_loss_cap)
        object.__setattr__(self, "max_drawdown_bps", dd_bps)
        object.__setattr__(self, "max_quote_age_ns", quote_age)
        object.__setattr__(self, "max_signal_age_ns", signal_age)
        object.__setattr__(self, "max_symbol_notional", sym_notional)
        object.__setattr__(self, "max_symbol_weight", sym_weight)
        object.__setattr__(self, "emergency_disabled", disabled)

        computed = hashlib.sha256(
            _canonical_json(self.canonical_body()).encode("utf-8")
        ).hexdigest()
        if self.digest:
            if not isinstance(self.digest, str) or not _HEX64.fullmatch(self.digest):
                raise RiskError("invalid_profile_digest", "expected 64-char sha256 hex")
            if self.digest != computed:
                raise RiskError("profile_digest_mismatch", self.risk_profile_id)
        else:
            object.__setattr__(self, "digest", computed)

    @property
    def ref(self) -> str:
        return f"{self.risk_profile_id}@v{self.version}"

    def canonical_body(self) -> dict[str, object]:
        return {
            "emergency_disabled": self.emergency_disabled,
            "max_daily_buy_notional": fmt(self.max_daily_buy_notional),
            "max_daily_loss": fmt(self.max_daily_loss),
            "max_daily_orders": self.max_daily_orders,
            "max_drawdown_bps": fmt(self.max_drawdown_bps),
            "max_gross_exposure": fmt(self.max_gross_exposure),
            "max_order_notional": fmt(self.max_order_notional),
            "max_quote_age_ns": self.max_quote_age_ns,
            "max_signal_age_ns": self.max_signal_age_ns,
            "max_symbol_notional": fmt(self.max_symbol_notional),
            "max_symbol_weight": fmt(self.max_symbol_weight),
            "risk_profile_id": self.risk_profile_id,
            "version": self.version,
        }

    def to_dict(self) -> dict[str, object]:
        body = self.canonical_body()
        body["digest"] = self.digest
        return body

    @classmethod
    def from_dict(cls, payload: Mapping[str, object]) -> "RiskProfile":
        data = require_mapping(payload, field="payload")
        sym_notional = data.get("max_symbol_notional")
        sym_weight = data.get("max_symbol_weight")
        raw_digest = data.get("digest", "")
        if not isinstance(raw_digest, str):
            raise RiskError("invalid_profile_digest", "digest must be str")
        return cls(
            risk_profile_id=str(data["risk_profile_id"]),
            version=data["version"],
            max_order_notional=data["max_order_notional"],
            max_gross_exposure=data["max_gross_exposure"],
            max_daily_buy_notional=data["max_daily_buy_notional"],
            max_daily_orders=data["max_daily_orders"],
            max_daily_loss=data["max_daily_loss"],
            max_drawdown_bps=data["max_drawdown_bps"],
            max_quote_age_ns=data["max_quote_age_ns"],
            max_signal_age_ns=data["max_signal_age_ns"],
            max_symbol_notional=None if sym_notional is None else sym_notional,
            max_symbol_weight=None if sym_weight is None else sym_weight,
            emergency_disabled=data.get("emergency_disabled", False),
            digest=raw_digest,
        )

    def effective_symbol_notional_cap(self, base_capital: Decimal) -> Decimal:
        cap_base = exact_decimal(
            base_capital, field="base_capital", allow_negative=False
        )
        with localcontext(LEDGER_CONTEXT):
            candidates: list[Decimal] = [self.max_gross_exposure]
            if self.max_symbol_notional is not None:
                candidates.append(self.max_symbol_notional)
            if self.max_symbol_weight is not None:
                candidates.append(self.max_symbol_weight * cap_base)
            return min(candidates)


def validate_parent_profile_against_capital(
    parent: RiskProfile, entity_verified_capital: Decimal
) -> tuple[str, ...]:
    cap = exact_decimal(
        entity_verified_capital,
        field="entity_verified_capital",
        allow_negative=False,
    )
    violations: list[str] = []
    if parent.max_order_notional > cap:
        violations.append("parent_max_order_notional_exceeds_verified_capital")
    if parent.max_gross_exposure > cap:
        violations.append("parent_max_gross_exposure_exceeds_verified_capital")
    if parent.max_symbol_notional is not None and parent.max_symbol_notional > cap:
        violations.append("parent_max_symbol_notional_exceeds_verified_capital")
    if parent.max_daily_loss > cap:
        violations.append("parent_max_daily_loss_exceeds_verified_capital")
    return tuple(violations)


def validate_parent_child_dominance(
    *,
    parent: RiskProfile,
    child: RiskProfile,
    entity_verified_capital: Decimal,
    child_allocated_capital: Decimal,
) -> tuple[str, ...]:
    """Return all dominance or allocated-capital violations (empty if compliant)."""
    entity_cap = exact_decimal(
        entity_verified_capital,
        field="entity_verified_capital",
        allow_negative=False,
    )
    child_cap = exact_decimal(
        child_allocated_capital,
        field="child_allocated_capital",
        allow_negative=False,
    )
    violations: list[str] = []

    if child.max_order_notional > parent.max_order_notional:
        violations.append("child_relaxes_parent_max_order_notional")
    if child.max_order_notional > child_cap:
        violations.append("child_max_order_notional_exceeds_allocation")

    if child.max_gross_exposure > parent.max_gross_exposure:
        violations.append("child_relaxes_parent_max_gross_exposure")
    if child.max_gross_exposure > child_cap:
        violations.append("child_max_gross_exposure_exceeds_allocation")

    if parent.max_symbol_notional is not None:
        if (
            child.max_symbol_notional is not None
            and child.max_symbol_notional > parent.max_symbol_notional
        ):
            violations.append("child_relaxes_parent_max_symbol_notional")
    if child.max_symbol_notional is not None and child.max_symbol_notional > child_cap:
        violations.append("child_max_symbol_notional_exceeds_allocation")

    if parent.max_symbol_weight is not None:
        if (
            child.max_symbol_weight is not None
            and child.max_symbol_weight > parent.max_symbol_weight
        ):
            violations.append("child_relaxes_parent_max_symbol_weight")

    parent_eff_sym = parent.effective_symbol_notional_cap(entity_cap)
    child_eff_sym = child.effective_symbol_notional_cap(child_cap)
    if child_eff_sym > parent_eff_sym:
        violations.append("child_relaxes_parent_effective_symbol_cap")
    if child_eff_sym > child_cap:
        violations.append("child_effective_symbol_cap_exceeds_allocation")

    if child.max_daily_buy_notional > parent.max_daily_buy_notional:
        violations.append("child_relaxes_parent_max_daily_buy_notional")
    if child.max_daily_buy_notional > child_cap:
        violations.append("child_max_daily_buy_notional_exceeds_allocation")

    if child.max_daily_orders > parent.max_daily_orders:
        violations.append("child_relaxes_parent_max_daily_orders")

    if child.max_daily_loss > parent.max_daily_loss:
        violations.append("child_relaxes_parent_max_daily_loss")
    if child.max_daily_loss > child_cap:
        violations.append("child_max_daily_loss_exceeds_allocation")

    if child.max_drawdown_bps > parent.max_drawdown_bps:
        violations.append("child_relaxes_parent_max_drawdown_bps")

    if child.max_quote_age_ns > parent.max_quote_age_ns:
        violations.append("child_relaxes_parent_max_quote_age_ns")

    if child.max_signal_age_ns > parent.max_signal_age_ns:
        violations.append("child_relaxes_parent_max_signal_age_ns")

    if parent.emergency_disabled and not child.emergency_disabled:
        violations.append("child_relaxes_parent_emergency_disabled")

    return tuple(violations)


@dataclass(frozen=True)
class ProfilePreviewResult:
    """Dry-run validation result before binding or swapping a risk profile."""

    valid: bool
    profile_id: str
    version: int
    digest: str
    dominance_violations: tuple[str, ...]
    current_state_breaches: tuple[str, ...]


@dataclass(frozen=True)
class LiveExecutionGrant:
    """In-memory or persistent authorization required to enable Live execution."""

    account_id: str
    operator: str
    parent_profile_digest: str
    issued_ns: int
    armed_ns: int
    expires_ns: int | None
    monotonic_deadline_ns: int | None
    persistent: bool = False
    account_subject: str | None = None


@dataclass(frozen=True)
class OrderReservationRecord:
    """Durable pre-submission or open order reservation record."""

    tracking_id: str
    account_id: str
    sub_account_id: str
    symbol: str
    side: str
    quantity: int
    filled_quantity: int
    limit_price: Decimal
    multiplier: Decimal
    reserved_notional: Decimal
    reserved_cash: Decimal
    status: str
    day_key: str
    signal_ns: int
    quote_ns: int
    parent_profile_digest: str
    child_profile_digest: str
    created_ns: int
    updated_ns: int
    asset: str = "stock"

    @property
    def remaining_quantity(self) -> int:
        return self.quantity - self.filled_quantity


@dataclass(frozen=True)
class StopFenceRecord:
    """Durable stop-new-orders fence at sub_account, entity, or global scope."""

    scope: str
    account_id: str
    sub_account_id: str
    active: bool
    allow_close_only: bool
    operator: str
    reason: str
    triggered_at_ns: int
    cleared_at_ns: int | None = None
    cleared_by: str | None = None


@dataclass(frozen=True)
class StopFenceSnapshot:
    """Result of triggering stop_new_orders, surfacing untouched orders and positions."""

    fence: StopFenceRecord
    open_orders: tuple[OrderReservationRecord, ...]
    open_positions: dict[str, dict[str, Decimal]]


@dataclass(frozen=True)
class ScopeExecutionSnapshot:
    """Observable execution, fence, open-order, and position state for a scope."""

    account_id: str
    environment: str
    entity_execution_enabled: bool
    live_authorized: bool
    reconciliation_clean: bool
    reconciliation_reason: str | None
    has_external_unassigned: bool
    sub_account_id: str | None
    sub_account_execution_enabled: bool | None
    active_fences: tuple[StopFenceRecord, ...]
    open_orders: tuple[OrderReservationRecord, ...]
    open_positions: dict[str, SubAccountPositionSnapshot]
    available_cash: Decimal
    reserved_cash: Decimal
    equity: Decimal | None
    equity_peak: Decimal
    live_grant_persistent: bool = False
    live_grant_mode: str = "none"
    live_grant_expires_ns: int | None = None


@dataclass(frozen=True)
class PreOrderRequest:
    """Exact pre-order risk check and atomic reservation input."""

    tracking_id: str
    account_id: str
    sub_account_id: str
    symbol: str
    side: str
    quantity: int
    limit_price: Decimal | int | str
    quote_ts_ns: int
    signal_ts_ns: int
    now_ns: int | None = None
    multiplier: Decimal | int | str = ONE
    estimated_fee: Decimal | int | str = ZERO
    mark_prices: Mapping[str, Decimal | int | str] | None = None
    asset: str = "stock"


@dataclass(frozen=True)
class PreOrderDecision:
    """Outcome of atomic concurrent pre-order risk check and reservation."""

    allowed: bool
    reason: str
    tracking_id: str
    audit_id: int
    parent_profile_version: int | None
    parent_profile_digest: str | None
    child_profile_version: int | None
    child_profile_digest: str | None
    reservation: OrderReservationRecord | None


@dataclass(frozen=True)
class RiskAuditRecord:
    """Durable pre-order audit log entry."""

    audit_id: int
    tracking_id: str
    evaluated_at_ns: int
    account_id: str
    environment: str
    sub_account_id: str
    symbol: str
    side: str
    quantity: int
    limit_price: Decimal
    order_notional: Decimal
    decision: str
    reason: str
    parent_profile_id: str | None
    parent_profile_version: int | None
    parent_profile_digest: str | None
    child_profile_id: str | None
    child_profile_version: int | None
    child_profile_digest: str | None
    inputs: dict[str, object]


def _require_profile(value: object) -> RiskProfile:
    if not isinstance(value, RiskProfile):
        raise TypeError("profile: expected RiskProfile")
    return value


def _require_request(value: object) -> PreOrderRequest:
    if not isinstance(value, PreOrderRequest):
        raise TypeError("request: expected PreOrderRequest")
    return value


class SubAccountRiskEngine:
    """SQLite-backed atomic Parent + Child pre-order risk and fence engine."""

    def __init__(
        self, db_path: Path | str, *, reset_execution_on_startup: bool = True
    ) -> None:
        exact_bool(reset_execution_on_startup, field="reset_execution_on_startup")
        self._connect(db_path)
        self._disarm_execution_on_startup(all_environments=reset_execution_on_startup)

    def _connect(self, db_path: Path | str) -> None:
        """Open the ledger without inheriting any process-local execution grants."""
        self._lock = threading.RLock()
        self._live_grants: dict[str, LiveExecutionGrant] = {}
        self._db_path = self._prepare_db_path(db_path)
        self._conn = sqlite3.connect(
            self._db_path,
            timeout=10.0,
            isolation_level=None,
            check_same_thread=False,
        )
        self._conn.row_factory = sqlite3.Row
        self._initialize_schema()

    @staticmethod
    def _prepare_db_path(db_path: Path | str) -> str:
        if isinstance(db_path, str) and db_path == ":memory:":
            return db_path
        path = Path(db_path)
        if not path.is_absolute():
            raise RiskError("unsafe_db_path", "db_path must be absolute or :memory:")
        if path.is_symlink() or not path.parent.exists() or path.parent.is_symlink():
            raise RiskError("unsafe_db_path", str(path))
        fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
        try:
            info = os.fstat(fd)
            if not stat.S_ISREG(info.st_mode):
                raise RiskError("unsafe_db_path", "not a regular file")
            os.fchmod(fd, 0o600)
        finally:
            os.close(fd)
        return str(path)

    def close(self) -> None:
        with self._lock:
            self._live_grants.clear()
            self._conn.close()

    def __enter__(self) -> "SubAccountRiskEngine":
        return self

    def __exit__(self, exc_type: object, exc: object, tb: object) -> None:
        self.close()

    @contextmanager
    def _immediate_tx(self) -> Iterator[sqlite3.Connection]:
        with self._lock:
            # The RLock excludes other threads. A nested operation joins the
            # caller's write transaction, but can still roll back independently.
            if self._conn.in_transaction:
                self._conn.execute("SAVEPOINT account_operation")
                try:
                    yield self._conn
                except BaseException:
                    self._conn.execute("ROLLBACK TO account_operation")
                    raise
                finally:
                    self._conn.execute("RELEASE account_operation")
                return
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                yield self._conn
                self._conn.execute("COMMIT")
            except BaseException:
                if self._conn.in_transaction:
                    self._conn.execute("ROLLBACK")
                raise

    def _initialize_schema(self) -> None:
        self._conn.execute("PRAGMA journal_mode=WAL").fetchone()
        self._conn.execute("PRAGMA synchronous=FULL")
        self._conn.execute("PRAGMA foreign_keys=ON")
        self._conn.execute("PRAGMA busy_timeout=5000")
        self._conn.executescript(
            """
            CREATE TABLE IF NOT EXISTS risk_profiles (
                risk_profile_id TEXT NOT NULL,
                version INTEGER NOT NULL,
                digest TEXT NOT NULL,
                payload_json TEXT NOT NULL,
                created_ns INTEGER NOT NULL,
                PRIMARY KEY (risk_profile_id, version)
            );

            CREATE TABLE IF NOT EXISTS entity_accounts (
                account_id TEXT PRIMARY KEY,
                environment TEXT NOT NULL,
                currency TEXT NOT NULL,
                verified_capital TEXT NOT NULL,
                unallocated_cash TEXT NOT NULL,
                execution_enabled INTEGER NOT NULL DEFAULT 0,
                risk_profile_id TEXT,
                risk_profile_version INTEGER,
                risk_profile_digest TEXT,
                equity_peak TEXT NOT NULL,
                day_key TEXT NOT NULL,
                day_start_equity TEXT NOT NULL,
                reconciliation_clean INTEGER NOT NULL DEFAULT 1,
                reconciliation_reason TEXT,
                external_quarantined INTEGER NOT NULL DEFAULT 0,
                updated_ns INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS virtual_sub_accounts (
                account_id TEXT NOT NULL,
                sub_account_id TEXT NOT NULL,
                strategy_version_ref TEXT,
                risk_profile_id TEXT,
                risk_profile_version INTEGER,
                risk_profile_digest TEXT,
                allocated_capital TEXT NOT NULL,
                available_cash TEXT NOT NULL,
                reserved_cash TEXT NOT NULL,
                realized_pnl TEXT NOT NULL,
                gross_realized_pnl TEXT NOT NULL,
                fees_paid TEXT NOT NULL,
                execution_enabled INTEGER NOT NULL DEFAULT 0,
                equity_peak TEXT NOT NULL,
                day_key TEXT NOT NULL,
                day_start_equity TEXT NOT NULL,
                updated_ns INTEGER NOT NULL,
                PRIMARY KEY (account_id, sub_account_id),
                FOREIGN KEY (account_id) REFERENCES entity_accounts(account_id)
            );

            CREATE TABLE IF NOT EXISTS external_unassigned_ledger (
                account_id TEXT PRIMARY KEY,
                cash TEXT NOT NULL,
                realized_pnl TEXT NOT NULL,
                gross_realized_pnl TEXT NOT NULL,
                fees_paid TEXT NOT NULL,
                net_adjustments TEXT NOT NULL,
                events_json TEXT NOT NULL,
                updated_ns INTEGER NOT NULL,
                FOREIGN KEY (account_id) REFERENCES entity_accounts(account_id)
            );

            CREATE TABLE IF NOT EXISTS sub_account_lots (
                lot_id INTEGER PRIMARY KEY AUTOINCREMENT,
                account_id TEXT NOT NULL,
                bucket_id TEXT NOT NULL,
                fill_id TEXT NOT NULL,
                at_ms INTEGER NOT NULL,
                instrument_symbol TEXT NOT NULL,
                asset TEXT NOT NULL,
                currency TEXT NOT NULL,
                multiplier TEXT NOT NULL,
                remaining_qty TEXT NOT NULL,
                entry_price TEXT NOT NULL,
                entry_fee_remaining TEXT NOT NULL,
                FOREIGN KEY (account_id) REFERENCES entity_accounts(account_id)
            );

            CREATE TABLE IF NOT EXISTS instrument_marks (
                account_id TEXT NOT NULL,
                instrument_symbol TEXT NOT NULL,
                mark_price TEXT NOT NULL,
                observed_ns INTEGER NOT NULL,
                PRIMARY KEY (account_id, instrument_symbol),
                FOREIGN KEY (account_id) REFERENCES entity_accounts(account_id)
            );

            CREATE TABLE IF NOT EXISTS order_reservations (
                tracking_id TEXT PRIMARY KEY,
                account_id TEXT NOT NULL,
                sub_account_id TEXT NOT NULL,
                instrument_symbol TEXT NOT NULL,
                side TEXT NOT NULL,
                quantity INTEGER NOT NULL,
                filled_quantity INTEGER NOT NULL DEFAULT 0,
                limit_price TEXT NOT NULL,
                multiplier TEXT NOT NULL,
                reserved_notional TEXT NOT NULL,
                reserved_cash TEXT NOT NULL,
                status TEXT NOT NULL,
                day_key TEXT NOT NULL,
                signal_ns INTEGER NOT NULL,
                quote_ns INTEGER NOT NULL,
                parent_profile_digest TEXT NOT NULL,
                child_profile_digest TEXT NOT NULL,
                created_ns INTEGER NOT NULL,
                updated_ns INTEGER NOT NULL,
                FOREIGN KEY (account_id, sub_account_id)
                    REFERENCES virtual_sub_accounts(account_id, sub_account_id)
            );

            CREATE INDEX IF NOT EXISTS idx_reservations_account_status
                ON order_reservations(account_id, status);
            CREATE INDEX IF NOT EXISTS idx_reservations_account_day
                ON order_reservations(account_id, day_key);

            CREATE TABLE IF NOT EXISTS stop_new_orders_fences (
                scope TEXT NOT NULL,
                account_id TEXT NOT NULL,
                sub_account_id TEXT NOT NULL,
                active INTEGER NOT NULL,
                allow_close_only INTEGER NOT NULL DEFAULT 0,
                operator TEXT NOT NULL,
                reason TEXT NOT NULL,
                triggered_at_ns INTEGER NOT NULL,
                cleared_at_ns INTEGER,
                cleared_by TEXT,
                PRIMARY KEY (scope, account_id, sub_account_id)
            );

            CREATE TABLE IF NOT EXISTS fence_history (
                history_id INTEGER PRIMARY KEY AUTOINCREMENT,
                action TEXT NOT NULL,
                scope TEXT NOT NULL,
                account_id TEXT NOT NULL,
                sub_account_id TEXT NOT NULL,
                allow_close_only INTEGER NOT NULL,
                operator TEXT NOT NULL,
                reason TEXT NOT NULL,
                event_ns INTEGER NOT NULL
            );

            CREATE TABLE IF NOT EXISTS risk_audit_log (
                audit_id INTEGER PRIMARY KEY AUTOINCREMENT,
                tracking_id TEXT NOT NULL,
                evaluated_at_ns INTEGER NOT NULL,
                account_id TEXT NOT NULL,
                environment TEXT NOT NULL,
                sub_account_id TEXT NOT NULL,
                instrument_symbol TEXT NOT NULL,
                side TEXT NOT NULL,
                quantity INTEGER NOT NULL,
                limit_price TEXT NOT NULL,
                order_notional TEXT NOT NULL,
                decision TEXT NOT NULL,
                reason TEXT NOT NULL,
                parent_profile_id TEXT,
                parent_profile_version INTEGER,
                parent_profile_digest TEXT,
                child_profile_id TEXT,
                child_profile_version INTEGER,
                child_profile_digest TEXT,
                inputs_json TEXT NOT NULL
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
            """
        )

        # The API can initialize an empty v1 ledger before this writer starts.
        # Upgrade under the write lock. Existing reservations keep their original
        # stock settlement convention, without rewriting any historical lots.
        with self._immediate_tx() as db:
            if not any(
                row[1] == "asset"
                for row in db.execute("PRAGMA table_info(order_reservations)")
            ):
                db.execute("""ALTER TABLE order_reservations ADD COLUMN asset TEXT NOT NULL
                    DEFAULT 'stock' CHECK(asset IN ('stock','etf'))""")
            self._ensure_live_grant_columns_tx(db)

    @staticmethod
    def _has_table_tx(db: sqlite3.Connection, table_name: str) -> bool:
        return (
            db.execute(
                "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?",
                (table_name,),
            ).fetchone()
            is not None
        )

    @staticmethod
    def _ensure_live_grant_columns_tx(db: sqlite3.Connection) -> None:
        cols = {row[1] for row in db.execute("PRAGMA table_info(entity_live_grants)")}
        if cols and "persistent" not in cols:
            db.execute(
                "ALTER TABLE entity_live_grants ADD COLUMN persistent INTEGER NOT NULL DEFAULT 0"
            )
        if cols and "account_subject" not in cols:
            db.execute("ALTER TABLE entity_live_grants ADD COLUMN account_subject TEXT")

    def _bound_account_subject_tx(
        self, db: sqlite3.Connection, account_id: str
    ) -> str | None:
        if not self._has_table_tx(db, "ibkr_entity_bindings"):
            return None
        row = db.execute(
            "SELECT subject FROM ibkr_entity_bindings WHERE account_id = ?",
            (account_id,),
        ).fetchone()
        return None if row is None else str(row["subject"])

    @staticmethod
    def _record_live_grant_audit_tx(
        db: sqlite3.Connection,
        *,
        action: str,
        account_id: str,
        environment: str,
        operator: str,
        parent_profile_digest: str | None,
        account_subject: str | None,
        persistent: bool,
        issued_ns: int | None,
        expires_ns: int | None,
        reason: str,
        event_ns: int,
    ) -> None:
        db.execute(
            """
            INSERT INTO entity_live_grant_history (
                action, account_id, environment, operator,
                parent_profile_digest, account_subject, persistent,
                issued_ns, expires_ns, reason, event_ns
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                action,
                account_id,
                environment,
                operator,
                parent_profile_digest,
                account_subject,
                int(persistent),
                issued_ns,
                expires_ns,
                reason,
                event_ns,
            ),
        )

    def _load_persistent_live_grants_tx(
        self, db: sqlite3.Connection, now_ns: int
    ) -> set[str]:
        """Revoke legacy temporary grants on startup; load only valid persistent grants."""
        db.execute(
            """
            UPDATE entity_live_grants
               SET revoked = 1, updated_ns = ?
             WHERE revoked = 0 AND persistent = 0
            """,
            (now_ns,),
        )
        loaded: set[str] = set()
        rows = db.execute(
            """
            SELECT g.account_id, g.operator, g.parent_profile_digest,
                   g.issued_ns, g.armed_ns, g.account_subject,
                   e.environment, e.risk_profile_digest
              FROM entity_live_grants g
              JOIN entity_accounts e USING (account_id)
             WHERE g.persistent = 1 AND g.revoked = 0
            """
        ).fetchall()
        for row in rows:
            aid = str(row["account_id"])
            if str(row["environment"]) != "live":
                continue
            if not row["risk_profile_digest"] or (
                row["risk_profile_digest"] != row["parent_profile_digest"]
            ):
                continue
            grant_subject = (
                None if row["account_subject"] is None else str(row["account_subject"])
            )
            bound_subject = self._bound_account_subject_tx(db, aid)
            if grant_subject is not None and bound_subject != grant_subject:
                continue
            if grant_subject is None and bound_subject is not None:
                continue
            self._live_grants[aid] = LiveExecutionGrant(
                account_id=aid,
                operator=str(row["operator"]),
                parent_profile_digest=str(row["parent_profile_digest"]),
                issued_ns=int(row["issued_ns"]),
                armed_ns=int(row["armed_ns"]),
                expires_ns=None,
                monotonic_deadline_ns=None,
                persistent=True,
                account_subject=grant_subject,
            )
            loaded.add(aid)
        return loaded

    def _disarm_execution_on_startup(self, *, all_environments: bool = True) -> None:
        """Restarts never auto-enable execution; durable balances, fences, and persistent grants remain intact."""
        now = time.time_ns()
        with self._immediate_tx() as db:
            loaded_persistent = self._load_persistent_live_grants_tx(db, now)
            if all_environments:
                db.execute(
                    "UPDATE entity_accounts SET execution_enabled = 0, updated_ns = ? WHERE execution_enabled != 0",
                    (now,),
                )
                db.execute(
                    "UPDATE virtual_sub_accounts SET execution_enabled = 0, updated_ns = ? WHERE execution_enabled != 0",
                    (now,),
                )
            else:
                if loaded_persistent:
                    placeholders = ",".join("?" for _ in loaded_persistent)
                    keep = tuple(sorted(loaded_persistent))
                    db.execute(
                        f"""
                        UPDATE virtual_sub_accounts
                           SET execution_enabled = 0, updated_ns = ?
                         WHERE execution_enabled != 0
                           AND account_id IN (
                               SELECT account_id FROM entity_accounts
                                WHERE environment = 'live'
                                  AND account_id NOT IN ({placeholders})
                           )
                        """,
                        (now, *keep),
                    )
                    db.execute(
                        f"""
                        UPDATE entity_accounts
                           SET execution_enabled = 0, updated_ns = ?
                         WHERE environment = 'live'
                           AND execution_enabled != 0
                           AND account_id NOT IN ({placeholders})
                        """,
                        (now, *keep),
                    )
                else:
                    db.execute(
                        """
                        UPDATE virtual_sub_accounts
                           SET execution_enabled = 0, updated_ns = ?
                         WHERE execution_enabled != 0
                           AND account_id IN (
                               SELECT account_id FROM entity_accounts WHERE environment = 'live'
                           )
                        """,
                        (now,),
                    )
                    db.execute(
                        "UPDATE entity_accounts SET execution_enabled = 0, updated_ns = ? WHERE environment = 'live' AND execution_enabled != 0",
                        (now,),
                    )

    def handle_reconnect(
        self, account_id: str | None = None, *, now_ns: int | None = None
    ) -> None:
        """Clear transient live grants on gateway reconnect; preserve persistent choice while disarming execution until re-verified."""
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        with self._immediate_tx() as db:
            if account_id is None:
                for aid in [
                    k for k, g in self._live_grants.items() if not g.persistent
                ]:
                    self._live_grants.pop(aid, None)
                db.execute(
                    """
                    UPDATE entity_live_grants
                       SET revoked = 1, updated_ns = ?
                     WHERE revoked = 0 AND persistent = 0
                    """,
                    (ts,),
                )
                db.execute(
                    """
                    UPDATE virtual_sub_accounts
                       SET execution_enabled = 0, updated_ns = ?
                     WHERE account_id IN (
                         SELECT account_id FROM entity_accounts WHERE environment = 'live'
                     )
                    """,
                    (ts,),
                )
                db.execute(
                    "UPDATE entity_accounts SET execution_enabled = 0, updated_ns = ? WHERE environment = 'live'",
                    (ts,),
                )
            else:
                aid = validate_account_alias(account_id)
                existing = self._live_grants.get(aid)
                if existing is not None and not existing.persistent:
                    self._live_grants.pop(aid, None)
                db.execute(
                    """
                    UPDATE entity_live_grants
                       SET revoked = 1, updated_ns = ?
                     WHERE account_id = ? AND revoked = 0 AND persistent = 0
                    """,
                    (ts, aid),
                )
                row = db.execute(
                    "SELECT environment FROM entity_accounts WHERE account_id = ?",
                    (aid,),
                ).fetchone()
                if row is not None and row["environment"] == "live":
                    db.execute(
                        "UPDATE virtual_sub_accounts SET execution_enabled = 0, updated_ns = ? WHERE account_id = ?",
                        (ts, aid),
                    )
                    db.execute(
                        "UPDATE entity_accounts SET execution_enabled = 0, updated_ns = ? WHERE account_id = ?",
                        (ts, aid),
                    )

    def register_entity_account(
        self,
        account_id: str,
        *,
        environment: str,
        currency: str,
        verified_capital: Decimal | int | str,
        execution_enabled: bool = False,
        now_ns: int | None = None,
    ) -> EntityLedger:
        aid = validate_account_alias(account_id)
        env = validate_environment(environment)
        cur = validate_currency(currency)
        cap = exact_decimal(
            verified_capital, field="verified_capital", allow_negative=False
        )
        enabled = exact_bool(execution_enabled, field="execution_enabled")
        if env == "live" and enabled:
            raise RiskError(
                "live_authorization_missing",
                "live entity cannot be registered with execution_enabled=True",
            )
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        day_key = _utc_day_key(ts)
        cap_str = fmt(cap) or "0"

        with self._immediate_tx() as db:
            exists = db.execute(
                "SELECT 1 FROM entity_accounts WHERE account_id = ?", (aid,)
            ).fetchone()
            if exists is not None:
                raise RiskError("duplicate_entity_account", aid)
            db.execute(
                """
                INSERT INTO entity_accounts (
                    account_id, environment, currency, verified_capital, unallocated_cash,
                    execution_enabled, risk_profile_id, risk_profile_version, risk_profile_digest,
                    equity_peak, day_key, day_start_equity, reconciliation_clean,
                    reconciliation_reason, external_quarantined, updated_ns
                ) VALUES (?, ?, ?, ?, ?, ?, NULL, NULL, NULL, ?, ?, ?, 1, NULL, 0, ?)
                """,
                (
                    aid,
                    env,
                    cur,
                    cap_str,
                    cap_str,
                    int(enabled),
                    cap_str,
                    day_key,
                    cap_str,
                    ts,
                ),
            )
            db.execute(
                """
                INSERT INTO external_unassigned_ledger (
                    account_id, cash, realized_pnl, gross_realized_pnl, fees_paid,
                    net_adjustments, events_json, updated_ns
                ) VALUES (?, '0', '0', '0', '0', '0', '[]', ?)
                """,
                (aid, ts),
            )
            return self._load_entity_ledger_tx(db, aid)

    def register_sub_account(
        self,
        account_id: str,
        sub_account_id: str,
        *,
        allocated_capital: Decimal | int | str = ZERO,
        strategy_version_ref: str | None = None,
        execution_enabled: bool = False,
        now_ns: int | None = None,
    ) -> EntityLedger:
        aid = validate_account_alias(account_id)
        sid = validate_account_alias(sub_account_id, field="sub_account_id")
        alloc = exact_decimal(
            allocated_capital, field="allocated_capital", allow_negative=False
        )
        sref = (
            None
            if strategy_version_ref is None
            else validate_strategy_ref(strategy_version_ref)
        )
        enabled = exact_bool(execution_enabled, field="execution_enabled")
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        day_key = _utc_day_key(ts)

        with self._immediate_tx() as db:
            ledger = self._load_entity_ledger_tx(db, aid)
            if ledger.environment == "live" and enabled:
                self._require_valid_live_grant_tx(db, aid, ts)
            ledger.register_sub_account(
                sid,
                alloc,
                strategy_version_ref=sref,
                execution_enabled=enabled,
            )
            alloc_str = fmt(alloc) or "0"
            db.execute(
                """
                INSERT INTO virtual_sub_accounts (
                    account_id, sub_account_id, strategy_version_ref,
                    risk_profile_id, risk_profile_version, risk_profile_digest,
                    allocated_capital, available_cash, reserved_cash,
                    realized_pnl, gross_realized_pnl, fees_paid,
                    execution_enabled, equity_peak, day_key, day_start_equity, updated_ns
                ) VALUES (?, ?, ?, NULL, NULL, NULL, ?, ?, '0', '0', '0', '0', ?, ?, ?, ?, ?)
                """,
                (
                    aid,
                    sid,
                    sref,
                    alloc_str,
                    alloc_str,
                    int(enabled),
                    alloc_str,
                    day_key,
                    alloc_str,
                    ts,
                ),
            )
            db.execute(
                "UPDATE entity_accounts SET unallocated_cash = ?, updated_ns = ? WHERE account_id = ?",
                (fmt(ledger.unallocated_cash) or "0", ts, aid),
            )
            return self._load_entity_ledger_tx(db, aid)

    def allocate_fixed(
        self,
        account_id: str,
        allocations: Mapping[str, Decimal | int | str],
        *,
        merge: bool = False,
        now_ns: int | None = None,
    ) -> EntityLedger:
        aid = validate_account_alias(account_id)
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        with self._immediate_tx() as db:
            ledger = self._load_entity_ledger_tx(db, aid)
            old_allocs = {
                sid: sub.allocated_capital for sid, sub in ledger.sub_accounts.items()
            }
            ledger.allocate_fixed(allocations, merge=merge)
            self._validate_bound_profiles_after_reallocation_tx(db, aid, ledger)
            self._persist_reallocated_subaccounts_tx(db, aid, ledger, old_allocs, ts)
            return self._load_entity_ledger_tx(db, aid)

    def allocate_ratios(
        self,
        account_id: str,
        ratios: Mapping[str, Decimal | int | str],
        *,
        quantum: Decimal | int | str = Decimal("0.01"),
        merge: bool = False,
        now_ns: int | None = None,
    ) -> EntityLedger:
        aid = validate_account_alias(account_id)
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        with self._immediate_tx() as db:
            ledger = self._load_entity_ledger_tx(db, aid)
            old_allocs = {
                sid: sub.allocated_capital for sid, sub in ledger.sub_accounts.items()
            }
            ledger.allocate_ratios(ratios, quantum=quantum, merge=merge)
            self._validate_bound_profiles_after_reallocation_tx(db, aid, ledger)
            self._persist_reallocated_subaccounts_tx(db, aid, ledger, old_allocs, ts)
            return self._load_entity_ledger_tx(db, aid)

    def transfer_allocation(
        self,
        account_id: str,
        source_sub_account_id: str,
        target_sub_account_id: str,
        amount: Decimal | int | str,
        *,
        now_ns: int | None = None,
    ) -> EntityLedger:
        aid = validate_account_alias(account_id)
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        with self._immediate_tx() as db:
            ledger = self._load_entity_ledger_tx(db, aid)
            old_allocs = {
                sid: sub.allocated_capital for sid, sub in ledger.sub_accounts.items()
            }
            ledger.transfer_allocation(
                source_sub_account_id, target_sub_account_id, amount
            )
            self._validate_bound_profiles_after_reallocation_tx(db, aid, ledger)
            self._persist_reallocated_subaccounts_tx(db, aid, ledger, old_allocs, ts)
            return self._load_entity_ledger_tx(db, aid)

    def _validate_bound_profiles_after_reallocation_tx(
        self, db: sqlite3.Connection, account_id: str, ledger: EntityLedger
    ) -> None:
        parent = self._get_bound_entity_profile_tx(db, account_id)
        for sid, sub in ledger.sub_accounts.items():
            child = self._get_bound_sub_profile_tx(db, account_id, sid)
            if child is not None and parent is not None:
                violations = validate_parent_child_dominance(
                    parent=parent,
                    child=child,
                    entity_verified_capital=ledger.verified_capital,
                    child_allocated_capital=sub.allocated_capital,
                )
                if violations:
                    raise DominanceViolationError(violations)

    def _persist_reallocated_subaccounts_tx(
        self,
        db: sqlite3.Connection,
        account_id: str,
        ledger: EntityLedger,
        old_allocs: Mapping[str, Decimal],
        ts: int,
    ) -> None:
        day_key = _utc_day_key(ts)
        with localcontext(LEDGER_CONTEXT):
            for sid, sub in ledger.sub_accounts.items():
                alloc_str = fmt(sub.allocated_capital) or "0"
                avail_str = fmt(sub.available_cash) or "0"
                if sid not in old_allocs:
                    db.execute(
                        """
                        INSERT INTO virtual_sub_accounts (
                            account_id, sub_account_id, strategy_version_ref,
                            risk_profile_id, risk_profile_version, risk_profile_digest,
                            allocated_capital, available_cash, reserved_cash,
                            realized_pnl, gross_realized_pnl, fees_paid,
                            execution_enabled, equity_peak, day_key, day_start_equity, updated_ns
                        ) VALUES (?, ?, ?, NULL, NULL, NULL, ?, ?, '0', '0', '0', '0', 0, ?, ?, ?, ?)
                        """,
                        (
                            account_id,
                            sid,
                            sub.strategy_version_ref,
                            alloc_str,
                            avail_str,
                            alloc_str,
                            day_key,
                            alloc_str,
                            ts,
                        ),
                    )
                else:
                    delta = sub.allocated_capital - old_allocs[sid]
                    row = db.execute(
                        """
                        SELECT equity_peak, day_start_equity
                          FROM virtual_sub_accounts
                         WHERE account_id = ? AND sub_account_id = ?
                        """,
                        (account_id, sid),
                    ).fetchone()
                    old_peak = exact_decimal(row["equity_peak"], field="equity_peak")
                    old_day_start = exact_decimal(
                        row["day_start_equity"], field="day_start_equity"
                    )
                    cur_eq = (
                        sub.equity
                        if sub.equity is not None
                        else sub.cash_plus_cost_basis
                    )
                    new_peak = max(cur_eq, max(ZERO, old_peak + delta))
                    new_day_start = max(ZERO, old_day_start + delta)
                    db.execute(
                        """
                        UPDATE virtual_sub_accounts
                           SET allocated_capital = ?,
                               available_cash = ?,
                               equity_peak = ?,
                               day_start_equity = ?,
                               updated_ns = ?
                         WHERE account_id = ? AND sub_account_id = ?
                        """,
                        (
                            alloc_str,
                            avail_str,
                            fmt(new_peak) or "0",
                            fmt(new_day_start) or "0",
                            ts,
                            account_id,
                            sid,
                        ),
                    )
            db.execute(
                "UPDATE entity_accounts SET unallocated_cash = ?, updated_ns = ? WHERE account_id = ?",
                (fmt(ledger.unallocated_cash) or "0", ts, account_id),
            )

    def register_risk_profile(
        self, profile: RiskProfile, *, now_ns: int | None = None
    ) -> RiskProfile:
        _require_profile(profile)
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        payload_json = _canonical_json(profile.to_dict())
        with self._immediate_tx() as db:
            row = db.execute(
                """
                SELECT digest FROM risk_profiles
                 WHERE risk_profile_id = ? AND version = ?
                """,
                (profile.risk_profile_id, profile.version),
            ).fetchone()
            if row is not None:
                if row["digest"] != profile.digest:
                    raise RiskError(
                        "immutable_risk_profile_conflict",
                        f"{profile.ref} already registered with different digest",
                    )
                return profile
            db.execute(
                """
                INSERT INTO risk_profiles (
                    risk_profile_id, version, digest, payload_json, created_ns
                ) VALUES (?, ?, ?, ?, ?)
                """,
                (
                    profile.risk_profile_id,
                    profile.version,
                    profile.digest,
                    payload_json,
                    ts,
                ),
            )
            return profile

    def preview_entity_risk_profile(
        self,
        account_id: str,
        profile: RiskProfile,
        *,
        mark_prices: Mapping[str, Decimal | int | str] | None = None,
    ) -> ProfilePreviewResult:
        _require_profile(profile)
        aid = validate_account_alias(account_id)
        with self._immediate_tx() as db:
            ledger = self._load_entity_ledger_tx(db, aid)
            if mark_prices is not None:
                ledger.mark_to_market(mark_prices)
            dom = list(
                validate_parent_profile_against_capital(
                    profile, ledger.verified_capital
                )
            )
            for sid, sub in sorted(ledger.sub_accounts.items()):
                child = self._get_bound_sub_profile_tx(db, aid, sid)
                if child is not None:
                    child_violations = validate_parent_child_dominance(
                        parent=profile,
                        child=child,
                        entity_verified_capital=ledger.verified_capital,
                        child_allocated_capital=sub.allocated_capital,
                    )
                    dom.extend(f"{sid}:{v}" for v in child_violations)
            breaches = self._preview_entity_state_breaches_tx(db, aid, ledger, profile)
            return ProfilePreviewResult(
                valid=not dom and not breaches,
                profile_id=profile.risk_profile_id,
                version=profile.version,
                digest=profile.digest,
                dominance_violations=tuple(dom),
                current_state_breaches=breaches,
            )

    def preview_subaccount_risk_profile(
        self,
        account_id: str,
        sub_account_id: str,
        profile: RiskProfile,
        *,
        mark_prices: Mapping[str, Decimal | int | str] | None = None,
    ) -> ProfilePreviewResult:
        _require_profile(profile)
        aid = validate_account_alias(account_id)
        sid = validate_account_alias(sub_account_id, field="sub_account_id")
        with self._immediate_tx() as db:
            ledger = self._load_entity_ledger_tx(db, aid)
            if sid not in ledger.sub_accounts:
                raise LedgerError("unknown_sub_account", sid)
            if mark_prices is not None:
                ledger.mark_to_market(mark_prices)
            parent = self._get_bound_entity_profile_tx(db, aid)
            if parent is None:
                return ProfilePreviewResult(
                    valid=False,
                    profile_id=profile.risk_profile_id,
                    version=profile.version,
                    digest=profile.digest,
                    dominance_violations=("missing_parent_risk_profile",),
                    current_state_breaches=(),
                )
            sub = ledger.sub_accounts[sid]
            dom = validate_parent_child_dominance(
                parent=parent,
                child=profile,
                entity_verified_capital=ledger.verified_capital,
                child_allocated_capital=sub.allocated_capital,
            )
            breaches = self._preview_sub_state_breaches_tx(
                db, aid, sid, ledger, profile
            )
            return ProfilePreviewResult(
                valid=not dom and not breaches,
                profile_id=profile.risk_profile_id,
                version=profile.version,
                digest=profile.digest,
                dominance_violations=dom,
                current_state_breaches=breaches,
            )

    def bind_entity_risk_profile(
        self,
        account_id: str,
        profile: RiskProfile,
        *,
        now_ns: int | None = None,
    ) -> RiskProfile:
        _require_profile(profile)
        aid = validate_account_alias(account_id)
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        self.register_risk_profile(profile, now_ns=ts)
        with self._immediate_tx() as db:
            ledger = self._load_entity_ledger_tx(db, aid)
            cap_violations = validate_parent_profile_against_capital(
                profile, ledger.verified_capital
            )
            if cap_violations:
                raise DominanceViolationError(cap_violations)
            for sid, sub in sorted(ledger.sub_accounts.items()):
                child = self._get_bound_sub_profile_tx(db, aid, sid)
                if child is not None:
                    violations = validate_parent_child_dominance(
                        parent=profile,
                        child=child,
                        entity_verified_capital=ledger.verified_capital,
                        child_allocated_capital=sub.allocated_capital,
                    )
                    if violations:
                        raise DominanceViolationError(violations)
            breaches = self._preview_entity_state_breaches_tx(db, aid, ledger, profile)
            if breaches:
                raise RiskError("risk_profile_state_breach", ",".join(breaches))
            db.execute(
                """
                UPDATE entity_accounts
                   SET risk_profile_id = ?,
                       risk_profile_version = ?,
                       risk_profile_digest = ?,
                       updated_ns = ?
                 WHERE account_id = ?
                """,
                (
                    profile.risk_profile_id,
                    profile.version,
                    profile.digest,
                    ts,
                    aid,
                ),
            )
            grant = self._live_grants.get(aid)
            if grant is not None and grant.parent_profile_digest != profile.digest:
                self._live_grants.pop(aid, None)
            prior_grant = db.execute(
                """
                SELECT operator, parent_profile_digest, issued_ns, expires_ns,
                       persistent, account_subject
                  FROM entity_live_grants
                 WHERE account_id = ? AND revoked = 0 AND parent_profile_digest != ?
                """,
                (aid, profile.digest),
            ).fetchone()
            if prior_grant is not None:
                db.execute(
                    """
                    UPDATE entity_live_grants
                       SET revoked = 1, updated_ns = ?
                     WHERE account_id = ? AND revoked = 0 AND parent_profile_digest != ?
                    """,
                    (ts, aid, profile.digest),
                )
                self._record_live_grant_audit_tx(
                    db,
                    action="revoke_profile_changed",
                    account_id=aid,
                    environment=ledger.environment,
                    operator=str(prior_grant["operator"]),
                    parent_profile_digest=str(prior_grant["parent_profile_digest"]),
                    account_subject=(
                        None
                        if prior_grant["account_subject"] is None
                        else str(prior_grant["account_subject"])
                    ),
                    persistent=bool(prior_grant["persistent"]),
                    issued_ns=int(prior_grant["issued_ns"]),
                    expires_ns=(
                        None
                        if bool(prior_grant["persistent"])
                        else int(prior_grant["expires_ns"])
                    ),
                    reason="parent_profile_digest_changed",
                    event_ns=ts,
                )
            if (
                grant is not None and grant.parent_profile_digest != profile.digest
            ) or prior_grant is not None:
                db.execute(
                    "UPDATE entity_accounts SET execution_enabled = 0, updated_ns = ? WHERE account_id = ? AND environment = 'live'",
                    (ts, aid),
                )
                db.execute(
                    """
                    UPDATE virtual_sub_accounts
                       SET execution_enabled = 0, updated_ns = ?
                     WHERE account_id = ?
                       AND account_id IN (
                           SELECT account_id FROM entity_accounts WHERE environment = 'live'
                       )
                    """,
                    (ts, aid),
                )
            return profile

    def bind_subaccount_risk_profile(
        self,
        account_id: str,
        sub_account_id: str,
        profile: RiskProfile,
        *,
        now_ns: int | None = None,
    ) -> RiskProfile:
        _require_profile(profile)
        aid = validate_account_alias(account_id)
        sid = validate_account_alias(sub_account_id, field="sub_account_id")
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        self.register_risk_profile(profile, now_ns=ts)
        with self._immediate_tx() as db:
            ledger = self._load_entity_ledger_tx(db, aid)
            if sid not in ledger.sub_accounts:
                raise LedgerError("unknown_sub_account", sid)
            parent = self._get_bound_entity_profile_tx(db, aid)
            if parent is None:
                raise RiskError(
                    "missing_parent_risk_profile",
                    f"{aid}: bind entity risk profile before child {sid}",
                )
            sub = ledger.sub_accounts[sid]
            violations = validate_parent_child_dominance(
                parent=parent,
                child=profile,
                entity_verified_capital=ledger.verified_capital,
                child_allocated_capital=sub.allocated_capital,
            )
            if violations:
                raise DominanceViolationError(violations)
            breaches = self._preview_sub_state_breaches_tx(
                db, aid, sid, ledger, profile
            )
            if breaches:
                raise RiskError("risk_profile_state_breach", ",".join(breaches))
            db.execute(
                """
                UPDATE virtual_sub_accounts
                   SET risk_profile_id = ?,
                       risk_profile_version = ?,
                       risk_profile_digest = ?,
                       updated_ns = ?
                 WHERE account_id = ? AND sub_account_id = ?
                """,
                (
                    profile.risk_profile_id,
                    profile.version,
                    profile.digest,
                    ts,
                    aid,
                    sid,
                ),
            )
            return profile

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
        aid = validate_account_alias(account_id)
        op = validate_ref(operator, field="operator")
        issued = exact_int(issued_ns, field="issued_ns", min_value=1)
        is_persistent = exact_bool(persistent, field="persistent")
        ttl: int | None
        if is_persistent:
            if ttl_ns is not None and (
                isinstance(ttl_ns, bool) or not isinstance(ttl_ns, int)
            ):
                raise RiskError("invalid_ttl_ns", "ttl_ns must be int or None")
            ttl = None
        else:
            if ttl_ns is None:
                raise RiskError(
                    "invalid_ttl_ns", "ttl_ns is required for temporary live grant"
                )
            ttl = exact_int(
                ttl_ns, field="ttl_ns", min_value=1, max_value=MAX_LIVE_AUTH_TTL_NS
            )
        now = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )

        with self._immediate_tx() as db:
            row = db.execute(
                """
                SELECT environment, risk_profile_digest
                  FROM entity_accounts
                 WHERE account_id = ?
                """,
                (aid,),
            ).fetchone()
            if row is None:
                raise LedgerError("unknown_entity_account", aid)
            if row["environment"] != "live":
                raise RiskError(
                    "live_environment_required",
                    f"{aid} environment is {row['environment']}",
                )
            if not row["risk_profile_digest"]:
                raise RiskError("missing_parent_risk_profile", aid)
            parent_digest = str(row["risk_profile_digest"])
            current_subject = self._bound_account_subject_tx(db, aid)

            existing = db.execute(
                """
                SELECT operator, parent_profile_digest, issued_ns, armed_ns,
                       expires_ns, persistent, account_subject, revoked
                  FROM entity_live_grants
                 WHERE account_id = ?
                """,
                (aid,),
            ).fetchone()
            if (
                is_persistent
                and existing is not None
                and not bool(existing["revoked"])
                and bool(existing["persistent"])
                and str(existing["operator"]) == op
                and str(existing["parent_profile_digest"]) == parent_digest
                and (
                    None
                    if existing["account_subject"] is None
                    else str(existing["account_subject"])
                )
                == current_subject
            ):
                if issued != int(existing["issued_ns"]) and not (
                    0 <= now - issued <= MAX_LIVE_AUTH_ISSUANCE_SKEW_NS
                ):
                    raise RiskError("live_authorization_stale_issuance", aid)
                db.execute(
                    "UPDATE entity_live_grants SET updated_ns = ? WHERE account_id = ?",
                    (now, aid),
                )
                self._record_live_grant_audit_tx(
                    db,
                    action="authorize_persistent_idempotent",
                    account_id=aid,
                    environment="live",
                    operator=op,
                    parent_profile_digest=parent_digest,
                    account_subject=current_subject,
                    persistent=True,
                    issued_ns=int(existing["issued_ns"]),
                    expires_ns=None,
                    reason="idempotent_persistent_authorization",
                    event_ns=now,
                )
                grant = LiveExecutionGrant(
                    account_id=aid,
                    operator=op,
                    parent_profile_digest=parent_digest,
                    issued_ns=int(existing["issued_ns"]),
                    armed_ns=int(existing["armed_ns"]),
                    expires_ns=None,
                    monotonic_deadline_ns=None,
                    persistent=True,
                    account_subject=current_subject,
                )
                self._live_grants[aid] = grant
                return grant

            if not (0 <= now - issued <= MAX_LIVE_AUTH_ISSUANCE_SKEW_NS):
                raise RiskError("live_authorization_stale_issuance", aid)

            if is_persistent:
                grant = LiveExecutionGrant(
                    account_id=aid,
                    operator=op,
                    parent_profile_digest=parent_digest,
                    issued_ns=issued,
                    armed_ns=now,
                    expires_ns=None,
                    monotonic_deadline_ns=None,
                    persistent=True,
                    account_subject=current_subject,
                )
                db_expires = 0
                audit_action = "authorize_persistent"
                audit_reason = "persistent_authorization_enabled"
            else:
                assert ttl is not None
                expires = issued + ttl
                remaining = expires - now
                if remaining <= 0:
                    raise RiskError("live_authorization_expired", aid)
                grant = LiveExecutionGrant(
                    account_id=aid,
                    operator=op,
                    parent_profile_digest=parent_digest,
                    issued_ns=issued,
                    armed_ns=now,
                    expires_ns=expires,
                    monotonic_deadline_ns=time.monotonic_ns() + remaining,
                    persistent=False,
                    account_subject=current_subject,
                )
                db_expires = expires
                audit_action = "authorize_temporary"
                audit_reason = "temporary_authorization_enabled"

            db.execute(
                """
                INSERT INTO entity_live_grants (
                    account_id, operator, parent_profile_digest,
                    issued_ns, armed_ns, expires_ns, persistent,
                    account_subject, revoked, updated_ns
                ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, 0, ?)
                ON CONFLICT(account_id) DO UPDATE SET
                    operator = excluded.operator,
                    parent_profile_digest = excluded.parent_profile_digest,
                    issued_ns = excluded.issued_ns,
                    armed_ns = excluded.armed_ns,
                    expires_ns = excluded.expires_ns,
                    persistent = excluded.persistent,
                    account_subject = excluded.account_subject,
                    revoked = 0,
                    updated_ns = excluded.updated_ns
                """,
                (
                    aid,
                    grant.operator,
                    grant.parent_profile_digest,
                    grant.issued_ns,
                    grant.armed_ns,
                    db_expires,
                    int(grant.persistent),
                    grant.account_subject,
                    now,
                ),
            )
            self._record_live_grant_audit_tx(
                db,
                action=audit_action,
                account_id=aid,
                environment="live",
                operator=grant.operator,
                parent_profile_digest=grant.parent_profile_digest,
                account_subject=grant.account_subject,
                persistent=grant.persistent,
                issued_ns=grant.issued_ns,
                expires_ns=grant.expires_ns,
                reason=audit_reason,
                event_ns=now,
            )
            self._live_grants[aid] = grant
            return grant

    def revoke_live_execution(
        self,
        account_id: str,
        *,
        operator: str = "operator",
        reason: str = "operator_revoked",
        now_ns: int | None = None,
    ) -> None:
        aid = validate_account_alias(account_id)
        op = validate_ref(operator, field="operator")
        reason_text = str(reason) if reason else "operator_revoked"
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        with self._immediate_tx() as db:
            ent = db.execute(
                "SELECT environment, risk_profile_digest FROM entity_accounts WHERE account_id = ?",
                (aid,),
            ).fetchone()
            existing = db.execute(
                """
                SELECT operator, parent_profile_digest, issued_ns, expires_ns,
                       persistent, account_subject, revoked
                  FROM entity_live_grants
                 WHERE account_id = ?
                """,
                (aid,),
            ).fetchone()
            was_active = (aid in self._live_grants) or (
                existing is not None and not bool(existing["revoked"])
            )
            self._live_grants.pop(aid, None)
            db.execute(
                "UPDATE entity_live_grants SET revoked = 1, updated_ns = ? WHERE account_id = ?",
                (ts, aid),
            )
            db.execute(
                "UPDATE virtual_sub_accounts SET execution_enabled = 0, updated_ns = ? WHERE account_id = ?",
                (ts, aid),
            )
            db.execute(
                "UPDATE entity_accounts SET execution_enabled = 0, updated_ns = ? WHERE account_id = ?",
                (ts, aid),
            )
            env = str(ent["environment"]) if ent is not None else "live"
            subject = (
                (
                    None
                    if existing["account_subject"] is None
                    else str(existing["account_subject"])
                )
                if existing is not None
                else self._bound_account_subject_tx(db, aid)
            )
            self._record_live_grant_audit_tx(
                db,
                action="revoke" if was_active else "revoke_idempotent",
                account_id=aid,
                environment=env,
                operator=op,
                parent_profile_digest=(
                    str(existing["parent_profile_digest"])
                    if existing is not None
                    else (
                        None
                        if ent is None or ent["risk_profile_digest"] is None
                        else str(ent["risk_profile_digest"])
                    )
                ),
                account_subject=subject,
                persistent=bool(existing["persistent"])
                if existing is not None
                else False,
                issued_ns=(
                    int(existing["issued_ns"]) if existing is not None else None
                ),
                expires_ns=(
                    None
                    if existing is None or bool(existing["persistent"])
                    else int(existing["expires_ns"])
                ),
                reason=reason_text,
                event_ns=ts,
            )

    def set_entity_execution_enabled(
        self, account_id: str, enabled: bool, *, now_ns: int | None = None
    ) -> None:
        aid = validate_account_alias(account_id)
        flag = exact_bool(enabled, field="enabled")
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        with self._immediate_tx() as db:
            row = db.execute(
                "SELECT environment FROM entity_accounts WHERE account_id = ?",
                (aid,),
            ).fetchone()
            if row is None:
                raise LedgerError("unknown_entity_account", aid)
            if flag and row["environment"] == "live":
                self._require_valid_live_grant_tx(db, aid, ts)
            db.execute(
                "UPDATE entity_accounts SET execution_enabled = ?, updated_ns = ? WHERE account_id = ?",
                (int(flag), ts, aid),
            )

    def set_subaccount_execution_enabled(
        self,
        account_id: str,
        sub_account_id: str,
        enabled: bool,
        *,
        now_ns: int | None = None,
    ) -> None:
        aid = validate_account_alias(account_id)
        sid = validate_account_alias(sub_account_id, field="sub_account_id")
        flag = exact_bool(enabled, field="enabled")
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        with self._immediate_tx() as db:
            ent = db.execute(
                "SELECT environment FROM entity_accounts WHERE account_id = ?",
                (aid,),
            ).fetchone()
            if ent is None:
                raise LedgerError("unknown_entity_account", aid)
            sub = db.execute(
                "SELECT 1 FROM virtual_sub_accounts WHERE account_id = ? AND sub_account_id = ?",
                (aid, sid),
            ).fetchone()
            if sub is None:
                raise LedgerError("unknown_sub_account", sid)
            if flag and ent["environment"] == "live":
                self._require_valid_live_grant_tx(db, aid, ts)
            db.execute(
                """
                UPDATE virtual_sub_accounts
                   SET execution_enabled = ?, updated_ns = ?
                 WHERE account_id = ? AND sub_account_id = ?
                """,
                (int(flag), ts, aid, sid),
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
        """Persist a 3-tier stop_new_orders fence without cancelling or liquidating."""
        aid, sid = self._normalize_fence_target(scope, account_id, sub_account_id)
        op = validate_ref(operator, field="operator")
        why = validate_ref(reason, field="reason")
        close_only = exact_bool(allow_close_only, field="allow_close_only")
        ts = (
            time.time_ns()
            if triggered_at_ns is None
            else exact_int(triggered_at_ns, field="triggered_at_ns", min_value=1)
        )

        with self._immediate_tx() as db:
            self._verify_fence_target_exists_tx(db, scope, aid, sid)
            db.execute(
                """
                INSERT INTO stop_new_orders_fences (
                    scope, account_id, sub_account_id, active, allow_close_only,
                    operator, reason, triggered_at_ns, cleared_at_ns, cleared_by
                ) VALUES (?, ?, ?, 1, ?, ?, ?, ?, NULL, NULL)
                ON CONFLICT(scope, account_id, sub_account_id) DO UPDATE SET
                    active = 1,
                    allow_close_only = excluded.allow_close_only,
                    operator = excluded.operator,
                    reason = excluded.reason,
                    triggered_at_ns = excluded.triggered_at_ns,
                    cleared_at_ns = NULL,
                    cleared_by = NULL
                """,
                (scope, aid, sid, int(close_only), op, why, ts),
            )
            db.execute(
                """
                INSERT INTO fence_history (
                    action, scope, account_id, sub_account_id, allow_close_only,
                    operator, reason, event_ns
                ) VALUES ('trigger', ?, ?, ?, ?, ?, ?, ?)
                """,
                (scope, aid, sid, int(close_only), op, why, ts),
            )
            fence = StopFenceRecord(
                scope=scope,
                account_id=aid,
                sub_account_id=sid,
                active=True,
                allow_close_only=close_only,
                operator=op,
                reason=why,
                triggered_at_ns=ts,
            )
            open_orders = self._query_active_reservations_for_fence_tx(
                db, scope, aid, sid
            )
            open_positions = self._query_open_positions_for_fence_tx(
                db, scope, aid, sid
            )
            return StopFenceSnapshot(
                fence=fence,
                open_orders=open_orders,
                open_positions=open_positions,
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
        aid, sid = self._normalize_fence_target(scope, account_id, sub_account_id)
        op = validate_ref(operator, field="operator")
        why = validate_ref(reason, field="reason")
        ts = (
            time.time_ns()
            if cleared_at_ns is None
            else exact_int(cleared_at_ns, field="cleared_at_ns", min_value=1)
        )
        with self._immediate_tx() as db:
            self._verify_fence_target_exists_tx(db, scope, aid, sid)
            db.execute(
                """
                UPDATE stop_new_orders_fences
                   SET active = 0, cleared_at_ns = ?, cleared_by = ?
                 WHERE scope = ? AND account_id = ? AND sub_account_id = ?
                """,
                (ts, op, scope, aid, sid),
            )
            db.execute(
                """
                INSERT INTO fence_history (
                    action, scope, account_id, sub_account_id, allow_close_only,
                    operator, reason, event_ns
                ) VALUES ('clear', ?, ?, ?, 0, ?, ?, ?)
                """,
                (scope, aid, sid, op, why, ts),
            )

    def active_fences(
        self,
        *,
        account_id: str | None = None,
        sub_account_id: str | None = None,
    ) -> tuple[StopFenceRecord, ...]:
        with self._immediate_tx() as db:
            rows = db.execute(
                """
                SELECT scope, account_id, sub_account_id, active, allow_close_only,
                       operator, reason, triggered_at_ns, cleared_at_ns, cleared_by
                  FROM stop_new_orders_fences
                 WHERE active = 1
                 ORDER BY CASE scope
                     WHEN 'global' THEN 0
                     WHEN 'entity' THEN 1
                     ELSE 2
                 END, account_id, sub_account_id
                """
            ).fetchall()
            records = [self._row_to_fence(r) for r in rows]
            if account_id is None:
                return tuple(records)
            aid = validate_account_alias(account_id)
            sid = (
                None
                if sub_account_id is None
                else validate_account_alias(sub_account_id, field="sub_account_id")
            )
            filtered: list[StopFenceRecord] = []
            for f in records:
                if f.scope == "global":
                    filtered.append(f)
                elif f.scope == "entity" and f.account_id == aid:
                    filtered.append(f)
                elif (
                    f.scope == "sub_account"
                    and f.account_id == aid
                    and (sid is None or f.sub_account_id == sid)
                ):
                    filtered.append(f)
            return tuple(filtered)

    @staticmethod
    def _record_mark_tx(
        db: sqlite3.Connection,
        account_id: str,
        symbol: str,
        price: Decimal,
        observed_ns: int,
    ) -> bool:
        """Keep the price paired with its own observation, even on late delivery."""
        return (
            db.execute(
                """
            INSERT INTO instrument_marks (
                account_id, instrument_symbol, mark_price, observed_ns
            ) VALUES (?, ?, ?, ?)
            ON CONFLICT(account_id, instrument_symbol) DO UPDATE SET
                mark_price = excluded.mark_price,
                observed_ns = excluded.observed_ns
            WHERE excluded.observed_ns > instrument_marks.observed_ns
            """,
                (account_id, symbol, fmt(price), observed_ns),
            ).rowcount
            == 1
        )

    def update_marks(
        self,
        account_id: str,
        mark_prices: Mapping[str, Decimal | int | str],
        *,
        observed_ns: int,
    ) -> EntityLedger:
        aid = validate_account_alias(account_id)
        obs = exact_int(observed_ns, field="observed_ns", min_value=1)
        mark_map = require_mapping(mark_prices, field="mark_prices")
        parsed: dict[str, Decimal] = {}
        for raw_sym, raw_px in mark_map.items():
            sym = validate_symbol(raw_sym)
            parsed[sym] = exact_decimal(
                raw_px,
                field=f"mark_prices[{sym}]",
                allow_negative=False,
                allow_zero=False,
            )

        with self._immediate_tx() as db:
            self._require_entity_row_tx(db, aid)
            changed = False
            for sym, px in parsed.items():
                changed |= self._record_mark_tx(db, aid, sym, px, obs)
            ledger = self._load_entity_ledger_tx(db, aid)
            if changed:
                self._refresh_equity_peaks_and_day_tx(db, aid, ledger, obs)
            return ledger

    def evaluate_and_reserve(self, request: PreOrderRequest) -> PreOrderDecision:
        """Atomically evaluate Parent + Child risk and persist reservation before send."""
        _require_request(request)

        tid = validate_ref(request.tracking_id, field="tracking_id")
        aid = validate_account_alias(request.account_id)
        sid = validate_account_alias(request.sub_account_id, field="sub_account_id")
        sym = validate_symbol(request.symbol)
        if not isinstance(request.side, str) or request.side not in ORDER_SIDES:
            raise RiskError("invalid_order_side", str(request.side))
        side = request.side
        qty = exact_int(
            request.quantity, field="quantity", min_value=1, max_value=2**63 - 1
        )
        limit_px = exact_decimal(
            request.limit_price,
            field="limit_price",
            allow_negative=False,
            allow_zero=False,
        )
        mult = exact_decimal(
            request.multiplier,
            field="multiplier",
            allow_negative=False,
            allow_zero=False,
        )
        est_fee = exact_decimal(
            request.estimated_fee, field="estimated_fee", allow_negative=False
        )
        quote_ns = exact_int(request.quote_ts_ns, field="quote_ts_ns", min_value=1)
        signal_ns = exact_int(request.signal_ts_ns, field="signal_ts_ns", min_value=1)
        now = (
            time.time_ns()
            if request.now_ns is None
            else exact_int(request.now_ns, field="now_ns", min_value=1)
        )
        extra_marks: dict[str, Decimal] = {}
        if request.mark_prices is not None:
            req_marks = require_mapping(request.mark_prices, field="mark_prices")
            for k, v in req_marks.items():
                extra_marks[validate_symbol(k)] = exact_decimal(
                    v,
                    field=f"mark_prices[{k}]",
                    allow_negative=False,
                    allow_zero=False,
                )

        with self._immediate_tx() as db, localcontext(LEDGER_CONTEXT):
            order_notional = notional(Decimal(qty), limit_px, mult)
            required_cash = order_notional + est_fee if side == "buy" else ZERO
            day_key = _utc_day_key(now)

            ent_row = db.execute(
                "SELECT * FROM entity_accounts WHERE account_id = ?", (aid,)
            ).fetchone()
            if ent_row is None:
                raise LedgerError("unknown_entity_account", aid)
            environment = str(ent_row["environment"])

            sub_row = db.execute(
                """
                SELECT * FROM virtual_sub_accounts
                 WHERE account_id = ? AND sub_account_id = ?
                """,
                (aid, sid),
            ).fetchone()
            if sub_row is None:
                raise LedgerError("unknown_sub_account", sid)

            dup = db.execute(
                "SELECT 1 FROM order_reservations WHERE tracking_id = ?", (tid,)
            ).fetchone()
            parent_prof = self._get_bound_entity_profile_tx(db, aid)
            child_prof = self._get_bound_sub_profile_tx(db, aid, sid)

            ledger = self._load_entity_ledger_tx(db, aid)
            sub = ledger.sub_accounts[sid]

            if (
                sym not in extra_marks
                and db.execute(
                    "SELECT 1 FROM instrument_marks WHERE account_id = ? AND instrument_symbol = ?",
                    (aid, sym),
                ).fetchone()
                is None
            ):
                # Remember the original order quote when no dedicated mark
                # exists. A late or future fill cannot refresh this clock.
                if quote_ns <= now:
                    ledger.mark_to_market({sym: limit_px}, observed_ns=quote_ns)

            active_res = self._load_active_reservations_tx(db, aid)
            sub_active_sell_qty = sum(
                r.remaining_quantity
                for r in active_res
                if r.sub_account_id == sid and r.symbol == sym and r.side == "sell"
            )
            current_held_qty = sub.position_quantity(sym)
            unreserved_held_qty = current_held_qty - Decimal(sub_active_sell_qty)
            is_risk_reducing_sell = (
                side == "sell" and Decimal(qty) <= unreserved_held_qty
            )

            inputs_snapshot: dict[str, object] = {
                "account_id": aid,
                "asset": request.asset,
                "day_key": day_key,
                "environment": environment,
                "estimated_fee": fmt(est_fee),
                "limit_price": fmt(limit_px),
                "multiplier": fmt(mult),
                "now_ns": now,
                "order_notional": fmt(order_notional),
                "quantity": qty,
                "quote_ts_ns": quote_ns,
                "side": side,
                "signal_ts_ns": signal_ns,
                "sub_account_id": sid,
                "symbol": sym,
            }

            def block(reason_code: str) -> PreOrderDecision:
                audit_id = self._insert_audit_tx(
                    db=db,
                    tracking_id=tid,
                    evaluated_at_ns=now,
                    account_id=aid,
                    environment=environment,
                    sub_account_id=sid,
                    symbol=sym,
                    side=side,
                    quantity=qty,
                    limit_price=limit_px,
                    order_notional=order_notional,
                    decision="blocked",
                    reason=reason_code,
                    parent_profile=parent_prof,
                    child_profile=child_prof,
                    inputs=inputs_snapshot,
                )
                return PreOrderDecision(
                    allowed=False,
                    reason=reason_code,
                    tracking_id=tid,
                    audit_id=audit_id,
                    parent_profile_version=(
                        None if parent_prof is None else parent_prof.version
                    ),
                    parent_profile_digest=(
                        None if parent_prof is None else parent_prof.digest
                    ),
                    child_profile_version=(
                        None if child_prof is None else child_prof.version
                    ),
                    child_profile_digest=(
                        None if child_prof is None else child_prof.digest
                    ),
                    reservation=None,
                )

            if dup is not None:
                return block("duplicate_tracking_id")

            # This reservation book settles by moving gross stock cash. Never let
            # an unverified first leg establish terms for the entire account.
            if (
                request.asset not in ("stock", "etf")
                or not cash_instrument(sym)
                or mult < ONE
            ):
                return block("unverified_instrument")

            # Reject conflicting asset identities before broker submission.
            held = [
                position.instrument
                for account in [
                    *ledger.sub_accounts.values(),
                    ledger.external_unassigned,
                ]
                if (position := account.positions.get(sym)) and position.quantity
            ]
            if any(item.asset != request.asset for item in held) or any(
                item.symbol == sym and item.asset != request.asset
                for item in active_res
            ):
                return block("instrument_asset_mismatch")
            if any(item.multiplier != mult for item in held) or any(
                item.symbol == sym and item.multiplier != mult for item in active_res
            ):
                return block("instrument_multiplier_mismatch")

            # 1. Three-tier stop_new_orders fences (global -> entity -> sub_account).
            for fence in self._matching_active_fences_tx(db, aid, sid):
                if not (fence.allow_close_only and is_risk_reducing_sell):
                    return block(f"stop_new_orders_{fence.scope}")

            # 2. Execution switches and Live ephemeral authorization.
            if not bool(ent_row["execution_enabled"]):
                return block("entity_execution_disabled")
            if not bool(sub_row["execution_enabled"]):
                return block("sub_account_execution_disabled")
            if environment == "live":
                live_err = self._check_live_grant_for_order_tx(db, aid, now, signal_ns)
                if live_err is not None:
                    return block(live_err)

            # 3. Reconciliation conflict & external_unassigned quarantine.
            if not bool(ent_row["reconciliation_clean"]):
                if ent_row["reconciliation_reason"] == "initial_funding_unverified":
                    return block("initial_funding_unverified")
                return block("entity_reconciliation_conflict")
            if bool(ent_row["external_quarantined"]):
                return block("external_unassigned_quarantine")

            # 4. Bound Parent & Child risk profiles, emergency switches, dominance.
            if parent_prof is None:
                return block("missing_parent_risk_profile")
            if child_prof is None:
                return block("missing_child_risk_profile")
            if parent_prof.emergency_disabled:
                return block("parent_emergency_disabled")
            if child_prof.emergency_disabled:
                return block("child_emergency_disabled")
            dom = validate_parent_child_dominance(
                parent=parent_prof,
                child=child_prof,
                entity_verified_capital=ledger.verified_capital,
                child_allocated_capital=sub.allocated_capital,
            )
            if dom:
                return block("parent_child_dominance_violation")

            # 5. Quote, signal, and open-position mark freshness.
            effective_quote_cap_ns = min(
                child_prof.max_quote_age_ns, parent_prof.max_quote_age_ns
            )
            effective_signal_cap_ns = min(
                child_prof.max_signal_age_ns, parent_prof.max_signal_age_ns
            )
            if quote_ns > now or now - quote_ns > effective_quote_cap_ns:
                return block("stale_or_invalid_quote")
            if signal_ns > now or now - signal_ns > effective_signal_cap_ns:
                return block("stale_or_invalid_signal")
            if extra_marks:
                for m_sym, m_px in extra_marks.items():
                    self._record_mark_tx(db, aid, m_sym, m_px, quote_ns)
                ledger = self._load_entity_ledger_tx(db, aid)
                sub = ledger.sub_accounts[sid]
            if not self._all_open_positions_freshly_marked_tx(
                db, aid, ledger, now, effective_quote_cap_ns
            ):
                return block("unknown_or_stale_position_mark")

            # 6. Refresh real realized + MTM equity peaks and daily start baselines.
            (
                child_eq,
                child_peak,
                child_day_start,
                parent_eq,
                parent_peak,
                parent_day_start,
            ) = self._refresh_and_read_equities_tx(db, aid, sid, ledger, now)
            inputs_snapshot["child_equity"] = fmt(child_eq)
            inputs_snapshot["child_equity_peak"] = fmt(child_peak)
            inputs_snapshot["parent_equity"] = fmt(parent_eq)
            inputs_snapshot["parent_equity_peak"] = fmt(parent_peak)

            # 7. Real-equity daily loss and drawdown circuit breakers (for opening/buys).
            if side == "buy":
                child_daily_loss = max(ZERO, child_day_start - child_eq)
                if self._loss_breached(child_daily_loss, child_prof.max_daily_loss):
                    return block("child_max_daily_loss_breached")

                parent_daily_loss = max(ZERO, parent_day_start - parent_eq)
                if self._loss_breached(parent_daily_loss, parent_prof.max_daily_loss):
                    return block("parent_max_daily_loss_breached")

                child_dd = max(ZERO, child_peak - child_eq)
                if (
                    child_peak > ZERO
                    and child_dd * BPS_DIVISOR
                    >= child_peak * child_prof.max_drawdown_bps
                ):
                    return block("child_max_drawdown_breached")

                parent_dd = max(ZERO, parent_peak - parent_eq)
                if (
                    parent_peak > ZERO
                    and parent_dd * BPS_DIVISOR
                    >= parent_peak * parent_prof.max_drawdown_bps
                ):
                    return block("parent_max_drawdown_breached")

            # 8. Single-order notional, cash sufficiency, and long-only sell inventory.
            if order_notional > child_prof.max_order_notional:
                return block("child_max_order_notional_exceeded")
            if order_notional > parent_prof.max_order_notional:
                return block("parent_max_order_notional_exceeded")

            if side == "buy":
                if sub.available_cash < required_cash:
                    return block("insufficient_available_cash")
            else:
                if not is_risk_reducing_sell:
                    return block("insufficient_unreserved_position")

            # 9. Daily order count across active + completed orders for today.
            child_daily_orders, child_daily_buy_notional = self._daily_usage_tx(
                db, aid, day_key, sub_account_id=sid
            )
            parent_daily_orders, parent_daily_buy_notional = self._daily_usage_tx(
                db, aid, day_key, sub_account_id=None
            )
            if child_daily_orders + 1 > child_prof.max_daily_orders:
                return block("child_max_daily_orders_exceeded")
            if parent_daily_orders + 1 > parent_prof.max_daily_orders:
                return block("parent_max_daily_orders_exceeded")

            # 10. Combined (positions + open orders + active reservations + candidate) exposure.
            if side == "buy":
                if (
                    child_daily_buy_notional + order_notional
                    > child_prof.max_daily_buy_notional
                ):
                    return block("child_max_daily_buy_notional_exceeded")
                if (
                    parent_daily_buy_notional + order_notional
                    > parent_prof.max_daily_buy_notional
                ):
                    return block("parent_max_daily_buy_notional_exceeded")

                child_sym_exp, child_gross_exp = self._subaccount_exposures(
                    sub, active_res, sym, limit_px
                )
                child_sym_cap = child_prof.effective_symbol_notional_cap(
                    sub.allocated_capital
                )
                if child_sym_exp + order_notional > child_sym_cap:
                    return block("child_max_symbol_exposure_exceeded")
                if child_gross_exp + order_notional > child_prof.max_gross_exposure:
                    return block("child_max_gross_exposure_exceeded")

                parent_sym_exp, parent_gross_exp = self._entity_exposures(
                    ledger, active_res, sym, limit_px
                )
                parent_sym_cap = parent_prof.effective_symbol_notional_cap(
                    ledger.verified_capital
                )
                if parent_sym_exp + order_notional > parent_sym_cap:
                    return block("parent_max_symbol_exposure_exceeded")
                if parent_gross_exp + order_notional > parent_prof.max_gross_exposure:
                    return block("parent_max_gross_exposure_exceeded")

            # 11. Persist cash lock, durable reservation, and audit entry BEFORE submission.
            if required_cash > ZERO:
                ledger.reserve_cash(sid, required_cash)
                db.execute(
                    """
                    UPDATE virtual_sub_accounts
                       SET available_cash = ?, reserved_cash = ?, updated_ns = ?
                     WHERE account_id = ? AND sub_account_id = ?
                    """,
                    (
                        fmt(sub.available_cash) or "0",
                        fmt(sub.reserved_cash) or "0",
                        now,
                        aid,
                        sid,
                    ),
                )

            reservation = OrderReservationRecord(
                tracking_id=tid,
                asset=request.asset,
                account_id=aid,
                sub_account_id=sid,
                symbol=sym,
                side=side,
                quantity=qty,
                filled_quantity=0,
                limit_price=limit_px,
                multiplier=mult,
                reserved_notional=order_notional,
                reserved_cash=required_cash,
                status="reserved",
                day_key=day_key,
                signal_ns=signal_ns,
                quote_ns=quote_ns,
                parent_profile_digest=parent_prof.digest,
                child_profile_digest=child_prof.digest,
                created_ns=now,
                updated_ns=now,
            )
            db.execute(
                """
                INSERT INTO order_reservations (
                    tracking_id, account_id, sub_account_id, instrument_symbol,
                    side, quantity, filled_quantity, limit_price, multiplier,
                    reserved_notional, reserved_cash, status, day_key,
                    signal_ns, quote_ns, parent_profile_digest, child_profile_digest,
                    created_ns, updated_ns, asset
                ) VALUES (?, ?, ?, ?, ?, ?, 0, ?, ?, ?, ?, 'reserved', ?, ?, ?, ?, ?, ?, ?, ?)
                """,
                (
                    reservation.tracking_id,
                    reservation.account_id,
                    reservation.sub_account_id,
                    reservation.symbol,
                    reservation.side,
                    reservation.quantity,
                    fmt(reservation.limit_price) or "0",
                    fmt(reservation.multiplier) or "1",
                    fmt(reservation.reserved_notional) or "0",
                    fmt(reservation.reserved_cash) or "0",
                    reservation.day_key,
                    reservation.signal_ns,
                    reservation.quote_ns,
                    reservation.parent_profile_digest,
                    reservation.child_profile_digest,
                    reservation.created_ns,
                    reservation.updated_ns,
                    reservation.asset,
                ),
            )
            # Only successful reservations may establish a first quote.
            db.execute(
                """INSERT OR IGNORE INTO instrument_marks
                   (account_id, instrument_symbol, mark_price, observed_ns)
                   VALUES (?, ?, ?, ?)""",
                (aid, sym, fmt(limit_px), quote_ns),
            )
            audit_id = self._insert_audit_tx(
                db=db,
                tracking_id=tid,
                evaluated_at_ns=now,
                account_id=aid,
                environment=environment,
                sub_account_id=sid,
                symbol=sym,
                side=side,
                quantity=qty,
                limit_price=limit_px,
                order_notional=order_notional,
                decision="allowed",
                reason="ok",
                parent_profile=parent_prof,
                child_profile=child_prof,
                inputs=inputs_snapshot,
            )
            return PreOrderDecision(
                allowed=True,
                reason="ok",
                tracking_id=tid,
                audit_id=audit_id,
                parent_profile_version=parent_prof.version,
                parent_profile_digest=parent_prof.digest,
                child_profile_version=child_prof.version,
                child_profile_digest=child_prof.digest,
                reservation=reservation,
            )

    def mark_order_submitted(
        self, tracking_id: str, *, now_ns: int | None = None
    ) -> OrderReservationRecord:
        tid = validate_ref(tracking_id, field="tracking_id")
        ts = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        with self._immediate_tx() as db:
            res = self._require_reservation_tx(db, tid)
            if res.status != "reserved":
                raise RiskError(
                    "invalid_reservation_transition",
                    f"{tid}: cannot mark {res.status} as submitted_open",
                )
            db.execute(
                "UPDATE order_reservations SET status = 'submitted_open', updated_ns = ? WHERE tracking_id = ?",
                (ts, tid),
            )
            return self._require_reservation_tx(db, tid)

    def settle_reservation_fill(
        self,
        tracking_id: str,
        *,
        fill_id: str,
        filled_quantity: int,
        fill_price: Decimal | int | str,
        fee: Decimal | int | str = ZERO,
        at_ms: int,
        now_ns: int | None = None,
    ) -> OrderReservationRecord:
        tid = validate_ref(tracking_id, field="tracking_id")
        fid = validate_ref(fill_id, field="fill_id")
        f_qty = exact_int(
            filled_quantity, field="filled_quantity", min_value=1, max_value=2**63 - 1
        )
        f_px = exact_decimal(
            fill_price, field="fill_price", allow_negative=False, allow_zero=False
        )
        fee_dec = exact_decimal(fee, field="fee", allow_negative=False)
        ts_ms = exact_int(at_ms, field="at_ms", min_value=1)
        now = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )

        with self._immediate_tx() as db, localcontext(LEDGER_CONTEXT):
            res = self._require_reservation_tx(db, tid)
            if res.status not in ACTIVE_RESERVATION_STATUSES:
                raise RiskError("inactive_reservation", f"{tid} status is {res.status}")
            rem_before = res.remaining_quantity
            if f_qty > rem_before:
                raise RiskError(
                    "overfill_rejected",
                    f"{tid}: fill {f_qty} exceeds remaining {rem_before}",
                )

            ledger = self._load_entity_ledger_tx(db, res.account_id)
            if res.side == "buy":
                if f_qty == rem_before:
                    slice_release = res.reserved_cash
                    rem_notional = ZERO
                else:
                    slice_release = (
                        res.reserved_cash * Decimal(f_qty) / Decimal(rem_before)
                    ).quantize(Decimal("1e-8"), rounding=ROUND_DOWN)
                    rem_notional = (
                        Decimal(rem_before - f_qty) * res.limit_price * res.multiplier
                    )
                    # A minimum commission can be charged entirely on the first
                    # partial fill. Release enough of this order's fee reserve
                    # without touching the limit notional of outstanding shares.
                    covered = min(
                        res.reserved_cash - rem_notional,
                        Decimal(f_qty) * f_px * res.multiplier + fee_dec,
                    )
                    slice_release = max(slice_release, covered)
                signed_qty = Decimal(f_qty)
            else:
                slice_release = ZERO
                rem_notional = (
                    ZERO
                    if f_qty == rem_before
                    else Decimal(rem_before - f_qty) * res.limit_price * res.multiplier
                )
                signed_qty = -Decimal(f_qty)

            ledger.apply_subaccount_fill(
                res.sub_account_id,
                fill_id=fid,
                at_ms=ts_ms,
                symbol=res.symbol,
                quantity=signed_qty,
                fill_price=f_px,
                fee=fee_dec,
                released_reservation_cash=slice_release,
                multiplier=res.multiplier,
                asset=res.asset,
            )

            new_filled = res.filled_quantity + f_qty
            new_reserved_cash = res.reserved_cash - slice_release
            new_status = "filled" if new_filled == res.quantity else "submitted_open"

            db.execute(
                """
                UPDATE order_reservations
                   SET filled_quantity = ?,
                       reserved_cash = ?,
                       reserved_notional = ?,
                       status = ?,
                       updated_ns = ?
                 WHERE tracking_id = ?
                """,
                (
                    new_filled,
                    fmt(new_reserved_cash) or "0",
                    fmt(rem_notional) or "0",
                    new_status,
                    now,
                    tid,
                ),
            )
            # A delayed fill is not a fresh quote. Never replace a quote from
            # the same millisecond; a broker fill only has millisecond precision.
            observed_ns = ts_ms * 1_000_000
            if observed_ns <= now:
                self._record_mark_tx(db, res.account_id, res.symbol, f_px, observed_ns)
            sub = ledger.sub_accounts[res.sub_account_id]
            self._persist_subaccount_state_and_lots_tx(db, res.account_id, sub, now)
            reloaded = self._load_entity_ledger_tx(db, res.account_id)
            self._refresh_equity_peaks_and_day_tx(db, res.account_id, reloaded, now)
            return self._require_reservation_tx(db, tid)

    def release_reservation(
        self,
        tracking_id: str,
        *,
        terminal_status: str = "cancelled",
        now_ns: int | None = None,
    ) -> OrderReservationRecord:
        tid = validate_ref(tracking_id, field="tracking_id")
        if terminal_status not in TERMINAL_RELEASE_STATUSES:
            raise RiskError("invalid_terminal_status", terminal_status)
        now = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )

        with self._immediate_tx() as db, localcontext(LEDGER_CONTEXT):
            res = self._require_reservation_tx(db, tid)
            if res.status not in ACTIVE_RESERVATION_STATUSES:
                raise RiskError("inactive_reservation", f"{tid} status is {res.status}")
            ledger = self._load_entity_ledger_tx(db, res.account_id)
            if res.filled_quantity:
                terminal_status = "cancelled"
            if res.reserved_cash > ZERO:
                ledger.release_reserved_cash(res.sub_account_id, res.reserved_cash)
                sub = ledger.sub_accounts[res.sub_account_id]
                db.execute(
                    """
                    UPDATE virtual_sub_accounts
                       SET available_cash = ?, reserved_cash = ?, updated_ns = ?
                     WHERE account_id = ? AND sub_account_id = ?
                    """,
                    (
                        fmt(sub.available_cash) or "0",
                        fmt(sub.reserved_cash) or "0",
                        now,
                        res.account_id,
                        res.sub_account_id,
                    ),
                )
            db.execute(
                """
                UPDATE order_reservations
                   SET reserved_cash = '0',
                       reserved_notional = '0',
                       status = ?,
                       updated_ns = ?
                 WHERE tracking_id = ?
                """,
                (terminal_status, now, tid),
            )
            self._load_entity_ledger_tx(db, res.account_id)
            return self._require_reservation_tx(db, tid)

    def record_external_manual_fill(
        self,
        account_id: str,
        *,
        fill_id: str,
        at_ms: int,
        symbol: str,
        quantity: Decimal | int | str,
        fill_price: Decimal | int | str,
        fee: Decimal | int | str = ZERO,
        multiplier: Decimal | int | str = ONE,
        quarantine: bool = True,
        now_ns: int | None = None,
    ) -> EntityLedger:
        aid = validate_account_alias(account_id)
        quar = exact_bool(quarantine, field="quarantine")
        now = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        with self._immediate_tx() as db:
            ledger = self._load_entity_ledger_tx(db, aid)
            ledger.record_external_fill(
                fill_id=fill_id,
                at_ms=at_ms,
                symbol=symbol,
                quantity=quantity,
                fill_price=fill_price,
                fee=fee,
                multiplier=multiplier,
            )
            self._persist_external_bucket_tx(db, aid, ledger, now)
            if quar:
                db.execute(
                    "UPDATE entity_accounts SET external_quarantined = 1, updated_ns = ? WHERE account_id = ?",
                    (now, aid),
                )
            return self._load_entity_ledger_tx(db, aid)

    def record_external_adjustment(
        self,
        account_id: str,
        *,
        event_id: str,
        at_ms: int,
        category: str,
        amount: Decimal | int | str,
        quarantine: bool = True,
        now_ns: int | None = None,
    ) -> EntityLedger:
        aid = validate_account_alias(account_id)
        quar = exact_bool(quarantine, field="quarantine")
        now = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        with self._immediate_tx() as db:
            ledger = self._load_entity_ledger_tx(db, aid)
            ledger.record_external_cash_adjustment(
                event_id=event_id,
                at_ms=at_ms,
                category=category,
                amount=amount,
            )
            self._persist_external_bucket_tx(db, aid, ledger, now)
            if quar:
                db.execute(
                    "UPDATE entity_accounts SET external_quarantined = 1, updated_ns = ? WHERE account_id = ?",
                    (now, aid),
                )
            return self._load_entity_ledger_tx(db, aid)

    def reconcile_entity(
        self,
        account_id: str,
        *,
        broker_cash: Decimal | int | str,
        broker_positions: Mapping[str, Decimal | int | str],
        broker_cost_basis: Decimal | int | str | None = None,
        now_ns: int | None = None,
    ) -> ReconciliationReport:
        aid = validate_account_alias(account_id)
        now = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        with self._immediate_tx() as db:
            ledger = self._load_entity_ledger_tx(db, aid)
            report = ledger.reconcile_broker_facts(
                broker_cash=broker_cash,
                broker_positions=broker_positions,
                broker_cost_basis=broker_cost_basis,
            )
            previous = self._require_entity_row_tx(db, aid)
            if (
                not previous["reconciliation_clean"]
                and previous["reconciliation_reason"] == "initial_funding_unverified"
            ):
                # A zero-capital placeholder cannot become reconciled without verified funding.
                reasons = (
                    report.reasons
                    if "initial_funding_unverified" in report.reasons
                    else (*report.reasons, "initial_funding_unverified")
                )
                return replace(report, is_clean=False, reasons=reasons)
            if (
                not previous["reconciliation_clean"]
                and db.execute(
                    "SELECT 1 FROM sqlite_schema WHERE name='coordinator_conflicts'"
                ).fetchone()
                and db.execute(
                    "SELECT 1 FROM coordinator_conflicts WHERE account_id=? AND reason=?",
                    (aid, previous["reconciliation_reason"]),
                ).fetchone()
            ):
                # Matching cash alone cannot resolve contradictory order evidence.
                return replace(
                    report,
                    is_clean=False,
                    reasons=(*report.reasons, previous["reconciliation_reason"]),
                )
            reason = None if report.is_clean else ",".join(report.reasons)
            db.execute(
                """
                UPDATE entity_accounts
                   SET reconciliation_clean = ?,
                       reconciliation_reason = ?,
                       updated_ns = ?
                 WHERE account_id = ?
                """,
                (int(report.is_clean), reason, now, aid),
            )
            if db.execute(
                "SELECT 1 FROM sqlite_schema WHERE name='entity_broker_snapshots'"
            ).fetchone():
                db.execute(
                    """
                    INSERT INTO entity_broker_snapshots (
                        account_id, funding_verified, broker_reconciled, updated_ns
                    ) VALUES (?, 1, ?, ?)
                    ON CONFLICT(account_id) DO UPDATE SET
                        broker_reconciled = excluded.broker_reconciled,
                        updated_ns = excluded.updated_ns
                    """,
                    (aid, int(report.is_clean), now),
                )
            return report

    def acknowledge_external_and_reconciliation(
        self,
        account_id: str,
        *,
        operator: str,
        now_ns: int | None = None,
    ) -> None:
        aid = validate_account_alias(account_id)
        validate_ref(operator, field="operator")
        now = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        with self._immediate_tx() as db:
            ent = self._require_entity_row_tx(db, aid)
            if (
                not ent["reconciliation_clean"]
                and ent["reconciliation_reason"] == "initial_funding_unverified"
            ):
                raise RiskError(
                    "initial_funding_unverified",
                    f"{aid}: unverified initial funding cannot be cleared via quarantine acknowledgement",
                )
            db.execute(
                """
                UPDATE entity_accounts
                   SET reconciliation_clean = 1,
                       reconciliation_reason = NULL,
                       external_quarantined = 0,
                       updated_ns = ?
                 WHERE account_id = ?
                """,
                (now, aid),
            )

    def load_entity_ledger(self, account_id: str) -> EntityLedger:
        aid = validate_account_alias(account_id)
        with self._immediate_tx() as db:
            return self._load_entity_ledger_tx(db, aid)

    def inspect_scope_state(
        self,
        account_id: str,
        sub_account_id: str | None = None,
        *,
        now_ns: int | None = None,
    ) -> ScopeExecutionSnapshot:
        aid = validate_account_alias(account_id)
        sid = (
            None
            if sub_account_id is None
            else validate_account_alias(sub_account_id, field="sub_account_id")
        )
        now = (
            time.time_ns()
            if now_ns is None
            else exact_int(now_ns, field="now_ns", min_value=1)
        )
        with self._immediate_tx() as db:
            ent_row = self._require_entity_row_tx(db, aid)
            ledger = self._load_entity_ledger_tx(db, aid)
            fences = self._matching_active_fences_tx(db, aid, sid)
            all_active_orders = self._load_active_reservations_tx(db, aid)
            live_ok = (
                ent_row["environment"] == "live"
                and self._check_live_grant_for_order_tx(db, aid, now, now) is None
            )
            active_grant = self._live_grants.get(aid) if live_ok else None
            live_persistent = bool(active_grant.persistent) if active_grant else False
            live_mode = (
                ("persistent" if live_persistent else "temporary")
                if active_grant is not None
                else "none"
            )
            live_expires = (
                None
                if active_grant is None or live_persistent
                else active_grant.expires_ns
            )

            if sid is None:
                total_avail = sum(
                    (s.available_cash for s in ledger.sub_accounts.values()),
                    ledger.unallocated_cash,
                )
                total_res = sum(
                    (s.reserved_cash for s in ledger.sub_accounts.values()), ZERO
                )
                merged_positions: dict[str, SubAccountPositionSnapshot] = {}
                for s in ledger.sub_accounts.values():
                    for sym, snap in s.positions.items():
                        merged_positions[f"{s.sub_account_id}:{sym}"] = snap
                return ScopeExecutionSnapshot(
                    account_id=aid,
                    environment=str(ent_row["environment"]),
                    entity_execution_enabled=bool(ent_row["execution_enabled"]),
                    live_authorized=live_ok,
                    reconciliation_clean=bool(ent_row["reconciliation_clean"]),
                    reconciliation_reason=ent_row["reconciliation_reason"],
                    has_external_unassigned=ledger.external_unassigned.has_activity,
                    sub_account_id=None,
                    sub_account_execution_enabled=None,
                    active_fences=fences,
                    open_orders=all_active_orders,
                    open_positions=merged_positions,
                    available_cash=total_avail,
                    reserved_cash=total_res,
                    equity=ledger.entity_equity,
                    equity_peak=exact_decimal(
                        ent_row["equity_peak"], field="equity_peak"
                    ),
                    live_grant_persistent=live_persistent,
                    live_grant_mode=live_mode,
                    live_grant_expires_ns=live_expires,
                )

            sub_row = db.execute(
                """
                SELECT execution_enabled, equity_peak
                  FROM virtual_sub_accounts
                 WHERE account_id = ? AND sub_account_id = ?
                """,
                (aid, sid),
            ).fetchone()
            if sub_row is None:
                raise LedgerError("unknown_sub_account", sid)
            sub = ledger.sub_accounts[sid]
            sub_orders = tuple(r for r in all_active_orders if r.sub_account_id == sid)
            return ScopeExecutionSnapshot(
                account_id=aid,
                environment=str(ent_row["environment"]),
                entity_execution_enabled=bool(ent_row["execution_enabled"]),
                live_authorized=live_ok,
                reconciliation_clean=bool(ent_row["reconciliation_clean"]),
                reconciliation_reason=ent_row["reconciliation_reason"],
                has_external_unassigned=ledger.external_unassigned.has_activity,
                sub_account_id=sid,
                sub_account_execution_enabled=bool(sub_row["execution_enabled"]),
                active_fences=fences,
                open_orders=sub_orders,
                open_positions=sub.positions,
                available_cash=sub.available_cash,
                reserved_cash=sub.reserved_cash,
                equity=sub.equity,
                equity_peak=exact_decimal(sub_row["equity_peak"], field="equity_peak"),
                live_grant_persistent=live_persistent,
                live_grant_mode=live_mode,
                live_grant_expires_ns=live_expires,
            )

    def list_live_grant_history(
        self, *, account_id: str | None = None
    ) -> tuple[dict[str, object], ...]:
        clauses: list[str] = []
        params: list[object] = []
        if account_id is not None:
            clauses.append("account_id = ?")
            params.append(validate_account_alias(account_id))
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._immediate_tx() as db:
            if not self._has_table_tx(db, "entity_live_grant_history"):
                return ()
            rows = db.execute(
                f"SELECT * FROM entity_live_grant_history {where} ORDER BY history_id ASC",
                params,
            ).fetchall()
            return tuple(
                {
                    "history_id": int(r["history_id"]),
                    "action": str(r["action"]),
                    "account_id": str(r["account_id"]),
                    "environment": str(r["environment"]),
                    "operator": str(r["operator"]),
                    "parent_profile_digest": r["parent_profile_digest"],
                    "account_subject": r["account_subject"],
                    "persistent": bool(r["persistent"]),
                    "issued_ns": None
                    if r["issued_ns"] is None
                    else int(r["issued_ns"]),
                    "expires_ns": (
                        None if r["expires_ns"] is None else int(r["expires_ns"])
                    ),
                    "reason": str(r["reason"]),
                    "event_ns": int(r["event_ns"]),
                }
                for r in rows
            )

    def list_audit_log(
        self,
        *,
        account_id: str | None = None,
        sub_account_id: str | None = None,
    ) -> tuple[RiskAuditRecord, ...]:
        clauses: list[str] = []
        params: list[object] = []
        if account_id is not None:
            clauses.append("account_id = ?")
            params.append(validate_account_alias(account_id))
        if sub_account_id is not None:
            clauses.append("sub_account_id = ?")
            params.append(
                validate_account_alias(sub_account_id, field="sub_account_id")
            )
        where = f"WHERE {' AND '.join(clauses)}" if clauses else ""
        with self._immediate_tx() as db:
            rows = db.execute(
                f"SELECT * FROM risk_audit_log {where} ORDER BY audit_id ASC",
                params,
            ).fetchall()
            return tuple(
                RiskAuditRecord(
                    audit_id=int(r["audit_id"]),
                    tracking_id=str(r["tracking_id"]),
                    evaluated_at_ns=int(r["evaluated_at_ns"]),
                    account_id=str(r["account_id"]),
                    environment=str(r["environment"]),
                    sub_account_id=str(r["sub_account_id"]),
                    symbol=str(r["instrument_symbol"]),
                    side=str(r["side"]),
                    quantity=int(r["quantity"]),
                    limit_price=exact_decimal(r["limit_price"]),
                    order_notional=exact_decimal(r["order_notional"]),
                    decision=str(r["decision"]),
                    reason=str(r["reason"]),
                    parent_profile_id=r["parent_profile_id"],
                    parent_profile_version=(
                        None
                        if r["parent_profile_version"] is None
                        else int(r["parent_profile_version"])
                    ),
                    parent_profile_digest=r["parent_profile_digest"],
                    child_profile_id=r["child_profile_id"],
                    child_profile_version=(
                        None
                        if r["child_profile_version"] is None
                        else int(r["child_profile_version"])
                    ),
                    child_profile_digest=r["child_profile_digest"],
                    inputs=json.loads(str(r["inputs_json"])),
                )
                for r in rows
            )

    # --- Internal transactional helpers ---

    @staticmethod
    def _loss_breached(current_loss: Decimal, max_loss: Decimal) -> bool:
        if max_loss == ZERO:
            return current_loss > ZERO
        return current_loss >= max_loss

    @staticmethod
    def _normalize_fence_target(
        scope: str, account_id: str | None, sub_account_id: str | None
    ) -> tuple[str, str]:
        if not isinstance(scope, str) or scope not in FENCE_SCOPES:
            raise RiskError("invalid_fence_scope", str(scope))
        if scope == "global":
            if account_id is not None or sub_account_id is not None:
                raise RiskError(
                    "invalid_fence_target",
                    "global fence must not specify account_id or sub_account_id",
                )
            return "", ""
        if scope == "entity":
            if account_id is None or sub_account_id is not None:
                raise RiskError(
                    "invalid_fence_target",
                    "entity fence requires account_id and no sub_account_id",
                )
            return validate_account_alias(account_id), ""
        if account_id is None or sub_account_id is None:
            raise RiskError(
                "invalid_fence_target",
                "sub_account fence requires account_id and sub_account_id",
            )
        return (
            validate_account_alias(account_id),
            validate_account_alias(sub_account_id, field="sub_account_id"),
        )

    def _verify_fence_target_exists_tx(
        self, db: sqlite3.Connection, scope: str, account_id: str, sub_account_id: str
    ) -> None:
        if scope in {"entity", "sub_account"}:
            self._require_entity_row_tx(db, account_id)
        if scope == "sub_account":
            row = db.execute(
                "SELECT 1 FROM virtual_sub_accounts WHERE account_id = ? AND sub_account_id = ?",
                (account_id, sub_account_id),
            ).fetchone()
            if row is None:
                raise LedgerError("unknown_sub_account", sub_account_id)

    def _require_entity_row_tx(
        self, db: sqlite3.Connection, account_id: str
    ) -> sqlite3.Row:
        row = db.execute(
            "SELECT * FROM entity_accounts WHERE account_id = ?", (account_id,)
        ).fetchone()
        if row is None:
            raise LedgerError("unknown_entity_account", account_id)
        return row

    def _require_reservation_tx(
        self, db: sqlite3.Connection, tracking_id: str
    ) -> OrderReservationRecord:
        row = db.execute(
            "SELECT * FROM order_reservations WHERE tracking_id = ?",
            (tracking_id,),
        ).fetchone()
        if row is None:
            raise RiskError("unknown_reservation", tracking_id)
        return self._row_to_reservation(row)

    @staticmethod
    def _row_to_reservation(row: sqlite3.Row) -> OrderReservationRecord:
        return OrderReservationRecord(
            tracking_id=str(row["tracking_id"]),
            asset=str(row["asset"]),
            account_id=str(row["account_id"]),
            sub_account_id=str(row["sub_account_id"]),
            symbol=str(row["instrument_symbol"]),
            side=str(row["side"]),
            quantity=int(row["quantity"]),
            filled_quantity=int(row["filled_quantity"]),
            limit_price=exact_decimal(row["limit_price"]),
            multiplier=exact_decimal(row["multiplier"]),
            reserved_notional=exact_decimal(row["reserved_notional"]),
            reserved_cash=exact_decimal(row["reserved_cash"]),
            status=str(row["status"]),
            day_key=str(row["day_key"]),
            signal_ns=int(row["signal_ns"]),
            quote_ns=int(row["quote_ns"]),
            parent_profile_digest=str(row["parent_profile_digest"]),
            child_profile_digest=str(row["child_profile_digest"]),
            created_ns=int(row["created_ns"]),
            updated_ns=int(row["updated_ns"]),
        )

    @staticmethod
    def _row_to_fence(row: sqlite3.Row) -> StopFenceRecord:
        return StopFenceRecord(
            scope=str(row["scope"]),
            account_id=str(row["account_id"]),
            sub_account_id=str(row["sub_account_id"]),
            active=bool(row["active"]),
            allow_close_only=bool(row["allow_close_only"]),
            operator=str(row["operator"]),
            reason=str(row["reason"]),
            triggered_at_ns=int(row["triggered_at_ns"]),
            cleared_at_ns=(
                None if row["cleared_at_ns"] is None else int(row["cleared_at_ns"])
            ),
            cleared_by=row["cleared_by"],
        )

    def _get_profile_tx(
        self, db: sqlite3.Connection, profile_id: str | None, version: int | None
    ) -> RiskProfile | None:
        if profile_id is None or version is None:
            return None
        row = db.execute(
            """
            SELECT payload_json FROM risk_profiles
             WHERE risk_profile_id = ? AND version = ?
            """,
            (profile_id, version),
        ).fetchone()
        if row is None:
            raise RiskError("missing_registered_profile", f"{profile_id}@v{version}")
        return RiskProfile.from_dict(json.loads(str(row["payload_json"])))

    def _get_bound_entity_profile_tx(
        self, db: sqlite3.Connection, account_id: str
    ) -> RiskProfile | None:
        row = self._require_entity_row_tx(db, account_id)
        return self._get_profile_tx(
            db, row["risk_profile_id"], row["risk_profile_version"]
        )

    def _get_bound_sub_profile_tx(
        self, db: sqlite3.Connection, account_id: str, sub_account_id: str
    ) -> RiskProfile | None:
        row = db.execute(
            """
            SELECT risk_profile_id, risk_profile_version
              FROM virtual_sub_accounts
             WHERE account_id = ? AND sub_account_id = ?
            """,
            (account_id, sub_account_id),
        ).fetchone()
        if row is None:
            return None
        return self._get_profile_tx(
            db, row["risk_profile_id"], row["risk_profile_version"]
        )

    def _require_valid_live_grant_tx(
        self, db: sqlite3.Connection, account_id: str, now_ns: int
    ) -> LiveExecutionGrant:
        err = self._check_live_grant_for_order_tx(db, account_id, now_ns, now_ns)
        if err is not None:
            raise RiskError(err, account_id)
        return self._live_grants[account_id]

    def _check_live_grant_for_order_tx(
        self,
        db: sqlite3.Connection,
        account_id: str,
        now_ns: int,
        signal_ns: int,
    ) -> str | None:
        db_row = None
        if self._has_table_tx(db, "entity_live_grants"):
            db_row = db.execute(
                """
                SELECT operator, parent_profile_digest, issued_ns, armed_ns,
                       expires_ns, persistent, account_subject, revoked
                  FROM entity_live_grants
                 WHERE account_id = ?
                """,
                (account_id,),
            ).fetchone()
        grant: LiveExecutionGrant | None
        if db_row is not None:
            if bool(db_row["revoked"]):
                self._live_grants.pop(account_id, None)
                return "live_authorization_missing"
            if bool(db_row["persistent"]):
                grant = LiveExecutionGrant(
                    account_id=account_id,
                    operator=str(db_row["operator"]),
                    parent_profile_digest=str(db_row["parent_profile_digest"]),
                    issued_ns=int(db_row["issued_ns"]),
                    armed_ns=int(db_row["armed_ns"]),
                    expires_ns=None,
                    monotonic_deadline_ns=None,
                    persistent=True,
                    account_subject=(
                        None
                        if db_row["account_subject"] is None
                        else str(db_row["account_subject"])
                    ),
                )
            else:
                in_mem = self._live_grants.get(account_id)
                if (
                    in_mem is None
                    or in_mem.persistent
                    or in_mem.issued_ns != int(db_row["issued_ns"])
                ):
                    return "live_authorization_missing"
                grant = in_mem
        else:
            grant = self._live_grants.get(account_id)
            if grant is None:
                return "live_authorization_missing"

        ent = self._require_entity_row_tx(db, account_id)
        if ent["risk_profile_digest"] != grant.parent_profile_digest:
            self._live_grants.pop(account_id, None)
            return "live_authorization_profile_changed"

        bound_subject = self._bound_account_subject_tx(db, account_id)
        if grant.account_subject is not None and bound_subject != grant.account_subject:
            self._live_grants.pop(account_id, None)
            return "live_authorization_account_changed"
        if (
            grant.persistent
            and grant.account_subject is None
            and bound_subject is not None
        ):
            self._live_grants.pop(account_id, None)
            return "live_authorization_account_changed"

        if grant.persistent:
            if now_ns < grant.armed_ns:
                return "live_authorization_missing"
            self._live_grants[account_id] = grant
        else:
            if grant.expires_ns is None or not (
                grant.armed_ns <= now_ns < grant.expires_ns
            ):
                return "live_authorization_expired"
            if (
                grant.monotonic_deadline_ns is None
                or time.monotonic_ns() >= grant.monotonic_deadline_ns
            ):
                return "live_authorization_expired"
        if signal_ns < grant.armed_ns:
            return "live_preapproval_signal"
        return None

    def _matching_active_fences_tx(
        self,
        db: sqlite3.Connection,
        account_id: str,
        sub_account_id: str | None,
    ) -> tuple[StopFenceRecord, ...]:
        rows = db.execute(
            """
            SELECT * FROM stop_new_orders_fences
             WHERE active = 1
               AND (
                   scope = 'global'
                   OR (scope = 'entity' AND account_id = ?)
                   OR (scope = 'sub_account' AND account_id = ? AND (? IS NULL OR sub_account_id = ?))
               )
             ORDER BY CASE scope
                 WHEN 'global' THEN 0
                 WHEN 'entity' THEN 1
                 ELSE 2
             END, sub_account_id
            """,
            (account_id, account_id, sub_account_id, sub_account_id),
        ).fetchall()
        return tuple(self._row_to_fence(r) for r in rows)

    def _load_active_reservations_tx(
        self, db: sqlite3.Connection, account_id: str
    ) -> tuple[OrderReservationRecord, ...]:
        rows = db.execute(
            """
            SELECT * FROM order_reservations
             WHERE account_id = ? AND status IN ('reserved', 'submitted_open')
             ORDER BY created_ns ASC, tracking_id ASC
            """,
            (account_id,),
        ).fetchall()
        return tuple(self._row_to_reservation(r) for r in rows)

    def _query_active_reservations_for_fence_tx(
        self,
        db: sqlite3.Connection,
        scope: str,
        account_id: str,
        sub_account_id: str,
    ) -> tuple[OrderReservationRecord, ...]:
        if scope == "global":
            rows = db.execute(
                """
                SELECT * FROM order_reservations
                 WHERE status IN ('reserved', 'submitted_open')
                 ORDER BY created_ns ASC, tracking_id ASC
                """
            ).fetchall()
        elif scope == "entity":
            rows = db.execute(
                """
                SELECT * FROM order_reservations
                 WHERE account_id = ? AND status IN ('reserved', 'submitted_open')
                 ORDER BY created_ns ASC, tracking_id ASC
                """,
                (account_id,),
            ).fetchall()
        else:
            rows = db.execute(
                """
                SELECT * FROM order_reservations
                 WHERE account_id = ? AND sub_account_id = ?
                   AND status IN ('reserved', 'submitted_open')
                 ORDER BY created_ns ASC, tracking_id ASC
                """,
                (account_id, sub_account_id),
            ).fetchall()
        return tuple(self._row_to_reservation(r) for r in rows)

    def _query_open_positions_for_fence_tx(
        self,
        db: sqlite3.Connection,
        scope: str,
        account_id: str,
        sub_account_id: str,
    ) -> dict[str, dict[str, Decimal]]:
        result: dict[str, dict[str, Decimal]] = {}
        if scope == "global":
            account_ids = [
                str(r["account_id"])
                for r in db.execute(
                    "SELECT account_id FROM entity_accounts ORDER BY account_id"
                ).fetchall()
            ]
        else:
            account_ids = [account_id]
        for aid in account_ids:
            ledger = self._load_entity_ledger_tx(db, aid)
            for sid, sub in sorted(ledger.sub_accounts.items()):
                if scope == "sub_account" and sid != sub_account_id:
                    continue
                pos_map = {sym: snap.quantity for sym, snap in sub.positions.items()}
                if pos_map:
                    result[f"{aid}/{sid}"] = pos_map
        return result

    def _load_entity_ledger_tx(
        self, db: sqlite3.Connection, account_id: str
    ) -> EntityLedger:
        ent = self._require_entity_row_tx(db, account_id)
        ent_pref = (
            None
            if ent["risk_profile_id"] is None
            else f"{ent['risk_profile_id']}@v{ent['risk_profile_version']}"
        )
        ledger = EntityLedger(
            account_id=str(ent["account_id"]),
            environment=str(ent["environment"]),
            currency=str(ent["currency"]),
            verified_capital=exact_decimal(ent["verified_capital"]),
            execution_enabled=bool(ent["execution_enabled"]),
            risk_profile_ref=ent_pref,
        )

        sub_rows = db.execute(
            """
            SELECT * FROM virtual_sub_accounts
             WHERE account_id = ?
             ORDER BY sub_account_id ASC
            """,
            (account_id,),
        ).fetchall()
        from ..domain.subaccount_ledger import (
            ExternalLedgerEvent,
            VirtualSubAccount,
        )

        for sr in sub_rows:
            sid = str(sr["sub_account_id"])
            pref = (
                None
                if sr["risk_profile_id"] is None
                else f"{sr['risk_profile_id']}@v{sr['risk_profile_version']}"
            )
            sub = VirtualSubAccount(
                sub_account_id=sid,
                currency=ledger.currency,
                allocated_capital=exact_decimal(sr["allocated_capital"]),
                strategy_version_ref=sr["strategy_version_ref"],
                risk_profile_ref=pref,
                execution_enabled=bool(sr["execution_enabled"]),
            )
            sub.available_cash = exact_decimal(sr["available_cash"])
            sub.reserved_cash = exact_decimal(sr["reserved_cash"])
            sub.realized_pnl = exact_decimal(sr["realized_pnl"])
            sub.gross_realized_pnl = exact_decimal(sr["gross_realized_pnl"])
            sub.fees_paid = exact_decimal(sr["fees_paid"])
            ledger.sub_accounts[sid] = sub

        ledger.unallocated_cash = exact_decimal(ent["unallocated_cash"])

        ext_row = db.execute(
            "SELECT * FROM external_unassigned_ledger WHERE account_id = ?",
            (account_id,),
        ).fetchone()
        if ext_row is not None:
            ext = ledger.external_unassigned
            ext.cash = exact_decimal(ext_row["cash"])
            ext.realized_pnl = exact_decimal(ext_row["realized_pnl"])
            ext.gross_realized_pnl = exact_decimal(ext_row["gross_realized_pnl"])
            ext.fees_paid = exact_decimal(ext_row["fees_paid"])
            ext.net_adjustments = exact_decimal(ext_row["net_adjustments"])
            raw_events = json.loads(str(ext_row["events_json"]))
            event_list = (
                raw_events.get("events", []) if isinstance(raw_events, dict) else []
            )
            for item in event_list:
                ext.events.append(
                    ExternalLedgerEvent(
                        event_id=str(item["event_id"]),
                        at_ms=int(item["at_ms"]),
                        kind=str(item["kind"]),
                        category=str(item["category"]),
                        amount=exact_decimal(item["amount"]),
                        symbol=item.get("symbol"),
                        quantity=(
                            None
                            if item.get("quantity") is None
                            else exact_decimal(item["quantity"])
                        ),
                        fill_price=(
                            None
                            if item.get("fill_price") is None
                            else exact_decimal(item["fill_price"])
                        ),
                        fee=(
                            None
                            if item.get("fee") is None
                            else exact_decimal(item["fee"])
                        ),
                        note=item.get("note"),
                    )
                )

        lot_rows = db.execute(
            """
            SELECT * FROM sub_account_lots
             WHERE account_id = ?
             ORDER BY lot_id ASC
            """,
            (account_id,),
        ).fetchall()
        for lr in lot_rows:
            inst = Instrument(
                symbol=str(lr["instrument_symbol"]),
                asset=str(lr["asset"]),
                currency=str(lr["currency"]),
                multiplier=exact_decimal(lr["multiplier"]),
            )
            lot = SubAccountLot(
                fill_id=str(lr["fill_id"]),
                at_ms=int(lr["at_ms"]),
                instrument=inst,
                remaining_quantity=exact_decimal(lr["remaining_qty"]),
                entry_price=exact_decimal(lr["entry_price"]),
                entry_fee_remaining=exact_decimal(lr["entry_fee_remaining"]),
            )
            bucket_id = str(lr["bucket_id"])
            if bucket_id == _EXTERNAL_BUCKET_ID:
                target_books = ledger.external_unassigned._books
            else:
                target_books = ledger.sub_accounts[bucket_id]._books
            book = target_books.get(inst.symbol)
            if book is None:
                book = _FifoPositionBook(inst)
                target_books[inst.symbol] = book
            book.restore_lot(lot)

        mark_rows = db.execute(
            "SELECT instrument_symbol, mark_price, observed_ns FROM instrument_marks WHERE account_id = ?",
            (account_id,),
        ).fetchall()
        for mr in mark_rows:
            sym = str(mr["instrument_symbol"])
            px = exact_decimal(mr["mark_price"])
            obs = int(mr["observed_ns"])
            for sub in ledger.sub_accounts.values():
                if sym in sub._books:
                    sub._books[sym].set_mark(px, obs)
            if sym in ledger.external_unassigned._books:
                ledger.external_unassigned._books[sym].set_mark(px, obs)

        ledger.verify_invariant()
        return ledger

    def _persist_subaccount_state_and_lots_tx(
        self,
        db: sqlite3.Connection,
        account_id: str,
        sub: object,
        now_ns: int,
    ) -> None:
        from ..domain.subaccount_ledger import VirtualSubAccount

        if not isinstance(sub, VirtualSubAccount):
            raise TypeError("expected VirtualSubAccount")
        db.execute(
            """
            UPDATE virtual_sub_accounts
               SET available_cash = ?,
                   reserved_cash = ?,
                   realized_pnl = ?,
                   gross_realized_pnl = ?,
                   fees_paid = ?,
                   updated_ns = ?
             WHERE account_id = ? AND sub_account_id = ?
            """,
            (
                fmt(sub.available_cash) or "0",
                fmt(sub.reserved_cash) or "0",
                fmt(sub.realized_pnl) or "0",
                fmt(sub.gross_realized_pnl) or "0",
                fmt(sub.fees_paid) or "0",
                now_ns,
                account_id,
                sub.sub_account_id,
            ),
        )
        db.execute(
            "DELETE FROM sub_account_lots WHERE account_id = ? AND bucket_id = ?",
            (account_id, sub.sub_account_id),
        )
        for sym, snap in sorted(sub.positions.items()):
            for lot in snap.lots:
                db.execute(
                    """
                    INSERT INTO sub_account_lots (
                        account_id, bucket_id, fill_id, at_ms, instrument_symbol,
                        asset, currency, multiplier, remaining_qty, entry_price, entry_fee_remaining
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        account_id,
                        sub.sub_account_id,
                        lot.fill_id,
                        lot.at_ms,
                        sym,
                        lot.instrument.asset,
                        lot.instrument.currency,
                        fmt(lot.instrument.multiplier) or "1",
                        fmt(lot.remaining_quantity) or "0",
                        fmt(lot.entry_price) or "0",
                        fmt(lot.entry_fee_remaining) or "0",
                    ),
                )

    def _persist_external_bucket_tx(
        self,
        db: sqlite3.Connection,
        account_id: str,
        ledger: EntityLedger,
        now_ns: int,
    ) -> None:
        ext = ledger.external_unassigned
        events_payload = [
            {
                "amount": fmt(ev.amount),
                "at_ms": ev.at_ms,
                "category": ev.category,
                "event_id": ev.event_id,
                "fee": fmt(ev.fee),
                "fill_price": fmt(ev.fill_price),
                "kind": ev.kind,
                "note": ev.note,
                "quantity": fmt(ev.quantity),
                "symbol": ev.symbol,
            }
            for ev in ext.events
        ]
        db.execute(
            """
            UPDATE external_unassigned_ledger
               SET cash = ?,
                   realized_pnl = ?,
                   gross_realized_pnl = ?,
                   fees_paid = ?,
                   net_adjustments = ?,
                   events_json = ?,
                   updated_ns = ?
             WHERE account_id = ?
            """,
            (
                fmt(ext.cash) or "0",
                fmt(ext.realized_pnl) or "0",
                fmt(ext.gross_realized_pnl) or "0",
                fmt(ext.fees_paid) or "0",
                fmt(ext.net_adjustments) or "0",
                _canonical_json({"events": events_payload}),
                now_ns,
                account_id,
            ),
        )
        db.execute(
            "DELETE FROM sub_account_lots WHERE account_id = ? AND bucket_id = ?",
            (account_id, _EXTERNAL_BUCKET_ID),
        )
        for sym, snap in sorted(ext.positions.items()):
            for lot in snap.lots:
                db.execute(
                    """
                    INSERT INTO sub_account_lots (
                        account_id, bucket_id, fill_id, at_ms, instrument_symbol,
                        asset, currency, multiplier, remaining_qty, entry_price, entry_fee_remaining
                    ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
                    """,
                    (
                        account_id,
                        _EXTERNAL_BUCKET_ID,
                        lot.fill_id,
                        lot.at_ms,
                        sym,
                        lot.instrument.asset,
                        lot.instrument.currency,
                        fmt(lot.instrument.multiplier) or "1",
                        fmt(lot.remaining_quantity) or "0",
                        fmt(lot.entry_price) or "0",
                        fmt(lot.entry_fee_remaining) or "0",
                    ),
                )

    def _all_open_positions_freshly_marked_tx(
        self,
        db: sqlite3.Connection,
        account_id: str,
        ledger: EntityLedger,
        now_ns: int,
        max_quote_age_ns: int,
    ) -> bool:
        held_symbols = set(ledger.aggregated_positions(include_external=True))
        for sub in ledger.sub_accounts.values():
            held_symbols.update(sub.positions.keys())
        if not held_symbols:
            return True
        mark_rows = {
            str(r["instrument_symbol"]): int(r["observed_ns"])
            for r in db.execute(
                "SELECT instrument_symbol, observed_ns FROM instrument_marks WHERE account_id = ?",
                (account_id,),
            ).fetchall()
        }
        for sym in held_symbols:
            obs = mark_rows.get(sym)
            if obs is None or obs > now_ns or now_ns - obs > max_quote_age_ns:
                return False
        return ledger.is_fully_marked

    def _refresh_equity_peaks_and_day_tx(
        self,
        db: sqlite3.Connection,
        account_id: str,
        ledger: EntityLedger,
        now_ns: int,
    ) -> None:
        day_key = _utc_day_key(now_ns)
        with localcontext(LEDGER_CONTEXT):
            for sid, sub in ledger.sub_accounts.items():
                eq = sub.equity
                if eq is None:
                    continue
                sr = db.execute(
                    "SELECT equity_peak, day_key, day_start_equity FROM virtual_sub_accounts WHERE account_id = ? AND sub_account_id = ?",
                    (account_id, sid),
                ).fetchone()
                peak = max(exact_decimal(sr["equity_peak"]), eq)
                day_start = (
                    eq
                    if str(sr["day_key"]) != day_key
                    else exact_decimal(sr["day_start_equity"])
                )
                db.execute(
                    """
                    UPDATE virtual_sub_accounts
                       SET equity_peak = ?, day_key = ?, day_start_equity = ?, updated_ns = ?
                     WHERE account_id = ? AND sub_account_id = ?
                    """,
                    (
                        fmt(peak) or "0",
                        day_key,
                        fmt(day_start) or "0",
                        now_ns,
                        account_id,
                        sid,
                    ),
                )

            ent_eq = ledger.entity_equity
            if ent_eq is not None:
                er = self._require_entity_row_tx(db, account_id)
                ent_peak = max(exact_decimal(er["equity_peak"]), ent_eq)
                ent_day_start = (
                    ent_eq
                    if str(er["day_key"]) != day_key
                    else exact_decimal(er["day_start_equity"])
                )
                db.execute(
                    """
                    UPDATE entity_accounts
                       SET equity_peak = ?, day_key = ?, day_start_equity = ?, updated_ns = ?
                     WHERE account_id = ?
                    """,
                    (
                        fmt(ent_peak) or "0",
                        day_key,
                        fmt(ent_day_start) or "0",
                        now_ns,
                        account_id,
                    ),
                )

    def _refresh_and_read_equities_tx(
        self,
        db: sqlite3.Connection,
        account_id: str,
        sub_account_id: str,
        ledger: EntityLedger,
        now_ns: int,
    ) -> tuple[Decimal, Decimal, Decimal, Decimal, Decimal, Decimal]:
        self._refresh_equity_peaks_and_day_tx(db, account_id, ledger, now_ns)
        sub_eq = ledger.sub_accounts[sub_account_id].strict_equity()
        parent_eq = ledger.strict_entity_equity()
        sr = db.execute(
            "SELECT equity_peak, day_start_equity FROM virtual_sub_accounts WHERE account_id = ? AND sub_account_id = ?",
            (account_id, sub_account_id),
        ).fetchone()
        er = self._require_entity_row_tx(db, account_id)
        return (
            sub_eq,
            exact_decimal(sr["equity_peak"]),
            exact_decimal(sr["day_start_equity"]),
            parent_eq,
            exact_decimal(er["equity_peak"]),
            exact_decimal(er["day_start_equity"]),
        )

    def _daily_usage_tx(
        self,
        db: sqlite3.Connection,
        account_id: str,
        day_key: str,
        *,
        sub_account_id: str | None,
    ) -> tuple[int, Decimal]:
        """Count orders and buy notional across active and executed reservations today."""
        if sub_account_id is None:
            rows = db.execute(
                """
                SELECT side, quantity, filled_quantity, limit_price, multiplier,
                       reserved_notional, status
                  FROM order_reservations
                 WHERE account_id = ? AND day_key = ?
                   AND (filled_quantity > 0 OR status NOT IN ('not_sent', 'rejected'))
                """,
                (account_id, day_key),
            ).fetchall()
        else:
            rows = db.execute(
                """
                SELECT side, quantity, filled_quantity, limit_price, multiplier,
                       reserved_notional, status
                  FROM order_reservations
                 WHERE account_id = ? AND sub_account_id = ? AND day_key = ?
                   AND (filled_quantity > 0 OR status NOT IN ('not_sent', 'rejected'))
                """,
                (account_id, sub_account_id, day_key),
            ).fetchall()

        with localcontext(LEDGER_CONTEXT):
            order_count = len(rows)
            buy_notional = ZERO
            for r in rows:
                if str(r["side"]) != "buy":
                    continue
                status = str(r["status"])
                px = exact_decimal(r["limit_price"])
                mult = exact_decimal(r["multiplier"])
                if status in ACTIVE_RESERVATION_STATUSES:
                    buy_notional += Decimal(int(r["quantity"])) * px * mult
                else:
                    buy_notional += Decimal(int(r["filled_quantity"])) * px * mult
            return order_count, buy_notional

    @staticmethod
    def _subaccount_exposures(
        sub: object,
        active_reservations: tuple[OrderReservationRecord, ...],
        target_symbol: str,
        candidate_price: Decimal,
    ) -> tuple[Decimal, Decimal]:
        from ..domain.subaccount_ledger import VirtualSubAccount

        if not isinstance(sub, VirtualSubAccount):
            raise TypeError("expected VirtualSubAccount")
        with localcontext(LEDGER_CONTEXT):
            sym_exp = ZERO
            gross_exp = ZERO
            for sym, snap in sub.positions.items():
                val = (
                    snap.market_value.copy_abs()
                    if snap.market_value is not None
                    else (
                        snap.quantity.copy_abs()
                        * candidate_price
                        * snap.instrument.multiplier
                        if sym == target_symbol
                        else snap.locked_cost
                    )
                )
                gross_exp += val
                if sym == target_symbol:
                    sym_exp += val
            for r in active_reservations:
                if r.sub_account_id == sub.sub_account_id and r.side == "buy":
                    rem_notional = (
                        Decimal(r.remaining_quantity) * r.limit_price * r.multiplier
                    )
                    gross_exp += rem_notional
                    if r.symbol == target_symbol:
                        sym_exp += rem_notional
            return sym_exp, gross_exp

    @staticmethod
    def _entity_exposures(
        ledger: EntityLedger,
        active_reservations: tuple[OrderReservationRecord, ...],
        target_symbol: str,
        candidate_price: Decimal,
    ) -> tuple[Decimal, Decimal]:
        with localcontext(LEDGER_CONTEXT):
            sym_exp = ZERO
            gross_exp = ZERO
            for sub in ledger.sub_accounts.values():
                for sym, snap in sub.positions.items():
                    val = (
                        snap.market_value.copy_abs()
                        if snap.market_value is not None
                        else (
                            snap.quantity.copy_abs()
                            * candidate_price
                            * snap.instrument.multiplier
                            if sym == target_symbol
                            else snap.locked_cost
                        )
                    )
                    gross_exp += val
                    if sym == target_symbol:
                        sym_exp += val
            for sym, snap in ledger.external_unassigned.positions.items():
                val = (
                    snap.market_value.copy_abs()
                    if snap.market_value is not None
                    else snap.locked_cost
                )
                gross_exp += val
                if sym == target_symbol:
                    sym_exp += val
            for r in active_reservations:
                if r.side == "buy":
                    rem_notional = (
                        Decimal(r.remaining_quantity) * r.limit_price * r.multiplier
                    )
                    gross_exp += rem_notional
                    if r.symbol == target_symbol:
                        sym_exp += rem_notional
            return sym_exp, gross_exp

    def _preview_entity_state_breaches_tx(
        self,
        db: sqlite3.Connection,
        account_id: str,
        ledger: EntityLedger,
        profile: RiskProfile,
    ) -> tuple[str, ...]:
        breaches: list[str] = []
        active_res = self._load_active_reservations_tx(db, account_id)
        _, gross_exp = self._entity_exposures(ledger, active_res, "__none__", ONE)
        if gross_exp > profile.max_gross_exposure:
            breaches.append("current_gross_exposure_exceeds_profile")
        ent_eq = ledger.entity_equity
        if ent_eq is not None:
            er = self._require_entity_row_tx(db, account_id)
            peak = max(exact_decimal(er["equity_peak"]), ent_eq)
            dd = max(ZERO, peak - ent_eq)
            if peak > ZERO and dd * BPS_DIVISOR >= peak * profile.max_drawdown_bps:
                breaches.append("current_drawdown_breaches_profile")
        return tuple(breaches)

    def _preview_sub_state_breaches_tx(
        self,
        db: sqlite3.Connection,
        account_id: str,
        sub_account_id: str,
        ledger: EntityLedger,
        profile: RiskProfile,
    ) -> tuple[str, ...]:
        breaches: list[str] = []
        sub = ledger.sub_accounts[sub_account_id]
        active_res = self._load_active_reservations_tx(db, account_id)
        _, gross_exp = self._subaccount_exposures(sub, active_res, "__none__", ONE)
        if gross_exp > profile.max_gross_exposure:
            breaches.append("current_gross_exposure_exceeds_profile")
        sub_eq = sub.equity
        if sub_eq is not None:
            sr = db.execute(
                "SELECT equity_peak FROM virtual_sub_accounts WHERE account_id = ? AND sub_account_id = ?",
                (account_id, sub_account_id),
            ).fetchone()
            peak = max(exact_decimal(sr["equity_peak"]), sub_eq)
            dd = max(ZERO, peak - sub_eq)
            if peak > ZERO and dd * BPS_DIVISOR >= peak * profile.max_drawdown_bps:
                breaches.append("current_drawdown_breaches_profile")
        return tuple(breaches)

    @staticmethod
    def _insert_audit_tx(
        *,
        db: sqlite3.Connection,
        tracking_id: str,
        evaluated_at_ns: int,
        account_id: str,
        environment: str,
        sub_account_id: str,
        symbol: str,
        side: str,
        quantity: int,
        limit_price: Decimal,
        order_notional: Decimal,
        decision: str,
        reason: str,
        parent_profile: RiskProfile | None,
        child_profile: RiskProfile | None,
        inputs: Mapping[str, object],
    ) -> int:
        cur = db.execute(
            """
            INSERT INTO risk_audit_log (
                tracking_id, evaluated_at_ns, account_id, environment,
                sub_account_id, instrument_symbol, side, quantity,
                limit_price, order_notional, decision, reason,
                parent_profile_id, parent_profile_version, parent_profile_digest,
                child_profile_id, child_profile_version, child_profile_digest,
                inputs_json
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                tracking_id,
                evaluated_at_ns,
                account_id,
                environment,
                sub_account_id,
                symbol,
                side,
                quantity,
                fmt(limit_price) or "0",
                fmt(order_notional) or "0",
                decision,
                reason,
                None if parent_profile is None else parent_profile.risk_profile_id,
                None if parent_profile is None else parent_profile.version,
                None if parent_profile is None else parent_profile.digest,
                None if child_profile is None else child_profile.risk_profile_id,
                None if child_profile is None else child_profile.version,
                None if child_profile is None else child_profile.digest,
                _canonical_json(inputs),
            ),
        )
        return int(cur.lastrowid or 0)
