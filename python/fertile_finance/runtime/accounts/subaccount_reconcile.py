"""Unified reconciliation for Paper/Live execution ledgers and Virtual Sub-Accounts.

Reconciles BOTH standalone channel execution ledgers (`paper-*.sqlite3` and
`live-*.sqlite3`) and virtual sub-account coordinator ledgers
(`sum(sub_accounts) + unallocated_cash + external_unassigned == entity_account`),
while strictly separating attribution across `signal_hypothetical`, `backtest`,
`simulation`, `paper`, and `live`. Missing fees, missing quotes, or unreconciled
states are explicitly marked `"unknown"`, and unfilled signals never count toward
realized PnL.
"""

from collections.abc import Mapping, Sequence
from contextlib import closing
from dataclasses import dataclass, replace
from decimal import Decimal, localcontext
import os
from pathlib import Path
import sqlite3
import stat

from ...domain.accounting import Fill, Position, fmt
from ...domain.subaccount_ledger import (
    LEDGER_CONTEXT,
    ZERO,
    LedgerError,
    ReconciliationReport,
    exact_decimal,
    require_mapping,
    validate_account_alias,
    validate_symbol,
)
from ..subaccount_coordinator import (
    ATTRIBUTION_VENUES,
    CoordinatorError,
    default_subaccounts_db_path,
)
from ..subaccount_risk import SubAccountRiskEngine
from . import paper

ORDERED_ATTRIBUTION_BUCKETS = (
    "signal_hypothetical",
    "backtest",
    "simulation",
    "paper",
    "live",
)


@dataclass(frozen=True)
class ChannelLedgerReconciliation:
    """Reconciliation result for one `paper-*.sqlite3` or `live-*.sqlite3` file."""

    mode: str
    orders: int
    confirmed: int
    position_differences: int
    warnings: tuple[str, ...]
    order_events: tuple[dict[str, object], ...]
    amended_fills: tuple[Fill, ...]


@dataclass(frozen=True)
class AttributionBucketSummary:
    """Exact Decimal summary for one of the 5 strictly isolated attribution buckets."""

    venue_bucket: str
    counts_toward_realized_pnl: bool
    event_count: int
    filled_event_count: int
    total_filled_shares_abs: int
    known_fees: Decimal | None
    net_realized_pnl: Decimal | None
    unrealized_pnl: Decimal | None
    completeness_status: str
    unknown_reasons: tuple[str, ...]

    def to_dict(self) -> dict[str, object]:
        return {
            "completeness_status": self.completeness_status,
            "counts_toward_realized_pnl": self.counts_toward_realized_pnl,
            "event_count": self.event_count,
            "filled_event_count": self.filled_event_count,
            "known_fees": (
                "unknown"
                if self.completeness_status == "unknown" and self.known_fees is None
                else fmt(self.known_fees)
            ),
            "net_realized_pnl": (
                None
                if not self.counts_toward_realized_pnl
                else (
                    "unknown"
                    if self.net_realized_pnl is None
                    else fmt(self.net_realized_pnl)
                )
            ),
            "total_filled_shares_abs": self.total_filled_shares_abs,
            "unknown_reasons": list(self.unknown_reasons),
            "unrealized_pnl": (
                None
                if not self.counts_toward_realized_pnl
                else (
                    "unknown"
                    if self.unrealized_pnl is None
                    else fmt(self.unrealized_pnl)
                )
            ),
            "venue_bucket": self.venue_bucket,
        }


@dataclass(frozen=True)
class EntitySubAccountReconciliation:
    """Combined penny-for-penny sub-account conservation & broker fact reconciliation."""

    account_id: str
    environment: str
    currency: str
    verified_capital: Decimal
    sub_accounts_cash_plus_cost: Decimal
    unallocated_cash: Decimal
    external_unassigned_cash_plus_cost: Decimal
    entity_cash_plus_cost: Decimal
    conservation_holds: bool
    broker_report: ReconciliationReport
    open_parent_orders: int
    uncertain_disconnected_orders: int
    quarantined_symbols: tuple[str, ...]
    attribution: dict[str, AttributionBucketSummary]
    channel_ledger: ChannelLedgerReconciliation | None = None

    @property
    def is_clean(self) -> bool:
        channel_ok = self.channel_ledger is None or (
            not self.channel_ledger.warnings
            and self.channel_ledger.position_differences == 0
        )
        return (
            self.conservation_holds
            and self.broker_report.is_clean
            and self.uncertain_disconnected_orders == 0
            and not self.quarantined_symbols
            and channel_ok
        )


def _open_readonly_sqlite(db_path: Path) -> sqlite3.Connection:
    if not db_path.is_absolute() or db_path.is_symlink():
        raise CoordinatorError("unsafe_db_path", str(db_path))
    st = db_path.lstat()
    if (
        not stat.S_ISREG(st.st_mode)
        or st.st_nlink != 1
        or st.st_uid != os.getuid()
        or (stat.S_IMODE(st.st_mode) & 0o077) != 0
    ):
        raise CoordinatorError("unsafe_db_path", str(db_path))
    conn = sqlite3.connect(db_path.as_uri() + "?mode=ro", uri=True, timeout=2.0)
    conn.execute("PRAGMA query_only=ON")
    conn.execute("PRAGMA trusted_schema=OFF")
    conn.row_factory = sqlite3.Row
    return conn


def reconcile_channel_execution_ledger(
    data_root: Path | str,
    broker_account_token: str,
    *,
    mode: str,
    fills: Sequence[Fill],
    positions: Sequence[Position],
) -> ChannelLedgerReconciliation:
    """Reconcile a standalone `paper-*.sqlite3` or `live-*.sqlite3` execution ledger."""
    if mode not in {"paper", "live"}:
        raise CoordinatorError("invalid_execution_mode", str(mode))
    root = Path(data_root)
    warnings: set[str] = set()
    orders = paper.load(root, broker_account_token, mode=mode)
    amended, order_rows, summary = paper.reconcile(
        list(fills), orders, list(positions), warnings, prefix=mode
    )
    return ChannelLedgerReconciliation(
        mode=mode,
        orders=int(summary["orders"]),
        confirmed=int(summary["confirmed"]),
        position_differences=int(summary["position_differences"]),
        warnings=tuple(sorted(warnings)),
        order_events=tuple(order_rows),
        amended_fills=tuple(amended),
    )


def build_attribution_breakdown(
    db_path: Path | str,
    account_id: str,
    *,
    reconciliation_clean: bool | None = None,
) -> dict[str, AttributionBucketSummary]:
    """Build strictly separated 5-bucket attribution breakdown for an entity account.

    - `signal_hypothetical` NEVER counts toward realized PnL (`counts_toward_realized_pnl=False`).
    - Missing fees, missing position quotes/marks, or unreconciled account states
      mark the affected execution bucket `completeness_status="unknown"`.
    """
    aid = validate_account_alias(account_id)
    path = Path(db_path)
    with closing(_open_readonly_sqlite(path)) as db:
        ent = db.execute(
            "SELECT * FROM entity_accounts WHERE account_id = ?", (aid,)
        ).fetchone()
        if ent is None:
            raise LedgerError("unknown_entity_account", aid)
        environment = str(ent["environment"])
        active_venue_bucket = "simulation" if environment == "simulate" else environment
        is_reconciled = (
            (
                bool(ent["reconciliation_clean"])
                and not bool(ent["external_quarantined"])
            )
            if reconciliation_clean is None
            else bool(reconciliation_clean)
        )

        # Check whether open positions in this entity have complete marks.
        lot_symbols = {
            str(r["instrument_symbol"])
            for r in db.execute(
                """
                SELECT DISTINCT instrument_symbol FROM sub_account_lots
                 WHERE account_id = ?
                """,
                (aid,),
            ).fetchall()
        }
        marked_symbols = {
            str(r["instrument_symbol"]): exact_decimal(r["mark_price"])
            for r in db.execute(
                "SELECT instrument_symbol, mark_price FROM instrument_marks WHERE account_id = ?",
                (aid,),
            ).fetchall()
        }
        missing_position_quote = any(sym not in marked_symbols for sym in lot_symbols)

        # Compute current unrealized PnL for active_venue_bucket if all open lots are marked.
        active_unrealized: Decimal | None = ZERO
        if missing_position_quote:
            active_unrealized = None
        else:
            with localcontext(LEDGER_CONTEXT):
                u_sum = ZERO
                for lr in db.execute(
                    "SELECT * FROM sub_account_lots WHERE account_id = ?", (aid,)
                ).fetchall():
                    sym = str(lr["instrument_symbol"])
                    qty = exact_decimal(lr["remaining_qty"])
                    entry_px = exact_decimal(lr["entry_price"])
                    mult = exact_decimal(lr["multiplier"])
                    mark_px = marked_symbols[sym]
                    u_sum += (mark_px - entry_px) * qty * mult
                active_unrealized = u_sum

        has_attr_table = (
            db.execute(
                "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='attribution_snapshots'"
            ).fetchone()
            is not None
        )
        rows = (
            db.execute(
                """
                SELECT * FROM attribution_snapshots
                 WHERE account_id = ?
                 ORDER BY record_id ASC
                """,
                (aid,),
            ).fetchall()
            if has_attr_table
            else []
        )

        grouped: dict[str, list[sqlite3.Row]] = {
            b: [] for b in ORDERED_ATTRIBUTION_BUCKETS
        }
        for r in rows:
            b = str(r["venue_bucket"])
            if b in ATTRIBUTION_VENUES:
                grouped[b].append(r)

        result: dict[str, AttributionBucketSummary] = {}
        for bucket in ORDERED_ATTRIBUTION_BUCKETS:
            b_rows = grouped[bucket]
            if bucket == "signal_hypothetical":
                unknown_reasons_hyp: list[str] = []
                if any(not bool(r["quote_known"]) for r in b_rows):
                    unknown_reasons_hyp.append("missing_quote")
                result[bucket] = AttributionBucketSummary(
                    venue_bucket=bucket,
                    counts_toward_realized_pnl=False,
                    event_count=len(b_rows),
                    filled_event_count=0,
                    total_filled_shares_abs=0,
                    known_fees=None,
                    net_realized_pnl=None,
                    unrealized_pnl=None,
                    completeness_status=(
                        "unknown" if unknown_reasons_hyp else "hypothetical_unfilled"
                    ),
                    unknown_reasons=tuple(unknown_reasons_hyp),
                )
                continue

            unknown_reasons: list[str] = []
            fee_missing = any(
                not bool(r["fee_known"])
                or (r["fee"] is None and int(r["filled_shares"]) != 0)
                for r in b_rows
            )
            quote_missing = any(not bool(r["quote_known"]) for r in b_rows)
            if bucket == active_venue_bucket and missing_position_quote:
                quote_missing = True
            if fee_missing:
                unknown_reasons.append("missing_fee")
            if quote_missing:
                unknown_reasons.append("missing_quote")
            if any(
                r["realized_pnl"] is None and int(r["filled_shares"]) != 0
                for r in b_rows
            ):
                unknown_reasons.append("missing_realized_pnl")
            if bucket == active_venue_bucket and not is_reconciled:
                unknown_reasons.append("unreconciled_state")

            with localcontext(LEDGER_CONTEXT):
                filled_events = sum(1 for r in b_rows if int(r["filled_shares"]) != 0)
                filled_abs = sum(abs(int(r["filled_shares"])) for r in b_rows)
                fees_sum: Decimal | None = (
                    None
                    if fee_missing
                    else sum(
                        (
                            exact_decimal(r["fee"])
                            for r in b_rows
                            if r["fee"] is not None
                        ),
                        ZERO,
                    )
                )
                realized_sum: Decimal | None
                if unknown_reasons:
                    realized_sum = None
                elif bucket == active_venue_bucket and not b_rows:
                    # Fall back to durable sub-account ledger realized PnL when no extra rows exist.
                    sub_realized = sum(
                        (
                            exact_decimal(sr["realized_pnl"])
                            for sr in db.execute(
                                "SELECT realized_pnl FROM virtual_sub_accounts WHERE account_id = ?",
                                (aid,),
                            ).fetchall()
                        ),
                        ZERO,
                    )
                    realized_sum = sub_realized
                else:
                    realized_sum = sum(
                        (
                            exact_decimal(r["realized_pnl"])
                            for r in b_rows
                            if r["realized_pnl"] is not None
                        ),
                        ZERO,
                    )

                unreal_val: Decimal | None = ZERO
                if bucket == active_venue_bucket:
                    unreal_val = (
                        None
                        if (quote_missing or not is_reconciled)
                        else active_unrealized
                    )
                elif quote_missing:
                    unreal_val = None

            status = (
                "unknown"
                if unknown_reasons
                else (
                    "complete" if (b_rows or bucket == active_venue_bucket) else "empty"
                )
            )
            result[bucket] = AttributionBucketSummary(
                venue_bucket=bucket,
                counts_toward_realized_pnl=True,
                event_count=len(b_rows),
                filled_event_count=filled_events,
                total_filled_shares_abs=filled_abs,
                known_fees=fees_sum,
                net_realized_pnl=realized_sum,
                unrealized_pnl=unreal_val,
                completeness_status=status,
                unknown_reasons=tuple(unknown_reasons),
            )
        return result


def reconcile_subaccount_entity(
    db_path: Path | str,
    account_id: str,
    *,
    broker_cash: Decimal | int | str,
    broker_positions: Mapping[str, Decimal | int | str],
    broker_cost_basis: Decimal | int | str | None = None,
    persist_status: bool = True,
    channel_data_root: Path | str | None = None,
    channel_broker_account_token: str | None = None,
    channel_fills: Sequence[Fill] = (),
    channel_positions: Sequence[Position] = (),
    now_ns: int | None = None,
) -> EntitySubAccountReconciliation:
    """Reconcile virtual sub-account conservation, broker facts, and optional channel ledger."""
    aid = validate_account_alias(account_id)
    b_cash = exact_decimal(broker_cash, field="broker_cash")
    pos_map = require_mapping(broker_positions, field="broker_positions")
    parsed_pos = {
        validate_symbol(sym): exact_decimal(qty, field=f"broker_positions[{sym}]")
        for sym, qty in pos_map.items()
    }
    b_basis = (
        None
        if broker_cost_basis is None
        else exact_decimal(broker_cost_basis, field="broker_cost_basis")
    )

    path = Path(db_path)
    if persist_status:
        with SubAccountRiskEngine(path, reset_execution_on_startup=False) as engine:
            broker_report = engine.reconcile_entity(
                aid,
                broker_cash=b_cash,
                broker_positions=parsed_pos,
                broker_cost_basis=b_basis,
                now_ns=now_ns,
            )
            ledger = engine.load_entity_ledger(aid)
    else:
        with SubAccountRiskEngine(path, reset_execution_on_startup=False) as engine:
            ledger = engine.load_entity_ledger(aid)
            snap = engine.inspect_scope_state(aid)
            broker_report = ledger.reconcile_broker_facts(
                broker_cash=b_cash,
                broker_positions=parsed_pos,
                broker_cost_basis=b_basis,
            )
            if (
                not snap.reconciliation_clean
                and snap.reconciliation_reason == "initial_funding_unverified"
            ):
                reasons = (
                    broker_report.reasons
                    if "initial_funding_unverified" in broker_report.reasons
                    else (*broker_report.reasons, "initial_funding_unverified")
                )
                broker_report = replace(broker_report, is_clean=False, reasons=reasons)

    with localcontext(LEDGER_CONTEXT):
        sub_sum = sum(
            (s.cash_plus_cost_basis for s in ledger.sub_accounts.values()), ZERO
        )
        ext_sum = ledger.external_unassigned.cash_plus_cost_basis
        entity_total = ledger.entity_cash_plus_cost_basis
        conservation_ok = sub_sum + ledger.unallocated_cash + ext_sum == entity_total

    open_parents = 0
    uncertain_orders = 0
    quarantined_syms: tuple[str, ...] = ()
    with closing(_open_readonly_sqlite(path)) as db:
        has_parents = (
            db.execute(
                "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='coordinated_parent_orders'"
            ).fetchone()
            is not None
        )
        if has_parents:
            open_parents = int(
                db.execute(
                    """
                    SELECT COUNT(*) FROM coordinated_parent_orders
                     WHERE account_id = ?
                       AND status IN ('reserved', 'submitted_open', 'partially_filled', 'uncertain_disconnected')
                    """,
                    (aid,),
                ).fetchone()[0]
            )
            uncertain_orders = int(
                db.execute(
                    """
                    SELECT COUNT(*) FROM coordinated_parent_orders
                     WHERE account_id = ? AND status = 'uncertain_disconnected'
                    """,
                    (aid,),
                ).fetchone()[0]
            )
        has_q = (
            db.execute(
                "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='symbol_quarantine_fences'"
            ).fetchone()
            is not None
        )
        if has_q:
            quarantined_syms = tuple(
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

    channel_rec: ChannelLedgerReconciliation | None = None
    if (
        channel_data_root is not None
        and channel_broker_account_token is not None
        and ledger.environment in {"paper", "live"}
    ):
        channel_rec = reconcile_channel_execution_ledger(
            channel_data_root,
            channel_broker_account_token,
            mode=ledger.environment,
            fills=channel_fills,
            positions=channel_positions,
        )

    clean_for_attr = (
        conservation_ok
        and broker_report.is_clean
        and uncertain_orders == 0
        and not quarantined_syms
    )
    attribution = build_attribution_breakdown(
        path, aid, reconciliation_clean=clean_for_attr
    )

    return EntitySubAccountReconciliation(
        account_id=aid,
        environment=ledger.environment,
        currency=ledger.currency,
        verified_capital=ledger.verified_capital,
        sub_accounts_cash_plus_cost=sub_sum,
        unallocated_cash=ledger.unallocated_cash,
        external_unassigned_cash_plus_cost=ext_sum,
        entity_cash_plus_cost=entity_total,
        conservation_holds=conservation_ok,
        broker_report=broker_report,
        open_parent_orders=open_parents,
        uncertain_disconnected_orders=uncertain_orders,
        quarantined_symbols=quarantined_syms,
        attribution=attribution,
        channel_ledger=channel_rec,
    )


def reconcile_data_root_subaccounts(
    data_root: Path | str,
    broker_facts_by_account: Mapping[str, Mapping[str, object]],
    *,
    persist_status: bool = True,
    now_ns: int | None = None,
) -> dict[str, EntitySubAccountReconciliation]:
    """Reconcile all Paper & Live entity accounts stored under $FERTILE_DATA_ROOT."""
    db_path = default_subaccounts_db_path(data_root, create_dir=False)
    if not db_path.exists():
        return {}
    facts = require_mapping(broker_facts_by_account, field="broker_facts_by_account")
    results: dict[str, EntitySubAccountReconciliation] = {}
    for raw_aid, item in sorted(facts.items()):
        aid = validate_account_alias(raw_aid)
        entry = require_mapping(item, field=f"broker_facts[{aid}]")
        results[aid] = reconcile_subaccount_entity(
            db_path,
            aid,
            broker_cash=entry["broker_cash"],
            broker_positions=require_mapping(
                entry.get("broker_positions", {}),
                field=f"broker_facts[{aid}].broker_positions",
            ),
            broker_cost_basis=entry.get("broker_cost_basis"),
            persist_status=persist_status,
            channel_data_root=(
                data_root
                if entry.get("channel_broker_account_token") is not None
                else None
            ),
            channel_broker_account_token=(
                None
                if entry.get("channel_broker_account_token") is None
                else str(entry["channel_broker_account_token"])
            ),
            channel_fills=entry.get("channel_fills", ()),
            channel_positions=entry.get("channel_positions", ()),
            now_ns=now_ns,
        )
    return results


__all__ = [
    "AttributionBucketSummary",
    "ChannelLedgerReconciliation",
    "EntitySubAccountReconciliation",
    "ORDERED_ATTRIBUTION_BUCKETS",
    "build_attribution_breakdown",
    "reconcile_channel_execution_ledger",
    "reconcile_data_root_subaccounts",
    "reconcile_subaccount_entity",
]
