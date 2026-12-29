"""One local execution owner. Persist authorization, order risk and acknowledgments.

Only a terminal venue event releases a reservation. The ledger is an in-memory
projection: after a crash reconcile positions and outstanding orders before
explicitly arming each member and group again.
"""

from collections import defaultdict
from contextlib import ExitStack, contextmanager
from dataclasses import asdict, dataclass, fields, replace
from decimal import Decimal, localcontext
from functools import lru_cache
import json
import os
from pathlib import Path
import sqlite3
import stat
from threading import RLock

from ..core.web3_types import AccountSlotId, Web3RiskError
from ..domain.accounting import fmt
from ..domain.cross_account_group import CrossAccountRiskProfile, StrategyAccountGroup
from ..domain.subaccount_ledger import (
    LEDGER_CONTEXT,
    ZERO,
    LedgerError,
    exact_bool,
    exact_decimal,
    exact_int,
    validate_ref,
)

_SCHEMA = """
CREATE TABLE IF NOT EXISTS controls (
  scope TEXT, target_id TEXT, binding TEXT NOT NULL, execution_enabled INTEGER NOT NULL DEFAULT 0,
  PRIMARY KEY(scope,target_id));
CREATE TABLE IF NOT EXISTS members (
  slot_id TEXT PRIMARY KEY, group_id TEXT NOT NULL);
CREATE TABLE IF NOT EXISTS fences (
  scope TEXT, target_id TEXT, operator TEXT, reason TEXT, triggered_at_ns INTEGER,
  PRIMARY KEY(scope,target_id));
CREATE TABLE IF NOT EXISTS risk_state (
  group_id TEXT PRIMARY KEY, peak_usd TEXT NOT NULL, exposed_since INTEGER);
CREATE TABLE IF NOT EXISTS reservations (
  order_id TEXT PRIMARY KEY, group_id TEXT NOT NULL, market TEXT NOT NULL,
  ticket TEXT NOT NULL, created_ns INTEGER NOT NULL, terminal TEXT);
CREATE INDEX IF NOT EXISTS active_orders ON reservations(group_id) WHERE terminal IS NULL;
CREATE INDEX IF NOT EXISTS active_market_orders ON reservations(market) WHERE terminal IS NULL;
CREATE TABLE IF NOT EXISTS fills (
  order_id TEXT, fill_id TEXT, facts TEXT NOT NULL, PRIMARY KEY(order_id,fill_id));
CREATE TABLE IF NOT EXISTS web3_risk_audit_log (
  id INTEGER PRIMARY KEY, group_id TEXT, now_ns INTEGER, action TEXT, code TEXT, payload TEXT);
CREATE TRIGGER IF NOT EXISTS audit_no_update BEFORE UPDATE ON web3_risk_audit_log
BEGIN SELECT RAISE(ABORT,'immutable audit'); END;
CREATE TRIGGER IF NOT EXISTS audit_no_delete BEFORE DELETE ON web3_risk_audit_log
BEGIN SELECT RAISE(ABORT,'immutable audit'); END;
"""


def _json(obj):
    return json.dumps(
        obj, default=str, sort_keys=True, separators=(",", ":"), allow_nan=False
    )


def _ns(value):
    return exact_int(value, min_value=0, max_value=2**63 - 1)


@dataclass(frozen=True)
class Web3Order:
    """A limit order in contracts. Maker is post-only, otherwise IOC."""

    order_id: str
    slot_id: str
    side: str
    price: Decimal
    qty: Decimal
    observed_ns: int
    post_only: bool = False
    reduce_only: bool = False

    def __post_init__(self):
        validate_ref(self.order_id)
        AccountSlotId(self.slot_id)
        if self.side not in ("buy", "sell"):
            raise Web3RiskError("invalid_side")
        for field in ("price", "qty"):
            value = exact_decimal(
                getattr(self, field), allow_negative=False, allow_zero=False
            )
            object.__setattr__(self, field, value)
        _ns(self.observed_ns)
        exact_bool(self.post_only)
        exact_bool(self.reduce_only)

    @property
    def signed_qty(self):
        return self.qty if self.side == "buy" else self.qty.copy_negate()


def _market(slot):
    return _json([*slot.venue_product.market_key, slot.spec.instrument_id])


@lru_cache(maxsize=128)
def _profile_digest(profile: CrossAccountRiskProfile):
    # The entire frozen profile is the key. Never cache authorization, group
    # membership or a binding by its mutable group identifier.
    return profile.digest


def _binding(group):
    return _json([group.archetype, sorted(group.slots), _profile_digest(group.profile)])


def _slot_binding(slot):
    # CryptoInstrumentSpec contains only immutable scalar fields.
    spec = {f.name: getattr(slot.spec, f.name) for f in fields(slot.spec)}
    return _json([slot.environment, spec, slot.configured_leverage])


class Web3ExecutionGate:
    def __init__(self, path: str | Path):
        path = Path(path).absolute()
        if path.resolve() != path:
            raise Web3RiskError("unsafe_gate_path")
        fd = os.open(
            path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600
        )
        try:
            s = os.fstat(fd)
            if (
                not stat.S_ISREG(s.st_mode)
                or s.st_nlink != 1
                or s.st_uid != os.getuid()
                or stat.S_IMODE(s.st_mode) != 0o600
            ):
                raise Web3RiskError("unsafe_gate_file")
        finally:
            os.close(fd)
        self._lock = RLock()
        self._groups: dict[str, StrategyAccountGroup] = {}
        self._db = sqlite3.connect(path, isolation_level=None, check_same_thread=False)
        try:
            if self._db.execute("PRAGMA journal_mode=WAL").fetchone()[0] != "wal":
                raise Web3RiskError("wal_unavailable")
            self._db.execute("PRAGMA synchronous=FULL")
            self._db.executescript(_SCHEMA)
            self.recover_on_startup()
        except BaseException:
            self.close()
            raise

    def close(self):
        with self._lock:
            self._db.close()

    @contextmanager
    def _transaction(self):
        with self._lock, localcontext(LEDGER_CONTEXT), self._db:
            self._db.execute("BEGIN IMMEDIATE")
            yield

    @contextmanager
    def _posting(self):
        # Checkpoints must cover the SQLite commit itself, under the same lock.
        with self._lock, ExitStack() as checkpoints, self._transaction():
            yield checkpoints

    def _audit(self, group_id, now_ns, action, code, **payload):
        self._db.execute(
            "INSERT INTO web3_risk_audit_log(group_id,now_ns,action,code,payload) VALUES(?,?,?,?,?)",
            (group_id, _ns(now_ns), action, code, _json(payload)),
        )

    def recover_on_startup(self):
        import time

        with self._transaction():
            self._db.execute("UPDATE controls SET execution_enabled=0")
            self._audit("*", time.time_ns(), "startup", "execution_disabled")

    def _register(self, scope, target_id, binding):
        row = self._db.execute(
            "SELECT binding FROM controls WHERE scope=? AND target_id=?",
            (scope, target_id),
        ).fetchone()
        if row and row[0] != binding:
            raise Web3RiskError("binding_changed")
        self._db.execute(
            "INSERT OR IGNORE INTO controls(scope,target_id,binding) VALUES(?,?,?)",
            (scope, target_id, binding),
        )

    def register_slot(self, slot):
        with self._transaction():
            self._register("slot", slot.slot_id, _slot_binding(slot))

    def register_group(self, group: StrategyAccountGroup):
        gid = group.group_id
        with self._lock:
            if gid in self._groups and self._groups[gid] is not group:
                raise Web3RiskError("binding_changed")
            with self._transaction():
                self._register("group", gid, _binding(group))
                for sid, slot in group.slots.items():
                    self._register("slot", sid, _slot_binding(slot))
                    row = self._db.execute(
                        "SELECT group_id FROM members WHERE slot_id=?", (sid,)
                    ).fetchone()
                    if row and row[0] != gid:
                        raise Web3RiskError("slot_already_bound")
                    self._db.execute(
                        "INSERT OR IGNORE INTO members VALUES(?,?)", (sid, gid)
                    )
                capital = sum(
                    (slot.initial_cash for slot in group.slots.values()), ZERO
                )
                self._db.execute(
                    "INSERT OR IGNORE INTO risk_state VALUES(?,?,NULL)",
                    (gid, str(capital)),
                )
            self._groups[gid] = group

    def _control(self, scope, target_id):
        row = self._db.execute(
            "SELECT execution_enabled, binding FROM controls WHERE scope=? AND target_id=?",
            (scope, target_id),
        ).fetchone()
        if not row:
            raise Web3RiskError("unknown_control")
        return row

    def execution_enabled(self, scope, target_id):
        with self._lock:
            return bool(self._control(scope, target_id)[0])

    def _switch(self, scope, target, enabled, operator, reason, now_ns):
        exact_bool(enabled)
        with self._transaction():
            self._control(scope, target)
            self._db.execute(
                "UPDATE controls SET execution_enabled=? WHERE scope=? AND target_id=?",
                (enabled, scope, target),
            )
            self._audit(
                target,
                now_ns,
                "set_execution",
                "enabled" if enabled else "execution_disabled",
                scope=scope,
                operator=validate_ref(operator),
                reason=_reason(reason),
            )

    def set_slot_execution_enabled(self, slot_id, enabled, operator, reason, now_ns):
        self._switch("slot", slot_id, enabled, operator, reason, now_ns)

    def set_group_execution_enabled(self, group_id, enabled, operator, reason, now_ns):
        self._switch("group", group_id, enabled, operator, reason, now_ns)

    def _fence(self, scope, target_id, operator, reason, now_ns, *, stop):
        with self._transaction():
            if (scope, target_id) != ("global", "*"):
                self._control(scope, target_id)
            self._audit(
                target_id,
                now_ns,
                "stop_new_orders" if stop else "clear_stop_new_orders",
                "ok",
                scope=scope,
                operator=validate_ref(operator),
                reason=_reason(reason),
            )
            if not stop:
                self._db.execute(
                    "DELETE FROM fences WHERE scope=? AND target_id=?",
                    (scope, target_id),
                )
                return ()
            self._db.execute(
                "INSERT OR IGNORE INTO fences VALUES(?,?,?,?,?)",
                (scope, target_id, operator, reason, now_ns),
            )
            rows = self._db.execute(
                """SELECT ticket FROM reservations WHERE terminal IS NULL AND
                (?='global' OR (?='group' AND group_id=?) OR
                (?='slot' AND group_id IN (SELECT group_id FROM members WHERE slot_id=?))) ORDER BY rowid""",
                (scope, scope, target_id, scope, target_id),
            )
            return tuple(Web3Order(**json.loads(row[0])) for row in rows)

    def stop_new_orders(self, scope, target_id, operator, reason, now_ns):
        return self._fence(scope, target_id, operator, reason, now_ns, stop=True)

    def clear_stop_new_orders(self, scope, target_id, operator, reason, now_ns):
        return self._fence(scope, target_id, operator, reason, now_ns, stop=False)

    def is_fenced(self, group):
        with self._lock:
            return bool(
                self._db.execute(
                    """SELECT 1 FROM fences WHERE scope='global' OR (scope='group' AND target_id=?)
                 OR (scope='slot' AND target_id IN (SELECT slot_id FROM members WHERE group_id=?))""",
                    (group.group_id, group.group_id),
                ).fetchone()
            )

    def pending(self, group) -> tuple[Web3Order, ...]:
        with self._lock:
            rows = self._db.execute(
                "SELECT ticket FROM reservations WHERE group_id=? AND terminal IS NULL ORDER BY rowid",
                (group.group_id,),
            )
            return tuple(Web3Order(**json.loads(row[0])) for row in rows)

    def _check_controls(self, group):
        if self._groups.get(group.group_id) is not group:
            raise Web3RiskError("unknown_group")
        controls = [("group", group.group_id, _binding(group))]
        controls.extend(
            ("slot", sid, _slot_binding(slot)) for sid, slot in group.slots.items()
        )
        for scope, target, digest in controls:
            enabled, binding = self._control(scope, target)
            if not enabled:
                raise Web3RiskError("execution_disabled")
            if digest != binding:
                raise Web3RiskError("binding_changed")
        if self.is_fenced(group):
            raise Web3RiskError("stop_new_orders")

    def _observe(self, group, now_ns):
        equity = group.equity_usd(_ns(now_ns))
        peak, since = self._db.execute(
            "SELECT peak_usd, exposed_since FROM risk_state WHERE group_id=?",
            (group.group_id,),
        ).fetchone()
        peak = max(Decimal(peak), equity)
        if not any(group.net_base_delta().values()):
            since = None
        elif since is None:
            since = now_ns
        self._db.execute(
            "UPDATE risk_state SET peak_usd=?,exposed_since=? WHERE group_id=?",
            (str(peak), since, group.group_id),
        )
        # No position yet: measure the hypothetical in-flight risk from the
        # first still-open reservation. Once filled the actual leg clock wins.
        if since is None:
            since = self._db.execute(
                "SELECT min(created_ns) FROM reservations WHERE group_id=? AND terminal IS NULL",
                (group.group_id,),
            ).fetchone()[0]
        return peak, equity, now_ns if since is None else since

    def preflight(self, group, now_ns):
        """For quote refresh/timer callbacks, including when no order is submitted."""
        _ns(now_ns)
        with self._transaction():
            self._check_controls(group)
            peak, equity, since = self._observe(group, now_ns)
            pending = self.pending(group)
        _drawdown(group, peak, equity)
        group.validate_exposure(now_ns, unhedged_since_ns=since)
        if pending:
            with localcontext(LEDGER_CONTEXT):
                self._check_exposure(group, pending, (), now_ns, since)

    def reserve_maker_quotes(self, group, orders, now_ns):
        return self._reserve(group, tuple(orders), now_ns, "maker")

    def reserve_hedge_leg(self, group, order, now_ns):
        return self._reserve(group, (order,), now_ns, "hedge")

    def reserve_paired_legs(self, group, orders, now_ns):
        return self._reserve(group, tuple(orders), now_ns, "paired")

    def _reserve(self, group, orders, now_ns, mode):
        _ns(now_ns)
        failure = None
        with self._transaction():
            try:
                self._check_controls(group)
                peak, equity, since = self._observe(group, now_ns)
                if not all(o.reduce_only for o in orders):
                    _drawdown(group, peak, equity)
                self._check_batch(group, orders, now_ns, mode, since)
            except (LedgerError, Web3RiskError) as exc:
                failure = Web3RiskError(exc.code)
            tickets = [asdict(o) for o in orders]
            if failure is None:
                self._db.executemany(
                    "INSERT INTO reservations VALUES(?,?,?,?,?,NULL)",
                    [
                        (
                            o.order_id,
                            group.group_id,
                            _market(group.slots[o.slot_id]),
                            _json(ticket),
                            now_ns,
                        )
                        for o, ticket in zip(orders, tickets, strict=True)
                    ],
                )
            self._audit(
                group.group_id,
                now_ns,
                mode,
                failure.code if failure else "allowed",
                orders=tickets,
                profile=_profile_digest(group.profile),
            )
        if failure is not None:
            raise failure
        return orders

    def _check_batch(self, group, orders, now_ns, mode, since):
        if (
            not orders
            or (mode == "maker" and not all(o.post_only for o in orders))
            or (mode == "hedge" and orders[0].post_only)
            or (mode == "paired" and len({o.slot_id for o in orders}) < 2)
        ):
            raise Web3RiskError("invalid_batch")
        existing = self.pending(group)
        by_id = {o.order_id: o for o in existing}
        seen = set()
        markets = {}
        for order in orders:
            if (
                order.order_id in seen
                or self._db.execute(
                    "SELECT 1 FROM reservations WHERE order_id=?", (order.order_id,)
                ).fetchone()
            ):
                raise Web3RiskError("duplicate_order")
            seen.add(order.order_id)
            if order.slot_id not in group.slots:
                raise Web3RiskError("unknown_slot")
            if not 0 <= now_ns - order.observed_ns <= group.profile.max_quote_age_ns:
                raise Web3RiskError("stale_quote")
            slot = group.slots[order.slot_id]
            slot.spec.validate_price_and_qty(order.price, order.qty)
            market = _market(slot)
            if market not in markets:
                # STP spans every group on this market. Reuse the local
                # exposure snapshot and include prior legs in the same batch.
                best = markets[market] = {}
                for ref, ticket in self._db.execute(
                    "SELECT order_id,ticket FROM reservations WHERE market=? AND terminal IS NULL",
                    (market,),
                ):
                    _update_best(
                        best, by_id.get(ref) or Web3Order(**json.loads(ticket))
                    )
            best = markets[market]
            buy = order.side == "buy"
            opposite = best.get("sell" if buy else "buy")
            if opposite is not None and (
                order.price >= opposite if buy else order.price <= opposite
            ):
                raise Web3RiskError("self_trade_prevention_blocked")
            _update_best(best, order)
        all_orders = existing + orders
        for sid in {o.slot_id for o in orders}:
            _check_margin(
                group.slots[sid],
                [o for o in all_orders if o.slot_id == sid],
                orders,
                group.reduce_only_warning,
            )
        if mode == "paired":
            paired = defaultdict(Decimal)
            for o in orders:
                spec = group.slots[o.slot_id].spec
                paired[spec.base_asset] += o.signed_qty * spec.contract_multiplier
            if any(paired.values()):
                raise Web3RiskError("unbalanced_pair")
        self._check_exposure(group, all_orders, orders, now_ns, since)

    @staticmethod
    def _check_exposure(group, all_orders, orders, now_ns, since):
        prices = {}
        reserved = defaultdict(Decimal)
        sides = {"buy": defaultdict(Decimal), "sell": defaultdict(Decimal)}
        for o in all_orders:
            delta = o.signed_qty * group.slots[o.slot_id].spec.contract_multiplier
            reserved[o.slot_id] += delta
            sides[o.side][o.slot_id] += delta
            prices[o.slot_id] = max(prices.get(o.slot_id, ZERO), o.price)
        group.validate_exposure(
            now_ns, reserved, unhedged_since_ns=since, prices=prices
        )
        # Each asset can independently fill neither side, all buys, or all
        # sells. Absolute exposure is convex, so no partial fill is worse.
        outcomes = ({}, sides["buy"], sides["sell"])
        deltas = [group.net_base_delta(outcome) for outcome in outcomes]
        worst = {
            asset: max(range(len(outcomes)), key=lambda i: abs(deltas[i][asset]))
            for asset in deltas[0]
        }
        # Allow real reductions of an existing breach. The all-filled check
        # above still applies, and no asset may grow under any partial fill.
        if not any(worst.values()) and all(o.reduce_only for o in orders or all_orders):
            return
        reservation = {
            sid: outcomes[worst[slot.spec.base_asset]].get(sid, ZERO)
            for sid, slot in group.slots.items()
        }
        group.validate_exposure(
            now_ns, reservation, unhedged_since_ns=since, prices=prices
        )

    def release(self, group, order_id, now_ns, reason="canceled"):
        _ns(now_ns)
        with self._transaction():
            if self._groups.get(group.group_id) is not group:
                raise Web3RiskError("unknown_group")
            updated = self._db.execute(
                "UPDATE reservations SET terminal=? WHERE group_id=? AND order_id=? AND terminal IS NULL",
                (_reason(reason), group.group_id, order_id),
            )
            if updated.rowcount:
                self._audit(
                    group.group_id, now_ns, "release", reason, order_id=order_id
                )
            return bool(updated.rowcount)

    def lookup_order(self, group, order_id):
        """Keep terminal tickets addressable for duplicates and late executions."""
        with self._lock:
            if self._groups.get(group.group_id) is not group:
                raise Web3RiskError("unknown_group")
            row = self._db.execute(
                "SELECT ticket,terminal FROM reservations WHERE group_id=? AND order_id=?",
                (group.group_id, order_id),
            ).fetchone()
            if row is None:
                raise Web3RiskError("unknown_order")
            return Web3Order(**json.loads(row[0])), row[1]

    def check_dispatch(self, group, order):
        """Reentrant callbacks may have canceled a later leg of the batch."""
        with self._lock:
            self._check_controls(group)
            reserved, terminal = self.lookup_order(group, order.order_id)
            if terminal is not None or reserved != order:
                raise Web3RiskError("reservation_changed")

    def record_funding(
        self,
        group,
        slot_id,
        settlement_id,
        at_ms,
        position_qty,
        mark_price,
        funding_rate,
        now_ns,
    ):
        _ns(now_ns)
        with self._posting() as checkpoints:
            if (
                self._groups.get(group.group_id) is not group
                or slot_id not in group.slots
            ):
                raise Web3RiskError("unknown_slot")
            slot = group.slots[slot_id]
            replay = settlement_id in slot.funding_settlements
            checkpoints.enter_context(slot.posting_checkpoint())
            amount = slot.record_funding_settlement(
                settlement_id,
                at_ms,
                slot.spec.instrument_id,
                position_qty,
                mark_price,
                funding_rate,
            )
            if not replay:
                self._audit(
                    group.group_id,
                    now_ns,
                    "funding",
                    "ok",
                    slot_id=slot_id,
                    settlement_id=settlement_id,
                    settlement=asdict(slot.funding_settlements[settlement_id]),
                )
            return amount

    def record_fill(self, group, order_id, fill_id, qty, price, now_ns, fee=None):
        """Apply once, even when fills are replayed after cancel or a restart."""
        qty, price = (
            exact_decimal(x, allow_negative=False, allow_zero=False)
            for x in (qty, price)
        )
        if fee is not None:
            fee = exact_decimal(fee)
        _ns(now_ns)
        validate_ref(fill_id)
        with self._posting() as checkpoints:
            if self._groups.get(group.group_id) is not group:
                raise Web3RiskError("unknown_group")
            row = self._db.execute(
                "SELECT ticket,terminal FROM reservations WHERE group_id=? AND order_id=?",
                (group.group_id, order_id),
            ).fetchone()
            if not row:
                raise Web3RiskError("unknown_order")
            facts = _json([fmt(qty), fmt(price), fmt(fee)])
            saved = self._db.execute(
                "SELECT facts FROM fills WHERE order_id=? AND fill_id=?",
                (order_id, fill_id),
            ).fetchone()
            if saved:
                if saved[0] != facts:
                    raise Web3RiskError("conflicting_fill")
                return False
            order = Web3Order(**json.loads(row[0]))
            if (
                row[1] == "filled"
                or qty > order.qty
                or (price > order.price if order.side == "buy" else price < order.price)
            ):
                raise Web3RiskError("inconsistent_fill")
            left = order.qty - qty
            self._db.execute(
                "INSERT INTO fills VALUES(?,?,?)", (order_id, fill_id, facts)
            )
            self._db.execute(
                "UPDATE reservations SET ticket=?,terminal=? WHERE order_id=?",
                (
                    _json(asdict(replace(order, qty=left))) if left else row[0],
                    row[1] if left else "filled",
                    order_id,
                ),
            )
            self._audit(
                group.group_id,
                now_ns,
                "fill",
                "ok",
                order_id=order_id,
                fill_id=fill_id,
                facts=facts,
            )
            slot = group.slots[order.slot_id]
            checkpoints.enter_context(slot.posting_checkpoint(include_fills=True))
            slot.record_fill(
                order.side,
                qty,
                price,
                maker=order.post_only,
                fee=fee,
                at_ms=max(1, now_ns // 1_000_000),
            )
            self._db.execute(
                """UPDATE risk_state SET exposed_since=CASE WHEN ? THEN coalesce(exposed_since,?)
                   ELSE NULL END WHERE group_id=?""",
                (any(group.net_base_delta().values()), now_ns, group.group_id),
            )
            return True


def _update_best(best, order):
    improve = max if order.side == "buy" else min
    best[order.side] = improve(order.price, best.get(order.side, order.price))


def _reason(reason):
    if not isinstance(reason, str) or not reason.strip() or len(reason) > 256:
        raise Web3RiskError("invalid_reason")
    return reason


def _drawdown(group, peak, equity):
    with localcontext(LEDGER_CONTEXT):
        if (
            equity <= 0
            or (peak - equity) * 10_000 > peak * group.profile.max_drawdown_bps
        ):
            raise Web3RiskError("max_drawdown_breached")


def _check_margin(slot, outstanding, new_orders, warning):
    spec = slot.spec
    # Reserve separately for both possible directions, ignoring rebates and
    # any proceeds expected from other pending trades.
    for direction in ("buy", "sell"):
        same = [o for o in outstanding if o.side == direction]
        if not same:
            continue
        closing = max(
            ZERO, slot.position_qty if direction == "sell" else -slot.position_qty
        )
        volume = sum((o.qty for o in same), ZERO)
        opening = max(ZERO, volume - closing)
        if not opening:
            continue
        additions = [o for o in same if o in new_orders]
        if not additions:
            continue
        if warning or any(o.reduce_only for o in additions):
            raise Web3RiskError("reduce_only_warning")
        if not spec.venue_product.is_perpetual and direction == "sell":
            raise Web3RiskError("spot_short_forbidden")
        # Never assume that the most expensive order will close the position
        # first. Charge all positive commissions and reserve for the worst fill.
        fees = sum(
            (
                max(ZERO, spec.maker_fee_rate if o.post_only else spec.taker_fee_rate)
                * o.qty
                * o.price
                for o in same
            ),
            ZERO,
        )
        price = max(o.price for o in same)
        margin = opening * price / slot.configured_leverage
        if spec.venue_product.is_perpetual and slot.mark_price:
            mark = slot.mark_price
            loss = sum((max(ZERO, (o.price - mark) * o.signed_qty) for o in same), ZERO)
            margin = max(margin, opening * mark / slot.configured_leverage + loss)
        needed = spec.contract_multiplier * (margin + fees)
        if needed > slot.available_margin:
            raise Web3RiskError("insufficient_margin")
