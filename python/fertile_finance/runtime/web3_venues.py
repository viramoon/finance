"""ClientId-only dispatch and deterministic, event-clock-driven continuity checks."""

from __future__ import annotations

from dataclasses import dataclass
from importlib import import_module
from types import MappingProxyType
from typing import Protocol

from ..core.web3_types import (
    AccountSlotId,
    Web3Environment,
    Web3RiskError,
    Web3VenueProduct,
)
from ..data_layer.web3_credentials import Web3SlotCredentials
from ..domain.subaccount_ledger import exact_bool, exact_int
from .web3_execution_gate import Web3Order


def _ns(value):
    return exact_int(value, min_value=0, max_value=2**63 - 1)


def _native(module):
    return import_module("nautilus_trader." + module)


def _make_client(credentials, *, loop, msgbus, cache, clock):
    """Use the pinned factories directly. Never pass a secret through node config logging."""
    c = credentials
    if c.environment not in (Web3Environment.TESTNET, Web3Environment.LIVE):
        raise Web3RiskError("network_environment_forbidden")
    testnet = c.environment == Web3Environment.TESTNET
    product = c.venue_product
    try:
        if product.market_key[0] == "hyperliquid":
            env = _native("core.nautilus_pyo3").HyperliquidEnvironment
            types = _native("adapters.hyperliquid.enums").HyperliquidProductType
            config = _native("adapters.hyperliquid.config").HyperliquidExecClientConfig(
                account_address=c.account_address,
                private_key=c.agent_private_key,
                include_builder_attribution=False,
                environment=env.TESTNET if testnet else env.MAINNET,
                product_types=(types.PERP if product.is_perpetual else types.SPOT,),
            )
            factory = _native(
                "adapters.hyperliquid.factories"
            ).HyperliquidLiveExecClientFactory
        else:
            enums = _native("adapters.binance.common.enums")
            types = enums.BinanceAccountType
            env = enums.BinanceEnvironment
            config = _native("adapters.binance.config").BinanceExecClientConfig(
                api_key=c.api_key,
                api_secret=c.api_secret,
                account_type=types.USDT_FUTURES if product.is_perpetual else types.SPOT,
                environment=env.TESTNET if testnet else env.LIVE,
            )
            factory = _native("adapters.binance.factories").BinanceLiveExecClientFactory
        return factory.create(
            loop=loop,
            name=str(c.slot_id),
            config=config,
            msgbus=msgbus,
            cache=cache,
            clock=clock,
        )
    except Exception:
        raise Web3RiskError("client_assembly_failed") from None


def register_slot_clients(engine, clients, *, venue_factory=None):
    """Register on a dedicated engine with no fallback or physical venue route.

    register_venue_routing also registers the client in v1.231.0. The private
    routing map is never edited. Orders keep the real instrument venue.
    """
    if engine.default_client is not None or engine.registered_clients or not clients:
        raise Web3RiskError("dedicated_execution_engine_required")
    venue_factory = venue_factory or _native("model.identifiers").Venue
    aliases = {}
    for sid, client in clients.items():
        alias = venue_factory("SLOT_" + AccountSlotId(sid).upper())
        if (
            str(client.id) != sid
            or client.account_id.get_issuer() != sid
            or alias == client.venue
        ):
            raise Web3RiskError("client_binding_mismatch")
        aliases[sid] = alias
    for sid, client in clients.items():
        engine.register_venue_routing(client, aliases[sid])
    if {str(cid) for cid in engine.registered_clients} != set(clients):
        raise Web3RiskError("client_registration_failed")


class _NautilusOrders:
    """One distinct strategy identity per slot prevents native NETTING collisions."""

    def __init__(self, strategies, instruments):
        self.strategies = dict(strategies)
        self.instruments = dict(instruments)
        if len({s.id for s in strategies.values()}) != len(strategies):
            raise Web3RiskError("duplicate_strategy_id")

    def submit(self, order, *, client_id):
        strategy = self.strategies[order.slot_id]
        enums = _native("model.enums")
        obj = _native("model.objects")
        ids = _native("model.identifiers")
        price = obj.Price.from_str(format(order.price, "f"))
        quantity = obj.Quantity.from_str(format(order.qty, "f"))
        if price.as_decimal() != order.price or quantity.as_decimal() != order.qty:
            raise Web3RiskError("native_precision_loss")
        native = strategy.order_factory.limit(
            instrument_id=self.instruments[order.slot_id],
            order_side=enums.OrderSide.BUY
            if order.side == "buy"
            else enums.OrderSide.SELL,
            quantity=quantity,
            price=price,
            time_in_force=enums.TimeInForce.GTC
            if order.post_only
            else enums.TimeInForce.IOC,
            post_only=order.post_only,
            reduce_only=order.reduce_only,
            client_order_id=ids.ClientOrderId(order.order_id),
        )
        strategy.submit_order(native, client_id=client_id)

    def cancel(self, order, *, client_id):
        strategy = self.strategies[order.slot_id]
        cid = _native("model.identifiers").ClientOrderId(order.order_id)
        native = strategy.cache.order(cid)
        if (
            native is None
            or native.strategy_id != strategy.id
            or native.instrument_id != self.instruments[order.slot_id]
        ):
            raise Web3RiskError("unreconciled_order")
        strategy.cancel_order(native, client_id=client_id)

    def cancel_all(self, *, client_id):
        sid = str(client_id)
        self.strategies[sid].cancel_all_orders(
            self.instruments[sid], client_id=client_id
        )


@dataclass(frozen=True)
class ReplayClientId:
    """Only for injected, network-free transports."""

    value: str

    def __str__(self):
        return self.value


class NautilusSlotRouter:
    def __init__(
        self,
        group,
        gate,
        credentials,
        transport,
        *,
        binance_probe=None,
        client_id_factory=ReplayClientId,
        clock=None,
    ):
        self.group = group
        self.gate = gate
        self.transport = transport
        self.clock = clock
        self.order_sequence = 0
        self.supervisor: DeadMansSwitchSupervisor | None = None
        identifiers = {}
        wallets = set()
        for c in credentials:
            if not isinstance(c, Web3SlotCredentials):
                raise Web3RiskError("unverified_credentials")
            sid = AccountSlotId(c.slot_id)
            slot = group.slots.get(sid)
            if (
                not slot
                or sid in identifiers
                or c.environment != slot.environment
                or c.venue_product != slot.spec.venue_product
            ):
                raise Web3RiskError("client_binding_mismatch")
            if c.venue_product.market_key[0] == "binance":
                if binance_probe is None:
                    raise Web3RiskError("binance_permissions_required")
                try:
                    payload = binance_probe(c)
                except Exception:
                    raise Web3RiskError("binance_probe_failed") from None
                c.verify_binance_restrictions(payload, require_trading=True)
                identity = (c.venue_product, c.api_key)
            else:
                identity = (c.venue_product, str(c.account_address).lower())
            if identity in wallets:
                raise Web3RiskError("duplicate_slot_account")
            wallets.add(identity)
            client_id = client_id_factory(str(sid))
            if str(client_id) != sid:
                raise Web3RiskError("client_binding_mismatch")
            identifiers[sid] = client_id
        self.client_ids = MappingProxyType(identifiers)
        if set(self.client_ids) != set(group.slots):
            raise Web3RiskError("incomplete_slot_configuration")
        gate.register_group(group)

    @classmethod
    def for_nautilus(
        cls,
        group,
        gate,
        credentials,
        *,
        engine,
        strategies,
        instruments,
        loop,
        msgbus,
        cache,
        clock,
        binance_probe=None,
    ):
        """Pass explicit native InstrumentIds, since F3 identifiers can differ."""
        if not _native("model.objects").HIGH_PRECISION:
            raise Web3RiskError("high_precision_required")
        if set(strategies) != set(group.slots) or set(instruments) != set(group.slots):
            raise Web3RiskError("incomplete_slot_configuration")
        for sid, instrument in instruments.items():
            venue = group.slots[sid].venue_product.market_key[0].upper()
            if str(instrument.venue) != venue:
                raise Web3RiskError("instrument_venue_mismatch")
        credentials = tuple(credentials)
        router = cls(
            group,
            gate,
            credentials,
            _NautilusOrders(strategies, instruments),
            binance_probe=binance_probe,
            client_id_factory=_native("model.identifiers").ClientId,
            clock=clock,
        )
        clients = {
            c.slot_id: _make_client(
                c, loop=loop, msgbus=msgbus, cache=cache, clock=clock
            )
            for c in credentials
        }
        register_slot_clients(engine, clients)
        return router

    def _client(self, sid):
        if sid not in self.client_ids:
            raise Web3RiskError("unknown_slot")
        return self.client_ids[sid]

    def _check(self, sid, order):
        self._client(sid)
        if not isinstance(order, Web3Order) or order.slot_id != sid:
            raise Web3RiskError("client_binding_mismatch")

    def submit_order_for_slot(self, slot_id, order, now_ns):
        self._check(slot_id, order)
        return self.submit_batch((order,), now_ns)

    def submit_batch(self, orders, now_ns, *, paired=False):
        _ns(now_ns)
        exact_bool(paired)
        orders = tuple(orders)
        for o in orders:
            self._check(o.slot_id, o)
        if self.supervisor:
            self.supervisor.before_submit(orders, now_ns)
        elif isinstance(self.transport, _NautilusOrders):
            raise Web3RiskError("supervisor_required")
        if paired:
            self.gate.reserve_paired_legs(self.group, orders, now_ns)
        elif orders and all(o.post_only for o in orders):
            self.gate.reserve_maker_quotes(self.group, orders, now_ns)
        elif len(orders) == 1:
            self.gate.reserve_hedge_leg(self.group, orders[0], now_ns)
        else:
            raise Web3RiskError("invalid_batch")
        dispatch_ns = now_ns
        for index, o in enumerate(orders):
            # Renewal and durable reservation can consume the entire quote
            # TTL. A previous send can synchronously trigger a disconnect.
            try:
                self.gate.check_dispatch(self.group, o)
                if self.clock is not None:
                    try:
                        dispatch_ns = _ns(self.clock.timestamp_ns())
                    except Exception:
                        raise Web3RiskError("clock_unavailable") from None
                if self.supervisor:
                    self.supervisor.check_dispatch(o, dispatch_ns)
                if dispatch_ns < now_ns or not (
                    0
                    <= dispatch_ns - o.observed_ns
                    <= self.group.profile.max_quote_age_ns
                ):
                    raise Web3RiskError("stale_quote")
            except Web3RiskError as exc:
                # The current leg has not reached the transport yet. Never
                # release an earlier leg just because this one was blocked.
                for unsent in orders[index:]:
                    self.gate.release(
                        self.group, unsent.order_id, dispatch_ns, "not_sent"
                    )
                if self.supervisor:
                    if not self.supervisor.paused:
                        self.supervisor.disconnect(o.slot_id, dispatch_ns, exc.code)
                else:
                    self.gate.stop_new_orders(
                        "group", self.group.group_id, "router", exc.code, dispatch_ns
                    )
                    self.cancel_all_quotes(dispatch_ns)
                raise
            try:
                self.transport.submit(o, client_id=self._client(o.slot_id))
            except Exception:
                # The attempted leg may already have reached the venue. Never
                # resend, or release it merely because the transport timed out.
                self.gate.stop_new_orders(
                    "group", self.group.group_id, "router", "send_unknown", dispatch_ns
                )
                for unsent in orders[index + 1 :]:
                    self.gate.release(
                        self.group, unsent.order_id, dispatch_ns, "not_sent"
                    )
                self.cancel_all_quotes(dispatch_ns)
                raise Web3RiskError("send_unknown") from None
        return orders

    def _pending(self, sid, order_id):
        self._client(sid)
        order, terminal = self.gate.lookup_order(self.group, order_id)
        if terminal is not None:
            raise Web3RiskError("unknown_order")
        self._check(sid, order)
        return order

    def cancel_order_for_slot(self, slot_id, order_id, now_ns):
        _ns(now_ns)
        order = self._pending(slot_id, order_id)
        acknowledged = self.transport.cancel(order, client_id=self._client(slot_id))
        if acknowledged is True:
            self.gate.release(self.group, order_id, now_ns)
            return True
        return False

    def modify_order_for_slot(self, slot_id, order_id, replacement, now_ns):
        """Cancel/replace only after terminal cancel. Async callers re-evaluate on ACK."""
        self._check(slot_id, replacement)
        old = self._pending(slot_id, order_id)
        if (
            old.side != replacement.side
            or not old.post_only
            or not replacement.post_only
            or order_id == replacement.order_id
        ):
            raise Web3RiskError("invalid_replacement")
        self.gate.preflight(self.group, now_ns)
        if not self.cancel_order_for_slot(slot_id, order_id, now_ns):
            return False
        self.submit_order_for_slot(slot_id, replacement, now_ns)
        return True

    def cancel_all_for_slot(self, slot_id, now_ns):
        _ns(now_ns)
        client = self._client(slot_id)
        pending = [o for o in self.gate.pending(self.group) if o.slot_id == slot_id]
        return self._cancel_all(client, pending, now_ns)

    def _cancel_all(self, client, pending, now_ns):
        if self.transport.cancel_all(client_id=client) is True:
            for o in pending:
                self.gate.release(self.group, o.order_id, now_ns)
            return True
        return False

    def cancel_all_quotes(self, now_ns):
        _ns(now_ns)
        failed = []
        pending = {}
        for order in self.gate.pending(self.group):
            pending.setdefault(order.slot_id, []).append(order)
        for sid, orders in sorted(pending.items()):
            if not any(o.post_only for o in orders):
                continue
            try:
                self._cancel_all(self._client(sid), orders, now_ns)
            except Exception:
                failed.append(sid)
        if failed:
            self.gate.stop_new_orders(
                "group", self.group.group_id, "router", "cancel_unknown", now_ns
            )
            raise Web3RiskError("cancel_unknown")


class DeadMansSwitchTransport(Protocol):
    def renew(self, slot_id: str, endpoint: str, payload: dict) -> bool:
        """Return True only after a bounded, authenticated venue acknowledgment."""
        ...


class DeadMansSwitchSupervisor:
    """Call on each stream event and from an independent periodic timer."""

    def __init__(
        self,
        router: NautilusSlotRouter,
        transport: DeadMansSwitchTransport,
        *,
        max_book_age_ns: int,
        interval_ns=10_000_000_000,
        window_ms=60_000,
        cancel_retry_ns=1_000_000_000,
    ):
        if router.supervisor is not None:
            raise Web3RiskError("duplicate_supervisor")
        self.max_book_age_ns = exact_int(max_book_age_ns, min_value=1)
        self.interval_ns = exact_int(interval_ns, min_value=1)
        self.cancel_retry_ns = exact_int(cancel_retry_ns, min_value=1)
        self._last_cancel_ns: int | None = None
        self.window_ms = exact_int(window_ms, min_value=5_001, max_value=120_000)
        if self.window_ms * 1_000_000 <= self.interval_ns:
            raise Web3RiskError("unsafe_renewal_window")
        self.router = router
        self.transport = transport
        self.group = router.group
        self.gate = router.gate
        self.books: dict[str, int] = {}
        self.renewed: dict[str, int] = {}
        self.paused = False
        self._gap_at = -1
        router.supervisor = self

    def on_book(self, slot_id, observed_ns, *, snapshot=True):
        self.router._client(slot_id)
        _ns(observed_ns)
        exact_bool(snapshot)
        if observed_ns < max(self._gap_at, self.books.get(slot_id, 0)):
            return
        if snapshot or slot_id in self.books:
            self.books[slot_id] = observed_ns

    def on_frame(self, frame):
        for sid, slot in self.group.slots.items():
            if (
                slot.spec.instrument_id != frame.instrument_id
                or slot.venue_product != frame.venue_product
            ):
                continue
            if frame.kind in ("gap", "reset") or (
                frame.kind == "status" and frame.reason != "connected"
            ):
                self.disconnect(sid, frame.observed_ns, frame.reason or frame.kind)
                break
            if frame.kind in ("snapshot", "delta", "depth", "book"):
                if not frame.bids or not frame.asks:
                    self.disconnect(sid, frame.observed_ns, "empty_book")
                    break
                self.on_book(sid, frame.observed_ns, snapshot=frame.kind == "snapshot")

    def _pause(self, now_ns):
        self.paused = True
        self._gap_at = max(self._gap_at, now_ns)
        self.books.clear()
        self.renewed.clear()

    def disconnect(self, slot_id, now_ns, reason="disconnected"):
        self.router._client(slot_id)
        self._pause(_ns(now_ns))
        self.gate.stop_new_orders("slot", slot_id, "supervisor", reason, now_ns)
        self._cancel_paused(now_ns)

    def _cancel_paused(self, now_ns):
        # An asynchronous cancel leaves reservations live until the venue ACK.
        # A burst of data callbacks must not amplify into a burst of cancels.
        last = self._last_cancel_ns
        if last is not None and 0 <= now_ns - last < self.cancel_retry_ns:
            return
        self._last_cancel_ns = now_ns
        self.router.cancel_all_quotes(now_ns)

    def stop(self, now_ns):
        self._pause(_ns(now_ns))
        for sid in self.group.slots:
            self.gate.stop_new_orders("slot", sid, "supervisor", "stopped", now_ns)
        self._last_cancel_ns = now_ns
        self.router.cancel_all_quotes(now_ns)

    def _stale(self, now_ns):
        return next(
            (
                sid
                for sid in self.group.slots
                if sid not in self.books
                or not 0 <= now_ns - self.books[sid] <= self.max_book_age_ns
            ),
            None,
        )

    def resume(self, now_ns, *, reconciled):
        """Human confirmation is required. Never clear another operator's fence."""
        _ns(now_ns)
        if (
            not exact_bool(reconciled)
            or self._stale(now_ns)
            or self.gate.pending(self.group)
        ):
            raise Web3RiskError("reconciliation_required")
        if self.gate.is_fenced(self.group):
            raise Web3RiskError("stop_new_orders")
        self._last_cancel_ns = None
        self.paused = False

    def _renew(self, sid, now_ns):
        slot = self.group.slots[sid]
        if slot.venue_product == Web3VenueProduct.BINANCE_SPOT:
            return  # Spot has no Futures countdown endpoint. Active cancel only.
        last = self.renewed.get(sid)
        if last is not None:
            if not 0 <= now_ns - last < self.window_ms * 1_000_000:
                self.disconnect(sid, now_ns, "heartbeat_timeout")
                raise Web3RiskError("heartbeat_timeout")
            if now_ns - last < self.interval_ns:
                return
        if slot.venue_product == Web3VenueProduct.BINANCE_USDM:
            endpoint = "/fapi/v1/countdownCancelAll"
            payload = {
                "symbol": slot.spec.base_asset + slot.spec.quote_asset,
                "countdownTime": self.window_ms,
                "timestamp": now_ns // 1_000_000,
            }
        else:
            endpoint = "/exchange"
            payload = {
                "type": "scheduleCancel",
                "time": now_ns // 1_000_000 + self.window_ms,
            }
        try:
            ok = self.transport.renew(sid, endpoint, payload) is True
        except Exception:
            ok = False
        # A disconnect callback during the round trip invalidated the lease
        # and every book. Never re-arm it or renew another slot on this tick.
        if self.paused:
            raise Web3RiskError("stop_new_orders")
        if not ok:
            self.disconnect(sid, now_ns, "heartbeat_failed")
            raise Web3RiskError("heartbeat_failed")
        self.renewed[sid] = now_ns

    def tick(self, now_ns):
        _ns(now_ns)
        if self.paused:
            self._cancel_paused(now_ns)
            return False
        active = {o.slot_id for o in self.gate.pending(self.group) if o.post_only}
        if self.gate.is_fenced(self.group):
            if active:
                self._pause(now_ns)
                for sid in sorted(active):
                    self.gate.stop_new_orders(
                        "slot", sid, "supervisor", "fenced", now_ns
                    )
                self._cancel_paused(now_ns)
            return False
        stale = self._stale(now_ns)
        if stale is not None:
            if active or stale in self.books:
                self.disconnect(stale, now_ns, "stale_book")
            return False
        try:
            self.gate.preflight(self.group, now_ns)
        except Web3RiskError:
            self.router.cancel_all_quotes(now_ns)
            return False
        for sid in sorted(active):
            self._renew(sid, now_ns)
        for sid in self.renewed.keys() - active:
            del self.renewed[sid]
        return True

    def before_submit(self, orders, now_ns):
        if self.paused or self.gate.is_fenced(self.group):
            raise Web3RiskError("stop_new_orders")
        stale = self._stale(now_ns)
        if stale is not None:
            if stale in self.books or self.gate.pending(self.group):
                self.disconnect(stale, now_ns, "stale_book")
            raise Web3RiskError("stale_book")
        if any(o.post_only for o in orders):
            self.gate.preflight(self.group, now_ns)
            for o in orders:
                if o.post_only:
                    self._renew(o.slot_id, now_ns)

    def check_dispatch(self, order, now_ns):
        if self.paused:
            raise Web3RiskError("stop_new_orders")
        if self._stale(now_ns) is not None:
            raise Web3RiskError("stale_book")
        if order.post_only and (
            self.group.slots[order.slot_id].venue_product
            != Web3VenueProduct.BINANCE_SPOT
        ):
            last = self.renewed.get(order.slot_id)
            if last is None or not 0 <= now_ns - last < self.window_ms * 1_000_000:
                raise Web3RiskError("heartbeat_timeout")
