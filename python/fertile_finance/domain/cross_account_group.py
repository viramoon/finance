"""Linear spot and perpetual accounting over segregated collateral ledgers."""

from collections.abc import Iterable, Mapping
from contextlib import contextmanager
from copy import copy
from dataclasses import asdict, dataclass
from decimal import Decimal, localcontext, ROUND_CEILING
from hashlib import sha256
import json

from ..core.web3_types import (
    AccountSlotId,
    CryptoInstrumentSpec,
    Web3Environment,
    Web3RiskError,
    common_step,
)
from .accounting import Instrument, fmt, stamp
from .subaccount_ledger import (
    BPS_DIVISOR,
    LEDGER_CONTEXT,
    ONE,
    ZERO,
    EntityLedger,
    _FifoPositionBook,
    exact_bool,
    exact_decimal,
    exact_int,
    validate_ref,
)


@dataclass(frozen=True)
class FundingSettlement:
    at_ms: int
    symbol: str
    position_qty: Decimal
    mark_price: Decimal
    funding_rate: Decimal
    cashflow: Decimal


class AccountSlotLedger:
    """One linear instrument and its exclusive EntityLedger collateral account.

    Keep FIFO lots separate from cash trades in the parent ledger. In particular
    opening a perpetual short never credits the proceeds of selling the notional.
    """

    def __init__(
        self,
        slot_id: str,
        spec: CryptoInstrumentSpec,
        environment: Web3Environment,
        initial_cash: Decimal,
        configured_leverage: Decimal = ONE,
    ):
        self.slot_id = AccountSlotId(slot_id)
        self.spec = spec
        self.venue_product = spec.venue_product
        self.environment = Web3Environment(environment)
        self.initial_cash = exact_decimal(initial_cash, allow_negative=False)
        self.configured_leverage = exact_decimal(configured_leverage)
        if not ONE <= self.configured_leverage <= spec.max_leverage:
            raise Web3RiskError("invalid_leverage")
        # EntityLedger has 31-character aliases and no native testnet mode.
        alias = self.slot_id
        if len(alias) > 31:
            alias = "s" + sha256(alias.encode()).hexdigest()[:30]
        self.entity = EntityLedger(
            account_id=alias,
            environment="simulate"
            if self.environment == Web3Environment.TESTNET
            else self.environment,
            currency=spec.settlement_currency,
            verified_capital=self.initial_cash,
        )
        self._book = _FifoPositionBook(
            Instrument(
                spec.instrument_id,
                "perpetual" if self.venue_product.is_perpetual else "spot",
                spec.settlement_currency,
                spec.contract_multiplier,
            )
        )
        self._marked = False
        self._fill_sequence = 0
        self.realized_pnl = ZERO
        self.trading_fees_paid = ZERO
        self.maker_rebates_earned = ZERO
        self.funding_pnl = ZERO
        self.funding_settlements: dict[str, FundingSettlement] = {}

    @property
    def mark_price(self) -> Decimal:
        return self._book.mark_price or ZERO

    def update_mark(self, price: Decimal) -> None:
        self._book.set_mark(price)
        self._marked = True

    @property
    def position_qty(self) -> Decimal:
        return self._book.quantity

    @property
    def current_signed_base_qty(self) -> Decimal:
        with localcontext(LEDGER_CONTEXT):
            return self.position_qty * self.spec.contract_multiplier

    @property
    def notional(self) -> Decimal:
        with localcontext(LEDGER_CONTEXT):
            return abs(self.current_signed_base_qty) * self.mark_price

    @property
    def cash(self) -> Decimal:
        with localcontext(LEDGER_CONTEXT):
            return (
                self.entity.entity_cash
                + self.realized_pnl
                - self.trading_fees_paid
                + self.maker_rebates_earned
                + self.funding_pnl
                - (ZERO if self.venue_product.is_perpetual else self._book.cost_basis)
            )

    @property
    def unrealized_pnl(self) -> Decimal:
        return self._book.unrealized_pnl or ZERO

    @property
    def slot_equity(self) -> Decimal:
        with localcontext(LEDGER_CONTEXT):
            return self.cash + (
                self.unrealized_pnl
                if self.venue_product.is_perpetual
                else self.notional
            )

    @property
    def used_initial_margin(self) -> Decimal:
        with localcontext(LEDGER_CONTEXT):
            return self.notional / self.configured_leverage

    @property
    def maintenance_margin_required(self) -> Decimal:
        with localcontext(LEDGER_CONTEXT):
            return self.notional * self.spec.maintenance_margin_rate

    @property
    def available_margin(self) -> Decimal:
        with localcontext(LEDGER_CONTEXT):
            return self.slot_equity - self.used_initial_margin

    @property
    def effective_leverage(self) -> Decimal | None:
        with localcontext(LEDGER_CONTEXT):
            equity = self.slot_equity
            return self.notional / equity if equity > 0 else None

    @property
    def margin_ratio_bps(self) -> Decimal | None:
        with localcontext(LEDGER_CONTEXT):
            if not self.notional:
                return None
            return (
                (self.slot_equity - self.maintenance_margin_required)
                * BPS_DIVISOR
                / self.notional
            )

    @contextmanager
    def posting_checkpoint(self, *, include_fills: bool = False):
        """Restore this ledger in place if a wider serialized transaction fails.

        Funding entries are immutable and append-only. Only fills mutate the FIFO
        queue, so clock and mark updates need not copy a long position history.
        """
        book = copy(self._book)
        if include_fills:
            book = _FifoPositionBook(self._book.instrument)
            book.mark_price = self._book.mark_price
            book.mark_ts_ns = self._book.mark_ts_ns
            for lot in self._book.lots:
                book.restore_lot(lot)
        count = len(self.funding_settlements)
        before = (
            self._marked,
            self._fill_sequence,
            self.realized_pnl,
            self.trading_fees_paid,
            self.maker_rebates_earned,
            self.funding_pnl,
        )
        try:
            yield
        except BaseException:
            self._book = book
            (
                self._marked,
                self._fill_sequence,
                self.realized_pnl,
                self.trading_fees_paid,
                self.maker_rebates_earned,
                self.funding_pnl,
            ) = before
            while len(self.funding_settlements) > count:
                self.funding_settlements.popitem()
            raise

    def record_fill(
        self,
        side: str,
        qty: Decimal,
        price: Decimal,
        *,
        maker: bool = False,
        fee: Decimal | None = None,
        at_ms: int = 1,
    ) -> None:
        """Post an execution, including a partial fill below the order minimum."""
        qty = exact_decimal(qty, allow_negative=False, allow_zero=False)
        price = exact_decimal(price, allow_negative=False, allow_zero=False)
        exact_bool(maker)
        stamp(exact_int(at_ms, min_value=1))
        if fee is not None:
            fee = exact_decimal(fee)
        if side not in ("buy", "sell"):
            raise Web3RiskError("invalid_side")
        with localcontext(LEDGER_CONTEXT):
            if qty % self.spec.step_size or price != self.spec.normalize_price(
                price, side
            ):
                raise Web3RiskError("invalid_fill_step")
            if fee is None:
                rate = self.spec.maker_fee_rate if maker else self.spec.taker_fee_rate
                fee = qty * price * self.spec.contract_multiplier * rate
            if fee < ZERO and not maker:
                raise Web3RiskError("unexpected_rebate")
            signed = qty if side == "buy" else -qty
            future_qty = self.position_qty + signed
            if not self.venue_product.is_perpetual:
                if future_qty < 0:
                    raise Web3RiskError("spot_short_forbidden")
                if (
                    signed > 0
                    and signed * price * self.spec.contract_multiplier + fee > self.cash
                ):
                    raise Web3RiskError("insufficient_cash")
            matches = self._book.apply_fill(
                fill_id=f"fill_{self._fill_sequence + 1}",
                at_ms=at_ms,
                quantity=signed,
                fill_price=price,
                fee=ZERO,
                allow_short=self.venue_product.is_perpetual,
            )
            self._fill_sequence += 1
            if not self._marked:
                self._book.set_mark(price)
            self.realized_pnl += sum((m.gross_pnl for m in matches), ZERO)
            self.trading_fees_paid += max(ZERO, fee)
            self.maker_rebates_earned += max(ZERO, -fee)

    def record_funding_settlement(
        self,
        settlement_id: str,
        at_ms: int,
        symbol: str,
        position_qty: Decimal,
        mark_price: Decimal,
        funding_rate: Decimal,
    ) -> Decimal:
        """Return the new signed cash flow, or zero on exact replay."""
        validate_ref(settlement_id)
        exact_int(at_ms, min_value=0)
        position_qty = exact_decimal(position_qty)
        mark_price = exact_decimal(mark_price, allow_negative=False, allow_zero=False)
        funding_rate = exact_decimal(funding_rate)
        if not self.venue_product.is_perpetual or symbol != self.spec.instrument_id:
            raise Web3RiskError("invalid_funding_instrument")
        with localcontext(LEDGER_CONTEXT):
            amount = (
                -position_qty
                * mark_price
                * self.spec.contract_multiplier
                * funding_rate
            )
            item = FundingSettlement(
                at_ms, symbol, position_qty, mark_price, funding_rate, amount
            )
            previous = self.funding_settlements.get(settlement_id)
            if previous is not None:
                if item != previous:
                    raise Web3RiskError("funding_settlement_conflict")
                return ZERO
            if position_qty != self.position_qty:
                raise Web3RiskError("funding_position_mismatch")
            self.funding_settlements[settlement_id] = item
            self.funding_pnl += amount
            return amount


class StablecoinValuationPolicy:
    def __init__(
        self,
        max_stablecoin_depeg_bps: Decimal = Decimal(100),
        max_fx_age_ns: int = 60_000_000_000,
    ):
        self.max_stablecoin_depeg_bps = exact_decimal(
            max_stablecoin_depeg_bps, allow_negative=False
        )
        self.max_fx_age_ns = exact_int(max_fx_age_ns, min_value=0)
        self._quotes: dict[str, tuple[Decimal, int]] = {}

    def update(self, currency: str, rate: Decimal, observed_ns: int) -> None:
        rate = exact_decimal(rate, allow_negative=False, allow_zero=False)
        exact_int(observed_ns, min_value=0)
        if currency not in ("USDC", "USDT"):
            raise Web3RiskError("unsupported_stablecoin")
        if currency in self._quotes and observed_ns < self._quotes[currency][1]:
            raise Web3RiskError("stale_fx_quote")
        self._quotes[currency] = rate, observed_ns

    def rate(self, currency: str, now_ns: int) -> Decimal:
        exact_int(now_ns, min_value=0)
        if currency not in ("USDC", "USDT"):
            raise Web3RiskError("unsupported_stablecoin")
        rate, observed = self._quotes.get(currency, (ONE, now_ns))
        if not 0 <= now_ns - observed <= self.max_fx_age_ns:
            raise Web3RiskError("stale_fx_quote")
        with localcontext(LEDGER_CONTEXT):
            if abs(rate - ONE) * BPS_DIVISOR > self.max_stablecoin_depeg_bps:
                raise Web3RiskError("stablecoin_depeg_breach")
        return rate


@dataclass(frozen=True)
class CrossAccountRiskProfile:
    max_unhedged_notional_usd: Decimal
    max_unhedged_duration_ns: int
    max_net_inventory_usd: Decimal
    margin_warn_ratio_bps: Decimal
    margin_derisk_ratio_bps: Decimal
    max_quote_age_ns: int
    max_drawdown_bps: Decimal
    version: int = 1

    def __post_init__(self):
        exact_int(self.version, min_value=1)
        exact_int(self.max_unhedged_duration_ns, min_value=0)
        exact_int(self.max_quote_age_ns, min_value=0)
        for key in (
            "max_unhedged_notional_usd",
            "max_net_inventory_usd",
            "margin_warn_ratio_bps",
            "margin_derisk_ratio_bps",
            "max_drawdown_bps",
        ):
            object.__setattr__(
                self, key, exact_decimal(getattr(self, key), allow_negative=False)
            )
        if self.margin_derisk_ratio_bps >= self.margin_warn_ratio_bps:
            raise Web3RiskError("invalid_margin_thresholds")
        if self.max_drawdown_bps > BPS_DIVISOR:
            raise Web3RiskError("invalid_drawdown_limit")

    @property
    def digest(self) -> str:
        data = json.dumps(
            asdict(self), default=fmt, sort_keys=True, separators=(",", ":")
        )
        return sha256(data.encode()).hexdigest()


@dataclass(frozen=True)
class PairedDeriskIntent:
    base_asset: str
    reduce_base_qty: Decimal
    long_slot_id: str
    short_slot_id: str
    reason_code: str = "margin_derisk"

    def __post_init__(self):
        object.__setattr__(
            self,
            "reduce_base_qty",
            exact_decimal(self.reduce_base_qty, allow_negative=False, allow_zero=False),
        )
        AccountSlotId(self.long_slot_id)
        AccountSlotId(self.short_slot_id)
        if self.long_slot_id == self.short_slot_id:
            raise Web3RiskError("invalid_derisk_pair")


class StrategyAccountGroup:
    def __init__(
        self,
        group_id: str,
        archetype: str,
        slots: Iterable[AccountSlotLedger],
        profile: CrossAccountRiskProfile,
        valuation: StablecoinValuationPolicy | None = None,
    ):
        self.group_id = validate_ref(group_id)
        if archetype not in ("market_making", "funding_arb", "spread_arb"):
            raise Web3RiskError("invalid_archetype")
        self.archetype = archetype
        self.slots: dict[str, AccountSlotLedger] = {}
        for slot in slots:
            if slot.slot_id in self.slots:
                raise Web3RiskError("duplicate_slot")
            self.slots[slot.slot_id] = slot
        if len(self.slots) < (1 if archetype == "market_making" else 2):
            raise Web3RiskError("insufficient_slots")
        if len({s.environment for s in self.slots.values()}) != 1:
            raise Web3RiskError("mixed_environments")
        self.profile = profile
        self.valuation = valuation or StablecoinValuationPolicy()

    def net_base_delta(
        self, reserved: Mapping[str, Decimal] | None = None
    ) -> dict[str, Decimal]:
        """Signed base quantities by asset. Reservations use base units per slot."""
        reserved = {} if reserved is None else reserved
        if reserved.keys() - self.slots.keys():
            raise Web3RiskError("unknown_slot")
        result: dict[str, Decimal] = {}
        with localcontext(LEDGER_CONTEXT):
            for sid, slot in self.slots.items():
                asset = slot.spec.base_asset
                result[asset] = (
                    result.get(asset, ZERO)
                    + slot.current_signed_base_qty
                    + exact_decimal(reserved.get(sid, ZERO))
                )
        return result

    def equity_usd(self, now_ns: int) -> Decimal:
        with localcontext(LEDGER_CONTEXT):
            return sum(
                (
                    slot.slot_equity
                    * self.valuation.rate(slot.spec.settlement_currency, now_ns)
                    for slot in self.slots.values()
                ),
                ZERO,
            )

    def unhedged_notional_usd(
        self,
        now_ns: int,
        reserved: Mapping[str, Decimal] | None = None,
        *,
        prices: Mapping[str, Decimal] | None = None,
    ) -> Decimal:
        """Use the highest available USD reference per asset, including order prices."""
        prices = {} if prices is None else prices
        if prices.keys() - self.slots.keys():
            raise Web3RiskError("unknown_slot")
        deltas = self.net_base_delta(reserved)
        references: dict[str, Decimal] = {}
        with localcontext(LEDGER_CONTEXT):
            for sid, slot in self.slots.items():
                asset = slot.spec.base_asset
                fx = self.valuation.rate(slot.spec.settlement_currency, now_ns)
                price = slot.mark_price
                if sid in prices:
                    price = max(
                        price,
                        exact_decimal(
                            prices[sid], allow_negative=False, allow_zero=False
                        ),
                    )
                references[asset] = max(references.get(asset, ZERO), price * fx)
            if any(qty and not references[asset] for asset, qty in deltas.items()):
                raise Web3RiskError("missing_reference_price")
            return sum(
                (abs(qty) * references[asset] for asset, qty in deltas.items()), ZERO
            )

    def validate_exposure(
        self,
        now_ns: int,
        reserved: Mapping[str, Decimal] | None = None,
        *,
        unhedged_since_ns: int | None = None,
        steady: bool = False,
        prices: Mapping[str, Decimal] | None = None,
    ) -> None:
        exact_bool(steady)
        exact_int(now_ns, min_value=0)
        if unhedged_since_ns is not None:
            exact_int(unhedged_since_ns, min_value=0, max_value=now_ns)
        exposure = self.unhedged_notional_usd(now_ns, reserved, prices=prices)
        if self.archetype == "market_making":
            if exposure > self.profile.max_net_inventory_usd:
                raise Web3RiskError("max_net_inventory_exceeded")
        elif exposure:
            if steady:
                raise Web3RiskError("nonzero_steady_delta")
            if exposure > self.profile.max_unhedged_notional_usd:
                raise Web3RiskError("max_unhedged_notional_exceeded")
            if (
                unhedged_since_ns is None
                or now_ns - unhedged_since_ns > self.profile.max_unhedged_duration_ns
            ):
                raise Web3RiskError("max_unhedged_duration_exceeded")

    @property
    def reduce_only_warning(self) -> bool:
        return any(
            slot.venue_product.is_perpetual
            and (ratio := slot.margin_ratio_bps) is not None
            and ratio <= self.profile.margin_warn_ratio_bps
            for slot in self.slots.values()
        )

    def derisk_intents(self) -> tuple[PairedDeriskIntent, ...]:
        """Restore the warning buffer at mark, accounting for close fees on each side.

        Each common-step lot removes equal and opposite base exposures. Track
        consumed inventory so multiple distressed accounts cannot spend it twice.
        """
        with localcontext(LEDGER_CONTEXT):
            remaining = {
                sid: abs(s.current_signed_base_qty) for sid, s in self.slots.items()
            }
            intents = []
            for slot in self.slots.values():
                ratio = slot.margin_ratio_bps
                if (
                    not slot.venue_product.is_perpetual
                    or ratio is None
                    or ratio > self.profile.margin_derisk_ratio_bps
                ):
                    continue
                sid = slot.slot_id
                target = (
                    slot.spec.maintenance_margin_rate
                    + self.profile.margin_warn_ratio_bps / BPS_DIVISOR
                )
                # E - x * mark * taker_fee > (Q - x) * mark * target
                deficit = slot.notional * target - slot.slot_equity
                gain = slot.mark_price * (target - slot.spec.taker_fee_rate)
                original = abs(slot.current_signed_base_qty)
                for other in self.slots.values():
                    oid = other.slot_id
                    if (
                        not remaining[sid]
                        or gain * (original - remaining[sid]) > deficit
                    ):
                        break
                    if (
                        other.spec.base_asset != slot.spec.base_asset
                        or other.position_qty * slot.position_qty >= ZERO
                    ):
                        continue
                    step = common_step(slot.spec.base_step, other.spec.base_step)
                    limit = min(remaining[sid], remaining[oid]) // step
                    if not limit:
                        continue
                    # Strictly clear the warning threshold, even on an exact grid tie.
                    needed = deficit - gain * (original - remaining[sid])
                    lots = (
                        min(limit, needed // (gain * step) + ONE)
                        if gain > ZERO
                        else limit
                    )
                    for leg in (slot, other):
                        minimum = max(
                            leg.spec.min_qty * leg.spec.contract_multiplier,
                            leg.spec.min_notional / leg.mark_price,
                        )
                        lots = max(
                            lots,
                            (minimum / step).to_integral_value(rounding=ROUND_CEILING),
                        )
                    if lots > limit:
                        continue
                    qty = lots * step
                    long, short = (sid, oid) if slot.position_qty > 0 else (oid, sid)
                    intents.append(
                        PairedDeriskIntent(slot.spec.base_asset, qty, long, short)
                    )
                    remaining[sid] -= qty
                    remaining[oid] -= qty
                if remaining[sid] and gain * (original - remaining[sid]) <= deficit:
                    raise Web3RiskError("unpairable_derisk")
            return tuple(intents)
