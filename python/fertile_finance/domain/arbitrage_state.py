"""Pure ladder, hedging and edge calculations for linear Web3 instruments."""

from collections.abc import Iterable, Mapping, Sequence
from dataclasses import dataclass
from decimal import Decimal, ROUND_CEILING, ROUND_FLOOR, localcontext

from ..core.web3_types import CryptoInstrumentSpec, Web3RiskError, common_step
from .subaccount_ledger import (
    BPS_DIVISOR,
    LEDGER_CONTEXT,
    MIN_EXPONENT,
    ONE,
    ZERO,
    exact_bool,
    exact_decimal,
    exact_int,
)

# Products of price, FX, rate and size can exceed one ledger field's precision.
# Keep full intermediates through lot flooring and threshold comparisons.
_PRODUCT_PRECISION = 4 * LEDGER_CONTEXT.prec


def _positive(value: Decimal) -> Decimal:
    return exact_decimal(value, allow_negative=False, allow_zero=False)


def _budget(bps: Decimal) -> Decimal:
    bps = exact_decimal(bps, allow_negative=False)
    if bps >= BPS_DIVISOR:
        raise Web3RiskError("invalid_slippage_budget")
    return bps


def _check_side(side: str) -> None:
    if side not in ("buy", "sell"):
        raise Web3RiskError("invalid_side")


@dataclass(frozen=True, slots=True)
class Quote:
    """Price per base unit and unsigned quantity in contracts."""

    side: str
    price: Decimal
    qty: Decimal

    def __post_init__(self):
        _check_side(self.side)
        object.__setattr__(self, "price", _positive(self.price))
        object.__setattr__(self, "qty", exact_decimal(self.qty, allow_negative=False))


@dataclass(frozen=True, slots=True)
class InventorySkewOutput:
    """Signed absolute price offsets and size multipliers. Zero pulls a side."""

    bid_offset: Decimal = ZERO
    ask_offset: Decimal = ZERO
    bid_qty_ratio: Decimal = ONE
    ask_qty_ratio: Decimal = ONE

    def __post_init__(self):
        for field in ("bid_offset", "ask_offset"):
            object.__setattr__(self, field, exact_decimal(getattr(self, field)))
        for field in ("bid_qty_ratio", "ask_qty_ratio"):
            object.__setattr__(
                self, field, exact_decimal(getattr(self, field), allow_negative=False)
            )


type QuoteKey = tuple[str, int]


@dataclass(frozen=True, slots=True)
class PlaceQuoteAction:
    key: QuoteKey
    quote: Quote


@dataclass(frozen=True, slots=True)
class KeepQuoteAction:
    key: QuoteKey
    quote: Quote


@dataclass(frozen=True, slots=True)
class ModifyQuoteAction:
    key: QuoteKey
    quote: Quote


@dataclass(frozen=True, slots=True)
class CancelReplaceQuoteAction:
    key: QuoteKey
    quote: Quote


@dataclass(frozen=True, slots=True)
class CancelQuoteAction:
    key: QuoteKey


type QuoteAction = (
    PlaceQuoteAction
    | KeepQuoteAction
    | ModifyQuoteAction
    | CancelReplaceQuoteAction
    | CancelQuoteAction
)


def _check_spread(quotes: Iterable[Quote]) -> None:
    bid = ZERO
    ask = None
    for q in quotes:
        if q.side == "buy":
            bid = max(bid, q.price)
        elif ask is None or q.price < ask:
            ask = q.price
    if ask is not None and bid >= ask:
        raise Web3RiskError("crossed_quotes")


def _ladder(
    spec: CryptoInstrumentSpec,
    targets: Sequence[Quote],
    skew: InventorySkewOutput,
) -> dict[QuoteKey, Quote]:
    result: dict[QuoteKey, Quote] = {}
    indices = {"buy": 0, "sell": 0}
    for q in targets:
        key = q.side, indices[q.side]
        indices[q.side] += 1
        if q.side == "buy":
            offset, ratio = skew.bid_offset, skew.bid_qty_ratio
        else:
            offset, ratio = skew.ask_offset, skew.ask_qty_ratio
        qty = (q.qty * ratio // spec.step_size) * spec.step_size
        if not qty or qty < spec.min_qty:
            continue
        price = spec.normalize_price(q.price + offset, q.side)
        if not price or qty * price * spec.contract_multiplier < spec.min_notional:
            continue
        spec.validate_price_and_qty(price, qty)
        result[key] = Quote(q.side, price, qty)
    _check_spread(result.values())
    return result


def diff_quotes(
    spec: CryptoInstrumentSpec,
    targets: Sequence[Quote],
    working: Mapping[QuoteKey, Quote],
    *,
    skew: InventorySkewOutput = InventorySkewOutput(),
    min_reprice_ticks: int = 1,
    min_resize_ratio: Decimal = ZERO,
    can_modify: bool = False,
) -> tuple[QuoteAction, ...]:
    """Diff by original zero-based rank on each side, even after filtering dust.

    Working quantities are the unfilled balances. Callers must wait for cancel
    acknowledgments before sending replacements that could cross a resting order.
    """
    exact_int(min_reprice_ticks, min_value=0)
    min_resize_ratio = exact_decimal(min_resize_ratio, allow_negative=False)
    exact_bool(can_modify)
    with localcontext(LEDGER_CONTEXT, prec=_PRODUCT_PRECISION):
        desired = _ladder(spec, targets, skew)
        actions: list[QuoteAction] = []
        for key, old in working.items():
            exact_int(key[1], min_value=0)
            if old.side != key[0] or not old.qty:
                raise Web3RiskError("invalid_working_quote")
            if key not in desired:
                actions.append(CancelQuoteAction(key))
        for key, q in desired.items():
            old = working.get(key)
            if old is None:
                actions.append(PlaceQuoteAction(key, q))
                continue
            reprice = (
                q.price != old.price
                and abs(q.price - old.price) >= min_reprice_ticks * spec.tick_size
            )
            resize = (
                q.qty != old.qty and abs(q.qty - old.qty) >= min_resize_ratio * old.qty
            )
            if not (reprice or resize):
                actions.append(KeepQuoteAction(key, old))
            elif can_modify:
                actions.append(ModifyQuoteAction(key, q))
            else:
                actions.append(CancelReplaceQuoteAction(key, q))
        # A retained price can cross the new opposite ladder even if neither
        # the previous nor the requested ladder was itself crossed.
        _check_spread(a.quote for a in actions if not isinstance(a, CancelQuoteAction))
        return tuple(actions)


def safe_maker_qty(
    maker_spec: CryptoInstrumentSpec,
    hedge_spec: CryptoInstrumentSpec,
    requested_qty: Decimal,
    maker_price: Decimal,
    hedge_side: str,
    levels: Sequence[tuple[Decimal, Decimal]],
    *,
    max_slippage_bps: Decimal,
    depth_haircut_ratio: Decimal,
    max_levels: int,
) -> Decimal:
    """Clip maker contracts against best-first hedge asks (buy) or bids (sell).

    Slippage is measured from the hedge touch. A tighter absolute IOC price
    cap, if any, must already have been applied to the supplied book.
    """
    _check_side(hedge_side)
    if maker_spec.base_asset != hedge_spec.base_asset:
        raise Web3RiskError("base_asset_mismatch")
    requested_qty = exact_decimal(requested_qty, allow_negative=False)
    maker_price = _positive(maker_price)
    bps = _budget(max_slippage_bps)
    haircut = exact_decimal(depth_haircut_ratio, allow_negative=False)
    if haircut > ONE:
        raise Web3RiskError("invalid_depth_haircut")
    exact_int(max_levels, min_value=1)
    if not levels or not requested_qty or not haircut:
        return ZERO
    with localcontext(LEDGER_CONTEXT, prec=_PRODUCT_PRECISION):
        best = _positive(levels[0][0])
        depth = ZERO
        last = best
        for index, (px, size) in enumerate(levels[:max_levels]):
            px, size = _positive(px), _positive(size)
            if index and (px <= last if hedge_side == "buy" else px >= last):
                raise Web3RiskError("invalid_depth_order")
            if abs(px - best) * BPS_DIVISOR > best * bps:
                break
            depth += size
            last = px
        step = common_step(maker_spec.base_step, hedge_spec.base_step)
        capacity = min(
            requested_qty * maker_spec.contract_multiplier,
            depth * haircut * hedge_spec.contract_multiplier,
        )
        base = (capacity // step) * step
        # Use the lowest eligible hedge price for a conservative minimum.
        if (
            not base
            or base < maker_spec.min_qty * maker_spec.contract_multiplier
            or base < hedge_spec.min_qty * hedge_spec.contract_multiplier
            or base * maker_price < maker_spec.min_notional
            or base * min(best, last) < hedge_spec.min_notional
        ):
            return ZERO
        return base / maker_spec.contract_multiplier


def net_edge_bps(
    buy_spec: CryptoInstrumentSpec,
    sell_spec: CryptoInstrumentSpec,
    buy_vwap: Decimal,
    sell_vwap: Decimal,
    *,
    buy_maker: bool,
    sell_maker: bool,
    buy_fx: Decimal,
    sell_fx: Decimal,
    slippage_bps: Decimal,
    funding_bps: Decimal = ZERO,
) -> Decimal:
    """Net edge for one paired entry or exit, in bps of the USD buy notional.

    FX is USD per settlement unit. Include net funding income as positive
    bps once per holding interval. Swap roles and prices to evaluate the exit.
    """
    if buy_spec.base_asset != sell_spec.base_asset:
        raise Web3RiskError("base_asset_mismatch")
    buy_fee = (
        buy_spec.maker_fee_rate if exact_bool(buy_maker) else buy_spec.taker_fee_rate
    )
    sell_fee = (
        sell_spec.maker_fee_rate if exact_bool(sell_maker) else sell_spec.taker_fee_rate
    )
    with localcontext(LEDGER_CONTEXT, prec=_PRODUCT_PRECISION):
        buy = _positive(buy_vwap) * _positive(buy_fx)
        sell = _positive(sell_vwap) * _positive(sell_fx)
        net = sell * (ONE - sell_fee) - buy * (ONE + buy_fee)
        adjustment = exact_decimal(funding_bps) - _budget(slippage_bps)
        numerator = net * BPS_DIVISOR + buy * adjustment
    with localcontext(LEDGER_CONTEXT):
        return numerator / buy


def protective_price(
    spec: CryptoInstrumentSpec,
    side: str,
    maker_fill_price: Decimal,
    max_legging_loss_bps: Decimal,
) -> Decimal:
    """Worst permitted reverse IOC price in the destination quote currency."""
    _check_side(side)
    with localcontext(LEDGER_CONTEXT, prec=_PRODUCT_PRECISION):
        loss = _budget(max_legging_loss_bps) / BPS_DIVISOR
        limit = _positive(maker_fill_price) * (
            ONE + loss if side == "buy" else ONE - loss
        )
        # A product may have more fractional digits than the spec accepts.
        # Trim toward the safe side before applying venue and significant grids.
        bound = limit.quantize(
            ONE.scaleb(MIN_EXPONENT),
            rounding=ROUND_FLOOR if side == "buy" else ROUND_CEILING,
        )
        price = spec.normalize_price(bound, side)
        if not price:
            raise Web3RiskError("no_protective_price")
        return price


def protective_quote(
    spec: CryptoInstrumentSpec,
    maker_fill_price: Decimal,
    unhedged_base_qty: Decimal,
    max_legging_loss_bps: Decimal,
) -> Quote:
    """Cover a signed residual at the hedge venue or on the original leg."""
    with localcontext(LEDGER_CONTEXT, prec=_PRODUCT_PRECISION):
        base = exact_decimal(unhedged_base_qty, allow_zero=False)
        side = "sell" if base > ZERO else "buy"
        lots, remainder = divmod(abs(base), spec.base_step)
        if remainder:
            raise Web3RiskError("unhedgeable_residual")
        price = protective_price(spec, side, maker_fill_price, max_legging_loss_bps)
        qty = lots * spec.step_size
        spec.validate_price_and_qty(price, qty)
        return Quote(side, price, qty)
