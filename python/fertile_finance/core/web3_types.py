"""Web3 product and slot identities and exact linear instrument constraints."""

from dataclasses import dataclass
from decimal import Context, Decimal, localcontext, ROUND_CEILING, ROUND_FLOOR
from enum import StrEnum
from math import gcd, lcm
import re


_CONTEXT = Context(prec=64)


class Web3RiskError(ValueError):
    def __init__(self, code: str, detail: str = ""):
        self.code = code
        self.detail = detail or code
        super().__init__(self.detail)


class AccountSlotId(str):
    """ClientId-safe neutral alias. No wallet fragments or long account numbers."""

    def __new__(cls, value: str):
        if (
            not isinstance(value, str)
            or not re.fullmatch(r"[a-z][a-z0-9_]{0,31}", value)
            or re.search(r"0x|[0-9]{4}", value)
        ):
            raise Web3RiskError("invalid_slot_id")
        return super().__new__(cls, value)


class Web3VenueProduct(StrEnum):
    HYPERLIQUID_PERP = "hyperliquid_perp"
    HYPERLIQUID_SPOT = "hyperliquid_spot"
    BINANCE_USDM = "binance_usdm"
    BINANCE_SPOT = "binance_spot"

    @property
    def is_perpetual(self) -> bool:
        return self in (self.HYPERLIQUID_PERP, self.BINANCE_USDM)

    @property
    def market_key(self) -> tuple[str, str]:
        venue = self.value.partition("_")[0]
        return venue, "perpetual" if self.is_perpetual else "spot"

    @property
    def settlement_currency(self) -> str:
        return "USDC" if self.market_key[0] == "hyperliquid" else "USDT"


class Web3Environment(StrEnum):
    SIMULATE = "simulate"
    TESTNET = "testnet"
    PAPER = "paper"
    LIVE = "live"


class LeggingRecoveryPolicy(StrEnum):
    RETRY_THEN_UNWIND = "retry_then_unwind"
    IMMEDIATE_UNWIND = "immediate_unwind"
    FREEZE_ONLY = "freeze_only"


def _number(value: object, *, positive: bool = False) -> Decimal:
    if isinstance(value, Decimal):
        result = value
    elif type(value) is int:
        result = Decimal(value)
    else:
        raise TypeError("expected Decimal or int")
    if (
        not result.is_finite()
        or result.copy_abs() >= Decimal("1e30")
        or int(result.as_tuple().exponent) < -32
        or (positive and result <= 0)
    ):
        raise Web3RiskError("invalid_instrument_number")
    return result


def common_step(a: Decimal, b: Decimal) -> Decimal:
    """Least positive common lot in the same unit, including fractional steps."""
    an, ad = _number(a, positive=True).as_integer_ratio()
    bn, bd = _number(b, positive=True).as_integer_ratio()
    with localcontext(_CONTEXT):
        return Decimal(lcm(an, bn)) / gcd(ad, bd)


@dataclass(frozen=True)
class CryptoInstrumentSpec:
    instrument_id: str
    venue_product: Web3VenueProduct
    base_asset: str
    quote_asset: str
    settlement_currency: str
    tick_size: Decimal
    step_size: Decimal
    min_qty: Decimal
    min_notional: Decimal
    maker_fee_rate: Decimal
    taker_fee_rate: Decimal
    max_leverage: Decimal
    maintenance_margin_rate: Decimal
    contract_multiplier: Decimal = Decimal(1)

    def __post_init__(self):
        product = Web3VenueProduct(self.venue_product)
        object.__setattr__(self, "venue_product", product)
        if (
            not re.fullmatch(
                r"[A-Za-z0-9@][A-Za-z0-9_.:/@+\-]{0,78}", self.instrument_id
            )
            or not re.fullmatch(r"[A-Z0-9]{1,16}", self.base_asset)
            or self.base_asset == self.quote_asset
            or (
                self.quote_asset != self.settlement_currency
                and not (
                    product == Web3VenueProduct.HYPERLIQUID_PERP
                    and self.quote_asset == "USD"
                )
            )
            or self.settlement_currency != product.settlement_currency
        ):
            raise Web3RiskError("invalid_instrument")
        for field in ("tick_size", "step_size", "contract_multiplier"):
            object.__setattr__(
                self, field, _number(getattr(self, field), positive=True)
            )
        for field in (
            "min_qty",
            "min_notional",
            "maker_fee_rate",
            "taker_fee_rate",
            "max_leverage",
            "maintenance_margin_rate",
        ):
            object.__setattr__(self, field, _number(getattr(self, field)))
        if min(self.min_qty, self.min_notional, self.taker_fee_rate) < 0:
            raise Web3RiskError("invalid_instrument_limits")
        if self.max_leverage < 1 or (
            not product.is_perpetual and self.max_leverage != 1
        ):
            raise Web3RiskError("invalid_leverage")
        if not 0 <= self.maintenance_margin_rate < 1:
            raise Web3RiskError("invalid_maintenance_margin_rate")

    @property
    def base_step(self) -> Decimal:
        with localcontext(_CONTEXT):
            return self.step_size * self.contract_multiplier

    def normalize_price(self, price: Decimal, side: str) -> Decimal:
        """Round away from crossing while respecting both exchange grids."""
        price = _number(price, positive=True)
        if side not in ("buy", "sell"):
            raise Web3RiskError("invalid_side")
        rounding = ROUND_FLOOR if side == "buy" else ROUND_CEILING
        with localcontext(_CONTEXT):
            step = self.tick_size
            rounded = (price / step).to_integral_value(rounding=rounding) * step
            if self.venue_product.market_key[0] == "hyperliquid":
                # Rounding an ask can carry into the next decade and change its grid.
                while rounded:
                    significant = Decimal(1).scaleb(max(-32, rounded.adjusted() - 4))
                    if not rounded % significant:
                        break
                    step = common_step(self.tick_size, significant)
                    rounded = (price / step).to_integral_value(rounding=rounding) * step
            return rounded

    def validate_price_and_qty(self, price: Decimal, qty: Decimal) -> None:
        price = _number(price, positive=True)
        qty = _number(qty, positive=True)
        with localcontext(_CONTEXT):
            if price != self.normalize_price(price, "buy"):
                raise Web3RiskError("invalid_price_step")
            if qty % self.step_size or qty < self.min_qty:
                raise Web3RiskError("invalid_quantity_step")
            if qty * price * self.contract_multiplier < self.min_notional:
                raise Web3RiskError("min_notional")
