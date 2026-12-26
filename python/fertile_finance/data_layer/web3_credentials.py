"""Private execution inputs. This module never opens an exchange connection."""

from collections.abc import Mapping
from contextlib import ExitStack
from dataclasses import dataclass, field
from decimal import Decimal
from importlib import import_module
import json
import os
from pathlib import Path
import re
import stat

from ..core.history_paths import validate_history_root
from ..core.web3_types import (
    AccountSlotId,
    Web3Environment,
    Web3RiskError,
    Web3VenueProduct,
)

_MAX_BYTES = 64 * 1024
_BINANCE_TOKEN = re.compile(r"[0-9a-zA-Z_-]{16,256}")
_TRADE_PERMISSIONS = {
    Web3VenueProduct.BINANCE_SPOT: "enableSpotAndMarginTrading",
    Web3VenueProduct.BINANCE_USDM: "enableFutures",
}


def _read_private_file(path: Path) -> bytes:
    root = Path(os.environ.get("FERTILE_ROOT", "/home/box/fertile"))
    data = Path(os.environ.get("FERTILE_DATA_ROOT", root / "data"))
    if (
        path.anchor != "/"
        or not path.name
        or ".." in path.parts
        or not data.is_absolute()
        or path.is_relative_to(data.resolve())
        or validate_history_root(path.parent) != path.parent
    ):
        raise ValueError

    # Pin every component, including the parent, before opening the leaf.
    # O_NONBLOCK prevents waiting for a writer if the leaf is a FIFO.
    with ExitStack() as stack:
        directory = None
        for component in path.parent.parts:
            directory = os.open(
                component,
                os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW,
                dir_fd=directory,
            )
            stack.callback(os.close, directory)
        fd = os.open(
            path.name, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=directory
        )
        stack.callback(os.close, fd)
        before = os.fstat(fd)
        if (
            not stat.S_ISREG(before.st_mode)
            or before.st_uid != os.getuid()
            or before.st_nlink != 1
            or stat.S_IMODE(before.st_mode) not in (0o400, 0o600)
            or before.st_size > _MAX_BYTES
        ):
            raise ValueError
        with os.fdopen(fd, "rb", closefd=False) as stream:
            raw = stream.read(_MAX_BYTES + 1)
        if len(raw) != before.st_size or os.fstat(fd).st_ctime_ns != before.st_ctime_ns:
            raise ValueError
        return raw


def _unique(pairs):
    fields = {}
    for key, value in pairs:
        if key in fields:
            raise ValueError
        fields[key] = value
    return fields


def _decode(path: Path, raw: bytes) -> dict:
    text = raw.decode("utf-8")
    if path.suffix.lower() not in (".yaml", ".yml"):
        return json.loads(text, object_pairs_hook=_unique, parse_float=Decimal)
    # Compose flat scalar nodes only. Never construct tagged objects or
    # implicitly convert a hexadecimal key/address to an integer.
    yaml = import_module("yaml")
    node = yaml.compose(text, Loader=yaml.BaseLoader)
    if not isinstance(node, yaml.MappingNode):
        raise ValueError
    pairs = []
    for key, value in node.value:
        if not isinstance(key, yaml.ScalarNode) or not isinstance(
            value, yaml.ScalarNode
        ):
            raise ValueError
        scalar = value.value
        if key.value == "include_builder_attribution" and scalar.lower() == "false":
            scalar = False
        pairs.append((key.value, scalar))
    return _unique(pairs)


def load_web3_credentials(path: str | Path) -> "Web3SlotCredentials":
    """Load one slot. Do not retain decoder exceptions containing the input."""
    try:
        path = Path(path)
        document = (path, _read_private_file(path))
    except (OSError, ValueError, TypeError, RuntimeError):
        document = None
    if document is None:
        raise Web3RiskError("insecure_credential_file")
    try:
        fields = _decode(*document)
        return Web3SlotCredentials(**fields)
    except Web3RiskError:
        raise
    except ImportError:
        code = "yaml_unavailable"
    except Exception:
        code = "invalid_credentials"
    raise Web3RiskError(code)


def _agent_address(key: str) -> str:
    try:
        account = import_module("eth_account").Account
        return account.from_key(bytes.fromhex(key.removeprefix("0x"))).address
    except ImportError:
        code = "agent_wallet_verifier_unavailable"
    except Exception:
        code = "hyperliquid_agent_wallet_required"
    raise Web3RiskError(code)


@dataclass(frozen=True, slots=True)
class Web3SlotCredentials:
    """Validated offline. Binance slots also require a fresh permission probe."""

    slot_id: AccountSlotId
    venue_product: Web3VenueProduct
    environment: Web3Environment
    account_address: str | None = field(default=None, repr=False)
    agent_private_key: str | None = field(default=None, repr=False)
    api_key: str | None = field(default=None, repr=False)
    api_secret: str | None = field(default=None, repr=False)
    include_builder_attribution: bool = False

    def __post_init__(self):
        object.__setattr__(self, "slot_id", AccountSlotId(self.slot_id))
        try:
            binding = (
                Web3VenueProduct(self.venue_product),
                Web3Environment(self.environment),
            )
        except (ValueError, TypeError):
            binding = None
        if binding is None:
            raise Web3RiskError("invalid_credentials")
        product, environment = binding
        object.__setattr__(self, "venue_product", product)
        object.__setattr__(self, "environment", environment)
        if self.include_builder_attribution is not False:
            raise Web3RiskError("builder_attribution_forbidden")
        if product in _TRADE_PERMISSIONS:
            if (
                self.account_address is not None
                or self.agent_private_key is not None
                or not all(
                    isinstance(value, str) and _BINANCE_TOKEN.fullmatch(value)
                    for value in (self.api_key, self.api_secret)
                )
            ):
                raise Web3RiskError("invalid_binance_credentials")
            return
        address, key = self.account_address, self.agent_private_key
        if (
            self.api_key is not None
            or self.api_secret is not None
            or not isinstance(address, str)
            or not re.fullmatch(r"0x[0-9a-fA-F]{40}", address)
            or not isinstance(key, str)
            or not re.fullmatch(r"(?:0x)?[0-9a-fA-F]{64}", key)
            or _agent_address(key).lower() == address.lower()
        ):
            raise Web3RiskError("hyperliquid_agent_wallet_required")

    def verify_binance_restrictions(
        self, payload: Mapping[str, object], *, require_trading: bool
    ) -> None:
        verify_binance_api_restrictions(
            payload, require_trading=require_trading, venue_product=self.venue_product
        )


def verify_binance_api_restrictions(
    restriction_payload: Mapping[str, object],
    *,
    require_trading: bool,
    venue_product: Web3VenueProduct | None = None,
) -> None:
    """Check a /sapi/v1/account/apiRestrictions response for this key."""
    caps = restriction_payload
    if (
        not isinstance(caps, Mapping)
        or caps.get("enableWithdrawals") is not False
        or caps.get("permitsUniversalTransfer", False) is not False
        or caps.get("enableInternalTransfer", False) is not False
    ):
        raise Web3RiskError("withdrawal_permission_forbidden")
    if type(require_trading) is not bool or (
        venue_product is not None and venue_product not in _TRADE_PERMISSIONS
    ):
        raise Web3RiskError("invalid_binance_probe")
    trade = (
        set(_TRADE_PERMISSIONS.values())
        if venue_product is None
        else {_TRADE_PERMISSIONS[venue_product]}
    )
    if require_trading and not any(caps.get(name) is True for name in trade):
        raise Web3RiskError("trading_permission_required")
    allowed = trade | {"enableReading", "enableFixReadOnly"}
    for name, value in caps.items():
        if not isinstance(name, str) or (
            name.startswith(("enable", "permits"))
            and value is not False
            and (name not in allowed or value is not True)
        ):
            raise Web3RiskError("unexpected_binance_permission")
