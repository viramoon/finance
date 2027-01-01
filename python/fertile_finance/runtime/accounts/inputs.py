"""Private account sources. Reject ambiguous units, paths and unstable identities."""

from dataclasses import dataclass, field
from decimal import Decimal
import json
import os
from pathlib import Path
import re
import stat

from ...domain.accounting import (
    ALIAS,
    Balance,
    DAY,
    Fill,
    Instrument,
    Invalid,
    Movement,
    Position,
    dec,
    ensure,
    fmt,
    label,
    maybe,
    token,
    unit,
)

MAX_FILE = 32 * 1024 * 1024
SOURCES = {
    "ibkr",
    "binance_spot",
    "binance_usdm",
    "hyperliquid",
    "hyperliquid_spot",
    "statement",
}
MODES = {"live", "paper", "simulation", "backtest"}
TYPES = {"cash", "margin", "spot", "perpetual", "portfolio"}


def _unique(pairs):
    result = {}
    for k, v in pairs:
        ensure(k not in result, "duplicate_key")
        result[k] = v
    return result


def unpack(data):
    def invalid(_):
        raise Invalid("invalid_number")

    return json.loads(
        data, object_pairs_hook=_unique, parse_float=Decimal, parse_constant=invalid
    )


def encode(data):
    return json.dumps(
        data,
        default=fmt,
        ensure_ascii=True,
        sort_keys=True,
        allow_nan=False,
        separators=(",", ":"),
    )


def file_version(st):
    return ":".join(
        map(str, (st.st_dev, st.st_ino, st.st_size, st.st_mtime_ns, st.st_ctime_ns))
    )


def private_bytes(path, limit=MAX_FILE, *, expected_version=None):
    path = Path(path)
    ensure(path.is_absolute() and path == path.resolve(), "unsafe_file")
    if managed := os.environ.get("FERTILE_ROOT"):
        root = Path(managed).resolve()
        data = Path(os.environ.get("FERTILE_DATA_ROOT", root / "data")).resolve()
        common = [
            root / "config",
            root / "data" / "research",
            *(data / k for k in ("catalog", "finance-state", "research")),
        ]
        ensure(not any(path.is_relative_to(d.resolve()) for d in common), "unsafe_file")
    with os.fdopen(
        os.open(path, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK), "rb"
    ) as f:
        st = os.fstat(f.fileno())
        ensure(
            st.st_uid == os.getuid()
            and stat.S_ISREG(st.st_mode)
            and st.st_nlink == 1
            and stat.S_IMODE(st.st_mode) in (0o400, 0o600),
            "unsafe_file",
        )
        if expected_version is not None:
            ensure(file_version(st) == expected_version, "invalid_configuration")
        data = f.read(limit + 1)
        if expected_version is not None:
            ensure(
                file_version(os.fstat(f.fileno())) == expected_version,
                "invalid_configuration",
            )
        ensure(0 < len(data) <= limit, "invalid_size")
        return data


def private_json(path, limit=MAX_FILE):
    return unpack(private_bytes(path, limit))


def alias(value):
    ensure(
        isinstance(value, str)
        and ALIAS.fullmatch(value)
        and not re.search(r"^(du|u)\d+$|^0x[0-9a-f]{16}", value),
        "invalid_alias",
    )
    return value


def bounded(n, low, high):
    ensure(type(n) is int and low <= n <= high, "invalid_configuration")
    return n


def instrument(raw):
    if raw["asset"] in ("option", "future"):
        ensure("multiplier" in raw, "missing_multiplier")
    return Instrument(
        symbol=raw["symbol"],
        asset=raw["asset"],
        currency=raw["currency"],
        multiplier=dec(raw.get("multiplier", "1")),
        sector=raw.get("sector", "other"),
        bucket=raw.get("bucket", "net"),
        stock_symbol=raw.get("stock_symbol"),
    )


def position(raw):
    return Position(
        instrument(raw["instrument"]),
        dec(raw["quantity"]),
        *(
            maybe(raw.get(k))
            for k in (
                "cost",
                "mark",
                "value",
                "unrealized",
                "realized",
                "delta",
                "gamma",
                "vega",
                "theta",
                "rho",
            )
        ),
    )


def from_balance(raw):
    return Balance(
        raw["at"],
        raw["currency"],
        maybe(raw.get("equity")),
        maybe(raw.get("cash")),
        [position(p) for p in raw["positions"]],
        *(
            maybe(raw.get(k))
            for k in (
                "used",
                "available",
                "unrealized",
                "settled_cash",
                "excess_liquidity",
            )
        ),
    )


def from_fill(raw):
    return Fill(
        raw["key"],
        raw["at"],
        instrument(raw["instrument"]),
        dec(raw["quantity"]),
        dec(raw["price"]),
        maybe(raw.get("fee")),
        raw["fee_currency"],
        raw.get("strategy", "unassigned"),
        raw.get("group"),
        maybe(raw.get("reference")),
        raw.get("order"),
        raw.get("revision", 0),
        maybe(raw.get("before")),
        dec(raw.get("inventory_fee", "0")),
        raw.get("opening", False),
        raw.get("sequence", 0),
    )


def from_movement(row):
    return Movement(
        row["key"],
        row["at"],
        row["category"],
        dec(row["amount"]),
        row["currency"],
        row.get("symbol"),
        row.get("strategy", "unassigned"),
        row.get("group"),
    )


@dataclass(frozen=True, repr=False)
class Account:
    name: str
    source: str
    mode: str
    kind: str
    currency: str
    credentials: dict = field(default_factory=dict)
    options: dict = field(default_factory=dict)
    start: int = 0
    # Private, immutable selection for a single worker. Never included in a view.
    ibkr_account: str | None = None

    @property
    def scope(self):
        return token(self.source, self.mode, self.kind, self.currency, self.name)

    def attributes(self, symbol, default):
        info = self.options.get("instruments", {}).get(symbol, {})
        return info.get("asset", default), info.get("sector", "other")


@dataclass(frozen=True)
class HistoryPage:
    """An uncommitted interval. It never produces a public balance or a new watermark."""

    subject: str
    start: int
    until: int
    fills: list[Fill]
    moves: list[Movement]
    warnings: set[str]


@dataclass
class Snapshot:
    subject: str
    balance: Balance
    fills: list[Fill] = field(default_factory=list)
    moves: list[Movement] = field(default_factory=list)
    warnings: set[str] = field(default_factory=set)
    # E.g. "BTC" -> "BTCUSDT" for a spot deposit/withdrawal.
    transfers: dict = field(default_factory=dict)
    cash_coverage: list[tuple[int, int]] = field(default_factory=list)
    history_start: int | None = None


def configuration(path):
    # Close the preflight-to-exec race. Match the actual descriptor on both
    # sides of the read to the version pinned by the service manager.
    version = os.environ.get("FINANCE_ACCOUNTS_FILE_VERSION")
    generation = os.environ.get("FINANCE_ACCOUNTS_GENERATION")
    ensure(
        (version is None and generation is None)
        or (version and generation and re.fullmatch("[0-9a-f]{64}", generation)),
        "invalid_configuration",
    )
    conf = unpack(private_bytes(path, 256 * 1024, expected_version=version))
    ensure(
        isinstance(conf, dict) and set(conf) <= {"accounts", "interval_seconds"},
        "invalid_configuration",
    )
    interval = bounded(conf.get("interval_seconds", 120), 30, 3600)
    rows = conf["accounts"]
    ensure(isinstance(rows, list) and 1 <= len(rows) <= 24, "invalid_configuration")
    names = set()
    plans = []
    for row in rows:
        ensure(
            isinstance(row, dict)
            and set(row)
            <= {
                "id",
                "source",
                "mode",
                "type",
                "currency",
                "options",
                "lookback_days",
                "credentials",
            },
            "invalid_configuration",
        )
        name = alias(row["id"])
        source = row["source"]
        mode = row["mode"]
        kind = row["type"]
        currency = unit(row["currency"])
        opts = row.get("options", {})
        creds = row.get("credentials", {})
        ensure(
            name not in names and source in SOURCES and mode in MODES and kind in TYPES,
            "invalid_configuration",
        )
        names.add(name)
        ensure(
            isinstance(opts, dict) and isinstance(creds, dict), "invalid_configuration"
        )
        allowed = {"instruments", "annotations", "supplement"}
        if source == "ibkr":
            ensure(currency != "BASE", "invalid_currency")
            allowed.update({"client_id", "timezone", "reconcile_paper", "flex_xml"})
            ensure(
                mode in ("live", "paper") and kind in ("cash", "margin") and not creds,
                "invalid_configuration",
            )
            bounded(opts.get("client_id", 97), 1, 2**31 - 2)
            ensure(
                type(opts.get("reconcile_paper", False)) is bool
                and (mode == "paper" or not opts.get("reconcile_paper")),
                "invalid_configuration",
            )
        elif source == "statement":
            allowed.add("path")
            ensure(
                not creds and isinstance(opts.get("path"), str), "invalid_configuration"
            )
        elif source.startswith("binance"):
            allowed.add("symbols")
            ensure(
                currency == "USDT"
                and mode == "live"
                and kind == ("spot" if source == "binance_spot" else "perpetual"),
                "invalid_configuration",
            )
            ensure(
                set(creds) == {"api_key", "api_secret"}
                and all(
                    isinstance(v, str) and re.fullmatch("[0-9a-zA-Z_-]{16,256}", v)
                    for v in creds.values()
                ),
                "credentials",
            )
            symbols = opts.get("symbols")
            ensure(
                isinstance(symbols, list)
                and 1 <= len(symbols) <= 40
                and len(set(symbols)) == len(symbols)
                and all(
                    re.fullmatch(r"[A-Z0-9]{1,16}USDT", n) and n != "USDTUSDT"
                    for n in symbols
                ),
                "invalid_configuration",
            )
        else:
            ensure(
                currency == "USDC"
                and mode == "live"
                and kind == ("spot" if source.endswith("_spot") else "perpetual"),
                "invalid_configuration",
            )
            ensure(
                set(creds) == {"address"}
                and re.fullmatch("0x[a-fA-F0-9]{40}", creds["address"]),
                "credentials",
            )
        ensure(set(opts) <= allowed, "invalid_configuration")
        for k, v in opts.get("instruments", {}).items():
            label(k)
            ensure(set(v) <= {"asset", "sector"})
            if v.get("asset"):
                ensure(v["asset"] in ("stock", "etf", "other"), "invalid_configuration")
            label(v.get("sector", "other"))
        for k in ("annotations", "supplement", "path", "flex_xml"):
            if k in opts:
                ensure(Path(opts[k]).is_absolute(), "unsafe_file")
        days = bounded(row.get("lookback_days", 7), 1, 90)
        plans.append(
            Account(name, source, mode, kind, currency, creds, opts, days * DAY)
        )
    gateways = [p.mode for p in plans if p.source == "ibkr"]
    ensure(len(gateways) == len(set(gateways)), "duplicate_account")
    return interval, plans


def local_entries(data, prefix):
    fills = []
    moves = []
    for row in data.get("fills", []):
        item = instrument(row["instrument"])
        ensure(isinstance(row["id"], str) and 0 < len(row["id"]) <= 256)
        data_row = {
            **row,
            "key": token(prefix, "fill", row["id"]),
            "fee_currency": row.get("fee_currency", item.currency),
        }
        if row.get("order"):
            data_row["order"] = token("order", row["order"])
        fills.append(from_fill(data_row))
    for row in data.get("movements", []):
        ensure(isinstance(row["id"], str) and 0 < len(row["id"]) <= 256)
        moves.append(from_movement({**row, "key": token(prefix, "move", row["id"])}))
    return fills, moves


def statement(plan):
    """Atomic broker statement export or local simulation, explicitly identified."""
    raw = private_json(plan.options["path"])
    ensure(
        raw["account"] == plan.name
        and raw["mode"] == plan.mode
        and raw["version"] == 1,
        "account_mismatch",
    )
    subject = raw["identity"]
    ensure(isinstance(subject, str) and 1 <= len(subject) <= 256)
    fills, moves = local_entries(raw, "statement")
    return Snapshot(
        token("statement", subject, plan.mode),
        from_balance(raw["balance"]),
        fills,
        moves,
    )


def supplement(plan, batch):
    if path := plan.options.get("supplement"):
        raw = private_json(path)
        ensure(
            raw["account"] == plan.name
            and raw["version"] == 1
            and raw["mode"] == plan.mode,
            "account_mismatch",
        )
        fills, moves = local_entries(raw, "supplement")
        ensure(all(f.opening for f in fills), "opening_only")
        batch.fills.extend(fills)
        batch.moves.extend(moves)
        for start, end in raw.get("cash_coverage", []):
            ensure(
                type(start) is int
                and type(end) is int
                and 0 < start < end <= batch.balance.at,
                "invalid_time",
            )
            batch.cash_coverage.append((start, end))
    return batch


def annotations(plan):
    if not (path := plan.options.get("annotations")):
        return {}
    raw = private_json(path)
    ensure(raw["account"] == plan.name and raw["version"] == 1, "account_mismatch")
    result = {}
    for k, v in raw["orders"].items():
        ensure(
            re.fullmatch("[a-f0-9]{32}", k)
            and set(v) <= {"strategy", "group", "reference"}
        )
        result[k] = (
            label(v["strategy"]) if "strategy" in v else None,
            label(v["group"]) if v.get("group") else None,
            maybe(v.get("reference")),
        )
    return result
