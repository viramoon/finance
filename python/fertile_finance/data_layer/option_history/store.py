"""Single-writer private research ledger. Only completed projections are public to the API."""

from __future__ import annotations

from contextlib import closing, contextmanager
from dataclasses import dataclass, field
from datetime import date, timedelta
from decimal import Decimal
from functools import lru_cache
import fcntl
import os
from pathlib import Path
import sqlite3
import shutil
import stat

from ...core.market_policy import POLICY
from ...core.market_protocol import DecimalText
from ...core.option_contract import ALIASES as ALIASES, ROOT
from ..history_partitions import TOKEN, canonical, document, sessions
from ..history_storage import directory, external, file_version, private
from ..option_terms import OptionTerms, Terms
from . import repair
from ..ingest_minutes import OPTIONS, ledger, session_for

NAME = "options-v1.sqlite"
LEASE = "options-writer"
SCHEMA = Path(__file__).resolve().parents[4] / "sql/option-research.sql"
MORNING = set(POLICY["morning"])
VARIANTS = ("live", "ordered", "strict", "inclusive")
MS = 1_000_000
DAY = 86_400_000


def exact(n: Decimal | int | None) -> str:
    if n is None:
        raise ValueError("missing decimal")
    if not n:
        return "0"
    s = format(n, "f")
    return s.rstrip("0").rstrip(".") if "." in s else s


def root_name(text: str) -> str:
    if not isinstance(text, str) or not ROOT.fullmatch(text):
        raise ValueError("invalid option root")
    return text


def integer(value, lower, upper):
    if type(value) is not int or not lower <= value <= upper:
        raise ValueError("invalid integer setting")
    return value


def check_managed_grants():
    """Check only controller-supplied file identities. Never read broker credentials."""
    version = os.environ.get("FINANCE_OPTION_CONFIG_VERSION")
    radar = os.environ.get("FINANCE_OPTION_RADAR_VERSION")
    if version is None and radar is None:
        return
    try:
        base = Path(os.environ["FERTILE_ROOT"]) / "secrets"
        if (
            base.resolve() == base
            and file_version((base / "option-history.json").lstat()) == version
            and file_version((base / "market-radar.yaml").lstat()) == radar
        ):
            return
    except (OSError, KeyError):
        pass
    raise RuntimeError("option configuration changed. Rebuild the service plan")


THETA_TIER_FLOORS = {
    "value": "2020-01-01",
    "standard": "2016-01-01",
    "pro": "2012-06-01",
}
THETA_TIER_ITEMS = {
    "value": frozenset({"chain", "daily_oi", "minute_ohlcv"}),
    "standard": frozenset(
        {
            "chain",
            "daily_oi",
            "minute_ohlcv",
            "historical_trades_quotes",
            "eod_greeks",
        }
    ),
    "pro": frozenset(
        {
            "chain",
            "daily_oi",
            "minute_ohlcv",
            "historical_trades_quotes",
            "eod_greeks",
            "minute_greeks",
            "live_trades",
        }
    ),
}
THETA_HISTORICAL_ITEMS = (
    "chain",
    "daily_oi",
    "minute_ohlcv",
    "historical_trades_quotes",
    "eod_greeks",
    "minute_greeks",
)
THETA_ALL_ITEMS = (*THETA_HISTORICAL_ITEMS, "live_trades")
_ITEM_ALIASES = {
    "chain": "chain",
    "daily_oi": "daily_oi",
    "minute_ohlcv": "minute_ohlcv",
    "historical_trades_quotes": "historical_trades_quotes",
    "historical_trade_quote": "historical_trades_quotes",
    "trade_quotes": "historical_trades_quotes",
    "eod_greeks": "eod_greeks",
    "daily_greeks": "eod_greeks",
    "minute_greeks": "minute_greeks",
    "minutes": "minute_greeks",
    "live_trades": "live_trades",
}
_ITEM_TO_FIELD = {
    "chain": "chain",
    "daily_oi": "daily_oi",
    "minute_ohlcv": "minute_ohlcv",
    "historical_trades_quotes": "trade_quotes",
    "eod_greeks": "daily_greeks",
    "minute_greeks": "minutes",
    "live_trades": "live_trades",
}
_KIND_TO_ITEM = {
    "chain": "chain",
    "oi": "daily_oi",
    "ohlc": "minute_ohlcv",
    "eod": "eod_greeks",
    "minute": "minute_greeks",
    "ordered": "historical_trades_quotes",
    "strict": "historical_trades_quotes",
    "inclusive": "historical_trades_quotes",
}
_ALL_WORK_KINDS = (
    "quotes",
    "trades",
    "oi",
    "chain",
    "eod",
    "minute",
    "ohlc",
    "ohlc_live",
    "ordered",
    "strict",
    "inclusive",
)


def _option_day(value, label: str = "subscription history date") -> str:
    if not isinstance(value, str):
        raise ValueError(f"invalid {label}")
    try:
        parsed = date.fromisoformat(value)
    except ValueError:
        raise ValueError(f"invalid {label}") from None
    if parsed.isoformat() != value or not date(2012, 6, 1) <= parsed <= date(
        2100, 12, 31
    ):
        raise ValueError(f"invalid {label}")
    return value


def _pop_consistent(obj: dict, names: tuple[str, ...], label: str):
    found = False
    value = None
    for name in names:
        if name in obj:
            current = obj.pop(name)
            if found and current != value:
                raise ValueError(f"conflicting {label}")
            found = True
            value = current
    return found, value


def _resolve_end_date(
    raw_end, raw_mode, *, default_end: str | None = None
) -> tuple[str | None, str]:
    if raw_mode is not None and (
        not isinstance(raw_mode, str) or raw_mode not in ("continuous", "fixed")
    ):
        raise ValueError("invalid subscription history end mode")
    if raw_end is None or raw_end == "" or raw_end == "continuous":
        parsed_end = None
    else:
        parsed_end = _option_day(raw_end, "subscription history end")
    if raw_mode == "continuous":
        return None, "continuous"
    if raw_mode == "fixed":
        eff = parsed_end if parsed_end is not None else default_end
        if eff is None:
            raise ValueError("fixed history end mode requires an end date")
        return eff, "fixed"
    if parsed_end is not None:
        return parsed_end, "fixed"
    return default_end, ("fixed" if default_end is not None else "continuous")


@dataclass(frozen=True)
class Settings:
    license: str
    focus: tuple[str, ...]
    http_port: int = 25503
    interval_ms: int = 500
    premium: str = "100000"
    multipliers: dict[str, int] = field(default_factory=dict)
    minutes: bool = False
    all_roots: bool = False
    daily_greeks: bool = True
    # Include the close print. Some index and ETF options trade beyond 16:00.
    extra_minutes: dict[str, int] = field(default_factory=dict)
    start_minute: int = 570
    slice_minutes: int = 10
    min_free_mb: int = 2048
    # OHLC and Trade Quote have independent entitlements.
    trade_quotes: bool = True
    ohlc: str = "off"
    intraday_ohlc: tuple[str, ...] = ()
    # The Terminal subscription, not the cash market roster, determines coverage.
    history_start: str | None = None
    backfill_batch_days: int = 2
    all_details: bool = False
    archive_config: str | None = None

    # None is the old in-memory replay format. File-loaded plans are always strict,
    # even when an older host did not provide a terms database.
    contract_catalog: str | None = field(default=None, compare=False)
    chain: bool = True
    daily_oi: bool = True
    minute_ohlcv: bool | None = None
    live_trades: bool = False
    tier: str | None = None
    history_end: str | None = None
    history_end_mode: str = "continuous"
    item_ranges: dict[str, tuple[str | None, str | None]] = field(default_factory=dict)

    def __post_init__(self):
        if self.history_end is not None and self.history_end_mode == "continuous":
            object.__setattr__(self, "history_end_mode", "fixed")
        elif self.history_end is None and self.history_end_mode == "fixed":
            object.__setattr__(self, "history_end_mode", "continuous")

    @property
    def historical_trades_quotes(self) -> bool:
        return self.trade_quotes

    @property
    def eod_greeks(self) -> bool:
        return self.daily_greeks

    @property
    def minute_greeks(self) -> bool:
        return self.minutes

    def item_enabled(self, item: str) -> bool:
        canon = _ITEM_ALIASES.get(item)
        if canon is None:
            raise ValueError("unknown option item")
        if canon == "minute_ohlcv":
            if self.minute_ohlcv is None:
                return self.ohlc != "off"
            return bool(self.minute_ohlcv) and self.ohlc != "off"
        return bool(getattr(self, _ITEM_TO_FIELD[canon]))

    def kind_enabled(self, kind: str) -> bool:
        if kind == "ohlc_live":
            return self.item_enabled("minute_ohlcv")
        if kind in ("quotes", "trades"):
            return self.all_roots and any(
                self.item_enabled(item) for item in THETA_HISTORICAL_ITEMS
            )
        item = _KIND_TO_ITEM.get(kind)
        if item is None:
            return False
        return self.item_enabled(item)

    def kind_bounds(self, kind: str) -> tuple[str | None, str | None]:
        if kind == "ohlc_live":
            return self.history_start, None
        if kind in ("quotes", "trades"):
            return self.effective_history_window()
        item = _KIND_TO_ITEM.get(kind)
        if item is not None and item in self.item_ranges:
            return self.item_ranges[item]
        return self.history_start, self.history_end

    def effective_history_window(self) -> tuple[str | None, str | None]:
        enabled_items = [
            item for item in THETA_HISTORICAL_ITEMS if self.item_enabled(item)
        ]
        if not enabled_items:
            return self.history_start, self.history_end
        starts = []
        ends = []
        unbounded = False
        for item in enabled_items:
            lo, hi = self.item_ranges.get(item, (self.history_start, self.history_end))
            if lo is not None:
                starts.append(lo)
            if hi is None:
                unbounded = True
            else:
                ends.append(hi)
        eff_start = min(starts) if starts else self.history_start
        eff_end = None if unbounded else (max(ends) if ends else self.history_end)
        return eff_start, eff_end

    def allows_day(self, kind: str, day: date | str) -> bool:
        if not self.kind_enabled(kind):
            return False
        lo, hi = self.kind_bounds(kind)
        text = str(day)
        if lo is not None and text < lo:
            return False
        if hi is not None and text > hi:
            return False
        return True

    def history_plan(self) -> dict:
        items = {}
        for item in THETA_HISTORICAL_ITEMS:
            lo, hi = self.item_ranges.get(item, (self.history_start, self.history_end))
            items[item] = {
                "enabled": self.item_enabled(item),
                "history_start": lo,
                "history_end": hi,
                "end_mode": "fixed" if hi is not None else "continuous",
            }
        items["live_trades"] = {
            "enabled": self.live_trades,
            "live_only": True,
            "history_start": None,
            "history_end": None,
        }
        return {
            "tier": self.tier,
            "history_start": self.history_start,
            "history_end": self.history_end,
            "history_end_mode": self.history_end_mode,
            "items": items,
        }

    def multiplier(self, root: str):
        if self.contract_catalog is not None:
            return None
        return self.multipliers.get(
            root, None if any(x.isdigit() for x in root) else 100
        )

    def terms(self, reader: OptionTerms, name: str, at: int):
        if self.contract_catalog is not None:
            return reader.at(name, at)
        return Terms(self.multiplier(name.partition(":")[0]), reason="legacy_replay")

    @classmethod
    def load(cls, path: Path):
        check_managed_grants()
        obj = document(
            private(
                path, expected_version=os.environ.get("FINANCE_OPTION_CONFIG_VERSION")
            )
        )
        check_managed_grants()
        for flag in ("record_local", "derive_non_display", "display_live"):
            if obj.pop(flag, None) is not True:
                raise ValueError("local option license required")
        path_value = obj.setdefault("contract_catalog", "")
        if not isinstance(path_value, str) or (
            path_value
            and (
                not Path(path_value).is_absolute()
                or Path(path_value).name != "contracts.sqlite"
                or Path(path_value).resolve() != Path(path_value)
            )
        ):
            raise ValueError("invalid terms path")
        roots = obj.get("focus")
        if (
            not isinstance(roots, list)
            or len(roots) > 500
            or (not roots and not obj.get("all_roots"))
        ):
            raise ValueError("expected option focus list")
        obj["focus"] = tuple(root_name(x) for x in roots)
        hot = obj.get("intraday_ohlc", [])
        if not isinstance(hot, list):
            raise ValueError("expected intraday option roots")
        obj["intraday_ohlc"] = tuple(root_name(x) for x in hot)

        # Normalize #310 shared history dates & per-item aliases while staying backward compatible.
        has_start, raw_start = _pop_consistent(
            obj, ("history_start", "start_date"), "history_start"
        )
        if has_start:
            obj["history_start"] = (
                None
                if raw_start in (None, "")
                else _option_day(raw_start, "subscription history start")
            )
        _, raw_end = _pop_consistent(obj, ("history_end", "end_date"), "history_end")
        _, raw_end_mode = _pop_consistent(
            obj, ("history_end_mode", "end_mode"), "history_end_mode"
        )
        eff_end, eff_end_mode = _resolve_end_date(raw_end, raw_end_mode)
        obj["history_end"] = eff_end
        obj["history_end_mode"] = eff_end_mode

        explicit_switches: dict[str, bool] = {}
        for canon, names in (
            ("chain", ("chain",)),
            ("daily_oi", ("daily_oi",)),
            ("minute_ohlcv", ("minute_ohlcv",)),
            (
                "historical_trades_quotes",
                ("trade_quotes", "historical_trades_quotes", "historical_trade_quote"),
            ),
            ("eod_greeks", ("daily_greeks", "eod_greeks")),
            ("minute_greeks", ("minutes", "minute_greeks")),
            ("live_trades", ("live_trades",)),
        ):
            found, val = _pop_consistent(obj, names, canon)
            if found:
                if type(val) is not bool:
                    raise ValueError("invalid switches")
                explicit_switches[canon] = val
                obj[_ITEM_TO_FIELD[canon]] = val

        raw_items = obj.pop("items", None)
        raw_per_dates = obj.pop("per_product_dates", None)
        item_ranges: dict[str, tuple[str | None, str | None]] = {}

        def _parse_item_window(canon: str, entry: object) -> None:
            if not isinstance(entry, dict):
                raise ValueError("invalid option item configuration")
            allowed_keys = {
                "enabled",
                "history_start",
                "start_date",
                "history_end",
                "end_date",
                "history_end_mode",
                "end_mode",
                "eligible",
                "live_only",
                "label",
            }
            if set(entry) - allowed_keys:
                raise ValueError("invalid option item configuration")
            copy = dict(entry)
            if "enabled" in copy:
                flag = copy.pop("enabled")
                if type(flag) is not bool:
                    raise ValueError("invalid switches")
                if canon in explicit_switches and explicit_switches[canon] != flag:
                    raise ValueError("conflicting option item switch")
                explicit_switches[canon] = flag
                obj[_ITEM_TO_FIELD[canon]] = flag
            has_is, raw_is = _pop_consistent(
                copy, ("history_start", "start_date"), f"{canon} history_start"
            )
            has_ie, raw_ie = _pop_consistent(
                copy, ("history_end", "end_date"), f"{canon} history_end"
            )
            has_im, raw_im = _pop_consistent(
                copy, ("history_end_mode", "end_mode"), f"{canon} history_end_mode"
            )
            if canon == "live_trades":
                if (
                    (has_is and raw_is not in (None, ""))
                    or (has_ie and raw_ie not in (None, ""))
                    or (has_im and raw_im == "fixed")
                ):
                    raise ValueError(
                        "live_trades does not accept historical date bounds"
                    )
                return
            if not (has_is or has_ie or has_im):
                return
            item_start = (
                obj.get("history_start")
                if (not has_is or raw_is in (None, ""))
                else _option_day(raw_is, f"{canon} history start")
            )
            item_end, _ = _resolve_end_date(
                raw_ie if has_ie else None,
                raw_im if has_im else None,
                default_end=None if has_ie else obj.get("history_end"),
            )
            if (
                item_start is not None
                and item_end is not None
                and item_end < item_start
            ):
                raise ValueError("invalid subscription history range")
            bounds = (item_start, item_end)
            if canon in item_ranges and item_ranges[canon] != bounds:
                raise ValueError("conflicting per-product option dates")
            item_ranges[canon] = bounds

        if raw_items is not None:
            if not isinstance(raw_items, dict):
                raise ValueError("invalid option items")
            for raw_key, entry in raw_items.items():
                canon = _ITEM_ALIASES.get(raw_key)
                if canon is None:
                    raise ValueError("unknown option item")
                _parse_item_window(canon, entry)

        if raw_per_dates is not None:
            if not isinstance(raw_per_dates, dict):
                raise ValueError("invalid per_product_dates")
            for raw_key, entry in raw_per_dates.items():
                canon = _ITEM_ALIASES.get(raw_key)
                if canon is None:
                    raise ValueError("unknown option item")
                _parse_item_window(canon, entry)

        if item_ranges:
            obj["item_ranges"] = item_ranges

        if "minute_ohlcv" in explicit_switches:
            enabled = explicit_switches["minute_ohlcv"]
            if "ohlc" not in obj:
                obj["ohlc"] = (
                    ("all" if obj.get("all_roots") else "focus") if enabled else "off"
                )
            elif enabled != (obj["ohlc"] != "off"):
                raise ValueError("invalid OHLC selection")

        cfg = cls(**obj)
        if cfg.archive_config is not None:
            external(Path(cfg.archive_config))
        if cfg.history_start is not None:
            _option_day(cfg.history_start, "subscription history start")
        if cfg.history_end is not None:
            _option_day(cfg.history_end, "subscription history end")
            if cfg.history_start is not None and cfg.history_end < cfg.history_start:
                raise ValueError("invalid subscription history range")
        if cfg.tier is not None:
            if not isinstance(cfg.tier, str) or cfg.tier not in THETA_TIER_FLOORS:
                raise ValueError("invalid option tier")
            allowed_items = THETA_TIER_ITEMS[cfg.tier]
            for item in THETA_ALL_ITEMS:
                if cfg.item_enabled(item) and item not in allowed_items:
                    raise ValueError("option item exceeds subscription tier")
            floor = THETA_TIER_FLOORS[cfg.tier]
            if cfg.history_start is not None and cfg.history_start < floor:
                raise ValueError("invalid subscription history start")
            for item_start, _ in cfg.item_ranges.values():
                if item_start is not None and item_start < floor:
                    raise ValueError("invalid subscription history start")
        if type(cfg.all_details) is not bool or (cfg.all_details and not cfg.all_roots):
            raise ValueError("market detail requires daily directories")
        if not TOKEN.fullmatch(cfg.license) or len(set(roots)) != len(roots):
            raise ValueError("invalid settings")
        integer(cfg.http_port, 1, 65535)
        integer(cfg.interval_ms, 250, 60000)
        integer(cfg.start_minute, 0, 570)
        integer(cfg.slice_minutes, 1, 1440)
        integer(cfg.min_free_mb, 128, 10_000_000)
        integer(cfg.backfill_batch_days, 1, 30)
        if any(
            type(b) is not bool
            for b in (
                cfg.all_roots,
                cfg.minutes,
                cfg.daily_greeks,
                cfg.trade_quotes,
                cfg.chain,
                cfg.daily_oi,
                cfg.live_trades,
            )
        ) or (cfg.minute_ohlcv is not None and type(cfg.minute_ohlcv) is not bool):
            raise ValueError("invalid switches")
        if (
            cfg.ohlc not in ("off", "focus", "all")
            or (cfg.ohlc == "all" and not cfg.all_roots)
            or (hot and cfg.ohlc == "off")
            or len(set(hot)) != len(hot)
            or not set(hot).issubset(roots)
        ):
            raise ValueError("invalid OHLC selection")
        if not Decimal(0) < DecimalText(cfg.premium).decimal <= 10**15:
            raise ValueError("invalid threshold")
        for mapping, lower, upper in (
            (cfg.multipliers, 1, 1000000),
            (cfg.extra_minutes, 0, 479),
        ):
            if not isinstance(mapping, dict):
                raise ValueError("invalid root overrides")
            for root, value in mapping.items():
                root_name(root)
                integer(value, lower, upper)
        return cfg

    def scope(self):
        identity = [sorted(self.focus), self.daily_greeks, self.minutes, self.all_roots]
        if self.ohlc != "off" or not self.trade_quotes:
            identity.extend([self.trade_quotes, self.ohlc, sorted(self.intraday_ohlc)])
        if self.all_details:
            identity.append("all-details")
        if self.history_start:
            identity.append(self.history_start)
        extras: dict[str, object] = {}
        if not self.chain:
            extras["chain"] = False
        if not self.daily_oi:
            extras["daily_oi"] = False
        if self.live_trades:
            extras["live_trades"] = True
        if self.history_end is not None:
            extras["history_end"] = self.history_end
        if self.item_ranges:
            extras["item_ranges"] = {
                k: list(v) for k, v in sorted(self.item_ranges.items())
            }
        if extras:
            identity.append(extras)
        return canonical(identity)

    def projection_version(self):
        return (
            self.legacy_version()
            if self.contract_catalog is None
            else canonical(["terms.v2", self.legacy_version()]).decode()
        )

    def legacy_version(self):
        return canonical(
            [
                self.premium,
                self.multipliers,
                self.start_minute,
                self.extra_minutes,
                self.slice_minutes,
            ]
        ).decode()

    def bounds(self, day: date, root: str) -> tuple[int, int]:
        close = close_minute(day) + self.extra_minutes.get(root, 0)
        return self.start_minute * 60000, close * 60000 + 1


@lru_cache(maxsize=8192)
def prior(day: date):
    return sessions(day - timedelta(days=16), day - timedelta(days=1))[-1].day


@lru_cache(maxsize=8192)
def following(day: date):
    return sessions(day + timedelta(days=1), day + timedelta(days=16))[0].day


@lru_cache(maxsize=8192)
def close_minute(day: date):
    s = session_for(day)
    return 570 + (s.closes - s.opens) // (60000 * MS)


def midnight(day: date) -> int:
    return session_for(day).opens - 570 * 60_000 * MS


def last_trade(root: str, expiry: date):
    return prior(expiry) if root in MORNING else expiry


class StorageLow(RuntimeError):
    """Do not compete with the live recorder for the reserved disk space."""


def require_space(base, cfg, reserve=0):
    if shutil.disk_usage(base).free < cfg.min_free_mb * 1024**2 + reserve:
        raise StorageLow("storage_low")


def writable(db, cfg):
    path = db.execute("PRAGMA database_list").fetchone()[2]
    if path:
        require_space(Path(path).parent, cfg)


def selected_scope(db, cfg):
    db.execute("CREATE TEMP TABLE IF NOT EXISTS selected(root TEXT PRIMARY KEY)")
    db.execute("DELETE FROM selected")
    db.executemany("INSERT INTO selected VALUES(?)", ((r,) for r in cfg.focus))
    db.execute("CREATE TEMP TABLE IF NOT EXISTS hot(root TEXT PRIMARY KEY)")
    db.execute("DELETE FROM hot")
    db.executemany("INSERT INTO hot VALUES(?)", ((r,) for r in cfg.intraday_ohlc))
    db.execute(
        """CREATE TEMP TABLE IF NOT EXISTS kind_bounds(
           kind TEXT PRIMARY KEY, enabled INTEGER NOT NULL, lo TEXT NOT NULL, hi TEXT NOT NULL)"""
    )
    db.execute("DELETE FROM kind_bounds")
    bound_rows = []
    for kind in _ALL_WORK_KINDS:
        lo, hi = cfg.kind_bounds(kind)
        bound_rows.append(
            (kind, int(cfg.kind_enabled(kind)), lo or "", hi or "9999-12-31")
        )
    db.executemany("INSERT INTO kind_bounds VALUES(?,?,?,?)", bound_rows)
    allowed = """EXISTS (
        SELECT 1 FROM kind_bounds kb
        WHERE kb.kind=work.kind AND kb.enabled=1 AND work.day>=kb.lo AND work.day<=kb.hi
    ) AND CASE
        WHEN kind IN ('quotes','trades') THEN ?1
        WHEN kind IN ('oi','chain') THEN ?1 OR root IN selected
        WHEN kind='eod' THEN ?2 AND (?1 OR root IN selected)
        WHEN kind='minute' THEN ?3 AND (?7 OR root IN selected)
        WHEN kind='ohlc' THEN ?4 OR (?5 AND root IN selected)
        WHEN kind='ohlc_live' THEN ?5 AND root IN hot
        ELSE ?6 AND (?7 OR root IN selected) END"""
    return allowed, (
        cfg.all_roots,
        cfg.daily_greeks,
        cfg.minutes,
        cfg.ohlc == "all",
        cfg.ohlc != "off",
        cfg.trade_quotes,
        cfg.all_details,
    )


def apply_scope(db, cfg, *, force=False):
    """Suspend stale requests on entitlement changes, retaining all past evidence."""
    key = cfg.scope().decode()
    if (
        not force
        and db.execute("SELECT 1 FROM active_scope WHERE identity=?", (key,)).fetchone()
    ):
        return
    with db:
        allowed, flags = selected_scope(db, cfg)
        db.execute(
            f"UPDATE work SET state='paused' WHERE state IN ('retry','waiting') AND NOT ({allowed})",
            flags,
        )
        db.execute(
            f"""UPDATE work SET state=CASE
                WHEN reason IN ('terminal','throttled','invalid','unreported') THEN 'retry'
                ELSE 'waiting' END WHERE state='paused' AND ({allowed})""",
            flags,
        )
        db.execute("DELETE FROM active_scope")
        db.execute("INSERT INTO active_scope VALUES(?)", (key,))


def verify_tape(tape, cfg):
    row = tape.execute(
        "SELECT license FROM tape_owner WHERE id=1 AND version=1"
    ).fetchone()
    if row is None or row[0] != cfg.license:
        raise ValueError("tape grant mismatch")


def check_writer(base):
    """Validate the lock without acquiring it during a rolling preflight."""
    if not os.access(base, os.R_OK | os.W_OK | os.X_OK):
        raise ValueError("unwritable option directory")
    if os.path.lexists(base / LEASE):
        info = (base / LEASE).lstat()
        if (
            not stat.S_ISDIR(info.st_mode)
            or info.st_uid != os.getuid()
            or stat.S_IMODE(info.st_mode) != 0o700
        ):
            raise ValueError("unsafe option writer directory")
    for name in ("options-writer.lock", NAME):
        try:
            info = (base / name).lstat()
        except FileNotFoundError:
            continue
        if (
            not stat.S_ISREG(info.st_mode)
            or info.st_nlink != 1
            or info.st_uid != os.getuid()
            or stat.S_IMODE(info.st_mode) != 0o600
        ):
            raise ValueError("unsafe option writer file")


def study_present(base):
    """Match the API reader's checks, including sidecars left by an unclean stop."""
    path = external(base / NAME)
    exists = False
    for suffix in ("", "-wal", "-shm", "-journal"):
        try:
            info = path.with_name(NAME + suffix).lstat()
        except FileNotFoundError:
            continue
        if (
            (suffix and not exists)
            or not stat.S_ISREG(info.st_mode)
            or info.st_nlink != 1
            or info.st_uid != os.getuid()
            or info.st_mode & 0o077
        ):
            raise ValueError("unsafe options database")
        exists = True
    return exists


@contextmanager
def research(base: Path, cfg: Settings, *, write: bool):
    """Serialize writers with a crash-released lock, never lock the live tape."""
    path = external(base / NAME)
    if (base / OPTIONS).exists():
        with ledger(base, OPTIONS) as tape:
            verify_tape(tape, cfg)
    lock = lease = None
    try:
        if write:
            require_space(base, cfg)
            check_writer(base)
            # The radar owner exclusively locks the parent. A separate private
            # directory keeps the lease valid even if the lock file is rotated.
            lease = os.open(
                directory(base / LEASE), os.O_DIRECTORY | os.O_NOFOLLOW | os.O_CLOEXEC
            )
            fcntl.flock(lease, fcntl.LOCK_EX | fcntl.LOCK_NB)
            lock = os.open(
                external(base / "options-writer.lock"),
                os.O_CREAT | os.O_NOFOLLOW | os.O_CLOEXEC | os.O_RDWR | os.O_NONBLOCK,
                0o600,
            )
            info = os.fstat(lock)
            if (
                not stat.S_ISREG(info.st_mode)
                or info.st_nlink != 1
                or info.st_uid != os.getuid()
                or info.st_mode & 0o077
            ):
                raise ValueError("unsafe writer lock")
            fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
            if not study_present(base):
                path.touch(mode=0o600, exist_ok=False)
        if not study_present(base):
            raise ValueError("missing options database")
        mode = "rw" if write else "ro"
        with closing(
            sqlite3.connect(f"{path.as_uri()}?mode={mode}", uri=True, timeout=5)
        ) as db:
            db.row_factory = sqlite3.Row
            db.execute("PRAGMA trusted_schema=OFF")
            db.execute("PRAGMA cache_size=-65536")
            if write:
                db.execute("PRAGMA journal_mode=WAL")
                db.execute("PRAGMA synchronous=FULL")
                db.executescript(SCHEMA.read_text())
                with db:
                    db.execute(
                        "INSERT OR IGNORE INTO option_owner VALUES(1,1,?,?)",
                        (cfg.license, cfg.projection_version()),
                    )
            else:
                db.execute("PRAGMA query_only=ON")
            row = db.execute(
                "SELECT license,settings FROM option_owner WHERE id=1 AND version=1"
            ).fetchone()
            if row and write and cfg.contract_catalog is not None:
                with db:
                    repair.update(db, cfg, tuple(row))
                row = db.execute(
                    "SELECT license,settings FROM option_owner WHERE id=1 AND version=1"
                ).fetchone()
            accepted = {cfg.projection_version()}
            if not write:
                accepted.add(canonical(["terms.v2", cfg.legacy_version()]).decode())
            if not row or row[0] != cfg.license or row[1] not in accepted:
                raise ValueError("incompatible option owner or settings")
            if write:
                apply_scope(db, cfg)
            yield db
    finally:
        if lock is not None:
            os.close(lock)
        if lease is not None:
            os.close(lease)
