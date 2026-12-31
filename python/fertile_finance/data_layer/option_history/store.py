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
        cfg = cls(**obj)
        if cfg.archive_config is not None:
            external(Path(cfg.archive_config))
        if cfg.history_start is not None and (
            not isinstance(cfg.history_start, str)
            or not date(2012, 6, 1)
            <= date.fromisoformat(cfg.history_start)
            <= date(2100, 12, 31)
        ):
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
            for b in (cfg.all_roots, cfg.minutes, cfg.daily_greeks, cfg.trade_quotes)
        ):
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
    allowed = """day >= ?8 AND CASE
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
        cfg.history_start or "",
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
