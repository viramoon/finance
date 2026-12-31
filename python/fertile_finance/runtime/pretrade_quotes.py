"""Private, read-only local L1. No supplier sessions or network fallbacks."""

from dataclasses import dataclass
from datetime import date, datetime
from decimal import Decimal
from hashlib import sha256
import os
from pathlib import Path
import re
import socket
import stat
import time
from zoneinfo import ZoneInfo

from ..core.market_protocol import U64Text
from ..data_layer.history_storage import external, private
from ..core.market_policy import cash_instrument
from .execution_checks import Halt, require
from .execution_layer import Book, money

NY = ZoneInfo("America/New_York")
SECOND = 1_000_000_000
AGE = 3 * SECOND
ERRORS = (OSError, KeyError, ValueError, TypeError, RecursionError, OverflowError)


def _regular(now):
    from ..data_layer.ingest_minutes import session_for

    return session_for(datetime.fromtimestamp(now // SECOND, NY).date())


def _checked(read, *, option=False):
    """Re-read on reservation, then use only time arithmetic under the broker lock."""

    def get():
        try:
            row = read()
            quote = row["quote"]
            event = U64Text(quote["ts_event"]).integer
            received = U64Text(row["received_ns"]).integer
            require(
                re.fullmatch("[0-9a-f]{32}", row["generation"])
                and type(quote["sequence"]) is int
                and 0 <= quote["sequence"] < 2**64,
                "invalid_quote",
            )
            bid, ask, bid_size, ask_size = (
                money(quote[k]) for k in ("bid", "ask", "bid_size", "ask_size")
            )
            require(
                bid <= ask
                and all(v == v.to_integral_value() for v in (bid_size, ask_size)),
                "invalid_quote",
            )
            # Do not use a trade price or timestamp as a replacement for either side.
            session = _regular(event)
            require(session.opens <= event < session.closes, "outside_session")

            def fresh():
                now = time.time_ns()
                require(
                    0 <= now - event <= AGE and 0 <= now - received <= AGE,
                    "stale_quote",
                )
                require(session.opens <= now < session.closes, "outside_session")

            fresh()
            return (
                row["generation"],
                quote["sequence"],
                event,
                received,
                bid,
                ask,
                bid_size,
                ask_size,
                quote.get("instrument_id"),
            ), fresh
        except ERRORS:
            raise Halt("invalid_quote") from None

    values, fresh = get()

    def verify():
        require(get()[0] == values, "quote_changed")

    return Book(
        values[4],
        values[5],
        verify,
        fresh,
        values[6],
        values[7],
        option,
        min(values[2], values[3]),
        values[8],
    )


@dataclass(frozen=True)
class Equity:
    """A separate grant binds the existing collector series and non-display use."""

    directory: Path
    grant: Path
    digest: str
    license: str
    version: str

    @property
    def source(self):
        return "equs-mini-mbp-1:" + self.digest

    @staticmethod
    def supports(symbol):
        return isinstance(symbol, str) and cash_instrument(symbol)

    @classmethod
    def instrument(cls, name):
        """Normalize reviewed data requests for this feed. Preserve other IDs."""
        parts = name.split(":")
        if len(parts) == 3 and parts[0] in ("stock", "etf"):
            symbol = ".".join(parts[1:])
            if cls.supports(symbol):
                return symbol
        return name

    @classmethod
    def asset(cls, name):
        """Only a validated, typed ETF identity changes the legacy cash-share default."""
        return (
            "etf"
            if name.startswith("etf:") and cls.instrument(name) != name
            else "stock"
        )

    @property
    def series(self):
        from ..data_layer.history_partitions import Series

        return Series(
            "databento",
            "equs.mini",
            "bars.1m",
            self.license,
            self.version,
            30,
            "raw_unadjusted",
        )

    @classmethod
    def open(cls, path: Path):
        from ..data_layer.history_partitions import TOKEN, VERSION, document

        try:
            raw = private(path)
            cfg = document(raw)
            require(
                set(cfg)
                == {
                    "directory",
                    "non_display_execution",
                    "schema",
                    "license",
                    "version",
                }
                and cfg["non_display_execution"] is True
                and TOKEN.fullmatch(cfg["license"])
                and VERSION.fullmatch(cfg["version"]),
                "quote_not_authorized",
            )
            require(cfg["schema"] == "mbp-1", "unsupported_quote_schema")
            return cls(
                external(Path(cfg["directory"])),
                path,
                sha256(raw).hexdigest(),
                cfg["license"],
                cfg["version"],
            )
        except ERRORS:
            raise Halt("quote_not_authorized") from None

    def book(self, symbol: str) -> Book:
        from ..data_layer import databento_l1

        require(self.supports(symbol), "unsupported_execution_asset")
        ticker = symbol.split(".")[0]
        series = self.series

        def read():
            require(Equity.open(self.grant) == self, "quote_not_authorized")
            row = databento_l1.latest(
                self.directory, series, ticker, "mbp-1", max_age_ms=3000
            )
            if row is None:
                raise Halt("local_quote_unavailable")
            require(
                row["dataset"] == "EQUS.MINI"
                and row["series"] == series.identity
                and row["schema"] == "mbp-1"
                and row["symbol"] == ticker,
                "wrong_quote_source",
            )
            return row

        return _checked(read)


def select(source: str | None, path: Path | None, *, offline=False):
    """Only the explicit rollback choice can request a broker data session."""
    if source == "ibkr-frozen":
        require(path is None, "invalid_source")
        return None
    if source in (None, "equs-mini"):
        if path is None:
            if offline:
                return None
            raise Halt("quote_not_authorized")
        return Equity.open(path)
    raise Halt("unsupported_quote_schema")


@dataclass(frozen=True)
class Option:
    root: str
    expiration: date
    strike: str
    right: str

    @property
    def native_id(self):
        self.key()
        from ..core.option_contract import OptionContract

        return OptionContract(
            self.root, self.expiration, int(Decimal(self.strike) * 1000), self.right
        ).contract_id

    def key(self):
        require(
            isinstance(self.root, str)
            and re.fullmatch(r"[A-Z][A-Z0-9.\-]{0,23}", self.root)
            and ".." not in self.root
            and not re.fullmatch(r"D?U[0-9]+", self.root)
            and type(self.expiration) is date
            and self.right in ("C", "P")
            and isinstance(self.strike, str)
            and re.fullmatch(r"(0|[1-9][0-9]{0,8})(\.[0-9]{1,3})?", self.strike)
            and Decimal(0) < Decimal(self.strike) <= Decimal(100000000),
            "invalid_contract",
        )
        strike = (
            self.strike.rstrip("0").rstrip(".") if "." in self.strike else self.strike
        )
        return dict(
            root=self.root,
            expiration=self.expiration.isoformat(),
            strike=strike,
            right=self.right,
        )


@dataclass(frozen=True)
class Options:
    directory: Path

    def _request(self, **query):
        from ..data_layer.history_partitions import canonical, document

        try:
            directory = external(self.directory)
            path = external(directory / "theta-l1.sock")
            for obj, kind, mode in (
                (directory, stat.S_ISDIR, 0o700),
                (path, stat.S_ISSOCK, 0o600),
            ):
                info = obj.lstat()
                require(
                    kind(info.st_mode)
                    and info.st_uid == os.getuid()
                    and stat.S_IMODE(info.st_mode) == mode,
                    "unsafe_quote_socket",
                )
            raw = canonical(query) + b"\n"
            require(len(raw) <= 65536, "quote_request_too_large")
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as client:
                client.settimeout(1)
                client.connect(str(path))
                client.sendall(raw)
                with client.makefile("rb") as f:
                    response = f.readline(4097)
                require(
                    len(response) <= 4096 and response.endswith(b"\n"), "invalid_quote"
                )
                row = document(response)
            if "error" in row:
                reason = row["error"]
                if reason in (
                    "subscription_rejected",
                    "protected_capacity",
                    "invalid_contract",
                    "invalid_candidate",
                    "quote_capacity",
                    "quote_unavailable",
                ):
                    raise Halt(reason)
                raise Halt("invalid_quote")
            return row
        except ERRORS:
            raise Halt("local_quote_unavailable") from None

    def portfolio(self, positions, orders):
        return self._request(
            op="portfolio",
            positions=[k.key() for k in positions],
            orders=[k.key() for k in orders],
        )

    def candidate(self, contract: Option, ttl_seconds: int):
        return self._request(
            op="candidate", contract=contract.key(), ttl_seconds=ttl_seconds
        )

    def remove(self, contract: Option):
        return self._request(op="remove", contract=contract.key())

    def latest(self, contract: Option):
        key = contract.key()
        row = self._request(op="latest", contract=key)
        require(
            row.get("contract") == key
            and row.get("dataset") == "THETA"
            and row.get("schema") == "quote",
            "wrong_quote_source",
        )
        return row

    def verified_book(
        self, contract: Option, *, catalog: Path, version: str, multiplier: int
    ) -> Book:
        """Prove the same identity and terms at the tick and at each reservation check."""
        from ..data_layer.option_terms import OptionTerms

        def checked():
            row = self.latest(contract)
            at = U64Text(row["quote"]["ts_event"]).integer
            terms = OptionTerms(catalog).window(
                contract.native_id, at, time.time_ns() + 1
            )
            require(
                terms.version == version
                and terms.multiplier == multiplier
                and type(multiplier) is int
                and bool(version),
                "unknown_multiplier",
            )
            return row

        return _checked(checked, option=True)

    def book(self, contract: Option) -> Book:
        require(isinstance(contract, Option), "invalid_contract")
        return _checked(lambda: self.latest(contract), option=True)
