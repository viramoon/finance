"""Only speak v3 CSV to the loopback Terminal. No credentials or HTTP redirects."""

from contextlib import closing, contextmanager, nullcontext
import csv
from dataclasses import dataclass
from datetime import date
import http.client
from tempfile import TemporaryFile
from time import monotonic_ns, time_ns
from urllib.parse import urlencode

from ...core.source_events import observe
from ..ingest_snapshots import RequestError
from ..backfill import dispatch
from .store import DAY, MS, VARIANTS, check_managed_grants, midnight, require_space

from ...core.object_ref import check_pinned_version
from ...core.option_contract import OptionContract
from ...core.research_plan import check_int

MAX_BYTES = 512 * 1024**2
MAX_LINE = 16384


def clock(ms: int):
    return f"{ms // 3600000:02d}:{ms // 60000 % 60:02d}:{ms // 1000 % 60:02d}.{ms % 1000:03d}"


@dataclass(frozen=True)
class QuoteWindow:
    """One demand on a single listed contract. Half-open New York milliseconds."""

    contract: OptionContract
    day: date
    lo: int
    hi: int
    source_version: str
    multiplier: int
    delay_ns: int

    def __post_init__(self):
        if not isinstance(self.contract, OptionContract) or type(self.day) is not date:
            raise ValueError("expected an option and session")
        if self.day > self.contract.expiry or not isinstance(self.source_version, str):
            raise ValueError("expired contract or missing version")
        check_pinned_version(self.source_version)
        check_int(self.lo, low=0, high=DAY - 1)
        check_int(self.hi, low=self.lo + 1, high=min(self.lo + 600_000, DAY))
        check_int(self.multiplier, low=1, high=10**6)
        check_int(self.delay_ns, low=0, high=DAY * MS)

    def stamp(self, ms: int) -> int:
        return midnight(self.day) + ms * MS


def request(job, today):
    if isinstance(job, QuoteWindow):
        contract = job.contract
        return "history/quote", {
            "date": job.day.strftime("%Y%m%d"),
            "symbol": contract.root,
            "expiration": contract.expiry.strftime("%Y%m%d"),
            "strike": format(contract.strike, ".3f"),
            "right": {"C": "call", "P": "put"}[contract.right],
            "interval": "tick",
            "start_time": clock(job.lo),
            "end_time": clock(job.hi - 1),
        }
    day, root, kind, lo, hi = job
    params = {"date": day.replace("-", "")}
    if kind in ("quotes", "trades"):
        return "list/contracts/" + kind[:-1], params
    if kind == "chain":
        return "list/contracts/quote", {**params, "symbol": root}
    params.update(symbol=root, expiration="*")
    if kind == "oi":
        return "history/open_interest", params
    if kind == "eod":
        return "history/greeks/eod", {
            "symbol": root,
            "expiration": "*",
            "start_date": params["date"],
            "end_date": params["date"],
        }
    params.update(start_time=clock(lo), end_time=clock(hi - 1))
    if kind in ("ohlc", "ohlc_live"):
        return "history/ohlc", {**params, "interval": "1m"}
    if kind == "minute":
        return "history/greeks/second_order", {
            **params,
            "interval": "1m",
            "version": "latest",
        }
    if kind not in VARIANTS[1:]:
        raise ValueError("invalid history kind")
    # Current-day wildcard requests always use order of delivery, irrespective
    # of exclusive. Never label yesterday's time-based result as an ordered pair.
    if (kind == "ordered") != (date.fromisoformat(day) == today):
        raise ValueError("pairing unavailable for session")
    params["use_time_based_trade_quote"] = "false"
    if kind != "ordered":
        params["exclusive"] = "true" if kind == "strict" else "false"
    return "history/trade_quote", params


def fields(path):
    if path == "list/expirations":
        return {"symbol", "expiration"}
    if path.startswith("list/dates/"):
        return {"date"}
    keys = {"symbol", "expiration", "right", "strike"}
    if path == "history/quote":
        keys.add("timestamp")
        keys.update(
            side + suffix
            for side in ("bid", "ask")
            for suffix in ("", "_size", "_exchange", "_condition")
        )
    elif path.endswith("trade_quote"):
        keys.update(
            (
                "trade_timestamp",
                "sequence",
                "price",
                "size",
                "condition",
                "exchange",
                "quote_timestamp",
                "bid",
                "ask",
                "bid_size",
                "ask_size",
                "bid_condition",
                "ask_condition",
                "bid_exchange",
                "ask_exchange",
            )
        )
    elif path.endswith("open_interest"):
        keys.update(("timestamp", "open_interest"))
    elif path.endswith("/ohlc"):
        keys.update(("timestamp", "open", "high", "low", "close", "volume", "count"))
    elif "/greeks/" in path:
        keys.update(
            (
                "timestamp",
                "gamma",
                "implied_vol",
                "underlying_price",
                "underlying_timestamp",
            )
        )
        if path.endswith("/eod"):
            keys.add("volume")
    return keys


class Terminal:
    def __init__(self, base, cfg, stop):
        self.base = base
        self.cfg = cfg
        self.stop = stop
        self.next = 0

    def rows(self, path, params):
        return self._rows(path, params, live=False)

    def live_rows(self, path, params):
        return self._rows(path, params, live=True)

    @contextmanager
    def _rows(self, path, params, *, live):
        wait = self.next - monotonic_ns()
        if self.stop.is_set() or (wait > 0 and self.stop.wait(wait / 10**9)):
            raise InterruptedError
        check_managed_grants()
        # Finish download before opening any SQLite write transaction. A
        # private anonymous temporary file bounds Python memory even on SPX.
        with TemporaryFile(dir=self.base) as temp:
            size = 0
            checkpoint = 0
            query = urlencode({**params, "format": "csv"})
            deadline = monotonic_ns() + 180 * 10**9
            with (
                nullcontext() if live else dispatch("thetadata"),
                observe("thetadata") as facts,
                closing(
                    http.client.HTTPConnection(
                        "127.0.0.1", self.cfg.http_port, timeout=45
                    )
                ) as conn,
            ):
                self.next = monotonic_ns() + self.cfg.interval_ms * 10**6
                conn.request(
                    "GET",
                    "/v3/option/" + path + "?" + query,
                    headers={"Connection": "close"},
                )
                with conn.getresponse() as response:
                    if response.status == 472:
                        facts["outcome"] = "not_found"
                        check_managed_grants()
                        # A missing report is not a successful zero-row CSV.
                        if path in ("history/ohlc", "history/quote"):
                            raise RequestError(472)
                        yield (), time_ns()
                        return
                    if response.status != 200:
                        raise RequestError(response.status)
                    expected = response.getheader("Content-Length")
                    if expected is not None and not 0 <= int(expected) <= MAX_BYTES:
                        raise RequestError(570)
                    while raw := response.read1(65536):
                        if self.stop.is_set():
                            raise InterruptedError
                        if monotonic_ns() > deadline:
                            raise TimeoutError
                        size += len(raw)
                        if size > MAX_BYTES:
                            raise RequestError(570)
                        if size >= checkpoint:
                            require_space(self.base, self.cfg, 8 * 1024**2)
                            checkpoint = size + 8 * 1024**2
                        temp.write(raw)
                    facts["download_bytes"] = size
                    if expected is not None and int(expected) != size:
                        raise ValueError("truncated CSV")
            acquired = time_ns()
            check_managed_grants()
            temp.seek(0)

            def lines():
                while raw := temp.readline(MAX_LINE + 1):
                    if len(raw) > MAX_LINE:
                        raise ValueError("oversized CSV row")
                    if self.stop.is_set():
                        raise InterruptedError
                    yield raw.decode("utf-8-sig")

            reader = csv.DictReader(lines(), strict=True)
            header = reader.fieldnames or []
            if not fields(path) <= set(header) or len(header) != len(set(header)):
                raise ValueError("missing CSV columns")

            def records():
                for row in reader:
                    if None in row or None in row.values():
                        raise ValueError("incomplete CSV record")
                    yield row
                check_managed_grants()

            yield records(), acquired
