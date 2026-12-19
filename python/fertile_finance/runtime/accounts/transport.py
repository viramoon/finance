"""Fixed read-only transports. No redirects, configurable hosts or generic trading methods."""

from http.client import HTTPSConnection
import hmac
from urllib.parse import urlencode
import time

from ...domain.accounting import Invalid, ensure
from .inputs import encode, unpack

SPOT = {
    "/api/v3/account",
    "/api/v3/myTrades",
    "/api/v3/ticker/price",
    "/sapi/v1/account/apiRestrictions",
    "/sapi/v1/capital/deposit/hisrec",
    "/sapi/v1/capital/withdraw/history",
    "/sapi/v1/asset/transfer",
}
USDM = {
    "/fapi/v3/account",
    "/fapi/v3/positionRisk",
    "/fapi/v1/userTrades",
    "/fapi/v1/income",
    "/fapi/v1/multiAssetsMargin",
}
INFO = {
    "clearinghouseState",
    "spotClearinghouseState",
    "spotMetaAndAssetCtxs",
    "userFillsByTime",
    "userFunding",
    "userNonFundingLedgerUpdates",
    "allMids",
    "userAbstraction",
}
LIMIT = 8 * 1024 * 1024


class Reader:
    """One transient reader per account and cycle, with a finite history budget."""

    def __init__(self, credentials):
        self.credentials = credentials
        self.remaining = 720
        self.deadline = time.monotonic() + 240

    @staticmethod
    def now_ms():
        return time.time_ns() // 1_000_000

    def _read(self, host, method, path, headers, body=None):
        ensure(self.remaining > 0 and time.monotonic() < self.deadline, "history_limit")
        self.remaining -= 1
        conn = HTTPSConnection(host, timeout=10)
        try:
            conn.request(method, path, headers=headers, body=body)
            resp = conn.getresponse()
            if resp.status in (418, 429):
                raise Invalid("rate_limit")
            if resp.status in (401, 403):
                raise Invalid("permissions")
            ensure(resp.status == 200, "provider_response")
            raw = resp.read(LIMIT + 1)
            ensure(len(raw) <= LIMIT, "response_limit")
            result = unpack(raw)
            ensure(
                not (isinstance(result, dict) and "code" in result and "msg" in result),
                "provider_response",
            )
            return result
        finally:
            conn.close()

    def get(self, path, **params):
        ensure(path in SPOT or path in USDM, "unsupported_operation")
        host = "api.binance.com" if path in SPOT else "fapi.binance.com"
        if path == "/api/v3/ticker/price":
            return self._read(host, "GET", path + "?" + urlencode(params), {})
        query = urlencode(
            {**params, "recvWindow": 5000, "timestamp": time.time_ns() // 1_000_000}
        )
        signature = hmac.digest(
            self.credentials["api_secret"].encode(), query.encode(), "sha256"
        ).hex()
        return self._read(
            host,
            "GET",
            path + "?" + query + "&signature=" + signature,
            {"X-MBX-APIKEY": self.credentials["api_key"]},
        )

    def info(self, kind, **params):
        ensure(
            kind in INFO
            and not params.keys() - {"startTime", "endTime", "aggregateByTime"},
            "unsupported_operation",
        )
        payload = {"type": kind, **params}
        if kind not in {"allMids", "spotMetaAndAssetCtxs"}:
            payload["user"] = self.credentials["address"]
        return self._read(
            "api.hyperliquid.xyz",
            "POST",
            "/info",
            {"Content-Type": "application/json"},
            encode(payload).encode(),
        )


def sampled(remote, default):
    """End the history query at the actual observation, including queue time."""
    return remote.now_ms() if hasattr(remote, "now_ms") else default


def windows(start, end, width, cap, fetch, depth=0):
    """Split saturated windows, including all fills sharing a millisecond, or fail closed."""
    ensure(depth <= 35, "history_limit")
    while start <= end:
        finish = min(end, start + width - 1)
        page = fetch(start, finish)
        ensure(isinstance(page, list), "provider_response")
        if len(page) >= cap:
            ensure(start < finish, "history_limit")
            middle = (start + finish) // 2
            yield from windows(start, middle, width, cap, fetch, depth + 1)
            yield from windows(middle + 1, finish, width, cap, fetch, depth + 1)
        else:
            yield from page
        start = finish + 1
