"""One fixed historical endpoint. No redirects, retries, SDK defaults or live access."""

from base64 import b64encode
from contextlib import contextmanager
from decimal import Decimal
from http.client import HTTPSConnection
import json
from pathlib import Path
import struct
from typing import BinaryIO
from urllib.parse import urlencode

from ..core.research_plan import exact
from .backfill import ProviderError

# Schema IDs and offsets follow the locked DBN v2/v3 metadata prefix.
SCHEMAS = {"ohlcv-1m": 6, "trades": 4, "mbp-1": 1, "definition": 9, "statistics": 10}


def parameters(request: dict) -> dict:
    return {
        "dataset": request["dataset"],
        "symbols": request["symbol"],
        "stype_in": "raw_symbol",
        "schema": request["schema"],
        "start": request["start_ns"],
        "end": request["end_ns"],
    }


@contextmanager
def _response(key: bytes, request: dict, *, estimate: bool):
    form = parameters(request)
    if estimate:
        path, accept = "/v0/metadata.get_cost", "application/json"
    else:
        path, accept = "/v0/timeseries.get_range", "application/octet-stream"
        form.update(encoding="dbn", compression="none", stype_out="instrument_id")
    headers = {
        "Accept": accept,
        "Content-Type": "application/x-www-form-urlencoded",
        "Authorization": "Basic " + b64encode(key + b":").decode("ascii"),
    }
    conn = HTTPSConnection("hist.databento.com", timeout=60)
    try:
        conn.request(
            "POST", path, body=urlencode(form).encode("ascii"), headers=headers
        )
        with conn.getresponse() as response:
            if response.status != 200 or response.headers.get_content_type() != accept:
                raise ProviderError("unconfirmed historical response", response.status)
            yield response
            if response.length:
                raise ValueError("incomplete historical response")
    finally:
        conn.close()


class Historical:
    """The paid method is called only from the explicit, journaled CLI operation."""

    def cost(self, key: bytes, request: dict) -> bytes:
        with _response(key, request, estimate=True) as response:
            return response.read(257)

    def download(self, key: bytes, request: dict, output: BinaryIO) -> None:
        with _response(key, request, estimate=False) as response:
            while chunk := response.read(1024 * 1024):
                output.write(chunk)


def usd(raw: bytes) -> str:
    if len(raw) > 256:
        raise ValueError("unexpected historical estimate")
    value = json.loads(raw, parse_float=Decimal, parse_int=Decimal)
    if (
        not isinstance(value, Decimal)
        or not value.is_finite()
        or not -16 <= value.adjusted() <= 17
    ):
        raise ValueError("expected an exact USD amount")
    return format(exact(format(value, "f")), "f")


def check_delivery(path: Path, request: dict) -> None:
    """Check response identity before receipting. Import still needs a full data audit."""
    with path.open("rb") as stream:
        prefix = stream.read(8)
        if len(prefix) != 8 or prefix[:4] not in (b"DBN\x02", b"DBN\x03"):
            raise ValueError("unsupported DBN response")
        size = int.from_bytes(prefix[4:], "little")
        if not 120 <= size <= 1_048_576:
            raise ValueError("invalid DBN metadata length")
        data = stream.read(size)
        if len(data) != size:
            raise ValueError("truncated DBN metadata")
        dataset, schema, start, end = struct.unpack_from("<16sHQQ", data)
        width = int.from_bytes(data[45:47], "little")
        symbol = request["symbol"].encode("ascii")
        if (
            dataset.rstrip(b"\0") != request["dataset"].encode("ascii")
            or schema != SCHEMAS[request["schema"]]
            or (start, end) != (request["start_ns"], request["end_ns"])
            or data[42:44] != b"\x01\x00"  # raw symbol to instrument ID
            or not len(symbol) < width <= 256
            or struct.unpack_from("<II", data, 100) != (0, 1)
            or data[108 : 108 + width] != symbol.ljust(width, b"\0")
            or data[108 + width : 116 + width]
            != bytes(8)  # partial and not_found counts
        ):
            raise ValueError("unconfirmed DBN identity")
        first = stream.read(1)
        if (
            not first
            or first[0] < 4
            or len(stream.read(first[0] * 4 - 1)) != first[0] * 4 - 1
        ):
            raise ValueError("empty or incomplete DBN delivery")
