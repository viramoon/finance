"""Local read-only EQUS.MINI top of book. No on-disk quotes or replay state."""

from collections import OrderedDict
from contextlib import contextmanager
from datetime import datetime
import os
from pathlib import Path
import secrets
import socket
import stat
from threading import Event, Lock, Thread
from time import time_ns

from .databento_hot import L1, SECOND
from .databento_store import MINI, check
from .history_partitions import Series, canonical, document
from .history_storage import external
from .ingest_minutes import NY
from .ingest_universe import SYMBOL

ENDPOINT = "databento-l1.sock"
MAX_AGE_MS = 5000


def _path(base: Path):
    info = external(base).lstat()
    if (
        not stat.S_ISDIR(info.st_mode)
        or info.st_uid != os.getuid()
        or info.st_mode & 0o077
    ):
        raise ValueError("unsafe equity socket directory")
    return external(base / ENDPOINT)


def _safe(path: Path):
    info = path.lstat()
    if (
        not stat.S_ISSOCK(info.st_mode)
        or info.st_uid != os.getuid()
        or info.st_mode & 0o077
    ):
        raise ValueError("unsafe equity endpoint")
    return info


def _current(received: int, event: int, age: int):
    now = time_ns()
    return (
        0 <= now - received <= age * 1_000_000
        and 0 <= now - event <= age * 1_000_000
        and datetime.fromtimestamp(event // SECOND, NY).date()
        == datetime.fromtimestamp(now // SECOND, NY).date()
    )


@contextmanager
def book(base: Path, series: Series, guard):
    """One generation per subscribed session. Caller holds databento.lock."""
    check(series)
    if series.product != MINI:
        raise ValueError("only EQUS.MINI can publish live quotes")
    generation = secrets.token_hex(16)
    identity = series.identity
    path = _path(base)
    if path.exists():
        _safe(path)
        path.unlink()
    rows = OrderedDict()
    lock = Lock()
    stopped = Event()

    def update(symbol, schema, values):
        key = symbol, schema
        with lock:
            received = time_ns()
            if values["ts_event"] > received:
                return
            prior = rows.get(key)
            # After clock rollback the stored receipt is no longer current.
            if prior and prior[0] <= received:
                if (values["ts_event"], values["sequence"]) < (
                    prior[1]["ts_event"],
                    prior[1]["sequence"],
                ):
                    return
            rows[key] = (received, values.copy())
            rows.move_to_end(key)
            if len(rows) > 100000:
                rows.popitem(last=False)

    def answer(query):
        if stopped.is_set() or query.get("series") != identity:
            return {}
        guard.check()
        symbol, schema = query["symbol"], query["schema"]
        with lock:
            result = rows.get((symbol, schema))
        if result is None:
            return {}
        received, values = result
        if not _current(received, values["ts_event"], MAX_AGE_MS):
            return {}
        return dict(
            dataset="EQUS.MINI",
            series=identity,
            symbol=symbol,
            schema=schema,
            generation=generation,
            received_ns=str(received),
            quote={**values, "ts_event": str(values["ts_event"])},
        )

    with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as server:
        server.bind(str(path))
        path.chmod(0o600)
        info = _safe(path)
        server.listen(16)
        server.settimeout(1)

        def serve():
            while not stopped.is_set():
                try:
                    conn, _ = server.accept()
                    with conn:
                        conn.settimeout(1)
                        query = document(conn.recv(512))
                        conn.sendall(canonical(answer(query)))
                except (
                    OSError,
                    ValueError,
                    TypeError,
                    KeyError,
                    RuntimeError,
                    RecursionError,
                ):
                    continue

        worker = Thread(target=serve, daemon=True, name="equities-l1")
        worker.start()
        try:
            yield update
        finally:
            stopped.set()
            server.close()
            worker.join(timeout=2)
            if path.exists() and os.path.samestat(info, path.lstat()):
                path.unlink()


def latest(
    base: Path,
    series: Series,
    symbol: str,
    schema: str,
    *,
    max_age_ms: int = MAX_AGE_MS,
) -> dict | None:
    """At most one local, licensed quote. Never enqueues or calls a supplier."""
    check(series)
    if (
        series.product != MINI
        or schema not in L1
        or not SYMBOL.fullmatch(symbol)
        or type(max_age_ms) is not int
        or not 0 < max_age_ms <= MAX_AGE_MS
    ):
        raise ValueError("invalid top of book query")
    request = dict(series=series.identity, symbol=symbol, schema=schema)
    try:
        path = _path(base)
        _safe(path)
        with socket.socket(socket.AF_UNIX, socket.SOCK_SEQPACKET) as client:
            client.settimeout(1)
            client.connect(str(path))
            client.sendall(canonical(request))
            response = document(client.recv(4096))
        if (
            response.get("dataset") == "EQUS.MINI"
            and all(response.get(k) == v for k, v in request.items())
            and _current(
                int(response["received_ns"]),
                int(response["quote"]["ts_event"]),
                max_age_ms,
            )
        ):
            return response
    except (OSError, ValueError, KeyError, TypeError, RecursionError):
        return None
    return None
