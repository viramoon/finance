"""Small, closed, opt-in transport records. Never serialize arguments or exceptions."""

from contextlib import contextmanager
import fcntl
import json
import os
from pathlib import Path
import stat
import subprocess
import sys
import time
from urllib.error import URLError

SOURCES = tuple(
    "ibkr_gateway ibkr_subscription ibkr_history thetadata google_drive colab "
    "hyperliquid binance fred sec bls bea fed nasdaq databento macro".split()
)
ERRORS = frozenset(
    "network timeout rate_limit permission rejected not_found format service local data_anomaly unknown".split()
)
OUTCOMES = ERRORS | {"success", "disconnect", "connect", "persist"}
COUNTERS = frozenset(
    "new_rows download_bytes duplicate_downloads duplicate_writes reused_rows revisions conflicts".split()
)
OPTIONAL = COUNTERS | {"retry", "latency_ms", "backlog"}
HOUR = 3_600_000
CAP = 8 * 1024**2
LIMIT = (1 << 53) - 1
_last_warning = None


def valid(event: dict) -> bool:
    return (
        isinstance(event, dict)
        and event.get("source") in SOURCES
        and isinstance(event.get("outcome"), str)
        and event["outcome"] in OUTCOMES
        and type(event.get("at_ms")) is int
        and 0 <= event["at_ms"] <= LIMIT
        and all(
            key in OPTIONAL
            and (
                type(value) is bool
                if key == "retry"
                else type(value) is int and 0 <= value <= LIMIT
            )
            for key, value in event.items()
            if key not in {"source", "outcome", "at_ms"}
        )
    )


@contextmanager
def private_file(root: Path, hour: int, *, write: bool):
    if not root.is_absolute() or root.resolve(strict=True) != root:
        raise ValueError("invalid observations directory")
    folder = os.open(root, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        info = os.fstat(folder)
        if info.st_uid != os.getuid() or stat.S_IMODE(info.st_mode) != 0o700:
            raise ValueError("unsafe observations directory")
        flags = os.O_WRONLY | os.O_APPEND | os.O_CREAT if write else os.O_RDONLY
        fd = os.open(
            f"sources-{hour}.jsonl",
            flags | os.O_NOFOLLOW | os.O_NONBLOCK,
            0o600,
            dir_fd=folder,
        )
        with os.fdopen(fd, "ab" if write else "rb", buffering=0) as stream:
            meta = os.fstat(fd)
            if (
                not stat.S_ISREG(meta.st_mode)
                or meta.st_uid != os.getuid()
                or stat.S_IMODE(meta.st_mode) != 0o600
                or meta.st_nlink != 1
            ):
                raise ValueError("unsafe observations file")
            yield stream
    finally:
        os.close(folder)


def record(
    source: str,
    outcome: str,
    *,
    root: Path | None = None,
    at_ms: int | None = None,
    **facts,
) -> bool:
    """Append once with no blocking lock. Missing, invalid or full sink cannot stop work."""
    global _last_warning
    try:
        if root is None:
            value = os.getenv("FINANCE_SOURCE_OBSERVATIONS")
            if not value:
                return False
            root = Path(value)
        if at_ms is None:
            at_ms = time.time_ns() // 1_000_000
        event = dict(source=source, outcome=outcome, at_ms=at_ms, **facts)
        if not valid(event):
            raise ValueError("invalid observation")
        payload = (json.dumps(event, separators=(",", ":")) + "\n").encode()
        with private_file(root, at_ms // HOUR, write=True) as stream:
            fcntl.flock(stream, fcntl.LOCK_EX | fcntl.LOCK_NB)
            if os.fstat(stream.fileno()).st_size + len(payload) > CAP:
                raise OSError
            if stream.write(payload) != len(payload):
                raise OSError
        return True
    except Exception:
        try:
            hour = time.time_ns() // (HOUR * 1_000_000)
            if hour != _last_warning:
                _last_warning = hour
                print("source_observation_dropped", file=sys.stderr)
        except Exception:
            pass
        return False


def status_error(status: int) -> str:
    if status in {401, 402, 403, 451, 471}:
        return "permission"
    if status in {404, 410, 472}:
        return "not_found"
    if status in {408, 504}:
        return "timeout"
    if status in {418, 429}:
        return "rate_limit"
    if status == 570:
        return "data_anomaly"
    return "service" if status >= 500 else "rejected"


def classify(error: BaseException) -> str:
    # Wrappers hide provider messages. Inspect only types and structured statuses.
    for _ in range(4):
        status = getattr(error, "status", None) or getattr(error, "code", None)
        if isinstance(status, int) and 400 <= status < 600:
            return status_error(status)
        if isinstance(error, (TimeoutError, subprocess.TimeoutExpired)):
            return "timeout"
        if isinstance(error, (ConnectionError, URLError)):
            return "network"
        if isinstance(error, subprocess.CalledProcessError):
            return "not_found" if error.returncode in (3, 4) else "service"
        if error.__context__ is None:
            break
        error = error.__context__
    if isinstance(error, ValueError):
        return "format"
    if isinstance(error, (OSError, InterruptedError)):
        return "local"
    return "unknown"


@contextmanager
def observe(source: str, **facts):
    """Time one completed attempt. Caller may supply only closed counters and outcome."""
    started = time.monotonic_ns()
    try:
        yield facts
    except Exception as error:
        try:
            facts.setdefault("outcome", classify(error))
        except Exception:
            facts["outcome"] = "unknown"
        raise
    except BaseException:
        facts["outcome"] = "unknown"
        raise
    finally:
        elapsed = (time.monotonic_ns() - started) // 1_000_000
        record(source, facts.pop("outcome", "success"), latency_ms=elapsed, **facts)
