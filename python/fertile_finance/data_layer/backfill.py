"""Admission for deferrable provider I/O. Live traffic never takes the host lock."""

from contextlib import contextmanager, suppress
import fcntl
import os
from pathlib import Path
import stat
import time

from .watermark_io import atomic_json
from .history_storage import directory, file_version, private

GIB = 1 << 30
METRICS = {
    "observed",
    "valid_until",
    "cpu_bps",
    "load_bps",
    "memory",
    "swap",
    "disk",
    "cache_disk",
    "io_ms",
    "clock_error",
}
PROVIDERS = {
    "ibkr": "ibkr_ready",
    "thetadata": "theta_ready",
    "databento": "databento_ready",
}
HISTORY = set(PROVIDERS) | {
    "fred",
    "bls",
    "bea",
    "sec",
    "spf",
    "nyfed",
    "cleveland",
    "hyperliquid",
    "binance",
}


class ProviderError(ValueError):
    """Preserve an HTTP status without persisting response bodies or URLs."""

    def __init__(self, message: str, status: int):
        self.status = status
        super().__init__(message)


class Deferred(RuntimeError):
    """Veto this dispatch. Earlier pages may already have used a daily attempt."""

    sent = False


def signal_path() -> Path | None:
    value = os.getenv("FINANCE_BACKFILL_HEALTH")
    return Path(value) if value else None


def reason(
    path: Path | None, source: str, now: int, *, require_source=True, registration=False
) -> str | None:
    # Importing Deferred for offline macro audits must not load Arrow or calendars.
    from .history_partitions import document

    if path is None or source not in HISTORY:
        return "missing"
    try:
        info = path.lstat()
        if stat.S_IMODE(info.st_mode) != 0o600 or info.st_size > 4096:
            return "invalid"
        sample = document(private(path, expected_version=file_version(info)))
        flags = {"ibkr_ready", "theta_ready"}
        if sample["schema"] == "production-backfill.v2":
            flags.update(("databento_ready", "realtime_ready"))
        elif sample["schema"] != "production-backfill.v1":
            return "invalid"
        if (
            sample.keys() != METRICS | flags | {"schema"}
            or any(
                type(sample[k]) is not int or not 0 <= sample[k] < 2**64
                for k in METRICS
            )
            or any(type(sample[k]) is not bool for k in flags)
        ):
            return "invalid"
        if (
            not 0
            < sample["observed"]
            <= now
            < sample["valid_until"]
            <= sample["observed"] + 30
        ):
            return "stale"
        if (
            sample["cpu_bps"] > 7500
            or sample["load_bps"] > 8500
            or sample["memory"] < GIB
            or sample["swap"] > GIB // 2
            or min(sample["disk"], sample["cache_disk"]) < 2 * GIB
            or sample["io_ms"] > 50
            or sample["clock_error"] > 1
        ):
            return "overloaded"
        if not sample.get("realtime_ready", True):
            return "realtime"
        if registration and source == "databento" and "databento_ready" not in flags:
            return None
        if (
            require_source
            and source in PROVIDERS
            and not sample.get(PROVIDERS[source], False)
        ):
            return "unavailable"
        return None
    except FileNotFoundError:
        return "missing"
    except (OSError, ValueError, TypeError, KeyError, RecursionError):
        return "invalid"


def healthy(path: Path, source: str, now: int, *, require_source: bool = True) -> bool:
    """Local interest only. A v1 producer did not track EQUS readiness."""
    return (
        source in PROVIDERS
        and reason(path, source, now, require_source=require_source, registration=True)
        is None
    )


def _state(path):
    from .history_partitions import document

    try:
        state = document(private(path))
    except FileNotFoundError:
        return dict(completed=0, last_success=0, retry_at=0)
    if not all(
        type(state.get(k)) is int and state[k] >= 0
        for k in ("completed", "last_success", "retry_at")
    ):
        raise ValueError("invalid dispatch state")
    return state


def failure(exc: Exception) -> str:
    """Closed status shared by the dispatch receipt and product-specific ledgers."""
    code = (
        getattr(exc, "status_code", None)
        or getattr(exc, "status", None)
        or getattr(exc, "code", None)
    )
    if code in (418, 429):
        return "rate_limited"
    if code in (401, 402, 403, 451, 471):
        return "not_entitled"
    if code == 472:
        return "unreported"
    if code == 570:
        return "split_required"
    if exc.args == ("payment_required",):
        return "payment_required"
    return "unavailable"


def _record(path, state, outcome, *, retry_after=0):
    now = int(time.time())
    if outcome == "success":
        state.update(completed=state["completed"] + 1, last_success=now, retry_at=0)
    elif outcome == "rate_limited":
        state["retry_at"] = now + (
            retry_after if type(retry_after) is int and retry_after > 0 else 60
        )
    if state.get("reason") == outcome and outcome not in ("success", "rate_limited"):
        return
    state.update(reason=outcome, observed=now)
    atomic_json(path, state)


def check(source: str) -> None:
    if wait := reason(signal_path(), source, int(time.time())):
        raise Deferred(wait)


@contextmanager
def dispatch(source: str):
    """One host-wide in-flight history batch, also used by Rust's IB queue.

    The sampled file is replaced on every tick. Lock a stable, private directory
    beside it instead. Closing the descriptor releases even on worker death.
    """
    path = signal_path()
    if path is None or not path.is_absolute() or source not in HISTORY:
        raise Deferred("missing")
    try:
        parent = path.parent.stat()
        if parent.st_uid != os.getuid() or stat.S_IMODE(parent.st_mode) != 0o700:
            raise Deferred("invalid")
        slot = directory(path.parent / "history-slot")
        fd = os.open(slot, os.O_DIRECTORY | os.O_NOFOLLOW)
    except (OSError, ValueError) as exc:
        raise Deferred("invalid") from exc
    try:
        waiting = slot / (source + ".waiting")
        try:
            fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError as exc:
            # A contender cannot safely update the lock owner's receipt.
            # Publish only a short-lived hint, at most once per five seconds.
            with suppress(OSError):
                now = int(time.time())
                if not waiting.exists() or now - waiting.stat().st_mtime >= 5:
                    atomic_json(waiting, {"observed": now})
            raise Deferred("busy") from exc
        except OSError as exc:
            raise Deferred("invalid") from exc
        with suppress(OSError):
            waiting.unlink(missing_ok=True)
        status = slot / (source + ".json")
        try:
            state = _state(status)
        except (OSError, ValueError, RecursionError) as exc:
            raise Deferred("invalid") from exc
        if state["retry_at"] > int(time.time()):
            raise Deferred("rate_limited")
        try:
            check(source)
            yield
        except Deferred as exc:
            with suppress(OSError):
                _record(status, state, str(exc))
            raise
        except Exception as exc:
            outcome = failure(exc)
            with suppress(OSError):
                _record(
                    status, state, outcome, retry_after=getattr(exc, "retry_after", 0)
                )
            raise
        else:
            with suppress(OSError):
                _record(status, state, "success")
    finally:
        os.close(fd)
