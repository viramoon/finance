"""Local admission, safe-point policy and anonymous utilization summaries."""

from dataclasses import asdict, dataclass
from datetime import datetime, timedelta, UTC
from importlib import import_module
import os
import stat
from pathlib import Path
import shutil
import time
from zoneinfo import ZoneInfo

from ...core.research_plan import check_int, encode, decode, exact
from ...core.study_request import Request
from .exchange import private_json
from .storage import Local


@dataclass(frozen=True)
class Policy:
    # No values from the study, a browser or a peer enter this object.
    max_cpu_bps: int
    max_core_bps: int
    min_memory: int
    min_disk: int
    max_io_ms: int
    max_lag_ms: int
    max_sample_age: int
    healthy_samples: int
    max_clock_error: int
    attempts: int
    attempt_seconds: int
    gpu_allowed: bool
    require_mount: bool
    protect_market: bool
    mode: str
    timezone: str
    start_minute: int
    stop_minute: int
    guard_minutes: int
    max_gpu_bps: int
    min_vram: int
    max_temperature: int
    max_power: int
    max_swap: int | None = None
    max_feed_age_ms: int | None = None
    max_local_bytes: int | None = None
    max_input_bytes: int | None = None
    max_cpu_seconds: int | None = None
    max_gpu_seconds: int | None = None

    def __post_init__(self):
        for v in (self.max_cpu_bps, self.max_core_bps, self.max_gpu_bps):
            check_int(v, low=1, high=10000)
        for v in (self.min_memory, self.min_disk, self.min_vram):
            check_int(v, low=1, high=2**60)
        for v in (
            self.max_io_ms,
            self.max_lag_ms,
            self.max_temperature,
            self.max_power,
        ):
            check_int(v, low=1, high=10**7)
        for limit in (
            self.max_swap,
            self.max_feed_age_ms,
            self.max_local_bytes,
            self.max_input_bytes,
            self.max_cpu_seconds,
            self.max_gpu_seconds,
        ):
            if limit is not None:
                check_int(limit, low=0, high=2**60)
        check_int(self.attempts, low=0, high=100000)
        check_int(self.attempt_seconds, low=5, high=1800)
        check_int(self.max_clock_error, low=0, high=30)
        check_int(self.max_sample_age, low=1, high=900)
        check_int(self.healthy_samples, low=1, high=60)
        for v in (self.start_minute, self.stop_minute):
            check_int(v, low=0, high=1439)
        check_int(self.guard_minutes, low=0, high=1440)
        if self.mode not in ("load", "window", "both") or any(
            type(v) is not bool
            for v in (self.gpu_allowed, self.require_mount, self.protect_market)
        ):
            raise ValueError("Invalid local scheduling policy")
        ZoneInfo(self.timezone)

    def window(self, now: int) -> bool:
        t = datetime.fromtimestamp(now, UTC)
        local = t.astimezone(ZoneInfo(self.timezone))
        minute = local.hour * 60 + local.minute
        if self.mode != "load":
            start = self.start_minute
            end = self.stop_minute
            if not ((minute - start) % 1440 < (end - start) % 1440):
                return False
        if self.protect_market:
            market = import_module("exchange_calendars").get_calendar("XNYS")
            margin = timedelta(minutes=self.guard_minutes)
            day = t.astimezone(ZoneInfo("America/New_York")).date()
            for offset in (-1, 0, 1):
                d = (day + timedelta(days=offset)).isoformat()
                if (
                    market.is_session(d)
                    and market.session_open(d).to_pydatetime() - margin
                    <= t
                    <= market.session_close(d).to_pydatetime() + margin
                ):
                    return False
        return True


@dataclass(frozen=True)
class Sample:
    observed: int
    clock_error: int
    protected: bool
    user_active: bool
    mounted: bool
    authorized: bool
    fresh: bool
    cpu_bps: int
    core_bps: int
    memory: int
    swap: int
    disk: int
    io_ms: int
    backlog: int
    decision_ms: int
    gpu_bps: int | None = None
    vram: int | None = None
    temperature: int | None = None
    power: int | None = None
    iowait_bps: int | None = None
    network_in: int | None = None
    network_out: int | None = None
    feed_age_ms: int | None = None
    service_rss: int | None = None
    role: str = "research"
    period: str = "unknown"
    seat_bps: int | None = None
    feed_events: int | None = None
    backfilled: int | None = None
    disconnects: int | None = None
    sync_ms: int | None = None
    unarchived_bytes: int | None = None
    monthly_cost: str | None = None
    valid_until: int | None = None

    def __post_init__(self):
        for k, v in asdict(self).items():
            if k == "role":
                if v not in (
                    "research",
                    "risk",
                    "paper",
                    "market",
                    "web",
                    "sync",
                    "replay",
                    "backfill",
                ):
                    raise ValueError("Unknown service role")
            elif k == "period":
                if v not in ("unknown", "regular", "extended", "closed", "guard"):
                    raise ValueError("Unknown business period")
            elif k == "monthly_cost":
                if v is not None:
                    exact(v)
            elif k == "valid_until":
                if v is not None:
                    check_int(v, low=1, high=2**40)
            elif k in {"protected", "user_active", "mounted", "authorized", "fresh"}:
                if type(v) is not bool:
                    raise ValueError("Missing admission flag")
            elif (
                k
                in {
                    "gpu_bps",
                    "vram",
                    "temperature",
                    "power",
                    "iowait_bps",
                    "network_in",
                    "network_out",
                    "feed_age_ms",
                    "service_rss",
                    "seat_bps",
                    "feed_events",
                    "backfilled",
                    "disconnects",
                    "sync_ms",
                    "unarchived_bytes",
                }
                and v is None
            ):
                continue
            else:
                check_int(v, low=0, high=10000 if k.endswith("_bps") else 2**62)


@dataclass(frozen=True)
class Decision:
    action: str
    reason: str
    accelerator: bool = False


class Gate:
    def __init__(self, policy: Policy):
        self.policy = policy
        self.accelerator: Gate | None = None
        self.good = 0
        self.bad = 0
        self.previous = -1
        self.until: int | None = None

    def observe(self, s: Sample | None, now: int, *, gpu=False) -> Decision:
        if gpu:
            if self.accelerator is None:
                self.accelerator = Gate(self.policy)
            return self.accelerator._observe(s, now, gpu=True)
        return self._observe(s, now, gpu=False)

    def _observe(self, s: Sample | None, now: int, *, gpu: bool) -> Decision:
        p = self.policy
        reason = ""
        if (
            s is None
            or not 0 <= now - s.observed <= p.max_sample_age
            or (s.valid_until is not None and now >= s.valid_until)
            or s.clock_error > p.max_clock_error
            or s.observed < self.previous
        ):
            reason = "stale"
        elif not s.authorized:
            reason = "permission"
        elif not s.mounted or s.disk < p.min_disk:
            reason = "disk"
        elif s.protected or not s.fresh or not p.window(now):
            reason = "protection"
        elif (
            s.user_active
            or s.memory < p.min_memory
            or (p.max_swap is not None and s.swap > p.max_swap)
            or (
                p.max_feed_age_ms is not None
                and (s.feed_age_ms is None or s.feed_age_ms > p.max_feed_age_ms)
            )
            or s.io_ms > p.max_io_ms
            or max(s.backlog, s.decision_ms) > p.max_lag_ms
        ):
            reason = "pressure"
        elif s.cpu_bps > p.max_cpu_bps or s.core_bps > p.max_core_bps:
            reason = "load"
        elif gpu and (
            not p.gpu_allowed
            or s.gpu_bps is None
            or s.vram is None
            or s.temperature is None
            or s.power is None
            or s.gpu_bps > p.max_gpu_bps
            or s.vram < p.min_vram
            or s.temperature > p.max_temperature
            or s.power > p.max_power
        ):
            reason = "accelerator"
        new = s is not None and s.observed > self.previous
        if s is not None:
            if (
                self.previous > 0 and s.observed - self.previous > p.max_sample_age
            ) or (self.until is not None and s.observed > self.until):
                self.good = 0
            if s.observed >= self.previous:
                self.until = s.valid_until
            self.previous = max(self.previous, s.observed)
        if reason:
            self.good = 0
            self.bad += int(new)
            if reason == "permission":
                return Decision("terminate", reason)
            if reason == "load" and self.bad == 1:
                return Decision("drain", reason)
            return Decision("checkpoint", reason)
        self.bad = 0
        self.good += int(new)
        if self.good < p.healthy_samples:
            return Decision("wait", "observing")
        return Decision("accept", "ready", gpu)


def compatible(
    r: Request, *, cached: bool, accelerated: bool, parity: bool
) -> str | None:
    if r.compute == "data_local" and not cached:
        return None
    if r.compute in ("gpu_only", "prefer_gpu"):
        if accelerated and parity:
            return "gpu"
        if not (r.compute == "prefer_gpu" and r.cpu_fallback and parity):
            return None
    return "cpu"


def rank(
    priority: int, waiting_seconds: int, cached: bool, size: int, key: str
) -> tuple:
    # Age eventually dominates priority; ties cannot depend on directory order.
    return (
        -(priority + max(0, waiting_seconds) // 3600),
        not cached,
        0 if cached else size,
        key,
    )


def fixture_policy() -> Policy:
    return Policy(
        9000,
        9500,
        1,
        1,
        100,
        100,
        30,
        1,
        1,
        100,
        120,
        False,
        False,
        False,
        "load",
        "UTC",
        0,
        0,
        0,
        9000,
        1,
        100,
        1000,
    )


def fixture_sample(now: int) -> Sample:
    return Sample(now, 0, False, False, True, True, True, 0, 0, 2, 0, 2, 0, 0, 0)


class Monitor:
    """A trusted, owner-only sensor file supplies business vetoes unavailable to a worker."""

    def __init__(
        self, state: Local, policy: Path | None, health: Path | None, *, isolated: bool
    ):
        self.state = state
        self.health = health
        self.isolated = isolated
        self.path = policy
        if policy is None and isolated:
            self.policy = fixture_policy()
        elif policy is not None and health is not None:
            self.policy = Policy(**private_json(policy))
        else:
            raise PermissionError(
                "Local admission policy and fresh measurements required"
            )
        self.gate = Gate(self.policy)
        self.device = state.root.stat().st_dev
        if self.path is not None:
            # Reconstruct the observation streak across short-lived invocations.
            now = int(time.time())
            recent = observations(state, limit=self.policy.healthy_samples)
            for sample in recent:
                if 0 <= now - sample.observed <= self.policy.max_sample_age:
                    # Reconstruct a contiguous streak at the observation times.
                    # The current admission is always checked at wall-clock time.
                    checked_at = (
                        sample.observed if sample.valid_until is not None else now
                    )
                    self.gate.observe(sample, checked_at)
                    self.gate.observe(sample, checked_at, gpu=True)

    def check(self, gpu=False) -> Decision:
        now = int(time.time())
        if self.path is None:
            if not self.isolated:
                return Decision("wait", "permission")
            sample = fixture_sample(now)
        else:
            if Policy(**private_json(self.path)) != self.policy:
                return Decision("checkpoint", "policy_changed")
            if self.health is None:
                return Decision("checkpoint", "stale")
            sample = Sample(**private_json(self.health))
            if (
                self.state.root.stat().st_dev != self.device
                or (self.policy.require_mount and not self.state.root.is_mount())
                or shutil.disk_usage(self.state.root).free < self.policy.min_disk
            ):
                return Decision("checkpoint", "disk")
            # Persist only one observation per timestamp. No host metrics in the exchange.
            if (
                sample.observed > self.gate.previous
                and sample.mounted
                and sample.disk >= self.policy.min_disk
            ):
                record(self.state, sample)
        now = int(time.time())
        cpu = self.gate.observe(sample, now)
        accelerator = self.gate.observe(sample, now, gpu=True)
        return accelerator if gpu else cpu


def summarize(samples: list[Sample], start: int, end: int, cadence: int) -> dict:
    """Aggregate one protected local series without treating missing intervals as idle."""
    if not start < end or cadence < 1:
        raise ValueError("Invalid observation range")
    rows = {s.observed: s for s in samples if start <= s.observed < end}
    expected = (end - start + cadence - 1) // cadence
    occupied = len({(t - start) // cadence for t in rows})
    metrics = {}
    for k in (
        "cpu_bps",
        "core_bps",
        "memory",
        "swap",
        "disk",
        "io_ms",
        "backlog",
        "decision_ms",
        "gpu_bps",
        "vram",
        "temperature",
        "power",
        "iowait_bps",
        "feed_age_ms",
        "service_rss",
        "seat_bps",
        "sync_ms",
        "unarchived_bytes",
    ):
        values = sorted(v for s in rows.values() if (v := getattr(s, k)) is not None)
        n = len(values)
        metrics[k] = (
            {
                "mean": sum(values) // n,
                "p95": values[(95 * n - 1) // 100],
                "p99": values[(99 * n - 1) // 100],
                "peak": values[-1],
                "count": n,
            }
            if n
            else None
        )
    points = sorted(rows)
    trend = "unknown"
    if len(points) > 1:
        mid = (start + end) // 2
        a = [rows[t].cpu_bps for t in points if t < mid]
        b = [rows[t].cpu_bps for t in points if t >= mid]
        if a and b:
            diff = sum(b) * len(a) - sum(a) * len(b)
            trend = "stable" if diff == 0 else "rising" if diff > 0 else "falling"

    def change(k):
        values = [getattr(rows[t], k) for t in points]
        if (
            len(values) < 2
            or None in values
            or any(b < a for a, b in zip(values, values[1:]))
        ):
            return None
        return values[-1] - values[0]

    daily = None
    remaining = None
    if len(points) > 1 and points[-1] - points[0] >= 86400:
        daily = (
            (rows[points[0]].disk - rows[points[-1]].disk)
            * 86400
            // (points[-1] - points[0])
        )
        if daily > 0:
            remaining = rows[points[-1]].disk // daily
    return {
        "disk_daily_net": daily,
        "disk_days_left": remaining,
        "received": change("network_in"),
        "sent": change("network_out"),
        "missing_bps": (expected - occupied) * 10000 // expected,
        "observed_bps": occupied * 10000 // expected,
        "online_bps": None,
        "monthly_cost": rows[points[-1]].monthly_cost if points else None,
        "feed_events": change("feed_events"),
        "backfilled": change("backfilled"),
        "disconnects": change("disconnects"),
        "usable": len(rows),
        "metrics": metrics,
        "trend": trend,
    }


def _log(state: Local, flags: int):
    fd = os.open(
        state.root / "observations", flags | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600
    )
    info = os.fstat(fd)
    if (
        not stat.S_ISREG(info.st_mode)
        or info.st_nlink != 1
        or info.st_uid != os.getuid()
        or info.st_mode & 0o077
    ):
        os.close(fd)
        raise PermissionError("Unsafe observations file")
    return fd


def record(state: Local, sample: Sample):
    with os.fdopen(_log(state, os.O_WRONLY | os.O_APPEND | os.O_CREAT), "ab") as file:
        file.write(encode(asdict(sample)) + b"\n")


def observations(state: Local, *, limit: int | None = None) -> list[Sample]:
    try:
        fd = _log(state, os.O_RDONLY)
    except FileNotFoundError:
        return []
    with os.fdopen(fd, "rb") as file:
        if limit and os.fstat(fd).st_size > 4096 * limit:
            file.seek(-4096 * limit, os.SEEK_END)
            file.readline()
        by_time = {}
        for line in file:
            if line.endswith(b"\n"):
                row = Sample(**decode(line[:-1]))
                by_time[(row.observed, row.role, row.period)] = row
        out = [by_time[t] for t in sorted(by_time)]
        return out[-limit:] if limit else out
