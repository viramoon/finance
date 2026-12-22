"""Optional Linux sampling for one private root. Never scan processes, users or accounts."""

from dataclasses import asdict
import os
from pathlib import Path
from tempfile import NamedTemporaryFile
import time

from ...core.research_plan import encode
from .exchange import private_json
from .resources import Policy, Sample, record
from .storage import Local, external


def ticks(source: str) -> dict[str, tuple[int, int, int]]:
    rows = {}
    for line in source.splitlines():
        parts = line.split()
        if not parts or not parts[0].startswith("cpu"):
            continue
        values = list(map(int, parts[1:9]))
        if len(values) != 8 or min(values) < 0:
            raise ValueError("Invalid CPU times")
        rows[parts[0]] = (sum(values), values[3] + values[4], values[4])
    if "cpu" not in rows or len(rows) < 2:
        raise ValueError("No per-core observations")
    return rows


def pressure(before, after) -> dict:
    if before.keys() != after.keys():
        raise ValueError("Sample topology changed")
    busy = {}
    wait = {}
    for name, row in after.items():
        total, idle, io = (a - b for a, b in zip(row, before[name], strict=True))
        if not (total > 0 and 0 <= io <= idle <= total):
            raise ValueError("Stale or discontinuous CPU counters")
        busy[name] = (total - idle) * 10000 // total
        wait[name] = io * 10000 // total
    return {
        "cpu_bps": busy.pop("cpu"),
        "core_bps": max(busy.values()),
        "iowait_bps": wait["cpu"],
    }


def counters(proc: Path) -> dict:
    memory = {}
    for line in (proc / "meminfo").read_text().splitlines():
        name, _, rest = line.partition(":")
        if name in ("MemAvailable", "SwapTotal", "SwapFree"):
            value, unit = rest.split()
            if unit != "kB":
                raise ValueError("Unknown memory unit")
            memory[name] = int(value) * 1024
    rx = tx = 0
    for line in (proc / "net" / "dev").read_text().splitlines()[2:]:
        interface, sep, counters = line.partition(":")
        if not sep or interface.strip() == "lo":
            continue
        row = counters.split()
        rx += int(row[0])
        tx += int(row[8])
    return {
        "memory": memory["MemAvailable"],
        "swap": memory["SwapTotal"] - memory["SwapFree"],
        "network_in": rx,
        "network_out": tx,
    }


def measure(root: Path, signals: Path, policy: Path) -> dict:
    """Blend OS measurements with independent, timestamped business vetoes.

    The sensor keeps the original timestamp and never infers that an absent
    feed, a disconnected authority, or an unobserved user is idle.
    """
    if not external(root).is_dir():
        raise PermissionError("Existing measurement root required")
    private = Policy(**private_json(policy))
    if private.require_mount and not root.is_mount():
        raise PermissionError("Data volume missing")
    device = root.stat().st_dev
    proc = Path("/proc")
    before = ticks((proc / "stat").read_text())
    time.sleep(0.25)
    measured = pressure(before, ticks((proc / "stat").read_text()))
    measured.update(counters(proc))
    disk = os.statvfs(root)
    measured["disk"] = disk.f_bavail * disk.f_frsize
    supplied = private_json(signals)
    if set(supplied) & set(measured):
        raise ValueError("OS observations may not be supplied by a plan")
    sample = Sample(**supplied, **measured)
    now = time.time()
    if (
        device != root.stat().st_dev
        or not sample.mounted
        or sample.disk < private.min_disk
        or not 0 <= now - sample.observed <= private.max_sample_age
        or (sample.valid_until is not None and now >= sample.valid_until)
    ):
        raise PermissionError("Missing or stale measurement")
    state = Local(root)
    with NamedTemporaryFile(dir=root, delete_on_close=False) as file:
        file.write(encode(asdict(sample)))
        file.flush()
        os.fsync(file.fileno())
        file.close()
        if sample.valid_until is not None and time.time() >= sample.valid_until:
            raise PermissionError("Business sample expired during measurement")
        Path(file.name).replace(root / "sample.json")
    state.flush()
    record(state, sample)
    return {"status": "observed"}
