"""Content-addressed event slices. Read at most one bounded slice at a time."""

from collections.abc import Callable, Iterable, Iterator
from datetime import date
from pathlib import Path

from ..core.research_plan import (
    MAX_RECORD,
    check_digest,
    check_int,
    decode,
    digest,
    encode,
    verify,
)
from ..core.study_evidence import (
    DAY_NS,
    EvidencePlan,
    MAX_SLICES,
    SLICE_BYTES,
    timestamp,
    utc_day,
)

MAX_ROWS = 1_000_000
type Reader = Callable[[str, int], bytes]


def filename(key: str) -> str:
    return "slice-" + check_digest(key) + ".bin"


def local_reader(root: Path) -> Reader:
    def read(name: str, size: int) -> bytes:
        path = root / name
        if not path.is_file() or path.is_symlink() or path.stat().st_size != size:
            raise ValueError("Missing event slice")
        with path.open("rb") as stream:
            return stream.read(size + 1)

    return read


def partition(
    rows: Iterable[dict],
    write: Callable[[str, bytes], None],
    *,
    phase: str,
    design: str,
    license_digest: str,
) -> bytes:
    """Build an index last. Any interrupted write leaves only immutable parts."""
    block = bytearray()
    slices = []
    count = 0
    n = 0

    def flush():
        if len(slices) >= MAX_SLICES:
            raise ValueError("Project a smaller set of observations")
        data = bytes(block)
        key = digest(data)
        write(filename(key), data)
        slices.append([key, len(data), n])
        block.clear()

    for row in rows:
        line = encode(row) + b"\n"
        count += 1
        if count > MAX_ROWS or len(line) > MAX_RECORD:
            raise ValueError("Observation count or size limit exceeded")
        if len(block) + len(line) > SLICE_BYTES:
            flush()
            n = 0
        n += 1
        block.extend(line)
    if not block:
        raise ValueError("Empty evidence partition")
    flush()
    return encode(
        {
            "schema": "event-slices.v1",
            "phase": phase,
            "design": design,
            "license_digest": check_digest(license_digest),
            "slices": slices,
        }
    )


def index(plan: EvidencePlan, manifest: bytes, *, final: bool) -> list:
    if len(manifest) > MAX_RECORD:
        raise ValueError("Oversized slice index")
    body = decode(verify(manifest, plan.holdout if final else plan.study))
    if (
        not isinstance(body, dict)
        or set(body) != {"schema", "phase", "design", "license_digest", "slices"}
        or body["schema"] != "event-slices.v1"
        or body["design"] != plan.design
        or body["phase"] != ("holdout" if final else "development")
        or not isinstance(body["slices"], list)
        or not 1 <= len(body["slices"]) <= MAX_SLICES
    ):
        raise ValueError("Unexpected event partition")
    if check_digest(body["license_digest"]) != plan.license_digest:
        raise PermissionError("Different partition rights")
    seen = set()
    total = 0
    for item in body["slices"]:
        if not isinstance(item, list) or len(item) != 3:
            raise ValueError("Invalid slice descriptor")
        key, size, rows = item
        check_digest(key)
        check_int(size, low=1, high=SLICE_BYTES)
        check_int(rows, low=1, high=MAX_ROWS)
        total += rows
        if key in seen or total > MAX_ROWS:
            raise ValueError("Duplicate or oversized projection")
        seen.add(key)
    return body["slices"]


def day_end(day: str) -> int:
    return (date.fromisoformat(day) - date(1970, 1, 1)).days * DAY_NS + DAY_NS - 1


def label_limit(plan: EvidencePlan, phase: str) -> int:
    """Permit purged calendar gaps. Keep later targets out of the earlier phase."""
    if phase == "train":
        return day_end(plan.validation_start) - DAY_NS
    if phase == "validation":
        return day_end(plan.holdout_start) - DAY_NS
    if phase == "out_of_sample":
        return timestamp(plan.scope.as_of_ns)
    raise ValueError("Unknown observation phase")


def read_rows(
    plan: EvidencePlan, manifest: bytes, read: Reader, *, final: bool
) -> Iterator[tuple[str, dict]]:
    last = (-1, "")
    end = plan.holdout_end if final else plan.validation_end
    for key, size, count in index(plan, manifest, final=final):
        data = verify(read(filename(key), size), key)
        if len(data) != size or not data.endswith(b"\n") or data.count(b"\n") != count:
            raise ValueError("Event slice mismatch")
        for line in data[:-1].split(b"\n"):
            if not 0 < len(line) < MAX_RECORD:
                raise ValueError("Invalid observation length")
            row = decode(line)
            if not isinstance(row, dict):
                raise ValueError("Named observation required")
            at = timestamp(row["decision_ns"])
            position = (at, check_digest(row["ref"]))
            day = utc_day(at)
            if (
                position <= last
                or at > timestamp(plan.scope.as_of_ns)
                or day > end
                or final
                and (
                    day < plan.holdout_start
                    or last[0] < 0
                    and day != plan.holdout_start
                )
                or not final
                and plan.train_end < day < plan.validation_start
            ):
                raise ValueError("Non-monotonic or overlapping event partitions")
            last = position
            yield day, row
    if utc_day(last[0]) != end:
        raise ValueError("Incomplete event coverage")


def check_split(
    plan: EvidencePlan,
    manifest: bytes,
    read: Reader,
    train: int,
    validation: int,
    *,
    final=False,
):
    last = ""
    dates = 0
    for day, row in read_rows(plan, manifest, read, final=final):
        if day != last:
            dates += 1
            last = day
        if not final and (
            (dates <= train) != (day <= plan.train_end)
            or (dates == train and day != plan.train_end)
            or (dates == train + 1 and day != plan.validation_start)
        ):
            raise ValueError("Development boundary mismatch")
        horizon = timestamp(plan.scope.as_of_ns)
        if timestamp(row["decision_ns"]) > horizon:
            raise ValueError("Observation beyond the declared horizon")
        phase = (
            "out_of_sample"
            if final
            else ("train" if day <= plan.train_end else "validation")
        )
        # Never ship a label from a later phase, even if scoring would ignore
        # it. An unavailable target is represented only by a closed gap code.
        obs = row["observation"]
        if not (isinstance(obs, dict) and set(obs) == {"gap"}) and max(
            timestamp(row["through_ns"]), timestamp(row["settled_ns"])
        ) > min(label_limit(plan, phase), horizon):
            raise ValueError("Remove future labels before partitioning")
    if not final and dates != train + validation:
        raise ValueError("Different number of decision dates")
