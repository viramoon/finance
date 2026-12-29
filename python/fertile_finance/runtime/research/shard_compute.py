"""Bound computation artifacts, independent of leases, estimates and model scores."""

from dataclasses import asdict, dataclass
from decimal import Decimal
from pathlib import Path
import time

from ...core.object_ref import ObjectRef
from ...core.research_plan import check_digest, check_int, decode, digest, encode
from ...data_layer.research_drive_snapshot import ScopedPullResult
from . import shard_worker
from .colab_reaper import ColabCliTransport

SCALE = 1_000_000
COLUMNS = {
    "dataset_bars": ("close_px",),
    "dataset_options": ("bid_px", "ask_px"),
    "factor_panel": ("factor_value",),
}


@dataclass(frozen=True)
class ColumnProgram:
    """Controller-approved computation. Never derived from untrusted job code."""

    plan_digest: str
    ref: ObjectRef
    column: str
    worker_sha256: str

    def __post_init__(self):
        check_digest(self.plan_digest)
        check_digest(self.worker_sha256)
        if (
            self.column not in COLUMNS.get(self.ref.kind, ())
            or "holdout" in self.ref.id
        ):
            raise ValueError("unapproved input contract")
        if digest(worker_bytes()) != self.worker_sha256:
            raise ValueError("worker version mismatch")

    @property
    def key(self):
        return digest(encode(["column-sum.v1", SCALE, asdict(self)]))


def worker_bytes() -> bytes:
    return Path(shard_worker.__file__).read_bytes()


def _units(value):
    if not isinstance(value, Decimal) or not value.is_finite():
        raise ValueError("invalid_cell")
    if not value.is_zero() and not -24 <= value.adjusted() <= 12:
        raise ValueError("value_out_of_range")
    numerator, denominator = value.as_integer_ratio()
    result, remainder = divmod(numerator * SCALE, denominator)
    if remainder:
        raise ValueError("excess_precision")
    return result


@dataclass(frozen=True)
class Work:
    program: ColumnProgram
    experiment: str
    index: int
    shards: int
    manifest: str
    venue: str
    units: tuple[int, ...]
    rejected: int

    def __post_init__(self):
        check_digest(self.experiment)
        check_int(self.shards, low=1, high=32)
        check_int(self.index, low=0, high=self.shards - 1)
        check_int(self.rejected, low=0, high=2**63 - 1)
        if not self.units:
            raise ValueError("no_valid_rows")
        if len(self.units) > 250_000 or sum(map(abs, self.units)) > 2**63 - 1:
            raise ValueError("split_input")

    @property
    def key(self):
        return digest(
            encode(
                [
                    self.program.key,
                    self.experiment,
                    self.index,
                    self.shards,
                    self.manifest,
                    self.units,
                    self.rejected,
                ]
            )
        )


def bind(
    program: ColumnProgram,
    pulled: ScopedPullResult,
    *,
    experiment: str,
    index: int,
    shards: int,
) -> Work:
    if pulled.object_ref != program.ref:
        raise ValueError("wrong_snapshot")
    check_int(shards, low=1, high=32)
    check_int(index, low=0, high=shards - 1)
    if not pulled.rows:
        raise ValueError("empty_input")
    if program.column not in pulled.selected_columns:
        raise ValueError("missing_column")
    units = []
    rejected = 0
    for row in pulled.rows[index::shards]:
        if program.column not in row:
            raise ValueError("missing_column")
        cell = row[program.column]
        if cell is None or row.get("gap_status", "bar") not in ("bar", "regular_bar"):
            rejected += 1
            continue
        units.append(_units(cell))
    return Work(
        program,
        experiment,
        index,
        shards,
        pulled.manifest_digest,
        pulled.execution_venue,
        tuple(units),
        rejected,
    )


@dataclass(frozen=True)
class Computation:
    program: str
    experiment: str
    input_sha256: str
    attempt: str
    engine: str
    observations: int
    rejected: int
    total_units: int
    job_sha256: str
    output_sha256: str
    elapsed_ns: int
    peak_cuda_bytes: int

    def __post_init__(self):
        for value in (
            self.program,
            self.experiment,
            self.input_sha256,
            self.attempt,
            self.job_sha256,
            self.output_sha256,
        ):
            check_digest(value)
        if self.engine not in ("remote_cpu", "remote_gpu", "local_cpu"):
            raise ValueError("invalid computation engine")
        check_int(self.observations, low=1, high=250_000)
        check_int(self.rejected, low=0, high=2**63 - 1)
        check_int(self.total_units, low=-(2**63 - 1), high=2**63 - 1)
        check_int(self.elapsed_ns, low=0, high=2**63 - 1)
        check_int(self.peak_cuda_bytes, low=0, high=2**63 - 1)
        if (self.engine == "remote_gpu") != bool(self.peak_cuda_bytes):
            raise ValueError("GPU evidence mismatch")
        if (
            digest(
                encode(
                    dict(
                        schema="column-sum.v1",
                        status="completed",
                        job=self.job_sha256,
                        engine=self.engine,
                        count=self.observations,
                        total=self.total_units,
                        peak_cuda_bytes=self.peak_cuda_bytes,
                    )
                )
            )
            != self.output_sha256
        ):
            raise ValueError("altered worker artifact")

    @property
    def value_digest(self):
        # Same input, count and result on another attempt are not new observations.
        return digest(
            encode(
                [
                    self.program,
                    self.experiment,
                    self.input_sha256,
                    self.observations,
                    self.rejected,
                    self.total_units,
                ]
            )
        )


def payload(work: Work, attempt: str, engine: str) -> bytes:
    return encode(
        dict(
            input=work.key,
            attempt=check_digest(attempt),
            engine=engine,
            units=work.units,
        )
    )


def verify_result(
    work: Work, attempt: str, engine: str, raw: bytes, elapsed_ns: int
) -> Computation:
    if not raw or len(raw) > 4096:
        raise ValueError("missing or oversized result")
    value = decode(raw)
    if not isinstance(value, dict):
        raise ValueError("missing computation artifact")
    expected = dict(
        schema="column-sum.v1",
        status="completed",
        job=digest(payload(work, attempt, engine)),
        engine=engine,
        count=len(work.units),
        total=sum(work.units),
        peak_cuda_bytes=value.get("peak_cuda_bytes"),
    )
    if encode(expected) != raw:
        raise ValueError("unverified computation result")
    return Computation(
        work.program.key,
        work.experiment,
        work.key,
        attempt,
        engine,
        len(work.units),
        work.rejected,
        sum(work.units),
        check_digest(value["job"]),
        digest(raw),
        elapsed_ns,
        value["peak_cuda_bytes"],
    )


def local(work: Work, *, attempt: str) -> Computation:
    start = time.monotonic_ns()
    result = shard_worker.compute(payload(work, attempt, "local_cpu"))
    return verify_result(
        work, attempt, "local_cpu", result, time.monotonic_ns() - start
    )


def remote(
    work: Work,
    *,
    cli: ColabCliTransport,
    session: str,
    scratch: Path,
    timeout: int,
    gpu: bool,
) -> Computation:
    start = time.monotonic_ns()
    code = worker_bytes()
    if digest(code) != work.program.worker_sha256:
        raise ValueError("worker version mismatch")
    if work.venue != "hosted_colab":
        raise ValueError("remote transfer not authorized")
    attempt = digest(
        encode([work.program.plan_digest, f"shard-{work.index:02d}", session])
    )
    engine = "remote_gpu" if gpu else "remote_cpu"
    script = scratch / "column_worker.py"
    source = scratch / "column.input.json"
    dest = scratch / "column.result.json"
    script.write_bytes(code)
    source.write_bytes(payload(work, attempt, engine))
    if dest.exists() or dest.is_symlink():
        raise ValueError("dirty scratch")
    deadline = time.monotonic() + timeout
    cli.upload_file(session, source, "/content/column.input.json", deadline=deadline)
    cli.exec_script(session, script, timeout_seconds=timeout, deadline=deadline)
    cli.download_file(session, "/content/column.result.json", dest, deadline=deadline)
    if dest.is_symlink() or not dest.is_file() or dest.stat().st_size > 4096:
        raise ValueError("missing or oversized result")
    return verify_result(
        work, attempt, engine, dest.read_bytes(), time.monotonic_ns() - start
    )
