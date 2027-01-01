"""Managed matrix program: bound inputs, controller reference and exact verification.

The controller derives the program from the reviewed plan, converts the pulled
snapshots to int64 fixed point, sends only `matrix_worker.py` and the bound
payload, and accepts a result only after recomputing a deterministic sample of
items itself. Nothing here reads a lease, an estimate or a model score.
"""

from collections.abc import Mapping
from dataclasses import asdict, dataclass
from decimal import ROUND_CEILING, ROUND_HALF_EVEN, Decimal, localcontext
from itertools import product
from pathlib import Path
import time
from typing import Any, ClassVar

from ...core.managed_capabilities import PROGRAMS, Declaration, admit
from ...core.object_ref import ObjectRef
from ...core.research_plan import check_digest, check_int, decode, digest, encode
from ...core.study_v4 import StudyRequestV4, parse_utc_nanos_str
from ...data_layer.research_drive_snapshot import ScopedPullResult
from . import matrix_worker
from .colab_reaper import ColabCliTransport

PROGRAM = "approved-matrix.v1"
PURPOSE = PROGRAMS[PROGRAM].purpose
TASKS = PROGRAMS[PROGRAM].tasks
SCHEMA = "matrix-compute.v1"
RETURN_SCALE = 10_000
FACTOR_SCALE = 10_000
MAX_RESULT_BYTES = 49_152
BAR_LABELS = ("bar", "regular_bar")
_WIDTH = {"factor_mining": 4, "factor_correlation": 7, "factor_combination_search": 5}


def worker_bytes() -> bytes:
    return Path(matrix_worker.__file__).read_bytes()


def _lookbacks(request: StudyRequestV4) -> tuple[int, ...]:
    values = dict(request.search_space.param_grid).get("lookback_bars", ())
    out = []
    for text in values:
        if not text.isdigit():
            raise ValueError("search_space_unsupported")
        out.append(int(text))
    return tuple(sorted(set(out)))


@dataclass(frozen=True)
class MatrixProgram:
    """Controller-approved matrix computation. Never derived from untrusted job code."""

    purpose: ClassVar[str] = PURPOSE

    plan_digest: str
    task: str
    bars: ObjectRef | None
    factors: tuple[ObjectRef, ...]
    lookbacks: tuple[int, ...]
    start_ns: int
    end_ns: int
    as_of_ns: int
    spotcheck: str
    worker_sha256: str

    def __post_init__(self):
        check_digest(self.plan_digest)
        check_digest(self.worker_sha256)
        if self.task not in TASKS:
            raise ValueError("task_not_covered")
        refs = self.refs
        if (
            (self.bars is not None and self.bars.kind != "dataset_bars")
            or any(ref.kind != "factor_panel" for ref in self.factors)
            or any("holdout" in ref.id.lower() for ref in refs)
            or len({ref.identity_slot for ref in refs}) != len(refs)
        ):
            raise ValueError("input_kind_unsupported")
        if self.lookbacks != tuple(sorted(set(self.lookbacks))) or any(
            not 1 <= x <= 64 for x in self.lookbacks
        ):
            raise ValueError("search_space_unsupported")
        if self.bars is None and self.lookbacks:
            raise ValueError("search_space_unsupported")
        count = self.series_count
        if (
            (self.task == "factor_mining" and (self.bars is None or count < 1))
            or (self.task == "factor_correlation" and count < 2)
            or (
                self.task == "factor_combination_search"
                and (self.bars is None or count < 2)
            )
        ):
            raise ValueError("missing_input")
        if count > matrix_worker.MAX_SERIES or (
            self.task == "factor_combination_search" and count > 5
        ):
            raise ValueError("over_request")
        if not 0 <= self.start_ns <= self.end_ns <= self.as_of_ns:
            raise ValueError("cross_window_leakage")
        fraction = Decimal(self.spotcheck)
        if not fraction.is_finite() or not 0 < fraction <= 1:
            raise ValueError("invalid spotcheck fraction")
        if digest(worker_bytes()) != self.worker_sha256:
            raise ValueError("worker version mismatch")

    @classmethod
    def from_plan(cls, request: StudyRequestV4, worker_sha256: str) -> "MatrixProgram":
        """Derive every parameter from the reviewed plan; the approval adds nothing."""
        if request.corr_matrix_refs or request.model_refs:
            raise ValueError("input_kind_unsupported")
        if any(ref.kind != "dataset_bars" for ref in request.dataset_refs) or any(
            ref.kind != "factor_panel" for ref in request.factor_refs
        ):
            raise ValueError("input_kind_unsupported")
        if len(request.dataset_refs) > 1:
            raise ValueError("input_kind_unsupported")
        policy = request.matrix_mode.verification_policy
        bars = request.dataset_refs[0] if request.dataset_refs else None
        return cls(
            plan_digest=request.key,
            task=request.task_type,
            bars=bars,
            factors=tuple(request.factor_refs),
            lookbacks=_lookbacks(request) if bars is not None else (),
            start_ns=parse_utc_nanos_str(
                request.windows.train.start_ns, field_name="train.start_ns"
            ),
            end_ns=parse_utc_nanos_str(
                request.windows.validation.end_ns, field_name="validation.end_ns"
            ),
            as_of_ns=parse_utc_nanos_str(request.as_of_ns, field_name="as_of_ns"),
            spotcheck="1"
            if policy.mode == "exact_decimal"
            else str(policy.spotcheck_fraction),
            worker_sha256=worker_sha256,
        )

    @property
    def refs(self) -> tuple[ObjectRef, ...]:
        return ((self.bars,) if self.bars is not None else ()) + self.factors

    @property
    def ref(self) -> ObjectRef:
        return self.refs[0]

    @property
    def series_count(self) -> int:
        return len(self.lookbacks) + len(self.factors)

    @property
    def key(self):
        return digest(
            encode([SCHEMA, RETURN_SCALE, FACTOR_SCALE, self.purpose, asdict(self)])
        )


def items(program: MatrixProgram) -> tuple[tuple[int, ...], ...]:
    """Every item of the approved family, numbered in a fixed order."""
    count = program.series_count
    if program.task == "factor_mining":
        specs = [(j, d) for j in range(count) for d in (1, -1)]
    elif program.task == "factor_correlation":
        specs = [(a, b) for a in range(count) for b in range(a + 1, count)]
    else:
        # A weight vector and its negation score as mirror images; keep one.
        specs = [
            w
            for w in product((-1, 0, 1), repeat=count)
            if any(w) and next(x for x in w if x) > 0
        ]
    return tuple((i, *spec) for i, spec in enumerate(specs))


def admission(
    program: MatrixProgram, request: StudyRequestV4, shards: int
) -> tuple[str, ...]:
    """Refusal reasons shared with the SDK preflight and the managed runner."""
    reasons = list(
        admit(
            Declaration(
                program=PROGRAM,
                task_type=request.task_type,
                venue=request.execution_venue,
                compute=request.compute,
                input_kinds=tuple(ref.kind for ref in request.all_input_refs()[1:]),
                shards=shards,
                worker_sha256=digest(worker_bytes()),
                approved_worker_sha256=program.worker_sha256,
            )
        )
    )
    try:
        expected = MatrixProgram.from_plan(request, program.worker_sha256)
    except ValueError as exc:
        reasons.append(str(exc))
    else:
        if expected != program:
            reasons.append("program_mismatch")
        elif shards > len(items(program)):
            reasons.append("over_request")
    return tuple(dict.fromkeys(reasons))


def _return(previous: Decimal, current: Decimal) -> int:
    p0, q0 = previous.as_integer_ratio()
    p1, q1 = current.as_integer_ratio()
    if p0 <= 0 or p1 <= 0:
        raise ValueError("invalid_cell")
    value = RETURN_SCALE * (p1 * q0 - p0 * q1) // (p0 * q1)
    if abs(value) > matrix_worker.MAX_RETURN:
        raise ValueError("value_out_of_range")
    return value


def _factor(value: Decimal) -> int:
    numerator, denominator = value.as_integer_ratio()
    result, remainder = divmod(numerator * FACTOR_SCALE, denominator)
    if remainder:
        raise ValueError("excess_precision")
    if abs(result) > matrix_worker.MAX_SERIES_VALUE:
        raise ValueError("value_out_of_range")
    return result


def _decimal(value: object) -> Decimal:
    if value is None:
        raise ValueError("missing_data")
    if not isinstance(value, Decimal) or not value.is_finite():
        raise ValueError("invalid_cell")
    return value


def _cells(
    program: MatrixProgram, pulled: ScopedPullResult, column: str
) -> dict[tuple[str, int], Any]:
    if not pulled.rows:
        raise ValueError("empty_input")
    if column not in pulled.selected_columns:
        raise ValueError("missing_column")
    cells: dict[tuple[str, int], Any] = {}
    factor_ids = set()
    for row in pulled.rows:
        ts = row.get("exchange_ts_ns")
        seen = row.get("first_available_ts_ns", ts)
        if type(ts) is not int or type(seen) is not int:
            raise ValueError("missing_column")
        if not program.start_ns <= ts <= program.end_ns or seen > program.as_of_ns:
            raise ValueError("cross_window_leakage")
        name = row.get("instrument_id")
        if not isinstance(name, str) or column not in row:
            raise ValueError("missing_column")
        key = (name, ts)
        if key in cells:
            raise ValueError("duplicate_row")
        if column == "close_px" and row.get("gap_status", "bar") not in BAR_LABELS:
            raise ValueError("missing_data")
        factor_ids.add(row.get("factor_id"))
        cells[key] = row[column]
    if len(factor_ids) != 1:
        raise ValueError("misaligned_input")
    return cells


@dataclass(frozen=True)
class Work:
    program: MatrixProgram
    experiment: str
    index: int
    shards: int
    manifests: tuple[str, ...]
    venue: str
    n: int
    t: int
    returns: tuple[int, ...] | None
    series: tuple[tuple[int, ...], ...]
    starts: tuple[int, ...]
    items: tuple[tuple[int, ...], ...]

    def __post_init__(self):
        check_digest(self.experiment)
        check_int(self.shards, low=1, high=PROGRAMS[PROGRAM].max_shards)
        check_int(self.index, low=0, high=self.shards - 1)
        if not self.items:
            raise ValueError("over_request")
        if len(self.items) > matrix_worker.MAX_ITEMS:
            raise ValueError("split_input")
        if self.n < 1 or self.t < 2 or self.n * self.t > matrix_worker.MAX_CELLS:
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
                    self.manifests,
                    self.n,
                    self.t,
                    self.returns,
                    self.series,
                    self.starts,
                    self.items,
                ]
            )
        )


def bind(
    program: MatrixProgram,
    pulled: Mapping[tuple[str, str, str], ScopedPullResult],
    *,
    experiment: str,
    index: int,
    shards: int,
) -> Work:
    """Align every approved input on one rectangular grid, or refuse."""
    check_int(shards, low=1, high=PROGRAMS[PROGRAM].max_shards)
    check_int(index, low=0, high=shards - 1)
    sources = []
    for ref in program.refs:
        source = pulled.get(ref.identity_slot)
        if source is None:
            raise ValueError("missing_input")
        if source.object_ref != ref:
            raise ValueError("wrong_snapshot")
        sources.append(source)
    if len({s.execution_venue for s in sources}) != 1:
        raise ValueError("mixed_venue")
    factor_sources = sources[1:] if program.bars is not None else sources
    bar_cells = (
        _cells(program, sources[0], "close_px") if program.bars is not None else None
    )
    factor_cells = [_cells(program, s, "factor_value") for s in factor_sources]
    grid = bar_cells if bar_cells is not None else factor_cells[0]
    names = sorted({k[0] for k in grid})
    stamps = sorted({k[1] for k in grid})
    n, t = len(names), len(stamps) - 1
    if len(grid) != n * len(stamps):
        raise ValueError("missing_data")
    if t < 2 or t < max(program.lookbacks, default=0) + 1:
        raise ValueError("insufficient_history")
    if n * t > matrix_worker.MAX_CELLS:
        raise ValueError("split_input")
    returns = None
    series: list[tuple[int, ...]] = []
    starts: list[int] = []
    if bar_cells is not None:
        closes = [[_decimal(bar_cells[(a, s)]) for s in stamps] for a in names]
        flat = [_return(row[k], row[k + 1]) for row in closes for k in range(t)]
        returns = tuple(flat)
        for lookback in program.lookbacks:
            values = []
            for i in range(n):
                window = 0
                for k in range(t):
                    window += flat[i * t + k]
                    if k >= lookback:
                        window -= flat[i * t + k - lookback]
                    values.append(window if k >= lookback - 1 else 0)
            series.append(tuple(values))
            starts.append(lookback - 1)
    for cells in factor_cells:
        if set(cells) != set(grid):
            raise ValueError(
                "missing_data" if set(cells) < set(grid) else "misaligned_input"
            )
        # The factor known at the close that ends return k is aligned with k.
        series.append(
            tuple(
                _factor(_decimal(cells[(a, stamps[k + 1])]))
                for a in names
                for k in range(t)
            )
        )
        starts.append(0)
    return Work(
        program,
        experiment,
        index,
        shards,
        tuple(s.manifest_digest for s in sources),
        sources[0].execution_venue,
        n,
        t,
        returns,
        tuple(series),
        tuple(starts),
        items(program)[index::shards],
    )


def reference(work: Work, item: tuple[int, ...]) -> list[int]:
    """Controller recomputation of one item, written apart from the worker."""
    n, t, task = work.n, work.t, work.program.task

    def rows(values):
        return [values[i * t : (i + 1) * t] for i in range(n)]

    if task == "factor_correlation":
        a, b = item[1], item[2]
        start = max(work.starts[a], work.starts[b])
        pairs = [
            (x, y)
            for xs, ys in zip(rows(work.series[a]), rows(work.series[b]))
            for x, y in zip(xs[start:], ys[start:])
        ]
        return [
            item[0],
            len(pairs),
            sum(x for x, _ in pairs),
            sum(y for _, y in pairs),
            sum(x * x for x, _ in pairs),
            sum(y * y for _, y in pairs),
            sum(x * y for x, y in pairs),
        ]
    assert work.returns is not None
    if task == "factor_mining":
        weights = [0] * len(work.series)
        weights[item[1]] = item[2]
    else:
        weights = list(item[1:])
    start = max(s for s, w in zip(work.starts, weights) if w)
    signal = [
        [sum(w * xs[k] for w, xs in zip(weights, cols)) for k in range(t)]
        for cols in zip(*(rows(v) for v in work.series))
    ]
    products = [
        sig[k] * ret[k + 1]
        for sig, ret in zip(signal, rows(work.returns))
        for k in range(start, t - 1)
    ]
    out = [
        item[0],
        sum(1 for p in products if p > 0),
        sum(1 for p in products if p < 0),
        sum(products),
    ]
    if task == "factor_combination_search":
        out.append(
            sum(
                (a > 0) - (a < 0) != (b > 0) - (b < 0)
                for sig in signal
                for a, b in zip(sig[start:], sig[start + 1 :])
            )
        )
    return out


def checked(work: Work) -> int:
    """How many items the controller recomputes for this shard."""
    size = len(work.items)
    share = Decimal(work.program.spotcheck) * size
    return max(1, min(size, int(share.to_integral_value(rounding=ROUND_CEILING))))


@dataclass(frozen=True)
class MatrixComputation:
    program: str
    experiment: str
    input_sha256: str
    attempt: str
    engine: str
    task: str
    observations: int
    metrics: str
    checked_items: int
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
        if self.task not in TASKS:
            raise ValueError("task_not_covered")
        check_int(self.observations, low=1, high=matrix_worker.MAX_CELLS)
        check_int(self.elapsed_ns, low=0, high=2**63 - 1)
        check_int(self.peak_cuda_bytes, low=0, high=2**63 - 1)
        if (self.engine == "remote_gpu") != bool(self.peak_cuda_bytes):
            raise ValueError("GPU evidence mismatch")
        if not isinstance(self.metrics, str) or len(self.metrics) > MAX_RESULT_BYTES:
            raise ValueError("oversized metrics")
        rows = self.rows
        check_int(self.checked_items, low=1, high=max(1, len(rows)))
        if encode(rows).decode("ascii") != self.metrics:
            raise ValueError("non-canonical metrics")
        if (
            digest(
                encode(
                    dict(
                        schema=SCHEMA,
                        status="completed",
                        job=self.job_sha256,
                        engine=self.engine,
                        task=self.task,
                        count=self.observations,
                        metrics=rows,
                        peak_cuda_bytes=self.peak_cuda_bytes,
                    )
                )
            )
            != self.output_sha256
        ):
            raise ValueError("altered worker artifact")

    @property
    def rows(self) -> list[list[int]]:
        value = decode(self.metrics.encode("ascii"))
        if (
            not isinstance(value, list)
            or not value
            or any(
                not isinstance(r, list)
                or len(r) != _WIDTH[self.task]
                or any(type(x) is not int for x in r)
                for r in value
            )
        ):
            raise ValueError("invalid metrics")
        return value

    @property
    def value_digest(self):
        # The same input and metrics on another attempt are not new observations.
        return digest(
            encode(
                [
                    self.program,
                    self.experiment,
                    self.input_sha256,
                    self.observations,
                    self.metrics,
                ]
            )
        )


def payload(work: Work, attempt: str, engine: str) -> bytes:
    return encode(
        dict(
            input=work.key,
            attempt=check_digest(attempt),
            engine=engine,
            task=work.program.task,
            n=work.n,
            t=work.t,
            returns=work.returns,
            series=work.series,
            starts=work.starts,
            items=work.items,
        )
    )


def verify_result(
    work: Work, attempt: str, engine: str, raw: bytes, elapsed_ns: int
) -> MatrixComputation:
    if not raw or len(raw) > MAX_RESULT_BYTES:
        raise ValueError("missing or oversized result")
    value = decode(raw)
    if not isinstance(value, dict) or encode(value) != raw:
        raise ValueError("missing computation artifact")
    job = digest(payload(work, attempt, engine))
    expected = dict(
        schema=SCHEMA,
        status="completed",
        job=job,
        engine=engine,
        task=work.program.task,
        count=work.n * work.t,
        metrics=value.get("metrics"),
        peak_cuda_bytes=value.get("peak_cuda_bytes"),
    )
    if encode(expected) != raw:
        raise ValueError("unverified computation result")
    rows = value["metrics"]
    if not isinstance(rows, list) or [
        r[0] if isinstance(r, list) and r else None for r in rows
    ] != [i[0] for i in work.items]:
        raise ValueError("wrong or lost items")
    order = sorted(
        range(len(work.items)),
        key=lambda i: digest(encode([attempt, work.key, i])),
    )
    sample = order[: checked(work)]
    for i in sample:
        if rows[i] != reference(work, work.items[i]):
            raise ValueError("result_out_of_tolerance")
    return MatrixComputation(
        work.program.key,
        work.experiment,
        work.key,
        attempt,
        engine,
        work.program.task,
        work.n * work.t,
        encode(rows).decode("ascii"),
        len(sample),
        job,
        digest(raw),
        elapsed_ns,
        value["peak_cuda_bytes"],
    )


def local(work: Work, *, attempt: str) -> MatrixComputation:
    start = time.monotonic_ns()
    result = matrix_worker.compute(payload(work, attempt, "local_cpu"))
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
) -> MatrixComputation:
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
    script = scratch / "matrix_worker.py"
    source = scratch / "matrix.input.json"
    dest = scratch / "matrix.result.json"
    script.write_bytes(code)
    source.write_bytes(payload(work, attempt, engine))
    if dest.exists() or dest.is_symlink():
        raise ValueError("dirty scratch")
    deadline = time.monotonic() + timeout
    cli.upload_file(session, source, "/content/matrix.input.json", deadline=deadline)
    cli.exec_script(session, script, timeout_seconds=timeout, deadline=deadline)
    cli.download_file(session, "/content/matrix.result.json", dest, deadline=deadline)
    if (
        dest.is_symlink()
        or not dest.is_file()
        or dest.stat().st_size > MAX_RESULT_BYTES
    ):
        raise ValueError("missing or oversized result")
    return verify_result(
        work, attempt, engine, dest.read_bytes(), time.monotonic_ns() - start
    )


def _pearson(row: list[int]) -> str | None:
    _, count, sx, sy, sxx, syy, sxy = row
    numerator = count * sxy - sx * sy
    variance = (count * sxx - sx * sx) * (count * syy - sy * sy)
    if variance <= 0:
        return None
    with localcontext() as ctx:
        ctx.prec = 60
        value = Decimal(numerator) / Decimal(variance).sqrt()
        return str(value.quantize(Decimal("1e-12"), rounding=ROUND_HALF_EVEN))


def merge(task: str, computations: list[MatrixComputation]) -> dict[str, Any]:
    """Combine verified shard metrics. Item numbers must cover 0..N-1 exactly once."""
    rows = sorted(
        (row for calc in computations for row in calc.rows), key=lambda r: r[0]
    )
    if [r[0] for r in rows] != list(range(len(rows))) or any(
        calc.task != task for calc in computations
    ):
        raise ValueError("wrong or lost items")
    body: dict[str, Any] = dict(
        task=task,
        items=len(rows),
        checked_items=sum(c.checked_items for c in computations),
        metrics_sha256=digest(encode(rows)),
        rows=rows,
    )
    if task == "factor_correlation":
        body["pearson"] = [[r[0], _pearson(r)] for r in rows]
    else:
        best = max(rows, key=lambda r: (r[1] - r[2], -r[0]))
        body["best"] = best[0]
    return body
