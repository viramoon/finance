"""Offline matrix scaling and actual operator attribution. Never launches a session."""

import argparse
from collections.abc import Iterator
from dataclasses import asdict, dataclass
from decimal import Decimal as D
from hashlib import sha256
from importlib import import_module
import io
import platform
import time
from typing import Any
from uuid import uuid4

from ...core.object_ref import Envelope, LicensePolicy, ObjectRef
from ...core.research_plan import check_int, digest, encode
from ...domain.factor_dag import (
    DagNode,
    FactorDefinitionVersion,
    FactorInputBinding,
    UniverseScope,
)
from ...domain.matrix_factor_correlation import (
    _compute_tile_gemm,
    _corr_pair_decimal_reference,
)
from ...domain.matrix_factor_mining import _evaluate_instance_vectorized, _quantize_wire
from ...domain.matrix_operators import MaskPreparation, Operators

SCHEMA = "matrix-benchmark.v1"
TOLERANCE = D("0.00000001")
MISSING = -32768


@dataclass(frozen=True)
class Shape:
    name: str
    time_steps: int
    assets: int
    factors: int
    batches: int

    def __post_init__(self):
        for v, lo, hi in (
            (self.time_steps, 12, 65536),
            (self.assets, 2, 2048),
            (self.factors, 2, 1024),
            (self.batches, 1, 128),
        ):
            check_int(v, low=lo, high=hi)
        if self.time_steps * self.assets * self.factors > 2**22:
            raise ValueError("use smaller tiles for Decimal conversion")


LADDER = (
    Shape("small", 32, 6, 4, 1),
    Shape("wide", 32, 128, 4, 1),
    Shape("long", 512, 6, 4, 1),
    Shape("many_factors", 32, 6, 32, 1),
    Shape("many_trials", 32, 6, 4, 4),
    Shape("same_volume_wide", 64, 32, 8, 2),
    Shape("same_volume_dense", 64, 8, 32, 2),
)
LARGE = (Shape("f64", 1024, 32, 64, 2), Shape("f256", 1024, 8, 256, 2))


def source(np, shape: Shape, seed: int):
    """Integer grid, ties and independent missingness. No trading amounts."""
    check_int(seed, low=0, high=2**31 - 1)
    rng = np.random.default_rng(seed)
    size = (shape.factors, shape.time_steps, shape.assets)
    values = rng.integers(-32, 33, size=size, dtype=np.int16)
    values[rng.integers(0, 20, size=size) == 0] = MISSING
    targets = rng.integers(-8, 9, size=size[1:], dtype=np.int16)
    return values.astype("<i2").tobytes() + targets.astype("<i2").tobytes()


def _instance(sha):
    ref = ObjectRef("dataset_bars", "synthetic/scaling", 1, "sha256:" + sha)
    spec = ObjectRef(
        "factor_definition", "synthetic/rank", 1, "sha256:" + digest(b"mean4/rank")
    )
    env = Envelope(
        spec,
        "synthetic",
        1,
        1,
        LicensePolicy("synth", False, False, False, True),
        "dev",
        "synthetic",
        "research_only",
        dependencies=(ref,),
    )
    return FactorDefinitionVersion(
        env,
        (FactorInputBinding("value", "dataset_column", ref, column="value"),),
        (
            DagNode("avg", "rolling_mean", ("value",), {"window": 4}),
            DagNode("rank", "cs_rank", ("avg",)),
        ),
        "rank",
        "score",
        "1d",
        UniverseScope("synthetic", ("equity",), "XNYS"),
    ).instantiate()


def _read(np, shape, payload):
    # Read a fresh local byte stream to include deserialization and input verification.
    data = io.BytesIO(payload).read()
    raw = np.frombuffer(data, dtype="<i2").reshape(
        shape.factors + 1, shape.time_steps, shape.assets
    )
    return raw[:-1], raw[-1], digest(data)


def _features(shape, values, backend, instance, log):
    ids = tuple(f"s{i}" for i in range(shape.assets))
    rows = []
    for matrix in values:
        with log.stage("decimal_input"):
            data = {
                "value": {
                    key: tuple(None if x == MISSING else D(x) for x in col.tolist())
                    for key, col in zip(ids, matrix.T, strict=True)
                }
            }
        panel, _ = _evaluate_instance_vectorized(
            instance,
            data,
            asset_ids=ids,
            t_len=shape.time_steps,
            actual_backend=backend,
            compute_dtype="float64",
            block_shape=(max(1, min(32, 2**20 // shape.assets**2)), 128),
            operators=log,
        )
        with log.stage("feature_layout"):
            rows.append(
                tuple(panel[k][t] for t in range(shape.time_steps) for k in ids)
            )
    return tuple(rows)


def _ridge(np, torch, shape, rows, labels, backend, log, penalty):
    """One-step, chronological ridge regression on dimensionless, centered scores."""
    n = shape.assets
    split = (shape.time_steps * 3 // 4) * n
    with log.stage("train_prepare"):
        design = np.array(rows, dtype=np.float64).T
        x = np.ascontiguousarray(np.nan_to_num(design[:-n] - 0.5, nan=0.0))
        y = labels.reshape(-1)[n:].astype(np.float64)
        # One entire prediction horizon separates fitting from validation.
        train_end = split - n
    if backend == "numpy":
        with log.stage("ridge"):
            train = x[:train_end]
            weights = np.linalg.solve(
                train.T @ train + penalty * np.eye(shape.factors),
                train.T @ y[:train_end],
            )
            forecast = x[split:] @ weights
    else:
        device = "cuda" if backend == "torch_cuda" else "cpu"
        cuda = torch.cuda if device == "cuda" else None
        with log.stage("tensor_prepare"):
            tx, ty = torch.from_numpy(x), torch.from_numpy(y)
        if cuda is not None:
            with log.stage("host_to_device", cuda=cuda):
                tx, ty = tx.to(device), ty.to(device)
        with log.stage("ridge", cuda=cuda):
            train = tx[:train_end]
            gram = train.T @ train + penalty * torch.eye(
                shape.factors, device=device, dtype=torch.float64
            )
            weights = torch.linalg.solve(gram, train.T @ ty[:train_end])
            predicted = tx[split:] @ weights
        if predicted.device.type != device:
            raise ValueError("unexpected training device")
        with log.stage(
            "device_to_host" if cuda is not None else "train_result", cuda=cuda
        ):
            forecast = predicted.detach().cpu().numpy()
    log.record(backend, "ridge")
    # Replay synthetic decisions on strictly later integer targets.
    with log.stage("replay"):
        if not bool(np.isfinite(forecast).all()):
            raise ValueError("nonfinite prediction")
        signals = np.where(np.abs(forecast) <= float(TOLERANCE), 0, np.sign(forecast))
        score = sum(int(s) * int(v) for s, v in zip(signals, y[split:], strict=True))
    return forecast, signals, score


def _reference_check(shape, values, instance, rows, tile, counts):
    """Independent Decimal checks on complete time slices, including ties and missing cells."""
    ids = tuple(f"s{i}" for i in range(shape.assets))
    t = shape.time_steps
    sampled = 0
    worst = D(0)
    for idx in {0, shape.factors - 1}:
        for end in {4, t // 2, t}:
            panel = {
                "value": {
                    k: tuple(None if v == MISSING else D(v) for v in column.tolist())
                    for k, column in zip(ids, values[idx, end - 4 : end].T, strict=True)
                }
            }
            expected = instance.evaluate_panel(panel, timestamps_ns=(1, 2, 3, 4))
            for i, k in enumerate(ids):
                if (
                    _quantize_wire(expected[k][-1])
                    != rows[idx][(end - 1) * shape.assets + i]
                ):
                    raise ValueError("rank or null mismatch")
                sampled += 1
    for r, c in ((0, 0), (0, 1), (1, shape.factors - 1)):
        corr, count = _corr_pair_decimal_reference(
            rows[r],
            rows[c],
            same_factor=r == c,
            method="pearson",
            missing_pair_rule="pairwise_complete",
            min_valid_pairs=3,
            bar_slices=(),
        )
        if count != counts[r][c] or (corr is None) != (tile[r][c] is None):
            raise ValueError("pair support mismatch")
        if corr is not None:
            worst = max(worst, abs(corr - tile[r][c]))
    if worst > TOLERANCE:
        raise ValueError("decimal check failed")
    return sampled, worst


@dataclass(frozen=True)
class _Result:
    ranks_sha256: str
    counts: list
    values: list
    forecast: Any
    signals: Any
    score: int

    def fingerprint(self):
        return digest(
            encode(
                [
                    self.ranks_sha256,
                    self.counts,
                    [
                        [None if v is None else str(v) for v in row]
                        for row in self.values
                    ],
                    [format(x, ".17g") for x in self.forecast],
                    self.score,
                ]
            )
        )

    def compare(self, other, np):
        if self.ranks_sha256 != other.ranks_sha256 or self.counts != other.counts:
            raise ValueError("unstable ranks, nulls or pair counts")
        worst = D(0)
        for left, right in zip(self.values, other.values, strict=True):
            for a, b in zip(left, right, strict=True):
                if (a is None) != (b is None):
                    raise ValueError("null pattern mismatch")
                if a is not None:
                    worst = max(worst, abs(a - b))
        worst = max(worst, D(str(float(np.abs(self.forecast - other.forecast).max()))))
        if (
            worst > TOLERANCE
            or self.score != other.score
            or not np.array_equal(self.signals, other.signals)
        ):
            raise ValueError("training or replay mismatch")
        return worst


def _rank_digest(rows):
    h = sha256()
    for row in rows:
        h.update(encode([None if v is None else str(v) for v in row]))
    return h.hexdigest()


def _execute(np, torch, shape, payload, identity, backend, reuse, log, reference):
    with log.stage("read"):
        values, labels, sha = _read(np, shape, payload)
        if sha != identity:
            raise ValueError("input drift")
    instance = _instance(sha)
    rows = _features(shape, values, backend, instance, log)
    with log.stage("rank_accept"):
        ranks_digest = _rank_digest(rows)
    prepared = MaskPreparation() if reuse else None
    results = []
    max_error = D(0)
    checked = 0
    try:
        for i in range(shape.batches):
            tile, counts, _ = _compute_tile_gemm(
                rows,
                rows,
                actual_backend=backend,
                is_diagonal_block=True,
                method="pearson",
                missing_pair_rule="pairwise_complete",
                min_valid_pairs=3,
                bar_slices=(),
                operators=log,
                reuse=prepared,
            )
            pred, signals, score = _ridge(
                np, torch, shape, rows, labels, backend, log, i + 1
            )
            with log.stage("accept"):
                if not i:
                    checked, max_error = _reference_check(
                        shape, values, instance, rows, tile, counts
                    )
                elif tile != results[0].values or counts != results[0].counts:
                    raise ValueError("repeated correlation disagrees")
                one = _Result(ranks_digest, counts, tile, pred, signals, score)
                if reference is not None:
                    max_error = max(max_error, one.compare(reference[i], np))
                results.append(one)
    finally:
        with log.stage("release"):
            if prepared is not None:
                prepared.clear()
            del rows, values, labels
    return results, checked, max_error


def _load(backend):
    if backend == "hosted":
        return None, None, "no_verified_hosted_receipt"
    try:
        np = import_module("numpy")
    except ImportError:
        return None, None, "numpy_unavailable"
    if backend == "numpy":
        return np, None, None
    try:
        torch = import_module("torch")
    except ImportError:
        return np, None, "torch_unavailable"
    if backend == "torch_cuda":
        if not torch.cuda.is_available():
            return np, torch, "cuda_unavailable"
        torch.cuda.synchronize()
        torch.cuda.reset_peak_memory_stats()
    return np, torch, None


def measure(
    shape: Shape,
    *,
    seed=278,
    repeats=2,
    retries=0,
    backends=("numpy", "torch_cpu", "torch_cuda", "hosted"),
) -> Iterator[dict[str, Any]]:
    """Pair alternating cold/prepared runs and verify against one full CPU reference."""
    check_int(repeats, low=1, high=20)
    check_int(retries, low=0, high=3)
    if (
        not backends
        or backends[0] != "numpy"
        or not set(backends) <= {"numpy", "torch_cpu", "torch_cuda", "hosted"}
        or len(set(backends)) != len(backends)
    ):
        raise ValueError("run the NumPy reference first and each backend once")
    payload = None
    reference = None
    for backend in backends:
        startup = time.perf_counter_ns()
        try:
            np, torch, reason = _load(backend)
        except (RuntimeError, OSError) as exc:
            yield dict(
                schema=SCHEMA,
                shape=asdict(shape),
                backend=backend,
                status="failed",
                reason=type(exc).__name__,
            )
            continue
        elapsed = time.perf_counter_ns() - startup
        meta = dict(
            schema=SCHEMA,
            purpose="synthetic",
            shape=asdict(shape),
            backend=backend,
            seed=seed,
            precision="float64",
            tolerance=str(TOLERANCE),
            queue_ns=None,
            python=platform.python_version(),
            cost_usd=None,
            cost_usd_per_effective_trial=None,
            colab_cu=None,
        )
        if reason or (backend != "numpy" and reference is None):
            yield dict(
                **meta,
                status="unmeasured",
                reason=reason or "no_reference",
                duration_ns=None,
                peak_device_bytes=None,
            )
            continue
        assert np is not None
        if payload is None:
            payload = source(np, shape, seed)
        identity = digest(payload)
        manifest = digest(
            encode(
                [
                    SCHEMA,
                    asdict(shape),
                    identity,
                    seed,
                    "float64",
                    "mean4/rank/pearson/ridge",
                ]
            )
        )
        meta.update(
            input_sha256=identity,
            manifest_sha256=manifest,
            read_bytes=len(payload),
            numpy=np.__version__,
            torch=None if torch is None else torch.__version__,
            gpu_type=torch.cuda.get_device_name()
            if backend == "torch_cuda" and torch is not None
            else None,
        )
        first_run = True
        previous_output = None
        for repeat in range(repeats):
            modes = (False, True) if repeat % 2 == 0 else (True, False)
            for reuse in modes:
                task_id = digest(encode([manifest, backend, repeat, reuse]))
                prior = None
                total_ns = 0
                for attempt in range(retries + 1):
                    attempt_id = digest(uuid4().bytes)
                    start = time.perf_counter_ns()
                    log = Operators(timed=True)
                    overhead = elapsed if first_run else 0
                    first_run = False
                    report: dict[str, Any] = dict(
                        **meta,
                        task_id=task_id,
                        attempt_id=attempt_id,
                        retry_count=attempt,
                        previous_attempt_id=prior,
                        repeat=repeat,
                        reuse=reuse,
                        startup_ns=overhead,
                        effective_trials=0,
                    )
                    try:
                        results, n, err = _execute(
                            np,
                            torch,
                            shape,
                            payload,
                            identity,
                            backend,
                            reuse,
                            log,
                            reference,
                        )
                        with log.stage("accept"):
                            output = digest(encode([x.fingerprint() for x in results]))
                            if (
                                previous_output is not None
                                and output != previous_output
                            ):
                                raise ValueError("non-repeatable output")
                            if reference is None:
                                reference = results
                            repeated = previous_output is not None
                            previous_output = output
                            report.update(
                                status="succeeded",
                                output_sha256=output,
                                decimal_rank_checks=n,
                                max_abs_error=str(err),
                                effective_trials=shape.batches,
                                valid_pairs=sum(sum(row) for row in results[0].counts),
                                repeated_verified=repeated,
                            )
                    except (
                        ArithmeticError,
                        ValueError,
                        RuntimeError,
                        MemoryError,
                    ) as exc:
                        # Keep upstream exceptions and any payload out of the receipt.
                        report.update(status="failed", reason=type(exc).__name__)
                    duration = time.perf_counter_ns() - start + overhead
                    total_ns += duration
                    report.update(
                        **log.fields(),
                        duration_ns=duration,
                        stages_ns=dict(log.ns),
                        stages_ms={k: v // 1_000_000 for k, v in log.ns.items()},
                        mask_reuses=log.prepare_hits,
                        cuda_events_ns=dict(log.cuda_ns) if log.cuda_ns else None,
                        sync_ns=log.sync_ns,
                        peak_device_bytes=log.peak_device_bytes,
                        group_ns_with_retries=total_ns,
                        ns_per_effective_trial=total_ns // shape.batches
                        if report["effective_trials"]
                        else None,
                    )
                    yield report
                    if report["status"] == "succeeded":
                        break
                    prior = attempt_id


def gram_control(
    dimensions, *, seed=278, repeats=5, backends=("numpy", "torch_cpu", "torch_cuda")
) -> Iterator[dict[str, Any]]:
    """Preloaded dense FP32 control. No mask/returns/Decimal conversion or hosted services."""
    t, n, f = dimensions
    check_int(repeats, low=1, high=20)
    for v in dimensions:
        check_int(v, low=2, high=4096)
    if t * n * f > 1024 * 390 * 256:
        raise ValueError("dense control exceeds the fixed memory budget")
    reference = None
    for backend in backends:
        if backend not in ("numpy", "torch_cpu", "torch_cuda"):
            raise ValueError("unknown control")
        settings = dict(
            schema="synthetic-gram.v1",
            shape=[t, n, f],
            seed=seed,
            backend=backend,
            precision="float32",
            tolerance="0.00005",
            matmul_flops=2 * t * n * f * f,
        )
        try:
            np, torch, reason = _load(backend)
            if reason:
                yield dict(**settings, status="unmeasured", reason=reason)
                continue
            assert np is not None
            raw = np.random.default_rng(seed).standard_normal(
                (t, n, f), dtype=np.float32
            )
            sample = raw[:, :, : min(f, 4)].astype(np.float64)
            sample = (sample - sample.mean(axis=1, keepdims=True)) / sample.std(
                axis=1, keepdims=True
            )
            flat = sample.reshape(-1, sample.shape[-1])
            expected = flat.T @ flat / (t * n)
            cuda = None
            transfer = Operators(timed=True)
            if torch is None:
                x = raw
            else:
                x = torch.from_numpy(raw)
                if backend == "torch_cuda":
                    cuda = torch.cuda
                    if torch.get_float32_matmul_precision() != "highest":
                        raise ValueError("disable TF32 for a comparable run")
                    with transfer.stage("host_to_device", cuda=cuda):
                        x = x.to("cuda")
            previous = None
            for i in range(repeats + 1):
                log = Operators(timed=True)
                with log.stage("standardize", cuda=cuda):
                    if torch is None:
                        z = (x - x.mean(axis=1, keepdims=True)) / x.std(
                            axis=1, keepdims=True
                        )
                    else:
                        z = (x - x.mean(dim=1, keepdim=True)) / x.std(
                            dim=1, correction=0, keepdim=True
                        )
                with log.stage("gram", cuda=cuda):
                    block = z.reshape(-1, f)
                    gram = (block.T @ block) / (t * n)
                with log.stage(
                    "device_to_host" if cuda is not None else "result", cuda=cuda
                ):
                    measured = gram if torch is None else gram.detach().cpu().numpy()
                limit = expected.shape[0]
                error = float(np.max(np.abs(measured[:limit, :limit] - expected)))
                if reference is None:
                    if backend != "numpy":
                        raise ValueError("need a CPU reference")
                    reference = measured.copy()
                error = max(error, float(np.max(np.abs(measured - reference))))
                fingerprint = digest(measured.tobytes())
                if (
                    not bool(np.isfinite(measured).all())
                    or error > 0.00005
                    or (previous is not None and previous != fingerprint)
                ):
                    raise ValueError("dense FP32 check failed")
                previous = fingerprint
                yield dict(
                    **settings,
                    status="succeeded",
                    warmup=i == 0,
                    iteration=i,
                    max_abs_error=str(error),
                    stages_ns=dict(log.ns),
                    output_sha256=fingerprint,
                    preload_ns=dict(transfer.ns) if not i else None,
                    cuda_events_ns=dict(log.cuda_ns) if log.cuda_ns else None,
                    sync_ns=log.sync_ns,
                    peak_device_bytes=log.peak_device_bytes,
                )
                del gram, block, z
            del raw, x
        except (ValueError, RuntimeError, MemoryError, OSError) as exc:
            yield dict(**settings, status="failed", reason=type(exc).__name__)


def masked_control(shape: Shape, *, seed=278, repeats=5) -> Iterator[dict[str, Any]]:
    """One preloaded Decimal tile. Warm the prepared arm once, include that trial in the log."""
    check_int(repeats, low=1, high=20)
    meta = dict(
        schema="synthetic-masked-tile.v1",
        shape=asdict(shape),
        seed=seed,
        backend="numpy",
        precision="float64",
        tolerance=str(TOLERANCE),
    )
    np, _, reason = _load("numpy")
    if reason:
        yield dict(**meta, status="unmeasured", reason=reason)
        return
    assert np is not None
    raw = source(np, shape, seed)
    values, _, identity = _read(np, shape, raw)
    rows = tuple(
        tuple(None if x == MISSING else D(x) for x in row.reshape(-1).tolist())
        for row in values
    )
    prepared = MaskPreparation()
    reference = None
    try:
        for i in range(repeats + 1):
            for reuse in (True, False) if i % 2 == 0 else (False, True):
                log = Operators(timed=True)
                start = time.perf_counter_ns()
                tile, counts, _ = _compute_tile_gemm(
                    rows,
                    rows,
                    is_diagonal_block=True,
                    actual_backend="numpy",
                    method="pearson",
                    missing_pair_rule="pairwise_complete",
                    min_valid_pairs=3,
                    bar_slices=(),
                    operators=log,
                    reuse=prepared if reuse else None,
                )
                duration = time.perf_counter_ns() - start
                sig = digest(
                    encode(
                        [
                            counts,
                            [
                                [None if v is None else str(v) for v in row]
                                for row in tile
                            ],
                        ]
                    )
                )
                if reference is None:
                    reference = sig
                if reference != sig or log.prepare_hits != int(reuse and i != 0):
                    raise ValueError("unmatched tile or unexpected preparation")
                yield dict(
                    **meta,
                    input_sha256=identity,
                    output_sha256=sig,
                    status="succeeded",
                    warmup=i == 0,
                    iteration=i,
                    reuse=reuse,
                    mask_reuses=log.prepare_hits,
                    stages_ns=dict(log.ns),
                    duration_ns=duration,
                    valid_pairs=sum(sum(row) for row in counts),
                )
    except (ArithmeticError, ValueError, MemoryError, RuntimeError) as exc:
        yield dict(**meta, status="failed", reason=type(exc).__name__)
    finally:
        prepared.clear()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--suite",
        choices=["smoke", "ladder", "large", "gram", "masked"],
        default="smoke",
    )
    parser.add_argument("--seed", type=int, default=278)
    parser.add_argument("--repeats", type=int, default=2)
    parser.add_argument("--retries", type=int, default=0)
    args = parser.parse_args()
    if args.suite == "masked":
        failed = False
        for shape in LARGE:
            for row in masked_control(shape, seed=args.seed, repeats=args.repeats):
                print(encode(row).decode(), flush=True)
                failed |= row["status"] == "failed"
        return int(failed)
    if args.suite == "gram":
        failed = False
        for dims in ((390, 1024, 256), (390, 256, 1024)):
            for row in gram_control(dims, seed=args.seed, repeats=args.repeats):
                print(encode(row).decode(), flush=True)
                failed |= row["status"] == "failed"
        return int(failed)
    shapes = {"smoke": LADDER[:1], "ladder": LADDER, "large": LARGE}[args.suite]
    failed = False
    for shape in shapes:
        for row in measure(
            shape, seed=args.seed, repeats=args.repeats, retries=args.retries
        ):
            print(encode(row).decode(), flush=True)
            failed |= (
                row["status"] == "failed"
                and row.get("retry_count", args.retries) == args.retries
            )
    return int(failed)


if __name__ == "__main__":
    raise SystemExit(main())
