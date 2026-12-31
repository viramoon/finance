"""A sealed research.v4 program. No request supplies worker code or executable weights."""

from dataclasses import dataclass
from pathlib import Path
import secrets
import re
import time

from ...core.market_identity import Asset
from ...core.research_plan import check_digest, check_int, decode, digest, encode, exact
from ...core.study_v4 import StudyRequestV4
from ...domain import hosted_neural as nn
from ...domain import hosted_neural_kernel as kernel
from .colab_bootstrap import HostProbeReport, plan_wheel_bootstrap
from . import neural_probe
from .storage import read_file
from .neural_local import MAX_RESULT, execute_local, worker_bytes

PURPOSE = "neural_training"
DAY = 86_400_000_000_000
COLUMNS = (
    "instrument_id",
    "exchange_ts_ns",
    "first_available_ts_ns",
    "recorded_ts_ns",
    "gap_status",
    "adjustment_basis",
    "corporate_action_revision",
    "close_px",
)


def require(ok):
    if not ok:
        raise ValueError("invalid neural research evidence")


def probe_bytes():
    return Path(neural_probe.__file__).read_bytes()


def probe_session(program, cli, session, scratch, tier, timeout, packages, wheels):
    """Observe the worker, never the controller. Never install missing packages locally."""
    code = probe_bytes()
    require(program.probe_sha256 == digest(code))
    request = dict(nonce=secrets.token_hex(32), tier=tier)
    script = scratch / "neural_probe.py"
    source = scratch / "neural.probe.json"
    dest = scratch / "neural.host.json"
    for path, body in ((script, code), (source, encode(request))):
        with path.open("xb") as f:
            f.write(body)
    require(not dest.exists() and not dest.is_symlink())
    deadline = time.monotonic() + timeout
    cli.upload_file(session, source, "/content/neural.probe.json", deadline=deadline)
    cli.exec_script(session, script, timeout_seconds=timeout, deadline=deadline)
    cli.download_file(session, "/content/neural.host.json", dest, deadline=deadline)
    raw = read_file(dest, 16384)
    value = decode(raw)
    require(
        isinstance(value, dict)
        and value.get("request") == request
        and isinstance(value.get("host"), dict)
    )
    probe = HostProbeReport.from_dict(value["host"])
    require(
        raw == encode(dict(request=request, host=probe.to_dict()))
        and not probe.drive_mount_detected
    )
    if tier != "CPU":
        require(re.search(r"\b" + re.escape(tier) + r"\b", probe.gpu_model or ""))
    _, missing = plan_wheel_bootstrap(
        probe, required_packages=packages, wheel_manifest=wheels
    )
    require(not missing)
    return probe


def _number(text):
    require(isinstance(text, str) and re.fullmatch("[1-9][0-9]{0,3}", text))
    return int(text)


def configurations(plan):
    """Trial i differs in hidden width; never partition the chronological series."""
    s, w, m = plan.search_space, plan.windows, plan.matrix_mode
    require(
        plan.task_type == "deep_learning_factor"
        and plan.execution_venue in ("hosted_colab", "local_worker")
        and len(plan.dataset_refs) == 1
        and plan.dataset_refs[0].kind == "dataset_bars"
        and plan.universe_ref == plan.dataset_refs[0]
        and "holdout" not in plan.universe_ref.id.lower()
        and not (plan.factor_refs or plan.corr_matrix_refs or plan.model_refs)
        and plan.compute in ("cpu", "gpu_only", "prefer_gpu")
        and (plan.execution_venue == "hosted_colab" or plan.compute == "cpu")
    )
    require(
        s.architecture_id == nn.ARCHITECTURE
        and s.weights_format == "canonical_json_weights"
        and s.method == "grid"
        and 1 <= s.trials <= kernel.MAX_TRIALS
        and 1 <= m.max_parallel_shards <= min(4, s.trials)
        and s.batch_size == m.max_parallel_shards
        and m.layout == "time_major"
        and m.compute_dtype == "decimal_exact"
        and m.verification_policy.mode == "exact_decimal"
        and int(w.bar_interval_ns) == DAY
        and m.tensor_shape
        == (
            w.train.bars + w.purge_bars + w.embargo_bars + w.validation.bars,
            1,
            kernel.FEATURES,
        )
        and plan.objective.primary_metric == "validation_huber_loss"
        and plan.objective.direction == "minimize"
        and plan.objective.weights == (("validation_huber_loss", "1"),)
    )
    exact(plan.objective.min_accept_threshold)
    grid = dict(s.param_grid)
    require(
        set(grid)
        == {"instrument", "targets", "warmup", "hidden_dim", "epochs", "learning_rate"}
    )
    widths = grid.pop("hidden_dim")
    require(
        len(set(widths)) == len(widths) == s.trials
        and all(len(values) == 1 for values in grid.values())
    )
    instrument = grid["instrument"][0]
    require(isinstance(instrument, str))
    if ":" in instrument:
        # The market publisher uses the entire catalog identity. A root alone
        # cannot distinguish a listing or specify a single option contract.
        asset = Asset.parse(instrument)
        require(asset.id == instrument and asset.kind != "option")
    else:
        # Older snapshots use a literal symbol (possibly with a venue suffix).
        require(re.fullmatch(r"[A-Z0-9][A-Z0-9._-]{0,63}", instrument))
    specs = []
    for width in widths:
        config = dict(
            train_bars=w.train.bars,
            validation_bars=w.validation.bars,
            purge_bars=w.purge_bars + w.embargo_bars,
            horizon=w.label_horizon_bars,
            warmup=_number(grid["warmup"][0]),
            hidden_dim=_number(width),
            epochs=_number(grid["epochs"][0]),
            seed=s.seed,
            learning_rate=grid["learning_rate"][0],
            targets=grid["targets"][0].split(","),
        )
        nn.check_config(config)
        specs.append(config)
    return specs


@dataclass(frozen=True)
class NeuralProgram:
    purpose = PURPOSE
    plan: StudyRequestV4
    worker_sha256: str
    manifest_sha256: str
    probe_sha256: str | None = None

    def __post_init__(self):
        check_digest(self.manifest_sha256)
        require(check_digest(self.worker_sha256) == digest(worker_bytes()))
        configurations(self.plan)
        if self.plan.execution_venue == "hosted_colab":
            require(self.probe_sha256 == digest(probe_bytes()))
        else:
            require(self.probe_sha256 is None)

    @property
    def ref(self):
        return self.plan.dataset_refs[0]

    @property
    def plan_digest(self):
        return self.plan.key

    @property
    def instrument(self):
        return dict(self.plan.search_space.param_grid)["instrument"][0]

    @property
    def key(self):
        return digest(
            encode(
                [
                    "approved-neural.v1",
                    self.plan.key,
                    self.worker_sha256,
                    self.manifest_sha256,
                    *([self.probe_sha256] if self.probe_sha256 else []),
                ]
            )
        )

    def verify_manifest(self, manifest):
        env = manifest.envelope
        require(
            manifest.manifest_digest == "sha256:" + self.manifest_sha256
            and env.ref == self.ref
            and env.visibility_partition == "dev"
            and manifest.frequency == "1d"
            and env.quality_status == "verified"
            and env.review_state == "approved"
            and env.as_of_ns <= int(self.plan.as_of_ns)
            and int(self.plan.windows.validation.end_ns) <= env.as_of_ns
        )
        # The partition index uses upper-case lookup keys. Do not accept a
        # listing root in place of a full ID. bind() checks the exact row ID.
        require(
            any(
                self.instrument.upper() in part.symbols
                for part in manifest.partition_details.values()
            )
        )


@dataclass(frozen=True)
class Work:
    program: NeuralProgram
    experiment: str
    index: int
    trials: tuple[int, ...]
    data: dict
    timeline: str

    @property
    def key(self):
        return digest(
            encode(
                [
                    self.program.key,
                    self.experiment,
                    self.index,
                    self.trials,
                    self.timeline,
                    self.data["data_sha256"],
                ]
            )
        )


def bind(program, pulled, shard):
    plan = program.plan
    require(
        shard.plan_digest == plan.key
        and pulled.object_ref == program.ref
        and pulled.frequency == "1d"
        and pulled.execution_venue == plan.execution_venue
        and pulled.manifest_digest == "sha256:" + program.manifest_sha256
        and set(COLUMNS) <= set(pulled.selected_columns)
    )
    expected = tuple(
        range(
            shard.shard_index,
            plan.search_space.trials,
            plan.matrix_mode.max_parallel_shards,
        )
    )
    require(
        shard.total_shards == plan.matrix_mode.max_parallel_shards
        and shard.trial_indices == expected
    )
    rows = sorted(
        (row for row in pulled.rows if row["instrument_id"] == program.instrument),
        key=lambda row: row["exchange_ts_ns"],
    )
    require(len(rows) == plan.matrix_mode.tensor_shape[0])
    w = plan.windows
    times = []
    closes = []
    for row in rows:
        event, available, recorded = (row[key] for key in COLUMNS[1:4])
        for value in (event, available, recorded):
            check_int(value, low=1, high=int(plan.as_of_ns))
        require(
            row["gap_status"] == "bar"
            and event <= available <= recorded
            and all(
                isinstance(row[k], str) and row[k] and row[k] == rows[0][k]
                for k in COLUMNS[5:7]
            )
        )
        if times:
            # UTC event dates are distinct, including DST transitions. Exchange holidays may create gaps.
            require(times[-1][0] // DAY < event // DAY and times[-1][1] < event)
        times.append((event, available, recorded))
        closes.append(row["close_px"])
    for i, stamp in (
        (0, w.train.start_ns),
        (w.train.bars - 1, w.train.end_ns),
        (-w.validation.bars, w.validation.start_ns),
        (-1, w.validation.end_ns),
    ):
        require(times[i][0] == int(stamp))
    data = nn.prepare(closes, configurations(plan)[0])
    return Work(
        program,
        shard.experiment_id,
        shard.shard_index,
        expected,
        data,
        digest(encode(times)),
    )


@dataclass(frozen=True)
class Training:
    program: str
    experiment: str
    input_sha256: str
    attempt: str
    engine: str
    observations: int
    validation_samples: int
    data_sha256: str
    timeline_sha256: str
    manifest_sha256: str
    candidates: list[dict]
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
            self.data_sha256,
            self.timeline_sha256,
            self.manifest_sha256,
        ):
            check_digest(value)
        require(self.engine in ("remote_cpu", "remote_gpu", "local_cpu"))
        check_int(self.observations, low=8, high=kernel.MAX_BARS)
        check_int(self.validation_samples, low=4, high=kernel.MAX_BARS)
        check_int(self.elapsed_ns, low=0, high=2**63 - 1)
        check_int(self.peak_cuda_bytes, low=0, high=2**63 - 1)
        require((self.engine == "remote_gpu") == bool(self.peak_cuda_bytes))
        require(
            isinstance(self.candidates, list)
            and 1 <= len(self.candidates) <= kernel.MAX_TRIALS
        )
        for item in self.candidates:
            require(
                isinstance(item, dict)
                and set(item) == {"trial", "model_sha256", "validation_huber_loss"}
            )
            check_digest(item["model_sha256"])
            exact(item["validation_huber_loss"])
            check_int(item["trial"], low=0, high=kernel.MAX_TRIALS - 1)

    @property
    def value_digest(self):
        return digest(
            encode(
                [
                    self.program,
                    self.experiment,
                    self.input_sha256,
                    self.data_sha256,
                    self.timeline_sha256,
                    self.observations,
                    self.validation_samples,
                    self.candidates,
                ]
            )
        )


def payload(work, attempt, engine):
    configs = configurations(work.program.plan)
    return encode(
        dict(
            schema="neural-job.v1",
            input=work.key,
            attempt=check_digest(attempt),
            engine=engine,
            x=work.data["x"],
            y=work.data["y"],
            trials=[nn._spec(configs[i]) for i in work.trials],
        )
    )


def _result(engine, job, weights, peak):
    return encode(
        dict(
            schema="neural-result.v1",
            status="completed",
            job=job,
            engine=engine,
            weights=weights,
            peak_cuda_bytes=peak,
        )
    )


def _candidate(index, model):
    return dict(
        trial=index,
        model_sha256=nn.model_digest(model),
        validation_huber_loss=model["metrics"]["validation_huber_loss"],
    )


def verify_result(work, attempt, engine, raw, elapsed_ns, *, record_training=None):
    require(0 < len(raw) <= MAX_RESULT)
    artifact = decode(raw)
    require(isinstance(artifact, dict))
    peak = artifact.get("peak_cuda_bytes")
    job = digest(payload(work, attempt, engine))
    require(artifact.get("job") == job and artifact.get("engine") == engine)
    # Replay every trial on this controller. A worker never sees validation
    # samples, validation metrics, normalization constants or close prices.
    data = work.data
    configs = configurations(work.program.plan)
    histories = []
    if record_training is not None:
        # Replay using the same integer updates. No validation samples reach
        # the worker. The complete worker result must still match bytewise.
        replay = [nn.fit_history(configs[i], data) for i in work.trials]
        weights = [w for w, _ in replay]
        histories = [history for _, history in replay]
    else:
        weights = [
            kernel.fit(data["x"], data["y"], nn._spec(configs[i])) for i in work.trials
        ]
    require(raw == _result(engine, job, weights, peak))
    models = [
        nn._assemble(configs[i], data, w)
        for i, w in zip(work.trials, weights, strict=True)
    ]
    candidates = [_candidate(i, m) for i, m in zip(work.trials, models, strict=True)]
    calculation = Training(
        work.program.key,
        work.experiment,
        work.key,
        attempt,
        engine,
        len(data["x"]),
        len(data["valid_x"]),
        data["data_sha256"],
        work.timeline,
        work.program.manifest_sha256,
        candidates,
        job,
        digest(raw),
        elapsed_ns,
        peak,
    )
    if record_training is not None:
        for candidate, history in zip(candidates, histories, strict=True):
            record_training(candidate["model_sha256"], history)
    return calculation, models


def execute(work, *, cli, session, scratch, timeout, gpu, record_training=None):
    started = time.monotonic_ns()
    code = worker_bytes()
    require(digest(code) == work.program.worker_sha256)
    local = work.program.plan.execution_venue == "local_worker"
    if local:
        # Local-only permissions never reach a transport implementation.
        require(not gpu)
    attempt = digest(
        encode([work.program.plan.key, f"shard-{work.index:02d}", session])
    )
    engine = "local_cpu" if local else "remote_gpu" if gpu else "remote_cpu"
    raw_job = payload(work, attempt, engine)
    if local:
        raw = execute_local(code, raw_job, scratch, timeout)
    else:
        script = scratch / "neural_worker.py"
        source = scratch / "neural.input.json"
        dest = scratch / "neural.result.json"
        for path, body in ((script, code), (source, raw_job)):
            with path.open("xb") as f:
                f.write(body)
        require(not dest.exists() and not dest.is_symlink())
        deadline = time.monotonic() + timeout
        cli.upload_file(
            session, source, "/content/neural.input.json", deadline=deadline
        )
        cli.exec_script(session, script, timeout_seconds=timeout, deadline=deadline)
        cli.download_file(
            session, "/content/neural.result.json", dest, deadline=deadline
        )
        raw = read_file(dest, MAX_RESULT)
    return verify_result(
        work,
        attempt,
        engine,
        raw,
        time.monotonic_ns() - started,
        record_training=record_training,
    )


def model_path(scope, key):
    return f"{scope}models/{check_digest(key)}.json"


def check_models(runtime, calc):
    program = runtime.program
    require(
        isinstance(program, NeuralProgram)
        and program.key == calc.program
        and calc.manifest_sha256 == program.manifest_sha256
    )
    require(
        (calc.engine == "local_cpu") == (program.plan.execution_venue == "local_worker")
    )
    configs = configurations(program.plan)
    weights = []
    for candidate in calc.candidates:
        key = candidate["model_sha256"]
        raw = runtime.research_out.get_bytes(
            model_path(runtime.scope, key), max_bytes=65536
        )
        model = nn.validate(decode(raw), expected_sha256=key)
        i = candidate["trial"]
        require(
            i < len(configs)
            and _candidate(i, model) == candidate
            and model["data_sha256"] == calc.data_sha256
            and model["metrics"]["training_samples"] == calc.observations
            and model["metrics"]["validation_samples"] == calc.validation_samples
            and {k: model[k] for k in nn.CONFIG} == configs[i]
        )
        weights.append(model["weights"])
    require(
        digest(_result(calc.engine, calc.job_sha256, weights, calc.peak_cuda_bytes))
        == calc.output_sha256
    )


def selection(plan, rows):
    """Each candidate sees the same panel. Never count it once per trial or session."""
    first = rows[0]
    grouped = []
    for i, row in enumerate(rows):
        require(
            isinstance(row, Training)
            and all(
                getattr(row, k) == getattr(first, k)
                for k in (
                    "program",
                    "observations",
                    "validation_samples",
                    "timeline_sha256",
                    "manifest_sha256",
                    "data_sha256",
                )
            )
        )
        require(
            [v["trial"] for v in row.candidates]
            == list(range(i, plan.search_space.trials, len(rows)))
        )
        grouped.extend(row.candidates)
    require(
        len(grouped) == plan.search_space.trials
        and len(rows) == plan.matrix_mode.max_parallel_shards
    )
    best = min(
        grouped, key=lambda item: (exact(item["validation_huber_loss"]), item["trial"])
    )
    return dict(
        **best,
        validation_samples=first.validation_samples,
        manifest_sha256=first.manifest_sha256,
        data_sha256=first.data_sha256,
        timeline_sha256=first.timeline_sha256,
        meets_threshold=exact(best["validation_huber_loss"])
        <= exact(plan.objective.min_accept_threshold),
        candidates=sorted(grouped, key=lambda item: item["trial"]),
    )


def read_model(runtime, plan, outcome):
    """Re-read the full evidence chain. The caller separately authorizes any import."""
    require(
        outcome.plan_digest == plan.key
        and outcome.status
        == ("simulation_complete" if runtime.simulation else "computation_verified")
        and outcome.route == ("simulation" if runtime.simulation else "hosted_colab")
        and outcome.total_shards
        == outcome.completed_shards
        == len(outcome.shard_receipts)
    )
    training = checked_selection(
        runtime, plan, outcome.result_manifest, outcome.shard_receipts
    )
    return read_candidate(runtime, training["model_sha256"])


def checked_selection(runtime, plan, report, receipts):
    """Verify the complete comparison, including the non-selected trials."""
    require(
        isinstance(runtime.program, NeuralProgram)
        and runtime.program.plan == plan
        and not runtime.validation_only
        and report
        and report.purpose == PURPOSE
        and report.program == runtime.program.key
        and report.plan_digest == plan.key
        and report.training
        and report.completed_shards
        == len(report.outputs)
        == len(report.engines)
        == len(receipts)
    )
    report.validate_against(plan)
    raw = runtime.research_out.get_bytes(
        f"{runtime.scope}reports/{plan.key}.json", max_bytes=MAX_RESULT
    )
    require(raw == encode({**report.to_dict(), "simulated": runtime.simulation}))
    rows = []
    for i in range(report.completed_shards):
        row = receipts[f"shard-{i:02d}"]
        require(
            row.plan_digest == plan.key
            and row.shard_id == f"shard-{i:02d}"
            and row.total_shards == report.completed_shards
            and row.shard_index == i
            and row.purpose == PURPOSE
            and row.output_digest == report.outputs[i]
            and row.computation.engine == report.engines[i]
            and runtime.research_out.get_bytes(
                runtime.scope + row.storage_relpath(), max_bytes=65536
            )
            == row.to_bytes()
        )
        runtime._check_computation(row)
        rows.append(row.computation)
    require(
        report.training == selection(plan, rows)
        and report.observations == rows[0].observations
    )
    return report.training


def read_candidate(runtime, key):
    data = runtime.research_out.get_bytes(
        model_path(runtime.scope, key), max_bytes=65536
    )
    return nn.validate(decode(data), expected_sha256=key)
