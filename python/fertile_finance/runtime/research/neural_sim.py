"""Offline rehearsal of the managed path. Local-only plan, grant, snapshot and CPU."""

import argparse
from contextlib import closing
from pathlib import Path
import platform
import shutil
import sqlite3
import threading
import time
from typing import Any

from ...core import study_v4 as v4
from ...core.research_plan import check_digest, decode, digest, encode
from ...data_layer.research_drive_snapshot import (
    LocalDirectoryTransport,
    _resolve_pinned_manifest,
    pull_research_partitions,
)
from ...domain.hosted_neural import TARGETS
from .colab_bootstrap import HostProbeReport, LockedWheelManifest
from .colab_dispatcher import (
    ParallelColabDispatcher,
    ShardLeaseArbitrator,
    deduplicate_and_merge_shard_receipts,
    split_v4_plan_into_shards,
)
from .colab_reaper import (
    ColabServerSession,
    ColabUsageReport,
    ColabSessionLedger,
    _check_safe_sqlite_files,
)
from .neural_shard import (
    DAY,
    NeuralProgram,
    checked_selection,
    configurations,
    model_path,
    read_candidate,
    read_model,
    require,
    worker_bytes,
)
from .storage import Local, read_file

IDENTITY = "local-neural-simulation"


def make_plan(
    manifest,
    *,
    instrument,
    timestamps,
    train_bars,
    validation_bars,
    purge_bars,
    research_id,
    request_id,
    expires_at,
    horizon=5,
    warmup=16,
    hidden_dims=(8,),
    epochs=20,
    seed=42,
    learning_rate="0.05",
    targets=TARGETS,
    parallel=1,
    min_accept_threshold="0.0001",
):
    """Construct a CPU-only v4 rehearsal. This neither approves nor dispatches it."""
    n = train_bars + validation_bars + purge_bars
    require(len(timestamps) == n and all(type(t) is int for t in timestamps))
    require(all(a // DAY < b // DAY for a, b in zip(timestamps, timestamps[1:])))
    require(
        isinstance(hidden_dims, (list, tuple)) and isinstance(targets, (list, tuple))
    )
    require(all(type(x) is int for x in (*hidden_dims, warmup, epochs)))
    env = manifest.envelope
    block = (min(n, 128), 1)
    plan = v4.StudyRequestV4(
        schema="research.v4",
        task_type="deep_learning_factor",
        request_id=request_id,
        research_id=research_id,
        version=1,
        as_of_ns=str(env.as_of_ns),
        execution_venue="local_worker",
        universe_ref=env.ref,
        dataset_refs=(env.ref,),
        factor_refs=(),
        corr_matrix_refs=(),
        model_refs=(),
        windows=v4.StudyWindowsV4(
            v4.WindowSpanV4(
                str(timestamps[0]), str(timestamps[train_bars - 1]), train_bars
            ),
            v4.WindowSpanV4(
                str(timestamps[-validation_bars]), str(timestamps[-1]), validation_bars
            ),
            str(DAY),
            horizon,
            purge_bars,
            0,
        ),
        cost_model=v4.CostModelV4("0", "0", "0", "0"),
        search_space=v4.SearchSpaceV4(
            "grid",
            seed,
            len(hidden_dims),
            parallel,
            (
                ("instrument", (instrument,)),
                ("targets", (",".join(targets),)),
                ("warmup", (str(warmup),)),
                ("hidden_dim", tuple(map(str, hidden_dims))),
                ("epochs", (str(epochs),)),
                ("learning_rate", (learning_rate,)),
            ),
            "mlp_tabular_v1",
            "canonical_json_weights",
        ),
        constraints=v4.ConstraintsV4(True, "1", "1", "0", "1", "1"),
        objective=v4.ObjectiveV4(
            "validation_huber_loss",
            "minimize",
            min_accept_threshold,
            (("validation_huber_loss", "1"),),
        ),
        budget=v4.BudgetV4(600, "1", 1, 0, expires_at),
        matrix_mode=v4.MatrixModeV4(
            "time_major",
            (n, 1, 5),
            block,
            parallel,
            "decimal_exact",
            v4.VerificationPolicyV4("exact_decimal", "0", "0", "1", seed),
        ),
        compute="cpu",
        cpu_fallback=False,
        gpu_policy=v4.GpuPolicyV4(0, (), False, block),
    )
    # Apply the same reference rules as v4 submission before exposing a digest.
    # In particular, a manifest may store a numeric version as a string.
    plan = v4.StudyRequestV4.from_dict(plan.to_canonical_dict())
    configurations(plan)
    return plan


def _program(root, plan):
    require(
        plan.execution_venue == "local_worker"
        and plan.compute == "cpu"
        and plan.expires_at > int(time.time())
    )
    configurations(plan)
    manifest = _resolve_pinned_manifest(
        LocalDirectoryTransport(root / "dev", create=False), plan.dataset_refs[0]
    )
    program = NeuralProgram(
        plan, digest(worker_bytes()), manifest.manifest_digest.removeprefix("sha256:")
    )
    program.verify_manifest(manifest)
    env = manifest.envelope
    require(
        env.license.derive_allowed
        and env.license.is_active(int(plan.as_of_ns))
        and env.license.is_active(time.time_ns())
        and int(plan.as_of_ns) <= time.time_ns()
    )
    return program


def _approval(program):
    return encode(
        dict(
            schema="approved-neural-local-simulation.v1",
            plan=program.plan.key,
            worker_sha256=program.worker_sha256,
            manifest_sha256=program.manifest_sha256,
            input=program.ref.canonical_uri,
            program=program.key,
            simulated=True,
        )
    )


def _check_approval(root, program):
    approval = Local(root / "approvals", create=False)
    raw = read_file(approval.root / (program.plan.key + ".json"), 4096, private=True)
    require(raw == _approval(program))


def approve(root, plan, *, confirm_local_simulation):
    """Explicit local operator action, never honored as a remote program or grant."""
    require(confirm_local_simulation is True)
    # Do not issue an approval for bytes that the controller cannot read back.
    v4.StudyRequestV4.load(plan.canonical_bytes(), plan.key)
    with Local(root, create=False).locked():
        program = _program(root, plan)
        Local(root / "in")
        Local(root / "in" / "plans").put(plan.key + ".json", plan.canonical_bytes())
        Local(root / "approvals").put(plan.key + ".json", _approval(program))


class _LocalSessions:
    """In-memory lifecycle only. The pinned child runs locally with no CLI transport."""

    def __init__(self, check):
        self.check = check
        self.active = {}
        self.lock = threading.Lock()

    def verify_version_and_account(self, expected_account_digest, **kwargs):
        require(expected_account_digest == digest(IDENTITY.encode()))

    def checked_sessions(self, **kwargs):
        with self.lock:
            return dict(self.active), ColabUsageReport(len(self.active))

    def list_sessions(self, **kwargs):
        return self.checked_sessions()[0]

    def usage(self, **kwargs):
        return self.checked_sessions()[1]

    def confirm_neural_output(self):
        self.check()

    def create_session(self, session_name, *, device, **kwargs):
        self.check()
        with self.lock:
            require(device == "CPU" and session_name not in self.active)
            item = ColabServerSession(session_name, session_name, "CPU")
            self.active[session_name] = item
            return item

    def stop_session(self, target_name_or_endpoint, **kwargs):
        with self.lock:
            del self.active[target_name_or_endpoint]

    def upload_file(self, *args, **kwargs):
        raise PermissionError("local simulation forbids uploads")

    def exec_script(self, *args, **kwargs):
        raise PermissionError("local simulation forbids remote execution")

    def download_file(self, *args, **kwargs):
        raise PermissionError("local simulation forbids downloads")


class _LocalDispatcher(ParallelColabDispatcher):
    """No injectable endpoints or credentials. Uses the production shard and evidence workflow."""

    def __init__(self, root, program):
        self.root = root
        self.local_program = program
        disk = shutil.disk_usage(root)
        probe = HostProbeReport(
            python_version=platform.python_version(),
            cuda_driver_version=None,
            cuda_runtime_version=None,
            gpu_model=None,
            compute_capability=None,
            total_vram_mb=0,
            free_vram_mb=0,
            total_disk_mb=disk.total // 2**20,
            free_disk_mb=disk.free // 2**20,
            preinstalled_packages={},
            drive_mount_detected=False,
        )
        super().__init__(
            state_root=Local(root / "state").root,
            research_in=LocalDirectoryTransport(root / "in", create=False),
            research_out=LocalDirectoryTransport(
                Local(root / "out").root, create=False
            ),
            dev_data_transport=LocalDirectoryTransport(root / "dev", create=False),
            dev_root_folder_id=IDENTITY,
            colab_cli=_LocalSessions(self.check),
            colab_account_email=IDENTITY,
            dispatcher_id=IDENTITY,
            wheel_manifest=LockedWheelManifest(IDENTITY, ()),
            required_packages=(),
            simulated_host_probe=probe,
            program=program,
            injected_env={},
        )

    def check(self):
        program = self.local_program
        require(
            self.simulation
            and self.program == program
            and type(self.colab_cli) is _LocalSessions
        )
        require(
            program.plan.expires_at > int(time.time())
            and program.plan.execution_venue == "local_worker"
        )
        _check_approval(self.root, program)

    @staticmethod
    def _hosted_request(raw_or_compiled, now):
        require(
            isinstance(raw_or_compiled, v4.StudyRequestV4)
            and raw_or_compiled.execution_venue == "local_worker"
            and raw_or_compiled.compute == "cpu"
            and raw_or_compiled.expires_at > now
        )
        return raw_or_compiled

    def _check_licenses_and_route(self, request, envelopes, *, now_ts):
        self.check()
        require(
            self.local_program.plan == request
            and self.local_program == _program(self.root, request)
        )
        return True, None

    def _authorize_plan(self, request, envelopes, *, now_ts):
        self.check()
        require(request == self.local_program.plan)
        return True, None, ()

    def _pull_input(self, context, ref, **kwargs):
        self.check()
        context.validate_active(now_ts=kwargs.pop("now_ts"))
        require(
            ref == self.local_program.ref
            and ref in context.allowed_object_refs
            and type(self.dev_data_transport) is LocalDirectoryTransport
        )
        return pull_research_partitions(
            self.dev_data_transport, ref, execution_venue="local_worker", **kwargs
        )


def _read_plan(root, plan_sha256):
    name = check_digest(plan_sha256) + ".json"
    Local(root / "in", create=False)
    source = Local(root / "in" / "plans", create=False)
    body = read_file(source.root / name, 65536, private=True)
    plan = v4.StudyRequestV4.from_dict(decode(body))
    require(body == plan.canonical_bytes() and plan.key == plan_sha256)
    return plan


class _Readback:
    """The proof reader has neither a writable ledger nor a session transport."""

    simulation = True
    validation_only = False
    account_digest = digest(IDENTITY.encode())

    def __init__(self, root, program, db):
        self.state = Local(root / "state", create=False)
        self.program = program
        self.db = db
        self.scope = f"simulation/computations/{program.key}/"
        self.research_out = LocalDirectoryTransport(
            Local(root / "out", create=False).root, create=False
        )
        self.arbitrator = ShardLeaseArbitrator(self.research_out, scope=self.scope)

    def _check_computation(self, receipt):
        row = self.db.execute(
            "SELECT * FROM colab_sessions WHERE session_name=?", (receipt.session_name,)
        ).fetchone()
        require(row is not None)
        name, proof = ParallelColabDispatcher._release_proof(
            self, receipt, ColabSessionLedger._row_to_record(row)
        )
        require(self.state.get(name, 4096) == proof)


def _verified_candidates(runtime, plan, model_sha256):
    receipts = runtime.arbitrator.list_committed_shard_receipts(plan.key)
    winners, _, report = deduplicate_and_merge_shard_receipts(
        plan, split_v4_plan_into_shards(plan), receipts
    )
    training = checked_selection(runtime, plan, report, winners)
    require(training["model_sha256"] == model_sha256)
    return training["candidates"]


def verify_receipt(root, plan, *, program_sha256, model_sha256):
    """Under the existing root lock, check a settled local controller snapshot."""
    program = _program(root, plan)
    require(program.key == program_sha256 and _read_plan(root, plan.key) == plan)
    _check_approval(root, program)
    path = Local(root / "state", create=False).root / "colab_sessions.sqlite"
    _check_safe_sqlite_files(path)
    # Immutable SQLite creates no WAL or shared-memory files. Never ignore a
    # pending write or perform crash recovery as part of a status query.
    if any(
        path.with_name(path.name + tail).exists()
        for tail in ("-wal", "-journal", "-shm")
    ):
        raise BlockingIOError("session ledger has outstanding changes")
    with closing(
        sqlite3.connect(path.as_uri() + "?mode=ro&immutable=1", uri=True)
    ) as db:
        db.execute("PRAGMA trusted_schema=OFF")
        _verified_candidates(_Readback(root, program, db), plan, model_sha256)


def review_candidates(root, plan, manifest, *, program_sha256, model_sha256):
    """Recover a completed local comparison. Never approve, dispatch or retry."""
    require(plan.execution_venue == "local_worker" and plan.compute == "cpu")
    program = NeuralProgram(
        plan, digest(worker_bytes()), manifest.manifest_digest.removeprefix("sha256:")
    )
    require(program.key == program_sha256)
    program.verify_manifest(manifest)
    with Local(root, create=False).locked():
        require(_read_plan(root, plan.key) == plan)
        _check_approval(root, program)
        require((root / "state" / "colab_sessions.sqlite").is_file())
        Local(root / "out", create=False)
        runtime = _LocalDispatcher(root, program)
        try:
            return [
                read_candidate(runtime, item["model_sha256"])
                for item in _verified_candidates(runtime, plan, model_sha256)
            ]
        finally:
            runtime.session_ledger.close()


def run(root: Path, plan_sha256: str) -> dict[str, Any]:
    """Execute or verify and reuse completed shards. Never contact a remote service."""
    with Local(root, create=False).locked():
        plan = _read_plan(root, plan_sha256)
        program = _program(root, plan)
        runtime = _LocalDispatcher(root, program)
        try:
            runtime.check()
            outcome = runtime.dispatch_plan(plan)
            require(not runtime.colab_cli.list_sessions())
            runtime.check()
            model = read_model(runtime, plan, outcome)
            report = outcome.result_manifest
            if report is None or not report.training:
                raise ValueError("no verified model")
            key = report.training["model_sha256"]
            return dict(
                simulated=True,
                status=outcome.status,
                plan=plan.key,
                program=program.key,
                model_sha256=key,
                metrics=model["metrics"],
                meets_threshold=report.training["meets_threshold"],
                sessions_started=outcome.colab_sessions_allocated,
                model_path="out/" + model_path(runtime.scope, key),
                report_path=f"out/{runtime.scope}reports/{plan.key}.json",
            )
        finally:
            runtime.session_ledger.close()


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True)
    parser.add_argument("--plan", required=True)
    args = parser.parse_args()
    print(encode(run(args.root, args.plan)).decode("ascii"))


if __name__ == "__main__":
    main()
