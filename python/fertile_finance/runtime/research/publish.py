"""Publish validated as-of partitions. Authority stays on the trusted hosts."""

from dataclasses import asdict, dataclass
from importlib import import_module
import json
from pathlib import Path
import time

from ...core.research_plan import (
    MAX_MARKS,
    MAX_PART,
    MAX_RECORD,
    TEMPLATE,
    Plan,
    check_digest,
    digest,
    encode,
    verify,
)
from .package import worker_package
from .storage import Drive, Folder, external, read_file


def _unique(pairs):
    mapping = dict(pairs)
    if len(mapping) != len(pairs):
        raise ValueError("Duplicate approval field")
    return mapping


def _approval(path: Path | None, expires_at: int) -> dict:
    if type(expires_at) is not int or time.time() >= expires_at:
        raise PermissionError("Expired research grant or plan")
    if path is None:
        raise PermissionError("Real snapshots need an independent local approval")
    grant = json.loads(
        read_file(external(path), MAX_RECORD, private=True), object_pairs_hook=_unique
    )
    if (
        not isinstance(grant, dict)
        or not isinstance(grant.get("evidence"), str)
        or not grant["evidence"].strip()
        or grant.get("record_local") is not True
        or grant.get("derive_non_display") is not True
        or grant.get("redistribute") is not False
        or grant.get("prices_comparable") is not True
        or grant.get("retain_research_outputs") is not True
        or type(grant.get("expires_at")) is not int
        or grant["expires_at"] < expires_at
    ):
        raise PermissionError("Insufficient local research approval")
    return grant


def destination(folder: Folder) -> str:
    return folder.folder_id if isinstance(folder, Drive) else "local"


def synthetic(seed: int) -> list:
    """Generate daily rows only on a host using the daily package."""
    from ...data_layer.research_snapshot import synthetic as generate

    return generate(seed)


def authorize(
    plan: Plan,
    grant_path: Path | None,
    *,
    inputs: Folder | None = None,
    outputs: Folder | None = None,
    account: str | None = None,
    controller: str | None = None,
    final_evaluation=False,
):
    plan.require_time()
    if plan.source == "synthetic":
        # Labels are not evidence. Recreate the exact two permitted payloads.
        rows = synthetic(plan.seed)
        boundary = [row[0][:10] for row in rows].index(plan.validation_end) + 1
        verify(encode(rows), plan.source_sha256)
        verify(encode(rows[:boundary]), plan.study)
        verify(encode(rows[boundary:]), plan.holdout)
        return
    grant = _approval(grant_path, plan.expires_at)
    if (
        grant.get("source_sha256") != plan.source_sha256
        or grant.get("plan") != plan.key
        or grant.get("price_basis") != plan.price_basis
        or (inputs is not None and grant.get("drive_input") != destination(inputs))
        or (outputs is not None and grant.get("drive_output") != destination(outputs))
        or (
            outputs is not None
            and (not controller or grant.get("controller") != controller)
        )
        or (
            account is not None
            and (
                grant.get("hosted_colab") is not True
                or grant.get("colab_account_sha256") != digest(account.lower().encode())
            )
        )
        or (plan.device != "CPU" and grant.get("gpu") is not True)
        or (final_evaluation and grant.get("final_evaluation") is not True)
    ):
        raise PermissionError("Scope, destination or frozen plan not approved")


@dataclass(frozen=True)
class Study:
    plan: Plan
    runner: bytes
    study: bytes
    holdout: bytes

    def __post_init__(self):
        from ...data_layer.research_snapshot import panel

        verify(self.runner, self.plan.runner)
        panel(self.plan, self.study, self.holdout)

    def publish(self, folder: Folder):
        for key, data in (
            (self.plan.study, self.study),
            (self.plan.holdout, self.holdout),
        ):
            self.plan.require_time()
            folder.put(f"part-{key}.bin", data)
        self.plan.require_time()
        folder.put(f"plan-{self.plan.key}.json", encode(asdict(self.plan)))

    @classmethod
    def fetch(cls, inputs: Folder, plan: Plan) -> "Study":
        runner = verify(worker_package(), plan.runner)
        plan.require_time()
        study = inputs.require(f"part-{plan.study}.bin", MAX_PART)
        plan.require_time()
        holdout = inputs.require(f"part-{plan.holdout}.bin", MAX_PART)
        return cls(plan, runner, study, holdout)


def load_plan(folder: Folder, key: str) -> Plan:
    return Plan.load(folder.require(f"plan-{check_digest(key)}.json"), key)


def parquet_panel(data: bytes) -> list:
    """Decode the approved daily input on the publisher, before creating the worker."""
    # research_snapshot.py is part of the byte-pinned daily worker. Its legacy
    # reader cannot manage the lifetime of background reads on newer PyArrow.
    pa = import_module("pyarrow")
    pq = import_module("pyarrow.parquet")
    stamp = pa.timestamp("us", tz="UTC")
    fields = {
        "decision_ts": stamp,
        "asset_id": pa.string(),
        "close": pa.decimal128(34, 16),
        "observation_ts": stamp,
        "first_available_ts": stamp,
        "is_member": pa.bool_(),
        "membership_effective_ts": stamp,
        "membership_available_ts": stamp,
    }
    with (
        pa.BufferReader(data) as reader,
        pq.ParquetFile(reader, pre_buffer=False) as parquet,
    ):
        schema = parquet.schema_arrow
        if (
            parquet.metadata.num_rows > MAX_MARKS
            or schema.names != list(fields)
            or any(schema.field(k).type != v for k, v in fields.items())
        ):
            raise ValueError("Unsupported Parquet schema or row count")
        rows = {}
        for batch in parquet.iter_batches(batch_size=1024, use_threads=False):
            for row in batch.to_pylist():
                if None in row.values():
                    raise ValueError("Null cells are not supported")
                decision = row["decision_ts"].isoformat()
                rows.setdefault(decision, []).append(
                    [
                        row["asset_id"],
                        format(row["close"], "f"),
                        row["observation_ts"].isoformat(),
                        row["first_available_ts"].isoformat(),
                        row["is_member"],
                        row["membership_effective_ts"].isoformat(),
                        row["membership_available_ts"].isoformat(),
                    ]
                )
    return [[stamp, sorted(marks)] for stamp, marks in sorted(rows.items())]


def prepare(
    *,
    parquet: Path | None = None,
    grant: Path | None = None,
    price_basis: str = "synthetic",
    train: int = 60,
    validation: int = 30,
    seed: int = 42,
    lookbacks: tuple[int, ...] = (2, 5, 10),
    cost_bps: str = "5",
    device: str = "CPU",
    torch_version: str | None = None,
    retries: int = 2,
    attempt_seconds: int = 600,
    expires_at: int,
) -> Study:
    from ...data_layer.research_snapshot import parts

    if parquet is None:
        rows = synthetic(seed)
        source_hash = digest(encode(rows))
    else:
        grant_data = _approval(grant, expires_at)
        if grant_data.get("price_basis") != price_basis:
            raise PermissionError("Price basis is not approved")
        source_hash = check_digest(grant_data["source_sha256"])
        rows = parquet_panel(
            verify(read_file(external(parquet), MAX_PART), source_hash)
        )
        verify(encode([row[0] for row in rows]), grant_data["calendar_sha256"])
    study, holdout = parts(rows, train, validation)
    runner = worker_package()
    plan = Plan(
        TEMPLATE,
        digest(runner),
        "synthetic" if parquet is None else "parquet",
        source_hash,
        price_basis,
        digest(study),
        digest(holdout),
        seed,
        rows[train - 1][0][:10],
        rows[train + validation - 1][0][:10],
        rows[-1][0][:10],
        lookbacks,
        cost_bps,
        device,
        torch_version,
        len(lookbacks) + 1 + retries,
        attempt_seconds,
        expires_at,
    )
    plan.require_time()
    return Study(plan, runner, study, holdout)
