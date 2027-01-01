"""One-way, allowlisted projection of local execution evidence. No Drive client."""

import argparse
from collections import defaultdict
from contextlib import closing
from datetime import UTC, datetime, timedelta
from hashlib import sha256
from itertools import groupby
import json
from pathlib import Path
import re
from shutil import copyfileobj
import sqlite3
import sys
from tempfile import SpooledTemporaryFile, TemporaryDirectory
import time

from ...core.research_plan import (
    check_digest,
    check_int,
    decode,
    digest,
    encode,
    exact,
    verify,
)
from .events import Event, NEXT
from .ledger import _check_files, charges_snapshot
from .storage import Local, read_file


KINDS = ("research", "synthetic", "debug", "acceptance")
STAGES = (
    "queue",
    "data_check",
    "local_prepare",
    "backfill",
    "drive_sync",
    "cloud_verify",
    "claim",
    "node_start",
    "compute",
    "result",
    "return",
    "release",
)
REASONS = {
    "tier_stockout",
    "runtime_oom",
    "runtime_preempted",
    "bootstrap_init_failed",
    "abnormal_exit",
    "policy_revoked_mid_run",
    "normal_completion",
    "permission",
    "timeout",
    "engine_changed",
    "yielded",
    "io",
    "failed",
    "review",
    "concurrent",
    "cancelled",
    "expired",
    "invalid",
    "partial_symbols",
    "conflict",
    "input",
    "offline",
    "resources",
    "unreported",
    "verifying_release",
    "oversized",
    "unconfigured",
    "outside_lifecycle",
    "unlisted",
    "not_entitled",
    "contract",
    "retry_exhausted",
    "unavailable",
    "unsupported",
    "missing",
    "restricted",
    "denied",
    "quota",
}
NODE_STATUS = {
    "claimed": "running",
    "renewed": "running",
    "checkpoint": "pending",
    "completed": "pending",
    "pending_acceptance": "pending",
    "accepted": "succeeded",
    "expired": "timed_out",
    "yielded": "terminated",
    "failed": "failed",
}
DRIVE_STATUS = {
    "DISCOVERED": "pending",
    "CHECKING_DATA": "pending",
    "PULLING_IBKR": "pending",
    "PULLING_BOTH": "pending",
    "PULLING_THETADATA": "pending",
    "PULLING_DATABENTO": "pending",
    "SYNCING_CLOUD": "pending",
    "READY_FOR_COLAB": "pending",
    "RUNNING_COLAB": "running",
    "COMPLETED": "succeeded",
    "CANCELLED": "cancelled",
    "FAILED": "failed",
    "CONFLICT": "blocked",
    "BLOCKED": "blocked",
}
EPOCH = datetime(1970, 1, 1, tzinfo=UTC)


def number(n):
    if n is not None:
        check_int(n, low=0, high=2**63 - 1)
    return n


def utc(ms):
    if ms is None:
        return None
    return (
        (EPOCH + timedelta(milliseconds=number(ms)))
        .isoformat(timespec="milliseconds")
        .replace("+00:00", "Z")
    )


def instant(text: str) -> int:
    stamp = datetime.fromisoformat(text)
    if stamp.utcoffset() != timedelta(0) or stamp.microsecond % 1000:
        raise ValueError("UTC timestamps with at most millisecond precision required")
    return number((stamp - EPOCH) // timedelta(milliseconds=1))


def base(task, manifest, attempt, kind, status, node, reason, updated) -> dict:
    return dict(
        schema="research-execution.v1",
        task_id=check_digest(task),
        manifest_sha256=check_digest(manifest),
        attempt_id=check_digest(attempt),
        kind=kind,
        status=status,
        node=node,
        updated_at=utc(updated),
        reason=None
        if reason in (None, "none")
        else reason
        if reason in REASONS
        else "other",
        submitted_at=None,
        discovered_at=None,
        started_at=None,
        finished_at=None,
        duration_ms=None,
        duration_basis=None,
        stages_ms=dict.fromkeys(STAGES),
        estimates={},
        retry_count=None,
        previous_attempt_id=None,
        cpu_ms=None,
        gpu_ms=None,
        busy_ms=None,
        capacity_ms=None,
        colab_cu=None,
        cost_usd=None,
        uploaded_bytes=None,
        downloaded_bytes=None,
        reused_bytes=None,
        result_reused=None,
        release_confirmed=None,
        node_id=None,
        cpu_type=None,
        gpu_type=None,
        environment=None,
        compute_type=None,
        input_sha256=None,
        program_sha256=None,
        output_sha256=None,
        missing_count=None,
        excluded_count=None,
        delivery_confirmed=None,
    )


def node_measurement(local, first):
    raw = local.get(f"execution-{first.attempt}.json", 4096)
    if raw is None:
        return {}
    m = decode(raw)
    if (
        m["schema"] != "node-measurement.v1"
        or m["claim"] != first.key
        or type(m["synthetic"]) is not bool
        or (m["released"] is not None and type(m["released"]) is not bool)
        or not re.fullmatch(r"[0-9]{1,2}\.[0-9]{1,2}\.[0-9]{1,3}", m["python"])
        or number(m["ended_ms"]) < number(m["started_ms"])
    ):
        raise ValueError("invalid supplemental measurement")
    return m


def node_records(local, db, kind, since, until):
    # Request batches have a bounded number of attempts. Read event payloads
    # only for relevant requests, never load the result body or holdout bytes.
    db.row_factory = sqlite3.Row
    charges = db.execute(
        """SELECT c.*,s.first_seen FROM charges c LEFT JOIN seen s USING(digest)
        WHERE c.digest IN (
            SELECT digest FROM charges WHERE started < ?
            AND (started >= ? OR state NOT IN ('accepted','expired','failed','yielded'))
        ) ORDER BY c.digest,c.started,c.rowid""",
        ((until + 999) // 1000, since // 1000 - 86400),
    )
    for key, group in groupby(charges, lambda c: c["digest"]):
        check_digest(key)
        events = defaultdict(list)
        for raw, name, sha, sent, failures in db.execute(
            """SELECT payload,name,hash,sent,failures FROM outbox
            WHERE digest=? AND name GLOB 'v2-event-*' ORDER BY id""",
            (key,),
        ):
            e = Event.load(decode(verify(raw, sha)))
            chain = events[e.attempt]
            if (
                name != f"v2-event-{key}-{e.key}.json"
                or e.sequence != len(chain)
                or chain
                and (
                    e.previous != chain[-1][0].key
                    or e.kind not in NEXT.get(chain[-1][0].kind, ())
                    or e.job != chain[0][0].job
                    or e.device != chain[0][0].device
                    or e.session != chain[0][0].session
                )
            ):
                raise ValueError("event chain mismatch")
            chain.append((e, sent, number(failures)))
        previous = {}
        for charge in group:
            chain = events.pop(charge["attempt"])
            first = chain[0][0]
            last, sent, _ = chain[-1]
            state = charge["state"]
            if (
                first.job.experiment != charge["experiment"]
                or first.at != charge["started"]
                or first.device != charge["device"]
                or (
                    state != last.kind
                    and not (
                        last.kind == "accepted"
                        and state in ("pending_acceptance", "expired")
                    )
                )
                or (state == "accepted" and sent != 1)
            ):
                raise ValueError("charge mismatch")
            attempt = digest(first.attempt.encode())
            batch = first.job.batch
            retries, prior = previous.get(batch, (0, None))
            previous[batch] = (retries + 1, attempt)
            measurement = node_measurement(local, first)
            reason = measurement.get("reason")
            status = NODE_STATUS[state]
            if reason == "review":
                status = "blocked"
            elif reason == "concurrent" and state == "yielded":
                status = "duplicate"
            elif reason == "permission" and status == "running":
                status = "blocked"
            elif status == "running" and int(time.time()) >= last.at + last.lease + 30:
                # The local record cannot prove the terminal outcome after a crash.
                status, reason = "pending", "expired"
            if measurement.get("synthetic") and kind == "research":
                raise ValueError("synthetic execution in production selection")
            end = measurement.get("ended_ms", last.at * 1000)
            # A ledger event identifies a whole second. Export it only once
            # that second is fully covered by the exclusive cutoff. Preserve
            # the recorded finish time and never infer subsecond duration.
            updated = end if measurement else end + 999
            start = measurement.get("started_ms", first.at * 1000)
            row = base(
                batch,
                first.job.release,
                attempt,
                kind,
                status,
                "research_node",
                reason,
                updated,
            )
            seen = charge["first_seen"]
            row.update(
                discovered_at=utc(number(seen) * 1000 if seen is not None else None),
                started_at=utc(start),
                retry_count=retries,
                previous_attempt_id=prior,
                cpu_ms=number(charge["cpu_ms"]),
                gpu_ms=number(charge["gpu_wall_ms"]),
                result_reused=last.cached if last.result else None,
                output_sha256=last.result or None,
                compute_type=first.job.phase,
                node_id=digest(first.session.encode()),
                device=first.device,
                delivery_confirmed=sent == 1,
                sync_failures=sum(t[2] for t in chain),
                measurement_available=bool(measurement),
            )
            if status not in ("pending", "running"):
                row["finished_at"] = utc(end)
                if measurement:
                    row.update(duration_ms=end - start, duration_basis="attempt")
                elif charge["elapsed_ms"] is not None:
                    row.update(
                        duration_ms=number(charge["elapsed_ms"]),
                        duration_basis="worker",
                    )
            if measurement:
                m = measurement
                row.update(
                    input_sha256=check_digest(m["input"]),
                    program_sha256=check_digest(m["engine"]),
                    environment="python-" + m["python"],
                    release_confirmed=m["released"],
                    cpu_type=m["arch"]
                    if m["arch"] in ("x86_64", "arm64", "aarch64", "AMD64")
                    else None,
                )
                if m["transfer"] is not None:
                    downloaded, reused = m["transfer"]
                    row.update(
                        downloaded_bytes=number(downloaded), reused_bytes=number(reused)
                    )
                for stage in STAGES:
                    row["stages_ms"][stage] = number(m["stages"].get(stage))
            if seen is not None and seen * 1000 <= start and not retries:
                row["estimates"]["request_wait_ms"] = start - seen * 1000
            yield row
        if events:
            raise ValueError("orphaned events")


def drive_records(db, kind, since, until):
    """Read the v1 controller projection in a single committed SQLite snapshot."""
    db.row_factory = sqlite3.Row
    db.executescript("PRAGMA trusted_schema=OFF; PRAGMA query_only=ON; BEGIN;")
    for item in db.execute(
        """SELECT s.*,t.created_ms,t.manifest,r.body,r.sent,a.started
        FROM task_status s LEFT JOIN tasks t USING(manifest_sha256)
        LEFT JOIN receipts r ON r.task=s.manifest_sha256
        LEFT JOIN active_session a ON a.task=s.manifest_sha256
        WHERE s.updated>=? AND s.updated<? ORDER BY s.updated,s.manifest_sha256""",
        ((since + 999) // 1000, (until + 999) // 1000),
    ):
        sha = check_digest(item["manifest_sha256"])
        state, reason = item["state"], item["reason"]
        summary = decode(item["summary"].encode())
        task = summary["task_id"]
        if (
            summary["schema"] != "colab-task.v1"
            or summary["manifest_sha256"] != sha
            or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9_-]{0,63}", task)
        ):
            raise ValueError("invalid task summary")
        status = DRIVE_STATUS[state]
        terminal = status not in ("pending", "running")
        attempts = number(item["attempts"])
        if (
            attempts not in (0, 1)
            or (item["started"] is not None) != (state == "RUNNING_COLAB")
            or (state in ("RUNNING_COLAB", "COMPLETED") and not attempts)
            or (item["body"] is not None) != terminal
        ):
            raise ValueError("invalid controller state")
        created = number(item["created_ms"])
        updated = number(item["updated"]) * 1000
        if status == "succeeded" and item["excluded"]:
            status = "partial"
        elif state in ("FAILED", "BLOCKED") and reason in ("timeout", "expired"):
            status = "timed_out"
        row = base(
            digest(task.encode()),
            sha,
            digest(encode(["colab-task.v1", sha])),
            kind,
            status,
            "colab" if attempts else "unassigned",
            reason,
            updated,
        )
        row.update(
            discovered_at=utc(created),
            compute_type="colab_task",
            started_at=utc(number(item["started"]) * 1000)
            if item["started"] is not None
            else None,
            release_confirmed=terminal if attempts else None,
            retry_count=0,
            controller_state=state,
            required_count=number(item["required"]),
            verified_count=number(item["verified"]),
            excluded_count=number(item["excluded"]),
        )
        if item["manifest"] is not None:
            # colab-task.v1 allows noncanonical JSON. Its digest binds original bytes.
            manifest = json.loads(verify(item["manifest"], sha))
            if manifest["task_id"] != task or manifest["schema"] != "colab-task.v1":
                raise ValueError("task mismatch")
            row["program_sha256"] = check_digest(manifest["payload_sha256"])
        elif state != "CONFLICT":
            raise ValueError("missing task manifest")
        if terminal:
            receipt = decode(verify(item["body"], item["report"]))
            if (
                receipt["schema"] != "colab-receipt.v1"
                or receipt["manifest_sha256"] != sha
                or receipt["task_id"] != task
                or receipt["state"] != state
                or receipt["reason"] != reason
                or not isinstance(receipt["missing"], list)
                or not isinstance(receipt["excluded"], list)
                or len(receipt["excluded"]) != item["excluded"]
                or (receipt["result_sha256"] is not None) != (state == "COMPLETED")
            ):
                raise ValueError("receipt mismatch")
            row.update(
                finished_at=utc(updated),
                delivery_confirmed=item["sent"] == 1,
                output_sha256=check_digest(receipt["result_sha256"])
                if state == "COMPLETED"
                else None,
                missing_count=len(receipt["missing"]),
            )
            if created is not None and created <= updated:
                row.update(duration_ms=updated - created, duration_basis="discovery")
        if item["verified"]:
            # The fingerprint is over ordered content hashes, never Drive IDs or symbols.
            fingerprint = sha256()
            count = 0
            for (raw,) in db.execute(
                """SELECT evidence FROM parts WHERE task=? AND state='verified'
                ORDER BY source,symbol,day""",
                (sha,),
            ):
                part = decode(raw)
                fingerprint.update(bytes.fromhex(check_digest(part["sha256"])))
                count += 1
            if count != row["verified_count"]:
                raise ValueError("partition count mismatch")
            row["input_sha256"] = fingerprint.hexdigest()
        yield row


def session_records(local, db, kind, since, until):
    """Use session order to link retries even when dispatcher timestamps tie."""
    from ...core.study_v4 import GPU_TIERS

    db.row_factory = sqlite3.Row
    db.executescript("PRAGMA trusted_schema=OFF; PRAGMA query_only=ON; BEGIN;")
    sql = """
        SELECT plan_digest, shard_id, session_name, account_digest, allocated_tier, lifecycle_state,
               stop_reason, actual_cu, created_at, updated_at, stopped_at,
               row_number() OVER w AS ordinal, lag(session_name) OVER w AS previous
        FROM colab_sessions
        WINDOW w AS (PARTITION BY plan_digest, shard_id ORDER BY created_at, rowid)
    """
    for item in db.execute(sql):
        plan = check_digest(item["plan_digest"])
        shard = item["shard_id"]
        session = item["session_name"]
        attempt = digest(encode([plan, shard, session]))
        state = item["lifecycle_state"]
        reason = item["stop_reason"]
        status = {
            "allocating": "pending",
            "bootstrapping": "running",
            "running": "running",
            "tearing_down": "pending",
            "stopped": "succeeded" if reason == "normal_completion" else "terminated",
            "reaped": "terminated",
            "aborted_init": "failed",
            "failed": "failed",
        }[state]
        started = number(item["created_at"]) * 1000
        terminal = status not in ("running", "pending")
        if (item["stopped_at"] is not None) != terminal or item[
            "allocated_tier"
        ] not in ("CPU", *GPU_TIERS):
            raise ValueError("invalid session state")
        updated = number(item["updated_at"]) * 1000
        # Dispatch time can predate execution by more than a day on delayed
        # queues. The committed measurement determines the effective window.
        raw = local.get(f"execution-{attempt}.json", 4096)
        m = decode(raw) if raw is not None else None
        if m is not None:
            if (
                m["schema"] != "session-measurement.v1"
                or m["attempt"] != attempt
                or number(m["ended_ms"]) < number(m["started_ms"])
            ):
                raise ValueError("invalid session measurement")
            updated = m["ended_ms"]
            started = m["started_ms"]
        if not since <= updated < until:
            continue
        row = base(
            digest(encode([plan, shard])),
            plan,
            attempt,
            kind,
            status,
            "colab_dispatcher",
            reason.split(":", 1)[0] if reason else None,
            updated,
        )
        row.update(
            started_at=utc(started),
            finished_at=utc(updated) if terminal else None,
            release_confirmed=terminal,
            compute_type="matrix_shard",
            retry_count=item["ordinal"] - 1,
            previous_attempt_id=digest(encode([plan, shard, item["previous"]]))
            if item["previous"]
            else None,
            measurement_available=m is not None,
            requested_tier=item["allocated_tier"],
        )
        if m is not None:
            row.update(
                duration_ms=updated - started,
                duration_basis="attempt",
                downloaded_bytes=number(m["downloaded"]),
                resumed_from_step=number(m["resumed"]),
            )
            for field, key in (
                ("output_sha256", "output"),
                ("input_sha256", "inputs"),
                ("environment", "environment"),
                ("program_sha256", "wheels"),
            ):
                if m[key] is not None:
                    row[field] = check_digest(m[key].removeprefix("sha256:"))
            purpose = m.get("purpose", "legacy")
            engine = m.get("engine")
            if (
                purpose
                not in (
                    "legacy",
                    "validation",
                    "column_sum",
                    "neural_training",
                    "matrix_compute",
                )
                or engine
                not in (
                    None,
                    "remote_cpu",
                    "remote_gpu",
                    "local_cpu",
                )
                or (
                    engine == "local_cpu"
                    and (m.get("simulated") is not True or purpose != "neural_training")
                )
            ):
                raise ValueError("unknown compute evidence")
            row["compute_type"] = purpose
            row["engine"] = engine
            row["simulated"] = m.get("simulated", False)
            row["program_sha256"] = (
                check_digest(m["program"]) if m.get("program") else None
            )
            proof = (
                local.get(f"verified-{attempt}.json", 4096)
                if purpose in ("column_sum", "neural_training", "matrix_compute")
                else None
            )
            verified = decode(proof) if proof else None
            row["computation_verified"] = bool(
                verified
                and row["simulated"] is False
                and engine
                and row["input_sha256"]
                and row["output_sha256"]
                and row["program_sha256"]
                and status == "succeeded"
                and verified["schema"]
                == {
                    "neural_training": "verified-neural.v1",
                    "matrix_compute": "verified-matrix.v1",
                }.get(purpose, "verified-column.v1")
                and verified["account"] == item["account_digest"]
                and verified["attempt"] == attempt
                and verified["simulated"] is False
                and verified["engine"] == engine
                and verified["program"] == row["program_sha256"]
                and verified["inputs"] == row["input_sha256"]
                and verified["output"] == row["output_sha256"]
                and check_digest(verified["receipt"])
            )
            if row["computation_verified"] and engine == "remote_gpu":
                row["gpu_type"] = item["allocated_tier"]
            for stage in STAGES:
                row["stages_ms"][stage] = number(m["stages"].get(stage))
        # The dispatcher records modeled tier usage (including placeholder
        # zeros on errors), never a supplier bill.
        if item["actual_cu"] is not None and status == "succeeded":
            exact(item["actual_cu"])
            row["estimates"]["colab_cu"] = item["actual_cu"]
        yield row


def shard_record(path: Path, kind):
    """Never infer actual billing from the scheduler's bounded tier model."""
    from .colab_dispatcher import ShardExecutionReceipt
    from ...core.study_v4 import GPU_TIERS

    Local(path.parent, create=False)
    rec = ShardExecutionReceipt.from_bytes(read_file(path, 65536, private=True))
    end = number(rec.completed_at) * 1000
    vram = rec.vram_receipt
    tier = vram["allocated_tier"]
    if tier not in ("CPU", *GPU_TIERS):
        raise ValueError("unknown device")
    cu = vram["compute_units_charged"]
    exact(cu)
    wall = number(vram["wall_seconds"]) * 1000
    row = base(
        digest(encode([rec.plan_digest, rec.shard_id])),
        rec.plan_digest,
        digest(encode([rec.plan_digest, rec.shard_id, rec.session_name]))
        if rec.claimant_kind == "colab_dispatcher"
        else rec.receipt_digest,
        kind,
        "succeeded",
        rec.claimant_kind,
        None,
        end,
    )
    row.update(
        node_id=digest(rec.claimant_id.encode()),
        compute_type=rec.purpose,
        engine=rec.computation.engine if rec.computation else None,
        simulated=vram.get("simulated", False),
        # A detached shard lacks the trusted controller and release journal.
        computation_verified=False,
        program_sha256=rec.computation.program if rec.computation else None,
        input_sha256=rec.computation.input_sha256 if rec.computation else None,
        output_sha256=check_digest(rec.output_digest.removeprefix("sha256:")),
        requested_tier=tier,
        finished_at=utc(end),
        downloaded_bytes=number(rec.bytes_pulled),
        resumed_from_step=number(rec.resumed_from_step),
        estimates=dict(
            colab_cu=cu, wall_ms=wall, peak_vram_mb=number(vram["peak_vram_mb"])
        ),
    )
    return row


def supplement(row, directory: Local):
    """Only explicitly supplied, independently attributable missing measurements."""
    try:
        raw = read_file(
            directory.root / f"{row['attempt_id']}.json", 4096, private=True
        )
    except FileNotFoundError:
        return
    proof = decode(raw)
    if (
        proof.pop("schema") != "execution-evidence.v1"
        or proof.pop("attempt_id") != row["attempt_id"]
        or proof.pop("manifest_sha256") != row["manifest_sha256"]
    ):
        raise ValueError("unbound proof")
    row["evidence_sha256"] = check_digest(proof.pop("evidence_sha256"))
    for name, value in proof.pop("stages_ms", {}).items():
        if name not in STAGES or value is None or row["stages_ms"][name] is not None:
            raise ValueError("unexpected stage")
        row["stages_ms"][name] = number(value)
    for name, value in proof.items():
        if value is None or row.get(name) is not None:
            raise ValueError("unexpected measurement")
        if name in ("cost_usd", "colab_cu"):
            exact(value)
            row[name] = value
        elif name in (
            "cpu_ms",
            "gpu_ms",
            "busy_ms",
            "capacity_ms",
            "uploaded_bytes",
            "downloaded_bytes",
            "reused_bytes",
        ):
            row[name] = number(value)
        elif name in ("submitted_at", "started_at"):
            row[name] = utc(instant(value))
        else:
            raise ValueError("unknown measurement")
    busy, capacity = row["busy_ms"], row["capacity_ms"]
    if (busy is None) != (capacity is None) or (
        busy is not None and (not capacity or busy > capacity)
    ):
        raise ValueError("invalid utilization evidence")
    timeline = [
        instant(row[k])
        for k in ("submitted_at", "discovered_at", "started_at", "finished_at")
        if row[k]
    ]
    if timeline != sorted(timeline):
        raise ValueError("clock conflict")
    if row["submitted_at"] and row["finished_at"]:
        row.update(duration_ms=timeline[-1] - timeline[0], duration_basis="submission")


def demo():
    from ...core.study_request import example
    from .exchange import Exchange
    from .node import Node
    from .resources import Monitor

    with TemporaryDirectory() as temp:
        root = Path(temp).resolve()
        source = Exchange.connect(Local(root / "publisher"), None, root / "shared")
        source.publish(example(int(time.time()) + 3600))
        peer = Exchange.connect(Local(root / "worker"), None, root / "shared")
        with (
            peer.state.locked(),
            closing(Node(peer, Monitor(peer.state, None, None, isolated=True))) as node,
        ):
            if [node.once(), node.once()] != ["accepted", "accepted"]:
                raise RuntimeError("synthetic execution failed")
        yield from records(peer.state.root / "charges.sqlite", "synthetic")


def records(path: Path, kind: str, since: int = 0, until: int = 253402300800000):
    if kind not in KINDS or since >= until:
        raise ValueError("invalid filters")
    local = Local(path.parent, create=False)
    if not _check_files(path) or path.stat().st_mode & 0o077:
        raise ValueError("private ledger required")
    if path.name == "charges.sqlite":
        with charges_snapshot(local) as db:
            if db is None:
                raise ValueError("missing ledger")
            for row in node_records(local, db, kind, since, until):
                if since <= instant(row["updated_at"]) < until:
                    yield row
    elif path.name in ("colab-tasks-v1.sqlite", "colab_sessions.sqlite"):
        with closing(
            sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=3)
        ) as db:
            if path.name == "colab_sessions.sqlite":
                yield from session_records(local, db, kind, since, until)
            else:
                yield from drive_records(db, kind, since, until)
    else:
        raise ValueError("unsupported ledger")


class Parser(argparse.ArgumentParser):
    def error(self, message):
        self.exit(2, '{"status":"blocked","reason":"invalid_arguments"}\n')


def main(argv=None):
    parser = Parser(description=__doc__, allow_abbrev=False)
    source = parser.add_mutually_exclusive_group(required=True)
    source.add_argument("--demo", action="store_true")
    source.add_argument("--ledger", type=Path)
    source.add_argument("--shard", type=Path)
    parser.add_argument("--measurements", type=Path)
    parser.add_argument("--kind", choices=KINDS)
    parser.add_argument("--since", type=instant, default=0)
    parser.add_argument("--until", type=instant, default=253402300800000)
    args = parser.parse_args(argv)
    try:
        if (
            args.since >= args.until
            or args.demo
            and args.kind not in (None, "synthetic")
        ):
            raise ValueError("invalid range or kind")
        if not args.demo and not args.kind:
            raise ValueError("explicit kind required")
        if args.demo and args.measurements:
            raise ValueError("isolated demo only")
        directory = (
            Local(args.measurements, create=False) if args.measurements else None
        )
        if directory:
            origin = (args.ledger or args.shard).parent
            if directory.root.is_relative_to(origin) or origin.is_relative_to(
                directory.root
            ):
                raise ValueError("use a separate evidence directory")
        rows = (
            demo()
            if args.demo
            else [shard_record(args.shard, args.kind)]
            if args.shard
            else records(args.ledger, str(args.kind), args.since, args.until)
        )
        # A corrupt final row must not leave a plausible partial report.
        with SpooledTemporaryFile(
            max_size=1 << 20, mode="w+t", encoding="ascii"
        ) as spool:
            for row in rows:
                if args.since <= instant(row["updated_at"]) < args.until:
                    if directory:
                        supplement(row, directory)
                    print(encode(row).decode("ascii"), file=spool)
            spool.seek(0)
            copyfileobj(spool, sys.stdout)
        return 0
    except (
        OSError,
        AttributeError,
        sqlite3.Error,
        KeyError,
        TypeError,
        ValueError,
        RuntimeError,
        OverflowError,
        IndexError,
    ):
        print(
            '{"status":"blocked","reason":"invalid_execution_evidence"}',
            file=sys.stderr,
        )
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
