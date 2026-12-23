"""Compile purpose-approved local projections. No raw archives or approvals travel."""

from calendar import timegm
from collections.abc import Iterator
from contextlib import ExitStack
from dataclasses import asdict, replace
from datetime import date, timedelta
from functools import lru_cache
from hashlib import sha256
from itertools import islice
import os
from pathlib import Path
import stat
from tempfile import TemporaryDirectory
import time

from ...core.research_plan import (
    MAX_RECORD,
    check_digest,
    decode,
    digest,
    encode,
    verify,
)
from ...core.study_evidence import (
    DAY_LIMIT,
    EvidencePlan,
    EvidenceRequest,
    MAX_SLICES,
    SLICE_BYTES,
    load_request,
    timestamp,
    utc_day,
)
from ...data_layer.event_projection import (
    filename,
    index,
    partition,
)
from ...domain.event_trial import preflight
from .package import worker_package
from .storage import Local, external, read_file


# Fixed full sessions only for the 2023 synthetic tape. The real compiler
# always uses the pinned XNYS calendar, including actual shortened sessions.
_SKIP_2023 = {102, 116, 220, 407, 529, 619, 703, 704, 904, 1123, 1124, 1225}


def _synthetic_rows(r: EvidenceRequest) -> Iterator[dict]:
    origin = date(2023, 1, 3)
    width = timestamp(r.window_ns)
    delay = max(1, timestamp(r.latency_ns))
    if width + delay > 4 * 3_600_000_000_000:
        raise ValueError("The synthetic tape covers at most four hours")
    previous_rate = None
    rate = 80
    for i in range(r.train + r.validation + max(8, max(r.lookbacks))):
        while origin.weekday() > 4 or origin.month * 100 + origin.day in _SKIP_2023:
            origin += timedelta(days=1)
        if origin.year != 2023:
            raise ValueError("Outside the synthetic full-session calendar")
        at = (timegm(origin.timetuple()) + 15 * 3600) * 1_000_000_000
        summer = date(2023, 3, 12) <= origin < date(2023, 11, 5)
        session_close = at + (5 if summer else 6) * 3_600_000_000_000
        through = at + delay + width
        signal = 1 if (i + r.seed) % 3 else -1
        right = 1 if (i + r.seed) % 5 else -1
        end_price = "101" if signal * right == 1 else "99"
        if r.category in ("prediction", "drawdown"):
            through = at + width
            values = {
                "prediction": signal,
                "outcome": signal * right,
                "posted_ns": str(at - 9),
                "revised_ns": str(at - 1),
                "origin": "original",
            }
            if r.category == "drawdown":
                values.update(spot=str(100 - (i * 3) % 15), peak="100")
            if r.baseline == "equal-width-v1":
                del values["prediction"], values["outcome"]
                values.update(
                    low="100.5" if signal == 1 else "98.5",
                    high="101.5" if signal == 1 else "99.5",
                    close=end_price,
                    center="101",
                    center_ns=str(at),
                )
            if r.baseline == "matched-probability-v1":
                del values["prediction"]
                values.update(
                    probability="0.75" if signal == 1 else "0.25",
                    reference="0.55",
                    outcome=int(signal * right == 1),
                )
        elif r.category == "expiry":
            through = session_close
            values = {
                "spot": "100",
                "strike": "100",
                "iv": "0.20",
                "rate": "0",
                "bid": "0.10",
                "ask": "0.23",
                "size": "1",
                "tick": "0.01",
                "right": "call" if signal == 1 else "put",
                "quote_ns": str(at + delay),
                "expiry_ns": str(through),
                "settlement": end_price,
            }
        elif r.template == "decision-window-v1":
            from ...core.macro_event import FIELDS

            if previous_rate is None:
                previous_rate = _annotate(
                    {
                        "schema": "macro.v1",
                        "source": r.source_id,
                        "series": "policy",
                        "measure": "policy_rate",
                        "period": "2022-12-31",
                        "release_id": "decision-initial",
                        "kind": "decision",
                        "unit": "bp",
                        "value": str(rate),
                        "previous": None,
                        "evidence": "published",
                        "available_ns": str(at - 3 * 86_400_000_000_000),
                        "details": {},
                    }
                )
            rate -= signal
            current = _annotate(
                {k: previous_rate[k] for k in FIELDS}
                | {
                    "release_id": "decision-" + str(i),
                    "period": origin.isoformat(),
                    "available_ns": str(at),
                    "previous": previous_rate["value"],
                    "value": str(rate),
                }
            )
            values = {
                "events": [previous_rate, current],
                "marks": [
                    {"ts_ns": str(at + delay), "price": "100"},
                    {"ts_ns": str(through), "price": end_price},
                ],
            }
            previous_rate = current
        elif r.category in ("macro", "earnings"):
            dim = (
                {
                    "category": "earnings",
                    "issuer": "demo",
                    "fiscal_period": origin.isoformat(),
                    "currency": "USD",
                    "split_basis": "original",
                    "eps_basis": "basic",
                }
                if r.category == "earnings"
                else {}
            )
            base = {
                "schema": "macro.v1",
                "source": r.source_id,
                "measure": "eps" if dim else "change",
                "series": "annual",
                "period": origin.isoformat(),
                "release_id": "example-" + str(i),
                "unit": "USD" if dim else "%",
                "previous": None,
            }
            event = base | {
                "kind": "first",
                "value": str(2 + signal),
                "available_ns": str(at),
                "evidence": "published",
                "details": dim,
            }
            forecast = base | {
                "kind": "forecast",
                "value": "2",
                "available_ns": str(at - 1),
                "evidence": "captured",
                "details": dim
                | {
                    "category": "forecast_snapshot",
                    "scheduled_ns": str(at),
                    "formed_ns": str(at - 2),
                },
            }
            values = {
                "events": [_annotate(forecast), _annotate(event)],
                "marks": [
                    {"ts_ns": str(at + delay), "price": "100"},
                    {"ts_ns": str(through), "price": end_price},
                ],
            }
        else:
            values = {
                "entry_ns": str(at + delay),
                "entry": "100",
                "exit": end_price,
                "prediction": signal,
            }
            if r.category == "news":
                values["event"] = _annotate(
                    {
                        "schema": "macro.v1",
                        "source": r.source_id,
                        "series": "demo-" + str(i),
                        "measure": "story",
                        "period": origin.isoformat(),
                        "release_id": "story-" + str(i),
                        "kind": "news",
                        "evidence": "published",
                        "available_ns": str(at),
                        "value": None,
                        "previous": None,
                        "unit": "event",
                        "details": {
                            "category": "news",
                            "event_id": "demo-" + str(i),
                            "published_ns": str(at),
                            "captured_ns": str(at),
                            "source_tz": "UTC",
                            "source_ref": digest(b"demo"),
                            "symbols": r.instrument,
                            "revision": "1",
                        },
                    }
                )
            else:
                values["session_close_ns"] = str(session_close)
        yield {
            "decision_ns": str(at),
            "available_ns": str(at),
            "recorded_ns": str(at),
            "ref": digest(encode(["sim", r.seed, i])),
            "instrument": r.instrument,
            "source_id": r.source_id,
            "through_ns": str(through),
            "settled_ns": str(through),
            "benchmark": 1,
            "observation": values,
        }
        origin += timedelta(days=1)


def _annotate(event: dict) -> dict:
    from ...core.macro_event import row_digest

    return {
        **event,
        "recorded_ns": event["available_ns"],
        "row_sha256": row_digest(event),
        "batch": digest(b"fixture-batch"),
        "checkpoint": digest(b"fixture-checkpoint"),
        "license": "synthetic",
        "source_version": "example-v1",
    }


@lru_cache(maxsize=1)
def _session(day: str):
    # Only the offline compiler needs market calendars and Parquet support.
    from ...data_layer.history_partitions import sessions

    d = date.fromisoformat(day)
    return sessions(d, d)[0]


def _local_session(r: EvidenceRequest, row: dict) -> None:
    obs = row["observation"]
    if r.category not in ("expiry", "intraday") or set(obs) == {"gap"}:
        return
    at = timestamp(row["decision_ns"])
    through = timestamp(row["through_ns"])
    session = _session(utc_day(at))
    end = timestamp(obs["expiry_ns" if r.category == "expiry" else "session_close_ns"])
    if not session.opens <= at < through <= session.closes or end != session.closes:
        raise ValueError("Expected a regular XNYS session with its actual close")


def _build(
    r: EvidenceRequest,
    rows: Iterator[dict],
    source_digest: str,
    license_digest: str,
    development: Local,
    hidden: Local,
    *,
    simulation: bool,
) -> EvidencePlan:
    day = ""
    dates = 0
    ends = {}
    next_row = None
    checkpoint = None

    def portion(final: bool):
        nonlocal day, dates, next_row, checkpoint
        if final and next_row is not None:
            yield next_row
        for row in rows:
            if not isinstance(row, dict) or not isinstance(
                row.get("observation"), dict
            ):
                raise ValueError("Invalid observation")
            obs = row["observation"]
            if not simulation:
                _local_session(r, row)
            if r.category in ("macro", "earnings", "news") and "gap" not in obs:
                events = (
                    [obs.get("event")] if r.category == "news" else obs.get("events")
                )
                if not isinstance(events, list) or not events:
                    raise ValueError("Use an explicit gap for missing evidence")
                for event in events:
                    if not isinstance(event, dict):
                        raise ValueError("Expected a committed event")
                    ref = check_digest(event.get("checkpoint", ""))
                    if checkpoint is not None and ref != checkpoint:
                        raise ValueError(
                            "Use one immutable archive generation per study"
                        )
                    checkpoint = ref
            current = utc_day(timestamp(row["decision_ns"]))
            if current != day:
                if current < day:
                    raise ValueError("Sort and resolve vintages before projection")
                day = current
                dates += 1
            if dates > r.train + r.validation + DAY_LIMIT:
                raise ValueError("Too many holdout dates")
            ends[dates] = day
            if not final and dates > r.train + r.validation:
                next_row = row
                return
            yield row

    dev = partition(
        portion(False),
        development.write_part,
        phase="development",
        design=r.design,
        license_digest=license_digest,
    )
    final = partition(
        portion(True),
        hidden.write_part,
        phase="holdout",
        design=r.design,
        license_digest=license_digest,
    )
    if dates <= r.train + r.validation:
        raise ValueError("Missing separate holdout")
    plan = EvidencePlan(
        template=r.template,
        runner=digest(worker_package(r.template)),
        source="synthetic" if simulation else "projection",
        source_sha256=source_digest,
        price_basis="synthetic" if simulation else "unadjusted",
        study=digest(dev),
        holdout=digest(final),
        seed=r.seed,
        train_end=ends[r.train],
        validation_start=ends[r.train + 1],
        validation_end=ends[r.train + r.validation],
        holdout_start=ends[r.train + r.validation + 1],
        holdout_end=day,
        lookbacks=r.lookbacks,
        cost_bps=r.cost_bps,
        device="CPU",
        torch_version=None,
        max_attempts=len(r.lookbacks) + 1 + r.retries,
        attempt_seconds=600,
        expires_at=r.expires_at,
        scope=r.scope,
        design=r.design,
        license_digest=license_digest,
        checkpoint=checkpoint,
    )
    for destination, data, is_final in (
        (development, dev, False),
        (hidden, final, True),
    ):
        # Only the local, separately authorized compiler sees both partitions.
        # Reject unusable records before anyone spends a disclosure on them.
        preflight(
            plan, data, destination.require, r.train, r.validation, final=is_final
        )
        destination.put("part-" + digest(data) + ".bin", data)
    plan.require_time()
    return plan


def synthetic_plan(
    r: EvidenceRequest, development: Local, hidden: Local
) -> EvidencePlan:
    if r.snapshot != "synthetic":
        raise ValueError("A real snapshot requires a separate grant")
    return _build(
        r,
        _synthetic_rows(r),
        digest(encode(["events-sim.v1", r.design])),
        digest(b"generated"),
        development,
        hidden,
        simulation=True,
    )


def verify_simulation(r: EvidenceRequest, p: EvidencePlan):
    """Only derive the development portion when checking candidate provenance."""
    if r.snapshot != "synthetic" or p.source != "synthetic":
        raise ValueError("Unexpected evidence source")
    days = []

    def rows():
        for row in islice(_synthetic_rows(r), r.train + r.validation):
            days.append(utc_day(timestamp(row["decision_ns"])))
            yield row

    data = partition(
        rows(),
        lambda name, data: None,
        phase="development",
        design=r.design,
        license_digest=digest(b"generated"),
    )
    if (
        digest(data) != p.study
        or p.license_digest != digest(b"generated")
        or p.source_sha256 != digest(encode(["events-sim.v1", r.design]))
        or p.train_end != days[r.train - 1]
        or p.validation_start != days[r.train]
        or p.validation_end != days[-1]
        or p.expires_at != r.expires_at
        or p.max_attempts != len(r.lookbacks) + 1 + r.retries
        or p.attempt_seconds != 600
        or (p.checkpoint is not None and p.checkpoint != digest(b"fixture-checkpoint"))
    ):
        raise ValueError("Synthetic development projection mismatch")


def _projection_rows(path: Path, expected: str) -> Iterator[dict]:
    info = path.lstat()
    if (
        not stat.S_ISREG(info.st_mode)
        or info.st_nlink != 1
        or info.st_uid != os.getuid()
        or info.st_mode & 0o077
        or not 0 < info.st_size <= 2 * MAX_SLICES * SLICE_BYTES
    ):
        raise PermissionError("Expected an owner-only bounded projection")
    h = sha256()
    with path.open("rb") as stream:
        for block in iter(lambda: stream.read(SLICE_BYTES), b""):
            h.update(block)
        if h.hexdigest() != expected:
            raise ValueError("Unapproved event file")
        stream.seek(0)
        h = sha256()
        while line := stream.readline(MAX_RECORD + 1):
            if len(line) > MAX_RECORD or not line.endswith(b"\n"):
                raise ValueError("Invalid projected record")
            h.update(line)
            yield decode(line[:-1])
    if h.hexdigest() != expected:
        raise ValueError("Projection changed")


def project(
    *, spec: Path, records: Path, approval: Path, source: Path, holdout_source: Path
) -> dict:
    """One offline operator checks both roots. Give the publisher only source."""
    raw = read_file(external(spec), 16384, private=True)
    r = load_request(raw, digest(raw))
    if not isinstance(r, EvidenceRequest) or r.snapshot != "0" * 64:
        raise ValueError("Expected an event spec with a digest placeholder")
    approved = read_file(external(approval), MAX_RECORD, private=True)
    grant = decode(approved)
    if (
        not isinstance(grant, dict)
        or set(grant)
        != {
            "schema",
            "design",
            "input_sha256",
            "license_digest",
            "record_local",
            "derive_non_display",
            "cross_device",
            "retain_outputs",
            "redistribute",
            "expires_at",
        }
        or grant["schema"] != "projection-grant.v1"
        or grant["design"] != r.design
        or any(
            grant[k] is not True
            for k in (
                "record_local",
                "derive_non_display",
                "cross_device",
                "retain_outputs",
            )
        )
        or grant["redistribute"] is not False
        or timestamp(r.as_of_ns) > time.time_ns()
        or type(grant["expires_at"]) is not int
        or not time.time() < r.expires_at <= grant["expires_at"]
    ):
        raise PermissionError("Projection use not approved")
    source_digest = check_digest(grant["input_sha256"])
    license_digest = check_digest(grant["license_digest"])
    for vault in (source, holdout_source):
        if not external(vault).is_dir() or any(
            external(f).is_relative_to(vault) for f in (spec, records, approval)
        ):
            raise PermissionError("Keep inputs outside both vaults")
    if source.is_relative_to(holdout_source) or holdout_source.is_relative_to(source):
        raise PermissionError("Use disjoint evidence vaults")
    dev, hidden = Local(source), Local(holdout_source)
    # Never put unvalidated rows (including rejected late labels) in either
    # recipient's directory. Only the offline compiler sees this private area.
    work = Local(external(records).parent)
    with TemporaryDirectory(prefix="compile-", dir=work.root) as scratch:
        training = Local(Path(scratch) / "development")
        testing = Local(Path(scratch) / "holdout")
        plan = _build(
            r,
            _projection_rows(external(records), source_digest),
            source_digest,
            license_digest,
            training,
            testing,
            simulation=False,
        )
        bound = replace(r, snapshot=plan.key)
        bound.bind(plan)

        def authorize():
            if (
                read_file(external(approval), MAX_RECORD, private=True) != approved
                or read_file(external(spec), 16384, private=True) != raw
            ):
                raise PermissionError("Projection approval or specification changed")
            plan.require_time()

        with dev.locked(), hidden.locked(), ExitStack() as rollback:
            # Local._create rechecks immediately before exposing each file.
            dev.check = hidden.check = authorize
            # Roll back only objects created by this invocation under the
            # per-vault writer locks. Existing generations can share slices.
            rollback.callback(dev.flush)
            rollback.callback(hidden.flush)

            def deliver(vault: Local, name: str, value: bytes):
                authorize()
                existing = vault.get(name, len(value))
                if existing is None:
                    rollback.callback((vault.root / name).unlink, missing_ok=True)
                    vault.put(name, value)
                elif existing != value:
                    raise ValueError("Conflicting approved evidence object")
                authorize()

            for staged, destination, key, final in (
                (testing, hidden, plan.holdout, True),
                (training, dev, plan.study, False),
            ):
                manifest = f"part-{key}.bin"
                data = staged.require(manifest)
                for ref, size, _ in index(plan, data, final=final):
                    name = filename(ref)
                    part = verify(staged.require(name, size), ref)
                    if len(part) != size:
                        raise ValueError("Incomplete staged evidence")
                    deliver(destination, name, part)
                deliver(destination, manifest, data)
            deliver(dev, f"plan-{plan.key}.json", encode(asdict(plan)))
            rollback.pop_all()
    return {
        "content": encode(asdict(bound)).decode(),
        "snapshot": plan.key,
        "request": bound.key,
    }


def approved_projection(r: EvidenceRequest, source: Local) -> EvidencePlan:
    plan = EvidencePlan.load(
        source.require(f"plan-{check_digest(r.snapshot)}.json"), r.snapshot
    )
    r.bind(plan)
    verify(worker_package(r.template), plan.runner)
    return plan


def stage_slices(
    p: EvidencePlan, data: bytes, source: Local, target: Path, *, final: bool, check
):
    for key, size, _ in index(p, data, final=final):
        check()
        name = filename(key)
        raw = verify(source.require(name, size), key)
        if len(raw) != size:
            raise ValueError("Incomplete event data")
        (target / name).write_bytes(raw)


def generated_holdout(r: EvidenceRequest, p: EvidencePlan, destination: Local) -> bytes:
    # Rebuild fixtures only on the independent evaluator; never create the
    # hidden partition in the development cache.
    with TemporaryDirectory(dir=destination.root) as temp:
        if synthetic_plan(r, Local(Path(temp)), destination) != p:
            raise ValueError("Changed synthetic release")
    return destination.require(f"part-{p.holdout}.bin")
