"""Local research coverage checks and explicitly approved Drive metadata exchange."""

import argparse
from collections.abc import Callable, Iterable
import configparser
import hashlib
import json
import os
from pathlib import Path
import stat
from time import time_ns

from ...core.research_plan import check_digest, check_int, digest, encode

_WEEKLY = frozenset(("expected", "verified", "issues", "as_of_ns", "summary_ref"))
_PRIVATE = _WEEKLY | {"revision", "added", "gaps", "active_links", "seat_plan"}

_REASONS = frozenset(
    (
        "incomplete",
        "missing",
        "no_observation",
        "not_visible",
        "option_scope",
        "permission",
        "untracked",
        "unverified",
        "seat_blocked",
        "seat_pending",
    )
)


def summary(
    result: dict | None = None,
    *,
    start: int | None = None,
    end: int | None = None,
) -> dict:
    """Small fixed projection. Never forward an arbitrary reason or stable identifier."""
    from ...core.epoch import unix_nanos
    from ...core.market_protocol import U64Text

    unknown = dict(status="unknown", coverage_bps=None, issues=[])
    if start is not None or end is not None:
        if start is None or end is None:
            raise ValueError("expected a complete weekly interval")
        check_int(start, low=0, high=2**63 - 1)
        check_int(end, low=start + 1, high=2**63 - 1)
    if result is None:
        return unknown
    allowed = _WEEKLY if start is not None else _PRIVATE
    if not isinstance(result, dict) or result.keys() - allowed:
        raise ValueError("unknown coverage fields")
    if _WEEKLY - result.keys():
        return unknown
    check_digest(result["summary_ref"])
    at = unix_nanos(U64Text(result["as_of_ns"]).integer)
    if start is not None and end is not None and not start <= at // 1_000_000_000 < end:
        return unknown
    n, ok, problems = result["expected"], result["verified"], result["issues"]
    check_int(n, low=0, high=300_000)
    check_int(ok, low=0, high=n)
    if not isinstance(problems, list) or not all(
        isinstance(s, str) and s in _REASONS for s in problems
    ):
        raise ValueError("unknown coverage finding")
    issues = set(problems)
    if not n:
        issues.add("no_observation")
    elif ok != n and not issues:
        issues.add("incomplete")
    if issues & {"permission", "seat_blocked"}:
        status = "blocked"
    elif not n:
        status = "unknown"
    else:
        status = "review" if issues else "ready"
    return dict(
        status=status,
        coverage_bps=ok * 10_000 // n if n else None,
        issues=sorted(issues),
    )


def _read(path: Path, limit: int = 64 * 1024**2) -> bytes:
    from ...data_layer.ingest_universe import input_file

    with input_file(path) as file:
        if os.fstat(file.fileno()).st_size > limit:
            raise ValueError("oversized inventory")
        data = file.read(limit + 1)
    if not data or len(data) > limit:
        raise ValueError("invalid inventory size")
    return data


def _review(path: Path) -> tuple[dict, Callable[[], None]]:
    """A local approval remains revocable throughout long verification passes."""
    from ...data_layer.history_partitions import document
    from ...data_layer.history_storage import external, file_version, private

    revision = file_version(external(path).lstat())
    policy = document(private(path, expected_version=revision))

    def current():
        if file_version(path.lstat()) != revision:
            raise PermissionError("local permission changed")

    return policy, current


def _object(base: Path, part, receipt, asset_kind: str) -> bool:
    """Verify pinned Parquet in a private export, never a backup or broker path."""
    from pyarrow.parquet import ParquetFile

    from ...core.market_protocol import Event, BarClosed
    from ...data_layer.history_partitions import (
        MINUTE,
        MAX_FRAME,
        SCHEMA,
        _option,
        document,
    )
    from ...data_layer.ingest_universe import input_file
    from ...domain.research_coverage import inspect_print

    # Fail closed before parsing. Do not open the same file by name a second time.
    series, day = part.series, part.session
    path = base / receipt.object
    try:
        with input_file(path) as stream:
            if (
                os.fstat(stream.fileno()).st_size != receipt.size
                or hashlib.file_digest(stream, "sha256").hexdigest() != receipt.sha256
            ):
                return False
            stream.seek(0)
            with ParquetFile(stream) as data:
                if (
                    data.schema_arrow != SCHEMA
                    or data.metadata.num_rows != receipt.rows
                ):
                    return False
                step = MINUTE if series.channel == "bars.1m" else day.closes - day.opens
                prior = None
                simultaneous = set()
                last, visible, index = day.opens, 0, 0
                for group in data.iter_batches(batch_size=512, use_threads=False):
                    for row in group.to_pylist():
                        raw = row["frame"]
                        if not isinstance(raw, bytes) or len(raw) > MAX_FRAME:
                            return False
                        if series.channel.startswith("bars."):
                            event = Event.from_json(raw)
                            event.validate_successor(prior)
                            if (
                                event.stream_key
                                != (
                                    series.source,
                                    series.product,
                                    series.channel,
                                    part.instrument,
                                )
                                or event.license != series.license
                                or event.asset_kind != asset_kind
                                or event.exchange_ts is None
                                or not isinstance(event.payload, BarClosed)
                                or event.payload.open_ts.integer != last
                                or event.exchange_ts.integer != last + step
                                or not event.exchange_ts.integer
                                <= event.receive_ts.integer
                                <= event.first_available_ts.integer
                            ):
                                return False
                            when, available = (
                                event.exchange_ts.integer,
                                event.first_available_ts.integer,
                            )
                            prior = event
                        else:
                            when, available = _option(raw, part)
                            if (
                                (index and when < last)
                                or not day.opens - 570 * MINUTE
                                <= when
                                < day.opens + 870 * MINUTE
                                or (
                                    series.channel == "option.chain"
                                    and not day.opens <= when <= day.closes
                                )
                            ):
                                return False
                            if (
                                series.source,
                                series.product,
                                series.channel,
                                series.basis,
                            ) == (
                                "thetadata",
                                "options",
                                "option.trade_quote",
                                "native",
                            ):
                                if when != last:
                                    simultaneous.clear()
                                identity, _, _ = inspect_print(
                                    document(raw),
                                    day,
                                    symbol=part.instrument,
                                    license_id=series.license,
                                )
                                if identity in simultaneous:
                                    return False
                                simultaneous.add(identity)
                        if (when, available) != (
                            row["exchange_ts"],
                            row["first_available_ts"],
                        ) or not when <= available <= receipt.available:
                            return False
                        index += 1
                        last, visible = when, max(available, visible)
                return index == receipt.rows and visible == receipt.available
    except FileNotFoundError:
        return False


def check(
    manifest: Path,
    approval: Path,
    *,
    previous: Path | None = None,
    ancestors: Iterable[Path] = (),
    objects: Path | None = None,
    seats: Path | None = None,
) -> dict:
    """Private details for the local operator. Use summary() for shared reports."""
    from ...core.market_protocol import U64Text
    from ...data_layer.history_partitions import document
    from ...data_layer.history_storage import external, private
    from ...domain.research_coverage import seat_plan
    from ...domain.research_inventory import inspect_inventory

    policy, current = _review(approval)
    body = document(_read(manifest))
    before = document(_read(previous)) if previous else None

    def history():
        for path in ancestors:
            current()
            yield document(_read(path))

    if objects is not None:
        info = external(objects).lstat()
        if (
            not stat.S_ISDIR(info.st_mode)
            or info.st_uid != os.getuid()
            or info.st_mode & 0o077
        ):
            raise PermissionError("expected a private research export")

    def verify(part, receipt, kind):
        if objects is None:
            return False
        current()
        expires = U64Text(policy["grants"][part.series.identity]["expires_ns"]).integer
        if time_ns() >= expires:
            raise PermissionError("expired data use")
        valid = _object(objects, part, receipt, kind)
        if time_ns() >= expires:
            raise PermissionError("expired data use")
        return valid

    result = inspect_inventory(
        body,
        policy,
        previous=before,
        ancestors=history(),
        now_ns=time_ns(),
        verify_object=verify,
    )
    if seats:
        data = document(private(seats))
        at, until = (U64Text(data.pop(k)).integer for k in ("as_of_ns", "expires_ns"))
        if not at <= time_ns() < until:
            raise PermissionError("stale seat snapshot")
        cooling = data.pop("cooldown")
        if not all(
            isinstance(v, list) for v in (cooling, data["active"], data["requests"])
        ):
            raise ValueError("invalid cooldowns")
        held = {}
        for key, expiry in cooling:
            check_int(key, low=1, high=2**31 - 1)
            if key in held:
                raise ValueError("repeated cooldown")
            held[key] = U64Text(expiry).integer
        plan = seat_plan(
            as_of_ns=at,
            cooldown=held,
            retry_ns=U64Text(data.pop("retry_ns")).integer,
            **data,
        )
        result["seat_plan"] = plan
        if plan["blocked"]:
            result["issues"].append("seat_blocked")
        elif plan["protection_gap"]:
            result["issues"].append("seat_pending")
    current()
    return result


def _match(args) -> str:
    from ...core.market_protocol import U64Text
    from ...data_layer.history_partitions import document
    from ...data_layer.history_storage import private
    from ...data_layer.ingest_universe import input_file
    from ...domain.research_coverage import match_evidence
    from ..strategy_library import compiler

    proof, current = _review(args.proof)
    if set(proof) != {"data_sha256", "report_sha256", "review_local", "expires_ns"}:
        raise ValueError("invalid evidence approval")
    expires = U64Text(proof["expires_ns"]).integer
    if proof["review_local"] is not True or time_ns() >= expires:
        raise PermissionError("local review not approved")

    def guard():
        current()
        if time_ns() >= expires:
            raise PermissionError("expired evidence review")

    def evidence_hash(path: Path) -> str:
        guard()
        with input_file(path) as file:
            if os.fstat(file.fileno()).st_size == 0:
                raise ValueError("missing evidence")
            guard()
            value = hashlib.file_digest(file, "sha256").hexdigest()
        guard()
        return value

    data_sha256 = check_digest(proof["data_sha256"])
    report_sha256 = check_digest(proof["report_sha256"])
    if data_sha256 != evidence_hash(args.data):
        return "data_or_spec_mismatch"
    guard()
    raw = _read(args.template, 32 * 1024)
    guard()
    preview = compiler("compile-paper", "--format", "json", "-", raw=raw)
    guard()
    binding = document(private(args.binding))
    guard()
    report = private(args.report)
    guard()
    if hashlib.sha256(report).hexdigest() != report_sha256:
        raise ValueError("invalid report bytes")
    receipt = document(report)
    expected = check_digest(receipt["details_sha256"])
    guard()
    # Validate the pinned report and its entire role mapping before opening
    # the payload it references.
    status = match_evidence(
        preview,
        binding,
        data_sha256=data_sha256,
        report_sha256=report_sha256,
        details_sha256=expected,
        report=report,
    )
    guard()
    if (
        status in ("historical", "synthetic")
        and evidence_hash(args.details) != expected
    ):
        return "report_mismatch"
    guard()
    return status


def _transfer(args) -> None:
    from ...data_layer.history_partitions import document
    from .coverage_exchange import transfer
    from .storage import Drive, Local

    state = Local(args.state)
    approval, rights_current = _review(args.approval)
    permit, grant_current = _review(args.permit)

    def current():
        rights_current()
        grant_current()

    transfer(
        Drive(state, args.drive_config, "research-in"),
        state,
        approval=approval,
        permit=permit,
        current=current,
        manifest=document(_read(args.manifest)) if args.mode == "publish" else None,
    )


def _weekly(path: Path, details: dict):
    from .storage import Local

    state = Local(path.parent)
    record = {k: details[k] for k in _WEEKLY}
    summary(record)
    with state.locked():
        state.put(path.name, encode(record))


def drill() -> dict:
    """Exercise both the real history packer and the review path with generated data."""
    from datetime import date
    from io import BytesIO, FileIO
    from tempfile import TemporaryDirectory

    from ...core.market_protocol import Event
    from ...data_layer.history_archive import Receipt
    from ...data_layer.history_partitions import (
        MINUTE,
        Partition,
        Series,
        pack,
        sessions,
    )
    from ...domain.research_coverage import resample, seat_plan
    from ...domain.research_inventory import inspect_inventory

    when = date(2024, 11, 29)
    (day,) = sessions(when, when)
    s = Series("synthetic", "underlying", "bars.1m", "synthetic", "v1", None, "native")
    part = Partition(s, "DEMO.XNYS", day)
    stream = BytesIO()
    events = []
    for seq, t in enumerate(range(day.opens + MINUTE, day.closes + 1, MINUTE), 1):
        event = Event.from_dict(
            dict(
                schema_version="1.0",
                source=s.source,
                product=s.product,
                channel=s.channel,
                asset_kind="stock",
                instrument_id=part.instrument,
                venue="XNYS",
                license=s.license,
                exchange_ts=str(t),
                receive_ts=str(t),
                first_available_ts=str(t),
                epoch="1",
                seq=str(seq),
                cursor=str(seq),
                revision="0",
                kind="bar_closed",
                payload=dict(
                    open_ts=str(t - MINUTE),
                    open="1",
                    high="3",
                    low="1",
                    close="2",
                    volume="1",
                ),
            )
        )
        stream.write(event.to_json().encode() + b"\n")
        events.append(event)
    stream.seek(0)
    with TemporaryDirectory() as tmp:
        base = Path(tmp).resolve()
        obj = base / "synthetic"
        with FileIO(obj, "xb") as output:
            rows, available = pack(stream, part, output, day.closes)
        obj.chmod(0o600)
        receipt = Receipt(
            part.key, digest(obj.read_bytes()), obj.stat().st_size, rows, available
        )
        obj.rename(base / receipt.object)
        history = [
            dict(
                action="list",
                instrument=part.instrument,
                effective=str(when),
                available_ns=str(day.opens),
            )
        ]
        manifest = dict(
            schema="fertile.finance/coverage/v1",
            revision=1,
            previous=None,
            as_of_ns=str(day.closes),
            start=str(when),
            end=str(when),
            links=[],
            assets=[
                dict(
                    id="sample",
                    market="test",
                    industry="sample",
                    calendar="XNYS",
                    asset_kind="stock",
                    history=history,
                )
            ],
            series=[
                dict(
                    asset="sample",
                    source=s.source,
                    product=s.product,
                    channel=s.channel,
                    license=s.license,
                    version=s.version,
                    basis=s.basis,
                    receipts=[vars(receipt)],
                )
            ],
        )
        grant = dict(
            record_local=True,
            derive_non_display=True,
            cross_device=False,
            hosted=False,
            expires_ns=str(day.closes + MINUTE),
        )
        policy = dict(
            manifest_sha256=digest(encode(manifest)),
            scope="local",
            grants={s.identity: grant},
        )

        def verify(p, r, kind):
            return _object(base, p, r, kind)

        result = inspect_inventory(
            manifest, policy, now_ns=day.closes, verify_object=verify
        )
        denied = inspect_inventory(
            manifest,
            dict(policy, scope="hosted"),
            now_ns=day.closes,
            verify_object=verify,
        )
        (bar,) = resample(events, when, when, as_of_ns=day.closes, period="day")
        pending = resample(events, when, when, as_of_ns=day.closes - 1, period="day")
        allocation = seat_plan(
            ceiling=4,
            external=1,
            reserve=1,
            requests=[(1, "candidate"), (2, "reference"), (1, "holding")],
            active=[3],
            cooldown={},
            as_of_ns=day.closes,
            retry_ns=0,
            single_owner=True,
        )
        checks = [
            summary(result)["status"] == "ready",
            summary(denied)["status"] == "blocked",
            bar["minutes"] == 210 and bar["bar"]["volume"] == "210",
            not pending,
            allocation["add"] == [1] and allocation["release"] == [3],
        ]
        return dict(
            schema="fertile.finance/coverage-drill/v1",
            source="synthetic",
            passed=sum(checks),
            total=len(checks),
            summary=summary(result),
        )


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    children = parser.add_subparsers(dest="mode", required=True)
    children.add_parser("drill", help="exercise a synthetic local archive")
    inspect = children.add_parser(
        "check", help="verify a private inventory and optional export"
    )
    inspect.add_argument(
        "--previous",
        type=Path,
        action="append",
        default=[],
        help="repeat once per prior revision, newest to oldest",
    )
    for name in ("manifest", "approval", "objects", "seats", "weekly"):
        inspect.add_argument(
            "--" + name, type=Path, required=name in ("manifest", "approval")
        )
    match = children.add_parser(
        "match", help="verify a Paper v2 binding and archived evidence"
    )
    for name in ("template", "binding", "proof", "report", "details", "data"):
        match.add_argument("--" + name, type=Path, required=True)
    for action in ("publish", "pull"):
        sync = children.add_parser(
            action, help=f"{action} one approved metadata revision via Drive"
        )
        for name in ("state", "drive-config", "approval", "permit"):
            sync.add_argument("--" + name, type=Path, required=True)
        if action == "publish":
            sync.add_argument("--manifest", type=Path, required=True)
    args = parser.parse_args()
    try:
        if args.mode == "drill":
            result = drill()
            code = int(result["passed"] != result["total"])
        elif args.mode == "match":
            result = {"evidence": _match(args)}
            code = int(result["evidence"] != "historical")
        elif args.mode in ("publish", "pull"):
            _transfer(args)
            result, code = {"status": "metadata_verified"}, 0
        else:
            details = check(
                args.manifest,
                args.approval,
                previous=args.previous[0] if args.previous else None,
                ancestors=args.previous[1:],
                objects=args.objects,
                seats=args.seats,
            )
            result = summary(details)
            if args.weekly:
                _weekly(args.weekly, details)
            code = int(result["status"] != "ready")
    except (
        OSError,
        configparser.Error,
        ValueError,
        TypeError,
        KeyError,
        AttributeError,
        IndexError,
        RuntimeError,
        ArithmeticError,
        RecursionError,
        ImportError,
    ):
        result, code = {"status": "blocked", "error": "coverage_check_failed"}, 2
    print(json.dumps(result, sort_keys=True))
    return code


if __name__ == "__main__":
    raise SystemExit(main())
