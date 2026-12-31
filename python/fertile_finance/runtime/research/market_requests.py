"""Production tick for a scoped, non-executable Drive inbox. No Colab imports."""

from pathlib import Path
from hashlib import sha256
import re
import time

from ...core.research_plan import decode, encode
from ...data_layer.research_drive_snapshot import (
    assert_disjoint_targets,
    TransportUnavailableError,
    _resolve_pinned_manifest,
)
from ..lab_files import Refused, digest, locked, optional, store
from ..unified.cleaning import read_cleaning
from .data_request import PREFIX, DAYS, MarketRequest, MAX_PLAN, MAX_RECEIPT, checked
from .market_inputs import MarketPreparer, REASONS, summary, PENDING

REQUEST = re.compile(r"market/requests/([0-9a-f]{64})\.json")
RECEIPT = "market-receipt.v2"


def result(plan, datasets, expires_at):
    state, code = summary({row["code"] for row in datasets if row["state"] != "ready"})
    return dict(
        schema=RECEIPT,
        request=plan.key,
        state=state,
        code=code,
        required=sum(r["required"] for r in datasets),
        verified=sum(r["verified"] for r in datasets),
        datasets=datasets,
        expires_at=expires_at,
    )


def check_receipt(plan, raw):
    """Do not accept a partial, moved, reordered or relabeled delivery."""
    from ...core.object_ref import ObjectRef
    from ...data_layer.history_partitions import VERSION

    value = decode(raw)
    checked(isinstance(value, dict))
    groups = {}
    for p in plan.parts:
        groups.setdefault(p.group, []).append(p)
    expires = value["expires_at"]
    checked(
        type(expires) is int
        and (
            expires == plan.expires_at
            if plan.expires_at is not None
            else expires - plan.created_at in range(DAYS, 8 * DAYS, DAYS)
        )
    )
    datasets = value["datasets"]
    checked(isinstance(datasets, list) and len(datasets) == len(groups))
    for (_, parts), row in zip(sorted(groups.items()), datasets, strict=True):
        route = parts[0].route
        checked(
            isinstance(row, dict)
            and set(row)
            == set(route)
            | {"verified", "required", "state", "code", "output", "provenance"}
            and all(row[k] == v for k, v in route.items())
        )
        state, code = row["state"], row["code"]
        n, ok = row["required"], row["verified"]
        checked(type(n) is type(ok) is int and 0 <= ok <= n == len(parts))
        source = row["provenance"]
        if source is not None:
            checked(
                isinstance(source, dict)
                and set(source)
                == {"source", "product", "version", "stream", "basis", "volume"}
                and all(
                    isinstance(v, str) and VERSION.fullmatch(v) for v in source.values()
                )
                and all(route[k] == source[k] for k in ("source", "product"))
                and (not route["version"] or route["version"] == source["version"])
            )
        data = row["output"]
        if state == "ready":
            checked(
                code == "verified" and source and n == ok and isinstance(data, dict)
            )
            checked(set(data) == {"ref", "manifest", "cleaning_sha256"})
            checked(re.fullmatch("[0-9a-f]{64}", data["cleaning_sha256"]))
            checked(re.fullmatch("sha256:[0-9a-f]{64}", data["manifest"]))
            ref = ObjectRef.from_dict(data["ref"])
            expected = (
                "dataset_options"
                if parts[0].asset.kind == "option" and parts[0].dataset != "option_ohlc"
                else "dataset_bars"
            )
            checked(
                ref.kind == expected
                and ref.version == 1
                and re.fullmatch("feeds/market/[0-9a-f]{64}", ref.id)
            )
        else:
            checked(
                data is None and state in ("blocked", "pending") and code in REASONS
            )
            checked((state == "pending") == (code in PENDING))
    checked(encode(result(plan, datasets, expires)) == raw)
    return value


def write_verified(transport, path, payload, *, immutable):
    if (
        not transport.exists(path)
        or transport.get_bytes(path, max_bytes=MAX_RECEIPT) != payload
    ):
        transport.put_bytes(path, payload, immutable=immutable)
    checked(
        transport.get_bytes(path, max_bytes=MAX_RECEIPT) == payload, "missing readback"
    )


def advance(preparer: MarketPreparer, plan: MarketRequest, **options) -> dict:
    prepared = preparer.prepare_data(plan, **options)
    dev = preparer.publisher.development
    reports = []
    for item in prepared.datasets:
        row = dict(item)
        ref = row["output"]
        if ref is not None:
            manifest = _resolve_pinned_manifest(dev, ref)
            report = read_cleaning(dev, manifest)
            env = manifest.envelope
            checked(
                report
                and env.visibility_partition == "dev"
                and env.quality_status == "verified"
                and env.review_state == "approved"
                and env.ref == ref
            )
            row["output"] = dict(
                ref=ref.to_dict(),
                manifest=manifest.manifest_digest,
                cleaning_sha256=digest(report),
            )
        reports.append(row)
    return result(plan, reports, prepared.expires_at)


def migrate_feedback(inbox):
    """Copy verified historical review notes once, with no import authorization."""
    from ..lab_files import decode as lab_decode
    from ..unified.feedback import LIMIT, validate

    moved = invalid = 0
    for path in inbox.list_files("data-only/feedback"):
        match = re.fullmatch(r"data-only/feedback/([a-f0-9]{64})\.json", path)
        if match:
            raw = inbox.get_bytes(path, max_bytes=LIMIT)
            try:
                checked(digest(validate(lab_decode(raw))) == match[1])
            except (ValueError, TypeError, Refused, KeyError, RecursionError):
                invalid += 1
                continue
            write_verified(
                inbox, f"{PREFIX}/feedback/{match[1]}.json", raw, immutable=True
            )
            moved += 1
    return dict(migrated=moved, invalid=invalid)


def migrated_request(raw, old):
    """One-way conversion shared by the offline SDK journal and owner cutover."""
    checked(len(raw) <= 4096)
    value = decode(raw)
    checked(
        sha256(raw).hexdigest() == old
        and isinstance(value, dict)
        and encode(value) == raw
        and value.pop("schema", None) == "market-request.v1"
        and value.pop("kind", None) == "data_only"
        and type(value.get("priority")) is type(value.get("expires_at")) is int
        and set(value)
        == {
            "instrument_id",
            "frequency",
            "start_date",
            "end_date",
            "created_at",
            "expires_at",
            "priority",
        }
    )
    route = {k: value.pop(k) for k in ("instrument_id", "frequency")}
    plan = MarketRequest(requirements=[route], **value)
    checked(plan.parts[0].asset.kind != "option")
    return plan


def migrate_requests(preparer, inbox, outbox, state_dir):
    """One cutover pass after the old reader stopped. Never overwrite an audit record."""
    preparer.publisher.check_exchange(inbox, outbox)
    assert_disjoint_targets(inbox, outbox)
    counts = dict(migrated=0, settled=0, remaining=0, invalid=0)
    with locked(state_dir):
        for path in sorted(inbox.list_files("data-only/requests")):
            match = re.fullmatch(r"data-only/requests/([a-f0-9]{64})\.json", path)
            if not match:
                continue
            old = match[1]
            marker = "migration/" + old + ".json"
            try:
                if optional(state_dir / marker) is not None:
                    counts["settled"] += 1
                    continue
                raw = inbox.get_bytes(path, max_bytes=4096)
                plan = migrated_request(raw, old)
                active = (
                    plan.expires_at is not None
                    and plan.expires_at > int(time.time())
                    and not outbox.exists("data-only/receipts/" + old + ".json")
                )
                if active:
                    write_verified(inbox, plan.path, plan.encode(), immutable=True)
                preparer._clear(old)
                store(state_dir, marker, {"request": plan.key if active else None})
                counts["migrated" if active else "settled"] += 1
            except (OSError, TransportUnavailableError):
                counts["remaining"] += 1
            except (
                Refused,
                TypeError,
                KeyError,
                ValueError,
                RecursionError,
                ArithmeticError,
            ):
                counts["invalid"] += 1
        return dict(complete=counts["remaining"] == 0, **counts)


def process_requests(
    preparer: MarketPreparer,
    inbox,
    outbox,
    state_dir: Path,
    *,
    limit=16,
    default_priority=1,
    default_ttl_days=1,
    cancelled=None,
    on_progress=None,
    lab_root: Path | None = None,
):
    """One bounded pass. A failed write is retried by key, never recorded as delivered.

    Rotate over outstanding requests even when one source is unavailable. A terminal
    receipt is immutable. Progress may be replaced and never authorizes a study.
    A private marker binds a failed terminal status to its original lab and
    exact receipt. Replay the projection only, never the acquisition.
    """
    checked(type(limit) is int and 1 <= limit <= 128)
    preparer.publisher.check_exchange(inbox, outbox)
    assert_disjoint_targets(inbox, outbox)
    counts = dict(
        ready=0, pending=0, blocked=0, invalid=0, unavailable=0, projection_failed=0
    )
    project = lab_root is not None or on_progress is not None
    with locked(state_dir):
        names = [
            n for n in inbox.list_files(f"{PREFIX}/requests") if REQUEST.fullmatch(n)
        ]
        if len(names) != len(set(names)):
            raise ValueError("duplicate market keys")
        terminals = set(outbox.list_files(f"{PREFIX}/receipts"))
        scope = digest(
            [str(lab_root), inbox.target_identity(), outbox.target_identity()]
        )
        folder = f"projection/{scope}"
        retry = (
            {p.name for p in (state_dir / folder).glob("*.json")} if project else set()
        )
        names = sorted(
            n
            for n in names
            if n.replace("/requests/", "/receipts/") not in terminals
            or n.rsplit("/", 1)[-1] in retry
        )
        last = optional(state_dir / "cursor.json") or ""
        rotation = [n for n in names if n > last] + [n for n in names if n <= last]
        for name in rotation[:limit]:
            store(state_dir, "cursor.json", name, replace=True)
            try:
                plan = MarketRequest.parse(inbox.get_bytes(name, max_bytes=MAX_PLAN))
                checked(plan.path == name)
                marker = f"{folder}/{plan.key}.json"
                saved = False
                if plan.receipt in terminals:
                    raw = outbox.get_bytes(plan.receipt, max_bytes=MAX_RECEIPT)
                    outcome = check_receipt(plan, raw)
                    checked(outcome["state"] in ("ready", "blocked"))
                    checked(digest(outcome) == optional(state_dir / marker))
                    saved = terminal = True
                else:
                    cancel = bool(cancelled and cancelled(plan.key))
                    if inbox.exists(plan.cancellation):
                        checked(
                            inbox.get_bytes(plan.cancellation, max_bytes=512)
                            == plan.cancel_bytes()
                        )
                        cancel = True
                    outcome = advance(
                        preparer,
                        plan,
                        default_priority=default_priority,
                        default_ttl_days=default_ttl_days,
                        cancelled=cancel,
                    )
                    terminal = outcome["state"] != "pending"
                    path = plan.receipt if terminal else plan.progress
                    raw = encode(outcome)
                    check_receipt(plan, raw)
                    if terminal and project:
                        try:
                            store(state_dir, marker, digest(outcome), replace=True)
                            saved = True
                        except (OSError, ValueError, Refused):
                            counts["projection_failed"] += 1
                    write_verified(outbox, path, raw, immutable=terminal)
                    counts[outcome["state"]] += 1
                if project:
                    from ..unified.feedback import transfer

                    try:
                        if on_progress is not None:
                            on_progress(outcome)
                        if lab_root is not None:
                            transfer(lab_root, plan, outcome)
                        if saved:
                            (state_dir / marker).unlink(missing_ok=True)
                    except (OSError, ValueError, Refused):
                        counts["projection_failed"] += 1
            except (OSError, TransportUnavailableError):
                counts["unavailable"] += 1
            except (
                Refused,
                KeyError,
                TypeError,
                ValueError,
                OverflowError,
                ArithmeticError,
                RecursionError,
            ):
                counts["invalid"] += 1

        return {
            **counts,
            "remaining": max(0, len(names) - limit),
            "checked_at": int(time.time()),
        }
