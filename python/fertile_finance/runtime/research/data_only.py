"""Production tick for a scoped, non-executable Drive inbox. No Colab imports."""

from pathlib import Path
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
from .data_request import PREFIX, DataPlan, MAX_PLAN, MAX_RECEIPT, checked
from .market_inputs import MarketPreparer, REASONS

REQUEST = re.compile(r"data-only/requests/([0-9a-f]{64})\.json")
RECEIPT = "market-receipt.v1"


def result(plan, state, code, *, required=0, verified=0, dataset=None) -> dict:
    return dict(
        schema=RECEIPT,
        kind="data_only",
        request=plan.key,
        state=state,
        code=code,
        required=required,
        verified=verified,
        dataset=dataset,
    )


def check_receipt(plan, raw):
    value = decode(raw)
    checked(isinstance(value, dict) and encode(value) == raw)
    state = value["state"]
    code = value["code"]
    n, ok = value["required"], value["verified"]
    checked(type(n) is type(ok) is int and 0 <= ok <= n <= 100000)
    data = value["dataset"]
    checked(value == result(plan, state, code, required=n, verified=ok, dataset=data))
    if state == "ready":
        checked(code == "verified" and n == ok > 0 and isinstance(data, dict))
        checked(set(data) == {"ref", "manifest", "cleaning_sha256"})
        checked(re.fullmatch("[0-9a-f]{64}", data["cleaning_sha256"]))
    else:
        checked(data is None and state in ("blocked", "pending") and code in REASONS)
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


def advance(preparer: MarketPreparer, plan: DataPlan) -> dict:
    prepared = preparer.prepare_data(plan)
    status = prepared.status
    n, ok = status["required"], status["verified"]
    if not status["ready"]:
        codes = [g["code"] for g in status["gaps"]]
        code = next(
            (c for c in codes if c not in {"missing", "deferred", "syncing"}), codes[0]
        )
        return result(plan, status["state"], code, required=n, verified=ok)
    ref = prepared.dataset
    if ref is None:
        raise ValueError("missing verified market object")
    dev = preparer.publisher.development
    m = _resolve_pinned_manifest(dev, ref)
    report = read_cleaning(dev, m)
    checked(
        report
        and m.envelope.visibility_partition == "dev"
        and m.envelope.quality_status == "verified"
        and m.envelope.review_state == "approved"
    )
    return result(
        plan,
        "ready",
        "verified",
        required=n,
        verified=ok,
        dataset=dict(
            ref=ref.to_dict(),
            manifest=m.manifest_digest,
            cleaning_sha256=digest(report),
        ),
    )


def process_requests(
    preparer: MarketPreparer,
    inbox,
    outbox,
    state_dir: Path,
    *,
    limit=16,
    lab_root: Path | None = None,
):
    """One bounded pass. A failed write is retried by key, never recorded as delivered.

    Rotate over outstanding requests even when one source is unavailable. A terminal
    receipt is immutable. Progress may be replaced and never authorizes a study.
    """
    checked(type(limit) is int and 1 <= limit <= 128)
    preparer.publisher.check_exchange(inbox, outbox)
    assert_disjoint_targets(inbox, outbox)
    counts = dict(
        ready=0, pending=0, blocked=0, invalid=0, unavailable=0, projection_failed=0
    )
    with locked(state_dir):
        names = [
            n for n in inbox.list_files(f"{PREFIX}/requests") if REQUEST.fullmatch(n)
        ]
        if len(names) != len(set(names)):
            raise ValueError("duplicate data_only keys")
        terminals = set(outbox.list_files(f"{PREFIX}/receipts"))
        names = sorted(
            n for n in names if n.replace("/requests/", "/receipts/") not in terminals
        )
        last = optional(state_dir / "cursor.json") or ""
        rotation = [n for n in names if n > last] + [n for n in names if n <= last]
        for name in rotation[:limit]:
            store(state_dir, "cursor.json", name, replace=True)
            try:
                plan = DataPlan.parse(inbox.get_bytes(name, max_bytes=MAX_PLAN))
                checked(plan.path == name)
                outcome = advance(preparer, plan)
                terminal = outcome["state"] != "pending"
                path = plan.receipt if terminal else plan.progress
                raw = encode(outcome)
                check_receipt(plan, raw)
                write_verified(outbox, path, raw, immutable=terminal)
                counts[outcome["state"]] += 1
                if lab_root is not None:
                    from ..unified.feedback import transfer

                    try:
                        transfer(lab_root, plan, outcome)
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
