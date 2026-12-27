"""One private append-only purchase ledger. No automatic retry of a billable call."""

from contextlib import contextmanager
from dataclasses import dataclass
import fcntl
import os
from pathlib import Path
import re
import secrets
from time import time_ns
from typing import Callable

from ..core.atomic_file import create_new
from ..core.research_plan import check_digest, digest, encode, exact
from .databento_history import Historical, check_delivery, usd
from .history_partitions import document
from .history_storage import digest as file_digest
from .history_storage import directory, external, flush, private
from .paid_coverage import SECOND, fields, instant, plan, proof, token

QUOTE_TTL = 900 * SECOND


def _save(root: Path, kind: str, key: str, data: dict) -> None:
    with create_new(root / f"{kind}-{check_digest(key)}.json") as stream:
        stream.write(encode({"sha256": digest(encode(data)), "data": data}))
    flush(root)


def _read(root: Path, kind: str, key: str) -> dict:
    item = document(private(root / f"{kind}-{check_digest(key)}.json"))
    if digest(encode(item["data"])) != item["sha256"]:
        raise ValueError("damaged receipt")
    return item["data"]


def initialize(root: Path) -> dict:
    external(root).mkdir(mode=0o700)
    flush(root.parent)
    marker = {"ledger_id": secrets.token_hex(32)}
    with create_new(directory(root) / "ledger.json") as stream:
        stream.write(encode(marker))
    flush(root)
    return marker


@contextmanager
def _locked(root: Path, *, shared: bool = False):
    fd = os.open(external(root), os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fcntl.flock(fd, fcntl.LOCK_NB | (fcntl.LOCK_SH if shared else fcntl.LOCK_EX))
        marker = document(private(directory(root) / "ledger.json"))
        yield check_digest(marker["ledger_id"])
    finally:
        os.close(fd)


def _attempts(root: Path):
    # The durable intent is the default unknown result, even after SIGKILL.
    attempts = sorted(root.glob("attempt-*.json"))
    for pattern in ("result-*.json", "quarantine-*.dbn"):
        for record in root.glob(pattern):
            key = check_digest(record.stem.split("-", 1)[1])
            if not (root / f"attempt-{key}.json").is_file():
                raise ValueError("missing historical intent")
    for path in attempts:
        key = check_digest(path.stem.removeprefix("attempt-"))
        item = _read(root, "attempt", key)
        quote = _read(root, "quote", key)
        if item["quote_id"] != key or digest(encode(quote)) != key:
            raise ValueError("unverifiable historical request")
        state = "unknown"
        if (root / f"result-{key}.json").exists():
            result = _read(root, "result", key)
            if result["quote_id"] != key or result["outcome"] not in (
                "received",
                "charged",
                "no_charge",
            ):
                raise ValueError("unverifiable historical result")
            state = result["outcome"]
        yield key, quote["request"], state


def status(root: Path) -> dict:
    with _locked(root, shared=True):
        return {
            "attempts": [
                {"quote_id": key, "request": request, "outcome": state}
                for key, request, state in _attempts(root)
            ]
        }


def _available(
    root: Path, request: dict, quote_id: str | None = None, quoted_ns: int | None = None
) -> None:
    for key, old, state in _attempts(root):
        if key == quote_id:
            raise ValueError("approval already consumed")
        if (
            old["dataset"] == request["dataset"]
            and old["contract_month"] == request["contract_month"]
            and old["symbol"][:2] == request["symbol"][:2]
            and old["schema"] == request["schema"]
            and old["start_ns"] < request["end_ns"]
            and request["start_ns"] < old["end_ns"]
        ):
            if state == "no_charge":
                if (
                    quoted_ns is not None
                    and quoted_ns <= _read(root, "result", key)["reconciled_ns"]
                ):
                    raise ValueError("new quote required after reconciliation")
                continue
            raise ValueError("prior or unresolved purchase overlaps this gap")


@dataclass(frozen=True)
class Inputs:
    root: Path
    coverage: Path
    grant: Path
    credential: Path

    def validate(
        self, ledger_id: str, gap_id: str, now: int, *, purchase: bool
    ) -> tuple[dict, bytes]:
        evidence = plan(self.coverage, now)
        request = evidence["gaps"].get(check_digest(gap_id))
        if not request:
            raise ValueError("no verified gap")
        grant = document(private(self.grant))
        fields(
            grant,
            "format ledger_id enabled account license_id credential_sha256 expires_ns rights ceiling_usd",
        )
        rights = grant["rights"]
        if (
            grant["format"] != "paid-grant.v1"
            or grant["ledger_id"] != ledger_id
            or grant["enabled"] is not True
            or not token(grant["account"])
            or not token(grant["license_id"])
            or instant(grant["expires_ns"]) <= now
            or not isinstance(rights, list)
            or "estimate" not in rights
            or (purchase and not {"paid_history", "record_local"} <= set(rights))
        ):
            raise ValueError("inactive historical grant")
        exact(grant["ceiling_usd"])
        key = private(self.credential).removesuffix(b"\n")
        if (
            not re.fullmatch(rb"[A-Za-z0-9_-]{16,128}", key)
            or digest(key) != grant["credential_sha256"]
        ):
            raise ValueError("credential does not match approved account")
        return {
            "ledger_id": ledger_id,
            "gap_id": gap_id,
            "reports": evidence["reports"],
            "request": request,
            "account_sha256": digest(grant["account"].encode()),
            "grant_sha256": digest(encode(grant)),
            "ceiling_usd": grant["ceiling_usd"],
        }, key


def _estimate(root, context, provider, key, clock):
    intent = {**context, "requested_ns": clock(), "nonce": secrets.token_hex(16)}
    identifier = digest(encode(intent))
    _save(root, "estimate", identifier, intent)
    raw = provider.cost(key, context["request"])
    price = usd(raw)
    response = {
        "estimate_id": identifier,
        "quoted_ns": clock(),
        "usd": price,
        "response_sha256": digest(raw),
    }
    _save(root, "cost", identifier, response)
    return response


def quote(
    inputs: Inputs,
    gap_id: str,
    *,
    provider: Historical,
    clock: Callable[[], int] = time_ns,
) -> dict:
    with _locked(inputs.root) as ledger:
        context, key = inputs.validate(ledger, gap_id, clock(), purchase=False)
        _available(inputs.root, context["request"])
        cost = _estimate(inputs.root, context, provider, key, clock)
        if inputs.validate(ledger, gap_id, clock(), purchase=False)[0] != context:
            raise ValueError("inputs changed during estimate")
        item = {**context, **cost}
        quote_id = digest(encode(item))
        _save(inputs.root, "quote", quote_id, item)
        return {
            "quote_id": quote_id,
            "request": context["request"],
            "usd": cost["usd"],
            "expires_ns": cost["quoted_ns"] + QUOTE_TTL,
            "ceiling_usd": context["ceiling_usd"],
        }


def _approval(path: Path, item: dict, now: int) -> dict:
    approval = document(private(path))
    fields(approval, "format action quote_id maximum_usd expires_ns")
    if (
        approval["format"] != "paid-approval.v1"
        or approval["action"] != "DOWNLOAD_ONCE"
        or approval["quote_id"] != digest(encode(item))
        or not item["quoted_ns"]
        <= now
        < instant(approval["expires_ns"])
        <= item["quoted_ns"] + QUOTE_TTL
        or not exact(item["usd"])
        <= exact(approval["maximum_usd"])
        <= exact(item["ceiling_usd"])
    ):
        raise ValueError("missing, changed, expired or over-budget authorization")
    return approval


def download(
    inputs: Inputs,
    quote_id: str,
    approval: Path,
    *,
    provider: Historical,
    clock: Callable[[], int] = time_ns,
) -> dict:
    root = inputs.root
    with _locked(root) as ledger:
        item = _read(root, "quote", quote_id)
        if digest(encode(item)) != quote_id:
            raise ValueError("modified quote")
        request = item["request"]
        _available(root, request, quote_id, item["quoted_ns"])

        def validate():
            context, key = inputs.validate(
                ledger, item["gap_id"], clock(), purchase=True
            )
            if any(item[k] != v for k, v in context.items()):
                raise ValueError("changed historical inputs")
            return context, key, _approval(approval, item, clock())

        context, key, permit = validate()
        latest = _estimate(root, context, provider, key, clock)
        if exact(latest["usd"]) != exact(item["usd"]) or validate()[2] != permit:
            raise ValueError("re-quote and renew approval")
        target = root / f"quarantine-{quote_id}.dbn"
        with create_new(target) as stream:
            _save(
                root,
                "attempt",
                quote_id,
                {
                    "quote_id": quote_id,
                    "approval": permit,
                    "recheck": latest,
                    "started_ns": clock(),
                },
            )
            if validate()[2] != permit:
                raise ValueError("approval changed")
            provider.download(key, request, stream)
        flush(root)
        check_delivery(target, request)
        result = {
            "quote_id": quote_id,
            "outcome": "received",
            "received_ns": clock(),
            "sha256": file_digest(target),
            "bytes": target.stat().st_size,
        }
        _save(root, "result", quote_id, result)
        return result


def reconcile(root: Path, receipt: Path, *, clock: Callable[[], int] = time_ns) -> dict:
    """Operator-reviewed invoice or vendor response. Does not authorize a retry."""
    data = document(private(receipt))
    fields(
        data,
        "format quote_id account reviewed reviewed_ns outcome actual_usd proof_sha256",
    )
    key = check_digest(data["quote_id"])
    with _locked(root):
        if not any(k == key and state == "unknown" for k, _, state in _attempts(root)):
            raise ValueError("no unresolved matching attempt")
        item = _read(root, "quote", key)
        started = _read(root, "attempt", key)["started_ns"]
        if (
            data["format"] != "paid-reconciliation.v1"
            or data["reviewed"] is not True
            or not started <= instant(data["reviewed_ns"]) <= clock()
            or data["outcome"] not in ("charged", "no_charge")
            or not token(data["account"])
            or digest(data["account"].encode()) != item["account_sha256"]
            or (exact(data["actual_usd"]) != 0 and data["outcome"] == "no_charge")
        ):
            raise ValueError("unconfirmed billing result")
        proof(receipt.parent, data["proof_sha256"])
        data.pop("account")
        data["reconciled_ns"] = clock()
        _save(root, "result", key, data)
        return {"quote_id": key, "outcome": data["outcome"]}
