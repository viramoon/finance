"""Explicit, metadata-only coverage exchange. No sync, deletion or raw archive access."""

from collections.abc import Callable
from time import time_ns

from ...core.epoch import unix_nanos
from ...core.market_protocol import U64Text
from ...core.research_plan import (
    check_digest,
    check_int,
    decode,
    digest,
    encode,
    verify,
)
from ...domain.research_inventory import check_approval, inspect_inventory
from .exchange import put
from .storage import Drive, Folder, Local

MAX_MANIFEST = 64 * 1024**2


def _target(folder: Folder, state: Local) -> str:
    if isinstance(folder, Drive) and folder.remote == "research-in:":
        return folder.folder_id
    if isinstance(folder, Local):
        if folder.root.is_relative_to(state.root) or state.root.is_relative_to(
            folder.root
        ):
            raise ValueError("separate local fixtures and witnesses")
        return digest(str(folder.root).encode())
    raise ValueError("unknown metadata destination")


def transfer(
    folder: Folder,
    state: Local,
    *,
    approval: dict,
    permit: dict,
    manifest: dict | None = None,
    current: Callable[[], None] | None = None,
) -> None:
    """Publish one reviewed inventory, or pull exactly one independently pinned revision.

    Use one dedicated instance of Drive per invocation. The sender and each receiver
    maintain their own chain, beginning at revision 1. Never discover a mutable latest.
    """
    target = _target(folder, state)
    key = check_approval(approval, time_ns(), transfer=True)
    action = "publish" if manifest is not None else "pull"
    if (
        set(permit)
        != {
            "schema",
            "tracker",
            "input",
            "action",
            "revision",
            "previous",
            "approval_sha256",
            "expires_ns",
            "metadata_only",
        }
        or permit["schema"] != "fertile.finance/coverage-transfer/v1"
        or permit["input"] != target
        or permit["action"] != action
        or permit["metadata_only"] is not True
        or permit["approval_sha256"] != digest(encode(approval))
    ):
        raise PermissionError("unapproved metadata transfer")
    tracker = check_digest(permit["tracker"])
    revision = permit["revision"]
    check_int(revision, low=1, high=2**31 - 1)
    parent = permit["previous"]
    if revision > 1:
        check_digest(parent)
    elif parent is not None:
        raise ValueError("unexpected coverage parent")
    expires = min(
        unix_nanos(U64Text(item["expires_ns"]).integer)
        for item in [permit, *approval["grants"].values()]
    )

    def check_time():
        if current:
            current()
        if time_ns() >= expires:
            raise PermissionError("expired coverage transfer")

    check_time()
    outbound = verify(encode(manifest), key) if manifest is not None else None
    if outbound and len(outbound) > MAX_MANIFEST:
        raise ValueError("oversized coverage projection")
    if isinstance(folder, Drive):
        # Drive calls check before and after each subprocess and caps its timeout.
        folder.check = check_time
        folder.expires_at = expires // 1_000_000_000

    def ref(n: int) -> str:
        return f"coverage-ref-{tracker}-{n}.json"

    def blob(hash_value: str) -> str:
        return f"coverage-{hash_value}.json"

    def history():
        # The parent is still visible remotely. Older evidence comes only
        # from this controller's pinned local copies, never a fresh download.
        expected = parent
        for n in range(revision - 1, 0, -1):
            check_time()
            key = check_digest(expected)
            prior = state.require(ref(n))
            if n == revision - 1 and folder.require(ref(n)) != prior:
                raise ValueError("coverage parent changed")
            item = decode(verify(state.require(blob(key), MAX_MANIFEST), key))
            expected = item["previous"]
            if prior != encode(
                dict(revision=n, previous=expected, manifest_sha256=key)
            ):
                raise ValueError("coverage history not witnessed")
            yield item

    marker = encode(dict(revision=revision, previous=parent, manifest_sha256=key))
    with state.locked():
        state.put("coverage.id", digest(encode([tracker, target])).encode())
        ancestors = history()
        previous = next(ancestors, None)
        check_time()
        published = folder.get(ref(revision))
        if published != marker and (published is not None or manifest is None):
            raise ValueError("missing or conflicting coverage marker")
        local = state.get(ref(revision))
        if local is not None and (local != marker or published != local):
            raise ValueError("witnessed coverage marker changed")
        if outbound is None:
            check_time()
            data = verify(folder.require(blob(key), MAX_MANIFEST), key)
        else:
            data = outbound
        body = decode(data)
        if (
            len(data) > MAX_MANIFEST
            or body["revision"] != revision
            or body["previous"] != parent
        ):
            raise ValueError("unexpected coverage version")
        review = inspect_inventory(
            body, approval, now_ns=time_ns(), previous=previous, ancestors=ancestors
        )
        if {"permission", "untracked"} & set(review["issues"]):
            raise PermissionError("review all covered series before transfer")
        check_time()
        if manifest is not None:
            # A retry after a lost reply must verify the same bytes. A visible
            # commit without its payload is corruption and is never repaired here.
            if published is None:
                put(folder, blob(key), data)
                check_time()
                put(folder, ref(revision), marker)
            else:
                verify(folder.require(blob(key), MAX_MANIFEST), key)
        check_time()
        if folder.require(ref(revision)) != marker:
            raise ValueError("commit changed during verification")
        state.put(blob(key), data)
        check_time()
        state.put(ref(revision), marker)
