"""Immutable, read-after-write objects. Publish a receipt only after rechecking the manifest."""

from collections.abc import Callable
from hashlib import sha256
import json
import re

from ..core.contract_spec import canonical, fingerprint, require
from .research_drive_snapshot import ResearchSnapshotTransport

FILENAME = re.compile(r"[a-z][a-z0-9_]{0,64}\.(csv|json|jsonl|parquet)")


def put_once(
    store: ResearchSnapshotTransport, name: str, body: bytes, authorize: Callable
):
    authorize()
    if not store.exists(name):
        authorize()
        store.put_bytes(name, body, immutable=True)
    authorize()
    require(store.get_bytes(name, max_bytes=len(body)) == body, "object_conflict")


def publish(
    store: ResearchSnapshotTransport,
    base: str,
    objects: dict[str, bytes],
    metadata: dict,
    authorize: Callable,
):
    authorize()
    require(
        objects
        and "manifest.json" not in objects
        and "receipt.json" not in objects
        and all(FILENAME.fullmatch(k) for k in objects),
        "invalid_names",
    )
    files = {
        name: {"sha256": sha256(data).hexdigest(), "size": len(data)}
        for name, data in objects.items()
    }
    manifest = {"schema": "market-objects.v1", "objects": files, "metadata": metadata}
    generation = fingerprint(manifest)
    prefix = f"{base}/{generation}"
    for name, data in sorted(objects.items()):
        put_once(store, prefix + "/" + name, data, authorize)
    put_once(store, prefix + "/manifest.json", canonical(manifest), authorize)
    receipt = {
        "manifest_sha256": generation,
        "prefix": prefix,
        "destination": fingerprint(store.target_identity()),
    }
    put_once(store, prefix + "/receipt.json", canonical(receipt), authorize)
    return receipt


def read_verified(store: ResearchSnapshotTransport, receipt: dict, authorize: Callable):
    authorize()
    prefix = receipt["prefix"]
    require(
        receipt["destination"] == fingerprint(store.target_identity())
        and prefix.endswith("/" + receipt["manifest_sha256"]),
        "wrong_destination",
    )
    require(
        store.get_bytes(prefix + "/receipt.json", max_bytes=4096) == canonical(receipt),
        "receipt_conflict",
    )
    manifest = store.get_bytes(prefix + "/manifest.json", max_bytes=1024 * 1024)
    require(
        sha256(manifest).hexdigest() == receipt["manifest_sha256"], "manifest_conflict"
    )
    info = json.loads(manifest)
    require(info["schema"] == "market-objects.v1", "unknown_schema")
    output = {}
    for name, expected in info["objects"].items():
        require(
            FILENAME.fullmatch(name) and 0 <= expected["size"] <= 512 * 1024 * 1024,
            "invalid_manifest",
        )
        authorize()
        body = store.get_bytes(prefix + "/" + name, max_bytes=expected["size"])
        require(
            len(body) == expected["size"]
            and sha256(body).hexdigest() == expected["sha256"],
            "corrupt_partition",
        )
        output[name] = body
    authorize()
    return info["metadata"], output
