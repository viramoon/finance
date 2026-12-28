"""Operator-side import of approved development objects into an offline workspace."""

from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

from ...data_layer.research_drive_snapshot import (
    LocalDirectoryTransport,
    _manifest_relpath_for_ref,
    RESEARCH_SNAPSHOT_INDEX_SCHEMA,
    pull_research_partitions,
)
from ...core.research_plan import encode as index_bytes
from ..lab_files import encode, locked
from .data import INDEX, LARGE_BYTES, Query, entries, local, require, verified
from .evidence import audit
from .cleaning import location, read_cleaning


def _plan(transport, sources, limit):
    catalog = {ref: entry for ref, entry in entries(transport)}
    requests = []
    selected = {}
    total = 0
    for request in sources:
        require(
            request.digest and request.version is not None,
            "resolve ws.source before mirroring",
        )
        q = Query(transport, request)
        require(q.manifest.envelope.license.cross_device, "no cross-device grant")
        requests.append(q)
        if q.ref in selected:
            continue
        entry = catalog[q.ref]
        expected = _manifest_relpath_for_ref(q.ref.kind, q.ref.id, q.ref.version)
        require(entry["manifest_relpath"] == expected, "unexpected manifest location")
        total += sum(p.size_bytes for p in q.manifest.partitions)
        require(
            total <= limit, "object budget exceeded, narrow or submit a managed task"
        )
        selected[q.ref] = (entry, q.manifest)
    require(selected, "select at least one data domain")
    return selected, requests


def _copy(transport, destination, ref, entry, m):
    manifest_path = entry["manifest_relpath"]
    blob = transport.get_bytes(manifest_path, max_bytes=32 * 1024**2)
    destination.put_bytes(manifest_path, blob)
    for part in m.partitions:
        require(
            part.relpath.startswith("partitions/" + ref.kind + "/")
            and part.visibility_partition == "dev",
            "unexpected development partition",
        )
        raw = transport.get_bytes(part.relpath, max_bytes=part.size_bytes)
        require(
            len(raw) == part.size_bytes
            and "sha256:" + sha256(raw).hexdigest() == part.sha256,
            "development partition digest changed",
        )
        destination.put_bytes(part.relpath, raw)
    report = read_cleaning(transport, m)
    if report is not None:
        destination.put_bytes(location(ref), encode(report))


def mirror(
    root: Path, transport, sources, *, max_bytes=LARGE_BYTES, require_cleaning=True
):
    """Import whole immutable objects. Never copy an incoming index or overwrite a version.

    List the exact domains requested. A local mirror cannot observe a later remote
    withdrawal while disconnected. Before shipping results, check the current source.
    """
    return _install(
        root,
        transport,
        sources,
        max_bytes,
        lambda q: audit(q, require_cleaning=require_cleaning),
    )


def _install(root, transport, sources, max_bytes, inspect):
    """A check on the staged bytes must succeed before updating the catalog."""
    require(
        type(max_bytes) is int and max_bytes > 0,
        "expected positive maximum transfer size",
    )
    selected, requests = _plan(transport, sources, max_bytes)
    subset = {f"{r.kind}:{r.id}:{r.version_key}": e for r, (e, _) in selected.items()}
    with TemporaryDirectory(dir=root, prefix=".verify-") as directory:
        staged = LocalDirectoryTransport(Path(directory))
        for ref, (entry, m) in selected.items():
            _copy(transport, staged, ref, entry, m)
        staged.put_bytes(
            INDEX,
            index_bytes(dict(schema=RESEARCH_SNAPSHOT_INDEX_SCHEMA, datasets=subset)),
        )
        checks = []
        for ref, (entry, m) in selected.items():
            result = pull_research_partitions(
                staged, ref, execution_venue="local_worker"
            )
            require(
                m.manifest_digest == result.manifest_digest
                and len(result.rows) == sum(p.row_count for p in m.partitions),
                "incomplete object readback",
            )
        for q in requests:
            query = Query(staged, q.request)
            require(q.pin() == query.pin(), "staged data changed")
            checks.append(inspect(query))
            q.recheck()
        with locked(root):
            (root / "dev").mkdir(mode=0o700, exist_ok=True)
            dest = local(root)
            require(
                dest.target_identity() != transport.target_identity(),
                "source and local mirror must be separate",
            )
            combined = {}
            if dest.exists(INDEX):
                for ref, entry in entries(dest):
                    verified(dest, ref, entry)
                    name = f"{ref.kind}:{ref.id}:{ref.version_key}"
                    require(
                        name not in subset or subset[name] == entry,
                        "local version conflict",
                    )
                    combined[name] = entry
            for ref, (entry, m) in selected.items():
                _copy(staged, dest, ref, entry, m)
            for q in requests:
                q.recheck()
            dest.put_bytes(
                INDEX,
                index_bytes(
                    dict(
                        schema=RESEARCH_SNAPSHOT_INDEX_SCHEMA,
                        datasets={**combined, **subset},
                    )
                ),
                immutable=False,
            )
            for q in requests:
                require(
                    Query(dest, q.request).pin() == q.pin(),
                    "local object verification failed",
                )
        return checks
