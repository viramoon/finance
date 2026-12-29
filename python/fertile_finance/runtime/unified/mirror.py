"""Verify requested immutable development partitions before publishing local coverage."""

from hashlib import sha256
from pathlib import Path
from tempfile import TemporaryDirectory

from ...data_layer.research_drive_snapshot import (
    LocalDirectoryTransport,
    _read_verified_partition,
    RESEARCH_SNAPSHOT_INDEX_SCHEMA,
)
from ...core.research_plan import encode as index_bytes
from ..lab_files import encode, locked
from .data import (
    INDEX,
    LARGE_BYTES,
    Query,
    available_parts,
    entries,
    local,
    require,
    verified,
)
from .evidence import audit
from .cleaning import location, read_cleaning


def _slot(ref):
    return f"{ref.kind}:{ref.id}:{ref.version_key}"


def _base(entry):
    return {k: v for k, v in entry.items() if k != "local_partitions"}


def _coverage(entry, manifest, ids):
    result = _base(entry)
    if len(ids) != len(manifest.partitions):
        result["local_partitions"] = sorted(ids)
    return result


def _cached(dest, sources):
    # Unrelated expired objects must not block a new import, and must not
    # disappear when committing an index with an expanded slice.
    keys = {(s.domain, s.version, s.digest) for s in sources}
    cached = {}
    if dest.exists(INDEX):
        for ref, entry in entries(dest):
            ids = set()
            if (ref.id, ref.version, ref.digest) in keys:
                manifest = verified(dest, ref, entry)
                ids.update(p.partition_id for p in available_parts(manifest, entry))
            cached[_slot(ref)] = (entry, ids)
    return cached


def _plan(transport, sources, cached):
    catalog = {ref: entry for ref, entry in entries(transport)}
    requests = []
    selected = {}
    for request in sources:
        require(
            request.digest and request.version is not None,
            "resolve ws.source before mirroring",
        )
        q = Query(transport, request)
        require(q.manifest.envelope.license.cross_device, "no cross-device grant")
        requests.append(q)
        entry = catalog[q.ref]
        key = _slot(q.ref)
        if key in cached:
            require(_base(cached[key][0]) == _base(entry), "local version conflict")
        parts = selected.setdefault(q.ref, (entry, q.manifest, {}))[2]
        matched = list(q.partitions())
        require(matched, "no matching development partitions")
        parts.update((p.partition_id, p) for p in matched)
    require(selected, "select at least one data domain")
    size = total = count = scan = 0
    for ref, (_, m, parts) in selected.items():
        ids = cached.get(_slot(ref), (None, set()))[1]
        total += sum(p.size_bytes for p in m.partitions)
        size += sum(p.size_bytes for k, p in parts.items() if k not in ids)
        count += len(parts)
        scan += sum(p.size_bytes for p in parts.values())
    return (
        selected,
        requests,
        dict(
            partitions=count,
            transfer_bytes=size,
            full_object_bytes=total,
            scan_bytes=scan,
        ),
    )


def estimate(root, transport, sources):
    """Deduplicated partition payload. Catalog, manifest and cleaning bytes are separate."""
    sources = list(sources)
    with locked(root):
        cached = _cached(local(root), sources) if (root / "dev").exists() else {}
    return _plan(transport, sources, cached)[2]


def _copy(transport, destination, ref, entry, m, parts, cache=None):
    path = entry["manifest_relpath"]
    destination.put_bytes(path, transport.get_bytes(path, max_bytes=32 * 1024**2))
    for ident, part in parts.items():
        require(
            part.relpath.startswith("partitions/" + ref.kind + "/")
            and part.visibility_partition == "dev",
            "unexpected development partition",
        )
        origin = cache[0] if cache and ident in cache[1] else transport
        raw = origin.get_bytes(part.relpath, max_bytes=part.size_bytes)
        require(
            len(raw) == part.size_bytes
            and "sha256:" + sha256(raw).hexdigest() == part.sha256,
            "development partition digest changed",
        )
        destination.put_bytes(part.relpath, raw)
    report = read_cleaning(transport, m)
    if report is not None:
        destination.put_bytes(location(ref), encode(report))


def _index(entries):
    return index_bytes(dict(schema=RESEARCH_SNAPSHOT_INDEX_SCHEMA, datasets=entries))


def mirror(
    root: Path,
    transport,
    sources,
    *,
    max_bytes=LARGE_BYTES,
    require_cleaning=True,
    observations=False,
):
    """Import only intersecting partitions. Recheck remote authorization on each import."""
    return _install(
        root,
        transport,
        sources,
        max_bytes,
        lambda q: audit(
            q, require_cleaning=require_cleaning, observations=observations
        ),
    )


def _install(root, transport, sources, max_bytes, inspect):
    require(
        type(max_bytes) is int and max_bytes >= 0,
        "expected nonnegative maximum transfer size",
    )
    sources = list(sources)
    with locked(root):
        (root / "dev").mkdir(mode=0o700, exist_ok=True)
        dest = local(root)
        require(
            dest.target_identity() != transport.target_identity(),
            "source and local mirror must be separate",
        )
        cached = _cached(dest, sources)
    selected, requests, cost = _plan(transport, sources, cached)
    require(
        cost["transfer_bytes"] <= max_bytes,
        "object budget exceeded, narrow or submit a managed task",
    )
    with TemporaryDirectory(dir=root, prefix=".verify-") as directory:
        staged = LocalDirectoryTransport(Path(directory))
        subset = {}
        for ref, (entry, m, parts) in selected.items():
            key = _slot(ref)
            ids = cached.get(key, (None, set()))[1]
            _copy(transport, staged, ref, entry, m, parts, (dest, ids))
            subset[key] = _coverage(entry, m, set(parts))
        staged.put_bytes(INDEX, _index(subset))
        for ref, (entry, m, parts) in selected.items():
            verified(staged, ref, entry)
            for part in parts.values():
                rows = _read_verified_partition(
                    staged, m, part, [c.name for c in m.columns]
                )
                require(len(rows) == part.row_count, "incomplete partition readback")
        checks = []
        for q in requests:
            query = Query(staged, q.request)
            require(q.pin() == query.pin(), "staged data changed")
            checks.append(inspect(query))
            q.recheck()
        with locked(root):
            current = _cached(dest, sources)
            combined = {key: v[0] for key, v in current.items()}
            for ref, (entry, m, parts) in selected.items():
                key = _slot(ref)
                old, ids = current.get(key, (entry, set()))
                require(_base(old) == _base(entry), "local version conflict")
                _copy(staged, dest, ref, entry, m, parts)
                combined[key] = _coverage(entry, m, ids | set(parts))
            for q in requests:
                q.recheck()
            dest.put_bytes(INDEX, _index(combined), immutable=False)
            for q in requests:
                require(
                    Query(dest, q.request).pin() == q.pin(),
                    "local object verification failed",
                )
        return checks
