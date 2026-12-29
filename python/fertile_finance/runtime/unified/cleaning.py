"""Optional, immutable cleaning evidence from the data publisher."""

import re

from ...data_layer.research_drive_snapshot import _manifest_relpath_for_ref
from ..lab_files import decode, digest, encode

SHA = re.compile(r"[0-9a-f]{64}")


def require(ok, message):
    if not ok:
        raise ValueError(message)


def plain(s, limit):
    return (
        isinstance(s, str)
        and 0 < len(s) <= limit
        and s.strip()
        and s.isprintable()
        and not re.search(r"(?i)https?://|file:|[<>]", s)
    )


def location(ref):
    name = _manifest_relpath_for_ref(ref.kind, ref.id, ref.version)
    return name.rsplit("/", 1)[0] + "/cleaning.v1.json"


def cleaning_report(manifest, *, input_rows, excluded, checks, input_sha256):
    """Only a publisher that saw the specific development input may supply counts."""
    kept = sum(p.row_count for p in manifest.partitions)
    require(
        manifest.envelope.visibility_partition == "dev"
        and type(input_rows) is int
        and input_rows >= kept
        and isinstance(input_sha256, str)
        and SHA.fullmatch(input_sha256),
        "invalid development input",
    )
    require(
        isinstance(excluded, dict)
        and len(excluded) <= 32
        and all(plain(k, 128) and type(n) is int and n > 0 for k, n in excluded.items())
        and input_rows == kept + sum(excluded.values()),
        "inconsistent exclusion counts",
    )
    require(
        isinstance(checks, (list, tuple))
        and 1 <= len(checks) <= 32
        and all(plain(x, 256) for x in checks)
        and len(set(checks)) == len(checks),
        "declare applied, distinct cleaning rules",
    )
    return dict(
        schema="research-cleaning.v1",
        manifest=manifest.manifest_digest,
        object_digest=manifest.envelope.ref.digest,
        input_sha256=input_sha256,
        input_rows=input_rows,
        output_rows=kept,
        excluded=excluded,
        checks=list(checks),
    )


def publish_cleaning(transport, manifest, **fields):
    report = cleaning_report(manifest, **fields)
    transport.put_bytes(location(manifest.envelope.ref), encode(report), immutable=True)
    require(
        read_cleaning(transport, manifest) == report, "could not verify cleaning report"
    )
    return digest(report)


def read_cleaning(transport, manifest):
    path = location(manifest.envelope.ref)
    if not transport.exists(path):
        return None
    record = decode(transport.get_bytes(path, max_bytes=65536))
    expected = cleaning_report(
        manifest,
        **{k: record[k] for k in ("input_rows", "excluded", "checks", "input_sha256")},
    )
    require(
        encode(expected) == encode(record),
        "cleaning evidence is for a different object",
    )
    return record
