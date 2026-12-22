"""Bounded, read-only macro-seed.v1 transport checks. Never extract ZIP members."""

from collections import Counter
from collections.abc import Callable
import csv
import hashlib
from io import StringIO
import json
import os
from pathlib import Path
import stat
import struct
from typing import BinaryIO
from zipfile import ZIP_DEFLATED, ZIP_STORED, BadZipFile, ZipFile
import zlib

from ..core.macro_event import (
    EVIDENCE,
    FutureFiscalPeriod,
    KINDS,
    SECOND,
    SOURCE,
    TEXT,
    check_event,
    instant,
    lane,
    nanos,
    row_digest,
)
from ..core.research_plan import check_digest, encode
from .history_storage import external, file_version

MIB = 1024**2
MAX_PACKAGE = 512 * MIB
MAX_STREAM = 2048 * MIB
MAX_ROWS = 3_000_000
MAX_LINE = 64 * 1024
MAX_MEMBERS = 128
MAX_LOCATIONS = 4096
ZIP_ERRORS = (BadZipFile, zlib.error, EOFError, struct.error)
REPLAY = "checks/macro-replay.json"
SIDECARS = {"manifest.json", "sources.csv", REPLAY, "README.md"}
META = {
    "source",
    "path",
    "package",
    "bytes",
    "rows",
    "counts",
    "evidence",
    "sha256",
    "first_ns",
    "last_ns",
    "skipped",
}


class SeedError(ValueError):
    """Numeric locations can be logged without printing a source or a row."""

    def __init__(self, stage: str, member: int = 0, line: int = 0):
        self.stage, self.member, self.line = stage, member, line
        super().__init__(stage)


def document(raw: bytes) -> dict:
    def unique(pairs):
        result = dict(pairs)
        if len(result) != len(pairs):
            raise ValueError("duplicate field")
        return result

    def reject(_):
        raise ValueError("use decimal strings")

    data = json.loads(
        raw.decode("utf-8"),
        object_pairs_hook=unique,
        parse_float=reject,
        parse_constant=reject,
    )
    if not isinstance(data, dict):
        raise ValueError("expected object")
    return data


def _directory(stream: BinaryIO, size: int) -> int:
    # Bound the central directory before ZipFile allocates one object per entry.
    if not 22 <= size <= MAX_PACKAGE:
        raise SeedError("archive_size")
    stream.seek(-22, os.SEEK_END)
    magic, disk, start, local, total, length, offset, comment = struct.unpack(
        "<4s4H2LH", stream.read(22)
    )
    if (
        magic != b"PK\x05\x06"
        or disk
        or start
        or comment
        or not 1 <= local == total <= MAX_MEMBERS
        or length > MIB
        or offset + length != size - 22
    ):
        raise SeedError("archive_directory")
    return total


def _members(archive: ZipFile, count: int) -> set[str]:
    names = set()
    expanded = 0
    for item in archive.infolist():
        name = item.filename
        expanded += item.file_size
        if (
            name != item.orig_filename
            or name in names
            or len(name) > 160
            or name.startswith("/")
            or "\\" in name
            or ".." in name.split("/")
            or stat.S_IFMT(item.external_attr >> 16) not in (0, stat.S_IFREG)
            or item.flag_bits & 1
            or item.compress_type not in (ZIP_STORED, ZIP_DEFLATED)
            or not 1 <= item.file_size <= (MIB if name in SIDECARS else MAX_STREAM)
            or item.file_size > 256 * item.compress_size
            or expanded > 4096 * MIB
        ):
            raise SeedError("archive_member")
        names.add(name)
    if count != len(names) or not {"manifest.json", "sources.csv"} <= names:
        raise SeedError("archive_layout")
    return names


def _counts(values: dict, keys: set[str] | None = None) -> int:
    if (
        not isinstance(values, dict)
        or len(values) > 512
        or any(
            not TEXT.fullmatch(key)
            or (keys is not None and key not in keys)
            or type(value) is not int
            or not 0 <= value <= 2**63 - 1
            for key, value in values.items()
        )
    ):
        raise SeedError("counts")
    return sum(values.values())


def _metadata(source: str, spec: dict) -> None:
    if (
        not SOURCE.fullmatch(source)
        or not isinstance(spec, dict)
        or set(spec) != META
        or spec["source"] != source
        or spec["path"] != f"streams/{source}.jsonl"
        or not isinstance(spec["package"], str)
        or not TEXT.fullmatch(spec["package"])
        or type(spec["bytes"]) is not int
        or not 1 <= spec["bytes"] <= MAX_STREAM
        or type(spec["rows"]) is not int
        or not 1 <= spec["rows"] <= MAX_ROWS
        or nanos(spec["first_ns"]) > nanos(spec["last_ns"])
        or _counts(spec["counts"], KINDS) != spec["rows"]
        or _counts(spec["evidence"], EVIDENCE) != spec["rows"]
    ):
        raise SeedError("stream_manifest")
    _counts(spec["skipped"])
    check_digest(spec["sha256"])


def _index(raw: bytes, streams: dict) -> None:
    reader = csv.reader(StringIO(raw.decode("utf-8-sig"), newline=""), strict=True)
    header = next(reader, [])
    if header[:5] not in (
        ["source", "package", "rows", "first_utc", "last_utc"],
        ["source", "原包", "事件数", "首个可见UTC", "最后可见UTC"],
    ) or len(header) != len(set(header)):
        raise SeedError("source_columns")
    seen = set()
    for row in reader:
        if len(row) != len(header) or row[0] in seen or row[0] not in streams:
            raise SeedError("source_identity")
        seen.add(row[0])
        spec = streams[row[0]]
        if row[1] != spec["package"] or row[2] != str(spec["rows"]):
            raise SeedError("source_counts")
        # The human index may display whole seconds only. Never truncate the
        # manifest or event timestamp when deciding visibility.
        for text, key in zip(row[3:5], ("first_ns", "last_ns"), strict=True):
            ns = nanos(spec[key])
            if instant(text) != (ns if "." in text else ns // SECOND * SECOND):
                raise SeedError("source_clock")
    if seen != streams.keys():
        raise SeedError("missing_source")


def _replay(raw: bytes) -> dict:
    report = document(raw)
    if set(report) != {"versions", "unused", "by_series", "totals"} or (
        not isinstance(report["by_series"], dict)
        or type(report["versions"]) is not int
        or type(report["unused"]) is not int
        or not 0 <= report["unused"] <= report["versions"] <= MAX_ROWS
    ):
        raise SeedError("replay_metadata")
    totals = Counter()
    for counts in report["by_series"].values():
        _counts(counts, {"consistent", "gap_ok"})
        totals.update(counts)
    _counts(report["totals"], {"consistent", "gap_ok"})
    if dict(totals) != report["totals"]:
        raise SeedError("replay_counts")
    return report["totals"]


def _manifest(archive: ZipFile, count: int) -> tuple[dict, dict]:
    names = _members(archive, count)
    data = document(archive.read("manifest.json"))
    if (
        set(data) != {"schema", "edition", "rows", "streams"}
        or data["schema"] != "macro-seed.v1"
        or not isinstance(data["edition"], str)
        or not TEXT.fullmatch(data["edition"])
        or type(data["rows"]) is not int
        or not 1 <= data["rows"] <= MAX_ROWS
        or not isinstance(data["streams"], dict)
        or not data["streams"]
    ):
        raise SeedError("manifest")
    for source, spec in data["streams"].items():
        _metadata(source, spec)
    expected = {spec["path"] for spec in data["streams"].values()}
    if (
        names - SIDECARS != expected
        or sum(item["rows"] for item in data["streams"].values()) != data["rows"]
        or any(
            archive.getinfo(s["path"]).file_size != s["bytes"]
            for s in data["streams"].values()
        )
    ):
        raise SeedError("stream_layout")
    _index(archive.read("sources.csv"), data["streams"])
    replay = _replay(archive.read(REPLAY)) if REPLAY in names else {}
    if "README.md" in names:
        archive.read("README.md")  # CRC check only; never execute instructions.
    return data, replay


def _lines(archive: ZipFile, name: str, ordinal: int):
    line = 1
    try:
        with archive.open(name) as stream:
            while raw := stream.readline(MAX_LINE + 1):
                yield raw
                line += 1
    except ZIP_ERRORS:
        raise SeedError("compressed_stream", ordinal, line) from None


def _scan(
    archive: ZipFile,
    spec: dict,
    ordinal: int,
    consume: Callable[[dict, bytes, bool], None] | None,
    authorize: Callable[[], None] | None,
) -> dict:
    kinds, proof = Counter(), Counter()
    std = hashlib.sha256()
    first, last, prior = 2**63, -1, -1
    rows = size = descending = duplicates = quarantined = 0
    locations: list[int] = []
    identities: dict[bytes, str] = {}
    releases: set[bytes] = set()
    for raw in _lines(archive, spec["path"], ordinal):
        if authorize is not None and rows % 4096 == 0:
            authorize()
        rows += 1
        size += len(raw)
        if len(raw) > MAX_LINE or not raw.endswith(b"\n") or rows > spec["rows"]:
            raise SeedError("row_size", ordinal, rows)
        std.update(raw)
        excluded = False
        try:
            row = document(raw)
            if row["source"] != spec["source"]:
                raise ValueError("wrong source")
            # Validate unicode scalar values before storing raw bytes.
            if b"\\u" in raw:
                json.dumps(row, ensure_ascii=False).encode("utf-8")
            check_event(row)
        except FutureFiscalPeriod:
            # Retain the immutable source bytes and count the transport row,
            # but never publish this observation in the research index.
            quarantined += 1
            excluded = True
            if len(locations) < MAX_LOCATIONS:
                locations.append(rows)
        except (ValueError, TypeError, KeyError, OverflowError, RecursionError):
            raise SeedError("invalid_event", ordinal, rows) from None
        ts = nanos(row["available_ns"])
        first, last = min(first, ts), max(last, ts)
        descending += ts < prior
        prior = ts
        kinds[row["kind"]] += 1
        proof[row["evidence"]] += 1
        if consume is not None:
            # Import checks collisions against every earlier batch on disk.
            consume(row, raw, excluded)
        else:
            # Dry run keeps only bounded digests, never the input rows.
            releases.add(hashlib.sha256(row["release_id"].encode()).digest())
            if excluded:
                continue
            dims = [row["series"], row["measure"], row["period"], lane(row), ts]
            if lane(row) == "news":
                dims = [row["series"], "news", ts]
            key = hashlib.sha256(encode(dims)).digest()
            identity = row_digest(row)
            if key in identities:
                if identities[key] != identity:
                    raise SeedError("ambiguous_vintage", ordinal, rows)
                duplicates += 1
            identities[key] = identity
    if (
        std.hexdigest() != spec["sha256"]
        or rows != spec["rows"]
        or size != spec["bytes"]
        or str(first) != spec["first_ns"]
        or str(last) != spec["last_ns"]
        or dict(kinds) != spec["counts"]
        or dict(proof) != spec["evidence"]
    ):
        raise SeedError("stream_mismatch", ordinal)
    report = {
        **spec,
        "descending": descending,
        "errors": quarantined,
        "quarantined": quarantined,
        "eligible": rows - quarantined,
        "future_fiscal_period_lines": locations,
        "locations_truncated": len(locations) < quarantined,
    }
    if consume is None:
        report.update(releases=len(releases), duplicates=duplicates)
    return report


def audit_seed(
    path: Path,
    *,
    source: str | None = None,
    archive_sha256: str | None = None,
    consume: Callable[[dict, bytes, bool], None] | None = None,
    authorize: Callable[[], None] | None = None,
) -> dict:
    """Inspect all streams or a single authorized source. Details stay private."""
    if consume is not None and not source:
        raise ValueError("imports require a single approved source")
    if authorize is not None:
        authorize()
    fd = os.open(external(path), os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    with os.fdopen(fd, "rb") as stream:
        before = os.fstat(stream.fileno())
        if (
            not stat.S_ISREG(before.st_mode)
            or before.st_nlink != 1
            or before.st_uid != os.getuid()
            or before.st_mode & 0o077
        ):
            raise SeedError("private_archive_required")
        try:
            count = _directory(stream, before.st_size)
        except struct.error:
            raise SeedError("archive_directory") from None
        stream.seek(0)
        actual = hashlib.file_digest(stream, "sha256").hexdigest()
        if archive_sha256 is not None and actual != check_digest(archive_sha256):
            raise SeedError("transport_checksum")
        stream.seek(0)
        try:
            with ZipFile(stream) as archive:
                metadata, replay = _manifest(archive, count)
                if source is not None and source not in metadata["streams"]:
                    raise SeedError("source_not_found")
                results = {
                    key: _scan(archive, spec, i, consume, authorize)
                    for i, (key, spec) in enumerate(metadata["streams"].items(), 1)
                    if source is None or key == source
                }
        except ZIP_ERRORS:
            raise SeedError("compressed_metadata") from None
        if authorize is not None:
            authorize()
        if file_version(before) != file_version(os.fstat(stream.fileno())) or (
            file_version(before) != file_version(path.lstat())
        ):
            raise SeedError("changed_archive")
    count = sum(item["quarantined"] for item in results.values())
    return {
        "schema": "macro-audit.v1",
        "status": "checked_with_quarantine" if count else "checked",
        "archive_sha256": actual,
        "edition": metadata["edition"],
        "rows": sum(item["rows"] for item in results.values()),
        "eligible": sum(item["eligible"] for item in results.values()),
        "quarantined": count,
        "streams": results,
        "replay_totals": replay,
    }
