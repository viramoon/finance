"""Authenticated private JSON blocks for large results, independent of Web budgets."""

from hashlib import sha256
from json import JSONEncoder
import zlib

from ..lab_files import check, decode, digest, load, store
from ..strategy_library import _private, _read, _write
from .forms import SHA

# Keep the old single-stream reader. New large objects are written in chunks,
# including a complete final byte count and ordered list of content digests.
LEGACY_LIMIT = 128 * 1024**2
BLOCK_BYTES = 4 * 1024**2
SCHEMA = "research-blocks.v1"


def _read_block(folder, key, limit):
    check(isinstance(key, str) and SHA.fullmatch(key), "conflict")
    compressed = _read(folder / (key + ".series"), limit + 1024**2)
    reader = zlib.decompressobj()
    try:
        raw = reader.decompress(compressed, limit + 1)
    except zlib.error:
        raise ValueError("invalid compressed research block") from None
    check(
        len(raw) <= limit
        and reader.eof
        and not reader.unused_data
        and sha256(raw).hexdigest() == key,
        "conflict",
    )
    return raw


def _write_block(folder, raw):
    key = sha256(raw).hexdigest()
    path = folder / (key + ".series")
    if path.exists():
        _read_block(folder, key, len(raw))
    else:
        _write(path, zlib.compress(raw, level=4))
    return key


def _json_pieces(value):
    encoder = JSONEncoder(
        ensure_ascii=False, allow_nan=False, sort_keys=True, separators=(",", ":")
    )
    for part in encoder.iterencode(value):
        yield part.encode()
    yield b"\n"


def save(folder, value, *, encoded=None):
    """Install immutable blocks before their manifest. No missing-series fallback."""
    _private(folder, directory=True)
    directory = folder / "objects"
    directory.mkdir(mode=0o700, exist_ok=True)
    _private(directory, directory=True)
    chunks = []
    buffer = bytearray()
    size = 0
    checksum = sha256()
    for part in _json_pieces(value) if encoded is None else (encoded,):
        size += len(part)
        checksum.update(part)
        while len(part) + len(buffer) > BLOCK_BYTES:
            n = BLOCK_BYTES - len(buffer)
            buffer.extend(part[:n])
            chunks.append(_write_block(directory, buffer))
            buffer.clear()
            part = part[n:]
        buffer.extend(part)
    final = _write_block(directory, buffer)
    if not chunks:
        return final
    manifest = dict(
        schema=SCHEMA,
        size=size,
        block_size=BLOCK_BYTES,
        sha256=checksum.hexdigest(),
        blocks=[*chunks, final],
    )
    key = digest(manifest)
    store(folder, f"objects/{key}.chunks", manifest)
    return key


def read(folder, key):
    check(isinstance(key, str) and SHA.fullmatch(key), "conflict")
    _private(folder, directory=True)
    directory = folder / "objects"
    _private(directory, directory=True)
    path = directory / (key + ".chunks")
    if not path.exists():
        return decode(_read_block(directory, key, LEGACY_LIMIT))
    manifest = load(path)
    check(digest(manifest) == key and manifest["schema"] == SCHEMA, "conflict")
    limit = manifest["block_size"]
    size = manifest["size"]
    blocks = manifest["blocks"]
    check(
        type(limit) is int
        and 0 < limit <= LEGACY_LIMIT
        and type(size) is int
        and size > limit
        and isinstance(blocks, list)
        and len(blocks) == (size - 1) // limit + 1,
        "conflict",
    )
    data = bytearray()
    for block in blocks:
        expected = min(limit, size - len(data))
        chunk = _read_block(directory, block, expected)
        check(len(chunk) == expected, "conflict")
        data.extend(chunk)
    check(
        len(data) == size and sha256(data).hexdigest() == manifest["sha256"], "conflict"
    )
    return decode(data)
