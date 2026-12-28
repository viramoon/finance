"""Bounded, private, atomic JSON storage shared by the laboratory and research tools."""

from contextlib import contextmanager
import fcntl
from hashlib import sha256
import json
import os

from .strategy_library import _private, _read, _write


class Refused(Exception):
    """Only fixed codes may be returned through the web process."""


def check(ok, reason="invalid_request"):
    if not ok:
        raise Refused(reason)


def encode(value):
    return (
        json.dumps(
            value,
            ensure_ascii=False,
            allow_nan=False,
            sort_keys=True,
            separators=(",", ":"),
        )
        + "\n"
    ).encode()


def digest(value):
    return sha256(encode(value)).hexdigest()


def decode(raw):
    def pairs(items):
        obj = dict(items)
        check(len(obj) == len(items))
        return obj

    def bad_number(_):
        raise Refused("invalid_request")

    return json.loads(
        raw, object_pairs_hook=pairs, parse_float=bad_number, parse_constant=bad_number
    )


@contextmanager
def locked(root):
    _private(root, directory=True)
    fd = os.open(root, os.O_DIRECTORY | os.O_NOFOLLOW)
    try:
        fcntl.flock(fd, fcntl.LOCK_EX)
        yield
    finally:
        os.close(fd)


def load(path, limit=4 * 1024**2):
    return decode(_read(path, limit))


def optional(path):
    try:
        return load(path)
    except FileNotFoundError:
        return None


def store(root, name, value, *, replace=False):
    path = root / name
    check(path.resolve() == path and root in path.parents, "unavailable")
    folder = root
    for part in path.relative_to(root).parts[:-1]:
        folder = folder / part
        folder.mkdir(exist_ok=True, mode=0o700)
        _private(folder, directory=True)
    raw = encode(value)
    if not replace and path.exists():
        check(_read(path, len(raw)) == raw, "conflict")
    else:
        _write(path, raw, replace=replace)
