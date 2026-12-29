"""Exact and bounded aggregates for the local, read-only Finance service."""

from bisect import bisect_right
from collections.abc import Iterable
from decimal import Decimal
from pathlib import Path
import os
import re
from tempfile import NamedTemporaryFile


_TEXT = re.compile(r"-?(?:0|[1-9][0-9]{0,47})(?:\.[0-9]{1,32})?")
_UNSAFE = re.compile(
    r"(?i)(?:(?:^|[^a-z])(?:du|u)[0-9]+|[/\\]|\.\.|\.pkl|\.pickle|\beval\s*\(|\bexec\s*\(|__import__|torch\.load|\.joblib|[\x00-\x1f\x7f])"
)


def display_text(value, limit: int) -> str:
    if (
        not isinstance(value, str)
        or not 1 <= len(value) <= limit
        or value.strip() != value
        or not value.isprintable()
        or _UNSAFE.search(value)
    ):
        raise ValueError("Unsafe display text")
    return value


def exact_text(value: Decimal | str) -> str:
    if isinstance(value, Decimal):
        if (
            not value.is_finite()
            or value.adjusted() >= 48
            or int(value.as_tuple().exponent) < -32
        ):
            raise ValueError("Invalid fixed-point magnitude or scale")
        value = format(value, "f")
    if not isinstance(value, str) or not _TEXT.fullmatch(value):
        raise ValueError("Expected exact fixed-point text")
    return value


def histogram(values: Iterable[Decimal | str]) -> list[dict]:
    """Use integer ticks, independent of the caller's Decimal context. Final bin includes its upper bound."""
    observations = [exact_text(value) for value in values]
    if not observations:
        return []
    scale = max(len(v.partition(".")[2]) for v in observations)

    def ticks(value):
        whole, _, fraction = value.partition(".")
        return int(whole + fraction.ljust(scale, "0"))

    def text(value):
        if not scale:
            return str(value)
        digits = str(abs(value)).zfill(scale + 1)
        return ("-" if value < 0 else "") + digits[:-scale] + "." + digits[-scale:]

    points = [ticks(v) for v in observations]
    start, stop = min(points), max(points)
    if start == stop:
        return [{"lower": text(start), "upper": text(stop), "count": len(points)}]
    # A 32-way split is exact with five extra decimal places. Keep the
    # canonical scale cap even when two measurements differ by one last tick.
    extra = min(5, 32 - scale)
    scale += extra
    factor = 10**extra
    start *= factor
    stop *= factor
    count = min(32, stop - start)
    edges = [start + i * (stop - start) // count for i in range(count + 1)]
    bins = [0] * count
    for point in points:
        bins[min(bisect_right(edges, point * factor) - 1, count - 1)] += 1
    return [
        {"lower": text(edges[i]), "upper": text(edges[i + 1]), "count": n}
        for i, n in enumerate(bins)
    ]


def publish_bytes(
    path: Path, payload: bytes, *, limit: int = 8 * 1024 * 1024, immutable: bool = False
) -> Path:
    if (
        not path.is_absolute()
        or ".." in path.parts
        or any(p.is_symlink() for p in (path, *path.parents))
        or len(payload) > limit
    ):
        raise ValueError("Unsafe or oversized projection")
    path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    with NamedTemporaryFile(dir=path.parent, delete_on_close=False) as pending:
        pending.write(payload)
        pending.flush()
        os.fsync(pending.fileno())
        pending.close()
        if immutable:
            try:
                os.link(pending.name, path)
            except FileExistsError:
                if (
                    not path.is_file()
                    or path.is_symlink()
                    or path.stat().st_size != len(payload)
                ):
                    raise ValueError("Conflicting immutable projection") from None
                with os.fdopen(os.open(path, os.O_RDONLY | os.O_NOFOLLOW), "rb") as old:
                    if old.read(len(payload) + 1) != payload:
                        raise ValueError("Conflicting immutable projection")
        else:
            os.replace(pending.name, path)
        fd = os.open(path.parent, os.O_DIRECTORY | os.O_NOFOLLOW)
        try:
            os.fsync(fd)
        finally:
            os.close(fd)
    return path
