"""Publish, prefetch and maintain isolated, licensed history partitions."""

import argparse
from contextlib import contextmanager
from datetime import date
import json
import os
from pathlib import Path
import shutil
import sqlite3
import stat
import sys
from tempfile import NamedTemporaryFile, SpooledTemporaryFile

from ..data_layer.history_archive import History
from ..data_layer.history_partitions import MAX_FRAME, MINUTE
from ..data_layer.history_storage import external, flush


@contextmanager
def _input(path):
    if path is None:
        yield sys.stdin.buffer
        return
    external(path)
    fd = os.open(path, os.O_RDONLY | os.O_NONBLOCK | os.O_NOFOLLOW)
    with os.fdopen(fd, "rb") as stream:
        before = os.fstat(fd)
        if not stat.S_ISREG(before.st_mode):
            raise ValueError("expected a regular history input")
        yield stream
        after = path.stat()
        if (
            not os.path.samestat(before, after)
            or before.st_size != after.st_size
            or before.st_ctime_ns != after.st_ctime_ns
        ):
            raise ValueError("input changed; discard the proposed replay tail")


def _split(archive, args):
    """Create a separate local tail. Never edit an input being followed."""
    parts = archive.window(args.series, args.instrument, args.start, args.end)
    kind = parts[0].series.channel
    if kind not in {"bars.1m", "bars.1d"}:
        raise ValueError("only full bar sessions can be split")
    path = external(args.tail)
    if path.exists() or path.parent.stat().st_mode & 0o077:
        raise ValueError("choose a new tail in a private directory")
    with NamedTemporaryFile(dir=path.parent) as tail:
        with _input(args.input) as stream:
            for part in parts:
                session = part.session
                n = (
                    1
                    if kind == "bars.1d"
                    else (session.closes - session.opens) // MINUTE
                )
                # Buffer at most one day, never the full replay.
                with SpooledTemporaryFile(
                    max_size=4 * MAX_FRAME, dir=archive.root
                ) as day:
                    for _ in range(n):
                        raw = stream.readline(MAX_FRAME + 1)
                        if len(raw) > MAX_FRAME or not raw.endswith(b"\n"):
                            raise ValueError("expected a complete F1 replay prefix")
                        day.write(raw)
                    day.seek(0)
                    archive.publish(part, day)
            offset = stream.tell()
            shutil.copyfileobj(stream, tail)
            tail.flush()
            os.fsync(tail.fileno())
        os.link(tail.name, path)
        flush(path.parent)
    return {"sessions": len(parts), "prefix_bytes": offset}


def _run(args):
    history = History(args.config)
    if args.command == "study":
        from ..data_layer.ingest_continuity import read
        from ..data_layer.ingest_index import Index
        from ..data_layer.history_partitions import canonical
        from ..core.atomic_file import create_new
        from time import time_ns

        index = Index(history, args.series, args.kind)
        if not index.find(args.day, args.instrument) or args.refresh:
            index.sync()
        if not 0 <= args.hold_seconds <= 604800:
            raise ValueError("invalid prefetch duration")
        path = external(args.output)
        info = path.parent.lstat()
        if info.st_uid != os.getuid() or info.st_mode & 0o077:
            raise ValueError("choose a private output directory")
        count = 0
        with create_new(path) as output:
            for row in read(
                index,
                args.day,
                args.instrument,
                hold=time_ns() + args.hold_seconds * 10**9,
            ):
                if not args.table or row["table"] in args.table:
                    output.write(canonical(row) + b"\n")
                    count += 1
        return {"rows": count}
    if args.command == "status":
        return history.status()
    if args.command == "trim":
        return history.trim(all_cold=args.all_cold)
    if args.command == "publish":
        (part,) = history.window(args.series, args.instrument, args.day, args.day)
        with _input(args.input) as stream:
            receipt = history.publish(part, stream)
        return {
            "rows": receipt.rows,
            "bytes": receipt.size,
            "replicas": len(history.volumes),
        }
    if args.command == "split-replay":
        return _split(history, args)
    if args.command == "import-ibkr":
        from ..data_layer.history_ibkr import import_minutes

        parts = history.window(args.series, args.instrument, args.start, args.end)
        count = import_minutes(
            history, args.data_root, parts, args.asset, args.available_at_ns
        )
        return {"sessions": len(parts), "rows": count}
    if args.command == "prefetch":
        count = history.prefetch(
            args.series,
            args.instrument,
            args.start,
            args.end,
            hold_seconds=args.hold_seconds,
        )
        return {"sessions": count, "hold_seconds": args.hold_seconds}
    raise ValueError("unknown history operation")


def main() -> int:
    parser = argparse.ArgumentParser(prog="finance-history", description=__doc__)
    parser.add_argument(
        "--config", required=True, type=Path, help="private history configuration"
    )
    commands = parser.add_subparsers(dest="command", required=True)
    cmd = commands.add_parser(
        "study", help="read one licensed root and date, pinning missing data on demand"
    )
    cmd.add_argument(
        "--kind", choices=("minutes", "study", "tape", "snapshots"), required=True
    )
    cmd.add_argument("--series", required=True)
    cmd.add_argument("--instrument", required=True)
    cmd.add_argument("--day", type=date.fromisoformat, required=True)
    cmd.add_argument("--table", action="append")
    cmd.add_argument("--hold-seconds", type=int, default=3600)
    cmd.add_argument("--refresh", action="store_true")
    cmd.add_argument("--output", type=Path, required=True)
    commands.add_parser("status")
    trim = commands.add_parser(
        "trim", help="respect pins, hot windows, readers and both replicas"
    )
    trim.add_argument(
        "--all-cold",
        action="store_true",
        help="release eligible cache even below the high watermark",
    )
    for action in ("publish", "prefetch", "split-replay", "import-ibkr"):
        cmd = commands.add_parser(action)
        cmd.add_argument("--series", required=True)
        cmd.add_argument("--instrument", required=True)
        if action == "publish":
            cmd.add_argument("--day", required=True, type=date.fromisoformat)
            cmd.add_argument(
                "--input", type=Path, help="one session of NDJSON (default stdin)"
            )
        else:
            cmd.add_argument("--start", required=True, type=date.fromisoformat)
            cmd.add_argument("--end", required=True, type=date.fromisoformat)
            if action == "import-ibkr":
                cmd.add_argument("--data-root", type=Path, required=True)
                cmd.add_argument("--asset", choices=("stock", "etf"), required=True)
                cmd.add_argument("--available-at-ns", type=int, required=True)
            elif action == "prefetch":
                cmd.add_argument("--hold-seconds", type=int, default=3600)
            else:
                cmd.add_argument("--input", type=Path, required=True)
                cmd.add_argument("--tail", type=Path, required=True)
    args = parser.parse_args()
    try:
        result = _run(args)
    except (
        OSError,
        ValueError,
        KeyError,
        TypeError,
        sqlite3.Error,
        RecursionError,
    ) as error:
        # Remote errors, malformed input and exceptions may contain protected data.
        print(
            f"finance-history: {args.command} failed ({type(error).__name__})",
            file=sys.stderr,
        )
        return 1
    print(json.dumps(result, sort_keys=True))
    return 2 if result.get("critical") or result.get("unverified") else 0


if __name__ == "__main__":
    raise SystemExit(main())
