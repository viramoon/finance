"""Collect authorized or import offline macro.v1 evidence for licensed history."""

import argparse
from collections.abc import Callable
from contextlib import contextmanager
import csv
import json
import os
from pathlib import Path
import sqlite3
import sys
from zipfile import BadZipFile

from ..core.atomic_file import create_new
from ..core.research_plan import digest, encode
from ..data_layer.history_storage import external, flush, private
from ..data_layer.backfill import Deferred
from ..data_layer.macro_archive import MacroArchive
from ..data_layer.macro_seed import SeedError, audit_seed, document
from ..domain.macro_events import evaluate_surprise


class _Parser(argparse.ArgumentParser):
    def error(self, message):
        # argparse normally includes the rejected value or path.
        self.exit(2, "finance-macro: invalid arguments; see --help\n")


@contextmanager
def output(path: Path, *, authorize: Callable[[], object] | None = None):
    external(path)
    info = path.parent.lstat()
    if info.st_mode & 0o077 or info.st_uid != os.getuid() or path.exists():
        raise ValueError("expected a new private output")

    def confirm():
        external(path)
        final = path.parent.lstat()
        if (
            not os.path.samestat(info, final)
            or final.st_mode & 0o077
            or final.st_uid != os.getuid()
        ):
            raise ValueError("private output directory changed")
        if authorize is not None:
            authorize()

    with create_new(path, authorize=confirm) as stream:
        yield stream
    flush(path.parent)


def run(args, archive: MacroArchive | None = None) -> dict:
    if args.config is None:
        if args.command != "audit-seed" or args.data_root is not None:
            raise ValueError("only standalone audits may omit the configuration")
        return audit_seed(
            args.archive, source=args.series, archive_sha256=args.archive_sha256
        )
    if args.series is None:
        raise ValueError("configured commands require a series")
    if archive is None:
        archive = MacroArchive(args.config, args.data_root)
    if args.command == "collect-fred":
        from ..data_layer.fred_collector import collect_fred

        return collect_fred(archive, args.series, args.settings)
    if args.command == "import-evidence":
        from ..data_layer.macro_delivery import import_evidence

        return import_evidence(archive, args.series, args.archive)
    if args.command == "audit-seed":
        return archive.audit(
            args.series, args.archive, archive_sha256=args.archive_sha256
        )
    if args.command == "import-seed":
        return archive.import_seed(
            args.series, args.archive, archive_sha256=args.archive_sha256
        )
    if args.command == "publish":
        return archive.publish(args.series)
    if args.command == "resume":
        return archive.resume(args.series)
    if args.command == "verify":
        return archive.verify(args.series, checkpoint=args.checkpoint)
    if args.command == "restore":
        return archive.restore(args.series, checkpoint=args.checkpoint)
    query = {
        "cutoff_ns": args.cutoff_ns,
        "visibility": args.visibility,
        "checkpoint": args.checkpoint,
        "series": args.event_series,
        "measure": args.measure,
        "period": args.period,
    }
    if args.command == "read":
        count = 0
        with output(
            args.output, authorize=lambda: archive.source(args.series)
        ) as target:
            for row in archive.read(
                args.series, **query, latest=args.latest, release_id=args.release_id
            ):
                target.write(encode(row) + b"\n")
                count += 1
        return {"status": "read", "rows": count}
    if args.command == "evaluate":
        tape = private(args.marks)
        options = {
            "cutoff_ns": args.cutoff_ns,
            "visibility": args.visibility,
            "latency_ns": args.latency_ns,
            "window_ns": args.window_ns,
            "cost_bps": args.cost_bps,
        }
        result = evaluate_surprise(
            archive.read(args.series, **query),
            (document(raw) for raw in tape.splitlines()),
            **options,
        )
        return {
            **result,
            "schema": "macro-window.v1",
            "options": options,
            "checkpoint": args.checkpoint,
            "marks_sha256": digest(tape),
            "selector": {
                "source": archive.source(args.series),
                "series": args.event_series,
                "measure": args.measure,
                "period": args.period,
            },
        }
    raise ValueError("unknown macro operation")


def parser():
    root = _Parser(prog="finance-macro", description=__doc__, allow_abbrev=False)
    root.add_argument(
        "--config", type=Path, help="private macro-config.v1 (optional for audit-seed)"
    )
    root.add_argument(
        "--series",
        "--source",
        help="use an alias or source with --config. Standalone audits accept an exact source or all if omitted",
    )
    root.add_argument(
        "--data-root", type=Path, help="must match the configured private cache"
    )
    commands = root.add_subparsers(dest="command", required=True)
    for name, description in (
        (
            "collect-fred",
            "one approved FRED/ALFRED pass with dual replica verification",
        ),
        ("import-evidence", "locally stage one reviewed macro-evidence.v1 snapshot"),
        ("audit-seed", "validate transport, optionally one source; no publication"),
        ("import-seed", "stage one source locally without publishing it"),
        ("publish", "verify both replicas and commit the staged batch"),
        (
            "resume",
            "resume a staged batch or rebuild from matching authenticated replicas",
        ),
        ("verify", "verify both copies through the selected checkpoint"),
        ("restore", "rebuild from an independently retained checkpoint"),
        ("read", "write events visible as of a UTC nanosecond cutoff"),
        ("evaluate", "compare a pre-release snapshot against a verified first report"),
    ):
        action = commands.add_parser(name, help=description, allow_abbrev=False)
        action.add_argument(
            "--output",
            type=Path,
            required=name in ("read", "evaluate"),
            help="new file in an owner-only directory; never overwritten",
        )
        if name == "collect-fred":
            action.add_argument(
                "--settings", type=Path, required=True, help="private fred-collector.v1"
            )
        if name == "import-evidence":
            action.add_argument("--archive", type=Path, required=True)
        if name in ("audit-seed", "import-seed"):
            action.add_argument("--archive", type=Path, required=True)
            action.add_argument(
                "--archive-sha256", help="transport checksum, never a checkpoint"
            )
        if name in ("restore", "verify", "read", "evaluate"):
            action.add_argument(
                "--checkpoint",
                "--sha256",
                required=name in ("restore", "evaluate"),
                help="trusted published checkpoint, not the transport checksum",
            )
        if name in ("read", "evaluate"):
            action.add_argument("--cutoff-ns", required=True)
            action.add_argument(
                "--visibility", choices=("public", "recorded"), required=True
            )
            for option in ("event-series", "measure", "period"):
                action.add_argument("--" + option, required=name == "evaluate")
        if name == "read":
            group = action.add_mutually_exclusive_group()
            group.add_argument("--release-id")
            group.add_argument("--latest", action="store_true")
        if name == "evaluate":
            action.add_argument("--marks", type=Path, required=True)
            for option in ("latency-ns", "window-ns", "cost-bps"):
                action.add_argument("--" + option, required=True)
    return root


def main() -> int:
    args = parser().parse_args()
    try:
        archive = MacroArchive(args.config, args.data_root) if args.config else None
        if args.output and args.command != "read":
            # Hold one configuration version from open through the final sync.
            def confirm():
                if archive is not None:
                    archive.source(args.series)

            with output(args.output, authorize=confirm) as stream:
                result = run(args, archive)
                stream.write(encode(result) + b"\n")
        else:
            result = run(args, archive)
    except Deferred as exc:
        print(json.dumps({"status": "deferred", "sent": exc.sent}))
        return 0
    except SeedError as exc:
        print(
            f"finance-macro: {exc.stage} member={exc.member} line={exc.line}",
            file=sys.stderr,
        )
        return 1
    except (
        OSError,
        ValueError,
        TypeError,
        KeyError,
        OverflowError,
        RecursionError,
        ArithmeticError,
        sqlite3.Error,
        BadZipFile,
        csv.Error,
        ImportError,
        RuntimeError,
    ) as exc:
        print(
            f"finance-macro: {args.command} failed ({type(exc).__name__})",
            file=sys.stderr,
        )
        return 1
    public = {
        key: result[key]
        for key in (
            "status",
            "reason",
            "rows",
            "transport_rows",
            "eligible",
            "quarantined",
            "quarantine_added",
            "replicas",
            "changed",
            "repaired",
        )
        if key in result
    }
    if "streams" in result:
        public["streams"] = len(result["streams"])
    print(json.dumps(public, sort_keys=True))
    return 2 if result["status"] == "pending" else 0
