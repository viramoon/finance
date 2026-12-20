"""Initialize, verify and inspect the private options research ledger."""

import argparse
import csv
from datetime import date, datetime
from decimal import localcontext
import http.client
import json
from pathlib import Path
import signal
import sqlite3
import sys
from threading import Event
from time import time_ns

from ..data_layer.ingest_minutes import NY, radar_root
from ..data_layer.history_archive import History
from ..data_layer.option_history.acceptance import PAIRS, check
from ..data_layer.option_history.restore import restore
from ..data_layer.option_history.collect import plan, read_live, since_listing
from ..data_layer.option_history.project import materialize
from ..data_layer.option_history.runner import drain, status
from ..data_layer.option_history.store import (
    Settings,
    StorageLow,
    apply_scope,
    research,
    root_name,
    sessions,
)
from ..data_layer.option_history.terminal import Terminal


def parser():
    cli = argparse.ArgumentParser(prog="finance-options", description=__doc__)
    cli.add_argument("--data-root", required=True, type=Path)
    cli.add_argument("--config", required=True, type=Path)
    cmd = cli.add_subparsers(dest="action", required=True)
    for name in ("plan", "project", "status", "retry", "audit", "restore"):
        sub = cmd.add_parser(name)
        sub.add_argument("--start", type=date.fromisoformat, required=True)
        sub.add_argument("--end", type=date.fromisoformat, required=True)
        if name == "plan":
            sub.add_argument("--daily-only", action="store_true")
        elif name == "retry":
            target = sub.add_mutually_exclusive_group(required=True)
            target.add_argument(
                "--root", type=lambda s: s if s == "*" else root_name(s)
            )
            target.add_argument("--all-denied", action="store_true")
            target.add_argument(
                "--recheck-ohlc",
                type=root_name,
                metavar="ROOT",
                help="recheck settled 1m slices for one root, including previously successful batches",
            )
        elif name == "restore":
            sub.add_argument("--root", type=root_name, required=True)
            sub.add_argument("--archive-config", type=Path, required=True)
            sub.add_argument("--series", required=True)
        elif name == "audit":
            sub.add_argument("--root", type=root_name, required=True)
            sub.add_argument("--pair", choices=PAIRS, default="live_ordered")
            sub.add_argument("--min-signed", type=int, default=1)
            sub.add_argument("--coverage", default="0.95")
            sub.add_argument("--agreement", default="0.9")
            sub.add_argument("--weighted", default="0.9")
        else:
            sub.add_argument("--root", type=root_name)
    cmd.add_parser(
        "listings",
        help="queue all published trade dates of currently unexpired focus expirations",
    )
    sync = cmd.add_parser("sync")
    sync.add_argument("--follow", action="store_true")
    sync.add_argument("--limit", type=int, default=200)
    return cli


def emit(data):
    print(json.dumps(data, allow_nan=False, separators=(",", ":")), flush=True)


def run(args, stop):
    cfg = Settings.load(args.config)
    writing = args.action not in ("status", "audit")
    base = radar_root(args.data_root, create=writing)
    now = time_ns()
    today = datetime.fromtimestamp(now // 10**9, NY).date()
    if hasattr(args, "end") and not date(2012, 1, 1) <= args.start <= args.end <= today:
        raise ValueError("invalid research interval")
    with research(base, cfg, write=writing) as db:
        match args.action:
            case "plan":
                emit(
                    dict(
                        queued=plan(
                            db,
                            cfg,
                            args.start,
                            args.end,
                            now,
                            daily_only=args.daily_only,
                        )
                    )
                )
            case "listings":
                emit(
                    dict(
                        dates=since_listing(
                            db, cfg, Terminal(base, cfg, stop), today, now
                        )
                    )
                )
            case "sync":
                if not 1 <= args.limit <= 100000:
                    raise ValueError("invalid batch size")
                stats = drain(
                    db, cfg, base, stop, limit=args.limit, follow=args.follow, emit=emit
                )
                emit(stats)
                # A requested service stop is successful even after a resolved
                # retry. Historical failures remain in the emitted counters.
                if (not args.follow and stop.is_set()) or (
                    stats["failures"] and not (args.follow and stop.is_set())
                ):
                    return 2
            case "project":
                seen = 0
                for s in sessions(args.start, args.end):
                    for root in [args.root] if args.root else cfg.focus:
                        if stop.is_set():
                            return 2
                        seen += read_live(db, cfg, base, s.day, root, force=True)
                        with db:
                            db.execute(
                                "INSERT OR IGNORE INTO dirty VALUES(?,?)",
                                (str(s.day), root),
                            )
                        materialize(db, cfg, str(s.day), root)
                emit(dict(imported=seen))
            case "audit":
                if args.end >= today or (args.end - args.start).days > 365:
                    raise ValueError("audit requires closed historical days")
                db.execute("BEGIN")
                report = check(
                    db,
                    args.root,
                    args.start,
                    args.end,
                    args.pair,
                    minimum=args.min_signed,
                    coverage=args.coverage,
                    agreement=args.agreement,
                    weighted=args.weighted,
                )
                emit(report)
                if not report["passed"]:
                    return 2
            case "restore":
                archive = History(args.archive_config)
                seen = 0
                for s in sessions(args.start, args.end):
                    seen += restore(
                        db, cfg, base, archive, args.series, s.day, args.root, stop
                    )
                    materialize(db, cfg, str(s.day), args.root)
                emit(dict(imported=seen))
            case "status":
                emit(status(db, args.start, args.end, args.root))
            case "retry":
                with db:
                    rows = db.execute(
                        """UPDATE work SET state='waiting',reason=NULL,
                        next_ns=CASE WHEN kind='ohlc_live' AND attempts=0 THEN next_ns ELSE 0 END
                        WHERE day BETWEEN ? AND ? AND
                        ((((? AND reason='denied') OR root=?) AND state IN ('retry','blocked','empty'))
                        OR (kind='ohlc' AND root=? AND state IN ('done','empty','retry','blocked')))""",
                        (
                            str(args.start),
                            str(args.end),
                            args.all_denied,
                            args.root,
                            args.recheck_ohlc,
                        ),
                    ).rowcount
                    db.execute("DELETE FROM active_scope")
                apply_scope(db, cfg, force=True)
                emit(dict(requeued=rows))
    return 0


def main():
    args = parser().parse_args()
    stop = Event()
    for name in (signal.SIGINT, signal.SIGTERM):
        signal.signal(name, lambda *_: stop.set())
    try:
        with localcontext() as ctx:
            ctx.prec = 60
            while not stop.is_set():
                try:
                    return run(args, stop)
                except StorageLow:
                    emit(dict(state="storage_low"))
                    if args.action != "sync" or not args.follow:
                        return 2
                    stop.wait(60)
            return 0 if args.action == "sync" and args.follow else 2
    except (
        ValueError,
        KeyError,
        TypeError,
        IndexError,
        ArithmeticError,
        OverflowError,
        sqlite3.Error,
        RuntimeError,
        OSError,
        csv.Error,
        http.client.HTTPException,
    ) as err:
        print("options research unavailable", type(err).__name__, file=sys.stderr)
        return 1


if __name__ == "__main__":
    sys.exit(main())
