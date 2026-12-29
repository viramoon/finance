"""Private market ingestion, reference ledger, coverage and archive bridge."""

import argparse
import csv
from datetime import date, datetime
import http.client
import json
import os
from pathlib import Path
import signal
import sqlite3
import sys
from threading import Event, Thread

from ..core.source_events import record
from ..data_layer.backfill import Deferred
from ..data_layer.history_archive import History, PublicationBudget
from ..data_layer.ingest_archive import SeedValidationRequired, publish
from ..data_layer.ingest_minutes import MINUTES, NY, initialize, ledger, radar_root
from ..data_layer.ingest_snapshots import (
    DirectoryError,
    RequestError,
    archive_daily,
    latest,
    snapshot,
)
from ..data_layer.ingest_status import coverage, retry_blocked
from ..data_layer.ingest_universe import refresh, roster


def parser():
    cli = argparse.ArgumentParser(prog="finance-ingest", description=__doc__)
    cli.add_argument("--data-root", type=Path, required=True)
    commands = cli.add_subparsers(dest="command", required=True)
    auto = commands.add_parser(
        "automatic", help="initialize the IBKR reference ledger without equity requests"
    )
    auto.add_argument("--approved", action="store_true", required=True)
    auto.add_argument("--ib-license", required=True)
    equities = commands.add_parser("databento", help="approved US equity streams")
    equities.add_argument("--config", type=Path, required=True)
    equities.add_argument("--follow", action="store_true")
    equities.add_argument("--parent-pid", type=int, help=argparse.SUPPRESS)
    future = commands.add_parser(
        "seed-future", help="import one reviewed, mapped future session"
    )
    future.add_argument("--approved", action="store_true", required=True)
    future.add_argument("--seed-license", required=True)
    future.add_argument("--symbol", required=True)
    future.add_argument("--day", type=date.fromisoformat, required=True)
    future.add_argument("--dbn-symbol")
    future.add_argument("--instrument-id", type=int)
    future.add_argument("--input", type=Path, required=True)
    future.add_argument(
        "--price-format", choices=("fixed-1e9", "decimal"), required=True
    )
    for name in ("resume", "checkpoint"):
        cmd = commands.add_parser(
            name, help="synchronize the approved market coverage index"
        )
        cmd.add_argument("--config", type=Path, required=True)
        cmd.add_argument("--series", required=True)
        if name == "resume":
            cmd.add_argument(
                "--recover-legacy",
                action="store_true",
                help="scan verified pre-index receipts without fetching listings",
            )
        if name == "checkpoint":
            cmd.add_argument("--limit", type=int, default=128)
            cmd.add_argument("--release", action="store_true")
    for action in ("init", "roster"):
        cmd = commands.add_parser(action)
        cmd.add_argument("--universe", type=Path, help="approved listing CSV")
        cmd.add_argument("--listed", type=Path, help="nasdaqlisted.txt")
        cmd.add_argument("--other-listed", type=Path, help="otherlisted.txt")
        cmd.add_argument(
            "--approved",
            action="store_true",
            required=True,
            help="confirmed local recording, derivation and reference rights",
        )
        if action == "init":
            cmd.add_argument("--through", type=date.fromisoformat, required=True)
            cmd.add_argument("--ib-license", required=True)
            cmd.add_argument("--databento-license")
            cmd.add_argument(
                "--input",
                nargs="+",
                type=Path,
                default=[],
                help="local OHLCV-1m CSV, CSV.gz or CSV.zst exports",
            )
            cmd.add_argument("--price-format", choices=("decimal", "fixed-1e9"))
            cmd.add_argument("--skip-unlisted", action="store_true")
            cmd.add_argument("--no-seed", action="store_true")
        else:
            cmd.add_argument("--as-of", type=date.fromisoformat, required=True)
            cmd.add_argument("--accept-shrink", action="store_true")
    cmd = commands.add_parser(
        "snapshots",
        help="collect daily quoted contracts and published open interest from the local Theta Terminal",
    )
    cmd.add_argument("--http-port", type=int, default=25503)
    cmd.add_argument("--interval-ms", type=int, default=500)
    cmd.add_argument("--limit", type=int, default=1000)
    when = cmd.add_mutually_exclusive_group()
    when.add_argument("--day", type=date.fromisoformat)
    when.add_argument("--follow", action="store_true")
    cmd = commands.add_parser("retry-blocked")
    cmd.add_argument("--day", type=date.fromisoformat, required=True)
    cmd.add_argument(
        "--reason",
        choices=("contract", "not_entitled", "invalid", "calendar", "damaged"),
        required=True,
    )
    for action in ("status", "archive"):
        cmd = commands.add_parser(action)
        cmd.add_argument("--start", type=date.fromisoformat)
        cmd.add_argument("--end", type=date.fromisoformat)
        if action == "status":
            cmd.add_argument(
                "--symbol", help="include one equity listing's per-session progress"
            )
        if action == "archive":
            cmd.add_argument("--config", type=Path, required=True)
            cmd.add_argument("--series", nargs="+", required=True)
            cmd.add_argument("--limit", type=int, default=100)
            cmd.add_argument("--release", action="store_true")
            cmd.add_argument(
                "--follow",
                action="store_true",
                help="drain closed partitions until SIGTERM",
            )
    return cli


def _contended(exc):
    return ((getattr(exc, "sqlite_errorcode", None) or 0) & 255) in (
        sqlite3.SQLITE_BUSY,
        sqlite3.SQLITE_LOCKED,
    )


def _archive(root: Path, args, stop: Event):
    report = {"partitions": 0, "released": 0, "rows": 0, "errors": 0}
    try:
        history = History(args.config)
    except sqlite3.OperationalError as exc:
        if not args.follow or not _contended(exc):
            raise
        report["errors"] += 1
        return report
    names = sorted(
        set(args.series),
        key=lambda n: (history.series[n].channel == "option.trade_quote", n),
    )
    minutes = [n for n in names if history.series[n].channel == "option.1m"]
    destinations = {
        (s.source, s.product, s.channel) for s in (history.series[n] for n in names)
    }
    if len(destinations) != len(names):
        raise ValueError("select one version per staging source and channel")
    # First publication and any later recovery from prints use the same cap.
    minute_budget = PublicationBudget(args.limit)
    for name in names:
        channel = history.series[name].channel
        try:
            if channel in ("option.chain", "option.oi"):
                detail = archive_daily(
                    root,
                    history,
                    name,
                    stop=stop,
                    limit=args.limit,
                    start=args.start,
                    end=args.end,
                    release=args.release,
                )
            else:
                detail = publish(
                    root,
                    history,
                    name,
                    stop=stop,
                    limit=args.limit,
                    start=args.start,
                    end=args.end,
                    release=args.release and channel != "option.1m",
                    require_minutes=minutes[0] if minutes else False,
                    minute_budget=minute_budget,
                )
        except sqlite3.OperationalError as exc:
            if not args.follow or not _contended(exc):
                raise
            report["errors"] += 1
            continue
        except (FileNotFoundError, SeedValidationRequired):
            if not args.follow:
                raise
            # A legacy seed awaiting review or a recorder that has not
            # started yet must not interrupt independent sources.
            report["errors"] += 1
            continue
        for k in report:
            report[k] += detail[k]
        if stop.is_set():
            break
    return report


def _watch_parent(pid):
    # A crashed radar cannot orphan an unmonitored live subscription.
    wait = Event()
    while os.getppid() == pid:
        wait.wait(2)
    os.kill(os.getpid(), signal.SIGTERM)


def run(args):
    root = radar_root(
        args.data_root,
        create=args.command
        in ("init", "automatic", "resume", "databento", "seed-future"),
    )
    if args.command == "databento":
        from ..data_layer import databento

        if args.parent_pid is not None:
            if args.parent_pid <= 1 or os.getppid() != args.parent_pid:
                raise ValueError("missing radar parent")
            Thread(target=_watch_parent, args=(args.parent_pid,), daemon=True).start()
        return databento.run(root, args.config, follow=args.follow)
    if args.command == "seed-future":
        from ..data_layer.ingest_minutes import seed_future

        return seed_future(
            root,
            symbol=args.symbol,
            day=args.day,
            path=args.input,
            license_id=args.seed_license,
            price_format=args.price_format,
            dbn_symbol=args.dbn_symbol,
            instrument_id=args.instrument_id,
        )
    if args.command in ("resume", "checkpoint"):
        from ..data_layer.ingest_continuity import DATASETS, LEDGERS, checkpoint, resume
        from ..data_layer.ingest_index import Index

        history = History(args.config)
        report = {}
        for kind in DATASETS[history.series[args.series].source]:
            index = Index(history, args.series, kind)
            if args.command == "resume":
                report[kind] = resume(root, index)
            elif (root / LEDGERS[kind][0]).exists():
                report[kind] = checkpoint(root, index, args.limit, release=args.release)
        if args.command == "resume" and args.recover_legacy:
            from ..data_layer.ingest_legacy import recover_legacy

            recover_legacy(root, history, history.series[args.series], report)
        return report
    if args.command == "automatic":
        from ..data_layer.ingest_auto import maintain

        return maintain(root, args.ib_license)
    if args.command in ("init", "roster"):
        rows, digest, stats = roster(args.universe, args.listed, args.other_listed)
        if args.command == "init":
            return {
                **stats,
                **initialize(
                    root,
                    rows,
                    digest,
                    args.through,
                    args.ib_license,
                    files=args.input,
                    seed_license=args.databento_license,
                    price_format=args.price_format,
                    no_seed=args.no_seed,
                    skip_unlisted=args.skip_unlisted,
                ),
            }
        with ledger(root, MINUTES, write=True) as db:
            return {
                **stats,
                **refresh(
                    db, rows, digest, args.as_of, accept_shrink=args.accept_shrink
                ),
            }
    if args.command == "retry-blocked":
        return retry_blocked(root, args.day, args.reason)
    if args.command == "status":
        end = args.end or datetime.now(NY).date()
        return coverage(root, args.start or end, end, symbol=args.symbol)
    if args.command in ("archive", "snapshots"):
        stop = Event()
        if args.follow:
            for signum in (signal.SIGINT, signal.SIGTERM):
                signal.signal(signum, lambda *_: stop.set())
        while True:
            if args.command == "snapshots":
                try:
                    day = args.day or latest(root)
                    report = {
                        "day": str(day),
                        **snapshot(
                            root,
                            args.http_port,
                            day,
                            limit=args.limit,
                            interval_ms=args.interval_ms,
                            stop=stop,
                            backlog=args.follow,
                        ),
                    }
                    delay = (
                        600
                        if report["cooldown"]
                        else 1
                        if report["due"] or (args.follow and latest(root) > day)
                        else 60
                    )
                except Deferred as exc:
                    report = {"day": str(day), "waiting": str(exc)}
                    delay = 3
                except (
                    OSError,
                    http.client.HTTPException,
                    DirectoryError,
                    RequestError,
                    sqlite3.OperationalError,
                ) as exc:
                    if not args.follow or (
                        isinstance(exc, sqlite3.OperationalError)
                        and not _contended(exc)
                    ):
                        raise
                    report = {"errors": 1, "type": type(exc).__name__}
                    delay = 600
            else:
                report = _archive(root, args, stop)
                delay = 60 if report["errors"] or not report["partitions"] else 1
            if not args.follow or stop.is_set():
                return report
            print(json.dumps(report), flush=True)
            if stop.wait(delay):
                return report
    raise ValueError("unknown command")


def main() -> int:
    args = parser().parse_args()
    try:
        result = run(args)
    except (
        ValueError,
        TypeError,
        KeyError,
        OverflowError,
        sqlite3.Error,
        RuntimeError,
        OSError,
        http.client.HTTPException,
        csv.Error,
    ) as exc:
        print(
            f"finance-ingest: {args.command} failed ({type(exc).__name__})",
            file=sys.stderr,
        )
        return 1
    if args.command == "init" and "minutes" in result:
        if result.get("reused"):
            record("databento", "persist", reused_rows=result["minutes"])
        else:
            record("databento", "persist", new_rows=result["minutes"])
    print(json.dumps(result, sort_keys=True))
    return 2 if result.get("errors") else 0


if __name__ == "__main__":
    raise SystemExit(main())
