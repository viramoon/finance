"""Isolated read-only account poller. No exchange credentials in argv, errors or stdout."""

import argparse
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from decimal import localcontext
import logging
import os
from pathlib import Path
import signal
import sqlite3
from threading import Event
import time
from zoneinfo import ZoneInfo

from ...domain.accounting import Invalid, ensure
from .. import diagnostics
from . import binance, hyperliquid, ibkr, inputs, store
from .transport import Reader

CODES = frozenset(
    """
account_mismatch ambiguous_sequence conflicting_record credentials currency_mismatch decision_mismatch
duplicate_account duplicate_key future_snapshot gateway_error gateway_offline
gateway_timeout history_backfill history_limit instrument_changed invalid_alias invalid_configuration
invalid_currency invalid_data invalid_label invalid_number invalid_opening invalid_size
invalid_time missing_multiplier opening_only permissions price_revision_pending provider_response rate_limit
read_only_required regressed_snapshot response_limit sdk_version single_gateway snapshot_changed
source_changed unsafe_file unsafe_ledger unsafe_root unsupported_instrument
unsupported_margin unsupported_operation
""".split()
)


def category(error):
    if isinstance(error, Invalid) and str(error) in CODES:
        return str(error)
    if isinstance(error, (sqlite3.Error, BlockingIOError)):
        return "storage"
    if isinstance(error, (FileNotFoundError, PermissionError)):
        return "private_file"
    if isinstance(error, OSError):
        return "unreachable"
    if isinstance(error, ImportError):
        return "sdk_version"
    return "invalid_data"


def millis():
    return time.time_ns() // 1_000_000


def download(plan, start, end):
    with localcontext() as context:
        context.prec = 80
        end = millis()
        if plan.source == "statement":
            return inputs.statement(plan)
        if plan.source == "ibkr":
            return ibkr.read(plan, end)
        adapter = binance if plan.source.startswith("binance_") else hyperliquid
        return adapter.read(plan, Reader(plan.credentials), start, end)


def preflight(plan):
    if plan.source == "ibkr":
        account, _ = ibkr.identity(plan)
        if plan.options.get("flex_xml"):
            ibkr.flex(plan, account, millis())
        ZoneInfo(plan.options.get("timezone", "America/New_York"))
        ibkr._native()
    if plan.source == "statement":
        inputs.supplement(plan, inputs.statement(plan))
    elif "supplement" in plan.options:
        inputs.private_json(plan.options["supplement"])
    inputs.annotations(plan)


def collect(root, interval, plans, follow, stop, *, fetch=download):
    """One SQLite writer. Slow providers never stall other sources' commits."""
    failures = {p.name: 0 for p in plans}
    due = {p.name: 0.0 for p in plans}
    active = {}
    with store.writer(root) as db, ThreadPoolExecutor(max_workers=4) as workers:
        store.configure(db, plans, interval)
        while not stop.is_set():
            for p in plans:
                if due.get(p.name, float("inf")) <= time.monotonic():
                    del due[p.name]
                    end = millis()
                    active[
                        workers.submit(fetch, p, store.start_time(db, p, end), end)
                    ] = (p, time.monotonic_ns())
            if not active:
                if not follow:
                    break
                stop.wait(max(0, min(due.values()) - time.monotonic()))
                continue
            completed, _ = wait(active, timeout=1, return_when=FIRST_COMPLETED)
            for task in completed:
                p, started = active.pop(task)
                delay = interval
                try:
                    batch = task.result()
                    if isinstance(batch, inputs.HistoryPage):
                        store.stage(db, p, batch)
                        store.failure(db, p, millis(), "history_backfill")
                        failures[p.name] = 1
                        diagnostics.log(
                            "account",
                            "history_backfill",
                            source=p.source,
                            count=len(batch.fills),
                            age_ms=millis() - batch.until,
                        )
                        print("account", p.source, "history_backfill", flush=True)
                        if follow:
                            due[p.name] = time.monotonic() + max(60, interval)
                        continue
                    summary = store.commit(db, p, batch, root, millis())
                except Exception as error:
                    reason = category(error)
                    store.failure(db, p, millis(), reason)
                    failures[p.name] += 1
                    delay = max(
                        interval,
                        min(
                            3600,
                            (120 if reason == "rate_limit" else 30)
                            * 2 ** min(7, failures[p.name]),
                        ),
                    )
                    diagnostics.log(
                        "account",
                        reason,
                        source=p.source,
                        elapsed_us=(time.monotonic_ns() - started) // 1000,
                    )
                    status = "error " + reason
                else:
                    failures[p.name] = 0
                    status = "partial" if summary["issues"] else "ready"
                    diagnostics.log(
                        "account",
                        status,
                        source=p.source,
                        count=len(summary["issues"]),
                        age_ms=millis() - batch.balance.at,
                        elapsed_us=(time.monotonic_ns() - started) // 1000,
                    )
                print("account", p.source, status, flush=True)
                if follow:
                    due[p.name] = time.monotonic() + delay
    return int(any(failures.values()) and not stop.is_set())


def main(argv=None):
    # IB's SDK may log full account messages even when an incoming event is ignored.
    logging.disable(logging.CRITICAL)
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default=os.environ.get("FINANCE_ACCOUNTS_FILE"))
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument(
        "--check", action="store_true", help="offline configuration validation"
    )
    action.add_argument("--once", action="store_true")
    action.add_argument("--follow", action="store_true")
    args = parser.parse_args(argv)
    stop = Event()
    for sig in (signal.SIGINT, signal.SIGTERM):
        signal.signal(sig, lambda *_: stop.set())
    try:
        ensure(args.config, "invalid_configuration")
        interval, plans = inputs.configuration(args.config)
        if args.check:
            if "FERTILE_DATA_ROOT" in os.environ:
                store.check_storage(Path(os.environ["FERTILE_DATA_ROOT"]))
            for plan in plans:
                preflight(plan)
            print("account configuration valid", len(plans))
            return 0
        root = Path(os.environ.get("FERTILE_DATA_ROOT", ""))
        return collect(root, interval, plans, args.follow, stop)
    except Exception as error:
        print("account collector unavailable", category(error), flush=True)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
