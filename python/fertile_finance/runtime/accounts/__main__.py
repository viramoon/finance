"""Isolated read-only account poller. No exchange credentials in argv, errors or stdout."""

import argparse
from concurrent.futures import FIRST_COMPLETED, ThreadPoolExecutor, wait
from decimal import localcontext
from functools import partial
import logging
import os
from pathlib import Path
import signal
import sqlite3
from threading import Event
import time
from zoneinfo import ZoneInfo

from ...domain.accounting import Invalid, ensure, token
from .. import diagnostics
from . import binance, hyperliquid, ibkr, inputs, managed, sdk_worker, store
from .transport import Reader

CODES = frozenset(
    """
account_mismatch ambiguous_sequence conflicting_record credentials currency_mismatch decision_mismatch
duplicate_account duplicate_key future_snapshot gateway_error gateway_offline
gateway_timeout history_backfill history_limit instrument_changed invalid_alias invalid_configuration
invalid_currency invalid_data invalid_label invalid_number invalid_opening invalid_size
invalid_time missing_multiplier opening_only permissions price_revision_pending provider_response rate_limit
read_only_required regressed_snapshot response_limit sdk_version snapshot_changed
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
            if python := os.environ.get("FINANCE_ACCOUNTS_SDK"):
                return sdk_worker.run(python, plan)
            return ibkr.read(plan, end)
        adapter = binance if plan.source.startswith("binance_") else hyperliquid
        return adapter.read(plan, Reader(plan.credentials), start, end)


def preflight(plan):
    if plan.source == "ibkr":
        account, _ = ibkr.identity(plan)
        if plan.options.get("flex_xml"):
            ibkr.flex(plan, account, millis())
        ZoneInfo(plan.options.get("timezone", "America/New_York"))
        if python := os.environ.get("FINANCE_ACCOUNTS_SDK"):
            sdk_worker.run(python, plan, check=True)
        else:
            ibkr._native()
    if plan.source == "statement":
        inputs.supplement(plan, inputs.statement(plan))
    elif "supplement" in plan.options:
        inputs.private_json(plan.options["supplement"])
    inputs.annotations(plan)


def collect(root, interval, plans, follow, stop, *, fetch=download, hot=False):
    """One SQLite writer. Slow providers never stall other sources' commits."""
    static = plans
    configured = None
    version = None
    invalid = False
    failures = {}
    due = {}
    active = {}
    with store.writer(root) as db, ThreadPoolExecutor(max_workers=4) as workers:
        while not stop.is_set():
            if hot:
                updated, plans, failed = managed.selections(root, static, db)
                if failed and not invalid:
                    print("account ibkr error invalid_configuration", flush=True)
                version, invalid = updated, failed
            if plans != configured:
                store.configure(db, plans, interval)
                previous = {p.name: p for p in configured or []}
                configured = plans
                failures = {
                    p.name: failures.get(p.name, 0) if previous.get(p.name) == p else 0
                    for p in plans
                }
                due = {
                    name: time_due for name, time_due in due.items() if name in failures
                }
                for p in plans:
                    if previous.get(p.name) != p:
                        due[p.name] = 0.0
            for p in plans:
                if due.get(p.name, float("inf")) <= time.monotonic():
                    # Never overlap two subscriptions with the same client id
                    # while an old channel is draining after a profile change.
                    if any(
                        other.name == p.name
                        or (p.source == other.source == "ibkr" and p.mode == other.mode)
                        for other, _, _ in active.values()
                    ):
                        continue
                    del due[p.name]
                    end = millis()
                    active[
                        workers.submit(fetch, p, store.start_time(db, p, end), end)
                    ] = (p, time.monotonic_ns(), version)
            if not active:
                if not follow:
                    break
                delay = max(
                    0, min(due.values(), default=float("inf")) - time.monotonic()
                )
                stop.wait(min(1, delay) if hot else delay)
                continue
            completed, _ = wait(active, timeout=1, return_when=FIRST_COMPLETED)
            for task in completed:
                p, started, pinned = active.pop(task)
                guard = None
                if hot and p.source == "ibkr":
                    guard = partial(managed.current, root, pinned)
                    if p not in plans or not guard():
                        if p in plans:
                            due[p.name] = 0.0
                        continue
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
                    if p.ibkr_account is not None:
                        ensure(
                            batch.subject == token("ibkr", p.ibkr_account),
                            "account_mismatch",
                        )
                    summary = store.commit(db, p, batch, root, millis(), current=guard)
                except Exception as error:
                    if guard and not guard():
                        due[p.name] = 0.0
                        continue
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
    return int((invalid or any(failures.values())) and not stop.is_set())


def main(argv=None):
    # IB's SDK may log full account messages even when an incoming event is ignored.
    logging.disable(logging.CRITICAL)
    os.umask(0o077)
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", default=os.environ.get("FINANCE_ACCOUNTS_FILE"))
    parser.add_argument(
        "--managed",
        action="store_true",
        help="watch the private host IB channel selections",
    )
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
        ensure(args.config or args.managed, "invalid_configuration")
        interval, plans = (
            inputs.configuration(args.config) if args.config else (120, [])
        )
        root = Path(
            os.environ.get(
                "FINANCE_ACCOUNTS_ROOT", os.environ.get("FERTILE_DATA_ROOT", "")
            )
        )
        if args.check:
            if (
                args.managed
                or "FERTILE_DATA_ROOT" in os.environ
                or "FINANCE_ACCOUNTS_ROOT" in os.environ
            ):
                store.check_storage(root)
            if args.managed:
                _, plans, _ = managed.selections(root, plans)
            for plan in plans:
                # The optional Gateway SDK and profiles can arrive after boot.
                # Runtime will record any failures against that channel alone.
                if args.managed and plan.source == "ibkr":
                    continue
                preflight(plan)
            print("account configuration valid", len(plans))
            return 0
        return collect(root, interval, plans, args.follow, stop, hot=args.managed)
    except Exception as error:
        print("account collector unavailable", category(error), flush=True)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
