"""Drain prior Colab leases and receipts, then migrate outstanding market needs."""

import argparse
from pathlib import Path
import signal
import sqlite3
from threading import Event
from time import time_ns

from ...data_layer.history_archive import History
from ...data_layer.history_partitions import document
from ...data_layer.ingest_minutes import radar_root
from ...data_layer.option_history.store import Settings
from ...data_layer.research_bars import Sources
from ...data_layer.research_pool import Pool
from ...data_layer.task_demands import (
    SECOND,
    cleanup,
)
from .machine import DriveColab, release
from .storage import Local, external
from .task_ledger import Ledger, journal
from .task_package import (
    HEX,
    digest,
    parse,
)
from .task_storage import ID, folders

TRANSIENT = (OSError, RuntimeError, sqlite3.Error)
INPUT_ERRORS = (KeyError, TypeError, ValueError, RecursionError, OverflowError)


def clock():
    return time_ns() // SECOND


class Controller:
    """An upgrade may settle a prior allocation but cannot claim new work."""

    def __init__(
        self,
        ledger: Ledger,
        pool: Pool,
        inbox,
        outbox,
        machine: DriveColab,
        health: Path,
        stop: Event,
    ):
        self.ledger = ledger
        self.pool = pool
        self.inbox = inbox
        self.outbox = outbox
        self.machine = machine
        self.health = health
        self.stop = stop

    def _cancelled(self, task):
        raw = self.inbox.get(f"cancel-{task.sha}.json", 1024)
        return raw is not None and document(raw) == dict(
            schema="colab-cancel.v1", manifest_sha256=task.sha
        )

    def _result(self, active, remote):
        key = active["task"]
        raw = remote.get("result-" + key + ".json", 4096)
        if raw is None:
            return None
        obj = document(raw)
        if (
            obj
            != {
                "schema": "colab-result.v1",
                "manifest_sha256": key,
                "claim_sha256": digest(active["claim"]),
                "output_id": obj.get("output_id"),
                "size": obj.get("size"),
            }
            or not isinstance(obj["output_id"], str)
            or not ID.fullmatch(obj["output_id"])
            or type(obj["size"]) is not int
            or obj["size"] <= 0
        ):
            raise ValueError("unverified result")
        remote.verify_output(key, obj)
        return digest(raw)

    def reap(self):
        active = self.ledger.active()
        if not active:
            if self.machine.local.get("active.json") is not None:
                self.machine.recover()
            return
        key = active["task"]
        raw = self.ledger.db.execute(
            "SELECT manifest FROM tasks WHERE manifest_sha256=?", (key,)
        ).fetchone()[0]
        task = parse(raw, key)
        reason = self.ledger.outcome(key)
        # Release before a potentially offline Drive read. Never clear the
        # journal lock if even one server assignment remains unexplained.
        try:
            self.machine.recover()
        except TRANSIENT + INPUT_ERRORS:
            self.ledger.move(task, "RUNNING_COLAB", clock(), "verifying_release")
            return
        try:
            result = self._result(active, self.outbox)
        except INPUT_ERRORS:
            result = None
            reason = "invalid"
        except TRANSIENT:
            self.ledger.move(task, "RUNNING_COLAB", clock(), "offline")
            return
        if result:
            state = "COMPLETED"
            reason = "partial_symbols" if self.ledger.excluded(key) else "none"
        elif reason == "cancelled":
            state = "CANCELLED"
        else:
            state = "FAILED"
            if reason not in ("timeout", "invalid"):
                reason = "failed"
        self.ledger.finish(task, state, reason, clock(), released=True, result=result)

    def flush(self):
        for item in self.ledger.db.execute(
            "SELECT * FROM receipts WHERE NOT cleaned OR NOT sent"
        ).fetchall():
            key = item["task"]
            if not item["cleaned"]:
                try:
                    for source in ("ibkr", "thetadata", "databento"):
                        cleanup(self.pool.sources.base, key, source)
                    with self.ledger.write() as db:
                        db.execute("UPDATE receipts SET cleaned=1 WHERE task=?", (key,))
                except TRANSIENT + INPUT_ERRORS:
                    pass
            if not item["sent"] and not self.stop.is_set():
                try:
                    self.outbox.put("receipt-" + key + ".json", item["body"])
                    with self.ledger.write() as db:
                        db.execute("UPDATE receipts SET sent=1 WHERE task=?", (key,))
                except TRANSIENT + INPUT_ERRORS:
                    pass

    def drain(self, market_inbox=None):
        """No discovery, claims or payloads. Reconcile previously journaled work."""
        self.reap()
        self.flush()
        counts = dict(migrated=0, settled=0, invalid=0)
        for row in self.ledger.tasks():
            if self.stop.is_set():
                break
            task = parse(row["manifest"], row["manifest_sha256"])
            try:
                if clock() >= task.expires:
                    state, reason = "BLOCKED", "expired"
                elif self._cancelled(task):
                    state, reason = "CANCELLED", "cancelled"
                else:
                    # The old finite boost must not survive even if the new
                    # destination is still disabled or unreachable.
                    for source in ("ibkr", "thetadata", "databento"):
                        cleanup(self.pool.sources.base, task.sha, source)
                    if market_inbox is None:
                        continue
                    self._migrate(task, market_inbox)
                    state, reason = "CANCELLED", "migrated"
                self.ledger.finish(task, state, reason, clock())
                counts["migrated" if reason == "migrated" else "settled"] += 1
            except TRANSIENT:
                continue
            except INPUT_ERRORS:
                counts["invalid"] += 1
        self.flush()
        outstanding = self.ledger.db.execute(
            "SELECT COUNT(*) FROM receipts WHERE NOT sent OR NOT cleaned"
        ).fetchone()[0]
        remaining = (
            len(self.ledger.tasks())
            + int(self.ledger.active() is not None)
            + outstanding
        )
        return dict(complete=not remaining, remaining=remaining, **counts)

    def _migrate(self, task, destination):
        """Build a restart-stable manifest from catalog identities, never from a ZIP."""
        from ...core.market_identity import Asset, reference
        from ...data_layer import databento_store as stocks, reference_demand
        from .data_request import MAX_TTL, MarketRequest
        from .market_requests import write_verified

        if destination.target_identity().rsplit(":", 1)[-1] in {
            getattr(folder, "folder_id", None)
            for folder in (self.inbox, self.pool.remote, self.outbox)
        }:
            raise ValueError("migration requires a separate destination")
        now = clock()
        key = f"migration-{task.sha}.json"
        local = self.machine.local
        saved = local.get(key, 256 * 1024)
        if saved is None:
            sources = self.pool.sources
            excluded = {
                (r["source"], r["symbol"]) for r in self.ledger.excluded(task.sha)
            }
            routes = {}
            for need in task.needs(legacy=False):
                if (need.source, need.symbol) in excluded:
                    continue
                symbol = need.symbol
                if symbol in routes and need.source != "thetadata":
                    continue
                if need.source == "thetadata":
                    asset = Asset("option", symbol, "OPRA")
                    product = "options"
                elif reference(symbol):
                    _, series = sources.grant(need)
                    venue, kind, _, _ = reference_demand.listing(
                        sources.base, need.day, symbol, series.license, time_ns()
                    )
                    asset = Asset(kind, symbol, venue)
                    product = "underlying"
                else:
                    with stocks.store(sources.base) as db:
                        info = stocks.definition(
                            db, sources.history.secret, symbol, need.day, time_ns()
                        )
                    asset = Asset(info["asset"], symbol, info["venue"])
                    product = task.dataset.removeprefix("equs.")
                routes[asset.id if need.source == "thetadata" else symbol] = dict(
                    instrument_id=asset.id,
                    source=need.source,
                    product=product,
                    dataset="option_ohlc"
                    if asset.kind == "option"
                    else asset.kind + "_bars",
                    frequency=need.frequency,
                )
            plan = MarketRequest(
                task.manifest["start_date"],
                task.manifest["end_date"],
                list(routes.values()),
                now,
                min(task.expires, now + MAX_TTL),
                min(9, task.priority // 100),
            )
            local.put(key, plan.encode())
        else:
            plan = MarketRequest.parse(saved)
        write_verified(destination, plan.path, plan.encode(), immutable=True)

    def close(self):
        self.reap()
        self.flush()


def market_inbox(config_path):
    """Use only the operator's explicitly enabled, private market inbox."""
    from ...data_layer.research_drive_snapshot import RcloneScopedDriveTransport
    from .storage import read_file

    if not config_path:
        return None
    path = Path(config_path)
    if (
        not path.is_absolute()
        or path.resolve() != path
        or path.stat().st_mode & 0o777 != 0o600
    ):
        raise ValueError("invalid market snapshot configuration")
    spec = document(read_file(path, 1024 * 1024, private=True))
    if spec["schema"] != "production-research-snapshot.v1":
        raise ValueError("invalid market snapshot version")
    cfg = spec.get("market_requests", {})
    if cfg.get("enabled") is not True:
        return None
    profile = Path(spec["rclone_config"])
    if not profile.is_absolute() or profile.resolve() != profile:
        raise ValueError("invalid rclone profile")
    return RcloneScopedDriveTransport("market-in", cfg["inbox"], rclone_config=profile)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    for name in (
        "root",
        "data-root",
        "drive-config",
        "history-config",
        "health",
        "options-config",
    ):
        parser.add_argument("--" + name, type=Path, required=name != "options-config")
    parser.add_argument("--colab-account-sha256", required=True)
    parser.add_argument("--approved-research-data", action="store_true", required=True)
    parser.add_argument("--market-inbox-config", type=Path)
    parser.add_argument("--follow", action="store_true")
    args = parser.parse_args(argv)
    if not HEX.fullmatch(args.colab_account_sha256):
        raise ValueError("expected research identity digest")
    local = Local(external(args.root) / "drive-colab")
    stop = Event()
    previous = {}

    stopping = False

    def shutdown(*_):
        nonlocal stopping
        if stopping:
            return
        stopping = True
        stop.set()

    try:
        for sig in (signal.SIGINT, signal.SIGTERM):
            previous[sig] = signal.signal(sig, shutdown)
        with journal(local) as journal_db:
            release(local, confirm_inactive=True)
            machine = DriveColab(local, args.colab_account_sha256)
            history = History(args.history_config)
            options = (
                Settings.load(args.options_config) if args.options_config else None
            )
            sources = Sources(
                radar_root(args.data_root), history, options, production=True
            )
            inbox, data, outbox = folders(local, args.drive_config, history)
            controller = Controller(
                journal_db,
                Pool(data, sources),
                inbox,
                outbox,
                machine,
                external(args.health),
                stop,
            )
            try:
                while not stop.is_set():
                    try:
                        controller.drain(market_inbox(args.market_inbox_config))
                    except TRANSIENT:
                        if not args.follow:
                            raise
                    if not args.follow or stop.wait(10):
                        break
            finally:
                controller.close()
            return int(journal_db.active() is not None)
    finally:
        for sig, handler in previous.items():
            signal.signal(sig, handler)
