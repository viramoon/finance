"""Account mode of finance-execute and finance-execute-live under the host supervisor."""

import argparse
from contextlib import nullcontext
from decimal import Decimal, localcontext
from itertools import groupby
import os
from pathlib import Path
import re
import sqlite3
import sys
import time

from ..domain.subaccount_ledger import LEDGER_CONTEXT
from . import account_signals, execution, paper_gateway, pretrade_quotes
from .account_authority import Authority, supervisor_alive
from .account_gateway import AccountBroker, snapshot
from .account_strategies import (
    FAILURES,
    _receipt as validated_receipt,
    order_result,
    resolve,
)
from .execution_checks import Halt, require
from .lab_files import decode, locked, optional, store
from .strategy_library import _private
from .strategy_lab import Lab
from .subaccount_coordinator import SubAccountCoordinator


ERRORS = (*FAILURES, sqlite3.Error)
REF = ("strategy_id", "strategy_version", "strategy_digest", "binding_revision")


def _code(reason):
    return reason if re.fullmatch("[a-z][a-z0-9_]{0,79}", reason) else "risk_rejected"


def _receipt(channel, row):
    return dict(
        channel=channel,
        **{k: row[k] for k in ("account_id", "sub_account_id", *REF)},
        instrument=None,
        inputs=[],
        status="disabled",
        reason=None,
        at_ns=str(time.time_ns()),
        signal_ns=None,
        held=None,
        target=None,
        stop_price=None,
        last_order=None,
    )


def _bindings(coordinator, channel):
    with coordinator.risk_engine._immediate_tx() as db:
        return db.execute(
            """SELECT b.*,s.execution_enabled AS child_enabled,e.execution_enabled AS parent_enabled,
                      e.reconciliation_clean
            FROM subaccount_strategy_bindings b JOIN virtual_sub_accounts s USING(account_id,sub_account_id)
            JOIN entity_accounts e USING(account_id) WHERE e.environment=? AND b.strategy_id IS NOT NULL
            ORDER BY b.account_id,b.sub_account_id""",
            (channel,),
        ).fetchall()


def _holding(sub, symbol):
    amount = sub.position_quantity(symbol)
    require(0 <= amount < 2**53 and amount == int(amount), "position_mismatch")
    return int(amount)


def _enabled(row):
    return (
        row["execution_mode"] == "execution_enabled"
        and row["child_enabled"]
        and row["parent_enabled"]
    )


def _stop(stop):
    return format(stop, "f") if stop and stop > 0 else None


def _terminal_order(parent, child):
    requested, filled = child.requested_quantity, child.filled_quantity
    return dict(
        status=order_result(requested, filled),
        side=parent.side,
        requested=requested,
        filled=filled,
        at_ns=str(parent.updated_ns),
    )


class Worker:
    """One channel, multiple observed entities and at most one explicitly armed entity."""

    def __init__(self, coordinator, lab, channel, authority):
        self.coordinator = coordinator
        self.fd = sys.stdin.fileno()
        self.lab = lab
        self.channel = channel
        self.authority = authority
        self.broker = None
        if authority is not None:
            self.broker = AccountBroker(coordinator, authority, self._review)
            coordinator.attach_venue_adapter(authority.alias, self.broker)
        self.plans = {}
        self.selections = {}
        self.books = {}
        self.blocked_quotes = {}
        self.uncertain = False
        self.last_orders = {}
        # Remember a consumed quote failure across supervisor restarts. A receipt
        # can only explain an already rejected signal, never authorize a retry.
        try:
            for item in optional(lab / f"account-receipts/{channel}.json") or []:
                row = validated_receipt(item, channel)
                if row["status"] == "blocked" and row["reason"] in {
                    "quote_changed",
                    "quote_changed_before_send",
                }:
                    self.blocked_quotes[row["account_id"], row["sub_account_id"]] = (
                        tuple(row[k] for k in REF),
                        int(row["signal_ns"]),
                        row["reason"],
                    )
        except ERRORS:
            self.blocked_quotes.clear()

    def _resolve(self, ref):
        with locked(self.lab):
            return resolve(self.lab, *ref[:3], laboratory=Lab)

    def _quote(self, feed, symbol):
        if (feed, symbol) not in self.books:
            book = feed.book(symbol)
            self.books[feed, symbol] = book, snapshot(symbol, book)
        return self.books[feed, symbol]

    def _reconciliation_reason(self, alias):
        risk = self.coordinator.risk_engine
        with risk._immediate_tx() as db:
            row = risk._require_entity_row_tx(db, alias)
        # Broker details, raw account numbers and internal conflict evidence
        # must never be copied into the public owner receipt.
        if (
            not row["reconciliation_clean"]
            and row["reconciliation_reason"] == "commission_over_reserve"
        ):
            return "commission_over_reserve"
        return "reconcile_required"

    def _review(self, parent):
        """Revalidate the selected version, exact inputs and decision at the write boundary."""
        deadlines = []
        for child in parent.children:
            ref, chosen, target, sub, quote = self.plans[child.sub_account_id]
            current = self._resolve(ref)
            require(
                current.evidence == chosen.evidence
                and current.asset == chosen.asset
                and current.effective_ns == chosen.effective_ns
                and (parent.side != "buy" or current.reserve == chosen.reserve),
                "binding_changed",
            )
            now = time.time_ns()
            require(
                self.authority.issued <= target.stamp <= now < target.expires
                and target.stamp > current.effective_ns,
                "expired",
            )
            deadlines.append(target.expires)
            if target.frame is not None:
                require(
                    account_signals.evaluate(
                        current, sub, self.authority.feed, quote, now
                    )
                    == target,
                    "binding_changed",
                )
        return min(deadlines)

    def _intend(self, row, result, sub, broker, quotes):
        if row["execution_mode"] == "disabled":
            return None
        require(row["switch_state"] == "steady", "binding_changed")
        ref = tuple(row[k] for k in REF)
        if ref[:3] not in self.selections:
            self.selections[ref[:3]] = self._resolve(ref)
        chosen = self.selections[ref[:3]]
        symbol = chosen.metadata["instrument"]
        result.update(instrument=symbol, inputs=chosen.metadata["inputs"])
        active = _enabled(row)
        AccountBroker.validate_instrument(
            symbol, self.authority if active and broker else None
        )
        legacy = decode(row["legacy_positions_json"] or "{}")
        require(
            not Decimal(legacy.get(symbol, "0")), "legacy_position_retained_on_symbol"
        )
        held = _holding(sub, symbol)
        result.update(
            held=held,
            stop_price=_stop(
                account_signals.stop_price(chosen, sub.positions.get(symbol))
            ),
        )
        feed = (
            self.authority.feed
            if broker
            else pretrade_quotes.Equity.open(self.lab / "execution-grant.json")
        )
        book, quote = self._quote(feed, symbol)
        if broker:
            broker.books[symbol] = book, quote
        quotes[symbol] = quote
        target = account_signals.evaluate(chosen, sub, feed, quote, time.time_ns())
        require(0 <= target.shares < 2**53, "risk_rejected")
        result.update(
            target=target.shares,
            signal_ns=str(target.stamp) if target.stamp else None,
            reason=target.reason,
            status="holding" if held else "waiting",
            stop_price=_stop(target.stop),
        )
        if not active:
            result.update(status="signal_only", reason="signal_only")
        elif not broker:
            result.update(status="blocked", reason="authorization_required")
        if not target.stamp:
            return None
        if active and broker:
            require(
                target.stamp >= self.authority.issued
                and target.stamp > chosen.effective_ns
                and target.stamp > row["last_consumed_signal_ns"],
                "expired",
            )
        sid = sub.sub_account_id
        with self.coordinator.risk_engine._immediate_tx() as db:
            consumed = self.coordinator._last_signal(db, row, symbol)
        if target.stamp <= consumed:
            if target.shares != held and not (active and not broker):
                prior = self.blocked_quotes.get((row["account_id"], sid))
                reason = (
                    prior[2]
                    if prior and prior[:2] == (ref, target.stamp)
                    else "pre_switch_or_replayed_signal_timestamp"
                )
                result.update(status="blocked", reason=reason)
            return None
        if row["last_signal_json"]:
            previous = decode(row["last_signal_json"])
            if (
                previous["symbol"] == symbol
                and previous["signal_ts_ns"] == target.stamp
            ):
                if active and broker and target.shares != held:
                    result.update(status="blocked", reason="expired")
                return None
        if active and broker:
            # A new mode selection cannot release an earlier entry, even if the
            # host was already armed when the child was switched off.
            require(target.stamp >= row["updated_ns"], "expired")
        self.plans[sid] = ref, chosen, target, sub, quote
        return target.intent(sub, quote, held, asset=chosen.asset)

    def _last_orders(self, alias, receipts):
        # Recover the most recent terminal allocation on startup or a binding
        # change. Subsequent signal ticks reuse it without scanning the journal.
        missing = set()
        for sid, result in receipts.items():
            ref = tuple(result[k] for k in REF)
            saved = self.last_orders.get((alias, sid))
            if saved is None or saved[0] != ref:
                self.last_orders[alias, sid] = ref, None
                missing.add(sid)
            else:
                result["last_order"] = saved[1]
        if not missing:
            return
        with self.coordinator.risk_engine._immediate_tx() as db:
            rows = db.execute(
                """SELECT * FROM coordinated_parent_orders
                   WHERE account_id=? AND environment=? AND status IN ('filled','cancelled')
                   ORDER BY rowid DESC""",
                (alias, self.channel),
            )
            for row in rows:
                parent = self.coordinator._row_to_parent_order(row)
                for child in parent.children:
                    sid = child.sub_account_id
                    if sid not in missing:
                        continue
                    ref, _ = self.last_orders[alias, sid]
                    if (
                        child.binding_revision == ref[3]
                        and child.strategy_version_ref == f"{ref[0]}@v{ref[1]}"
                    ):
                        order = _terminal_order(parent, child)
                        self.last_orders[alias, sid] = ref, order
                        receipts[sid]["last_order"] = order
                        missing.remove(sid)
                if not missing:
                    break

    def _entity(self, alias, bindings, receipts):
        broker = (
            self.broker if self.broker and self.broker.account_id == alias else None
        )
        self.plans.clear()
        if broker:
            broker.failures.clear()
            broker.books.clear()
        if not bindings[0]["reconciliation_clean"]:
            pending = True
        elif broker and any(_enabled(row) for row in bindings):
            try:
                for sid in broker.recover():
                    self.last_orders.pop((alias, sid), None)
                if "reconcile_required" in broker.failures.values():
                    self.uncertain = True
            except ERRORS:
                self.uncertain = True
            pending = self.uncertain
        else:
            pending = self.coordinator.list_parent_orders(alias, active_only=True)
        if pending:
            reason = self._reconciliation_reason(alias)
            for result in receipts.values():
                result.update(status="reconcile_required", reason=reason)
            return
        ledger = self.coordinator.risk_engine.load_entity_ledger(alias)
        intents, quotes = [], {}
        for row in bindings:
            sid = row["sub_account_id"]
            result = receipts[sid]
            try:
                intent = self._intend(
                    row, result, ledger.sub_accounts[sid], broker, quotes
                )
                if intent is not None:
                    intents.append(intent)
            except ERRORS as exc:
                code = (
                    _code(str(exc)) if isinstance(exc, Halt) else "source_unavailable"
                )
                result.update(status="blocked", reason=code)
        if not quotes:
            return
        if intents and broker and any(_enabled(row) for row in bindings):
            # The entity risk check requires fresh marks for residual holdings,
            # including a disabled sibling's and retained legacy positions. These
            # are valuation inputs only and can never create a strategy intent.
            for symbol in ledger.aggregated_positions():
                if symbol not in quotes:
                    try:
                        AccountBroker.validate_instrument(symbol, self.authority)
                        _, quotes[symbol] = self._quote(self.authority.feed, symbol)
                    except ERRORS:
                        # No alternate subscriptions or fabricated timestamps.
                        # The existing risk check rejects missing or stale marks.
                        continue
        report = self.coordinator.coordinate_cycle(
            alias,
            intents,
            quotes,
            execution_scope=frozenset(
                r["sub_account_id"] for r in bindings if broker and _enabled(r)
            ),
            expected_bindings={sid: plan[0] for sid, plan in self.plans.items()},
        )
        if broker and "reconcile_required" in broker.failures.values():
            self.uncertain = True
        ledger = self.coordinator.risk_engine.load_entity_ledger(alias)
        for outcome in report.outcomes:
            sid = outcome.sub_account_id
            result = receipts[sid]
            if outcome.outcome == "signal_only":
                continue
            sub = ledger.sub_accounts[sid]
            chosen = self.plans[sid][1]
            result["held"] = _holding(sub, outcome.symbol)
            if chosen.config is not None:
                result["stop_price"] = _stop(
                    account_signals.stop_price(
                        chosen, sub.positions.get(outcome.symbol)
                    )
                )
            if (
                broker
                and broker.failures.get(outcome.parent_tracking_id)
                == "reconcile_required"
            ):
                result.update(
                    status="reconcile_required",
                    reason=self._reconciliation_reason(alias),
                )
                if outcome.outcome != "submitted":
                    result.update(held=None, stop_price=None)
            elif outcome.outcome == "submitted":
                parent = self.coordinator.get_parent_order(outcome.parent_tracking_id)
                if parent.status in ("filled", "cancelled"):
                    child = next(
                        leg for leg in parent.children if leg.sub_account_id == sid
                    )
                    order = _terminal_order(parent, child)
                    self.last_orders[alias, sid] = tuple(result[k] for k in REF), order
                    result.update(status=order["status"], last_order=order)
                    if order["status"] != "filled":
                        result["reason"] = "ioc_remainder_cancelled"
                else:
                    result.update(status="submitted")
            elif outcome.outcome in ("blocked", "deferred"):
                reason = (
                    broker.failures.get(outcome.parent_tracking_id, outcome.reason)
                    if broker
                    else outcome.reason
                )
                status = "reconcile_required" if "reconcile" in reason else "blocked"
                result.update(status=status, reason=_code(reason))
                if reason in {"quote_changed", "quote_changed_before_send"}:
                    ref, _, target, *_ = self.plans[sid]
                    self.blocked_quotes[alias, sid] = ref, target.stamp, _code(reason)

    def tick(self):
        self.selections.clear()
        self.books.clear()
        if self.authority:
            self.authority.check()
        else:
            supervisor_alive(self.fd)
        page = []
        rows = _bindings(self.coordinator, self.channel)
        with localcontext(LEDGER_CONTEXT):
            for alias, group in groupby(rows, lambda row: row["account_id"]):
                batch = list(group)
                receipts = {
                    r["sub_account_id"]: _receipt(self.channel, r) for r in batch
                }
                self._entity(alias, batch, receipts)
                self._last_orders(alias, receipts)
                page.extend(receipts.values())
        if self.authority is None:
            supervisor_alive(self.fd)
        store(self.lab, f"account-receipts/{self.channel}.json", page, replace=True)


def _follow(worker):
    while True:
        worker.tick()
        # Do not silently reconnect a failed order session. Recovery requires
        # a fresh supervised startup, even if a grant remains in the ledger.
        require(not worker.uncertain, "reconcile_required")
        time.sleep(1)


def _sdk():
    # The release runtime supplies the data and calendar stack. Only the order
    # worker loads the host's separate, pinned IB SDK installation.
    interpreter = Path(os.environ["FINANCE_EXECUTION_PYTHON"])
    version = f"python{sys.version_info.major}.{sys.version_info.minor}"
    packages = interpreter.parent.parent / "lib" / version / "site-packages"
    require(
        interpreter.is_absolute()
        and interpreter.is_file()
        and packages.is_dir()
        and packages.resolve() == packages,
        "invalid_sdk",
    )
    sys.path.insert(0, str(packages))
    with execution.quiet_sdk():
        paper_gateway._native()


def main(argv=None):
    parser = argparse.ArgumentParser(allow_abbrev=False)
    parser.add_argument("channel", choices=("paper", "live"))
    modes = parser.add_mutually_exclusive_group(required=True)
    modes.add_argument("--watch", action="store_true")
    modes.add_argument("--execute", action="store_true")
    args = parser.parse_args(argv)
    prior = os.umask(0o077)
    try:
        require(os.environ.get("FERTILE_ENABLE_ACCOUNTS") == "1", "accounts_disabled")
        if args.watch:
            supervisor_alive(sys.stdin.fileno())
        lab, data = (
            Path(os.environ["FERTILE_LAB_ROOT"]),
            Path(os.environ["FERTILE_DATA_ROOT"]),
        )
        _private(lab, directory=True)
        path = execution.account_path(data)
        if path is None:
            raise Halt("account_binding_required")
        with SubAccountCoordinator._join_supervisor(path) as coordinator:
            authority = None
            if args.execute:
                authority = Authority(
                    coordinator, lab, data, args.channel, sys.stdin.fileno()
                )
                _sdk()
            with authority.exclusive(data) if authority else nullcontext():
                worker = Worker(coordinator, lab, args.channel, authority)
                if authority:
                    authority.check()
                    print("ready", flush=True)
                _follow(worker)
        return 0
    except Exception:
        print("account_worker_unavailable", file=sys.stderr)
        return 1
    finally:
        os.umask(prior)


if __name__ == "__main__":
    sys.exit(main())
