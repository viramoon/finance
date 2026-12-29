"""Manage reviewed account declarations and the legacy one-session sandbox."""

from __future__ import annotations

import argparse
from contextlib import closing, contextmanager
from dataclasses import replace
from datetime import date, timedelta
from decimal import Decimal, localcontext
import fcntl
from hashlib import sha256
import os
from pathlib import Path
import re
from secrets import token_hex
import sqlite3
import sys
import time

from ..core.market_protocol import U64Text
from . import execution, pretrade_quotes, targets
from .execution_checks import Halt
from .execution_layer import Snapshot, money
from .strategy_library import _private
from .strategy_lab import (
    EXECUTION_STATE,
    HASH,
    Lab,
    Refused,
    check,
    digest,
    encode,
    execution_current,
    execution_enabled,
    execution_view,
    load,
    locked,
    optional,
    reviewed_signal,
    store,
)

SECOND = 10**9
DAY = 86400 * SECOND
RISK = (
    "max_shares",
    "max_order_usd",
    "max_deviation_bps",
    "max_signal_age_seconds",
    "max_session_buys",
    "max_session_buy_usd",
)
BASE = {
    "schema",
    "strategy_id",
    "version",
    "run_id",
    "channel",
    "instrument",
    "lot_size",
    "equity",
    "expires_ns",
    *RISK,
}
PAPER = {"contract_id", "account_sha256", "quote_sha256", "data_root_sha256"}
ERRORS = (
    Refused,
    Halt,
    OSError,
    ValueError,
    KeyError,
    IndexError,
    TypeError,
    ArithmeticError,
    ImportError,
    RecursionError,
    sqlite3.Error,
)


def _equity_sessions(start, end):
    from ..data_layer.history_partitions import sessions

    return sessions(start, end)


def _window(lab, spec, signal):
    """Admit only the first session after the last completely observed bar."""
    day = date.fromisoformat(signal["decision"]["as_of"])
    instrument = spec["instrument"]
    if re.fullmatch(r"[A-Z][A-Z0-9]{1,31}", instrument):
        check(spec["channel"] == "simulate")
        check(lab.binding.get("instrument") == instrument)
        rows = lab.current_rows()
        check(
            all(
                row["date"] == (day - timedelta(days=len(rows) - i - 1)).isoformat()
                for i, row in enumerate(rows)
            ),
            "conflict",
        )
        opens = (day - date(1970, 1, 1)).days * DAY + DAY
        return (day + timedelta(days=1)).isoformat(), opens, opens, opens + DAY
    check(lab.binding.get("instrument") == instrument and money(spec["lot_size"]) == 1)
    check(
        re.fullmatch(
            r"[A-Z][A-Z0-9-]{0,15}\.(XNYS|XNAS|ARCX|ARCA|NASDAQ|NYSE)", instrument
        )
    )
    rows = lab.current_rows()
    calendar = _equity_sessions(
        date.fromisoformat(rows[0]["date"]), day + timedelta(days=14)
    )
    check(
        len(calendar) > len(rows)
        and all(r["date"] == calendar[i].day.isoformat() for i, r in enumerate(rows))
    )
    current, following = calendar[len(rows) - 1 : len(rows) + 1]
    return following.day.isoformat(), current.closes, following.opens, following.closes


def _risk(spec, plan_hash):
    return execution.Limits(
        plan_hash,
        {spec["instrument"]: spec["contract_id"]},
        **{k: spec[k] for k in RISK},
    )


def _paper_authority(root, state):
    """Require all existing policy, isolated endpoint, account and non-display checks."""
    check(os.environ.get("FERTILE_ENABLE_ACCOUNTS") == "1", "forbidden")
    spec = state["plan"]["spec"]
    check(spec["channel"] == "paper")
    data = Path(os.environ["FERTILE_DATA_ROOT"])
    execution.require_standalone(data, "paper")
    account, name, limits = execution._paper_setup(
        root / "execution-policy.json", strict=True
    )
    _private(data, directory=True)
    check(
        sha256(str(data).encode()).hexdigest() == spec["data_root_sha256"]
        and sha256(account.encode()).hexdigest() == spec["account_sha256"]
        and limits == _risk(spec, state["plan_sha256"]),
        "forbidden",
    )
    feed = pretrade_quotes.Equity.open(root / "execution-grant.json")
    check(feed.digest == spec["quote_sha256"], "forbidden")
    directory = data / "finance-state/decisions"
    _private(directory, directory=True)
    return account, directory / (name + ".sqlite3"), limits, feed


def _plan(root, spec):
    check(
        spec["schema"] == "strategy-execution.v1"
        and spec["channel"] in ("simulate", "paper")
    )
    paper = spec["channel"] == "paper"
    check(set(spec) == (BASE | PAPER if paper else BASE))
    check(HASH.fullmatch(spec["run_id"]))
    if paper:
        check(all(HASH.fullmatch(spec[k]) for k in PAPER - {"contract_id"}))
    for key, maximum in (
        ("max_shares", 1000000),
        ("max_deviation_bps", 1000),
        ("max_signal_age_seconds", 345600),
        ("max_session_buys", 10000),
    ):
        check(type(spec[key]) is int and 0 < spec[key] <= maximum)
    check(money(spec["equity"]) > 0 and money(spec["lot_size"]) <= 1)
    money(spec["max_order_usd"])
    money(spec["max_session_buy_usd"])
    lab = Lab(root)
    signal = reviewed_signal(lab, spec)
    session, stamp, opens, closes = _window(lab, spec, signal)
    # Continuous spot simulation enters at the first fresh quote. US equity admission
    # is limited to the first minute of the next actual regular session.
    deadline = min(
        stamp + spec["max_signal_age_seconds"] * SECOND,
        closes - 60 * SECOND,
        opens + (DAY if stamp == opens else 60 * SECOND),
    )
    now = time.time_ns()
    expires = U64Text(spec["expires_ns"]).integer
    check(
        stamp <= now < deadline
        and opens < deadline
        and closes <= expires <= now + 7 * DAY,
        "conflict",
    )
    plan = dict(
        spec=spec,
        signal=signal,
        session=session,
        stamp=stamp,
        opens=opens,
        closes=closes,
        entry_deadline=deadline,
    )
    if paper:
        _risk(spec, digest(plan))
    return plan


def bind(root, spec, *, preview=False):
    with locked(root):
        plan = _plan(root, spec)
        plan_sha256 = digest(plan)
        if preview:
            return {"plan_sha256": plan_sha256}
        previous = optional(root / EXECUTION_STATE)
        if previous:
            check(
                not execution_enabled(previous)
                and previous["status"] != "reconcile_required"
                and not previous["held"]
                and (
                    previous["last_receipt"] is None
                    or previous["plan"]["closes"] <= time.time_ns()
                ),
                "conflict",
            )
        state = dict(
            plan=plan,
            plan_sha256=plan_sha256,
            bound_ns=time.time_ns(),
            binding_revision=token_hex(32),
            status="inactive",
            finished=False,
            last_receipt=None,
            held=0,
            basis=None,
        )
        if spec["channel"] == "paper":
            _, path, _, _ = _paper_authority(root, state)
        else:
            path = root / ("simulate-" + plan_sha256 + ".sqlite3")
        # Never open a gateway or issue a fresh plan over a consumed ledger.
        if path.exists() or path.is_symlink():
            with _ledger(path) as db:
                _preflight(db, state, plan["opens"])
        store(root, EXECUTION_STATE, state, replace=True)
        return execution_view(root, state)


@contextmanager
def _ledger(path):
    _private(path.parent, directory=True)
    fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600)
    with os.fdopen(fd, "r+b") as lock:
        info = _private(path)
        check(os.path.samestat(info, os.fstat(lock.fileno())))
        fcntl.flock(fd, fcntl.LOCK_EX | fcntl.LOCK_NB)
        with closing(sqlite3.connect(path.as_uri() + "?mode=rw", uri=True)) as db:
            db.execute("PRAGMA trusted_schema=OFF")
            execution.initialize(db)
            yield db


def _target_source(source, target):
    # A one-frame private queue. Never expose an old entry to another follower.
    targets.initialize(source)
    with source:
        source.execute(
            "CREATE TABLE decision_checkpoint(id INTEGER PRIMARY KEY, replay_offset INTEGER)"
        )
        source.execute("INSERT INTO decision_checkpoint VALUES (1,?)", (target.offset,))
        source.execute(
            "INSERT INTO execution_targets VALUES (?,?,?,?,?,?,?)",
            (
                target.offset,
                target.plan,
                target.symbol,
                target.stamp,
                str(target.shares),
                target.reference,
                target.available_ns,
            ),
        )
    check(execution.batch(source, target.offset) == [target])


class _Market:
    def __init__(self, symbol, book):
        self.symbol = symbol
        self.quote = book

    def book(self, symbol):
        check(symbol == self.symbol)
        return self.quote


def _checked_book(root, state, feed):
    plan = state["plan"]
    spec = plan["spec"]
    lot = money(spec["lot_size"])
    book = feed.book(spec["instrument"])
    check(not book.diagnostic_only and 0 < book.bid <= book.ask)

    def fresh():
        if book.check_fresh is not None:
            book.check_fresh()
        now = time.time_ns()
        limit = plan["closes"] if state["held"] else plan["entry_deadline"]
        check(
            max(state["armed_ns"], plan["opens"])
            <= now
            < min(limit, int(spec["expires_ns"])),
            "conflict",
        )

    def verify():
        book.verify()
        execution_current(root, plan)
        check(
            load(root / EXECUTION_STATE)["binding_revision"]
            == state["binding_revision"]
        )
        if spec["channel"] == "paper":
            _paper_authority(root, state)
        fresh()

    # Keep a whole-share Paper price in the original external precision.
    bid, ask = (book.bid, book.ask) if lot == 1 else (book.bid * lot, book.ask * lot)
    for price in (bid, ask):
        check(_basis(format(price, "f")) == price)
    return replace(book, bid=bid, ask=ask, verify=verify, check_fresh=fresh)


def _basis(text):
    """A ledger product may contain twice the digits of an external quote."""
    check(
        isinstance(text, str)
        and len(text) <= 57
        and len(text.replace(".", "")) <= 56
        and re.fullmatch(r"(?:0|[1-9][0-9]*)(?:\.[0-9]+)?", text)
    )
    value = Decimal(text)
    check(value > 0)
    return value


def _target(state, book):
    plan = state["plan"]
    signal, spec = plan["signal"], plan["spec"]
    now = time.time_ns()
    if state["held"]:
        stop = Decimal(signal["decision"]["stop_loss"])
        if now >= plan["closes"] - 60 * SECOND:
            phase = "close"
        elif stop > 0 and book.bid <= _basis(state["basis"]) * (1 - stop):
            phase = "stop"
        else:
            return None
        stamp, reference, quantity = now, book.bid, 0
    else:
        phase = "entry"
        stamp = plan["stamp"]
        amount = Decimal(signal["decision"]["amount"])
        fee = Decimal(signal["cost_bps"]) / 10000
        check(0 <= amount <= money(spec["equity"]))
        quantity = int(amount // (book.ask * (1 + fee)))
        reference = money(signal["reference"])
        lot = money(spec["lot_size"])
        if lot != 1:
            reference *= lot
    check(0 <= quantity <= spec["max_shares"])
    delta = quantity - state["held"]
    if delta:
        price = book.side(delta)
        check(
            max(abs(price - reference), book.ask - book.bid) * 10000
            <= reference * spec["max_deviation_bps"]
        )
        check(abs(delta) * price <= money(spec["max_order_usd"]))
        if delta > 0:
            check(price * delta <= money(spec["max_session_buy_usd"]))
    return phase, execution.Target(
        plan["opens"] + int(phase != "entry"),
        state["plan_sha256"],
        spec["instrument"],
        str(stamp),
        quantity,
        format(reference, "f"),
        str(now),
    )


def _preflight(db, state, offset):
    """Check the last local commitment before creating a pending marker."""
    key = state["plan_sha256"]
    symbol = state["plan"]["spec"]["instrument"]
    check(
        not db.execute(
            "SELECT 1 FROM sqlite_schema WHERE name='minute_binding'"
        ).fetchone(),
        "conflict",
    )
    # A prior reservation, foreign plan or unknown fill needs separate reconciliation.
    previous = db.execute(
        "SELECT plan,instrument,target,status,delta,filled,replay_offset FROM executions ORDER BY replay_offset DESC LIMIT 1"
    ).fetchone()
    if previous:
        check(
            previous[:3] == (key, symbol, state["held"])
            and previous[3] in ("simulated", "Filled", "unchanged")
            and previous[5] == abs(previous[4])
            and previous[6] < offset
        )
    else:
        check(state["held"] == 0)
    check(
        not db.execute(
            "SELECT 1 FROM executions WHERE plan IS NOT ? OR instrument IS NOT ? OR status='pending' LIMIT 1",
            (key, symbol),
        ).fetchone(),
        "conflict",
    )


def _consume(source, db, state, target, market, paper):
    if paper is None:
        execution.simulate(source, db, market, venue="lab")
    else:
        from .paper_gateway import Gateway

        account, _, limits, _ = paper
        with execution.quiet_sdk(), Gateway(account) as gateway:
            cid = limits.contracts[target.symbol]
            execution.paper(
                source,
                db,
                limits,
                gateway,
                market,
                expected_offset=target.offset,
                inspect_idle=True,
                expected_positions={cid: state["held"]},
                standalone=lambda: execution.require_standalone(
                    Path(os.environ["FERTILE_DATA_ROOT"]), "paper"
                ),
            )
    row = db.execute(
        "SELECT status,filled,delta,price,previous,target FROM executions WHERE ref=?",
        (target.key(),),
    ).fetchone()
    check(
        row
        and row[4:] == (state["held"], target.shares)
        and row[1] == abs(row[2])
        and row[0] in ("simulated", "Filled", "unchanged"),
        "conflict",
    )
    return row[0].lower(), row[3]


def _save(root, state):
    store(root, EXECUTION_STATE, state, replace=True)


def _receipt(plan, phase, status):
    return dict(
        date=plan["session"], phase=phase, status=status, at_ns=str(time.time_ns())
    )


def _tick(root, state):
    plan = state["plan"]
    spec = plan["spec"]
    now = time.time_ns()
    check(execution_view(root, state)["enabled"] and state["armed_ns"] <= now)
    if now < plan["opens"]:
        if state["status"] == "armed":
            state["status"] = "waiting"
            _save(root, state)
        return
    paper = None
    if spec["channel"] == "paper":
        paper = _paper_authority(root, state)
        _, path, _, feed = paper
    else:
        check(spec["channel"] == "simulate")
        path = root / ("simulate-" + state["plan_sha256"] + ".sqlite3")
        quote = root / "execution-quote.json"
        _private(quote)
        feed = Snapshot(quote, "lab_sim")
    book = _checked_book(root, state, feed)
    action = _target(state, book)
    if action is None:
        return
    phase, target = action
    with _ledger(path) as db, closing(sqlite3.connect(":memory:")) as source:
        _target_source(source, target)
        book.verify()
        _preflight(db, state, target.offset)
        # A crash at any point after this durable marker blocks automatic replay.
        state.update(
            status="reconcile_required", last_receipt=_receipt(plan, phase, "pending")
        )
        _save(root, state)
        outcome, price = _consume(
            source, db, state, target, _Market(target.symbol, book), paper
        )
    state.update(
        status="executed",
        held=target.shares,
        basis=price,
        finished=target.shares == 0,
        last_receipt=_receipt(plan, phase, outcome),
    )
    store(
        root,
        f"execution-receipts/{target.key()}.json",
        dict(
            plan_sha256=target.plan,
            run_id=spec["run_id"],
            receipt=state["last_receipt"],
        ),
    )
    _save(root, state)


def run_once(root):
    with locked(root), localcontext() as ctx:
        ctx.prec = 96
        state = optional(root / EXECUTION_STATE)
        if state and execution_enabled(state):
            try:
                _tick(root, state)
            except ERRORS:
                # Preserve pending evidence. Never claim a fill from a transport result.
                state = load(root / EXECUTION_STATE)
                if state["status"] != "reconcile_required":
                    state.update(
                        status="reconcile_required" if state["held"] else "blocked",
                        finished=True,
                        last_receipt=_receipt(
                            state["plan"],
                            "close" if state["held"] else "entry",
                            "blocked",
                        ),
                    )
                    _save(root, state)
        return execution_view(root, state)


def approve(root, key, kind):
    """Only this operator action can admit a reproduced declarative candidate."""
    from .account_strategies import (
        _declaration,
        _minute,
        _read_candidate,
        replay_receipt,
    )
    from .execution_checks import require

    require(
        HASH.fullmatch(key) and kind in ("declaration", "minute"), "unknown_strategy"
    )
    receipt = None
    if kind == "declaration":
        from .unified.workspace import Workspace

        _read_candidate(root, key)
        receipt = replay_receipt(root, key)
        require(Workspace(root).replay_candidate(key) == receipt, "approval_required")
    with locked(root):
        if kind == "declaration":
            evidence, chosen = _declaration(root, key)
            require(evidence["receipt"] == digest(receipt), "approval_required")
        else:
            chosen = _minute(key)
            evidence = dict(schema="account-minute.v1", selection=chosen.metadata)
        if optional(root / f"account-approvals/{key}.json") != evidence:
            store(
                root, f"selections/activated/{key}.json", time.time_ns(), replace=True
            )
            store(root, f"account-approvals/{key}.json", evidence, replace=True)
        return chosen.metadata


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    sub = parser.add_subparsers(dest="command", required=True)
    for name in ("plan", "bind"):
        sub.add_parser(name, allow_abbrev=False).add_argument(
            "--input", type=Path, required=True
        )
    for name in ("approve", "revoke", "extend"):
        cmd = sub.add_parser(name, allow_abbrev=False)
        cmd.add_argument("--approved-sha256", required=True)
        if name == "approve":
            cmd.add_argument("--kind", choices=("declaration", "minute"), required=True)
        if name == "extend":
            cmd.add_argument("--input", type=Path, required=True)
    sub.add_parser("run", allow_abbrev=False).add_argument(
        "--follow", action="store_true"
    )
    args = parser.parse_args(argv)
    os.umask(0o077)
    try:
        root = Path(os.environ["FERTILE_LAB_ROOT"])
        if args.command in ("approve", "revoke", "extend"):
            from . import account_strategies as selections

            if args.command == "approve":
                result = approve(root, args.approved_sha256, args.kind)
            elif args.command == "revoke":
                result = selections.revoke(root, args.approved_sha256)
            else:
                result = selections.extend(root, load(args.input), args.approved_sha256)
            sys.stdout.buffer.write(encode(result))
            return 0
        if args.command != "run":
            result = bind(root, load(args.input, 65536), preview=args.command == "plan")
            sys.stdout.buffer.write(encode(result))
            return 0
        while True:
            result = run_once(root)
            if not args.follow:
                sys.stdout.buffer.write(encode(result))
                return 2 if result["status"] in ("blocked", "reconcile_required") else 0
            time.sleep(1)
    except Exception as exc:
        if args.command in ("approve", "revoke", "extend"):
            from .account_strategies import operator_error

            sys.stderr.buffer.write(operator_error(args.command, exc))
            return 2
        if not isinstance(exc, ERRORS):
            raise
        print("strategy_execution_unavailable", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(main())
