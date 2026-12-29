"""Dedicated Live process. No implicit mode switch or unattended re-arming."""

import argparse
from contextlib import closing
from decimal import localcontext
import fcntl
import hashlib
import json
import os
from pathlib import Path
import re
import select
import sqlite3
import stat
import sys
import time

from . import execution, paper_gateway, pretrade_quotes
from .execution_checks import Halt, require
from .replay_wait import file_waiter


def review_contract(book, event, catalog):
    """Dry decision and observed facts only. No order method or Live capability is returned."""
    from .contract_account import step
    from ..core.contract_spec import canonical

    next_book, record = step(book, event, catalog)
    return next_book, json.loads(canonical(record))


def _settings(account):
    require(
        os.environ.get("FERTILE_MARKET_SOURCE") == "ib"
        and os.environ.get("IB_ACCOUNT_MODE") == "live"
        and re.fullmatch(r"U[0-9]+", account)
        and os.environ.get("IB_ALLOWED_ACCOUNT") == account,
        "live_account_required",
    )
    require(
        os.environ.get("IB_LIVE_GATEWAY_ADDRESS") == "127.0.0.1:4004"
        and os.environ.get("IB_GATEWAY_ADDRESS", "127.0.0.1:4001") == "127.0.0.1:4001"
        and "IB_PAPER_GATEWAY_ADDRESS" not in os.environ,
        "live_endpoint_required",
    )


class _Reader(paper_gateway._Session):
    def _connection(self, account, quotes):
        _settings(account)
        require(quotes, "read_only_required")
        return 4001, 96


class LiveQuotes(paper_gateway.IBQuotes):
    session_type = _Reader


class LiveGateway(paper_gateway.Gateway):
    def __init__(self, account, guard):
        self.guard = guard
        super().__init__(account)

    def _connection(self, account, quotes):
        _settings(account)
        require(not quotes, "live_endpoint_required")
        return 4004, 95

    def _check_submission(self, cid, previous, limit):
        # Runs before reservation and again under the callback lock after fsync.
        self.guard()
        super()._check_submission(cid, previous, limit)

    def _before_send(self):
        # A revocation may have arrived during the last quote/session checks.
        self.guard()
        super()._before_send()


class Live:
    quotes = LiveQuotes

    def __init__(self, policy):
        account = os.environ.get("IB_ALLOWED_ACCOUNT", "")
        _settings(account)
        limits, self.digest = execution._read_policy(policy, strict=True)
        require(
            len(limits.contracts) == 1
            and limits.max_session_buys is not None
            and limits.max_session_buy_usd is not None
            and limits.max_signal_age_seconds <= 180,
            "minute_policy_required",
        )
        name = "live-" + hashlib.sha256(account.encode()).hexdigest()[:24]
        self.identity = (account, name, limits)
        self.control = None
        self.armed_ns = self.expires_ns = self.deadline_ns = 0

    def gateway(self, account):
        require(account == self.identity[0], "account_mismatch")
        return LiveGateway(account, self.guard)

    @staticmethod
    def endpoint():
        return 4004

    @staticmethod
    def clients():
        return 95, 96

    def authorize(self, fd):
        """One short-lived approval delivered over the supervisor's private pipe."""
        require(
            self.control is None and stat.S_ISFIFO(os.fstat(fd).st_mode),
            "live_approval_required",
        )
        require(select.select([fd], [], [], 5)[0], "live_approval_required")
        raw = os.read(fd, 1025)
        require(0 < len(raw) <= 1024 and raw.endswith(b"\n"), "live_approval_required")
        try:
            record = json.loads(raw, object_pairs_hook=execution._unique_object)
        except (ValueError, RecursionError):
            raise Halt("live_approval_required") from None
        account, _, limits = self.identity
        now = time.time_ns()
        issued = record.get("issued_ns") if isinstance(record, dict) else None
        if type(issued) is not int:
            raise Halt("live_approval_required")
        require(
            0 <= now - issued <= 30 * 10**9
            and record
            == {
                "action": "authorize_live_orders",
                "account": account,
                "plan_sha256": limits.plan_sha256,
                "policy_sha256": self.digest,
                "issued_ns": issued,
            },
            "live_approval_required",
        )
        self.control = fd
        self.armed_ns = now
        self.expires_ns = issued + 8 * 3600 * 10**9
        self.deadline_ns = time.monotonic_ns() + self.expires_ns - now
        self.guard()

    def guard(self):
        require(
            self.control is not None
            and self.armed_ns <= time.time_ns() < self.expires_ns
            and time.monotonic_ns() < self.deadline_ns
            and not select.select([self.control], [], [], 0)[0],
            "live_approval_required",
        )

    def check_frame(self, source, offset):
        self.guard()
        row = source.execute(
            "SELECT event_ns FROM trial_frames WHERE replay_offset=? AND plan_sha256=? "
            "AND input_kind='ib_strategy' AND following=1",
            (offset, self.identity[2].plan_sha256),
        ).fetchone()
        require(row is not None and int(row[0]) > self.armed_ns, "preapproval_signal")


def follow(root, policy, plan, live, market, *, wait_for_input=None):
    account, name, limits = live.identity
    directory = root / "finance-state/decisions"
    source_path = directory / "decisions.sqlite3"
    path = directory / (name + ".sqlite3")
    require(
        directory.resolve() == directory and not source_path.is_symlink(), "unsafe_path"
    )
    live.guard()
    with (
        closing(sqlite3.connect(source_path.as_uri() + "?mode=ro", uri=True)) as source,
        os.fdopen(
            os.open(
                path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW | os.O_NONBLOCK, 0o600
            ),
            "rb+",
        ) as lock,
        localcontext() as ctx,
    ):
        info = os.fstat(lock.fileno())
        require(
            stat.S_ISREG(info.st_mode)
            and stat.S_IMODE(info.st_mode) == 0o600
            and info.st_uid == os.getuid()
            and info.st_nlink == 1,
            "unsafe_path",
        )
        fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        ctx.prec = 80
        with closing(sqlite3.connect(path)) as db:
            execution.initialize(db)
            # Probe the order channel and book under exclusive ledger ownership.
            # Unconfirmed orders require a separate reconciliation action.
            execution._active_decision(source, limits.plan_sha256)
            execution.preflight(
                root,
                policy,
                next(iter(limits.contracts)),
                market,
                minute_plan=plan,
                live=live,
            )
            approved = execution._approved_minute(root, limits, source)
            execution._active_decision(source, limits.plan_sha256)
            live.guard()
            execution._follow_paper(
                source,
                db,
                account,
                limits,
                True,
                market,
                False,
                300,
                True,
                approved,
                live=live,
                wait_for_input=wait_for_input,
                standalone=lambda: execution.require_standalone(root, "live"),
            )


def main():
    cli = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    cli.add_argument("--policy", required=True, type=Path)
    cli.add_argument("--minute-plan", type=Path)
    cli.add_argument(
        "--quote-source", choices=("equs-mini", "ibkr-frozen"), default="equs-mini"
    )
    cli.add_argument(
        "--quote-file", type=Path, help="private EQUS.MINI non-display grant"
    )
    group = cli.add_mutually_exclusive_group(required=True)
    group.add_argument("--check", action="store_true")
    group.add_argument("--probe", action="store_true")
    group.add_argument("--reconcile-only", action="store_true")
    group.add_argument("--follow", action="store_true")
    args = cli.parse_args()
    try:
        os.umask(0o077)
        root = Path(os.environ.get("FERTILE_DATA_ROOT", ""))
        require(
            root.is_absolute() and root.is_dir() and root.resolve() == root,
            "invalid_data_root",
        )
        live = Live(args.policy)
        if args.reconcile_only:
            result = execution.reconcile_only(root, args.policy, live=live)
        else:
            require(args.minute_plan is not None, "live_minute_required")
            if args.follow:
                live.authorize(sys.stdin.fileno())
                market = pretrade_quotes.select(args.quote_source, args.quote_file)
                with file_waiter(
                    root / "finance-state/decisions/decisions.sqlite3"
                ) as wait:
                    follow(
                        root,
                        args.policy,
                        args.minute_plan,
                        live,
                        market,
                        wait_for_input=wait,
                    )
                return 0
            symbol = next(iter(live.identity[2].contracts)) if args.probe else None
            result = execution.preflight(
                root,
                args.policy,
                symbol,
                minute_plan=args.minute_plan,
                live=live,
                quote_selection=(args.quote_source, args.quote_file),
            )
        print(json.dumps(result), flush=True)
        return 0
    except Halt as exc:
        print(str(exc), file=sys.stderr)
    except Exception:
        print("live_execution_unavailable", file=sys.stderr)
    return 1


if __name__ == "__main__":
    raise SystemExit(main())
