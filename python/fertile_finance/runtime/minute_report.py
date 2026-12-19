"""Read-only PaperStrategy triage. Emit counts, approved states and opaque traces."""

from collections import Counter
from contextlib import ExitStack, closing
import json
from pathlib import Path
import re
import sqlite3
import stat

from .diagnostics import CODES
from .execution_checks import BUY_BLOCKS, order_key


class ReportError(ValueError):
    """A fixed error code suitable for operator output."""


def _reader(stack, path):
    if (
        not path.is_absolute()
        or path.resolve() != path
        or not stat.S_ISREG(path.lstat().st_mode)
        or path.lstat().st_nlink != 1
    ):
        raise ReportError("unsafe_report_source")
    db = stack.enter_context(
        closing(sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=2))
    )
    db.execute("PRAGMA trusted_schema=OFF")
    db.execute("PRAGMA query_only=ON")
    db.execute("BEGIN")
    return db


def _count(n, bound):
    if type(n) is not int or not 0 <= n <= bound:
        raise ReportError("invalid_count")
    return n


def _code(s):
    return s if s in CODES else "unknown"


def _votes(rules):
    if (
        not isinstance(rules, list)
        or len(rules) > 12
        or any(x is not None and type(x) is not bool for x in rules)
    ):
        raise ReportError("invalid_vote")
    return "".join("?" if x is None else "+" if x else "-" for x in rules)


def _execution(db, trace, plan, symbol, signal):
    if db is None:
        return {"attempt": "no_ledger", "order": "unknown", "probe": "unobserved"}
    attempt = db.execute(
        """SELECT result FROM minute_attempts WHERE trace=?
           AND result NOT IN ('verified','probe_offline') ORDER BY rowid DESC LIMIT 1""",
        (trace,),
    ).fetchone()
    probe = db.execute(
        """SELECT result FROM minute_attempts WHERE trace=?
           AND result IN ('verified','probe_offline') ORDER BY rowid DESC LIMIT 1""",
        (trace,),
    ).fetchone()
    order = db.execute(
        """SELECT status,filled,delta FROM executions
           WHERE ref=? AND plan=? AND instrument=? AND signal_ns=?""",
        (order_key(plan, symbol, signal), plan, symbol, signal),
    ).fetchone()
    state = "none"
    if order:
        status, filled, delta = order
        if status in BUY_BLOCKS or status in ("not_sent", "pending", "unchanged"):
            state = status
        elif (
            status in ("Filled", "Cancelled", "ApiCancelled")
            and type(filled) is int
            and type(delta) is int
        ):
            state = (
                "full" if filled == abs(delta) else "partial" if filled else "cancelled"
            )
        else:
            state = "unknown"
    return {
        "attempt": _code(attempt[0]) if attempt else "unobserved",
        "order": state,
        "probe": _code(probe[0]) if probe else "unobserved",
    }


def report(root: Path, last: int, trace: str | None):
    if not 1 <= last <= 1000 or (
        trace is not None and not re.fullmatch("[0-9a-f]{32}", trace)
    ):
        raise ReportError("invalid_report_query")
    folder = root / "finance-state/decisions"
    reasons = Counter()
    outcomes = Counter()
    frames = []
    with ExitStack() as stack:
        source = _reader(stack, folder / "decisions.sqlite3")
        ledgers = list(folder.glob("paper-*.sqlite3"))
        if len(ledgers) > 1:
            raise ReportError("ambiguous_ledger")
        ledger = _reader(stack, ledgers[0]) if ledgers else None
        for symbol, token, plan, shares, raw, follow, stamp, end in source.execute(
            """SELECT m.instrument_id,trace,m.plan_sha256,target_shares,evidence,following,at_ns,signal_ns
               FROM minute_decisions m JOIN trial_frames f USING(replay_offset,plan_sha256)
               WHERE (? IS NULL OR trace=?) ORDER BY m.replay_offset DESC LIMIT ?""",
            (trace, trace, last),
        ):
            if not re.fullmatch("[0-9a-f]{32}", token) or len(raw) > 65536:
                raise ReportError("invalid_frame")
            audit = json.loads(raw)
            outcome = _execution(ledger, token, plan, symbol, end)
            outcomes[outcome["order"]] += 1
            gates = [_code(reason) for reason in audit["reasons"]]
            sleeves = [
                {
                    "entry": _votes(row["entry"]),
                    "exit": _votes(row["exit"]),
                    "reason": _code(row["reason"]),
                    "held": _count(row["held"], 390),
                    "cooldown": _count(row["cooldown"], 390),
                }
                for row in audit["sleeves"]
            ]
            reasons.update(set(gates) | {s["reason"] for s in sleeves})
            frames.append(
                {
                    "trace": token,
                    "following": follow == 1,
                    "lag_ms": (int(stamp) - int(end)) // 1_000_000
                    if follow == 1
                    else None,
                    "minute": _count(audit["minute"], 390),
                    "warmed": _count(audit["warmed"], 242),
                    "required": _count(audit["required"], 242),
                    "missing": sum(v is None for v in audit["factors"].values()),
                    "gates": gates,
                    "sleeves": sleeves,
                    "target": "none"
                    if shares is None
                    else "flat"
                    if shares == "0"
                    else "long",
                    **outcome,
                }
            )
    if trace is not None and not frames:
        raise ReportError("trace_missing")
    return {
        "schema": "fertile.finance/minute-triage/v1",
        "count": len(frames),
        "reasons": reasons,
        "orders": outcomes,
        "frames": list(reversed(frames)),
    }
