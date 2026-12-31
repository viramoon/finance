"""Read-only PaperStrategy triage. Emit counts, approved states and opaque traces."""

from collections import Counter
from contextlib import ExitStack, closing
import json
from pathlib import Path
import re
import sqlite3
import stat

from .diagnostics import ACTIVE_CODES
from .execution_checks import ledger_state, order_key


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


def _binding(audit):
    if "binding" not in audit:
        return {}
    binding = audit["binding"]
    match = binding["match"]
    lag = binding["lag_ms"]
    if (
        match not in ("historical", "synthetic", "unmatched")
        or not isinstance(lag, dict)
        or len(lag) > 3
    ):
        raise ReportError("invalid_frame")
    return {
        "match": match,
        "reference_count": len(lag),
        "reference_lag_ms": max((_count(v, 90000) for v in lag.values()), default=0),
    }


def _code(s):
    return s if s in ACTIVE_CODES else "unknown"


def _votes(rules):
    if (
        not isinstance(rules, list)
        or len(rules) > 12
        or any(x is not None and type(x) is not bool for x in rules)
    ):
        raise ReportError("invalid_vote")
    return "".join("?" if x is None else "+" if x else "-" for x in rules)


def _execution(db, has_attempts, trace, plan, symbol, signal):
    if db is None:
        return {"attempt": "no_ledger", "order": "unknown", "probe": "unobserved"}

    def latest(probe):
        if not has_attempts:
            return None
        return db.execute(
            """SELECT result FROM minute_attempts WHERE trace=? AND probe=?
               ORDER BY rowid DESC LIMIT 1""",
            (trace, int(probe)),
        ).fetchone()

    attempt = latest(False)
    probe = latest(True)
    order = db.execute(
        """SELECT target,previous,delta,status,filled FROM executions
           WHERE ref=? AND plan=? AND instrument=? AND signal_ns=?""",
        (order_key(plan, symbol, signal), plan, symbol, signal),
    ).fetchone()
    state = ledger_state(*order) if order else "none"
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
        # A policy refusal or reconciliation can create an execution ledger
        # without starting a follower. Never create or migrate it while reading.
        has_attempts = (
            ledger is not None
            and ledger.execute(
                "SELECT 1 FROM sqlite_schema WHERE type='table' AND name='minute_attempts'"
            ).fetchone()
            is not None
        )
        for symbol, token, plan, shares, raw, follow, stamp, end in source.execute(
            """SELECT m.instrument_id,trace,m.plan_sha256,target_shares,evidence,following,at_ns,signal_ns
               FROM minute_decisions m JOIN trial_frames f USING(replay_offset,plan_sha256)
               WHERE (? IS NULL OR trace=?) ORDER BY m.replay_offset DESC LIMIT ?""",
            (trace, trace, last),
        ):
            if not re.fullmatch("[0-9a-f]{32}", token) or len(raw) > 65536:
                raise ReportError("invalid_frame")
            audit = json.loads(raw)
            outcome = _execution(ledger, has_attempts, token, plan, symbol, end)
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
                    **_binding(audit),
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
