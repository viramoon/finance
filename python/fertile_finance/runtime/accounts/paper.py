"""Read-only linkage between private execution receipts and the isolated Paper writer."""

from collections import defaultdict
from contextlib import closing
from dataclasses import replace
from hashlib import sha256
import os
import re
import sqlite3
import stat

from ..execution_checks import BUY_BLOCKS, order_key
from ...domain.accounting import ZERO, dec, ensure, fmt, label, maybe, token


def _read(path):
    meta = path.lstat()
    ensure(
        path.resolve() == path
        and stat.S_ISREG(meta.st_mode)
        and meta.st_nlink == 1
        and meta.st_uid == os.getuid(),
        "unsafe_file",
    )
    db = sqlite3.connect(path.as_uri() + "?mode=ro", uri=True, timeout=1)
    db.execute("PRAGMA query_only=ON")
    db.execute("PRAGMA trusted_schema=OFF")
    db.row_factory = sqlite3.Row
    return db


def load(root, account, *, mode="paper"):
    ensure(mode in ("paper", "live"), "invalid_execution_mode")
    folder = root / "finance-state/decisions"
    name = sha256(account.encode()).hexdigest()[:24]
    ledger = folder / f"{mode}-{name}.sqlite3"
    result = {}
    with (
        closing(_read(ledger)) as db,
        closing(_read(folder / "decisions.sqlite3")) as source,
    ):
        for row in db.execute(
            "SELECT * FROM executions WHERE delta!=0 ORDER BY CAST(created_ns AS INTEGER),ref"
        ):
            plan = row["plan"]
            ref = row["ref"]
            ensure(
                re.fullmatch("[a-f0-9]{64}", plan)
                and re.fullmatch("ft-[a-f0-9]{28}", ref)
            )
            expected = order_key(plan, row["instrument"], row["signal_ns"])
            ensure(ref == expected and row["target"] - row["previous"] == row["delta"])
            target = source.execute(
                """SELECT shares,reference FROM execution_targets
                WHERE replay_offset=? AND plan_sha256=? AND instrument_id=? AND signal_ns=?""",
                (row["replay_offset"], plan, row["instrument"], row["signal_ns"]),
            ).fetchone()
            if target is None:
                # A rebuilt replay may encode the same signal at a different
                # offset. Accept a unique match only, never a nearby minute.
                matches = source.execute(
                    """SELECT shares,reference FROM execution_targets
                    WHERE plan_sha256=? AND instrument_id=? AND signal_ns=? LIMIT 2""",
                    (plan, row["instrument"], row["signal_ns"]),
                ).fetchall()
                if len(matches) == 1:
                    target = matches[0]
            ensure(
                target is not None and dec(target["shares"]) == row["target"],
                "decision_mismatch",
            )
            result[token("order", ref)] = {
                **dict(row),
                "reference": maybe(target["reference"]),
            }
    return result


def reconcile(fills, orders, positions, warnings, *, prefix="paper"):
    ensure(prefix in ("paper", "live"), "invalid_execution_mode")
    linked = defaultdict(list)
    matched = {}
    for fill in fills:
        if not fill.opening and fill.order and fill.order in orders:
            linked[fill.order].append(fill)
    expected = {}
    rows = []
    good = 0
    for key, order in orders.items():
        records = linked[key]
        signed = sum((f.quantity for f in records), ZERO)
        qty = sum((abs(f.quantity) for f in records), ZERO)
        total = sum((f.price * abs(f.quantity) for f in records), ZERO)
        fees = sum((f.cost for f in records if f.cost is not None), ZERO)
        delta = order["delta"]
        cid = order["con_id"]
        limit = maybe(order["price"])
        ensure(type(cid) is int and cid > 0 and limit is not None)
        status = order["status"]
        ensure(
            status in ("pending", "not_sent", "Filled", "Cancelled", "ApiCancelled")
            or status in BUY_BLOCKS
            and delta > 0
        )
        complete = status != "pending" and order["filled"] is not None
        valid = (
            complete
            and qty == order["filled"]
            and abs(signed) == qty <= abs(delta)
            and (qty == 0 or signed * delta > 0)
            and (status != "Filled" or qty == abs(delta))
            and (status != "not_sent" and status not in BUY_BLOCKS or not qty)
            and all(
                f.instrument.symbol.endswith(f":{cid}")
                and f.instrument.currency == "USD"
                and (
                    f.instrument.stock_symbol is not None
                    or f.instrument.asset in ("stock", "etf")
                )
                and f.instrument.multiplier == 1
                and f.instrument.bucket == "net"
                and f.at // 1000 >= int(order["created_ns"]) // 1_000_000_000
                and (f.price - limit) * delta <= 0
                for f in records
            )
        )
        if valid:
            matched[key] = order
        if not complete:
            warnings.add(f"{prefix}_pending")
            verdict = "pending"
        elif not valid:
            warnings.add(f"{prefix}_fill_mismatch")
            verdict = "mismatch"
        elif any(f.cost is None for f in records):
            warnings.add(f"{prefix}_fee_missing")
            verdict = "fee_missing"
        else:
            good += 1
            verdict = "confirmed"
        if complete:
            expected[cid] = order["previous"] + order["filled"] * (
                1 if delta > 0 else -1
            )
        ref = order["reference"]
        avg = total / qty if qty and valid else None
        rows.append(
            dict(
                kind="order",
                event_id=key,
                at_ms=int(order["created_ns"]) // 1_000_000,
                symbol=label(order["instrument"]),
                currency="USD",
                asset="stock",
                bucket="net",
                action="buy" if delta > 0 else "sell",
                strategy="plan-" + order["plan"][:12],
                order_key=key,
                trace=token("decision", order["plan"], order["signal_ns"]),
                quantity=fmt(delta),
                filled=fmt(qty),
                price=fmt(avg),
                reference=fmt(ref),
                limit_price=fmt(limit),
                status=status,
                check=verdict,
                fee=None
                if not valid or any(f.cost is None for f in records)
                else fmt(fees)
                if qty
                else None,
                fee_currency="USD",
                slippage=fmt((total - qty * ref) * (1 if signed > 0 else -1))
                if valid and qty and ref is not None
                else None,
            )
        )
    amended = []
    for fill in fills:
        if not fill.opening and fill.order in matched:
            row = matched[fill.order]
            fill = replace(
                fill, strategy="plan-" + row["plan"][:12], reference=row["reference"]
            )
        amended.append(fill)
    held = {int(p.instrument.symbol.rsplit(":", 1)[1]): p.quantity for p in positions}
    different = sum(v != held.get(cid, ZERO) for cid, v in expected.items())
    if different:
        warnings.add(f"{prefix}_holdings")
    if not orders:
        warnings.add(f"{prefix}_no_orders")
    return (
        amended,
        rows,
        dict(orders=len(orders), confirmed=good, position_differences=different),
    )
