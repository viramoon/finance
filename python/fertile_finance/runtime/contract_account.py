"""Durable, offline account transitions for backtest, adapter replay and fill audit.

No transport is exposed by this module. Live decisions are dry computations only.
"""

from __future__ import annotations

from contextlib import closing
from copy import deepcopy
from dataclasses import asdict, fields, replace
from decimal import Decimal
import json
from pathlib import Path
from typing import Any
from collections.abc import Iterator
import sqlite3

from ..core.contract_spec import Unverified, canonical, fingerprint, require
from ..data_layer.contract_catalog import ContractCatalog
from ..domain.capital import Fee, Fx, Quote, Margin
from ..domain.contract_ledger import ClearingBook, Event, Order


def _exact(cls, raw):
    if raw is None:
        return None
    values = dict(raw)
    for f in fields(cls):
        if "Decimal" in str(f.type) and values.get(f.name) is not None:
            require(isinstance(values[f.name], str), "inexact_value")
            values[f.name] = Decimal(values[f.name])
    return cls(**values)


def decode_event(raw: bytes) -> Event:
    values = json.loads(raw)
    values["fx"] = _exact(Fx, values["fx"])
    values["margin"] = _exact(Margin, values["margin"])
    if o := values["order"]:
        o["quote"] = _exact(Quote, o["quote"])
        o["fx"] = _exact(Fx, o["fx"])
        o["fee"] = _exact(Fee, o["fee"])
        values["order"] = _exact(Order, o)
    event = _exact(Event, values)
    if not isinstance(event, Event):
        raise Unverified("invalid_event")
    return event


def step(
    book: ClearingBook, event: Event, catalog: ContractCatalog, *, version=None
) -> tuple[ClearingBook, dict[str, Any]]:
    """Use the committed version for replay. A subsequent correction is a new run."""
    candidate = deepcopy(book)
    spec = None
    try:
        require(not event.invalid, event.invalid)
        if event.kind in ("reserve", "fill", "settlement", "mark"):
            ref = event.order if event.kind == "reserve" else event
            if ref is None:
                raise Unverified("missing_order")
            if version is None:
                spec = catalog.unique(event.now, contract_id=ref.contract_id)
            else:
                require(version != "", "missing_spec")
                spec = catalog.version(version)
                require(spec.visible(event.now), "stale_spec")
            require(
                spec.version == ref.version and spec.contract_id == ref.contract_id,
                "spec_conflict",
            )
        result = candidate.apply(event, spec)
    except Unverified as exc:
        candidate = deepcopy(book)
        status = "blocked"
        if event.kind in {"fill", "assignment", "exercise", "delivery"}:
            candidate.quarantine[event.id] = str(exc)
            status = "quarantined"
        result = dict(
            event_id=event.id,
            kind=event.kind,
            status=status,
            details=dict(reason=str(exc)),
            before=book.portfolio,
            after=candidate.snapshot(),
        )
    result["version"] = spec.version if spec else ""
    result["input"] = fingerprint(asdict(event))
    return candidate, result


class AccountJournal:
    """One database per isolated account and calculation. Idempotency survives restart."""

    def __init__(self, path: Path, catalog: ContractCatalog, initial: ClearingBook):
        self.catalog = catalog
        self.path = path
        require(not path.is_symlink(), "invalid_journal")
        if not path.exists():
            path.touch(mode=0o600, exist_ok=True)
        require(
            path.absolute() == path.resolve()
            and path.is_file()
            and path.stat().st_nlink == 1
            and not path.stat().st_mode & 0o077,
            "invalid_journal",
        )
        self.book = deepcopy(initial)
        self.seq = 0
        identity = fingerprint(
            [
                initial.snapshot(),
                asdict(initial.parent),
                {k: asdict(v) for k, v in initial.children.items()},
                initial.strict,
            ]
        )
        with closing(self._db()) as db, db:
            db.executescript("""
               CREATE TABLE IF NOT EXISTS contract_account(id INTEGER PRIMARY KEY CHECK(id=1),identity TEXT);
               CREATE TABLE IF NOT EXISTS contract_events(
                 seq INTEGER PRIMARY KEY, event_id TEXT UNIQUE, request BLOB NOT NULL, receipt BLOB NOT NULL,
                 order_id TEXT UNIQUE);
            """)
            db.execute(
                "INSERT OR IGNORE INTO contract_account VALUES(1,?)", (identity,)
            )
            require(
                db.execute("SELECT identity FROM contract_account").fetchone()
                == (identity,),
                "account_changed",
            )
            self._sync(db)

    def _db(self):
        return sqlite3.connect(self.path, isolation_level="IMMEDIATE", timeout=10)

    def _sync(self, db):
        for seq, raw, receipt in db.execute(
            "SELECT seq,request,receipt FROM contract_events WHERE seq>? ORDER BY seq",
            (self.seq,),
        ):
            original = json.loads(receipt)
            event = decode_event(raw)
            require(
                seq == self.seq + 1
                and original["event_id"] == event.id
                and original["kind"] == event.kind,
                "invalid_receipt",
            )
            if original["status"] == "blocked":
                require(
                    original["before"] == self.book.portfolio
                    and original["input"] == fingerprint(asdict(event))
                    and canonical(self.book.snapshot()) == canonical(original["after"])
                    and set(original["details"]) == {"reason"},
                    "invalid_receipt",
                )
            elif original["status"] == "quarantined":
                require(
                    original["before"] == self.book.portfolio
                    and original["input"] == fingerprint(asdict(event)),
                    "invalid_receipt",
                )
                require(
                    event.kind in {"fill", "assignment", "exercise", "delivery"}
                    and set(original["details"]) == {"reason"},
                    "invalid_receipt",
                )
                self.book.quarantine[event.id] = original["details"]["reason"]
                require(
                    canonical(self.book.snapshot()) == canonical(original["after"]),
                    "invalid_receipt",
                )
            else:
                after, computed = step(
                    self.book, event, self.catalog, version=original["version"]
                )
                require(canonical(computed) == receipt, "replay_difference")
                self.book = after
            self.seq = seq

    def post(self, event: Event):
        raw = canonical(asdict(event))
        require(raw == canonical(asdict(decode_event(raw))), "noncanonical_input")
        with closing(self._db()) as db:
            db.execute("BEGIN IMMEDIATE")
            self._sync(db)
            row = db.execute(
                "SELECT request,receipt FROM contract_events WHERE event_id=?",
                (event.id,),
            ).fetchone()
            if row:
                require(row[0] == raw, "conflicting_event")
                return json.loads(row[1])
            next_book, result = step(self.book, event, self.catalog)
            receipt = canonical(result)
            order_id = (
                event.order.id
                if event.kind == "reserve"
                and event.order
                and result["status"] == "applied"
                else None
            )
            try:
                seq = db.execute(
                    "INSERT INTO contract_events(event_id,request,receipt,order_id) VALUES(?,?,?,?)",
                    (event.id, raw, receipt, order_id),
                ).lastrowid
            except sqlite3.IntegrityError as exc:
                raise Unverified("duplicate_order") from exc
            db.commit()
            self.seq = int(seq or 0)
            self.book = next_book
            return json.loads(receipt)

    def audit(self):
        with closing(self._db()) as db:
            return [
                json.loads(row[0])
                for row in db.execute(
                    "SELECT receipt FROM contract_events ORDER BY seq"
                )
            ]


def replay(initial: ClearingBook, catalog: ContractCatalog, events):
    book = deepcopy(initial)
    receipts = {}
    for event in events:
        if event.id in receipts:
            require(
                receipts[event.id]["input"] == fingerprint(asdict(event)),
                "conflicting_event",
            )
            continue
        book, out = step(book, event, catalog)
        receipts[event.id] = json.loads(canonical(out))
    return list(receipts.values())


def admit_candidates(
    book: ClearingBook, catalog: ContractCatalog, event: Event, quantities, evidence
):
    """Evaluate every proposed legal size, largest first. Never interpolate margin."""
    order = event.order
    if order is None or event.kind != "reserve":
        raise Unverified("missing_order")
    reasons = {}
    for quantity in sorted(set(quantities), key=abs, reverse=True):
        require(
            type(quantity) is int
            and 0 < abs(quantity) <= abs(order.target)
            and quantity * order.target > 0,
            "quantity_range",
        )
        probe = replace(event, order=replace(order, target=quantity), margin=None)
        proposed = replace(probe, margin=evidence(book.portfolio, probe))
        _, result = step(book, proposed, catalog)
        if result["status"] == "applied":
            return proposed, reasons
        reasons[quantity] = result["details"]["reason"]
    return None, reasons


def compare(paths: dict[str, list[dict]]) -> Iterator[dict[str, Any]]:
    """Field-level evidence. Distinct fills or assumptions do not prove parity."""
    all_events = list(
        dict.fromkeys(event["event_id"] for rows in paths.values() for event in rows)
    )
    tables = {path: {r["event_id"]: r for r in rows} for path, rows in paths.items()}
    for k, rows in paths.items():
        require(len(tables[k]) == len(rows), "duplicate_receipt")
    for event_id in all_events:
        values = {k: v.get(event_id) for k, v in tables.items()}
        for section in ("decision", "details", "after"):
            fields = {
                k: _flatten(
                    (
                        {
                            key: v[key]
                            for key in ("kind", "version", "status", "input", "before")
                        }
                        if section == "decision"
                        else v[section]
                    )
                )
                if v
                else {}
                for k, v in values.items()
            }
            keys = sorted({k for row in fields.values() for k in row})
            for field in keys:
                actual = {k: row.get(field) for k, row in fields.items()}
                if len(values) < 2 or not all(values.values()):
                    status = "未验证"
                elif any(
                    v and v["details"].get("reason", "").startswith("unsupported_")
                    for v in values.values()
                ):
                    status = "未实现"
                elif any(
                    v
                    and (
                        field not in fields[k]
                        or not v["after"]["comparable"]
                        or v["status"] != "applied"
                    )
                    for k, v in values.items()
                ):
                    status = "证据不足"
                elif (
                    len({(v["input"], v["before"]) for v in values.values() if v}) != 1
                ):
                    status = "输入不同"
                else:
                    status = (
                        "通过"
                        if len({canonical(v) for v in actual.values()}) == 1
                        else "差异"
                    )
                yield dict(
                    event=event_id,
                    field=f"{section}.{field}",
                    status=status,
                    values=actual,
                )


def _flatten(row: dict):
    result = {}

    def visit(name, value):
        if isinstance(value, dict) and value:
            for k, v in value.items():
                visit(f"{name}.{k or 'account'}" if name else k, v)
        elif isinstance(value, list) and value:
            for i, v in enumerate(value):
                visit(f"{name}[{i}]", v)
        else:
            result[name] = value

    visit("", row)
    return result
