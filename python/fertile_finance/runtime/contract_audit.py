"""Normalize native, immutable execution statements. No order or quote transport."""

from __future__ import annotations

from contextlib import closing
from dataclasses import asdict, dataclass
from decimal import Decimal, localcontext
from fractions import Fraction
from pathlib import Path
import json
import sqlite3

from ..core.contract_spec import MONEY, Unverified, amount, require, canonical
from ..data_layer.contract_catalog import ContractCatalog
from ..domain.accounting import Fill, Instrument, Position, match_book, token
from ..domain.capital import Fx, Margin
from ..domain.contract_ledger import ClearingBook, Event
from .contract_account import AccountJournal, decode_event


@dataclass(frozen=True, kw_only=True)
class NativeExecution:
    """Explicit units, account currency commission, signed contracts, exchange currency value."""

    id: str
    session: str
    now: int
    order_id: str
    source_id: str
    contract_id: str
    version: str
    quantity: int
    value: Decimal
    units: str
    currency: str
    fee: Decimal
    fee_currency: str
    fx: Fx
    evidence: str
    margin: Margin | None = None

    def event(self, catalog: ContractCatalog, account_currency: str):
        spec = catalog.unique(self.now, contract_id=self.contract_id)
        require(
            self.source_id == spec.source_id
            and self.version == spec.version
            and self.currency == spec.currency
            and self.fee_currency == account_currency
            and self.evidence,
            "execution_identity",
        )
        require(
            type(self.quantity) is int and 0 < abs(self.quantity) < 2**63,
            "fill_quantity",
        )
        amount(self.fee)
        require(
            self.units in {"exchange_quote", "unit_cost", "total_cost"},
            "execution_unit",
        )
        with localcontext(MONEY):
            divisor = Decimal(1)
            if self.units != "exchange_quote":
                divisor = spec.point() * spec.scale
                if self.units == "total_cost":
                    divisor *= abs(self.quantity)
            value = amount(self.value)
            px = value / divisor
            require(
                Fraction(px) * Fraction(divisor) == Fraction(value), "inexact_quote"
            )
            spec.normalize(px, self.now)
        self.fx.checked(spec, account_currency, self.now)
        return Event(
            id=self.id,
            session=self.session,
            now=self.now,
            kind="fill",
            order_id=self.order_id,
            contract_id=spec.contract_id,
            version=spec.version,
            quantity=self.quantity,
            price=px,
            fx=self.fx,
            fee=self.fee,
            evidence=self.evidence,
            margin=self.margin,
        )


class ReadOnlyContracts:
    """Persist original evidence before accounting. Preserve unmatched statements for investigation."""

    def __init__(self, path: Path, catalog: ContractCatalog, initial: ClearingBook):
        self.journal = AccountJournal(path, catalog, initial)
        with closing(sqlite3.connect(path)) as db, db:
            db.execute(
                "CREATE TABLE IF NOT EXISTS native_executions(id TEXT PRIMARY KEY, raw BLOB, reason TEXT)"
            )

    def post(self, item: Event | NativeExecution):
        if isinstance(item, Event):
            require(item.kind != "fill", "native_execution_required")
            return self.journal.post(item)
        raw = canonical(asdict(item))
        with closing(sqlite3.connect(self.journal.path)) as db, db:
            db.execute(
                "INSERT OR IGNORE INTO native_executions VALUES(?,?,'pending')",
                (item.id, raw),
            )
            saved, reason = db.execute(
                "SELECT raw,reason FROM native_executions WHERE id=?", (item.id,)
            ).fetchone()
            require(raw == saved, "conflicting_event")
            existing = db.execute(
                "SELECT request,receipt FROM contract_events WHERE event_id=?",
                (item.id,),
            ).fetchone()
            if existing:
                require(decode_event(existing[0]).kind == "fill", "conflicting_event")
                receipt = json.loads(existing[1])
                if reason == "pending":
                    db.execute(
                        "UPDATE native_executions SET reason=? WHERE id=?",
                        (receipt["details"].get("reason", ""), item.id),
                    )
                return receipt
        try:
            event = item.event(self.journal.catalog, self.journal.book.currency)
        except Unverified as exc:
            # Bind a failed native validation to a permanently non-routable event.
            event = Event(
                id=item.id,
                session=item.session,
                now=item.now,
                kind="fill",
                order_id=item.order_id,
                contract_id=item.contract_id,
                version=item.version,
                evidence=item.evidence,
                invalid=str(exc),
            )
        receipt = self.journal.post(event)
        with closing(sqlite3.connect(self.journal.path)) as db, db:
            db.execute(
                "UPDATE native_executions SET reason=? WHERE id=?",
                (receipt["details"].get("reason", ""), item.id),
            )
        return receipt

    def pairs(self):
        """Cross-check flat or open lots per sleeve through the read-side FIFO, in local currency."""
        result = {}
        by_sleeve = {}
        sleeves = {}
        catalog = self.journal.catalog
        with closing(sqlite3.connect(self.journal.path)) as db:
            require(
                not db.execute(
                    "SELECT 1 FROM native_executions WHERE reason!=''"
                ).fetchone(),
                "unreconciled_fill",
            )
            for seq, raw, receipt in db.execute(
                "SELECT seq,request,receipt FROM contract_events ORDER BY seq"
            ):
                row = json.loads(receipt)
                if row["status"] != "applied":
                    continue
                event = decode_event(raw)
                if event.order:
                    sleeves[event.order.id] = event.order.sleeve
                if event.kind != "fill":
                    continue
                spec = catalog.version(event.version)
                require(
                    spec.currency == self.journal.book.currency,
                    "uncomparable_fee_currency",
                )
                sid = sleeves[event.order_id]
                instrument = Instrument(
                    spec.contract_id, spec.asset, spec.currency, spec.point()
                )
                by_sleeve.setdefault(sid, []).append(
                    Fill(
                        token(event.id),
                        event.now // 1_000_000,
                        instrument,
                        Decimal(event.quantity),
                        spec.normalize(amount(event.price), event.now),
                        event.fee,
                        spec.currency,
                        strategy=sid,
                        order=token(event.order_id),
                        sequence=seq,
                    )
                )
        for sid, fills in by_sleeve.items():
            positions = [
                Position(
                    Instrument(cid, p.spec.asset, p.spec.currency, p.spec.point()),
                    Decimal(p.units),
                    None,
                    None,
                    None,
                    None,
                )
                for (s, cid), p in self.journal.book.positions.items()
                if s == sid and p.units
            ]
            with localcontext(MONEY):
                result[sid] = match_book(fills, [], positions, {}, {})
        return result
