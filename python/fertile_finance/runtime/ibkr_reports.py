"""Execution identities and clocks shared by IB account reads and order sessions."""

from dataclasses import dataclass
from datetime import datetime, timezone
from decimal import Decimal
import re
from zoneinfo import ZoneInfo

from .execution_checks import require


def identity(key):
    # The last numeric component of a TWS execution ID is a revision, not a fill.
    # Short opaque identifiers (including those from other feeds) stay distinct.
    prefix, _, suffix = key.rpartition(".")
    if prefix.count(".") >= 2 and suffix.isascii() and suffix.isdigit():
        return prefix, int(suffix)
    return key, 0


def milliseconds(raw, default=None):
    if re.fullmatch(r"[0-9]{8}-[0-9]{2}:[0-9]{2}:[0-9]{2}", raw):
        raw = raw.replace("-", " ") + " UTC"
    fields = raw.split()
    if len(fields) not in (2, 3):
        raise ValueError("invalid_time")
    name = fields[2] if len(fields) == 3 else default
    if not name or not re.fullmatch(
        r"[0-9]{8} [0-9]{2}:[0-9]{2}:[0-9]{2}", " ".join(fields[:2])
    ):
        raise ValueError("invalid_time")
    zone = ZoneInfo("America/New_York" if name == "US/Eastern" else name)
    naive = datetime.strptime(" ".join(fields[:2]), "%Y%m%d %H:%M:%S")
    dt = naive.replace(tzinfo=zone)
    # Neither side of a DST gap/fold is safe to guess for a broker ledger.
    if dt.utcoffset() != dt.replace(fold=1).utcoffset():
        raise ValueError("invalid_time")
    delta = dt - datetime(1970, 1, 1, tzinfo=timezone.utc)
    return (delta.days * 86400 + delta.seconds) * 1000


@dataclass(frozen=True)
class Execution:
    key: str
    ref: str
    account: str
    client: int
    order: int
    contract: int
    side: str
    perm: int
    quantity: Decimal
    price: Decimal
    stamp: str
    pending: bool
    cumulative: Decimal | None

    @classmethod
    def read(cls, contract, report, unset):
        cumulative = getattr(report, "cumQty", None)
        return cls(
            report.execId,
            report.orderRef,
            report.acctNumber,
            report.clientId,
            report.orderId,
            contract.conId,
            report.side,
            report.permId,
            Decimal(report.shares),
            Decimal(str(report.price)),
            report.time,
            report.pendingPriceRevision,
            None if cumulative == unset else cumulative,
        )


class Reports:
    """Keep the latest version per execution and match fees by the full ID."""

    def __init__(self):
        self.seen = {}
        self.latest = {}

    def add(self, x):
        require(
            isinstance(x.key, str)
            and 0 < len(x.key) < 256
            and self.seen.setdefault(x.key, x) == x
            and len(self.seen) <= 10000,
            "inconsistent_fill",
        )
        stem, revision = identity(x.key)
        previous = self.latest.get(stem)
        if previous is not None:
            version, old = previous
            require(
                (
                    old.ref,
                    old.account,
                    old.client,
                    old.order,
                    old.contract,
                    old.side,
                    old.perm,
                )
                == (x.ref, x.account, x.client, x.order, x.contract, x.side, x.perm)
                and (revision != version or old == x),
                "inconsistent_fill",
            )
            if revision <= version:
                return
        self.latest[stem] = revision, x

    def rows(self, ref):
        return [x for _, x in self.latest.values() if x.ref == ref]

    @staticmethod
    def validate(rows, account, client, cid, action, filled, *, order=None, perm=None):
        require(sum(x.quantity for x in rows) == filled, "inconsistent_fill")
        require(len({(x.order, x.perm) for x in rows}) <= 1, "order_mismatch")
        for x in rows:
            require(
                x.account == account
                and x.client == client
                and x.contract == cid
                and x.side == ("BOT" if action == "BUY" else "SLD")
                and type(x.perm) is int
                and 0 < x.perm < 2**63 - 1
                and (perm is None or x.perm == perm)
                and (order is None or x.order == order)
                and not x.pending
                and x.quantity > 0
                and int(x.quantity) == x.quantity
                and x.price.is_finite()
                and x.price > 0,
                "order_mismatch",
            )
        # Callback arrival order is not guaranteed. An incomplete prefix, overlap
        # or repeated cumulative total cannot establish a full execution.
        if rows and any(x.cumulative is not None for x in rows):
            require(all(x.cumulative is not None for x in rows), "inconsistent_fill")
            total = 0
            # Preserve execution order for proportional child allocation even
            # when several fills have the same second-resolution timestamp.
            rows.sort(key=lambda x: x.cumulative)
            for x in rows:
                total += x.quantity
                require(x.cumulative == total, "inconsistent_fill")
