"""Explicit, single-writer local demands for independent Theta v3 tick quotes."""

from collections.abc import Callable, Iterable, Mapping
import csv
from dataclasses import dataclass
from datetime import date
from decimal import Decimal, localcontext
import http.client
import re
import sqlite3

from ...core.epoch import unix_nanos
from ...core.option_timeline import QuoteSpan
from ...core.research_dataset import OptionQuoteRecord
from ...core.research_plan import (
    check_digest,
    check_int,
    decode,
    digest,
    encode,
    verify,
)
from ..option_terms import OptionTerms
from ..ingest_snapshots import RequestError
from ..backfill import Deferred
from .rows import EMPTY, at, count, fixed, identity
from .store import check_managed_grants
from .terminal import QuoteWindow, Terminal, fields, request

SOURCE = "theta.option.history.quote.v3"
LIMIT = 100_000


@dataclass(frozen=True)
class Access:
    """Trusted controller decision. Subscription name alone grants no rights."""

    license_id: str
    earliest: date
    history_tick: bool = False
    retain_local: bool = False
    derive: bool = False
    cross_device: bool = False

    def allows(self, job: QuoteWindow, cross_device: bool) -> str | None:
        if (
            not self.license_id
            or self.history_tick is not True
            or self.derive is not True
        ):
            return "permission_denied"
        if self.retain_local is not True or job.day < self.earliest:
            return "retention_denied"
        if cross_device and self.cross_device is not True:
            return "cross_device_denied"
        return None


@dataclass(frozen=True)
class Coverage:
    """Extra, independently verified evidence. A 200 or 472 cannot supply it."""

    listed: bool | None = None
    through_ms: int | None = None  # exclusive, continuous from the requested start

    def validate(self, job: QuoteWindow):
        if self.listed is not None and type(self.listed) is not bool:
            raise ValueError("invalid listing evidence")
        if self.through_ms is not None:
            check_int(self.through_ms, low=job.lo, high=job.hi)


@dataclass(frozen=True)
class Read:
    status: str
    key: str
    span: QuoteSpan | None = None
    reused: bool = False
    raw_sha256: str | None = None


def windows(
    contract, day, lo, hi, *, source_version, multiplier, delay_ns, slice_ms=60_000
) -> Iterable[QuoteWindow]:
    """The consumer can yield between slices to the existing paced scheduler."""
    check_int(slice_ms, low=1, high=600_000)
    check_int(lo, low=0, high=86_399_999)
    check_int(hi, low=lo + 1, high=86_400_000)
    for start in range(lo, hi, slice_ms):
        yield QuoteWindow(
            contract,
            day,
            start,
            min(start + slice_ms, hi),
            source_version,
            multiplier,
            delay_ns,
        )


def _quote(job: QuoteWindow, row, acquired: int) -> OptionQuoteRecord:
    c = job.contract
    with localcontext(prec=50):
        if identity(row, c.root, job.day) != (str(c.expiry), c.strike_millis, c.right):
            raise ValueError("unexpected quote contract")
    if not re.fullmatch(
        r"[0-9]{4}-[0-9]{2}-[0-9]{2}[T ][0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,3})?",
        row["timestamp"],
    ):
        raise ValueError("not a Theta millisecond timestamp")
    ms = at(row["timestamp"], job.day)
    if not job.lo <= ms < job.hi:
        raise ValueError("quote outside demand")
    ns = job.stamp(ms)
    if ns > acquired:
        raise ValueError("future quote")

    def code(k):
        return None if row[k] in EMPTY else count(row[k], True, 2**31 - 1)

    def size(k):
        return None if row[k] in EMPTY else Decimal(count(row[k]))

    return OptionQuoteRecord(
        c.contract_id,
        c.root,
        c.underlying,
        str(c.expiry),
        c.strike,
        c.right,
        Decimal(job.multiplier),
        Decimal(fixed(row["bid"], allow_zero=True)),
        Decimal(fixed(row["ask"], allow_zero=True)),
        size("bid_size"),
        size("ask_size"),
        ns,
        ns,
        ns + job.delay_ns,
        acquired,
        quote_kind="nbbo",
        bid_exchange=code("bid_exchange"),
        ask_exchange=code("ask_exchange"),
        bid_condition=code("bid_condition"),
        ask_condition=code("ask_condition"),
        sealed=True,
        correction=False,
        conflict=False,
    )


def _quality(flags: Mapping, partition: dict) -> tuple[str, str | None]:
    data = dict(flags)
    if data.pop("schema", None) != "validity_flags.v1":
        raise ValueError("unexpected quality version")
    receipt = data.pop("receipt_sha256")
    state = data["state"]
    if state == "unevaluated" and receipt is None and data == {"state": state}:
        return state, None
    if (
        data["partition"] != partition
        or digest(encode({"schema": "validity_flags.v1", **data}))
        != check_digest(receipt)
        or (
            state == "valid"
            and (
                data["artifact_sha256"] != partition["raw_sha256"]
                or data["revoked"] is not False
            )
        )
    ):
        raise ValueError("quality receipt does not authorize these bytes")
    if data["revoked"] is not False:
        raise PermissionError
    return state, receipt


class NbboHistory:
    """Caller owns the private checkpoint DB, license rechecks and coverage verifier."""

    def __init__(
        self,
        db: sqlite3.Connection,
        terminal: Terminal,
        authorize: Callable[[QuoteWindow], Access],
        *,
        coverage: Callable[[QuoteWindow], Coverage] = lambda _: Coverage(),
        quality: Callable[[dict], Mapping] | None = None,
    ):
        self.db = db
        self.terminal = terminal
        self.authorize = authorize
        self.coverage = coverage
        self.quality = quality
        db.execute("""CREATE TABLE IF NOT EXISTS nbbo_windows(
            key TEXT PRIMARY KEY, sha TEXT NOT NULL, raw BLOB NOT NULL)""")

    def read(self, job: QuoteWindow, *, cross_device: object = False) -> Read:
        if type(cross_device) is not bool:
            raise ValueError("invalid destination")
        path, params = request(job, job.day)
        key = digest(
            encode(
                [SOURCE, path, job.source_version, params, job.multiplier, job.delay_ns]
            )
        )
        try:
            check_managed_grants()
            grant = self.authorize(job)
            if reason := grant.allows(job, cross_device):
                return Read(reason, key)
            key = digest(encode([key, grant.license_id]))
            cfg = self.terminal.cfg
            if cfg.license != grant.license_id:
                return Read("permission_denied", key)
            lo_day, hi_day = cfg.kind_bounds("strict")
            if (lo_day and job.day < date.fromisoformat(lo_day)) or (
                hi_day and job.day > date.fromisoformat(hi_day)
            ):
                return Read("retention_denied", key)
            start, end = cfg.bounds(job.day, job.contract.root)
            if not start <= job.lo < job.hi <= end:
                return Read("outside_session", key)
            if cfg.contract_catalog is not None:
                terms = OptionTerms(cfg.contract_catalog).window(
                    job.contract.contract_id, job.stamp(job.lo), job.stamp(job.hi)
                )
                if terms.multiplier != job.multiplier or not terms.version:
                    return Read("unknown_multiplier", key)
                key = digest(encode([key, terms.version]))
            elif cfg.multiplier(job.contract.root) != job.multiplier:
                return Read("unknown_multiplier", key)
            coverage = self.coverage(job)
            coverage.validate(job)
            if coverage.listed is False:
                return Read("unlisted", key)
            cached = self.db.execute(
                "SELECT sha,raw FROM nbbo_windows WHERE key=?", (key,)
            ).fetchone()
            if cached:
                raw = verify(cached[1], cached[0])
                saved, acquired, rows = decode(raw)
                if saved != key:
                    return Read("checkpoint_mismatch", key)
            else:
                rows = []
                columns = fields(path)
                with self.terminal.rows(path, params) as (records, acquired):
                    for row in records:
                        if len(rows) >= LIMIT:
                            return Read("split_required", key)
                        rows.append({k: row[k] for k in columns})
                raw = encode([key, acquired, rows])
            unix_nanos(acquired)
            if acquired < job.stamp(job.hi):
                return Read("window_open", key)
            values = tuple(_quote(job, row, acquired) for row in rows)
            # Without a separate continuity attestation the last observed
            # millisecond is the upper bound. Never infer a quiet suffix.
            observed = max((q.quote_ts_ns for q in values), default=None)
            stop = (
                job.stamp(coverage.through_ms)
                if coverage.through_ms is not None
                else observed + 1
                if observed is not None
                else job.stamp(job.lo)
            )
            if stop == job.stamp(job.lo):
                return Read("gap" if values else "empty", key)
            complete = stop == job.stamp(job.hi)
            selected = tuple(q for q in values if q.quote_ts_ns < stop)
            sha = digest(raw)
            partition = dict(
                source=SOURCE,
                symbol=job.contract.root,
                day=str(job.day),
                frequency="tick",
                raw_sha256=sha,
                contract=job.contract.contract_id,
            )
            state, receipt = ("unevaluated", None)
            if self.quality is not None:
                state, receipt = _quality(self.quality(dict(partition)), partition)
            span = QuoteSpan(
                job.stamp(job.lo), stop, str(job.day), selected, sha, state, receipt
            )
            check_managed_grants()
            if self.authorize(job) != grant:
                return Read("revoked", key)
            if self.coverage(job) != coverage:
                return Read("coverage_changed", key)
            if complete and not cached:
                with self.db:
                    self.db.execute(
                        "INSERT INTO nbbo_windows VALUES(?,?,?)", (key, sha, raw)
                    )
                    check_managed_grants()
                    if self.authorize(job) != grant:
                        raise PermissionError
            status = "gap" if not complete else "ready" if selected else "no_updates"
            return Read(status, key, span, bool(cached), sha)
        except Deferred:
            return Read("waiting", key)
        except RequestError as exc:
            return Read(
                {
                    429: "rate_limited",
                    471: "permission_denied",
                    472: "no_data",
                    474: "disconnected",
                    570: "split_required",
                }.get(exc.status, "request_failed"),
                key,
            )
        except PermissionError:
            return Read("revoked", key)
        except InterruptedError:
            return Read("interrupted", key)
        except (OSError, http.client.HTTPException):
            return Read("disconnected", key)
        except (KeyError, ValueError, TypeError, csv.Error, ArithmeticError):
            return Read("invalid_evidence", key)
