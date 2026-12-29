"""Task-private, development-only NBBO reuse. Never write a second archive."""

from bisect import bisect_right
from collections import defaultdict
from collections.abc import Callable, Mapping
from dataclasses import asdict, astuple, dataclass, replace
from datetime import datetime
from decimal import Decimal
from hashlib import sha256
import os
import resource
import sys
import time
from threading import get_ident
from types import MappingProxyType
from uuid import uuid4
from zoneinfo import ZoneInfo

from ..core.epoch import unix_nanos
from ..core.object_ref import ObjectRef, check_prefixed_sha256
from ..core.option_contract import OptionContract
from ..core.option_timeline import QuoteSpan, QuoteTimeline, _fingerprint
from ..core.research_dataset import (
    HoldoutContaminationError,
    OptionQuoteRecord,
    build_options_quotes_schema,
    visible_ts_ns,
)
from ..core.research_plan import check_digest, check_int, decode, digest, encode
from .research_drive_snapshot import (
    PublishedSnapshotManifest,
    RemoteSnapshotIntegrityError,
    ResearchSnapshotTransport,
    _enforce_license_gate,
    _read_verified_partition,
    _resolve_pinned_manifest,
    option_quote_from_row,
)

NY = ZoneInfo("America/New_York")
FIELDS = tuple(
    c.name
    for c in build_options_quotes_schema().columns
    if c.name not in ("trade_px", "trade_qty", "open_interest")
)
SCHEMA = "option-slice.v1"


def _canonical(v):
    if not isinstance(v, Decimal):
        return v
    # Ignore decimal scale padding added by the columnar encoder.
    whole, _, frac = format(v, "f").partition(".")
    frac = frac.rstrip("0")
    return whole + "." + frac if frac else whole


def _leaf(q: OptionQuoteRecord) -> bytes:
    return encode([_canonical(x) for x in astuple(q)])


def _identity(leaves):
    h = sha256()
    for leaf in sorted(leaves):
        h.update(sha256(leaf).digest())
    return h.hexdigest()


@dataclass(frozen=True)
class Section:
    """Empty span metadata plus the independently frozen NBBO row commitment."""

    span: QuoteSpan
    count: int
    evidence_sha256: str

    def __post_init__(self):
        if self.span.quotes:
            raise ValueError("use Section.freeze to discard source rows")
        check_int(self.count, low=0, high=10**9)
        check_digest(self.evidence_sha256)

    @classmethod
    def freeze(cls, contract: OptionContract, span: QuoteSpan):
        if any(
            q.contract_id != contract.contract_id or q.quote_kind != "nbbo"
            for q in span.quotes
        ):
            raise ValueError("expected independent NBBO for one exact contract")
        return cls(
            replace(span, quotes=()),
            len(span.quotes),
            _identity(_leaf(q) for q in span.quotes),
        )


@dataclass(frozen=True)
class Window:
    contract: OptionContract
    session: str
    warmup_ns: int
    decision_ns: int
    stop_ns: int
    sections: tuple[Section, ...]

    def __post_init__(self):
        if not (
            unix_nanos(self.warmup_ns)
            <= unix_nanos(self.decision_ns)
            < unix_nanos(self.stop_ns)
        ):
            raise ValueError("invalid warmup, decision or holding horizon")
        if not isinstance(self.sections, tuple) or any(
            str(datetime.fromtimestamp(t // 10**9, NY).date()) != self.session
            for t in (self.warmup_ns, self.stop_ns - 1)
        ):
            raise ValueError("one exchange session per window")
        cursor = self.warmup_ns
        for s in self.sections:
            span = s.span
            if (
                span.session != self.session
                or not cursor <= span.start < span.stop <= self.stop_ns
            ):
                raise ValueError("overlapping or unbounded coverage")
            cursor = span.stop

    def gaps(self):
        cursor = self.warmup_ns
        for section in self.sections:
            if cursor < section.span.start:
                yield cursor, section.span.start
            cursor = section.span.stop
        if cursor < self.stop_ns:
            yield cursor, self.stop_ns


@dataclass(frozen=True)
class Plan:
    ref: ObjectRef
    manifest_digest: str
    revision: int
    source: str
    clock: str
    quality_sha256: str
    windows: tuple[Window, ...]
    fields: tuple[str, ...] = FIELDS

    def __post_init__(self):
        if (
            self.ref.kind != "dataset_options"
            or not self.source
            or self.fields != FIELDS
        ):
            raise ValueError("expected versioned full NBBO evidence")
        check_prefixed_sha256(self.manifest_digest, field_name="manifest_digest")
        check_int(self.revision, low=1, high=10**9)
        visible_ts_ns(0, 0, self.clock)
        check_digest(self.quality_sha256)
        if not self.windows or not isinstance(self.windows, tuple):
            raise ValueError("empty slice request")
        prior = {}
        for w in self.windows:
            if w.warmup_ns < prior.get(w.contract, 0):
                raise ValueError("coalesce overlapping windows and order by time")
            prior[w.contract] = w.stop_ns

    def fingerprint(self):
        windows = [
            (
                w.contract.contract_id,
                w.session,
                w.warmup_ns,
                w.decision_ns,
                w.stop_ns,
                [asdict(s) for s in w.sections],
            )
            for w in self.windows
        ]
        return digest(
            encode(
                [
                    SCHEMA,
                    self.ref.to_dict(),
                    self.manifest_digest,
                    self.revision,
                    self.source,
                    self.clock,
                    self.fields,
                    self.quality_sha256,
                    windows,
                ]
            )
        )


@dataclass(frozen=True)
class Grant:
    """Issued only after verifying the task, source, quality receipts and reuse rights."""

    task_sha256: str
    plan_sha256: str
    generation_sha256: str
    expires_ns: int
    allow_full_scan: bool = False

    def __post_init__(self):
        for value in (self.task_sha256, self.plan_sha256, self.generation_sha256):
            check_digest(value)
        unix_nanos(self.expires_ns)


@dataclass(frozen=True)
class Limits:
    partition_bytes: int = 64 * 1024**2
    partition_rows: int = 65_536
    retained_bytes: int = 32 * 1024**2
    retained_rows: int = 100_000
    windows: int = 4096
    sections: int = 65_536

    def __post_init__(self):
        for value in astuple(self):
            check_int(value, low=1, high=2**40)


@dataclass
class Measurements:
    """Attempt supplements for #267. Only observed values, no strategy or identifiers."""

    task_id: str
    attempt_id: str
    manifest_sha256: str
    input_sha256: str
    mode: str
    status: str = "running"
    downloaded_bytes: int = 0
    metadata_bytes: int = 0
    reused_bytes: int = 0
    held_bytes: int = 0
    decoded_rows: int = 0
    max_chunk_rows: int = 0
    selected_rows: int = 0
    chunks: int = 0
    missing_count: int | None = None
    data_check_ns: int | None = None
    build_ns: int | None = None
    reread_ns: int | None = None
    index_ns: int | None = None
    duration_ns: int | None = None
    peak_process_rss_bytes: int | None = None
    output_sha256: str | None = None
    cost_usd: None = None
    gpu_ms: None = None

    def metadata(self, count):
        self.metadata_bytes += count

    def transferred(self, count):
        self.downloaded_bytes += count

    def supplement(self):
        return dict(
            **asdict(self),
            stages_ms={
                "data_check": None
                if self.data_check_ns is None
                else self.data_check_ns // 10**6,
                "local_prepare": None
                if self.duration_ns is None
                else self.duration_ns // 10**6,
            },
        )


@dataclass(frozen=True)
class View:
    books: Mapping[str, QuoteTimeline]
    gaps: tuple[tuple[str, int, int], ...]
    receipt: Measurements


@dataclass(frozen=True)
class _Entry:
    grant: Grant
    payloads: tuple[tuple[bytes, ...], ...]
    size: int
    content_sha256: str


def _check_license(m: PublishedSnapshotManifest, now: int):
    e = m.envelope
    _enforce_license_gate(
        object_kind=e.ref.kind,
        object_id=e.ref.id,
        version=e.ref.version,
        license_policy=e.license,
        visibility_partition=e.visibility_partition,
        export_target="local_worker",
        at_ns=now,
        review_state=e.review_state,
    )


def _authorize_manifest(m: PublishedSnapshotManifest, plan: Plan, now: int):
    _check_license(m, now)
    e = m.envelope
    if (
        m.manifest_digest != plan.manifest_digest
        or m.revision_seq != plan.revision
        or e.source != plan.source
        or e.created_at_ns > now
        or not set(plan.fields) <= {c.name for c in m.columns}
    ):
        raise RemoteSnapshotIntegrityError("snapshot, source or schema drift")
    if (
        any(
            p.visibility_partition != "dev"
            or p.max_first_available_ts_ns > m.dev_cutoff_ns
            or p.end_ts_ns > m.dev_cutoff_ns
            for p in m.partitions
        )
        or m.holdout_boundary_ns != m.dev_cutoff_ns + 1
        or any(w.stop_ns > m.holdout_boundary_ns for w in plan.windows)
    ):
        raise HoldoutContaminationError("slice exceeds dev coverage")


def _sections(plan):
    return [(w.contract, sec) for w in plan.windows for sec in w.sections]


def _scan(transport, manifest, plan, limits, stats, grant, recheck, full):
    sections = _sections(plan)
    by_contract = defaultdict(list)
    for i, (contract, sec) in enumerate(sections):
        by_contract[contract.contract_id].append((sec.span.start, i))
    starts = {key: [a for a, _ in pairs] for key, pairs in by_contract.items()}
    roots = {w.contract.root for w in plan.windows}
    lo = min(w.warmup_ns for w in plan.windows)
    hi = max(w.stop_ns for w in plan.windows)
    payloads: list[list[bytes]] = [[] for _ in sections]
    size = 0
    for part in manifest.partitions:
        detail = manifest.partition_details[part.partition_id]
        if not full and (
            part.end_ts_ns < lo
            or (detail.min_first_available_ts_ns >= hi and part.start_ts_ns >= hi)
            or (detail.listing_roots and roots.isdisjoint(detail.listing_roots))
        ):
            continue
        if (
            part.size_bytes > limits.partition_bytes
            or part.row_count > limits.partition_rows
        ):
            raise MemoryError("republish with smaller immutable partitions")
        recheck()
        rows = _read_verified_partition(
            transport, manifest, part, plan.fields, on_bytes=stats.transferred
        )
        stats.chunks += 1
        stats.decoded_rows += len(rows)
        stats.max_chunk_rows = max(stats.max_chunk_rows, len(rows))
        for row in rows:
            key = row["contract_id"]
            if (
                key not in starts
                or row["record_type"] != "quote"
                or row["quote_kind"] != "nbbo"
            ):
                continue
            q = option_quote_from_row(row)
            j = bisect_right(starts[key], q.quote_ts_ns) - 1
            if j < 0:
                continue
            _, idx = by_contract[key][j]
            c, section = sections[idx]
            if q.quote_ts_ns >= section.span.stop:
                continue
            if (q.listing_root, q.underlying_id, q.strike, q.expiry_date, q.right) != (
                c.root,
                c.underlying,
                c.strike,
                str(c.expiry),
                c.right,
            ):
                raise RemoteSnapshotIntegrityError("contract fields differ")
            leaf = _fingerprint(q)
            size += len(leaf)
            stats.selected_rows += 1
            if (
                size > limits.retained_bytes
                or stats.selected_rows > limits.retained_rows
            ):
                raise MemoryError("narrow contract set or time window")
            payloads[idx].append(leaf)
        del rows
    ordered = tuple(tuple(sorted(items)) for items in payloads)
    return _Entry(
        grant, ordered, size, digest(encode([_identity(items) for items in ordered]))
    )


def _index(plan: Plan, entry: _Entry, stats: Measurements):
    if (
        digest(encode([_identity(items) for items in entry.payloads]))
        != entry.content_sha256
    ):
        raise RemoteSnapshotIntegrityError("changed cached bytes")
    spans = defaultdict(list)
    gaps = tuple(
        (w.contract.contract_id, a, b) for w in plan.windows for a, b in w.gaps()
    )
    stats.missing_count = len(gaps)
    for (contract, sec), payloads in zip(_sections(plan), entry.payloads, strict=True):
        quotes = tuple(OptionQuoteRecord(*decode(leaf)) for leaf in payloads)
        if (
            len(quotes) != sec.count
            or _identity(_leaf(q) for q in quotes) != sec.evidence_sha256
        ):
            raise RemoteSnapshotIntegrityError("slice does not match frozen coverage")
        spans[contract.contract_id].append(replace(sec.span, quotes=quotes))
    books = {
        cid: QuoteTimeline(cid, spans[cid], clock=plan.clock)
        for cid in sorted({w.contract.contract_id for w in plan.windows})
    }
    stats.output_sha256 = digest(
        encode([[(k, b.fingerprint) for k, b in books.items()], gaps])
    )
    return View(MappingProxyType(books), gaps, stats)


class TaskSlices:
    """One local worker, one active task and at most one retained bounded view."""

    def __init__(
        self,
        task_sha256: str,
        transport: ResearchSnapshotTransport,
        authorize: Callable[[str, Plan], Grant | None],
        *,
        limits: Limits = Limits(),
        now: Callable[[], int] = time.time_ns,
    ):
        self._task = check_digest(task_sha256)
        self._transport = transport
        self._authorize = authorize
        self._now = now
        self._limits = limits
        self._pid = os.getpid()
        self._thread = get_ident()
        self._closed = False
        self._entry: _Entry | None = None
        self._last_ns = 0
        self.last: Measurements | None = None

    def close(self):
        self._entry = None
        self._closed = True

    def __enter__(self):
        if self._closed:
            raise RuntimeError("ended task")
        return self

    def __exit__(self, *_):
        self.close()

    def __getstate__(self):
        raise TypeError("task-local reuse cannot be serialized")

    def _active(self, plan: Plan, identity: str) -> Grant:
        if self._closed or os.getpid() != self._pid or get_ident() != self._thread:
            raise PermissionError("task ended or different process")
        grant = self._authorize(self._task, plan)
        now = unix_nanos(self._now())
        if (
            not grant
            or (grant.task_sha256, grant.plan_sha256) != (self._task, identity)
            or not self._last_ns <= now < grant.expires_ns
        ):
            raise PermissionError("revoked, expired or changed grant")
        self._last_ns = now
        return grant

    def read(self, plan: Plan, *, full_scan: bool = False) -> View:
        """A baseline scans every authorized dev partition without using or retaining a slice."""
        t0 = time.perf_counter_ns()
        limits = self._limits
        if (
            len(plan.windows) > limits.windows
            or sum(len(w.sections) for w in plan.windows) > limits.sections
        ):
            self._entry = None
            raise MemoryError("split request into bounded batches")
        identity = plan.fingerprint()
        stats = Measurements(
            self._task,
            digest(uuid4().bytes),
            plan.manifest_digest.removeprefix("sha256:"),
            identity,
            "full" if full_scan else "build",
        )
        self.last = stats
        try:
            grant = self._active(plan, identity)
            if full_scan and grant.allow_full_scan is not True:
                raise PermissionError(
                    "full-scan comparison requires explicit authorization"
                )
            manifest = _resolve_pinned_manifest(
                self._transport, plan.ref, on_metadata=stats.metadata
            )
            _authorize_manifest(manifest, plan, self._last_ns)

            def recheck():
                if self._active(plan, identity) != grant:
                    raise PermissionError("permission or quality changed while reading")
                _check_license(manifest, self._last_ns)

            recheck()
            start = time.perf_counter_ns()
            stats.data_check_ns = start - t0
            entry = self._entry
            if full_scan or entry is None or entry.grant != grant:
                self._entry = None
                del entry
                entry = _scan(
                    self._transport,
                    manifest,
                    plan,
                    limits,
                    stats,
                    grant,
                    recheck,
                    full_scan,
                )
                stats.build_ns = time.perf_counter_ns() - start
            else:
                stats.mode = "hit"
                stats.reused_bytes = entry.size
                stats.selected_rows = sum(len(group) for group in entry.payloads)
            indexing = time.perf_counter_ns()
            view = _index(plan, entry, stats)
            stats.index_ns = time.perf_counter_ns() - indexing
            if stats.mode == "hit":
                stats.reread_ns = time.perf_counter_ns() - start
            recheck()
            if not full_scan:
                self._entry = entry
                stats.held_bytes = entry.size
            stats.status = "succeeded"
            return view
        except BaseException as exc:
            self._entry = None
            stats.status = "blocked" if isinstance(exc, PermissionError) else "failed"
            raise
        finally:
            stats.duration_ns = time.perf_counter_ns() - t0
            if sys.platform == "linux":
                stats.peak_process_rss_bytes = (
                    resource.getrusage(resource.RUSAGE_SELF).ru_maxrss * 1024
                )
