"""Declared order-book input needs and source capabilities for backtest preflight.

A factor declares what it reads (``Requirement``); each bound source declares
what it can actually deliver for a purpose and role (``Capability``). Both are
plain values so the preflight in ``domain.granularity_preflight`` can be
re-run on frozen inputs and produce byte-identical reports.
"""

from dataclasses import dataclass, field, replace

# Coarse to fine. A finer book can be aggregated to a coarser one only through
# the explicit conversions in ``domain.granularity_preflight``; never the reverse.
BOOKS = ("bar", "l1", "mbp", "mbo")
BOOK_RANK = {name: rank for rank, name in enumerate(BOOKS)}
CADENCES = ("snapshot", "event")
PURPOSES = ("signal", "fill", "valuation")
ROLES = ("historical", "live")
USAGES = ("display", "non_display")
BASES = ("raw", "split_adjusted")
VOLUME_SCOPES = ("venue", "consolidated", "unknown")
MISSING = ("reject", "exclude")


def _nanos(value, name):
    if value is not None and (type(value) is not int or value < 0):
        raise ValueError(f"{name} must be a non-negative integer of nanoseconds")


def _choice(value, allowed, name, *, optional=False):
    if not (optional and value is None) and value not in allowed:
        raise ValueError(f"unknown {name}")


def _strict(first, second, name):
    if first is not None and second is not None and first != second:
        raise ValueError(f"conflicting {name} requirements")
    return first if first is not None else second


def _minimum(first, second):
    return second if first is None else first if second is None else min(first, second)


def _missing(first, second):
    """An explicit reject wins; an explicit exclude survives only undeclared peers."""
    rules = {first, second}
    return "reject" if "reject" in rules else "exclude" if "exclude" in rules else None


@dataclass(frozen=True)
class Requirement:
    """What one factor node needs from its market input.

    ``levels`` counts distinct price levels per side. ``venue`` of ``None``
    accepts any scope; a venue code demands that exact trading venue.
    ``missing`` of ``None`` is undeclared and treated as ``reject``; only an
    explicit ``exclude`` lets uncovered segments drop out of the sample.
    """

    book: str = "bar"
    levels: int = 0
    cadence: str = "snapshot"
    venue: str | None = None
    order_ids: bool = False
    cancels: bool = False
    fields: frozenset[str] = field(default_factory=frozenset)
    max_latency_ns: int | None = None
    max_staleness_ns: int | None = None
    warmup_events: int = 0
    basis: str | None = None
    volume_scope: str | None = None
    missing: str | None = None

    def __post_init__(self):
        _choice(self.book, BOOKS, "book")
        _choice(self.cadence, CADENCES, "cadence")
        _choice(self.basis, BASES, "basis", optional=True)
        _choice(self.volume_scope, VOLUME_SCOPES[:2], "volume scope", optional=True)
        _choice(self.missing, MISSING, "missing rule", optional=True)
        _nanos(self.max_latency_ns, "max_latency_ns")
        _nanos(self.max_staleness_ns, "max_staleness_ns")
        if type(self.levels) is not int or type(self.warmup_events) is not int:
            raise ValueError("levels and warmup must be integers")
        if self.book == "mbp" and self.levels < 1 or self.book != "mbp" and self.levels:
            raise ValueError("only price-level books declare a level count")
        if self.warmup_events < 0:
            raise ValueError("warmup must be non-negative")
        if (self.order_ids or self.cancels) and self.book != "mbo":
            raise ValueError("order identity and cancels require an order-level book")
        if not isinstance(self.fields, frozenset) or not all(
            isinstance(item, str) and item for item in self.fields
        ):
            raise ValueError("fields must be a frozenset of names")

    def merge(self, other):
        """The strictest requirement satisfying both; conflicts are errors."""
        book = max(self.book, other.book, key=BOOK_RANK.__getitem__)
        levels = max(self.levels, other.levels)
        if book == "mbo":
            levels = 0
        elif book == "mbp":
            levels = max(levels, 1)
        return replace(
            self,
            book=book,
            levels=levels,
            cadence="event" if "event" in (self.cadence, other.cadence) else "snapshot",
            venue=_strict(self.venue, other.venue, "venue"),
            order_ids=self.order_ids or other.order_ids,
            cancels=self.cancels or other.cancels,
            fields=self.fields | other.fields,
            max_latency_ns=_minimum(self.max_latency_ns, other.max_latency_ns),
            max_staleness_ns=_minimum(self.max_staleness_ns, other.max_staleness_ns),
            warmup_events=max(self.warmup_events, other.warmup_events),
            basis=_strict(self.basis, other.basis, "basis"),
            volume_scope=_strict(self.volume_scope, other.volume_scope, "volume scope"),
            missing=_missing(self.missing, other.missing),
        )

    def label(self):
        return f"mbp-{self.levels}" if self.book == "mbp" else self.book


@dataclass(frozen=True)
class Capability:
    """What one bound source delivers for a purpose and role, as configured.

    ``distinct_levels`` is false when depth rows are positions that may repeat
    a price, so N rows do not prove N price levels. ``coverage`` lists the
    half-open nanosecond windows actually held or subscribed.
    """

    source: str
    product: str
    version: str
    book: str
    levels: int = 0
    cadence: str = "event"
    venue: str | None = None
    order_ids: bool = False
    cancels: bool = False
    fields: frozenset[str] = field(default_factory=frozenset)
    usages: frozenset[str] = field(default_factory=frozenset)
    latency_ns: int | None = None
    basis: str | None = None
    volume_scope: str = "unknown"
    distinct_levels: bool = True
    configured: bool = True
    coverage: tuple[tuple[int, int], ...] = ()

    def __post_init__(self):
        for name in ("source", "product", "version"):
            if not isinstance(getattr(self, name), str) or not getattr(self, name):
                raise ValueError(f"capability needs a {name}")
        _choice(self.book, BOOKS, "book")
        _choice(self.cadence, CADENCES, "cadence")
        _choice(self.basis, BASES, "basis", optional=True)
        _choice(self.volume_scope, VOLUME_SCOPES, "volume scope")
        _nanos(self.latency_ns, "latency_ns")
        if type(self.levels) is not int or self.levels < 0:
            raise ValueError("levels must be a non-negative integer")
        if self.book == "mbp" and self.levels < 1:
            raise ValueError("a price-level book needs its depth")
        if not self.usages <= set(USAGES):
            raise ValueError("unknown usage")
        for start, end in self.coverage:
            _nanos(start, "coverage")
            _nanos(end, "coverage")
            if start >= end:
                raise ValueError("coverage windows must be non-empty")

    def label(self):
        return f"mbp-{self.levels}" if self.book == "mbp" else self.book

    def covers(self, start_ns, end_ns):
        """Whether the union of coverage windows contains ``[start_ns, end_ns)``."""
        cursor = start_ns
        for first, last in sorted(self.coverage):
            if first > cursor:
                break
            cursor = max(cursor, last)
            if cursor >= end_ns:
                return True
        return cursor >= end_ns
