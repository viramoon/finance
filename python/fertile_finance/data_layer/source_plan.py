"""Pure source selection over an immutable local inventory. No client, clock or I/O."""

from collections.abc import Iterable, Mapping
from dataclasses import KW_ONLY, dataclass
from datetime import date, timedelta
from hashlib import sha256
import re

from ..core.epoch import EPOCH, unix_nanos
from ..core.historical_types import REFERENCE_INDEX_ROOTS, future_spec
from ..core.market_protocol import AssetKind, Capability, Instrument, Kind
from ..core.object_ref import LicensePolicy, ObjectRef, check_pinned_version
from ..core.research_dataset import visible_ts_ns
from . import equity_products as eq
from .history_partitions import MINUTE, Series, canonical, sessions


@dataclass(frozen=True, order=True)
class Feed:
    source: str
    product: str
    stream: str


SEED = Feed("databento", "underlying", "ohlcv-1m")
SUMMARY_DAILY = Feed("databento", eq.SUMMARY, "ohlcv-1d")
MINI = Feed("databento", eq.MINI, "ohlcv-1m")
MINI_SECOND = Feed("databento", eq.MINI, "ohlcv-1s")
MINI_L1 = tuple(
    Feed("databento", eq.MINI, schema) for schema in ("mbp-1", "tbbo", "trades")
)
TRADES = Feed("ibkr", "underlying", "TRADES")
NQB = Feed("thetadata", "stocks", "nqb")
UTP_CTA = Feed("thetadata", "stocks", "utp_cta")
BASIC = Feed("thetadata", "stocks", "nasdaq_basic")
GLBX = Feed("databento", "GLBX.MDP3", "ohlcv-1m")
FROZEN_STOCKS = frozenset((NQB, UTP_CTA, BASIC))
OPTION_OI = Feed("thetadata", "options", "open_interest")
MACRO = Feed("macro", "macro-seed.v1", "macro.v1")
EQUITIES = (AssetKind.STOCK, AssetKind.ETF)


@dataclass(frozen=True)
class FeedCapability:
    feed: Feed
    assets: tuple[AssetKind | None, ...]
    channel: str
    frequency: str
    hours: str
    basis: str
    volume: str
    mode: str = "history"
    purposes: tuple[str, ...] = ("research", "backtest")
    implemented: bool = True
    paid: bool = False

    @property
    def volume_hours(self) -> str:
        # The SUMMARY daily price session excludes the extended-hours prints
        # included in its consolidated volume.
        return "extended" if self.feed == SUMMARY_DAILY else self.hours


# Operations are independent. In particular a historical read never buys history.
CAPABILITIES = (
    FeedCapability(
        SEED, EQUITIES, "bars.1m", "1m", "regular", "raw_unadjusted", "unknown"
    ),
    FeedCapability(
        TRADES, EQUITIES, "bars.1m", "1m", "regular", "split_adjusted", "unknown"
    ),
    *(
        FeedCapability(
            feed,
            EQUITIES,
            channel,
            freq,
            "regular",
            "raw_unadjusted",
            volume,
            mode,
            purposes,
        )
        for feed, channel, freq, volume in (
            (SUMMARY_DAILY, "bars.1d", "1d", "consolidated"),
            (MINI, "bars.1m", "1m", "observed"),
        )
        for mode, purposes in (
            ("history", ("research", "backtest")),
            ("backfill", ("ingest",)),
        )
    ),
    FeedCapability(
        MINI,
        EQUITIES,
        "bars.1m",
        "1m",
        "regular",
        "raw_unadjusted",
        "observed",
        "live",
        ("display", "ingest"),
    ),
    # Short-lived local products. No ordinary archive or strategy purpose.
    FeedCapability(
        MINI_SECOND,
        EQUITIES,
        "bars.1s",
        "1s",
        "regular",
        "raw_unadjusted",
        "observed",
        "history",
        ("hot_cache",),
    ),
    *(
        FeedCapability(
            feed,
            EQUITIES,
            "quote" if feed.stream != "trades" else "trade",
            "event",
            "regular",
            "raw_unadjusted",
            "observed",
            mode,
            purposes,
        )
        for feed in MINI_L1
        for mode, purposes in (
            ("live", ("display", "ingest")),
            ("history", ("hot_cache",)),
        )
    ),
    *(
        FeedCapability(
            TRADES, (asset,), "bars.1m", "1m", hours, "native", volume, mode, purposes
        )
        for asset, hours, volume in (
            (AssetKind.FUTURE, "overnight", "venue"),
            (AssetKind.INDEX, "regular", "none"),
        )
        for mode, purposes in (
            ("history", ("research", "backtest")),
            ("backfill", ("ingest",)),
        )
    ),
    *(
        FeedCapability(
            Feed("ibkr", "underlying", "L1"),
            (asset,),
            "quote",
            "event",
            hours,
            "native",
            volume,
            "live",
            ("display", "ingest"),
        )
        for asset, hours, volume in (
            (AssetKind.FUTURE, "overnight", "venue"),
            (AssetKind.INDEX, "regular", "none"),
        )
    ),
    FeedCapability(
        Feed("thetadata", "options", "trade_quote"),
        (AssetKind.OPTION,),
        "option.trade_quote",
        "event",
        "regular",
        "native",
        "observed",
        "live",
        ("ingest",),
    ),
    FeedCapability(
        Feed("thetadata", "options", "observed_trades"),
        (AssetKind.OPTION,),
        "option.1m",
        "1m",
        "regular",
        "native",
        "observed",
    ),
    *(
        FeedCapability(
            Feed("thetadata", "options", stream),
            (AssetKind.OPTION,),
            channel,
            frequency,
            "regular",
            "native",
            volume,
            mode,
            purposes,
        )
        for stream, channel, frequency, volume in (
            ("chain", "option.chain", "1d", "none"),
            ("open_interest", "option.oi", "1d", "none"),
            ("trade_quote", "option.trade_quote", "event", "observed"),
            ("ohlc", "option.1m", "1m", "unknown"),
            ("greeks_eod", "option.greeks", "1d", "none"),
            ("greeks_second_order", "option.greeks", "1m", "none"),
        )
        for mode, purposes in (
            ("history", ("research", "backtest")),
            ("backfill", ("ingest",)),
        )
    ),
    FeedCapability(MACRO, (None,), "macro.v1", "event", "event", "native", "none"),
    FeedCapability(
        BASIC,
        EQUITIES,
        "bars.1m",
        "1m",
        "regular",
        "raw_unadjusted",
        "nasdaq_basic",
        "live",
        ("display",),
        False,
    ),
    FeedCapability(
        NQB,
        EQUITIES,
        "bars.1m",
        "1m",
        "regular",
        "raw_unadjusted",
        "nasdaq_basic",
        implemented=False,
    ),
    FeedCapability(
        UTP_CTA,
        EQUITIES,
        "bars.1m",
        "1m",
        "regular",
        "raw_unadjusted",
        "consolidated",
        implemented=False,
    ),
    *(
        FeedCapability(
            GLBX,
            (AssetKind.FUTURE,),
            "bars.1m",
            "1m",
            "overnight",
            "raw_unadjusted",
            "venue",
            mode,
            purposes,
            False,
            paid,
        )
        for mode, purposes, paid in (
            ("history", ("research", "backtest"), False),
            ("live", ("ingest",), True),
            ("estimate", ("procurement",), False),
            ("backfill", ("procurement",), True),
        )
    ),
)


@dataclass(frozen=True)
class Request:
    key: str
    asset: AssetKind | None  # None for an event series. No synthetic equity symbol.
    start: date
    end: date
    cutoff_ns: int
    _: KW_ONLY
    basis: str
    feed: Feed | None = None
    version: int | str | None = None
    channel: str = "bars.1m"
    frequency: str = "1m"
    hours: str = "regular"
    mode: str = "history"
    purpose: str = "research"
    visibility: str = "recorded"
    volume: str = "any"
    allow_sparse: bool = False
    vendor_symbol: str | None = None

    @classmethod
    def from_f1(
        cls, instrument: Instrument, capability: Capability, feed: Feed, **options
    ):
        """Keep the original F1 symbol and product; no venue or symbol rewrite."""
        pair = (capability.source, capability.product)
        symbols = [
            s.symbol
            for s in instrument.supplier_symbols
            if (s.source, s.product) == pair
        ]
        if (
            len(symbols) != 1
            or pair != (feed.source, feed.product)
            or Kind.BAR_CLOSED not in capability.message_kinds
            or options.get("channel", "bars.1m") != "bars.1m"
            or (options.get("mode") == "backfill" and not capability.can_backfill)
        ):
            raise ValueError("unapproved F1 instrument or capability mapping")
        return cls(
            key=instrument.instrument_id,
            asset=instrument.asset_kind,
            feed=feed,
            vendor_symbol=symbols[0],
            **options,
        )

    def __post_init__(self):
        unix_nanos(self.cutoff_ns)
        if self.version is not None:
            check_pinned_version(self.version)
        if (
            not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9._:-]{0,127}", self.key)
            or self.start > self.end
            or self.visibility not in ("public", "recorded")
            or type(self.allow_sparse) is not bool
            or self.volume
            not in ("any", "nasdaq_basic", "consolidated", "venue", "observed", "none")
            or (self.asset is not None and not isinstance(self.asset, AssetKind))
        ):
            raise ValueError("invalid partition request")
        if self.asset in (AssetKind.FUTURE, AssetKind.INDEX) and self.basis == "native":
            if self.asset == AssetKind.FUTURE and not future_spec(self.key):
                raise ValueError("require a dated reference future")
            if self.asset == AssetKind.INDEX and self.key not in REFERENCE_INDEX_ROOTS:
                raise ValueError("unsupported reference index")
        elif self.asset == AssetKind.FUTURE and not re.fullmatch(
            r"(?:ES|NQ)[FGHJKMNQUVXZ][0-9]{1,4}\.XCME", self.key
        ):
            raise ValueError("require a specific CME equity index month contract")
        if not any(matches(self, spec) for spec in CAPABILITIES):
            raise ValueError("unknown source, channel, basis, operation or purpose")


def matches(req: Request, spec: FeedCapability) -> bool:
    return (
        (req.feed is None or spec.feed == req.feed)
        and req.asset in spec.assets
        and req.purpose in spec.purposes
        and (req.channel, req.frequency, req.hours, req.mode)
        == (spec.channel, spec.frequency, spec.hours, spec.mode)
        and (
            req.basis == spec.basis
            or (req.basis == "segmented" and req.asset in EQUITIES)
        )
    )


@dataclass(frozen=True)
class Access:
    feed: Feed
    policy: LicensePolicy
    configured: bool
    synthetic: bool = False
    operations: tuple[str, ...] = ("history",)

    def __post_init__(self):
        if (
            type(self.configured) is not bool
            or type(self.synthetic) is not bool
            or not isinstance(self.operations, tuple)
            or any(
                mode not in ("history", "live", "estimate", "backfill")
                for mode in self.operations
            )
        ):
            raise ValueError("invalid source access")

    def permits(self, request: Request, checked_ns: int) -> bool:
        return request.mode in self.operations and self.policy.allows_target(
            "display" if request.purpose == "display" else "local", at_ns=checked_ns
        )


@dataclass(frozen=True)
class Window:
    """Versioned calendar intervals (open, close]. Empty spans are event buckets."""

    day: date
    calendar: str
    spans: tuple[tuple[int, int], ...]

    def __post_init__(self):
        if not self.calendar or (self.calendar == "event-utc-v1") != (not self.spans):
            raise ValueError("invalid calendar or event bucket")
        previous = -1
        for start, end in self.spans:
            if (
                unix_nanos(start) < previous
                or unix_nanos(end) <= start
                or (end - start) % MINUTE
            ):
                raise ValueError("unordered or misaligned calendar intervals")
            previous = end

    @property
    def expected_minutes(self):
        return sum((end - start) // MINUTE for start, end in self.spans)

    def contains_close(self, stamp: int):
        return any(
            start < stamp <= end and (stamp - start) % MINUTE == 0
            for start, end in self.spans
        )


def session_date(stamp: int, windows: Iterable[Window]) -> date | None:
    """Map a minute close to its trade date. Out-of-session minutes have no owner."""
    unix_nanos(stamp)
    dates = [w.day for w in windows if w.contains_close(stamp)]
    if len(dates) > 1:
        raise ValueError("overlapping calendar windows")
    return dates[0] if dates else None


def equity_windows(start: date, end: date):
    return tuple(
        Window(day.day, "xnys-history-v1", ((day.opens, day.closes),))
        for day in sessions(start, end)
    )


@dataclass(frozen=True)
class Candidate:
    """A signed receipt or an exact local content commitment, never a path."""

    series: Series
    stream: str
    key: str
    vendor_symbol: str
    asset: AssetKind | None
    window: Window
    ref: ObjectRef
    available_ns: int
    recorded_ns: int
    _: KW_ONLY
    receipt: str | None = None
    local: bool = True
    state: str = "regular_bar"
    synthetic: bool = False
    snapshot: ObjectRef | None = None
    listing_id: int | None = None

    def __post_init__(self):
        visible_ts_ns(self.available_ns, self.recorded_ns, "recorded")
        if any(type(flag) is not bool for flag in (self.local, self.synthetic)):
            raise ValueError("require explicit local and synthetic status")
        if not self.vendor_symbol or not self.series.license or not self.stream:
            raise ValueError("missing supplier mapping")
        if self.series.version.casefold() in ("latest", "current", "head", "*"):
            raise ValueError("mutable archive lineage")
        if (
            self.window.spans
            and min(self.available_ns, self.recorded_ns) < self.window.spans[-1][1]
        ):
            raise ValueError("partition precedes its close")
        expected = (
            "dataset_macro"
            if self.asset is None
            else "dataset_options"
            if self.asset == AssetKind.OPTION
            else "dataset_bars"
        )
        if self.ref.kind != expected or (
            self.snapshot and self.snapshot.kind != expected
        ):
            raise ValueError("partition dataset kind mismatch")
        if self.receipt is not None and not re.fullmatch(
            r"[a-f0-9]{64}:" + self.ref.hex_digest, self.receipt
        ):
            raise ValueError("receipt digest mismatch")

    @property
    def feed(self):
        return Feed(self.series.source, self.series.product, self.stream)

    @property
    def job_key(self):
        # This is an in-memory v2 collection key. Versions of evidence are separate.
        material = [
            "minute-task.v2",
            self.key,
            self.vendor_symbol,
            self.listing_id,
            self.asset,
            self.feed.source,
            self.feed.product,
            self.feed.stream,
            self.series.channel,
            self.series.basis,
            self.series.license,
            self.window.calendar,
            str(self.window.day),
            self.window.spans,
        ]
        return sha256(canonical(material)).hexdigest()

    def require_legacy_writer(self):
        if (
            self.feed not in (TRADES, SEED)
            or self.asset not in EQUITIES
            or self.window.calendar != "xnys-history-v1"
            or self.window.expected_minutes > 390
        ):
            raise ValueError("unsupported by minutes-v1 writer")


@dataclass(frozen=True)
class Segment:
    window: Window
    selected: Candidate | None
    reason: str
    gap: str | None = None


@dataclass(frozen=True)
class Plan:
    request: Request
    segments: tuple[Segment, ...]


def _gate(req, spec, item, access, now):
    if spec.feed in FROZEN_STOCKS and not item.synthetic:
        return "disabled"
    if req.volume != "any" and spec.volume != req.volume:
        return "coverage_mismatch"
    grant = access.get((item.feed, item.series.license))
    if spec.paid:
        return "payment_required"
    if not spec.implemented and spec.mode != "history":
        return "unsupported"
    if not grant or not grant.permits(req, now):
        return "unauthorized"
    if grant.configured is not True:
        return "disabled"
    if not spec.implemented and not (
        item.synthetic is True and grant.synthetic is True and spec.mode == "history"
    ):
        return "unsupported"
    if item.synthetic and grant.synthetic is not True:
        return "unsupported"
    if (
        visible_ts_ns(item.available_ns, item.recorded_ns, req.visibility)
        > req.cutoff_ns
    ):
        return "not_visible"
    if spec.mode != "history":
        return "independent_operation"
    if item.state == "settled_sparse" and not req.allow_sparse:
        return "sparse_not_approved"
    if item.state not in ("regular_bar", "settled_sparse", "explicit_zero_trade"):
        return item.state
    if not item.local:
        return "restore_archive" if item.receipt else "retryable_missing"
    return None


def _missing_gap(req, specs, grants, now):
    """Only eligible, implemented products can generate upstream gap candidates."""
    eligible = [s for s in specs if req.volume in ("any", s.volume)]
    if not eligible:
        return "coverage_mismatch"
    if all(s.paid for s in eligible):
        return "payment_required"
    implemented = {s.feed for s in eligible if s.implemented}
    if not implemented:
        return "unsupported"
    allowed = [
        g for g in grants.values() if g.feed in implemented and g.permits(req, now)
    ]
    if not allowed:
        return "unauthorized"
    if not any(g.configured for g in allowed):
        return "disabled"
    if req.mode != "history":
        return "independent_operation"
    return "version_unavailable" if req.version is not None else "retryable_missing"


def grants_by_id(access: Iterable[Access]):
    result = {}
    for grant in access:
        key = (grant.feed, grant.policy.license_id)
        if key in result:
            raise ValueError("duplicate source grant")
        result[key] = grant
    return result


def resolve(
    req: Request,
    candidates: Iterable[Candidate],
    access: Iterable[Access],
    *,
    checked_ns: int,
    windows: Iterable[Window] | None = None,
    preferred: Feed | None = None,
    missing: Mapping[date, str] | None = None,
) -> Plan:
    """Freeze a deterministic plan. Explicit and preferred feeds cannot fall back."""
    unix_nanos(checked_ns)
    grants = grants_by_id(access)
    specs = {spec.feed: spec for spec in CAPABILITIES if matches(req, spec)}
    if windows is None:
        if req.hours != "regular":
            raise ValueError("supply the approved calendar windows or event dates")
        windows = equity_windows(req.start, req.end)
    days = sorted(windows, key=lambda w: w.day)
    if (
        not days
        or len({w.day for w in days}) != len(days)
        or any(not req.start <= w.day <= req.end for w in days)
    ):
        raise ValueError("invalid partition calendar")
    if req.hours == "regular" and tuple(days) != equity_windows(req.start, req.end):
        raise ValueError("calendar conflicts with XNYS")
    if req.hours == "event" and any(w.calendar != "event-utc-v1" for w in days):
        raise ValueError("use event dates")
    if req.hours == "overnight" and any(
        not w.calendar.startswith(("xcme-", "xcfe-", "globex-")) for w in days
    ):
        raise ValueError("require versioned CME sessions")
    if any(a.spans and a.spans[-1][1] > b.spans[0][0] for a, b in zip(days, days[1:])):
        raise ValueError("overlapping calendar windows")
    by_day: dict[Window, list[Candidate]] = {}
    chosen = req.feed or (preferred if req.version is None else None)
    conflicts = {}
    if chosen is not None and chosen not in specs:
        raise ValueError("unsupported preferred feed")
    routes = [specs[chosen]] if chosen else list(specs.values())
    fallback = _missing_gap(req, routes, grants, checked_ns)
    starts = {
        spec.feed: eq.START[spec.feed.product]
        for spec in routes
        if spec.feed.product in eq.START
    }
    digests = {}
    for item in candidates:
        spec = specs.get(item.feed)
        if (
            (item.key, item.asset) != (req.key, req.asset)
            or spec is None
            or (chosen is not None and chosen != item.feed)
            or (item.feed in starts and item.window.day < starts[item.feed])
        ):
            continue
        if (
            digests.setdefault(item.ref.identity_slot, item.ref.digest)
            != item.ref.digest
        ):
            raise ValueError("conflicting digests for a pinned version")
        if req.vendor_symbol is not None and item.vendor_symbol != req.vendor_symbol:
            raise ValueError("supplier symbol differs from F1 identity")
        if (item.series.basis, item.series.channel) != (spec.basis, spec.channel):
            raise ValueError("partition conflicts with source capability")
        if req.version is not None and req.version != item.ref.version:
            conflicts[item.window.day] = "version_unavailable"
            continue
        by_day.setdefault(item.window, []).append(item)
    result = []
    today = EPOCH + timedelta(days=checked_ns // (86400 * 10**9))
    try:
        year_ago = today.replace(year=today.year - 1)
    except ValueError:  # Leap day.
        year_ago = today.replace(year=today.year - 1, day=28)
    for window in days:
        if (
            req.purpose == "hot_cache"
            and req.frequency == "event"
            and window.day < year_ago
        ):
            result.append(
                Segment(window, None, "outside L1 retention", "outside_lifecycle")
            )
            continue
        if starts and any(window.day < start for start in starts.values()):
            active = [s for s in routes if window.day >= starts.get(s.feed, date.min)]
            if not active or (
                fallback == "retryable_missing"
                and _missing_gap(req, active, grants, checked_ns) != fallback
                and not by_day.get(window)
            ):
                result.append(
                    Segment(window, None, "before dataset start", "outside_lifecycle")
                )
                continue
        items = by_day.get(window, [])
        if not items:
            reason = conflicts.get(
                window.day, (missing or {}).get(window.day, fallback)
            )
            if reason == "retryable_missing":
                reason = fallback
            result.append(Segment(window, None, reason, reason))
            continue
        valid = [
            item
            for item in items
            if visible_ts_ns(item.available_ns, item.recorded_ns, req.visibility)
            <= req.cutoff_ns
        ]
        if not valid:
            result.append(
                Segment(window, None, "missing at decision time", "not_visible")
            )
            continue
        if req.volume != "any":
            eligible = [item for item in valid if specs[item.feed].volume == req.volume]
            if not eligible:
                result.append(
                    Segment(
                        window,
                        None,
                        f"missing {req.volume} volume",
                        "coverage_mismatch",
                    )
                )
                continue
            valid = eligible
        if len({item.job_key for item in valid}) > 1:
            result.append(
                Segment(window, None, "pin source and stream", "ambiguous_source")
            )
            continue
        # A late copy of an earlier release must not supersede a later correction.
        latest = max((i.available_ns, i.recorded_ns) for i in valid)
        winners = set(i for i in valid if (i.available_ns, i.recorded_ns) == latest)
        if len(winners) != 1:
            raise ValueError("conflicting revisions at the same availability")
        selected = winners.pop()
        gap = _gate(req, specs[selected.feed], selected, grants, checked_ns)
        reason = (
            "pinned"
            if req.feed or req.version is not None
            else "preferred"
            if preferred
            else "only matching feed"
        )
        result.append(Segment(window, selected, gap or reason, gap))
    # Daily selection must never splice two volume definitions across days.
    feeds = {s.selected.feed for s in result if s.selected is not None and not s.gap}
    if feeds.intersection({SUMMARY_DAILY, MINI}) and len(feeds) > 1:
        raise ValueError("pin one equity dataset for the entire window")
    return Plan(req, tuple(result))


def coverage(plan: Plan):
    return tuple(s for s in plan.segments if s.gap is not None)


def plan_backfill(plan: Plan):
    """Describe work only. Purchase, restoration and collection are independent."""
    return tuple(
        (
            s.window.day,
            "restore"
            if s.gap == "restore_archive"
            else "request_backfill"
            if s.gap == "retryable_missing"
            and not (
                plan.request.asset in EQUITIES
                and plan.request.feed in (TRADES, SEED, *FROZEN_STOCKS)
            )
            else "review",
            s.gap,
        )
        for s in coverage(plan)
    )


def verify(
    plan: Plan, access: Iterable[Access], *, checked_ns: int
) -> tuple[Candidate, ...]:
    items = tuple(s.selected for s in plan.segments if s.selected is not None)
    if coverage(plan) or len(items) != len(plan.segments):
        raise ValueError("unresolved partition gaps")
    check = resolve(
        plan.request,
        items,
        access,
        checked_ns=checked_ns,
        windows=(s.window for s in plan.segments),
    )
    if coverage(check) or tuple(s.selected for s in check.segments) != items:
        raise ValueError("partition authorization or identity changed")
    return items


@dataclass(frozen=True)
class Progress:
    feed: Feed
    key: str
    day: date
    collected_ns: int
    archive_receipt: str | None
    research_snapshot: ObjectRef | None


def progress(plan: Plan):
    """No legacy product aggregation, statistical cleaning or inferred publication."""
    return tuple(
        Progress(
            item.feed,
            item.key,
            item.window.day,
            item.recorded_ns,
            item.receipt,
            item.snapshot,
        )
        for seg in plan.segments
        if seg.gap in (None, "restore_archive") and (item := seg.selected) is not None
    )


def read_synthetic(
    plan: Plan,
    access: Iterable[Access],
    payloads: Mapping[ObjectRef, bytes],
    *,
    checked_ns: int,
):
    """Only explicit memory fixtures. Never invoke a provider adapter or parse remote data."""
    items = verify(plan, access, checked_ns=checked_ns)
    if any(not item.synthetic for item in items):
        raise ValueError("synthetic adapter refuses production inputs")
    result = []
    for item in items:
        payload = payloads[item.ref]
        item.ref.verify_bytes(payload)
        result.append((item, payload))
    return tuple(result)
