"""Resolve a data domain to an approved, immutable development object.

Only the operator may choose the transport. The HTTP reader uses the private
local mirror and cannot pass a path, URL, object name or execution venue.
"""

from __future__ import annotations

from dataclasses import asdict, dataclass, replace
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from functools import lru_cache
from itertools import pairwise
from pathlib import Path
import re
import time

from ...core.market_identity import Asset
from ...core.object_ref import ObjectRef
from ...data_layer.research_drive_snapshot import (
    LocalDirectoryTransport,
    RESEARCH_SNAPSHOT_INDEX_SCHEMA,
    _enforce_license_gate,
    _extract_event_ts_ns,
    _extract_symbol_and_root,
    _resolve_pinned_manifest,
    _manifest_relpath_for_ref,
    pull_research_partitions,
)
from ...domain.strategy_lab import _ohlc, _text
from ..lab_files import Refused, decode, digest
from . import option_observations
from .cleaning import read_cleaning
from ..strategy_library import _private

DAY = 86_400_000_000_000
SECOND = 1_000_000_000
MINUTE = 60 * SECOND
CONTINUOUS = ("UTC", "24/7", "24x7")
US_SESSIONS = ("XNYS", "XNAS", "NASDAQ", "NYSE")
EXCHANGES = (*US_SESSIONS, "CMES")
EPOCH = date(1970, 1, 1)
INDEX = "research-dataset-index.v1.json"
PRICE = {
    "open": "open_px",
    "high": "high_px",
    "low": "low_px",
    "close": "close_px",
    "volume": "volume_qty",
}
BAR_METADATA = (
    "adjustment_basis",
    "calendar",
    "corporate_action_revision",
    "gap_status",
    "timezone",
)
CLOCKS = ("public", "recorded")
LARGE_BYTES = 128 * 1024**2
LARGE_ROWS = 500_000


# Only the optional price overlay may degrade on input errors. An archive
# integrity failure or a new calculation still goes through the strict path.
INPUT_ERRORS = (
    Refused,
    OSError,
    ValueError,
    TypeError,
    KeyError,
    AttributeError,
    ArithmeticError,
    IndexError,
    RecursionError,
)


class SourceUnavailable(ValueError):
    """No unique local source can reproduce this input."""


class EmptySlice(ValueError):
    """A verified read found no visible observations for the requested slice."""


def require(ok, message):
    if not ok:
        raise ValueError(message)


def day_ns(s: str) -> int:
    d = date.fromisoformat(s)
    require(d.isoformat() == s, "expected a UTC calendar date YYYY-MM-DD")
    return (d - EPOCH).days * DAY


def utc(ns: int) -> str:
    seconds, digits = divmod(ns, SECOND)
    return (
        datetime.fromtimestamp(seconds, UTC).strftime("%Y-%m-%dT%H:%M:%S")
        + f".{digits:09d}Z"
    )


def parse_utc(s: str) -> int:
    m = re.fullmatch(r"(\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d)(?:\.(\d{1,9}))?Z", s)
    if not m:
        raise ValueError("as_of must be an exact UTC instant ending in Z")
    d = datetime.fromisoformat(m[1])
    return (
        day_ns(s[:10])
        + (d.hour * 3600 + d.minute * 60 + d.second) * SECOND
        + int((m[2] or "").ljust(9, "0"))
    )


def local(root: Path):
    dev = root / "dev"
    _private(dev, directory=True)
    return LocalDirectoryTransport(dev, create=False)


def entries(transport):
    idx = decode(transport.get_bytes(INDEX, max_bytes=16 * 1024**2))
    require(
        idx["schema"] == RESEARCH_SNAPSHOT_INDEX_SCHEMA
        and isinstance(idx["datasets"], dict),
        "invalid development index",
    )
    for key, entry in idx["datasets"].items():
        ref = ObjectRef.from_dict(entry["ref"])
        require(
            key == f"{ref.kind}:{ref.id}:{ref.version_key}"
            and entry["visibility_partition"] == "dev"
            and entry["object_digest"] == ref.digest,
            "invalid or non-development index entry",
        )
        yield ref, entry


def verified(transport, ref, entry):
    require(
        entry["manifest_relpath"]
        == _manifest_relpath_for_ref(ref.kind, ref.id, ref.version),
        "unexpected manifest location",
    )
    manifest = _resolve_pinned_manifest(transport, ref)
    env = manifest.envelope
    now = time.time_ns()
    require(
        manifest.manifest_digest == entry["manifest_digest"]
        and env.license.to_dict() == entry["license_flags"]
        and env.visibility_partition == "dev"
        and env.review_state == "approved"
        and env.quality_status == "verified"
        and env.as_of_ns <= env.created_at_ns <= now
        and all(p.visibility_partition == "dev" for p in manifest.partitions),
        "require current verified, approved development data with consistent index and manifest",
    )
    _enforce_license_gate(
        object_kind=ref.kind,
        object_id=ref.id,
        version=ref.version,
        license_policy=env.license,
        visibility_partition="dev",
        export_target=venue(transport),
        at_ns=now,
        review_state=env.review_state,
    )
    return manifest


def venue(transport):
    return (
        "local_worker"
        if isinstance(transport, LocalDirectoryTransport)
        else "research_node_cross_device"
    )


def available_parts(manifest, entry):
    """The local index commits a subset atomically. Never rewrite the signed manifest."""
    ids = entry.get("local_partitions")
    if "local_partitions" not in entry:
        return manifest.partitions
    require(
        isinstance(ids, list)
        and ids
        and all(isinstance(x, str) for x in ids)
        and ids == sorted(set(ids)),
        "invalid local partition coverage",
    )
    wanted = set(ids)
    result = [p for p in manifest.partitions if p.partition_id in wanted]
    require(len(result) == len(ids), "unknown local partition")
    return result


def _catalog_symbol(kind, symbol):
    """The partition index uppercases search keys, but market requests use typed IDs."""
    if kind == "dataset_bars" and symbol.count(":") == 2:
        asset, name, venue = symbol.split(":")
        try:
            return Asset(asset.lower(), name, venue).id
        except ValueError:
            pass  # Preserve unrelated publisher identities verbatim.
    return symbol


def _market_option_root(domain, instrument):
    if (
        domain.startswith("feeds/market/")
        and instrument.startswith("option:")
        and instrument.count(":") == 2
    ):
        return Asset.parse(instrument).symbol
    return None


def matches_instrument(entry, instrument):
    """Match catalogued IDs or the exact option root returned by a market delivery."""
    symbols = entry["instruments"]
    target = instrument.upper()
    if target in map(str.upper, symbols):
        return True
    if entry["kind"] != "dataset_options" or not re.fullmatch(
        r"feeds/market/[0-9a-f]{64}", entry["domain"]
    ):
        return not symbols
    if not _market_option_root(entry["domain"], instrument):
        return False
    # The local index stores contracts. Require the entire typed root followed
    # by expiry, strike and right, never a symbol prefix or listing root alone.
    for key in symbols:
        parts = key.upper().rsplit(":", 3)
        if len(parts) == 4 and parts[0] == target and all(parts[1:]):
            return True
    return False


def datasets(transport):
    out = []
    for ref, entry in entries(transport):
        lic = entry["license_flags"]
        if (
            lic.get("revoked")
            or not lic.get("derive_allowed")
            or (
                lic.get("expires_at_ns") is not None
                and lic["expires_at_ns"] <= time.time_ns()
            )
            or (venue(transport) != "local_worker" and not lic.get("cross_device"))
        ):
            continue
        m = verified(transport, ref, entry)
        parts = available_parts(m, entry)
        out.append(
            dict(
                domain=ref.id,
                kind=ref.kind,
                version=ref.version,
                digest=ref.digest,
                frequency=m.frequency,
                fields=[c.name for c in m.columns],
                rows=sum(p.row_count for p in parts),
                bytes=sum(p.size_bytes for p in parts),
                partial=len(parts) != len(m.partitions),
                partitions=len(parts),
                object_partitions=len(m.partitions),
                instruments=sorted(
                    {
                        _catalog_symbol(ref.kind, s)
                        for p in parts
                        for s in m.partition_details[p.partition_id].symbols
                    }
                ),
                as_of=utc(m.envelope.as_of_ns),
                start=utc(min(p.start_ts_ns for p in parts))[:10],
                end=utc(max(p.end_ts_ns for p in parts))[:10],
                source=m.envelope.source,
                topics=list(m.envelope.topics),
                **option_observations.catalog(m),
                gaps=dict(m.gap_summary),
                manifest=m.manifest_digest,
                quality=m.envelope.quality_status,
                review=m.envelope.review_state,
                license_id=m.envelope.license.license_id,
                display_allowed=lic["display_allowed"],
                cross_device=lic["cross_device"],
                expires_at=utc(lic["expires_at_ns"])
                if lic["expires_at_ns"] is not None
                else None,
                hosted_colab=lic["hosted_colab"] and lic["cross_device"],
            )
        )
    return out


@dataclass(frozen=True)
class Source:
    """A logical data requirement. Omit version only in an unambiguous catalog."""

    domain: str
    instrument: str
    start: str
    end: str
    version: str | int | None = None
    frequency: str | None = "1d"
    clock: str = "recorded"
    fields: tuple[str, ...] = ()
    digest: str | None = None
    as_of: str | None = None
    kind: str | None = None
    max_age_days: int | None = None
    cleaning_sha256: str | None = None
    max_age_seconds: int | None = None

    def __post_init__(self):
        require(0 <= day_ns(self.start) <= day_ns(self.end), "invalid UTC date range")
        require(self.clock in CLOCKS, "clock must be public or recorded")
        require(
            isinstance(self.instrument, str)
            and self.instrument.strip() == self.instrument
            and 0 < len(self.instrument) <= 128,
            "specify an exact instrument or series",
        )
        require(
            isinstance(self.fields, (list, tuple))
            and len(set(self.fields)) == len(self.fields),
            "duplicate fields",
        )
        require(
            self.max_age_days is None
            or (type(self.max_age_days) is int and self.max_age_days >= 0),
            "invalid max_age_days",
        )
        require(
            self.max_age_seconds is None
            or (
                self.max_age_days is None
                and type(self.max_age_seconds) is int
                and self.max_age_seconds >= 0
            ),
            "use a single nonnegative age limit in days or seconds",
        )
        object.__setattr__(self, "fields", tuple(self.fields))


@dataclass(frozen=True)
class Demand:
    """Explicit request for a verified market delivery, never an inferred missing-source fallback."""

    instrument_id: str
    start_date: str
    end_date: str
    frequency: str = "1d"
    priority: int = 1
    ttl: int = 86400
    max_age_days: int | None = None
    max_age_seconds: int | None = None

    def __post_init__(self):
        from ..research.data_request import MarketRequest

        now = int(time.time())
        require(type(self.ttl) is int, "invalid request lifetime")
        MarketRequest(
            self.start_date,
            self.end_date,
            [dict(instrument_id=self.instrument_id, frequency=self.frequency)],
            now,
            now + self.ttl,
            self.priority,
        )
        require(
            self.max_age_days is None
            or type(self.max_age_days) is int
            and self.max_age_days >= 0,
            "invalid age in days",
        )
        require(
            self.max_age_seconds is None
            or self.max_age_days is None
            and type(self.max_age_seconds) is int
            and self.max_age_seconds >= 0,
            "use one valid age limit",
        )

    def options(self):
        return {
            key: getattr(self, key)
            for key in (
                "instrument_id",
                "start_date",
                "end_date",
                "frequency",
                "priority",
                "ttl",
            )
        }


class Query:
    """Point-in-time, exact-identity slice. Every read rechecks the current license."""

    def __init__(self, transport, request: Source):
        self.transport = transport
        matches = [
            (ref, e)
            for ref, e in entries(transport)
            if ref.id == request.domain
            and (request.version is None or request.version == ref.version)
            and (request.kind is None or request.kind == ref.kind)
            and (request.digest is None or request.digest == ref.digest)
        ]
        if len(matches) != 1:
            raise SourceUnavailable(
                "data domain missing or ambiguous, provide kind, exact version and digest"
            )
        self.ref, entry = matches[0]
        self.manifest = verified(transport, self.ref, entry)
        m = self.manifest
        self.cleaning = None
        if request.cleaning_sha256 is not None:
            self.cleaning = read_cleaning(transport, m)
            require(
                self.cleaning and digest(self.cleaning) == request.cleaning_sha256,
                "missing or changed cleaning evidence",
            )
        require(
            request.frequency is None or m.frequency == request.frequency,
            "data frequency mismatch",
        )
        self.at = (
            m.envelope.as_of_ns if request.as_of is None else parse_utc(request.as_of)
        )
        require(
            0 < self.at <= m.envelope.as_of_ns,
            "as_of is beyond the approved data cutoff",
        )
        self.start = day_ns(request.start)
        self.end = min(self.at, day_ns(request.end) + DAY - 1)
        require(self.start <= self.end, "no visible time range")
        all_names = tuple(c.name for c in m.columns)
        self.fields = (
            tuple(PRICE.get(k, k) if k not in all_names else k for k in request.fields)
            or all_names
        )
        require(
            len(set(self.fields)) == len(self.fields)
            and set(self.fields) <= set(all_names),
            "unknown or duplicate projection field",
        )
        self.request = replace(
            request,
            version=self.ref.version,
            kind=self.ref.kind,
            digest=self.ref.digest,
            as_of=utc(self.at),
            frequency=m.frequency,
            fields=self.fields,
        )

        if "local_partitions" in entry:
            available = {p.partition_id for p in available_parts(m, entry)}
            require(
                all(p.partition_id in available for p in self.partitions()),
                "missing local partitions; mirror this slice first",
            )

    def pin(self):
        kwargs = asdict(self.request)
        if self.request.max_age_seconds is None:
            kwargs.pop("max_age_seconds")
        if self.request.cleaning_sha256 is None:
            kwargs.pop("cleaning_sha256")
        return {
            **kwargs,
            "fields": list(self.fields),
            "manifest": self.manifest.manifest_digest,
        }

    def may_display_close(self):
        """Call only on a freshly verified query for the actual benchmark."""
        return (
            self.ref.kind == "dataset_bars"
            and "close_px" in self.fields
            and self.manifest.envelope.license.allows_target(
                "display", at_ns=time.time_ns()
            )
        )

    def recheck(self):
        fresh = Query(self.transport, self.request)
        require(self.pin() == fresh.pin(), "manifest changed after resolution")
        return fresh

    def _option_root(self):
        return _market_option_root(self.ref.id, self.request.instrument)

    def partitions(self):
        """Use the same time and listing-root pruning as pull_research_partitions."""
        symbol = self.request.instrument.upper()
        for p in self.manifest.partitions:
            if p.end_ts_ns < self.start or self.end < p.start_ts_ns:
                continue
            detail = self.manifest.partition_details[p.partition_id]
            roots = (
                detail.listing_roots
                if self.ref.kind in ("dataset_bars", "factor_panel")
                else {s.split(".", 1)[0] for s in detail.symbols}
            )
            if (
                not detail.symbols
                or symbol in detail.symbols
                or symbol in roots
                or self._option_root() in detail.listing_roots
            ):
                yield p

    def estimate(self) -> dict:
        """Compressed partition bytes before local cache hits, excluding metadata."""
        m = self.manifest
        parts = list(self.partitions())
        rows = sum(p.row_count for p in parts)
        size = sum(p.size_bytes for p in parts)
        big = size > LARGE_BYTES or rows > LARGE_ROWS
        lic = m.envelope.license
        hosted = lic.hosted_colab and lic.cross_device and lic.is_active(time.time_ns())
        return dict(
            rows=rows,
            row_basis="partition_scan_upper_bound",
            bytes=size,
            first_transfer_bytes=size,
            full_object_bytes=sum(p.size_bytes for p in m.partitions),
            partitions=len(parts),
            recommended_venue=("hosted_colab" if hosted else "narrow_slice")
            if big
            else "local_worker",
            reasons=(["large candidate partitions"] if big else [])
            + (["no hosted permission"] if not hosted else []),
        )

    def _read(self, fields):
        self.recheck()
        names = {c.name for c in self.manifest.columns}
        internal = {
            "recorded_ts_ns",
            "first_available_ts_ns",
            "exchange_ts_ns",
            "release_ts_ns",
            "instrument_id",
            "series_id",
            "underlying_id",
            "gap_status",
        } & names
        require(
            {"first_available_ts_ns", "recorded_ts_ns"} <= internal,
            "missing availability clock",
        )
        root = self._option_root()
        result = pull_research_partitions(
            self.transport,
            self.ref,
            execution_venue=venue(self.transport),
            at_ns=time.time_ns(),
            columns=sorted(set(fields) | internal),
            start_ns=self.start,
            end_ns=self.end,
            symbols=None if root else [self.request.instrument],
            option_roots=[root] if root else None,
        )
        require(
            result.manifest_digest == self.manifest.manifest_digest,
            "manifest changed during read",
        )
        out = []
        for r in result.rows:
            actual = _extract_symbol_and_root(r)[0]
            target = self.request.instrument.upper()
            if actual != target and not (
                self._option_root() and actual and actual.startswith(target + ":")
            ):
                continue
            t = _extract_event_ts_ns(r)
            first, recorded = r["first_available_ts_ns"], r["recorded_ts_ns"]
            require(
                t <= first <= recorded <= self.manifest.envelope.created_at_ns,
                "inconsistent observation clocks",
            )
            stamp = first if self.request.clock == "public" else recorded
            if stamp <= self.at:
                out.append((t, stamp, r))
        if not out:
            self.recheck()
            raise EmptySlice(
                "no visible observations for the exact identity, time range and clock"
            )
        return sorted(out, key=lambda x: (x[0], x[1]))

    def rows(self):
        return [{k: r[k] for k in self.fields} for _, _, r in self._read(self.fields)]

    def option_observations(self, fields):
        """Read only named native measurements and the projected contract and clocks."""
        return option_observations.observations(self, fields)

    def sessions(self, *, audit=None, facts=None, minute=False, observations=False):
        """Default binding remains daily. Research must explicitly opt in to another clock."""
        rows = self._session_rows(minute=minute, observations=observations)
        return self._checked_sessions(
            rows, minute=minute, observations=observations, facts=facts, audit=audit
        )

    def _session_rows(self, *, minute, observations, fields=()):
        require(type(minute) is bool and type(observations) is bool, "invalid bar mode")
        require(
            self.ref.kind == "dataset_bars"
            and self.manifest.frequency == ("1m" if minute else "1d"),
            "expected a matching OHLCV development stream",
        )
        require(
            set(PRICE.values()) <= set(self.fields), "bar evaluation requires OHLCV"
        )
        return self._read(set(PRICE.values()).union(BAR_METADATA, fields))

    def _checked_sessions(self, rows, *, minute, observations, facts, audit=None):
        """Share bar and calendar checks with a received market slice."""
        index_series = _catalog_symbol(
            self.ref.kind, self.request.instrument
        ).startswith("index:")
        basis = None
        previous = None
        result = []
        late = 0
        for i, (stamp, visible, r) in enumerate(rows):
            current = tuple(r[k] for k in BAR_METADATA)
            if basis is None:
                basis = current
            require(
                current == basis and r["gap_status"] == "bar",
                "data gap, changed calendar or adjustment revision",
            )
            require(
                all(
                    (isinstance(r[k], Decimal) and r[k].is_finite())
                    or (k == "volume_qty" and r[k] is None and index_series)
                    for k in PRICE.values()
                )
                and (r["volume_qty"] is None or r["volume_qty"] >= 0),
                "incomplete bar",
            )
            day = utc(stamp) if minute else utc(stamp)[:10]
            bar = {"date": day, **{k: _text(r[v]) for k, v in PRICE.items()}}
            _ohlc(bar, previous, minute=minute)
            # A backfill after the next executable open is descriptive only.
            if visible > stamp:
                if minute and r["calendar"] in EXCHANGES:
                    # A Sunday evening future belongs to Monday's trade date.
                    # Only an actual session close can have a break before the next bar.
                    window = _exchange_window(day[:10], r["calendar"])
                    timely = (
                        window is not None
                        and stamp == window[0]
                        and visible < window[1]
                    )
                elif minute:
                    timely = i + 1 < len(rows) and visible < rows[i + 1][0] - MINUTE
                else:
                    timely = visible < next_open(day, r["calendar"])
                late += int(not timely)
                require(
                    observations or timely,
                    "observation arrived too late for next open; recorded replay cannot use backfills",
                )
            if previous and not minute:
                require(
                    day_ns(day) - day_ns(previous) <= 7 * DAY,
                    "unexpected gap between daily observations",
                )
                if r["calendar"] in ("24x7", "24/7", "UTC"):
                    require(
                        day_ns(day) - day_ns(previous) == DAY,
                        "missing continuous-market day",
                    )
            if audit is not None:
                audit.append((stamp, stamp, visible, r["recorded_ts_ns"]))
            result.append((stamp, visible, bar))
            previous = day
        calendar = rows[0][2]["calendar"]
        annual = 365 if calendar in CONTINUOUS else 252
        if minute:
            annual = _minute_grid(result, calendar, self.end)
        elif calendar in EXCHANGES:
            # Missing trading dates would shift every forward label that spans them.
            first, last = result[0][2]["date"], result[-1][2]["date"]
            spans = _exchange_sessions(
                calendar, date.fromisoformat(first), date.fromisoformat(last)
            )
            require(
                [s.day.isoformat() for s in spans] == [b["date"] for _, _, b in result],
                "missing or invalid exchange session",
            )
            require(
                all(
                    span.closes == t
                    for span, (t, _, _) in zip(spans, result, strict=True)
                ),
                "daily bar timestamp must be the actual exchange session close",
            )
        if facts is not None:
            facts.update(
                late_for_next_open=late,
                calendar=calendar,
                annual_periods=annual,
                adjustment_basis=rows[0][2]["adjustment_basis"],
                revision=rows[0][2]["corporate_action_revision"],
            )
        return result

    def bars(self, *, minute=False):
        return [b for _, _, b in self.sessions(minute=minute)]


def _minute_grid(rows, calendar, cutoff):
    stamps = [stamp for stamp, _, _ in rows]
    if calendar in CONTINUOUS:
        require(
            stamps[0] % MINUTE in (0, MINUTE - 1)
            and all(b - a == MINUTE for a, b in zip(stamps, stamps[1:])),
            "missing or invalid continuous-market minute",
        )
        return 365 * 24 * 60
    first, last = (date.fromisoformat(utc(v)[:10]) for v in (stamps[0], stamps[-1]))
    if calendar in US_SESSIONS:
        annual = 252 * 390
        lower, upper = 0, cutoff
    elif calendar == "CMES":
        # A CME trade date can open on the previous UTC day.
        last += timedelta(days=1)
        annual = 252 * 23 * 60
        lower, upper = stamps[0], stamps[-1]
    else:
        raise ValueError("unrecognized minute calendar")
    grid = (
        v
        for session in _exchange_sessions(calendar, first, last)
        for v in range(session.opens + MINUTE, session.closes + 1, MINUTE)
        if lower <= v <= upper
    )
    require(
        all(next(grid, None) == stamp for stamp in stamps) and next(grid, None) is None,
        "missing minute or bar outside the exchange session",
    )
    return annual


def _exchange_sessions(calendar, first, last):
    from ...data_layer.history_partitions import sessions, futures_days, futures_session

    if calendar == "CMES":
        return [futures_session(d) for d in futures_days(first, last)]
    require(calendar in US_SESSIONS, "unrecognized exchange calendar")
    return sessions(first, last)


@lru_cache(maxsize=32)
def _openings(calendar, year):
    """Include the next year so year-end, holidays and DST use the exchange calendar."""
    spans = _exchange_sessions(
        calendar, date(year, 1, 1), date(min(year + 1, 2100), 12, 31)
    )
    return {
        current.day.isoformat(): (current.closes, following.opens)
        for current, following in pairwise(spans)
        if current.day.year == year
    }


def _exchange_window(day, calendar):
    return _openings(calendar, int(day[:4])).get(day)


def next_open(day, calendar):
    if calendar in EXCHANGES:
        window = _exchange_window(day, calendar)
        if window is None:
            raise ValueError("missing exchange session or next opening")
        return window[1]
    return day_ns(day) + DAY


def from_pin(transport, pin):
    fields = dict(pin)
    sha = fields.pop("manifest")
    result = Query(transport, Source(**fields))
    require(result.manifest.manifest_digest == sha, "pinned manifest no longer matches")
    return result
