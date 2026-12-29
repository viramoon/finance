"""Bind reviewed local partitions once, then read at each decision's own clock."""

from collections.abc import Sequence
from dataclasses import dataclass, fields, KW_ONLY, replace
from datetime import date
from decimal import Decimal
import hashlib
import json
import re
from time import time_ns
from types import MappingProxyType

from ..core.epoch import EPOCH, unix_nanos
from ..core.object_ref import LicensePolicy, ObjectRef
from ..core.portfolio_contracts import UniverseSnapshot
from ..core.research_dataset import RESEARCH_DATASET_SCHEMA, visible_ts_ns
from ..core.research_errors import ResearchError
from .session_calendar import ID, LATEST, immutable_lineage, nyse

RAW = "raw_unadjusted"
REVIEWED = "cash_dividends_excluded_split_free_reviewed"


@dataclass(frozen=True)
class DailyQuote:
    session: date
    close_ns: int
    available_ns: int
    recorded_ns: int | None
    open: Decimal | None
    high: Decimal | None
    low: Decimal | None
    close: Decimal | None
    volume: Decimal | None


@dataclass(frozen=True)
class RatePoint:
    observation_date: date
    available_ns: int
    recorded_ns: int | None
    rate: Decimal


@dataclass(frozen=True)
class FrozenSeries:
    role: str
    instrument_id: str
    asset_type: str
    source: str
    version: int | str
    rows: tuple[DailyQuote | RatePoint, ...]
    _: KW_ONLY
    currency: str = "USD"
    price_basis: str = RAW
    corporate_actions: str = REVIEWED
    license_id: str = "synthetic"
    authorized: bool = True
    sparse: bool = False
    license_policy: LicensePolicy | None = None
    partition_sha256: str | None = None
    data_kind: str = "fixture"
    source_sha256: str | None = None
    manifest_sha256: str | None = None

    def __post_init__(self):
        object.__setattr__(self, "rows", tuple(self.rows))


def _digest(value):
    raw = json.dumps(
        value, default=str, sort_keys=True, separators=(",", ":"), allow_nan=False
    )
    return hashlib.sha256(raw.encode()).hexdigest()


def _license(item):
    policy = item.license_policy or LicensePolicy(
        item.license_id, False, False, False, True
    )
    if (
        item.authorized is not True
        or policy.license_id != item.license_id
        or not policy.allows_target("local", at_ns=time_ns())
    ):
        raise ResearchError(
            "license_denied", "Local research permission expired or revoked"
        )
    return policy


def _identity(item):
    if (
        not isinstance(item.source, str)
        or item.data_kind not in {"fixture", "historical", "strategy_snapshot"}
        or len(item.source) > (256 if item.data_kind == "strategy_snapshot" else 160)
        or not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9 ._()@/-]*", item.source)
        or not immutable_lineage(item.source)
        or (isinstance(item.version, str) and not immutable_lineage(item.version))
        or type(item.sparse) is not bool
        or item.currency != "USD"
    ):
        raise ResearchError(
            "invalid_source",
            "Expected an approved USD dataset and a safe lineage label",
        )
    key = item.instrument_id
    if item.role == "risk_free":
        if (
            item.asset_type != "rate"
            or item.price_basis not in ("annual", "daily")
            or item.corporate_actions != "none"
            or not re.fullmatch(r"[a-zA-Z0-9][a-zA-Z0-9._-]{0,63}", key)
        ):
            raise ResearchError(
                "invalid_risk_free", "Expected a daily or annual rate series"
            )
    else:
        if item.role not in ("asset", "benchmark") or not (
            (item.asset_type in ("stock", "etf") and ID.fullmatch(key))
            or (
                item.role == "benchmark"
                and item.asset_type == "index"
                and re.fullmatch(r"[A-Z][A-Z0-9-]{0,15}\.INDEX", key)
            )
        ):
            raise ResearchError(
                "invalid_instrument",
                "Expected an XNYS USD stock or ETF, or an independent benchmark index",
            )
        if item.price_basis != RAW or item.corporate_actions != REVIEWED:
            raise ResearchError(
                "invalid_source", "Require reviewed raw, split-free observations"
            )
    for digest in (item.partition_sha256, item.source_sha256, item.manifest_sha256):
        if digest is not None and not re.fullmatch("[a-f0-9]{64}", digest):
            raise ResearchError("invalid_source", "Invalid input digest")


def _day(row):
    return row.session if isinstance(row, DailyQuote) else row.observation_date


def _visible(row, clock):
    if row.recorded_ns is None:
        if clock == "recorded":
            raise ResearchError(
                "missing_recorded", "Recorded replay requires first receipt evidence"
            )
        return unix_nanos(row.available_ns)
    return visible_ts_ns(row.available_ns, row.recorded_ns, clock)


def _bounded(value):
    # Bound exact conversion work before constructing powers of ten.
    return (
        isinstance(value, Decimal)
        and value.is_finite()
        and -64 <= value.adjusted() <= 64
        and len(value.as_tuple().digits) <= 128
    )


def _check_row(row, item, closes):
    if item.role == "risk_free":
        if (
            not isinstance(row, RatePoint)
            or type(row.observation_date) is not date
            or row.observation_date < EPOCH
            or row.available_ns // 86_400_000_000_000
            < (row.observation_date - EPOCH).days
            or not _bounded(row.rate)
            or row.rate <= -1
        ):
            raise ResearchError(
                "invalid_risk_free", "Invalid observation or exact risk-free rate"
            )
        return
    if (
        not isinstance(row, DailyQuote)
        or type(row.session) is not date
        or unix_nanos(row.close_ns) != closes.get(row.session)
        or row.available_ns < row.close_ns
        or (row.recorded_ns is not None and row.recorded_ns < row.close_ns)
    ):
        raise ResearchError(
            "invalid_bar", "Daily quote must close on the official XNYS clock"
        )
    values = (row.open, row.high, row.low, row.close, row.volume)
    if all(v is None for v in values) and item.sparse:
        return
    if (
        item.asset_type == "index"
        and row.close is not None
        and all(v is None for v in (row.open, row.high, row.low, row.volume))
    ):
        if _bounded(row.close) and row.close > 0:
            return
        raise ResearchError("invalid_bar", "Invalid benchmark close")
    if any(not _bounded(v) for v in values):
        raise ResearchError("invalid_bar", "Expected complete, finite, exact OHLCV")
    opening, high, low, close, volume = (v for v in values if isinstance(v, Decimal))
    if not (
        0 < low <= min(opening, close) <= max(opening, close) <= high
        and volume >= 0
        and volume == volume.to_integral_value()
    ):
        raise ResearchError("invalid_bar", "Invalid OHLC or whole-share volume")
    if item.asset_type != "index" and any(
        v.as_integer_ratio()[1] > 100 or 100 % v.as_integer_ratio()[1]
        for v in (opening, high, low, close)
    ):
        raise ResearchError("invalid_bar", "Require exact USD cents")


def _index(item, closes, clock, frozen):
    rows = {}
    seen = set()
    for row in item.rows:
        _check_row(row, item, closes)
        visible = _visible(row, clock)
        day = _day(row)
        key = (day, row.available_ns, row.recorded_ns)
        if key in seen:
            raise ResearchError("invalid_source", "Ambiguous revision in pinned input")
        seen.add(key)
        # A revision captured after freezing cannot enter even public replay.
        if max(row.available_ns, row.recorded_ns or 0) <= frozen:
            rows.setdefault(day, []).append((visible, row))
    for revisions in rows.values():
        revisions.sort(
            key=lambda pair: (pair[1].available_ns, pair[1].recorded_ns or 0)
        )
    return rows


def _binding(item):
    content = _digest(
        [[getattr(row, f.name) for f in fields(row)] for row in item.rows]
    )
    rate = item.role == "risk_free"
    binding = {
        "role": item.role,
        "instrument_id": item.instrument_id,
        "asset_type": item.asset_type,
        "channel": "risk_free" if rate else "bars",
        "frequency": "1d",
        "currency": item.currency,
        "source": item.source,
        "data_kind": item.data_kind,
        "price_basis": item.price_basis,
        "corporate_actions": item.corporate_actions,
        "license": _license(item).to_dict(),
        "sparse": item.sparse,
        "partition_sha256": item.partition_sha256 or content,
        "observations_sha256": content,
        "rows": len(item.rows),
    }
    if item.source_sha256 is not None:
        binding["source_sha256"] = item.source_sha256
    if item.manifest_sha256 is not None:
        binding["manifest_sha256"] = item.manifest_sha256
    ref = ObjectRef(
        "dataset_macro" if rate else "dataset_bars",
        f"replay/{item.role}/{item.instrument_id.lower()}/{_digest(item.source)[:16]}/{binding['partition_sha256']}",
        item.version,
        "sha256:" + _digest(binding),
    )
    return {**binding, "ref": ref.to_dict()}


def _session_calendar(first, last):
    schedule = nyse().schedule.loc[str(first) : str(last)]
    closes = {}
    clocks = []
    for label, opening, closing in zip(
        schedule.index, schedule["open"], schedule["close"], strict=True
    ):
        day = label.date()
        closes[day] = unix_nanos(closing.value)
        clocks.append((str(day), str(unix_nanos(opening.value)), str(closes[day])))
    return closes, _digest(clocks)


@dataclass(frozen=True)
class MembershipBinding:
    """Pin the effective members of a configured snapshot, including warmup."""

    reference: str
    sha256: str

    @classmethod
    def from_snapshots(cls, reference, snapshots):
        return cls(
            reference,
            _digest(
                sorted(
                    (str(row.date), str(row.available_ts), sorted(row.members))
                    for row in snapshots
                )
            ),
        )


@dataclass(frozen=True, init=False)
class ReplaySession:
    """No paths, credentials, provider selection, fetches or mutable catalog handles."""

    start: date
    end: date
    history_start: date
    visibility: str
    frozen_ns: int
    _inputs: MappingProxyType
    _rows: MappingProxyType
    _closes: MappingProxyType
    _manifest: str
    _sessions_sha256: str
    membership: MembershipBinding | None

    def __init__(
        self,
        series: Sequence[FrozenSeries],
        start: date,
        end: date,
        *,
        visibility="public",
        frozen_ns=None,
        history_start=None,
        expected=None,
        membership: MembershipBinding | None = None,
    ):
        now = time_ns()
        history_start = start if history_start is None else history_start
        if (
            any(type(d) is not date for d in (history_start, start, end))
            or not EPOCH <= history_start <= start <= end <= LATEST
        ):
            raise ResearchError("invalid_date", "Invalid replay or warmup interval")
        if visibility not in ("public", "recorded") or not series:
            raise ResearchError(
                "unbound_input", "Select an explicit clock and bind the required inputs"
            )
        closes, calendar_digest = _session_calendar(history_start, end)
        if not closes or max(closes) < start:
            raise ResearchError("no_data", "No XNYS sessions in requested interval")
        inputs = {}
        indexes = {}
        try:
            for item in series:
                _identity(item)
                key = (item.role, item.instrument_id)
                if key in inputs or (
                    item.role == "risk_free"
                    and any(k[0] == "risk_free" for k in inputs)
                ):
                    raise ResearchError(
                        "invalid_source", "Duplicate role and instrument"
                    )
                inputs[key] = item
            if expected is not None and frozen_ns is None:
                frozen_ns = unix_nanos(expected.get("frozen_ns"))
            if frozen_ns is None:
                # Synthetic injections retain a reproducible evidence cutoff.
                # Future rows can never advance the clock past the start of this call.
                last_evidence = max(
                    (
                        max(r.available_ns, r.recorded_ns or 0)
                        for item in series
                        for r in item.rows
                    ),
                    default=0,
                )
                frozen_ns = min(now, last_evidence)
            if unix_nanos(frozen_ns) > now:
                raise ResearchError(
                    "binding_mismatch", "Replay freeze is in the future"
                )
            manifest = {
                "schema": "backtest-inputs.v1",
                "dataset_schema": RESEARCH_DATASET_SCHEMA,
                "calendar": "XNYS",
                "sessions_sha256": calendar_digest,
                "start": str(start),
                "end": str(end),
                "history_start": str(history_start),
                "visibility": visibility,
                "frozen_ns": frozen_ns,
                "inputs": [_binding(inputs[key]) for key in sorted(inputs)],
            }
            if membership is not None:
                manifest["universe_ref"] = membership.reference
                manifest["membership_sha256"] = membership.sha256
            encoded = json.dumps(manifest, sort_keys=True, separators=(",", ":"))
            if expected is not None and encoded != json.dumps(
                expected, sort_keys=True, separators=(",", ":")
            ):
                raise ResearchError(
                    "binding_mismatch", "Cannot replay with a different input manifest"
                )
            for key, item in inputs.items():
                index = _index(item, closes, visibility, frozen_ns)
                indexes[key] = MappingProxyType(
                    {day: tuple(revs) for day, revs in index.items()}
                )
        except ResearchError:
            raise
        except (ValueError, TypeError, AttributeError, ArithmeticError) as exc:
            raise ResearchError(
                "invalid_source", "Invalid immutable replay input"
            ) from exc
        for name, value in (
            ("start", start),
            ("end", end),
            ("history_start", history_start),
            ("visibility", visibility),
            ("frozen_ns", frozen_ns),
            ("_manifest", encoded),
            ("_sessions_sha256", calendar_digest),
            ("membership", membership),
            ("_inputs", MappingProxyType(inputs)),
            ("_rows", MappingProxyType(indexes)),
            ("_closes", MappingProxyType(closes)),
        ):
            object.__setattr__(self, name, value)
        for key, item in inputs.items():
            if item.role == "risk_free":
                if not indexes[key]:
                    raise ResearchError(
                        "missing_risk_free", "No rate observation at freeze"
                    )
            elif not item.sparse and (missing := self.coverage(*key)):
                raise ResearchError(
                    "missing_sessions",
                    f"Missing {key[0]} {key[1]} on {missing[0]} ({len(missing)} sessions)",
                )

    @property
    def manifest(self):
        return json.loads(self._manifest)

    def check_calendar(self):
        _, current = _session_calendar(self.history_start, self.end)
        if current != self._sessions_sha256:
            raise ResearchError(
                "binding_mismatch", "Replay calendar changed after binding"
            )

    def checked_universe(self, universe):
        """Use the exact snapshots checked against the manifest, including warmup."""
        if self.membership is None:
            return universe
        try:
            frozen = tuple(
                UniverseSnapshot(row.date, row.available_ts, tuple(row.members))
                for row in universe
            )
            actual = MembershipBinding.from_snapshots(self.membership.reference, frozen)
        except (AttributeError, TypeError, ValueError) as exc:
            raise ResearchError("binding_mismatch", "Invalid bound universe") from exc
        if actual != self.membership:
            raise ResearchError(
                "binding_mismatch", "Replay universe differs from binding"
            )
        return frozen

    def require(self, instruments, benchmark, use_rates, start, end):
        self.check_calendar()
        required = {("asset", instrument) for instrument in instruments}
        if benchmark is not None:
            required.add(("benchmark", benchmark))
        if use_rates:
            required.add(("risk_free", self.rates().instrument_id))
        if required != self._inputs.keys() or (start, end) != (self.start, self.end):
            raise ResearchError(
                "unbound_input",
                "Requested assets, benchmark, rate or dates differ from binding",
            )
        for item in self._inputs.values():
            _license(item)

    def _series(self, role, instrument_id):
        item = self._inputs.get((role, instrument_id))
        if item is None:
            raise ResearchError(
                "unbound_input", f"No binding for {role} {instrument_id}"
            )
        _license(item)
        return item

    def binding(self, role, instrument_id) -> FrozenSeries:
        """For data-layer composition only. Strategies receive time-filtered values."""
        return self._series(role, instrument_id)

    def at(self, role, instrument_id, day, as_of_ns, *, frequency="1d"):
        self._series(role, instrument_id)
        if frequency != "1d" or role == "risk_free":
            raise ResearchError(
                "invalid_parameters", "Expected a bound daily quote series"
            )
        cutoff = min(unix_nanos(as_of_ns), self.frozen_ns)
        revisions = self._rows[role, instrument_id].get(day, ())
        return next(
            (row for visible, row in reversed(revisions) if visible <= cutoff), None
        )

    def daily(self, role, instrument_id):
        """Engine timeline. Later corrections never overwrite earlier decisions."""
        item = self._series(role, instrument_id)
        return replace(
            item,
            rows=tuple(
                row
                for day, t in self._closes.items()
                if (row := self.at(role, instrument_id, day, t)) is not None
                and row.close is not None
            ),
        )

    def coverage(self, role, instrument_id):
        observed = {row.session for row in self.daily(role, instrument_id).rows}
        return tuple(day for day in self._closes if day not in observed)

    def rates(self):
        for (role, key), index in self._rows.items():
            if role == "risk_free":
                item = self._series(role, key)
                rates = []
                for day, revisions in sorted(index.items()):
                    if day > self.end:
                        continue
                    # A superseded observation that arrived last must not regress the rate.
                    previous = None
                    for visible, row in reversed(revisions):
                        if previous is None or visible < previous:
                            rates.append(replace(row, available_ns=visible))
                            previous = visible
                return replace(
                    item, rows=tuple(sorted(rates, key=lambda r: r.available_ns))
                )
        raise ResearchError(
            "missing_risk_free",
            "Bind a versioned rate series or explicitly select zero",
        )

    def with_rates(self, series):
        self.check_calendar()
        if series.role != "risk_free":
            raise ResearchError("invalid_risk_free", "Expected a rate binding")
        return ReplaySession(
            (*self._inputs.values(), series),
            self.start,
            self.end,
            history_start=self.history_start,
            visibility=self.visibility,
            frozen_ns=self.frozen_ns,
            membership=self.membership,
        )


def _partition(root, instrument_id, start, end, role, binding=None):
    from .research_catalog import load_interval

    metadata, equity, bars, days, manifest_sha256 = load_interval(
        root, instrument_id, start, end, binding=binding, with_manifest_sha256=True
    )
    if str(equity.id) != instrument_id:
        raise ResearchError("invalid_instrument", "Unexpected catalog identity")
    rows = tuple(
        DailyQuote(
            days[bar.ts_event],
            bar.ts_event,
            bar.ts_event,
            metadata["recorded_ns"],
            *(
                v.as_decimal()
                for v in (bar.open, bar.high, bar.low, bar.close, bar.volume)
            ),
        )
        for bar in bars
    )
    policy = LicensePolicy.from_dict(metadata["license"])
    item = FrozenSeries(
        role,
        instrument_id,
        metadata["asset_type"],
        metadata["source"],
        1,
        rows,
        license_id=policy.license_id,
        license_policy=policy,
        price_basis=metadata["price_basis"],
        corporate_actions=metadata["corporate_actions"],
        partition_sha256=metadata["partition_sha256"],
        data_kind=metadata["data_kind"],
        source_sha256=metadata["source_sha256"],
        manifest_sha256=manifest_sha256,
    )
    return item, metadata, equity, bars, days


def catalog_session(
    root,
    instruments,
    start,
    end,
    *,
    benchmark=None,
    rates=None,
    history_start=None,
    visibility="public",
    expected=None,
):
    """Prepare a portfolio using only verified local partitions and explicit supplements."""
    frozen = time_ns()
    if expected is not None:
        snapshot = expected.get("frozen_ns")
        if type(snapshot) is not int or not 0 <= snapshot <= frozen:
            raise ResearchError("binding_mismatch", "Invalid restore clock")
        frozen = snapshot
    first = start if history_start is None else history_start
    parts = [_partition(root, key, first, end, "asset")[0] for key in instruments]
    if not parts:
        raise ResearchError("unbound_input", "An asset is required")
    if benchmark is not None:
        if isinstance(benchmark, str):
            benchmark = _partition(root, benchmark, first, end, "benchmark")[0]
        if benchmark.role != "benchmark":
            raise ResearchError("invalid_instrument", "Independent benchmark required")
        parts.append(benchmark)
    if rates is not None:
        if rates.role != "risk_free":
            raise ResearchError("invalid_risk_free", "Independent rate series required")
        parts.append(rates)
    return ReplaySession(
        parts,
        start,
        end,
        history_start=first,
        visibility=visibility,
        frozen_ns=frozen,
        expected=expected,
    )


def research_interval(root, instrument_id, start, end, *, binding=None, warmup=0):
    """Verify local Parquet against the enqueue receipt, then pin the actual rows."""
    if binding is not None and (
        not isinstance(binding, dict)
        or type(binding.get("frozen_ns")) is not int
        or type(binding.get("warmup_sessions")) is not int
        or binding["warmup_sessions"] != warmup
    ):
        raise ResearchError("invalid_source", "Wrong catalog clock or warmup binding")
    frozen = binding["frozen_ns"] if binding is not None else time_ns()
    item, metadata, equity, bars, days = _partition(
        root, instrument_id, start, end, "asset", binding
    )
    session = ReplaySession([item], start, end, frozen_ns=frozen)
    admitted = session.daily("asset", instrument_id)
    if len(admitted.rows) != len(bars):
        raise ResearchError("missing_sessions", "Incomplete replay timeline")
    return (
        metadata,
        equity,
        bars,
        days,
        {
            **session.manifest,
            "warmup_sessions": warmup,
            "risk_free": "zero",
            "source_sha256": metadata["source_sha256"],
        },
    )
