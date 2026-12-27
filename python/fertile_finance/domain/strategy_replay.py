"""Decode pinned, locally supplied cash-equity session replay data."""

from collections import defaultdict
from dataclasses import dataclass
from datetime import date, timedelta
from decimal import localcontext
import hashlib
import json
import re
from time import time_ns

from ..core.object_ref import LicensePolicy
from ..core.portfolio_contracts import UniverseSnapshot
from ..core.research_decimal import EXACT_RESEARCH_CONTEXT
from ..data_layer.portfolio_inputs import PortfolioAsset
from ..data_layer.session_calendar import valid_catalog_reference
from ..data_layer.replay_session import (
    DailyQuote,
    FrozenSeries,
    MembershipBinding,
    ReplaySession,
)
from ..data_layer.research_catalog import (
    ResearchError,
    ID,
    iso_date,
    nyse,
    price,
)
from .strategy_plan import SHA256, canonical_sha256

from nautilus_trader.model.objects import Quantity

from ..core.epoch import unix_nanos


REPLAY_SCHEMA = "fertile.finance/strategy-replay/v1"
MAX_REPLAY_BYTES = 32 * 1024 * 1024
_UNIX_NANOS = re.compile(r"(?:0|[1-9][0-9]{0,18})")
_VOLUME = re.compile(r"[0-9]{1,12}")
_PRICES = ("open", "high", "low", "close")


@dataclass(frozen=True)
class StrategyReplay:
    assets: tuple[PortfolioAsset, ...]
    membership: tuple[UniverseSnapshot, ...]
    history_start: date
    start: date
    end: date
    data: dict
    calendar: dict
    availability: dict


def _unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate replay field")
        result[key] = value
    return result


def _object(value, fields):
    if not isinstance(value, dict) or value.keys() != set(fields):
        raise ValueError("Invalid replay object fields")
    return value


def _array(value):
    if not isinstance(value, list):
        raise ValueError("Expected replay array")
    return value


def _nanos(text):
    if not isinstance(text, str) or not _UNIX_NANOS.fullmatch(text):
        raise ValueError("Expected an exact Unix nanosecond string")
    return unix_nanos(int(text))


def _session_time(schedule, day, field):
    return unix_nanos(schedule.at[day.isoformat(), field].value)


def _membership(rows, instruments, schedule):
    snapshots = {}
    for row in _array(rows):
        row = _object(row, ("date", "first_available_ts", "members"))
        day = iso_date(row["date"])
        available = _nanos(row["first_available_ts"])
        members = _array(row["members"])
        if (
            day in snapshots
            or available > _session_time(schedule, day, "open")
            or any(type(key) is not str or key not in instruments for key in members)
            or len(members) != len(set(members))
        ):
            raise ValueError("Invalid point-in-time membership")
        snapshots[day] = UniverseSnapshot(day, available, tuple(sorted(members)))
    return tuple(snapshots[day] for day in sorted(snapshots))


def _bars(rows, instruments, schedule, first, last, replay_end):
    quotes: defaultdict[str, list[DailyQuote]] = defaultdict(list)
    digest_rows = defaultdict(list)
    seen = set()
    late = 0
    for row in _array(rows):
        row = _object(
            row, ("instrument_id", "date", "first_available_ts", *_PRICES, "volume")
        )
        key, day = row["instrument_id"], iso_date(row["date"])
        if key not in instruments or not first <= day <= last or (key, day) in seen:
            raise ValueError("Unknown instrument, out-of-coverage bar or duplicate bar")
        seen.add((key, day))
        volume = row["volume"]
        if not isinstance(volume, str) or not _VOLUME.fullmatch(volume):
            raise ValueError("Expected a whole-share volume string")
        prices = tuple(price(row[field]) for field in _PRICES)
        opening, high, low, close = (item.raw for item in prices)
        if not low <= min(opening, close) <= max(opening, close) <= high:
            raise ValueError("Invalid OHLC bounds")
        quantity = Quantity.from_int(int(volume))
        when = _session_time(schedule, day, "close")
        available = _nanos(row["first_available_ts"])
        if available < when:
            raise ValueError("Closed bar cannot be available before its session close")
        digest_rows[key].append(row)
        if day <= replay_end:
            quotes[key].append(
                DailyQuote(
                    day,
                    when,
                    available,
                    None,
                    *(v.as_decimal() for v in (*prices, quantity)),
                )
            )
            if available != when:
                # The v1 replay consumes the exact row available at the decision close.
                # A late release cannot create a retroactive signal or execution quote.
                late += 1
    for rows_for_asset in quotes.values():
        rows_for_asset.sort(key=lambda quote: quote.session)
    return quotes, digest_rows, late


def _decode(raw, digest, plan, start, end, frozen_ns):
    if (
        not isinstance(digest, str)
        or not SHA256.fullmatch(digest)
        or len(raw) > MAX_REPLAY_BYTES
    ):
        raise ValueError("Invalid replay size or digest")
    if hashlib.sha256(raw).hexdigest() != digest:
        raise ValueError("Pinned replay digest mismatch")

    spec = plan["bundle"]["spec"]
    metadata = {
        "schema": REPLAY_SCHEMA,
        "bars_ref": spec["data"]["bars"],
        "universe_ref": spec["universe"]["ref"],
        "calendar": spec["clock"]["calendar"],
        "currency": spec["data"]["currency"],
        "timeframe": spec["data"]["timeframe"],
        "price_basis": spec["data"]["price_basis"],
    }
    if plan["inputs"]["bars"]["id"] != metadata["bars_ref"] or (
        plan["inputs"]["universe"]["id"] != metadata["universe_ref"]
    ):
        raise ValueError("Replay references differ from the compiled plan")
    if (
        metadata["price_basis"] != "raw_split_free_reviewed"
        or metadata["calendar"] != "XNYS"
        or metadata["currency"] != "USD"
        or metadata["timeframe"] != "1d"
        or any(
            not valid_catalog_reference(ref)
            for ref in (metadata["bars_ref"], metadata["universe_ref"])
        )
    ):
        raise ValueError("Expected reviewed raw prices and immutable replay references")
    doc = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique_object)
    review_bars_allowed = (
        doc.pop("review_bars_allowed", False) if isinstance(doc, dict) else False
    )
    if type(review_bars_allowed) is not bool:
        raise ValueError("Review bar permission must be a boolean")
    doc = _object(
        doc,
        (
            *metadata,
            "first_session",
            "last_session",
            "instruments",
            "membership",
            "bars",
        ),
    )
    if any(doc[key] != value for key, value in metadata.items()):
        raise ValueError("Replay metadata differs from the compiled plan")

    calendar = nyse()
    schedule = calendar.schedule
    first, last = iso_date(doc["first_session"]), iso_date(doc["last_session"])
    if first > last:
        raise ValueError("Invalid replay coverage")
    for day in (first, last):
        _session_time(schedule, day, "close")
    requested = schedule.loc[str(start) : str(end - timedelta(days=1))]
    if len(requested) < 2:
        raise ResearchError(
            "no_data", "Require at least two sessions in the requested interval"
        )
    replay_start, replay_end = requested.index[0].date(), requested.index[-1].date()
    if _session_time(schedule, replay_end, "close") > frozen_ns:
        raise ValueError("Requested replay includes an unclosed session at freeze")
    if not first <= replay_start <= replay_end <= last:
        raise ResearchError(
            "strategy_snapshot_range",
            "Requested sessions are outside the replay coverage",
        )

    keys = _array(doc["instruments"])
    if (
        not keys
        or any(type(key) is not str or not ID.fullmatch(key) for key in keys)
        or len(set(keys)) != len(keys)
    ):
        raise ValueError("Expected unique USD XNYS cash-equity IDs")
    instruments = dict.fromkeys(sorted(keys))
    snapshots = _membership(doc["membership"], instruments, schedule)
    if not snapshots or snapshots[0].date > first or snapshots[-1].date > last:
        raise ValueError("Membership must cover the replay range")
    membership = tuple(
        snapshot for snapshot in snapshots if snapshot.date <= replay_end
    )
    quotes, digest_rows, late = _bars(
        doc["bars"], instruments, schedule, first, last, replay_end
    )
    # v1 supplies first availability but no receipt clock. Never synthesize one.
    parts = {
        key: canonical_sha256(sorted(digest_rows[key], key=lambda row: row["date"]))
        for key in instruments
    }
    policy = LicensePolicy(
        "approved-local-replay",
        cross_device=False,
        hosted_colab=False,
        display_allowed=review_bars_allowed,
        derive_allowed=True,
    )
    session = ReplaySession(
        [
            FrozenSeries(
                "asset",
                key,
                "stock",
                metadata["bars_ref"],
                # F2 catalog references are opaque. The v1 snapshot bytes and
                # each partition digest pin the version, not an optional suffix.
                1,
                tuple(quotes[key]),
                data_kind="strategy_snapshot",
                source_sha256=digest,
                license_id=policy.license_id,
                license_policy=policy,
                sparse=True,
                partition_sha256=parts[key],
            )
            for key in instruments
        ],
        replay_start,
        replay_end,
        history_start=first,
        frozen_ns=frozen_ns,
        membership=MembershipBinding.from_snapshots(
            metadata["universe_ref"], membership
        ),
    )
    assets = tuple(
        PortfolioAsset.from_session(
            session, key, raw_split_free_reviewed=True, include_warmup=True
        )
        for key in instruments
    )
    data = {
        **metadata,
        "snapshot_sha256": digest,
        "input_manifest": session.manifest,
        "first_session": str(first),
        "last_session": str(last),
        "partitions": [
            {
                "instrument_id": key,
                "rows": len(digest_rows[key]),
                "sha256": parts[key],
            }
            for key in instruments
        ],
        "membership_sha256": canonical_sha256(
            [
                (str(snapshot.date), str(snapshot.available_ts), snapshot.members)
                for snapshot in snapshots
            ]
        ),
        "instrument_master": {
            "ids": list(instruments),
            "price_increment": "0.01",
            "lot_size": "1",
        },
    }
    if policy.display_allowed:
        data["review_bars_allowed"] = True
    calendar_manifest = {
        "id": calendar.name,
        "timezone": str(calendar.tz),
        "sessions_sha256": data["input_manifest"]["sessions_sha256"],
        "first_session": str(first),
        "last_session": str(replay_end),
    }
    availability = {
        "timestamp_unit": "utc_unix_nanoseconds",
        "membership": "first_available_ts_at_or_before_effective_session_open",
        "bars": "first_available_ts_equal_to_session_close",
        "excluded_late_bars": late,
    }
    return StrategyReplay(
        assets,
        membership,
        first,
        replay_start,
        replay_end,
        data,
        calendar_manifest,
        availability,
    )


def load_strategy_replay(raw, digest, plan, start, end, *, frozen_ns=None):
    try:
        now = time_ns()
        if frozen_ns is None:
            frozen_ns = now
        if not 0 < unix_nanos(frozen_ns) <= now:
            raise ValueError("Invalid snapshot freeze clock")
        with localcontext(EXACT_RESEARCH_CONTEXT):
            return _decode(raw, digest, plan, start, end, frozen_ns)
    except ResearchError as exc:
        if exc.code in {"no_data", "strategy_snapshot_range"}:
            raise
        raise ResearchError(
            "strategy_snapshot_invalid", "Invalid local replay data"
        ) from None
    except (ArithmeticError, ValueError, TypeError, KeyError, RecursionError):
        raise ResearchError(
            "strategy_snapshot_invalid", "Invalid local replay data"
        ) from None
