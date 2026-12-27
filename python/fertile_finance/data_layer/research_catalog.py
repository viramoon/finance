"""Import reviewed XNYS daily OHLCV into a separate, immutable Nautilus catalog."""

import argparse
import csv
from datetime import date
from decimal import Decimal, InvalidOperation
import hashlib
import io
import json
import os
from pathlib import Path
import re
import tempfile

import pandas as pd
from nautilus_trader.model.currencies import USD
from nautilus_trader.model.data import Bar, BarType
from nautilus_trader.model.identifiers import InstrumentId, Symbol
from nautilus_trader.model.instruments import Equity
from nautilus_trader.model.objects import (
    FIXED_PRECISION as FIXED_PRECISION,
    Price,
    Quantity,
)
from nautilus_trader.persistence.catalog.parquet import ParquetDataCatalog

from .collector_store import DECIMAL
from .session_calendar import (
    ID as ID,
    immutable_lineage as _immutable_lineage,
    LATEST as LATEST,
    nyse as nyse,
    sessions as sessions,
)
from ..core.object_ref import LicensePolicy
from ..core.epoch import EPOCH, require_bar_timestamps, unix_nanos
from ..core.research_errors import ResearchError as ResearchError


SOURCE = re.compile(r"[A-Za-z0-9][A-Za-z0-9 ._()/-]{0,119}")
CENT = Decimal("0.01")
_RAW_SHARE = 10**FIXED_PRECISION
_RAW_CENT = _RAW_SHARE // 100
FIELDS = ["date", "open", "high", "low", "close", "volume"]
MANIFEST = "dataset.json"
RAW_BASIS = "raw_unadjusted"
RAW_ACTIONS = "cash_dividends_excluded_split_free_reviewed"
BINDING_SCHEMA = "fertile.finance/catalog-binding/v1"


def valid_source(source):
    return (
        isinstance(source, str)
        and SOURCE.fullmatch(source) is not None
        and _immutable_lineage(source)
    )


def research_root():
    root = Path(
        os.environ.get("FERTILE_RESEARCH_ROOT", "/home/box/fertile/data/research")
    )
    if not root.is_absolute():
        raise ValueError("FERTILE_RESEARCH_ROOT must be absolute")
    return root


def iso_date(value):
    try:
        day = date.fromisoformat(value)
        if str(day) == value and EPOCH <= day <= LATEST:
            return day
    except (TypeError, ValueError):
        pass
    raise ResearchError(
        "invalid_date", "Use a calendar date from 1970-01-01 through 2100-12-31"
    )


def cash_equity(instrument):
    return Equity(
        InstrumentId.from_str(instrument),
        Symbol(instrument.split(".")[0]),
        USD,
        price_precision=2,
        price_increment=Price.from_str("0.01"),
        lot_size=Quantity.from_int(1),
        ts_event=0,
        ts_init=0,
    )


def bar_type(instrument):
    return BarType.from_str(f"{instrument}-1-DAY-LAST-EXTERNAL")


def price(value, *, precision=2):
    granularity = (
        "cent granularity" if precision == 2 else f"up to {precision} decimal places"
    )
    message = f"Price must be positive decimal USD at {granularity}"
    if not DECIMAL.fullmatch(value) or len(value) > max(16, 8 + precision):
        raise ResearchError("invalid_bar", message)
    try:
        amount = Decimal(value)
        if 0 < amount <= 1_000_000 and amount == amount.quantize(
            Decimal((0, (1,), -precision))
        ):
            return Price.from_str(format(amount, f".{precision}f"))
    except InvalidOperation:
        pass
    raise ResearchError("invalid_bar", message)


def parse_rows(raw, kind):
    rows = csv.DictReader(io.StringIO(raw.decode("utf-8"), newline=""))
    if rows.fieldnames != FIELDS:
        raise ResearchError("invalid_bar", "Expected CSV columns " + ",".join(FIELDS))
    result = {}
    today = pd.Timestamp.now(tz="UTC").date()
    for row in rows:
        if row.keys() != set(FIELDS) or None in row.values():
            raise ResearchError("invalid_bar", "Missing or extra CSV column")
        day = iso_date(row["date"])
        if day in result:
            raise ResearchError("invalid_bar", f"Duplicate session {day}")
        if kind == "historical" and day > today:
            raise ResearchError(
                "invalid_date", f"Historical session is in the future: {day}"
            )
        volume = row["volume"]
        if not re.fullmatch(r"[0-9]{1,12}", volume):
            raise ResearchError(
                "invalid_bar", "Volume must be a nonnegative whole share count"
            )
        prices = []
        for key in FIELDS[1:5]:
            try:
                parsed = price(row[key])
            except ResearchError as exc:
                raise ResearchError(exc.code, f"{key} on {day}: {exc}") from exc
            prices.append(parsed)
        o, h, low, close = (p.as_decimal() for p in prices)
        if not low <= min(o, close) <= max(o, close) <= h:
            raise ResearchError("invalid_bar", f"Invalid OHLC range for {day}")
        result[day] = (*prices, Quantity.from_int(int(volume)))
    if not result:
        raise ResearchError("no_data", "CSV has no daily bars")
    return result


def _partition_digest(path):
    """Cover both the equity definition and all bar files, including file names."""
    digest = hashlib.sha256()
    count = 0
    size = 0
    entries = []
    for part in path.rglob("*"):
        entries.append(part)
        if len(entries) > 512:
            raise ResearchError("invalid_source", "Too many daily catalog entries")
    for part in sorted(entries, key=lambda file: file.relative_to(path).as_posix()):
        if part.is_symlink():
            raise ResearchError("invalid_source", "Linked catalog partition")
        if part.is_dir() or part.name == MANIFEST and part.parent == path:
            continue
        if not part.is_file() or part.suffix != ".parquet":
            raise ResearchError("invalid_source", "Unexpected catalog file")
        size += part.stat().st_size
        count += 1
        if size > 32 * 1024 * 1024 or count > 256:
            raise ResearchError("invalid_source", "Daily catalog exceeds size limit")
        digest.update(part.relative_to(path).as_posix().encode() + b"\0")
        with part.open("rb") as handle:
            digest.update(hashlib.file_digest(handle, "sha256").digest())
    if not count:
        raise ResearchError("no_data", "No catalog partitions")
    return digest.hexdigest()


def import_catalog(
    root,
    csv_path,
    *,
    instrument,
    source,
    kind,
    asset_type,
    license_id=None,
    license_expires_ns=None,
    available_at_close_reviewed=False,
    raw_split_free_reviewed=False,
    review_bars_allowed=False,
):
    if not ID.fullmatch(instrument):
        raise ResearchError(
            "invalid_instrument",
            "Choose an XNYS-listed USD stock or ETF, such as IBM.XNYS",
        )
    if (
        not valid_source(source)
        or kind not in {"historical", "fixture"}
        or asset_type not in {"stock", "etf"}
    ):
        raise ResearchError(
            "invalid_source",
            "Specify a provider name, data kind and tradable asset type",
        )
    if type(review_bars_allowed) is not bool:
        raise ResearchError("invalid_source", "Review bar permission must be a boolean")
    if kind == "historical" and (
        not license_id
        or available_at_close_reviewed is not True
        or raw_split_free_reviewed is not True
    ):
        raise ResearchError(
            "invalid_source",
            "Historical imports require a license, reviewed raw split-free bars and close availability",
        )
    policy = LicensePolicy(
        "synthetic-local" if license_id is None else license_id,
        cross_device=False,
        hosted_colab=False,
        display_allowed=review_bars_allowed,
        derive_allowed=True,
        expires_at_ns=license_expires_ns,
    )
    if not policy.allows_target("local", at_ns=pd.Timestamp.now(tz="UTC").value):
        raise ResearchError("invalid_source", "Local research license expired")
    root.mkdir(parents=True, exist_ok=True)
    destination = root / instrument
    if destination.exists() or destination.is_symlink():
        raise FileExistsError(f"Dataset already exists: {instrument}")
    with csv_path.open("rb") as source_file:
        limit = 8 * 1024 * 1024
        raw = source_file.read(limit + 1)
    if len(raw) > limit:
        raise ResearchError("invalid_source", "CSV must fit within 8 MiB")
    csv_sha256 = hashlib.sha256(raw).hexdigest()
    rows = parse_rows(raw, kind)
    start, end = min(rows), max(rows)
    calendar = sessions(start, end)
    now = pd.Timestamp.now(tz="UTC").value
    kind_of_bar = bar_type(instrument)
    bars = []
    for day, values in sorted(rows.items()):
        when = calendar.get(day)
        if when is None:
            raise ResearchError("invalid_session", f"{day} is not an XNYS session")
        if kind == "historical" and when > now:
            raise ResearchError(
                "invalid_session", f"Historical session has not closed: {day}"
            )
        bars.append(Bar(kind_of_bar, *values, when, when))

    metadata = {
        "instrument": instrument,
        "asset_type": asset_type,
        "source": source,
        "source_sha256": csv_sha256,
        "data_kind": kind,
        "calendar": "XNYS",
        "first_session": str(start),
        "last_session": str(end),
        "observations": len(bars),
        "price_basis": RAW_BASIS,
        "corporate_actions": RAW_ACTIONS,
        "license": policy.to_dict(),
        "availability": "reviewed_at_close",
    }
    if review_bars_allowed:
        metadata["review_bars_allowed"] = True
    require_bar_timestamps(bars)
    # Readers only discover the final directory. Never replace a published dataset.
    with tempfile.TemporaryDirectory(prefix=".import-", dir=root) as work:
        staging = Path(work) / "dataset"
        staging.mkdir()
        catalog = ParquetDataCatalog(staging)
        catalog.write_data([cash_equity(instrument)])
        catalog.write_data(bars)
        metadata["recorded_ns"] = pd.Timestamp.now(tz="UTC").value
        metadata["partition_sha256"] = _partition_digest(staging)
        (staging / MANIFEST).write_text(json.dumps(metadata, ensure_ascii=False) + "\n")
        staging.rename(destination)
    return metadata


def _unique(pairs):
    result = {}
    for key, value in pairs:
        if key in result:
            raise ValueError("Duplicate manifest key")
        result[key] = value
    return result


def _manifest(path, instrument, start, end, binding):
    manifest = path / MANIFEST
    if path.is_symlink() or manifest.is_symlink():
        raise ValueError("Expected concrete local catalog")
    if manifest.exists() and not manifest.is_file():
        raise ValueError("Expected regular daily manifest")
    with manifest.open("rb") as handle:
        raw = handle.read(65537)
    if len(raw) > 65536:
        raise ValueError("Oversized daily manifest")
    metadata = json.loads(raw.decode("utf-8"), object_pairs_hook=_unique)
    now = pd.Timestamp.now(tz="UTC").value
    policy = LicensePolicy.from_dict(metadata["license"])
    if (
        metadata["instrument"] != instrument
        or metadata["calendar"] != "XNYS"
        or metadata["price_basis"] != RAW_BASIS
        or metadata["corporate_actions"] != RAW_ACTIONS
        or metadata["availability"] != "reviewed_at_close"
        or not valid_source(metadata["source"])
        or metadata["asset_type"] not in {"stock", "etf"}
        or metadata["data_kind"] not in {"historical", "fixture"}
        or not re.fullmatch("[a-f0-9]{64}", metadata["source_sha256"])
        or not 0 < unix_nanos(metadata["recorded_ns"]) <= now
        or "revoked" not in metadata["license"]
        or not policy.allows_target("local", at_ns=now)
        or metadata.get("review_bars_allowed", False) is not policy.display_allowed
        or iso_date(metadata["first_session"]) > iso_date(metadata["last_session"])
        or type(metadata["observations"]) is not int
        or not 0 < metadata["observations"] <= 2**32 - 1
        or _partition_digest(path) != metadata["partition_sha256"]
    ):
        raise ValueError("Invalid daily manifest or partition")
    digest = hashlib.sha256(raw).hexdigest()
    if binding is not None:
        frozen = unix_nanos(binding["frozen_ns"])
        if (
            binding["schema"] != BINDING_SCHEMA
            or binding["visibility"] != "public"
            or binding["role"] != "asset"
            or binding["channel"] != "bars"
            or binding["timeframe"] != "1d"
            or binding["start"] != str(start)
            or binding["end"] != str(end)
            or binding["dataset"] != metadata
            or binding["manifest_sha256"] != digest
            or not metadata["recorded_ns"] <= frozen <= now
        ):
            raise ValueError("Queue binding does not match local data")
    return metadata, digest


def _check_coverage(metadata, observed_days):
    first, last = metadata["first_session"], metadata["last_session"]
    declared = nyse().schedule.loc[first:last].index
    left, right = str(min(observed_days)), str(max(observed_days))
    # Each endpoint outside the read window accounts for another distinct bar.
    # Interior gaps outside the window are allowed. A full read fixes both bounds.
    minimum = len(observed_days) + int(first < left) + int(last > right)
    if (
        not first <= left <= right <= last
        or declared.empty
        or str(declared[0].date()) != first
        or str(declared[-1].date()) != last
        or not minimum <= metadata["observations"] <= len(declared)
    ):
        raise ResearchError(
            "invalid_source", "Catalog bars disagree with the declared coverage"
        )


def load_interval(
    root, instrument, start, end, *, binding=None, with_manifest_sha256=False
) -> tuple:
    """Optionally include the verified digest of the original dataset.json bytes."""
    if not ID.fullmatch(instrument):
        raise ResearchError(
            "invalid_instrument", "Only configured XNYS stocks and ETFs are supported"
        )
    path = root / instrument
    try:
        metadata, digest = _manifest(path, instrument, start, end, binding)
    except FileNotFoundError:
        raise ResearchError(
            "no_data", "No research catalog for that instrument"
        ) from None
    except (OSError, ValueError, TypeError, KeyError, RecursionError):
        raise ResearchError(
            "invalid_source", "Catalog identity, permission or digest mismatch"
        ) from None
    catalog = ParquetDataCatalog(path)
    expected = sessions(start, end)
    if not expected:
        raise ResearchError("no_data", "The requested range contains no XNYS session")
    dates = {when: day for day, when in expected.items()}
    expected_type = bar_type(instrument)
    bars = catalog.bars(
        bar_types=[str(expected_type)], start=min(dates), end=max(dates)
    )
    if not bars:
        raise ResearchError("no_data", "No catalog bars in the requested range")
    observed = set()
    for bar in bars:
        if not isinstance(bar, Bar) or bar.bar_type != expected_type or bar.is_revision:
            raise ResearchError(
                "invalid_bar",
                "Expected an original daily LAST bar for the bound instrument",
            )
        prices = (bar.open, bar.high, bar.low, bar.close)
        opening, high, low, close = (price.raw for price in prices)
        if (
            any(p.precision != 2 or p.raw % _RAW_CENT for p in prices)
            or not 0 < low <= min(opening, close) <= max(opening, close) <= high
            or bar.volume.precision != 0
            or bar.volume.raw % _RAW_SHARE
        ):
            raise ResearchError(
                "invalid_bar", "Expected valid cent USD OHLC and whole shares"
            )
        when = unix_nanos(bar.ts_event)
        if when not in dates or when != bar.ts_init or when in observed:
            raise ResearchError(
                "invalid_bar",
                "Expected one unique catalog bar at the official session close",
            )
        observed.add(when)
    if missing := sorted(dates[when] for when in dates.keys() - observed):
        raise ResearchError(
            "missing_sessions",
            f"{len(missing)} missing XNYS sessions from {missing[0]} to {missing[-1]}",
        )
    _check_coverage(metadata, expected.keys())
    equities = catalog.instruments(instrument_ids=[instrument])
    if len(equities) != 1:
        raise ResearchError("invalid_instrument", "Expected one catalog instrument")
    equity = equities[0]
    if (
        not isinstance(equity, Equity)
        or str(equity.id) != instrument
        or str(equity.raw_symbol) != instrument.split(".")[0]
        or equity.quote_currency != USD
        or equity.price_precision != 2
        or equity.price_increment.raw != _RAW_CENT
        or equity.size_precision != 0
        or equity.lot_size is None
        or equity.lot_size.raw != _RAW_SHARE
    ):
        raise ResearchError(
            "invalid_instrument",
            "Catalog instrument must be a cent-priced cash equity in USD with one-share lots",
        )
    # Reject a concurrent replacement during the native Parquet read.
    try:
        unchanged = _manifest(path, instrument, start, end, binding) == (
            metadata,
            digest,
        )
    except (OSError, ValueError, TypeError, KeyError, RecursionError):
        unchanged = False
    if not unchanged:
        raise ResearchError("invalid_source", "Catalog changed during read")
    result = metadata, equity, sorted(bars, key=lambda bar: bar.ts_event), dates
    return (*result, digest) if with_manifest_sha256 else result


def main():
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("csv", type=Path)
    parser.add_argument("--instrument", required=True)
    parser.add_argument(
        "--source",
        required=True,
        help="Public provider label, with no URL credentials or secrets",
    )
    parser.add_argument("--kind", choices=("historical", "fixture"), required=True)
    parser.add_argument("--asset-type", choices=("stock", "etf"), required=True)
    parser.add_argument(
        "--review-bars-allowed",
        action="store_true",
        help="Confirm local research and authenticated review display of these daily bars are licensed",
    )
    parser.add_argument(
        "--raw-split-free-reviewed",
        action="store_true",
        required=True,
        help="Confirm raw OHLCV without dividend adjustments or splits",
    )
    parser.add_argument(
        "--license-id", help="Approved local research license identifier"
    )
    parser.add_argument(
        "--license-expires-ns", type=int, help="Exclusive expiry in UTC nanoseconds"
    )
    parser.add_argument(
        "--available-at-close-reviewed",
        action="store_true",
        help="Confirm each original bar was publicly available at its close",
    )
    args = parser.parse_args()
    try:
        print(
            json.dumps(
                import_catalog(
                    research_root(),
                    args.csv,
                    instrument=args.instrument,
                    source=args.source,
                    kind=args.kind,
                    asset_type=args.asset_type,
                    license_id=args.license_id,
                    license_expires_ns=args.license_expires_ns,
                    available_at_close_reviewed=args.available_at_close_reviewed,
                    raw_split_free_reviewed=args.raw_split_free_reviewed,
                    review_bars_allowed=args.review_bars_allowed,
                )
            )
        )
    except (OSError, ValueError) as exc:
        parser.exit(1, f"{exc}\n")


if __name__ == "__main__":
    main()
