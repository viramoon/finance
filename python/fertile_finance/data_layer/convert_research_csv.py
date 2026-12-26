"""Audit a reviewed split-free USD daily CSV, then emit a new cent-granularity CSV."""

import argparse
import csv
from decimal import Context, Decimal, ROUND_HALF_EVEN, localcontext
import hashlib
import io
import json
import os
from pathlib import Path
from tempfile import NamedTemporaryFile
from time import time_ns

from .collector_store import DECIMAL, fsync_dir
from .research_catalog import (
    CENT,
    FIELDS,
    ID,
    RAW_BASIS,
    RAW_ACTIONS,
    iso_date,
    parse_rows,
    sessions,
    valid_source,
)


CENT_TOLERANCE = Decimal("0.00002")
CENT_CONTEXT = Context(prec=34, rounding=ROUND_HALF_EVEN)


def _quote(row, day):
    prices = []
    normalized = 0
    for field in FIELDS[1:5]:
        text = row[field]
        if len(text) > 64 or not DECIMAL.fullmatch(text):
            raise ValueError(f"Invalid source quote {field} on {day}")
        value = Decimal(text)
        if not 0 < value <= 1_000_000:
            raise ValueError(f"Invalid source quote {field} on {day}")
        cents = value.quantize(CENT)
        if cents <= 0 or not cents - CENT_TOLERANCE <= value <= cents + CENT_TOLERANCE:
            raise ValueError(
                f"Source quote {field} on {day} cannot be represented exactly in cents "
                f"within USD {CENT_TOLERANCE} tolerance"
            )
        prices.append((value, format(cents, "f")))
        normalized += cents != value
    # Reject inconsistent source values even if rounding would conceal the error.
    o, high, low, close = (value for value, _ in prices)
    if not low <= min(o, close) <= max(o, close) <= high:
        raise ValueError(f"Invalid OHLC range for {day}")
    return [day, *(price for _, price in prices), row["volume"]], normalized


def _render(raw, start, end):
    rows = csv.DictReader(io.StringIO(raw.decode("utf-8"), newline=""), strict=True)
    if rows.fieldnames != FIELDS:
        raise ValueError("Expected CSV columns " + ",".join(FIELDS))
    selected = {}
    for row in rows:
        if row.keys() != set(FIELDS) or None in row.values():
            raise ValueError("Missing or extra CSV column")
        day = iso_date(row["date"])
        if start is not None and not start <= day <= end:
            continue
        if day in selected:
            raise ValueError(f"Duplicate session {day}")
        selected[day] = row
    if not selected:
        raise ValueError("No observations in the selected interval")
    calendar = sessions(start or min(selected), end or max(selected))
    buffer = io.StringIO(newline="")
    writer = csv.writer(buffer, lineterminator="\n")
    writer.writerow(FIELDS)
    normalized_count = missing_quotes = skipped = 0
    now = time_ns()
    with localcontext(CENT_CONTEXT):
        for day, row in sorted(selected.items()):
            empty = not any(row[field] for field in FIELDS[1:])
            if day not in calendar:
                if empty:
                    skipped += 1
                    continue
                raise ValueError(f"{day} is not an XNYS session")
            if calendar[day] > now:
                raise ValueError(f"Historical session has not closed: {day}")
            if empty:
                missing_quotes += 1
                continue
            rendered, count = _quote(row, day)
            normalized_count += count
            writer.writerow(rendered)
        data = buffer.getvalue().encode("utf-8")
        bars = parse_rows(data, "historical")
    return data, {
        "normalized_price_count": normalized_count,
        "cent_tolerance_usd": str(CENT_TOLERANCE),
        "first_session": str(min(bars)),
        "last_session": str(max(bars)),
        "observations": len(bars),
        "missing_sessions": len(calendar) - len(bars),
        "missing_quote_rows": missing_quotes,
        "skipped_missing_non_sessions": skipped,
        "input_sha256": hashlib.sha256(raw).hexdigest(),
        "sha256": hashlib.sha256(data).hexdigest(),
    }


def _publish(output, raw):
    with NamedTemporaryFile(
        "wb", dir=output.parent, prefix=".research-csv-", delete=False
    ) as handle:
        staging = Path(handle.name)
        try:
            handle.write(raw)
            handle.flush()
            os.fsync(handle.fileno())
            os.link(staging, output)
        except FileExistsError:
            raise FileExistsError(f"Output already exists: {output}") from None
        finally:
            staging.unlink()
    fsync_dir(output.parent)


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, allow_abbrev=False)
    parser.add_argument("csv", type=Path)
    parser.add_argument("--instrument", required=True)
    parser.add_argument("--asset-type", required=True, choices=("stock", "etf"))
    parser.add_argument("--source", required=True, help="Public source label")
    parser.add_argument(
        "--raw-split-free-reviewed",
        action="store_true",
        required=True,
        help="Confirm raw unadjusted OHLCV and a split-free period",
    )
    parser.add_argument("--start", type=iso_date)
    parser.add_argument("--end", type=iso_date)
    parser.add_argument(
        "--output",
        required=True,
        type=Path,
        help="New CSV path; JSON audit goes to stdout",
    )
    args = parser.parse_args(argv)
    if not ID.fullmatch(args.instrument) or not valid_source(args.source):
        parser.error("Expected an approved source and an XNYS listed USD stock or ETF")
    if (args.start is None) != (args.end is None) or (
        args.start is not None and args.end < args.start
    ):
        parser.error("Supply both --start and --end as an ordered inclusive interval")
    try:
        limit = 8 * 1024 * 1024
        with args.csv.open("rb") as stream:
            raw = stream.read(limit + 1)
        if len(raw) > limit:
            raise ValueError("CSV must fit within 8 MiB")
        data, audit = _render(raw, args.start, args.end)
        _publish(args.output, data)
        print(
            json.dumps(
                {
                    **audit,
                    "series_id": args.instrument,
                    "source": args.source,
                    "asset_type": args.asset_type,
                    "price_basis": RAW_BASIS,
                    "corporate_actions": RAW_ACTIONS,
                },
                sort_keys=True,
            )
        )
    except (OSError, ValueError, csv.Error) as exc:
        parser.exit(1, f"{exc}\n")


if __name__ == "__main__":
    main()
