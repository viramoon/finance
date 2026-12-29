"""Validate projected bars before publishing any data_only object."""

from decimal import Decimal
from hashlib import sha256

from ...core.research_plan import encode
from ...data_layer.market_requirements import MINUTE, reference_session
from ...data_layer.task_demands import Blocked


def expected_closes(parts):
    for part in parts:
        session = reference_session(part.day, part.asset.symbol)
        if part.frequency == "1d":
            yield session.closes
        else:
            yield from range(session.opens + MINUTE, session.closes + 1, MINUTE)


def check_bar(row, identity, end, cutoff):
    if (
        row["instrument_id"] != identity
        or row["exchange_ts_ns"] != end
        or not end <= row["first_available_ts_ns"] <= row["recorded_ts_ns"] <= cutoff
        or row["gap_status"] != "bar"
    ):
        raise Blocked("partial_coverage")
    raw = [row[f"{name}_px"] for name in ("open", "high", "low", "close")]
    if any(v is None for v in raw):
        raise Blocked("invalid")
    prices = [Decimal(v) for v in raw]
    volume = row["volume_qty"]
    if any(not p.is_finite() for p in prices) or (
        volume is None and not identity.startswith("index:")
    ):
        raise Blocked("invalid")
    op, high, low, close = prices
    if not (low <= min(op, close) <= max(op, close) <= high) or (
        volume is not None and (not Decimal(volume).is_finite() or Decimal(volume) < 0)
    ):
        raise Blocked("invalid")


def validate_rows(rows, bindings, cutoff):
    """Counts refer to the canonical candidate bars, after native aggregation.

    No deletion or gap filling. Reject the entire publication on a bad session.
    """
    parts = [b.part for b in bindings]
    hash_ = sha256()
    for row, end in zip(rows, expected_closes(parts), strict=True):
        check_bar(row, parts[0].asset.id, end, cutoff)
        hash_.update(
            encode({k: str(v) if isinstance(v, Decimal) else v for k, v in row.items()})
        )
        hash_.update(b"\n")
    return dict(
        input_rows=len(rows),
        input_sha256=hash_.hexdigest(),
        excluded={},
        checks=[
            "native_evidence",
            "instrument_and_basis",
            "complete_session_grid",
            "exact_ohlc_volume",
            "cutoff_and_availability",
            "immutable_readback",
        ],
    )


def _selection(series, day, symbol):
    return "dev-" + sha256(encode([series, str(day), symbol])).hexdigest() + ".json"


def reserve(journal, binding, now, expires, base):
    """Opt-in, *before* acquisition, only after a negative local + archive lookup.

    Partially collected partitions and prior history must keep their original
    split. The publisher checks this same owner-side marker before its ordinary
    minute export so one partition cannot enter both populations.
    """
    from ...data_layer import databento_store as stocks

    if binding.series.source != "databento":
        return
    b = binding
    key = _selection(b.series.identity, b.part.day, b.part.asset.symbol)
    with stocks.store(base) as db:
        if db.execute(
            "SELECT 1 FROM received WHERE feed=? AND day=? AND symbol=?",
            (b.series.identity, str(b.part.day), b.part.asset.symbol),
        ).fetchone():
            return
        from ...core.research_plan import decode
        from ..strategy_library import _write

        prior = journal.get(key)
        if prior is None:
            journal.put(key, encode({"since": now, "expires": expires}))
        else:
            marker = decode(prior)
            if expires > marker["expires"]:
                # Reauthorize only an as-yet empty native partition, under the
                # owner writer lock. A stale window cannot cover an interim row.
                start = marker["since"] if now < marker["expires"] else now
                _write(
                    journal.root / key,
                    encode({"since": start, "expires": expires}),
                    replace=True,
                )


def reserved(journal, series, day, symbol, received):
    from ...core.research_plan import decode

    raw = journal.get(_selection(series, day, symbol))
    if raw is None:
        return False
    marker = decode(raw)
    return marker["since"] <= received < marker["expires"]


def delivery_cutoff(journal, binding, evidence, cutoff, now):
    """Late native data is observational only. Never modify event or arrival times."""
    if (
        binding.series.source != "databento"
        or evidence.metadata["first_available_ns"] <= cutoff
    ):
        return cutoff
    rows = evidence.rows
    if not rows or not reserved(
        journal,
        binding.series.identity,
        binding.part.day,
        binding.part.asset.symbol,
        min(int(row["available_ns"]) for row in rows),
    ):
        raise Blocked("as_of")
    stamp = max(int(row["available_ns"]) for row in rows)
    if (
        stamp > now
        or not reserved(
            journal,
            binding.series.identity,
            binding.part.day,
            binding.part.asset.symbol,
            stamp,
        )
        or next(expected_closes([binding.part])) > cutoff
    ):
        raise Blocked("as_of")
    return stamp
